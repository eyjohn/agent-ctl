package dispatch

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"agent-ctl/internal/agentls"
)

const defaultModelEnum = "MODEL_PLACEHOLDER_M319"

var errStopStream = errors.New("stop stream")

var internalIgnoredStepTypes = map[string]struct{}{
	"CORTEX_STEP_TYPE_UNSPECIFIED":          {},
	"CORTEX_STEP_TYPE_CHECKPOINT":           {},
	"CORTEX_STEP_TYPE_CONVERSATION_HISTORY": {},
	"CORTEX_STEP_TYPE_KNOWLEDGE_ARTIFACTS":  {},
	"CORTEX_STEP_TYPE_WAIT":                 {},
	"CORTEX_STEP_TYPE_DUMMY":                {},
	"CORTEX_STEP_TYPE_TASK_BOUNDARY":        {},
	"CORTEX_STEP_TYPE_EPHEMERAL_MESSAGE":    {},
	"CORTEX_STEP_TYPE_MEMORY":               {},
	"CORTEX_STEP_TYPE_RETRIEVE_MEMORY":      {},
	"CORTEX_STEP_TYPE_DIRECTORY_RULES":      {},
}

var toolPayloadKeys = []string{
	"runCommand",
	"viewFile",
	"codeAction",
	"grepSearch",
	"find",
	"listDirectory",
	"mcpTool",
	"searchWeb",
	"readUrlContent",
	"invokeSubagent",
	"generic",
	"commandStatus",
	"sendCommandInput",
	"deleteDirectory",
	"move",
	"fileChange",
	"listResources",
	"readResource",
	"generateImage",
	"browserSubagent",
	"openBrowserUrl",
	"executeBrowserJavascript",
	"captureBrowserScreenshot",
	"clickBrowserPixel",
	"readNotebook",
	"editNotebook",
	"executeNotebook",
	"gitCommit",
	"lintDiff",
	"codeSearch",
	"shellExec",
	"writeBlob",
	"askQuestion",
}

// LSClient defines the LanguageServerService RPC operations used by Client.
type LSClient interface {
	CallUnary(ctx context.Context, method string, payload any) (map[string]any, error)
	CallStream(ctx context.Context, method string, payload any, onFrame func(agentls.ConnectFrame) error) error
	ResolveProjectIDForCWD(ctx context.Context, cwd string) (string, error)
	StartCascade(ctx context.Context, projectID, modelEnum, cascadeID string) (string, error)
	SendUserCascadeMessage(ctx context.Context, cascadeID string, items, media []map[string]any, modelEnum string) (map[string]any, error)
	CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) (map[string]any, error)
	ForceStopCascadeTree(ctx context.Context, conversationID string) (map[string]any, error)
	ForkConversation(ctx context.Context, sourceCascadeID string, forkAtStep int) (map[string]any, error)
	SendAgentMessage(ctx context.Context, recipient, content, senderID, displayTitle string) (map[string]any, error)
	RenameCascade(ctx context.Context, cascadeID, title string) (map[string]any, error)
	SetArchived(ctx context.Context, cascadeID string, archived bool) (map[string]any, error)
	GetModelResponse(ctx context.Context, req agentls.GetModelResponseRequest) (map[string]any, error)
	SubscribeSummaries(ctx context.Context, onFrame func(agentls.ConnectFrame) error) error
	StreamAgentState(ctx context.Context, cascadeID, subscriberID string, startIndex int, onFrame func(agentls.ConnectFrame) error) error
}

// StreamChunk represents an incremental update emitted while streaming a cascade turn.
type StreamChunk struct {
	Kind      string         `json:"type"`
	CascadeID string         `json:"conversation_id"`
	StepIndex int            `json:"step_index"`
	Delta     string         `json:"delta"`
	Status    string         `json:"status"`
	Data      map[string]any `json:"data,omitempty"`
}

// ModelQuota describes remaining model quota.
type ModelQuota struct {
	RemainingFraction *float64 `json:"remainingFraction"`
	ResetTime         *string  `json:"resetTime"`
}

// ModelInfo describes a model entry returned by GetUserStatus.
type ModelInfo struct {
	ID        string      `json:"id"`
	Label     string      `json:"label"`
	ModelEnum string      `json:"modelEnum"`
	Quota     *ModelQuota `json:"quota,omitempty"`
}

// CascadeSummary describes a top-level conversation summary.
type CascadeSummary struct {
	CascadeID    string `json:"conversation_id"`
	Title        string `json:"title"`
	CWD          string `json:"workspace"`
	Status       string `json:"status"`
	IsRunning    bool   `json:"is_running"`
	IsArchived   bool   `json:"is_archived"`
	StepCount    int    `json:"step_count"`
	LastModified string `json:"last_modified"`
}

// ListOptions configures ListCascades filtering.
type ListOptions struct {
	CWD             string
	RunningOnly     bool
	IncludeArchived bool
	ArchivedOnly    bool
}

// StreamOptions configures StreamCascade behavior.
type StreamOptions struct {
	OnReady       func() error
	SeedInitial   bool
	ExpectRun     bool
	WaitFullyIdle bool
	Timeout       time.Duration
}

// SendMessageOptions configures SendMessage.
type SendMessageOptions struct {
	Attachments []string
	ModelEnum   string
}

// GetModelResponseOptions configures GetModelResponse.
type GetModelResponseOptions struct {
	Model         string
	SystemPrompt  string
	ThinkingLevel string
	Attachments   []string
	Tools         []map[string]any
	ToolChoice    map[string]any
	Timeout       time.Duration
}

// Client provides high-level cascade dispatch and incremental streaming over LSClient.
type Client struct {
	ls LSClient
}

// NewClient constructs a dispatch Client backed by a LanguageServerService HTTP/Connect client.
func NewClient(daemonDir string) *Client {
	return &Client{
		ls: agentls.NewClient(agentls.ClientOptions{
			DaemonDir: daemonDir,
		}),
	}
}

// NewClientWithLS constructs a dispatch Client with a custom LSClient (e.g. for testing).
func NewClientWithLS(ls LSClient) *Client {
	return &Client{ls: ls}
}

// CallUnary forwards a unary RPC call with a 15s default timeout when ctx has no deadline.
func (c *Client) CallUnary(ctx context.Context, method string, payload any) (map[string]any, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
	}
	return c.ls.CallUnary(ctx, method, payload)
}

// CallStream forwards a streaming Connect-RPC call.
func (c *Client) CallStream(ctx context.Context, method string, payload any, onFrame func(agentls.ConnectFrame) error) error {
	return c.ls.CallStream(ctx, method, payload, onFrame)
}

// GetAvailableModels returns the models advertised by GetUserStatus.
func (c *Client) GetAvailableModels(ctx context.Context) ([]ModelInfo, error) {
	statusRes, err := c.CallUnary(ctx, "GetUserStatus", map[string]any{})
	if err != nil {
		return nil, err
	}
	userStatus := mapField(statusRes, "userStatus")
	configData := mapField(userStatus, "cascadeModelConfigData")
	clientConfigs, _ := configData["clientModelConfigs"].([]any)

	models := make([]ModelInfo, 0, len(clientConfigs))
	seen := make(map[string]struct{})
	for _, raw := range clientConfigs {
		cfg, ok := raw.(map[string]any)
		if !ok || cfg == nil {
			continue
		}
		mid := strField(cfg, "modelId")
		lbl := strField(cfg, "label")
		menum := strField(mapField(cfg, "modelOrAlias"), "model")
		if mid == "" || lbl == "" {
			continue
		}
		if _, dup := seen[mid]; dup {
			continue
		}
		seen[mid] = struct{}{}
		entry := ModelInfo{
			ID:        mid,
			Label:     lbl,
			ModelEnum: menum,
		}
		if rawQuota, ok := cfg["quotaInfo"].(map[string]any); ok && rawQuota != nil {
			q := &ModelQuota{}
			if rf, exists := rawQuota["remainingFraction"]; exists && rf != nil {
				if f, ok := toFloat(rf); ok {
					q.RemainingFraction = &f
				}
			}
			if rt, exists := rawQuota["resetTime"]; exists && rt != nil {
				s := fmt.Sprint(rt)
				q.ResetTime = &s
			}
			entry.Quota = q
		}
		models = append(models, entry)
	}
	return models, nil
}

// ResolveModelEnum resolves a model ID, label, or enum string into a model enum.
func (c *Client) ResolveModelEnum(ctx context.Context, model string) (string, error) {
	if strings.HasPrefix(model, "MODEL_") {
		return model, nil
	}
	models, err := c.GetAvailableModels(ctx)
	if err != nil {
		return "", err
	}
	needle := strings.TrimSpace(model)
	if needle != "" {
		for _, m := range models {
			if (strings.EqualFold(m.ID, needle) || strings.EqualFold(m.Label, needle)) && m.ModelEnum != "" {
				return m.ModelEnum, nil
			}
		}
		return "", fmt.Errorf("unknown model %q. Run 'agent-ctl models' to list options", model)
	}
	if len(models) > 0 && models[0].ModelEnum != "" {
		return models[0].ModelEnum, nil
	}
	return defaultModelEnum, nil
}

// StartCascade creates a new cascade session and returns (cascadeID, modelEnum, error).
func (c *Client) StartCascade(ctx context.Context, cwd, model string) (string, string, error) {
	projectID, err := c.ls.ResolveProjectIDForCWD(ctx, cwd)
	if err != nil {
		return "", "", err
	}
	modelEnum, err := c.ResolveModelEnum(ctx, model)
	if err != nil {
		return "", "", err
	}
	sid, err := c.ls.StartCascade(ctx, projectID, modelEnum, "")
	if err != nil {
		return "", "", err
	}
	return sid, modelEnum, nil
}

// SendMessage sends a user prompt and/or media attachments to a cascade.
func (c *Client) SendMessage(ctx context.Context, cascadeID, prompt string, opts SendMessageOptions) error {
	resolvedModel := opts.ModelEnum
	if resolvedModel == "" {
		var err error
		resolvedModel, err = c.ResolveModelEnum(ctx, "")
		if err != nil {
			return err
		}
	}
	trimmed := strings.TrimSpace(prompt)
	items := []map[string]any{}
	if trimmed != "" {
		items = append(items, map[string]any{"text": trimmed})
	}
	media, err := prepareMediaAttachments(opts.Attachments)
	if err != nil {
		return err
	}
	if len(items) == 0 && len(media) == 0 {
		return errors.New("prompt or attachment is required")
	}
	_, err = c.ls.SendUserCascadeMessage(ctx, cascadeID, items, media, resolvedModel)
	return err
}

// SendAgentMessage delivers an agent/system message via SendAgentMessage.
func (c *Client) SendAgentMessage(ctx context.Context, conversationID, content, senderID, displayTitle string) error {
	text := strings.TrimSpace(content)
	if text == "" {
		return errors.New("message content is required")
	}
	if senderID == "" {
		senderID = "agent-ctl"
	}
	_, err := c.ls.SendAgentMessage(ctx, conversationID, text, senderID, displayTitle)
	return err
}

// Cancel cancels an active cascade invocation.
func (c *Client) Cancel(ctx context.Context, cascadeID string) error {
	_, err := c.ls.CancelCascadeInvocation(ctx, cascadeID, true)
	return err
}

// ForceStopTree stops a conversation and its descendant subagent tree.
func (c *Client) ForceStopTree(ctx context.Context, conversationID string) ([]string, error) {
	res, err := c.ls.ForceStopCascadeTree(ctx, conversationID)
	if err != nil {
		return nil, err
	}
	stopped := make([]string, 0)
	if rawIDs, ok := res["stoppedConversationIds"].([]any); ok {
		for _, raw := range rawIDs {
			if s, ok := raw.(string); ok && s != "" {
				stopped = append(stopped, s)
			}
		}
	} else if strSlice, ok := res["stoppedConversationIds"].([]string); ok {
		for _, s := range strSlice {
			if s != "" {
				stopped = append(stopped, s)
			}
		}
	}
	return stopped, nil
}

// Fork forks an existing conversation at forkAtStep (or latest step when forkAtStep < 0).
func (c *Client) Fork(ctx context.Context, sourceCascadeID string, forkAtStep int) (map[string]any, error) {
	res, err := c.ls.ForkConversation(ctx, sourceCascadeID, forkAtStep)
	if err != nil {
		return nil, err
	}
	if strField(res, "newCascadeId") == "" {
		return nil, errors.New("ForkConversation returned empty newCascadeId")
	}
	return res, nil
}

// Rename updates a conversation's title annotation and returns the trimmed title.
func (c *Client) Rename(ctx context.Context, cascadeID, title string) (string, error) {
	cleanTitle := strings.TrimSpace(title)
	if cleanTitle == "" {
		return "", errors.New("cascade title cannot be empty")
	}
	if _, err := c.ls.RenameCascade(ctx, cascadeID, cleanTitle); err != nil {
		return "", err
	}
	return cleanTitle, nil
}

// SetArchived marks a conversation as archived or unarchived.
func (c *Client) SetArchived(ctx context.Context, cascadeID string, archived bool) error {
	_, err := c.ls.SetArchived(ctx, cascadeID, archived)
	return err
}

// GetModelResponse performs a stateless one-shot model generation call.
func (c *Client) GetModelResponse(ctx context.Context, prompt string, opts GetModelResponseOptions) (map[string]any, error) {
	media, err := prepareMediaAttachments(opts.Attachments)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(prompt) == "" && len(media) == 0 {
		return nil, errors.New("prompt or attachment is required")
	}
	modelEnum, err := c.ResolveModelEnum(ctx, opts.Model)
	if err != nil {
		return nil, err
	}
	if opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}
	return c.ls.GetModelResponse(ctx, agentls.GetModelResponseRequest{
		Prompt:        prompt,
		Model:         modelEnum,
		SystemPrompt:  opts.SystemPrompt,
		ThinkingLevel: opts.ThinkingLevel,
		Media:         media,
		Tools:         opts.Tools,
		ToolChoice:    opts.ToolChoice,
	})
}

// ListCascades lists top-level conversations matching the provided filters.
func (c *Client) ListCascades(ctx context.Context, opts ListOptions) ([]CascadeSummary, error) {
	var targetCWD string
	if opts.CWD != "" {
		targetCWD = agentls.ResolveCleanPath(opts.CWD)
	}

	summaries := make(map[string]map[string]any)
	listCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	err := c.ls.SubscribeSummaries(listCtx, func(frame agentls.ConnectFrame) error {
		updates, ok := frame.Payload["updates"].(map[string]any)
		if ok {
			for sid, rawSummary := range updates {
				if summary, ok := rawSummary.(map[string]any); ok && summary != nil {
					summaries[sid] = summary
				}
			}
		}
		if !ok || len(updates) < 100 {
			return errStopStream
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStopStream) {
		if !(errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && len(summaries) > 0) {
			return nil, err
		}
	}

	out := make([]CascadeSummary, 0, len(summaries))
	for sid, summary := range summaries {
		if !isTopLevelSummary(summary) {
			continue
		}
		sCWD := summaryCWD(summary)
		if targetCWD != "" && sCWD != targetCWD {
			continue
		}
		annotations := mapField(summary, "annotations")
		isArchived := boolField(annotations, "archived")
		if opts.ArchivedOnly && !isArchived {
			continue
		}
		if !opts.ArchivedOnly && !opts.IncludeArchived && isArchived {
			continue
		}
		status := strField(summary, "status")
		isRunning := agentls.IsRunningCascadeStatus(status)
		if opts.RunningOnly && !isRunning {
			continue
		}
		stepCount, _ := toInt(summary["stepCount"])
		out = append(out, CascadeSummary{
			CascadeID:    sid,
			Title:        summaryTitle(summary),
			CWD:          sCWD,
			Status:       status,
			IsRunning:    isRunning,
			IsArchived:   isArchived,
			StepCount:    stepCount,
			LastModified: strField(summary, "lastModifiedTime"),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LastModified != out[j].LastModified {
			return out[i].LastModified > out[j].LastModified
		}
		return out[i].CascadeID < out[j].CascadeID
	})
	return out, nil
}

type toolSig struct {
	status  string
	name    string
	summary string
}

type indexedStep struct {
	index int
	step  map[string]any
}

// StreamCascade streams incremental deltas for a cascade until its run finishes or pauses.
func (c *Client) StreamCascade(ctx context.Context, cascadeID string, opts StreamOptions, onChunk func(StreamChunk) error) error {
	if opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}

	printedThoughts := make(map[int]string)
	printedMessages := make(map[int]string)
	seenTools := make(map[int]toolSig)
	emittedErrors := make(map[int]bool)
	emittedWaiting := make(map[int]bool)

	seeded := !opts.SeedInitial
	readyFired := false
	sawRunning := opts.ExpectRun && opts.OnReady == nil
	currentStatus := ""
	fullyIdle := false

	subscriberID := "agent-ctl-" + agentls.NewUUIDv4()

	emit := func(chunk StreamChunk) error {
		if onChunk == nil {
			return nil
		}
		return onChunk(chunk)
	}

	err := c.ls.StreamAgentState(ctx, cascadeID, subscriberID, -80, func(frame agentls.ConnectFrame) error {
		update := frame.Payload
		if inner, ok := frame.Payload["update"].(map[string]any); ok && inner != nil {
			update = inner
		}
		rawStatus := strField(update, "status")
		hasStatus := rawStatus != ""
		if rawFI, ok := update["fullyIdle"].(bool); ok {
			fullyIdle = rawFI
		} else if hasStatus {
			fullyIdle = false
		}
		if hasStatus {
			currentStatus = rawStatus
			if agentls.IsRunningCascadeStatus(currentStatus) {
				sawRunning = true
			} else if opts.WaitFullyIdle && !fullyIdle {
				sawRunning = true
			}
		}

		mtu := mapField(update, "mainTrajectoryUpdate")
		su := mapField(mtu, "stepsUpdate")
		indices, _ := su["indices"].([]any)
		steps, _ := su["steps"].([]any)

		limit := len(indices)
		if len(steps) < limit {
			limit = len(steps)
		}
		pairs := make([]indexedStep, 0, limit)
		for i := 0; i < limit; i++ {
			idx, ok := toInt(indices[i])
			if !ok {
				continue
			}
			step, ok := steps[i].(map[string]any)
			if !ok || step == nil {
				continue
			}
			pairs = append(pairs, indexedStep{index: idx, step: step})
		}
		sort.SliceStable(pairs, func(i, j int) bool {
			return pairs[i].index < pairs[j].index
		})

		if !seeded {
			for _, p := range pairs {
				stype := strField(p.step, "type")
				switch stype {
				case "CORTEX_STEP_TYPE_PLANNER_RESPONSE":
					pr := mapField(p.step, "plannerResponse")
					printedThoughts[p.index] = strField(pr, "thinking")
					msg := strField(pr, "response")
					if msg == "" {
						msg = strField(pr, "modifiedResponse")
					}
					printedMessages[p.index] = msg
				case "CORTEX_STEP_TYPE_ERROR_MESSAGE":
					emittedErrors[p.index] = true
				default:
					tName, tSum := inferToolSummary(p.step)
					seenTools[p.index] = toolSig{
						status:  strField(p.step, "status"),
						name:    tName,
						summary: tSum,
					}
				}
			}
			seeded = true
			if !readyFired {
				readyFired = true
				if opts.OnReady != nil {
					if err := opts.OnReady(); err != nil {
						return err
					}
				}
			}
			return nil
		}

		if !readyFired {
			readyFired = true
			if opts.OnReady != nil {
				if err := opts.OnReady(); err != nil {
					return err
				}
				if !agentls.IsRunningCascadeStatus(currentStatus) {
					return nil
				}
			}
		}

		waitingHit := false
		for _, p := range pairs {
			stype := strField(p.step, "type")
			stepStatus := strField(p.step, "status")
			meta := mapField(p.step, "metadata")

			switch stype {
			case "CORTEX_STEP_TYPE_PLANNER_RESPONSE":
				pr := mapField(p.step, "plannerResponse")
				thinking := strField(pr, "thinking")
				if delta := computeDelta(printedThoughts[p.index], thinking); delta != "" {
					printedThoughts[p.index] = thinking
					if err := emit(StreamChunk{
						Kind:      "thought",
						CascadeID: cascadeID,
						StepIndex: p.index,
						Delta:     delta,
						Status:    stepStatus,
					}); err != nil {
						return err
					}
				}
				msg := strField(pr, "response")
				if msg == "" {
					msg = strField(pr, "modifiedResponse")
				}
				if delta := computeDelta(printedMessages[p.index], msg); delta != "" {
					printedMessages[p.index] = msg
					if err := emit(StreamChunk{
						Kind:      "message",
						CascadeID: cascadeID,
						StepIndex: p.index,
						Delta:     delta,
						Status:    stepStatus,
					}); err != nil {
						return err
					}
				}
			case "CORTEX_STEP_TYPE_ERROR_MESSAGE":
				if !emittedErrors[p.index] {
					emittedErrors[p.index] = true
					if err := emit(StreamChunk{
						Kind:      "error",
						CascadeID: cascadeID,
						StepIndex: p.index,
						Delta:     extractErrorText(p.step),
						Status:    "failed",
					}); err != nil {
						return err
					}
				}
			default:
				_, hasReqInteraction := p.step["requestedInteraction"]
				hasTool := len(mapField(meta, "toolCall")) > 0 || hasReqInteraction || hasToolPayloadKey(p.step)
				if hasTool && !isInternalIgnoredStepType(stype) {
					tName, tSum := inferToolSummary(p.step)
					sig := toolSig{status: stepStatus, name: tName, summary: tSum}
					if prev, ok := seenTools[p.index]; !ok || prev != sig {
						seenTools[p.index] = sig
						if err := emit(StreamChunk{
							Kind:      "tool",
							CascadeID: cascadeID,
							StepIndex: p.index,
							Delta:     tSum,
							Status:    stepStatus,
							Data:      map[string]any{"tool": tName, "summary": tSum},
						}); err != nil {
							return err
						}
					}
					if stepStatus == "CORTEX_STEP_STATUS_WAITING" && !emittedWaiting[p.index] {
						emittedWaiting[p.index] = true
						waitingHit = true
						waitDelta := tSum
						if waitDelta == "" {
							waitDelta = "Waiting for user interaction"
						}
						if err := emit(StreamChunk{
							Kind:      "waiting",
							CascadeID: cascadeID,
							StepIndex: p.index,
							Delta:     waitDelta,
							Status:    stepStatus,
						}); err != nil {
							return err
						}
					}
				}
			}
		}

		if waitingHit {
			if err := emit(StreamChunk{
				Kind:      "status",
				CascadeID: cascadeID,
				StepIndex: -1,
				Status:    "waiting",
				Data:      map[string]any{"is_running": false, "waiting": true},
			}); err != nil {
				return err
			}
			return errStopStream
		}

		idleDone := hasStatus && !agentls.IsRunningCascadeStatus(currentStatus)
		if opts.WaitFullyIdle {
			idleDone = idleDone && fullyIdle
		}
		if sawRunning && idleDone {
			if err := emit(StreamChunk{
				Kind:      "status",
				CascadeID: cascadeID,
				StepIndex: -1,
				Status:    "completed",
				Data: map[string]any{
					"is_running":     false,
					"cascade_status": currentStatus,
				},
			}); err != nil {
				return err
			}
			return errStopStream
		}
		return nil
	})
	if errors.Is(err, errStopStream) {
		return nil
	}
	if err != nil {
		return err
	}
	if opts.OnReady != nil && !readyFired {
		return errors.New("stream ended before ready")
	}
	return nil
}

func inferToolSummary(step map[string]any) (string, string) {
	meta := mapField(step, "metadata")
	tc := mapField(meta, "toolCall")
	name := strField(tc, "name")
	if name == "" {
		for _, key := range toolPayloadKeys {
			if _, ok := step[key]; ok {
				name = key
				break
			}
		}
	}
	if name == "" {
		t := strField(step, "type")
		if t == "" {
			t = "tool"
		}
		name = strings.ToLower(strings.TrimPrefix(t, "CORTEX_STEP_TYPE_"))
	}

	summary := strings.TrimSpace(strField(meta, "toolSummary"))
	if summary == "" {
		if rc := mapField(step, "runCommand"); len(rc) > 0 {
			summary = strings.TrimSpace(strField(rc, "commandLine"))
			if summary == "" {
				summary = strings.TrimSpace(strField(rc, "command"))
			}
		}
	}
	if summary == "" {
		if vf := mapField(step, "viewFile"); len(vf) > 0 {
			summary = strings.TrimSpace(strField(vf, "absolutePath"))
		}
	}
	if summary == "" {
		if ca := mapField(step, "codeAction"); len(ca) > 0 {
			summary = strings.TrimSpace(strField(ca, "description"))
		}
	}
	if summary == "" {
		if gen := mapField(step, "generic"); len(gen) > 0 {
			res := mapField(gen, "result")
			ri := mapField(res, "stepRenderInfo")
			summary = strings.TrimSpace(strField(ri, "title"))
		}
	}
	return name, summary
}

func extractErrorText(step map[string]any) string {
	errMap := mapField(mapField(step, "errorMessage"), "error")
	summary := strings.TrimSpace(strField(errMap, "userErrorMessage"))
	detail := strings.TrimSpace(strField(errMap, "shortError"))
	if detail == "" {
		detail = strings.TrimSpace(strField(errMap, "fullError"))
	}
	if summary != "" && detail != "" && detail != summary {
		return summary + "\n" + detail
	}
	if summary != "" {
		return summary
	}
	if detail != "" {
		return detail
	}
	return "Agent execution terminated due to error."
}

func summaryCWD(summary map[string]any) string {
	if workspaces, ok := summary["workspaces"].([]any); ok {
		for _, raw := range workspaces {
			if ws, ok := raw.(map[string]any); ok {
				uri := strField(ws, "workspaceFolderAbsoluteUri")
				if uri == "" {
					uri = strField(ws, "gitRootAbsoluteUri")
				}
				if strings.TrimSpace(uri) != "" {
					return agentls.FileURIToPath(uri)
				}
			}
		}
	}
	trajMeta := mapField(summary, "trajectoryMetadata")
	if uris, ok := trajMeta["workspaceUris"].([]any); ok {
		for _, raw := range uris {
			if uri, ok := raw.(string); ok && strings.TrimSpace(uri) != "" {
				return agentls.FileURIToPath(uri)
			}
		}
	}
	if workspaces, ok := trajMeta["workspaces"].([]any); ok {
		for _, raw := range workspaces {
			if ws, ok := raw.(map[string]any); ok {
				uri := strField(ws, "workspaceFolderAbsoluteUri")
				if uri == "" {
					uri = strField(ws, "gitRootAbsoluteUri")
				}
				if strings.TrimSpace(uri) != "" {
					return agentls.FileURIToPath(uri)
				}
			}
		}
	}
	return ""
}

func isTopLevelSummary(summary map[string]any) bool {
	if strField(summary, "parentCascadeId") != "" {
		return false
	}
	trajMeta := mapField(summary, "trajectoryMetadata")
	if strField(trajMeta, "parentConversationId") != "" {
		return false
	}
	trajType := strField(summary, "trajectoryType")
	return trajType == "" ||
		trajType == "CORTEX_TRAJECTORY_TYPE_UNSPECIFIED" ||
		trajType == "CORTEX_TRAJECTORY_TYPE_CASCADE"
}

func summaryTitle(summary map[string]any) string {
	ann := mapField(summary, "annotations")
	if t := strings.TrimSpace(strField(ann, "title")); t != "" {
		return t
	}
	if s := strings.TrimSpace(strField(summary, "summary")); s != "" {
		return s
	}
	return "Untitled Session"
}

func computeDelta(prev, current string) string {
	if current == "" || current == prev {
		return ""
	}
	if strings.HasPrefix(current, prev) {
		return current[len(prev):]
	}
	return current
}

func prepareMediaAttachments(paths []string) ([]map[string]any, error) {
	mediaItems := make([]map[string]any, 0, len(paths))
	for _, p := range paths {
		resolved := agentls.ResolveCleanPath(p)
		info, err := os.Stat(resolved)
		if err != nil || info.IsDir() {
			return nil, fmt.Errorf("attachment not found: %s", resolved)
		}
		data, err := os.ReadFile(resolved)
		if err != nil {
			return nil, fmt.Errorf("read attachment %s: %w", resolved, err)
		}
		mimeType := mime.TypeByExtension(filepath.Ext(resolved))
		if idx := strings.IndexByte(mimeType, ';'); idx != -1 {
			mimeType = strings.TrimSpace(mimeType[:idx])
		}
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
		mediaItems = append(mediaItems, map[string]any{
			"mimeType":    mimeType,
			"inlineData":  base64.StdEncoding.EncodeToString(data),
			"displayName": filepath.Base(resolved),
			"description": filepath.Base(resolved),
		})
	}
	return mediaItems, nil
}

func hasToolPayloadKey(step map[string]any) bool {
	for _, key := range toolPayloadKeys {
		if _, ok := step[key]; ok {
			return true
		}
	}
	return false
}

func isInternalIgnoredStepType(stype string) bool {
	_, ok := internalIgnoredStepTypes[stype]
	return ok
}

func mapField(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	sub, _ := m[key].(map[string]any)
	return sub
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func boolField(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	b, _ := m[key].(bool)
	return b
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil
	case string:
		i, err := strconv.Atoi(n)
		return i, err == nil
	default:
		return 0, false
	}
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
