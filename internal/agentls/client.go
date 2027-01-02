package agentls

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	LSSBasePath             = "/exa.language_server_pb.LanguageServerService"
	defaultUnaryTimeout     = 10 * time.Second
	defaultModelRespTimeout = 60 * time.Second
)

// HTTPStatusError represents a non-200 HTTP response from LanguageServerService.
type HTTPStatusError struct {
	Method     string
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	if e.Body != "" {
		return fmt.Sprintf("LS RPC %s failed (HTTP %d): %s", e.Method, e.StatusCode, e.Body)
	}
	return fmt.Sprintf("LS RPC %s failed (HTTP %d)", e.Method, e.StatusCode)
}

// UnaryFunc executes a unary Connect-RPC call.
type UnaryFunc func(ctx context.Context, method string, payload any) (map[string]any, error)

// StreamFunc executes a streaming Connect-RPC call.
type StreamFunc func(ctx context.Context, method string, payload any, onFrame func(ConnectFrame) error) error

// ClientOptions configures a LanguageServerService Connect-RPC Client.
type ClientOptions struct {
	DaemonDir    string
	CacheTTL     time.Duration
	HTTPClient   *http.Client
	StreamClient *http.Client
	Now          func() time.Time
	CallUnary    UnaryFunc
	CallStream   StreamFunc
}

// Client is a pure Connect-RPC transport and LSS API client against Antigravity Hub.
type Client struct {
	daemonDir    string
	cacheTTL     time.Duration
	httpClient   *http.Client
	streamClient *http.Client
	now          func() time.Time
	callUnary    UnaryFunc
	callStream   StreamFunc

	mu       sync.Mutex
	cached   *HubInfo
	cachedAt time.Time
}

// NewClient creates a new LanguageServerService client.
func NewClient(opts ClientOptions) *Client {
	ttl := opts.CacheTTL
	if ttl <= 0 {
		ttl = HubCacheTTL
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Transport: &http.Transport{
				Proxy: nil, // ignore ambient HTTP_PROXY for localhost Hub RPC
				DialContext: (&net.Dialer{
					Timeout: 5 * time.Second,
				}).DialContext,
			},
		}
	}
	streamClient := opts.StreamClient
	if streamClient == nil {
		streamClient = &http.Client{
			Transport: &http.Transport{
				Proxy: nil,
				DialContext: (&net.Dialer{
					Timeout: 5 * time.Second,
				}).DialContext,
			},
		}
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Client{
		daemonDir:    opts.DaemonDir,
		cacheTTL:     ttl,
		httpClient:   httpClient,
		streamClient: streamClient,
		now:          nowFn,
		callUnary:    opts.CallUnary,
		callStream:   opts.CallStream,
	}
}

// ResolveHub returns cached HubInfo if valid within CacheTTL, or rediscovers the Hub.
func (c *Client) ResolveHub(forceRefresh bool) (HubInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	if !forceRefresh && c.cached != nil && now.Sub(c.cachedAt) < c.cacheTTL {
		return *c.cached, nil
	}
	hub, err := DiscoverHub(c.daemonDir)
	if err != nil {
		c.cached = nil
		return HubInfo{}, err
	}
	c.cached = &hub
	c.cachedAt = now
	return hub, nil
}

// InvalidateHub clears the cached HubInfo.
func (c *Client) InvalidateHub() {
	c.mu.Lock()
	c.cached = nil
	c.mu.Unlock()
}

// CallUnary performs a Connect-RPC unary JSON POST call against LanguageServerService.
// Non-400/404 errors trigger one hub refresh and retry on the same path.
func (c *Client) CallUnary(ctx context.Context, method string, payload any) (map[string]any, error) {
	if c.callUnary != nil {
		return c.callUnary(ctx, method, payload)
	}
	if payload == nil {
		payload = map[string]any{}
	}
	rawBody, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal %s payload: %w", method, err)
	}

	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultUnaryTimeout)
		defer cancel()
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		hub, err := c.ResolveHub(attempt > 0)
		if err != nil {
			return nil, err
		}

		url := fmt.Sprintf("http://127.0.0.1:%s%s/%s", hub.Port, LSSBasePath, method)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(rawBody))
		if err != nil {
			return nil, fmt.Errorf("build %s request: %w", method, err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Connect-Protocol-Version", "1")
		req.Header.Set("x-codeium-csrf-token", hub.CSRFToken)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			c.InvalidateHub()
			lastErr = fmt.Errorf("LS RPC %s failed: %w", method, err)
			if ctx.Err() != nil {
				return nil, lastErr
			}
			continue
		}

		respBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			c.InvalidateHub()
			lastErr = fmt.Errorf("LS RPC %s read failed: %w", method, readErr)
			if ctx.Err() != nil {
				return nil, lastErr
			}
			continue
		}

		if resp.StatusCode != http.StatusOK {
			bodyText := strings.TrimSpace(string(respBytes))
			if bodyText == "" {
				bodyText = resp.Status
			}
			statusErr := &HTTPStatusError{
				Method:     method,
				StatusCode: resp.StatusCode,
				Body:       bodyText,
			}
			if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotFound {
				return nil, statusErr
			}
			c.InvalidateHub()
			lastErr = statusErr
			continue
		}

		trimmed := bytes.TrimSpace(respBytes)
		if len(trimmed) == 0 {
			return map[string]any{}, nil
		}
		var parsed map[string]any
		if err := json.Unmarshal(trimmed, &parsed); err != nil {
			c.InvalidateHub()
			lastErr = fmt.Errorf("LS RPC %s decode failed: %w", method, err)
			continue
		}
		if parsed == nil {
			parsed = map[string]any{}
		}
		return parsed, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("LS RPC %s failed", method)
	}
	return nil, lastErr
}

// CallStream performs a Connect-RPC streaming POST call (`application/connect+json`)
// and invokes onFrame for each data frame until EndStream or context cancellation.
// Dial and non-400/404 HTTP errors trigger one hub refresh and retry before any frame is yielded.
func (c *Client) CallStream(ctx context.Context, method string, payload any, onFrame func(ConnectFrame) error) error {
	if c.callStream != nil {
		return c.callStream(ctx, method, payload, onFrame)
	}
	framedReq, err := EncodeConnectFrame(0, payload)
	if err != nil {
		return fmt.Errorf("encode %s stream request: %w", method, err)
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		hub, err := c.ResolveHub(attempt > 0)
		if err != nil {
			return err
		}

		reqURL := fmt.Sprintf("http://127.0.0.1:%s%s/%s", hub.Port, LSSBasePath, method)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, bytes.NewReader(framedReq))
		if err != nil {
			return fmt.Errorf("build %s stream request: %w", method, err)
		}
		req.Header.Set("Content-Type", "application/connect+json")
		req.Header.Set("Connect-Protocol-Version", "1")
		req.Header.Set("Accept-Encoding", "identity")
		req.Header.Set("Connect-Accept-Encoding", "identity")
		req.Header.Set("x-codeium-csrf-token", hub.CSRFToken)

		resp, err := c.streamClient.Do(req)
		if err != nil {
			c.InvalidateHub()
			lastErr = fmt.Errorf("LS stream %s failed: %w", method, err)
			if ctx.Err() != nil {
				return lastErr
			}
			continue
		}

		if resp.StatusCode != http.StatusOK {
			errBody, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			bodyText := strings.TrimSpace(string(errBody))
			if bodyText == "" {
				bodyText = resp.Status
			}
			statusErr := &HTTPStatusError{
				Method:     method,
				StatusCode: resp.StatusCode,
				Body:       bodyText,
			}
			if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotFound {
				return statusErr
			}
			c.InvalidateHub()
			lastErr = statusErr
			continue
		}

		return readConnectStream(resp.Body, method, onFrame)
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("LS stream %s failed", method)
	}
	return lastErr
}

func readConnectStream(body io.ReadCloser, method string, onFrame func(ConnectFrame) error) error {
	defer body.Close()

	var buf []byte
	tmp := make([]byte, 32*1024)
	for {
		n, readErr := body.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			frames, rem, parseErr := ParseConnectFrames(buf)
			if parseErr != nil {
				return fmt.Errorf("LS stream %s parse: %w", method, parseErr)
			}
			buf = rem
			for _, frame := range frames {
				if frame.Flags&ConnectFlagEndStream != 0 {
					if errObj, ok := frame.Payload["error"]; ok && errObj != nil {
						return fmt.Errorf("LS stream %s error: %v", method, errObj)
					}
					return nil
				}
				if onFrame != nil {
					if err := onFrame(frame); err != nil {
						return err
					}
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if len(buf) > 0 {
					return fmt.Errorf("LS stream %s truncated: %w", method, io.ErrUnexpectedEOF)
				}
				return nil
			}
			return fmt.Errorf("LS stream %s read: %w", method, readErr)
		}
	}
}

// GetModelResponseRequest configures a stateless GetModelResponse RPC call.
type GetModelResponseRequest struct {
	Prompt        string
	Model         string
	SystemPrompt  string
	ThinkingLevel string
	Media         []map[string]any
	Tools         []map[string]any
	ToolChoice    map[string]any
}

// --- Mapped LanguageServerService RPC helpers ---

func (c *Client) GetUserStatus(ctx context.Context) (map[string]any, error) {
	return c.CallUnary(ctx, "GetUserStatus", map[string]any{})
}

func (c *Client) ListProjects(ctx context.Context) ([]string, error) {
	res, err := c.CallUnary(ctx, "ListProjects", map[string]any{})
	if err != nil {
		return nil, err
	}
	rawIDs, _ := res["projectIds"].([]any)
	ids := make([]string, 0, len(rawIDs))
	for _, item := range rawIDs {
		if item != nil {
			ids = append(ids, fmt.Sprint(item))
		}
	}
	return ids, nil
}

func (c *Client) ReadProjects(ctx context.Context, ids []string) ([]map[string]any, error) {
	if ids == nil {
		ids = []string{}
	}
	res, err := c.CallUnary(ctx, "ReadProjects", map[string]any{"ids": ids})
	if err != nil {
		return nil, err
	}
	rawProjects, _ := res["projects"].([]any)
	projects := make([]map[string]any, 0, len(rawProjects))
	for _, item := range rawProjects {
		if m, ok := item.(map[string]any); ok && m != nil {
			projects = append(projects, m)
		}
	}
	return projects, nil
}

func (c *Client) ResolveProjectIDForCWD(ctx context.Context, cwd string) (string, error) {
	resolved := ResolveCleanPath(cwd)
	pids, err := c.ListProjects(ctx)
	if err != nil {
		return "", err
	}
	if len(pids) == 0 {
		return "", fmt.Errorf("no Antigravity projects returned by LS for workspace %q", resolved)
	}
	projects, err := c.ReadProjects(ctx, pids)
	if err != nil {
		return "", err
	}
	for _, proj := range projects {
		pr, _ := proj["projectResources"].(map[string]any)
		resources, _ := pr["resources"].([]any)
		for _, item := range resources {
			resMap, ok := item.(map[string]any)
			if !ok {
				continue
			}
			fURI, _ := resMap["folderUri"].(string)
			if fURI == "" {
				if gf, ok := resMap["gitFolder"].(map[string]any); ok {
					fURI, _ = gf["folderUri"].(string)
				}
			}
			if fURI == "" {
				continue
			}
			fPath := FileURIToPath(fURI)
			if fPath == resolved {
				if id, _ := proj["id"].(string); id != "" {
					return id, nil
				}
			}
		}
	}
	return "", fmt.Errorf("no Antigravity project found matching cwd %q via LS", resolved)
}

// StartCascade creates a new cascade conversation and returns its cascade ID.
func (c *Client) StartCascade(ctx context.Context, projectID, modelEnum, cascadeID string) (string, error) {
	sid := cascadeID
	if sid == "" {
		sid = NewUUIDv4()
	}
	res, err := c.CallUnary(ctx, "StartCascade", map[string]any{
		"cascadeId":      sid,
		"source":         "CORTEX_TRAJECTORY_SOURCE_CASCADE_CLIENT",
		"workspaceUris":  []string{},
		"requestedModel": modelEnum,
		"projectEnvConfig": map[string]any{
			"projectId":                 projectID,
			"defaultProjectEnvironment": map[string]any{},
		},
		"metadata": map[string]any{
			"ideName":       "antigravity",
			"extensionName": "antigravity",
			"locale":        "en",
		},
	})
	if err != nil {
		return "", err
	}
	if id, ok := res["cascadeId"].(string); ok && id != "" {
		return id, nil
	}
	return sid, nil
}

// SendUserCascadeMessage dispatches a user turn to an existing cascade.
func (c *Client) SendUserCascadeMessage(ctx context.Context, cascadeID string, items, media []map[string]any, modelEnum string) (map[string]any, error) {
	if items == nil {
		items = []map[string]any{}
	}
	if media == nil {
		media = []map[string]any{}
	}
	return c.CallUnary(ctx, "SendUserCascadeMessage", map[string]any{
		"cascadeId": cascadeID,
		"items":     items,
		"media":     media,
		"cascadeConfig": map[string]any{
			"plannerConfig": map[string]any{
				"planModel":              modelEnum,
				"supportsLatexRendering": true,
				"conversational": map[string]any{
					"plannerMode": "CONVERSATIONAL_PLANNER_MODE_DEFAULT",
					"agenticMode": true,
				},
			},
			"executorConfig": map[string]any{
				"useCoreDirect": true,
			},
		},
		"deliveryStrategy": "MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION",
	})
}

func (c *Client) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) (map[string]any, error) {
	return c.CallUnary(ctx, "CancelCascadeInvocation", map[string]any{
		"cascadeId":           cascadeID,
		"killBackgroundTasks": killBackgroundTasks,
	})
}

func (c *Client) ForceStopCascadeTree(ctx context.Context, conversationID string) (map[string]any, error) {
	return c.CallUnary(ctx, "ForceStopCascadeTree", map[string]any{
		"conversationId": conversationID,
	})
}

func (c *Client) ForkConversation(ctx context.Context, sourceCascadeID string, forkAtStep int) (map[string]any, error) {
	payload := map[string]any{
		"sourceCascadeId": sourceCascadeID,
	}
	if forkAtStep >= 0 {
		payload["forkAtStepIndex"] = forkAtStep
	}
	return c.CallUnary(ctx, "ForkConversation", payload)
}

func (c *Client) UpdateConversationAnnotations(ctx context.Context, cascadeID string, annotations map[string]any, merge bool) (map[string]any, error) {
	return c.CallUnary(ctx, "UpdateConversationAnnotations", map[string]any{
		"cascadeId":        cascadeID,
		"annotations":      annotations,
		"mergeAnnotations": merge,
	})
}

// RenameCascade sets the conversation title annotation.
func (c *Client) RenameCascade(ctx context.Context, cascadeID, title string) (map[string]any, error) {
	cleanTitle := strings.TrimSpace(title)
	if cleanTitle == "" {
		return nil, errors.New("cascade title cannot be empty")
	}
	return c.UpdateConversationAnnotations(ctx, cascadeID, map[string]any{"title": cleanTitle}, true)
}

// SetArchived sets the conversation archived annotation.
func (c *Client) SetArchived(ctx context.Context, cascadeID string, archived bool) (map[string]any, error) {
	return c.UpdateConversationAnnotations(ctx, cascadeID, map[string]any{"archived": archived}, true)
}

func (c *Client) GetCascadeTrajectory(ctx context.Context, cascadeID string) (map[string]any, error) {
	return c.CallUnary(ctx, "GetCascadeTrajectory", map[string]any{
		"cascadeId": cascadeID,
	})
}

// GetModelResponse performs a stateless one-shot model generation call.
func (c *Client) GetModelResponse(ctx context.Context, req GetModelResponseRequest) (map[string]any, error) {
	payload := map[string]any{
		"prompt": req.Prompt,
		"model":  req.Model,
	}
	if req.SystemPrompt != "" {
		payload["systemPrompt"] = req.SystemPrompt
	}
	if req.ThinkingLevel != "" {
		payload["thinkingLevel"] = req.ThinkingLevel
	}
	if len(req.Media) > 0 {
		payload["media"] = req.Media
	}
	if len(req.Tools) > 0 {
		payload["tools"] = req.Tools
	}
	if len(req.ToolChoice) > 0 {
		payload["toolChoice"] = req.ToolChoice
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultModelRespTimeout)
		defer cancel()
	}
	return c.CallUnary(ctx, "GetModelResponse", payload)
}

func (c *Client) SendAgentMessage(ctx context.Context, recipient, content, senderID, displayTitle string) (map[string]any, error) {
	if senderID == "" {
		senderID = "agent-ctl"
	}
	payload := map[string]any{
		"recipient": recipient,
		"content":   content,
		"senderId":  senderID,
	}
	if displayTitle != "" {
		payload["displayTitle"] = displayTitle
	}
	return c.CallUnary(ctx, "SendAgentMessage", payload)
}

func (c *Client) SubscribeSummaries(ctx context.Context, onFrame func(ConnectFrame) error) error {
	return c.CallStream(ctx, "JetboxSubscribeToSummaries", map[string]any{}, onFrame)
}

// StreamAgentState subscribes to incremental trajectory updates for a cascade.
func (c *Client) StreamAgentState(ctx context.Context, cascadeID, subscriberID string, startIndex int, onFrame func(ConnectFrame) error) error {
	if subscriberID == "" {
		subscriberID = "agent-ctl-" + NewUUIDv4()
	}
	return c.CallStream(ctx, "StreamAgentStateUpdates", map[string]any{
		"conversationId": cascadeID,
		"subscriberId":   subscriberID,
		"initialStepsPageBounds": map[string]any{
			"startIndex": startIndex,
		},
		"trajectoryVerbosity": "CLIENT_TRAJECTORY_VERBOSITY_FULL",
	}, onFrame)
}

// FileURIToPath converts a file:// URI to a cleaned local filesystem path.
func FileURIToPath(uri string) string {
	raw := strings.TrimPrefix(uri, "file://")
	if unescaped, err := url.PathUnescape(raw); err == nil {
		raw = unescaped
	}
	return ResolveCleanPath(raw)
}

// ResolveCleanPath expands leading ~/, resolves symlinks when possible, and cleans the path.
func ResolveCleanPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if p == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			p = home
		}
	} else if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			p = filepath.Join(home, p[2:])
		}
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if realPath, err := filepath.EvalSymlinks(abs); err == nil {
		return realPath
	}
	return abs
}

// NewUUIDv4 generates a random RFC 4122 version 4 UUID string.
func NewUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
