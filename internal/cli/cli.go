// Package cli implements the agent-ctl command-line interface.
package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"agent-ctl/internal/dispatch"
)

// Options configures CLI I/O and injectable dependencies for testing.
type Options struct {
	Stdin      io.Reader
	Stdout     io.Writer
	Stderr     io.Writer
	IsStdinTTY func() bool
	HomeDir    string
	Getwd      func() (string, error)
	NewClient  func(hubConfig string) *dispatch.Client
	NotifyCtx  func(parent context.Context) (context.Context, context.CancelFunc)
}

type runner struct {
	stdin      io.Reader
	stdout     io.Writer
	stderr     io.Writer
	isStdinTTY func() bool
	homeDir    string
	getwd      func() (string, error)
	newClient  func(hubConfig string) *dispatch.Client
	notifyCtx  func(parent context.Context) (context.Context, context.CancelFunc)
}

func newRunner(opts Options) *runner {
	in := opts.Stdin
	if in == nil {
		in = os.Stdin
	}
	out := opts.Stdout
	if out == nil {
		out = os.Stdout
	}
	errOut := opts.Stderr
	if errOut == nil {
		errOut = os.Stderr
	}
	ttyFn := opts.IsStdinTTY
	if ttyFn == nil {
		ttyFn = func() bool {
			f, ok := in.(*os.File)
			if !ok {
				return false
			}
			info, err := f.Stat()
			if err != nil {
				return false
			}
			return (info.Mode() & os.ModeCharDevice) != 0
		}
	}
	home := opts.HomeDir
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	getwd := opts.Getwd
	if getwd == nil {
		getwd = os.Getwd
	}
	newClient := opts.NewClient
	if newClient == nil {
		newClient = func(hubConfig string) *dispatch.Client {
			return dispatch.NewClient(expandHubPath(hubConfig, home))
		}
	}
	notifyCtx := opts.NotifyCtx
	if notifyCtx == nil {
		notifyCtx = func(parent context.Context) (context.Context, context.CancelFunc) {
			return signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
		}
	}
	return &runner{
		stdin:      in,
		stdout:     out,
		stderr:     errOut,
		isStdinTTY: ttyFn,
		homeDir:    home,
		getwd:      getwd,
		newClient:  newClient,
		notifyCtx:  notifyCtx,
	}
}

// Run executes the agent-ctl CLI with args and returns a process exit code.
func Run(args []string, opts Options) int {
	r := newRunner(opts)
	if len(args) == 0 {
		r.printUsage(r.stderr)
		fmt.Fprintln(r.stderr, "error: subcommand is required")
		return 2
	}

	sub := args[0]
	rest := args[1:]

	switch sub {
	case "-h", "--help", "help":
		r.printUsage(r.stdout)
		return 0
	case "new":
		return r.cmdNew(rest)
	case "send":
		return r.cmdSend(rest)
	case "watch":
		return r.cmdWatch(rest)
	case "list":
		return r.cmdList(rest)
	case "rename":
		return r.cmdRename(rest)
	case "archive":
		return r.cmdArchive(rest)
	case "unarchive":
		return r.cmdUnarchive(rest)
	case "call":
		return r.cmdCall(rest)
	case "models":
		return r.cmdModels(rest)
	case "agents":
		return r.cmdAgents(rest)
	case "cancel":
		return r.cmdCancel(rest)
	case "fork":
		return r.cmdFork(rest)
	default:
		r.printUsage(r.stderr)
		fmt.Fprintf(r.stderr, "error: unknown command or flag: %s\n", sub)
		return 2
	}
}

func (r *runner) printUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: agent-ctl [-h] <command> ...")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Manage Antigravity conversations and run stateless model calls.")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "commands:")
	fmt.Fprintln(w, "  new        Create a new conversation (optionally send a prompt and set title after send)")
	fmt.Fprintln(w, "  send       Send a prompt to an existing or new conversation")
	fmt.Fprintln(w, "  watch      Attach to a conversation and stream until its active run finishes")
	fmt.Fprintln(w, "  list       List conversations from the Language Server")
	fmt.Fprintln(w, "  rename     Set a conversation title")
	fmt.Fprintln(w, "  archive    Archive a conversation")
	fmt.Fprintln(w, "  unarchive  Unarchive a conversation")
	fmt.Fprintln(w, "  call       Stateless one-shot model call without a conversation (GetModelResponse)")
	fmt.Fprintln(w, "  models     List available models")
	fmt.Fprintln(w, "  agents     List available custom agents")
	fmt.Fprintln(w, "  cancel     Cancel a conversation's active run (or tree with --tree)")
	fmt.Fprintln(w, "  fork       Fork an existing conversation")
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

type boolFlag interface {
	flag.Value
	IsBoolFlag() bool
}

type streamFlags struct {
	timeout           float64
	thinking          bool
	noTools           bool
	cancelOnInterrupt bool
	fullyIdle         bool
}

type commonFlags struct {
	hubConfig string
	jsonMode  bool
}

func addStreamFlags(fs *flag.FlagSet, sf *streamFlags) {
	fs.Float64Var(&sf.timeout, "timeout", 0, "Max seconds to wait for completion")
	fs.BoolVar(&sf.thinking, "thinking", false, "Stream model thinking deltas to stderr")
	fs.BoolVar(&sf.noTools, "no-tools", false, "Suppress tool progress lines on stderr")
	fs.BoolVar(&sf.cancelOnInterrupt, "cancel-on-interrupt", false, "Cancel the active run if interrupted with Ctrl-C")
	fs.BoolVar(&sf.fullyIdle, "fully-idle", false, "Wait until all non-daemon background tasks and subagents finish (fullyIdle=true)")
}

func addCommonFlags(fs *flag.FlagSet, cf *commonFlags) {
	fs.StringVar(&cf.hubConfig, "hub-config", "", "Path to LS hub config lockfile (hub_*.json) or daemon dir")
	fs.BoolVar(&cf.jsonMode, "json", false, "Emit JSON / NDJSON output")
}

func (r *runner) parseFlags(fs *flag.FlagSet, args []string) (int, bool) {
	var errBuf bytes.Buffer
	fs.SetOutput(&errBuf)

	valueFlags := make(map[string]bool)
	fs.VisitAll(func(f *flag.Flag) {
		if bf, ok := f.Value.(boolFlag); ok && bf.IsBoolFlag() {
			return
		}
		valueFlags[f.Name] = true
	})

	reordered := reorderFlags(args, valueFlags)
	if err := fs.Parse(reordered); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(r.stdout)
			fs.Usage()
			return 0, false
		}
		fmt.Fprint(r.stderr, errBuf.String())
		return 2, false
	}
	return 0, true
}

// reorderFlags moves flag tokens (including those following positional arguments) before positionals
// so flag.FlagSet supports argparse-style mixed positional and flag arguments.
// Bare "-" is treated as a positional argument (for stdin prompts).
func reorderFlags(args []string, valueFlags map[string]bool) []string {
	var flags, pos []string
	sawTerminator := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			sawTerminator = true
			pos = append(pos, args[i+1:]...)
			break
		}
		if strings.HasPrefix(a, "-") && len(a) > 1 {
			flags = append(flags, a)
			name := strings.TrimLeft(a, "-")
			if eq := strings.IndexByte(name, '='); eq != -1 {
				continue
			}
			if valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, a)
	}
	if sawTerminator {
		flags = append(flags, "--")
	}
	return append(flags, pos...)
}

func (r *runner) makeClient(hubConfig string) *dispatch.Client {
	return r.newClient(expandHubPath(hubConfig, r.homeDir))
}

func expandHubPath(p, homeDir string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if p == "~" && homeDir != "" {
		return homeDir
	}
	if strings.HasPrefix(p, "~/") && homeDir != "" {
		return filepath.Join(homeDir, p[2:])
	}
	return p
}

func (r *runner) readPrompt(pos []string) (string, error) {
	var raw string
	hasPos := len(pos) > 0
	if hasPos {
		raw = pos[0]
	}
	if raw == "-" || (!hasPos && !r.isStdinTTY()) {
		data, err := io.ReadAll(r.stdin)
		if err != nil {
			return "", err
		}
		return string(data), nil
	}
	return raw, nil
}

func (r *runner) fail(err error) int {
	fmt.Fprintf(r.stderr, "Error: %v\n", err)
	return 1
}

func (r *runner) usageError(fs *flag.FlagSet, msg string) int {
	fmt.Fprintf(r.stderr, "error: %s\n", msg)
	fs.SetOutput(r.stderr)
	fs.Usage()
	return 2
}

func emitJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func emitPrettyJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func formatToolStatus(status string) string {
	s := strings.ToLower(strings.TrimPrefix(status, "CORTEX_STEP_STATUS_"))
	if s == "" {
		return "running"
	}
	return s
}

func (r *runner) streamAndPrint(
	ctx context.Context,
	client *dispatch.Client,
	conversationID string,
	streamOpts dispatch.StreamOptions,
	sf streamFlags,
	jsonMode bool,
) (int, error) {
	sawError := false
	sawWaiting := false
	wroteStdout := false
	lastWasThought := false
	if sf.fullyIdle {
		streamOpts.WaitFullyIdle = true
	}

	err := client.StreamCascade(ctx, conversationID, streamOpts, func(chunk dispatch.StreamChunk) error {
		if jsonMode {
			emitJSON(r.stdout, chunk)
			switch chunk.Kind {
			case "error":
				sawError = true
			case "waiting":
				sawWaiting = true
			}
			return nil
		}

		switch chunk.Kind {
		case "thought":
			if sf.thinking && chunk.Delta != "" {
				if !lastWasThought {
					fmt.Fprint(r.stderr, "[thinking] ")
				}
				fmt.Fprint(r.stderr, chunk.Delta)
				lastWasThought = true
			}
		case "message":
			if lastWasThought {
				fmt.Fprintln(r.stderr)
				lastWasThought = false
			}
			if chunk.Delta != "" {
				fmt.Fprint(r.stdout, chunk.Delta)
				wroteStdout = true
			}
		case "tool":
			if !sf.noTools {
				if lastWasThought {
					fmt.Fprintln(r.stderr)
					lastWasThought = false
				}
				tName := "tool"
				if n, ok := chunk.Data["tool"].(string); ok && n != "" {
					tName = n
				}
				tStat := formatToolStatus(chunk.Status)
				detail := ""
				if chunk.Delta != "" {
					detail = ": " + chunk.Delta
				}
				fmt.Fprintf(r.stderr, "[tool:%s] %s%s\n", tStat, tName, detail)
			}
		case "error":
			sawError = true
			if lastWasThought {
				fmt.Fprintln(r.stderr)
				lastWasThought = false
			}
			fmt.Fprintf(r.stderr, "\n[error] %s\n", chunk.Delta)
		case "waiting":
			sawWaiting = true
			if lastWasThought {
				fmt.Fprintln(r.stderr)
				lastWasThought = false
			}
			fmt.Fprintf(r.stderr, "\n[waiting] %s\n", chunk.Delta)
		}
		return nil
	})
	if err != nil {
		return 1, err
	}

	if !jsonMode {
		if lastWasThought {
			fmt.Fprintln(r.stderr)
		}
		if wroteStdout {
			fmt.Fprintln(r.stdout)
		}
	}

	if sawError {
		return 1, nil
	}
	if sawWaiting {
		return 2, nil
	}
	return 0, nil
}

func (r *runner) handleStreamError(err error, sigCtx context.Context, client *dispatch.Client, conversationID string, sf streamFlags) int {
	if sigCtx.Err() != nil || errors.Is(err, context.Canceled) {
		if sf.cancelOnInterrupt {
			cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Cancel(cancelCtx, conversationID)
			fmt.Fprintf(r.stderr, "\n[cancelled] %s\n", conversationID)
		}
		return 130
	}
	if errors.Is(err, context.DeadlineExceeded) {
		fmt.Fprintf(r.stderr, "\n[timeout] Conversation %s did not finish within %gs\n", conversationID, sf.timeout)
		return 124
	}
	return r.fail(err)
}

func timeoutDuration(seconds float64) time.Duration {
	if seconds <= 0 {
		return 0
	}
	return time.Duration(seconds * float64(time.Second))
}

func (r *runner) cmdNew(args []string) int {
	fs := flag.NewFlagSet("new", flag.ContinueOnError)
	var workspace, model, title, agentName string
	var attach stringSliceFlag
	var wait bool
	var sf streamFlags
	var cf commonFlags

	fs.StringVar(&workspace, "workspace", "", "Workspace directory for the new conversation (defaults to current directory)")
	fs.StringVar(&model, "model", "", "Model ID, label, or enum")
	fs.StringVar(&agentName, "agent", "", "Custom agent name or .md path (prepends instructions to prompt)")
	fs.StringVar(&title, "title", "", "Title to set (applied after send if a prompt is given)")
	fs.Var(&attach, "attach", "File path to attach (repeatable)")
	fs.BoolVar(&wait, "wait", false, "Wait for completion while streaming incremental output")
	addStreamFlags(fs, &sf)
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 1 {
		return r.usageError(fs, "expected at most 1 positional argument [prompt]")
	}

	prompt, err := r.readPrompt(fs.Args())
	if err != nil {
		return r.fail(err)
	}
	hasPayload := strings.TrimSpace(prompt) != "" || len(attach) > 0
	cwd := workspace
	if cwd == "" {
		var wdErr error
		cwd, wdErr = r.getwd()
		if wdErr != nil {
			return r.fail(wdErr)
		}
	}
	if agentName != "" {
		agentDef, err := ResolveAgent(agentName, cwd, r.homeDir)
		if err != nil {
			return r.fail(err)
		}
		prompt = applyAgentToPrompt(agentDef, prompt)
		hasPayload = strings.TrimSpace(prompt) != "" || len(attach) > 0
	}

	client := r.makeClient(cf.hubConfig)
	ctx := context.Background()
	conversationID, modelEnum, err := client.StartCascade(ctx, cwd, model)
	if err != nil {
		return r.fail(err)
	}

	applyTitle := func() (string, error) {
		if strings.TrimSpace(title) != "" {
			return client.Rename(ctx, conversationID, title)
		}
		return "", nil
	}

	if !hasPayload {
		appliedTitle, err := applyTitle()
		if err != nil {
			return r.fail(err)
		}
		if cf.jsonMode {
			payload := map[string]any{
				"type":            "created",
				"conversation_id": conversationID,
			}
			if appliedTitle != "" {
				payload["title"] = appliedTitle
			}
			emitJSON(r.stdout, payload)
		} else {
			fmt.Fprintln(r.stdout, conversationID)
		}
		return 0
	}

	sendFn := func() error {
		return client.SendMessage(ctx, conversationID, prompt, dispatch.SendMessageOptions{
			Attachments: attach,
			ModelEnum:   modelEnum,
		})
	}

	if !wait {
		if err := sendFn(); err != nil {
			return r.fail(err)
		}
		appliedTitle, err := applyTitle()
		if err != nil {
			return r.fail(err)
		}
		if cf.jsonMode {
			payload := map[string]any{
				"type":            "created",
				"conversation_id": conversationID,
				"sent":            true,
			}
			if appliedTitle != "" {
				payload["title"] = appliedTitle
			}
			emitJSON(r.stdout, payload)
		} else {
			fmt.Fprintln(r.stdout, conversationID)
		}
		return 0
	}

	if cf.jsonMode {
		emitJSON(r.stdout, map[string]any{
			"type":            "created",
			"conversation_id": conversationID,
			"sent":            true,
		})
	} else {
		fmt.Fprintf(r.stderr, "[conversation] %s\n", conversationID)
	}

	sigCtx, stop := r.notifyCtx(ctx)
	defer stop()

	onReady := func() error {
		if err := sendFn(); err != nil {
			return err
		}
		_, _ = applyTitle()
		return nil
	}

	rc, err := r.streamAndPrint(sigCtx, client, conversationID, dispatch.StreamOptions{
		OnReady:     onReady,
		SeedInitial: false,
		ExpectRun:   true,
		Timeout:     timeoutDuration(sf.timeout),
	}, sf, cf.jsonMode)
	if err != nil {
		_, _ = applyTitle()
		return r.handleStreamError(err, sigCtx, client, conversationID, sf)
	}
	if _, err := applyTitle(); err != nil {
		return r.fail(err)
	}
	return rc
}

func (r *runner) cmdSend(args []string) int {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	var conversation, workspace, model, sender, title, agentName string
	var attach stringSliceFlag
	var system, wait bool
	var sf streamFlags
	var cf commonFlags

	fs.StringVar(&conversation, "conversation", "", "Existing conversation ID to target (starts a new one if omitted)")
	fs.StringVar(&workspace, "workspace", "", "Workspace directory when starting a new conversation")
	fs.StringVar(&model, "model", "", "Model ID, label, or enum")
	fs.StringVar(&agentName, "agent", "", "Custom agent name or .md path (prepends instructions to prompt)")
	fs.Var(&attach, "attach", "File path to attach (repeatable)")
	fs.BoolVar(&system, "system", false, "Send as a native system/agent message via SendAgentMessage instead of a user turn")
	fs.StringVar(&sender, "sender", "agent-ctl", "Sender ID when using --system (default: agent-ctl)")
	fs.StringVar(&title, "title", "", "Display title when using --system")
	fs.BoolVar(&wait, "wait", false, "Wait for completion while streaming incremental output")
	addStreamFlags(fs, &sf)
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 1 {
		return r.usageError(fs, "expected at most 1 positional argument [prompt]")
	}

	prompt, err := r.readPrompt(fs.Args())
	if err != nil {
		return r.fail(err)
	}
	if system && len(attach) > 0 {
		return r.fail(errors.New("--attach is not supported with --system"))
	}
	if system && agentName != "" {
		return r.fail(errors.New("--agent is not supported with --system"))
	}
	if agentName != "" {
		lookupDir := workspace
		if lookupDir == "" {
			lookupDir, _ = r.getwd()
		}
		agentDef, err := ResolveAgent(agentName, lookupDir, r.homeDir)
		if err != nil {
			return r.fail(err)
		}
		prompt = applyAgentToPrompt(agentDef, prompt)
	}
	if strings.TrimSpace(prompt) == "" && len(attach) == 0 {
		return r.fail(errors.New("a prompt or --attach file is required"))
	}

	client := r.makeClient(cf.hubConfig)
	ctx := context.Background()

	var conversationID, modelEnum string
	var created bool
	if conversation != "" {
		conversationID = conversation
		if model != "" && !system {
			modelEnum, err = client.ResolveModelEnum(ctx, model)
			if err != nil {
				return r.fail(err)
			}
		}
	} else {
		cwd := workspace
		if cwd == "" {
			var wdErr error
			cwd, wdErr = r.getwd()
			if wdErr != nil {
				return r.fail(wdErr)
			}
		}
		conversationID, modelEnum, err = client.StartCascade(ctx, cwd, model)
		if err != nil {
			return r.fail(err)
		}
		created = true
	}

	sendFn := func() error {
		if system {
			return client.SendAgentMessage(ctx, conversationID, prompt, sender, title)
		}
		return client.SendMessage(ctx, conversationID, prompt, dispatch.SendMessageOptions{
			Attachments: attach,
			ModelEnum:   modelEnum,
		})
	}

	if !wait {
		if err := sendFn(); err != nil {
			return r.fail(err)
		}
		if cf.jsonMode {
			emitJSON(r.stdout, map[string]any{
				"type":            "sent",
				"conversation_id": conversationID,
				"created":         created,
			})
		} else {
			fmt.Fprintln(r.stdout, conversationID)
		}
		return 0
	}

	if cf.jsonMode {
		emitJSON(r.stdout, map[string]any{
			"type":            "sent",
			"conversation_id": conversationID,
			"created":         created,
		})
	} else {
		fmt.Fprintf(r.stderr, "[conversation] %s\n", conversationID)
	}

	sigCtx, stop := r.notifyCtx(ctx)
	defer stop()

	rc, err := r.streamAndPrint(sigCtx, client, conversationID, dispatch.StreamOptions{
		OnReady:     sendFn,
		SeedInitial: !created,
		ExpectRun:   true,
		Timeout:     timeoutDuration(sf.timeout),
	}, sf, cf.jsonMode)
	if err != nil {
		return r.handleStreamError(err, sigCtx, client, conversationID, sf)
	}
	return rc
}

func (r *runner) cmdWatch(args []string) int {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	var sf streamFlags
	var cf commonFlags
	addStreamFlags(fs, &sf)
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 1 {
		return r.usageError(fs, "conversation_id is required")
	}
	conversationID := fs.Arg(0)

	client := r.makeClient(cf.hubConfig)
	sigCtx, stop := r.notifyCtx(context.Background())
	defer stop()

	rc, err := r.streamAndPrint(sigCtx, client, conversationID, dispatch.StreamOptions{
		SeedInitial: false,
		ExpectRun:   true,
		Timeout:     timeoutDuration(sf.timeout),
	}, sf, cf.jsonMode)
	if err != nil {
		return r.handleStreamError(err, sigCtx, client, conversationID, sf)
	}
	return rc
}

func (r *runner) cmdList(args []string) int {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	var workspace string
	var all, includeArchived, archived, running bool
	var limit int
	var cf commonFlags

	fs.StringVar(&workspace, "workspace", "", "Filter by workspace path")
	fs.BoolVar(&all, "all", false, "Show conversations across all workspaces including archived")
	fs.BoolVar(&includeArchived, "include-archived", false, "Include archived conversations")
	fs.BoolVar(&archived, "archived", false, "Show only archived conversations")
	fs.BoolVar(&running, "running", false, "Show only conversations with an active run")
	fs.IntVar(&limit, "limit", 30, "Max conversations to display (0 for all, default: 30)")
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return r.usageError(fs, "list does not accept positional arguments")
	}

	cwd := workspace
	if all {
		cwd = ""
	}
	client := r.makeClient(cf.hubConfig)
	items, err := client.ListCascades(context.Background(), dispatch.ListOptions{
		CWD:             cwd,
		RunningOnly:     running,
		IncludeArchived: all || includeArchived,
		ArchivedOnly:    archived,
	})
	if err != nil {
		return r.fail(err)
	}
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	if cf.jsonMode {
		emitPrettyJSON(r.stdout, items)
		return 0
	}
	if len(items) == 0 {
		fmt.Fprintln(r.stdout, "No conversations found.")
		return 0
	}
	for _, item := range items {
		state := "idle"
		if item.IsRunning {
			state = "running"
		}
		if item.IsArchived {
			state += ",archived"
		}
		fmt.Fprintf(r.stdout, "%s  [%s]  (%d steps)  %s  %s\n", item.CascadeID, state, item.StepCount, item.Title, item.CWD)
	}
	return 0
}

func (r *runner) cmdRename(args []string) int {
	fs := flag.NewFlagSet("rename", flag.ContinueOnError)
	var cf commonFlags
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 2 {
		return r.usageError(fs, "conversation_id and title are required")
	}
	conversationID := fs.Arg(0)
	rawTitle := fs.Arg(1)

	client := r.makeClient(cf.hubConfig)
	title, err := client.Rename(context.Background(), conversationID, rawTitle)
	if err != nil {
		return r.fail(err)
	}
	if cf.jsonMode {
		emitJSON(r.stdout, map[string]any{
			"type":            "renamed",
			"conversation_id": conversationID,
			"title":           title,
		})
	} else {
		fmt.Fprintf(r.stdout, "Renamed %s -> %s\n", conversationID, title)
	}
	return 0
}

func (r *runner) cmdArchive(args []string) int {
	return r.cmdSetArchived("archive", true, args)
}

func (r *runner) cmdUnarchive(args []string) int {
	return r.cmdSetArchived("unarchive", false, args)
}

func (r *runner) cmdSetArchived(name string, archived bool, args []string) int {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	var cf commonFlags
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 1 {
		return r.usageError(fs, "conversation_id is required")
	}
	conversationID := fs.Arg(0)

	client := r.makeClient(cf.hubConfig)
	if err := client.SetArchived(context.Background(), conversationID, archived); err != nil {
		return r.fail(err)
	}
	if cf.jsonMode {
		emitJSON(r.stdout, map[string]any{
			"type":            name + "d",
			"conversation_id": conversationID,
			"archived":        archived,
		})
	} else if archived {
		fmt.Fprintf(r.stdout, "Archived %s\n", conversationID)
	} else {
		fmt.Fprintf(r.stdout, "Unarchived %s\n", conversationID)
	}
	return 0
}

func (r *runner) cmdCancel(args []string) int {
	fs := flag.NewFlagSet("cancel", flag.ContinueOnError)
	var tree bool
	var cf commonFlags
	fs.BoolVar(&tree, "tree", false, "Force stop the conversation and its descendant subagent tree")
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 1 {
		return r.usageError(fs, "conversation_id is required")
	}
	conversationID := fs.Arg(0)

	client := r.makeClient(cf.hubConfig)
	if tree {
		stopped, err := client.ForceStopTree(context.Background(), conversationID)
		if err != nil {
			return r.fail(err)
		}
		if cf.jsonMode {
			emitJSON(r.stdout, map[string]any{
				"type":                     "cancelled_tree",
				"conversation_id":          conversationID,
				"stopped_conversation_ids": stopped,
			})
		} else if len(stopped) == 0 {
			fmt.Fprintf(r.stdout, "Force-stopped tree %s (0 conversations stopped)\n", conversationID)
		} else {
			fmt.Fprintf(r.stdout, "Force-stopped tree %s (%d stopped: %s)\n", conversationID, len(stopped), strings.Join(stopped, ", "))
		}
		return 0
	}
	if err := client.Cancel(context.Background(), conversationID); err != nil {
		return r.fail(err)
	}
	if cf.jsonMode {
		emitJSON(r.stdout, map[string]any{
			"type":            "cancelled",
			"conversation_id": conversationID,
		})
	} else {
		fmt.Fprintf(r.stdout, "Cancelled %s\n", conversationID)
	}
	return 0
}

func (r *runner) cmdFork(args []string) int {
	fs := flag.NewFlagSet("fork", flag.ContinueOnError)
	var step int
	var cf commonFlags
	fs.IntVar(&step, "step", -1, "Step index to fork at (-1 = latest step)")
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 1 {
		return r.usageError(fs, "conversation_id is required")
	}
	if step < -1 {
		return r.usageError(fs, "--step must be >= -1")
	}
	conversationID := fs.Arg(0)

	client := r.makeClient(cf.hubConfig)
	res, err := client.Fork(context.Background(), conversationID, step)
	if err != nil {
		return r.fail(err)
	}
	if cf.jsonMode {
		emitPrettyJSON(r.stdout, res)
		return 0
	}
	newID, _ := res["newCascadeId"].(string)
	fmt.Fprintln(r.stdout, newID)
	return 0
}

func (r *runner) cmdModels(args []string) int {
	fs := flag.NewFlagSet("models", flag.ContinueOnError)
	var cf commonFlags
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return r.usageError(fs, "models does not accept positional arguments")
	}

	client := r.makeClient(cf.hubConfig)
	models, err := client.GetAvailableModels(context.Background())
	if err != nil {
		return r.fail(err)
	}
	if cf.jsonMode {
		emitPrettyJSON(r.stdout, models)
		return 0
	}
	for _, m := range models {
		quotaStr := "-"
		if m.Quota != nil && m.Quota.RemainingFraction != nil {
			quotaStr = fmt.Sprintf("%.1f%%", *m.Quota.RemainingFraction*100)
			if m.Quota.ResetTime != nil && *m.Quota.ResetTime != "" {
				quotaStr += fmt.Sprintf(" (reset %s)", *m.Quota.ResetTime)
			}
		}
		fmt.Fprintf(r.stdout, "%s\t%s\t%s\t%s\n", m.ID, m.Label, m.ModelEnum, quotaStr)
	}
	return 0
}

func (r *runner) cmdAgents(args []string) int {
	fs := flag.NewFlagSet("agents", flag.ContinueOnError)
	var workspace string
	var cf commonFlags
	fs.StringVar(&workspace, "workspace", "", "Workspace directory to scan for custom agents")
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return r.usageError(fs, "agents does not accept positional arguments")
	}

	cwd := workspace
	if cwd == "" {
		cwd, _ = r.getwd()
	}
	agents := DiscoverAgents(cwd, r.homeDir)
	if cf.jsonMode {
		if agents == nil {
			agents = []AgentDef{}
		}
		emitPrettyJSON(r.stdout, agents)
		return 0
	}
	if len(agents) == 0 {
		fmt.Fprintln(r.stdout, "No custom agents found.")
		return 0
	}
	for _, a := range agents {
		desc := a.Description
		if desc == "" {
			desc = "-"
		}
		fmt.Fprintf(r.stdout, "%s\t%s\t%s\n", a.Name, desc, a.Source)
	}
	return 0
}

func (r *runner) cmdCall(args []string) int {
	fs := flag.NewFlagSet("call", flag.ContinueOnError)
	var model, system, agentName, toolsArg, toolName, thinkingLevel string
	var attach stringSliceFlag
	var timeout float64
	var cf commonFlags

	fs.StringVar(&model, "model", "", "Model ID, label, or enum")
	fs.StringVar(&system, "system", "", "Optional system prompt")
	fs.StringVar(&agentName, "agent", "", "Custom agent name or .md path (used as system prompt)")
	fs.Var(&attach, "attach", "File path to attach as inline media (repeatable)")
	fs.StringVar(&toolsArg, "tools", "", "JSON array of tool definitions, or @path/to/tools.json")
	fs.StringVar(&toolName, "tool-name", "", "Force a specific tool call by name")
	fs.StringVar(&thinkingLevel, "thinking-level", "", "Optional thinking level (MINIMAL, LOW, MEDIUM, HIGH, XHIGH)")
	fs.Float64Var(&timeout, "timeout", 60.0, "Request timeout in seconds (default: 60)")
	addCommonFlags(fs, &cf)

	if code, ok := r.parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 1 {
		return r.usageError(fs, "expected at most 1 positional argument [prompt]")
	}
	if thinkingLevel != "" && !isValidThinkingLevel(thinkingLevel) {
		return r.usageError(fs, fmt.Sprintf("invalid --thinking-level %q (must be MINIMAL, LOW, MEDIUM, HIGH, or XHIGH)", thinkingLevel))
	}

	prompt, err := r.readPrompt(fs.Args())
	if err != nil {
		return r.fail(err)
	}
	if strings.TrimSpace(prompt) == "" && len(attach) == 0 {
		return r.fail(errors.New("a prompt or --attach file is required"))
	}
	if agentName != "" {
		cwd, _ := r.getwd()
		agentDef, err := ResolveAgent(agentName, cwd, r.homeDir)
		if err != nil {
			return r.fail(err)
		}
		system = applyAgentToSystem(agentDef, system)
	}

	tools, err := loadToolsArg(toolsArg, r.homeDir)
	if err != nil {
		return r.fail(err)
	}
	var toolChoice map[string]any
	if toolName != "" {
		toolChoice = map[string]any{"toolName": toolName}
	}

	client := r.makeClient(cf.hubConfig)
	res, err := client.GetModelResponse(context.Background(), prompt, dispatch.GetModelResponseOptions{
		Model:         model,
		SystemPrompt:  system,
		ThinkingLevel: thinkingLevel,
		Attachments:   attach,
		Tools:         tools,
		ToolChoice:    toolChoice,
		Timeout:       timeoutDuration(timeout),
	})
	if err != nil {
		return r.fail(err)
	}

	if cf.jsonMode {
		emitPrettyJSON(r.stdout, res)
		return 0
	}
	if resp, ok := res["response"].(string); ok && resp != "" {
		fmt.Fprintln(r.stdout, resp)
		return 0
	}
	if tc, ok := res["toolCalls"]; ok && tc != nil {
		if slice, isSlice := tc.([]any); !isSlice || len(slice) > 0 {
			emitPrettyJSON(r.stdout, tc)
			return 0
		}
	}
	fmt.Fprintln(r.stdout)
	return 0
}

func isValidThinkingLevel(level string) bool {
	switch level {
	case "MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH":
		return true
	default:
		return false
	}
}

func loadToolsArg(raw, homeDir string) ([]map[string]any, error) {
	if raw == "" {
		return nil, nil
	}
	text := raw
	if strings.HasPrefix(raw, "@") {
		p := expandHubPath(raw[1:], homeDir)
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		text = string(data)
	}
	var parsed []map[string]any
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		return nil, errors.New("--tools must be a JSON array of tool definition objects")
	}
	if parsed == nil {
		return nil, errors.New("--tools must be a JSON array of tool definition objects")
	}
	return parsed, nil
}
