package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"agent-ctl/internal/agentls"
	"agent-ctl/internal/dispatch"
)

type rpcCall struct {
	method  string
	payload map[string]any
}

func newTestClient(
	unary func(ctx context.Context, method string, payload map[string]any) (map[string]any, error),
	stream func(ctx context.Context, method string, payload map[string]any, onFrame func(agentls.ConnectFrame) error) error,
) *dispatch.Client {
	ls := agentls.NewClient(agentls.ClientOptions{
		CallUnary: func(ctx context.Context, method string, payload any) (map[string]any, error) {
			if unary == nil {
				return map[string]any{}, nil
			}
			raw, _ := json.Marshal(payload)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			return unary(ctx, method, m)
		},
		CallStream: func(ctx context.Context, method string, payload any, onFrame func(agentls.ConnectFrame) error) error {
			if stream == nil {
				return nil
			}
			raw, _ := json.Marshal(payload)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			return stream(ctx, method, m, onFrame)
		},
	})
	return dispatch.NewClientWithLS(ls)
}

func runTestCLI(t *testing.T, args []string, opts Options) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	opts.Stdout = &stdout
	opts.Stderr = &stderr
	if opts.IsStdinTTY == nil && opts.Stdin == nil {
		opts.IsStdinTTY = func() bool { return true }
	}
	code := Run(args, opts)
	return code, stdout.String(), stderr.String()
}

func TestCLISendWithoutWait(t *testing.T) {
	wsDir := t.TempDir()
	resolvedWS := agentls.ResolveCleanPath(wsDir)
	var calls []rpcCall
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		calls = append(calls, rpcCall{method: method, payload: payload})
		switch method {
		case "ListProjects":
			return map[string]any{"projectIds": []any{"proj-1"}}, nil
		case "ReadProjects":
			return map[string]any{
				"projects": []any{
					map[string]any{
						"id": "proj-1",
						"projectResources": map[string]any{
							"resources": []any{
								map[string]any{"folderUri": "file://" + resolvedWS},
							},
						},
					},
				},
			}, nil
		case "GetUserStatus":
			return map[string]any{
				"userStatus": map[string]any{
					"cascadeModelConfigData": map[string]any{
						"clientModelConfigs": []any{
							map[string]any{
								"modelId":      "flash",
								"label":        "Flash",
								"modelOrAlias": map[string]any{"model": "MODEL_FLASH"},
							},
						},
					},
				},
			}, nil
		case "StartCascade":
			return map[string]any{"cascadeId": "cascade-xyz"}, nil
		case "SendUserCascadeMessage":
			return map[string]any{}, nil
		default:
			t.Fatalf("unexpected unary RPC %s", method)
			return nil, nil
		}
	}, nil)

	code, out, errOut := runTestCLI(t, []string{"send", "--workspace", wsDir, "--model", "flash", "Do the thing"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if strings.TrimSpace(out) != "cascade-xyz" {
		t.Fatalf("out = %q, want cascade-xyz", out)
	}
	last := calls[len(calls)-1]
	if last.method != "SendUserCascadeMessage" || last.payload["cascadeId"] != "cascade-xyz" {
		t.Fatalf("last call = %#v", last)
	}
	items := last.payload["items"].([]any)
	if items[0].(map[string]any)["text"] != "Do the thing" {
		t.Fatalf("items = %#v", items)
	}
}

func TestCLINewWithTitleAfterSend(t *testing.T) {
	wsDir := t.TempDir()
	resolvedWS := agentls.ResolveCleanPath(wsDir)
	var methods []string
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		methods = append(methods, method)
		switch method {
		case "ListProjects":
			return map[string]any{"projectIds": []any{"proj-1"}}, nil
		case "ReadProjects":
			return map[string]any{
				"projects": []any{
					map[string]any{
						"id": "proj-1",
						"projectResources": map[string]any{
							"resources": []any{map[string]any{"folderUri": "file://" + resolvedWS}},
						},
					},
				},
			}, nil
		case "GetUserStatus":
			return map[string]any{
				"userStatus": map[string]any{
					"cascadeModelConfigData": map[string]any{
						"clientModelConfigs": []any{
							map[string]any{"modelId": "flash", "label": "Flash", "modelOrAlias": map[string]any{"model": "MODEL_FLASH"}},
						},
					},
				},
			}, nil
		case "StartCascade":
			return map[string]any{"cascadeId": "conv-new"}, nil
		case "SendUserCascadeMessage", "UpdateConversationAnnotations":
			return map[string]any{}, nil
		default:
			return map[string]any{}, nil
		}
	}, nil)

	code, out, errOut := runTestCLI(t, []string{"new", "--workspace", wsDir, "--model", "flash", "--title", "My Title", "Hi"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if strings.TrimSpace(out) != "conv-new" {
		t.Fatalf("out = %q", out)
	}
	wantOrder := []string{"ListProjects", "ReadProjects", "GetUserStatus", "StartCascade", "SendUserCascadeMessage", "UpdateConversationAnnotations"}
	if !reflect.DeepEqual(methods, wantOrder) {
		t.Fatalf("RPC order = %v, want %v", methods, wantOrder)
	}
}

func TestCLISendSystemAgentMessage(t *testing.T) {
	var calls []rpcCall
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		calls = append(calls, rpcCall{method: method, payload: payload})
		return map[string]any{}, nil
	}, nil)

	code, out, errOut := runTestCLI(t, []string{
		"send",
		"--conversation", "conv-1",
		"--system",
		"--sender", "bot",
		"--title", "Note",
		"Background update",
	}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if strings.TrimSpace(out) != "conv-1" {
		t.Fatalf("out = %q", out)
	}
	if len(calls) != 1 || calls[0].method != "SendAgentMessage" {
		t.Fatalf("calls = %#v", calls)
	}
	want := map[string]any{
		"recipient":    "conv-1",
		"content":      "Background update",
		"senderId":     "bot",
		"displayTitle": "Note",
	}
	if !reflect.DeepEqual(calls[0].payload, want) {
		t.Fatalf("payload = %#v, want %#v", calls[0].payload, want)
	}
}

func TestCLISendWithWaitStreamsStdout(t *testing.T) {
	wsDir := t.TempDir()
	resolvedWS := agentls.ResolveCleanPath(wsDir)
	client := newTestClient(
		func(_ context.Context, method string, _ map[string]any) (map[string]any, error) {
			switch method {
			case "ListProjects":
				return map[string]any{"projectIds": []any{"proj-1"}}, nil
			case "ReadProjects":
				return map[string]any{
					"projects": []any{
						map[string]any{
							"id": "proj-1",
							"projectResources": map[string]any{
								"resources": []any{map[string]any{"folderUri": "file://" + resolvedWS}},
							},
						},
					},
				}, nil
			case "GetUserStatus":
				return map[string]any{}, nil
			case "StartCascade":
				return map[string]any{"cascadeId": "cascade-wait"}, nil
			default:
				return map[string]any{}, nil
			}
		},
		func(_ context.Context, method string, _ map[string]any, onFrame func(agentls.ConnectFrame) error) error {
			if method != "StreamAgentStateUpdates" {
				t.Fatalf("unexpected stream %s", method)
			}
			frames := []map[string]any{
				{
					"status": "CASCADE_RUN_STATUS_RUNNING",
					"mainTrajectoryUpdate": map[string]any{
						"stepsUpdate": map[string]any{
							"indices": []any{0},
							"steps": []any{
								map[string]any{
									"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
									"status":          "CORTEX_STEP_STATUS_GENERATING",
									"plannerResponse": map[string]any{"response": "Part 1 "},
								},
							},
						},
					},
				},
				{
					"status": "CASCADE_RUN_STATUS_IDLE",
					"mainTrajectoryUpdate": map[string]any{
						"stepsUpdate": map[string]any{
							"indices": []any{0},
							"steps": []any{
								map[string]any{
									"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
									"status":          "CORTEX_STEP_STATUS_DONE",
									"plannerResponse": map[string]any{"response": "Part 1 Part 2"},
								},
							},
						},
					},
				},
			}
			for _, f := range frames {
				if err := onFrame(agentls.ConnectFrame{Payload: f}); err != nil {
					return err
				}
			}
			return nil
		},
	)

	code, out, errOut := runTestCLI(t, []string{"send", "--workspace", wsDir, "--wait", "Hello"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if out != "Part 1 Part 2\n" {
		t.Fatalf("out = %q, want %q", out, "Part 1 Part 2\n")
	}
	if !strings.Contains(errOut, "[conversation] cascade-wait") {
		t.Fatalf("stderr = %q", errOut)
	}
}

func TestCLIListFiltersUpdatesAndRunning(t *testing.T) {
	client := newTestClient(nil, func(_ context.Context, _ string, _ map[string]any, onFrame func(agentls.ConnectFrame) error) error {
		return onFrame(agentls.ConnectFrame{
			Payload: map[string]any{
				"updates": map[string]any{
					"c-idle": map[string]any{
						"summary":          "Idle task",
						"status":           "CASCADE_RUN_STATUS_IDLE",
						"stepCount":        3,
						"lastModifiedTime": "2026-12-08T10:00:00Z",
						"workspaces":       []any{map[string]any{"workspaceFolderAbsoluteUri": "file:///tmp/repo-a"}},
					},
					"c-run": map[string]any{
						"summary":          "Active task",
						"status":           "CASCADE_RUN_STATUS_RUNNING",
						"stepCount":        7,
						"lastModifiedTime": "2026-12-08T11:00:00Z",
						"workspaces":       []any{map[string]any{"workspaceFolderAbsoluteUri": "file:///tmp/repo-b"}},
					},
					"c-sub": map[string]any{
						"parentCascadeId": "c-run",
						"summary":         "Subagent",
						"status":          "CASCADE_RUN_STATUS_RUNNING",
					},
				},
			},
		})
	})

	code, out, errOut := runTestCLI(t, []string{"list", "--running"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if !strings.Contains(out, "c-run") || !strings.Contains(out, "Active task") || strings.Contains(out, "c-idle") || strings.Contains(out, "c-sub") {
		t.Fatalf("unexpected list output:\n%s", out)
	}
}

func TestCLIListArchivedAndWorkspaceFilters(t *testing.T) {
	wsA := filepath.Join(t.TempDir(), "repo-a")
	wsB := filepath.Join(t.TempDir(), "repo-b")
	if err := os.MkdirAll(wsA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wsB, 0o755); err != nil {
		t.Fatal(err)
	}

	client := newTestClient(nil, func(_ context.Context, _ string, _ map[string]any, onFrame func(agentls.ConnectFrame) error) error {
		return onFrame(agentls.ConnectFrame{
			Payload: map[string]any{
				"updates": map[string]any{
					"c-a": map[string]any{
						"summary":          "Repo A active",
						"status":           "CASCADE_RUN_STATUS_IDLE",
						"stepCount":        1,
						"lastModifiedTime": "2026-12-08T10:00:00Z",
						"workspaces":       []any{map[string]any{"workspaceFolderAbsoluteUri": "file://" + wsA}},
					},
					"c-b-arch": map[string]any{
						"summary":          "Repo B archived",
						"annotations":      map[string]any{"archived": true},
						"status":           "CASCADE_RUN_STATUS_IDLE",
						"stepCount":        2,
						"lastModifiedTime": "2026-12-08T11:00:00Z",
						"workspaces":       []any{map[string]any{"workspaceFolderAbsoluteUri": "file://" + wsB}},
					},
				},
			},
		})
	})
	opts := Options{NewClient: func(string) *dispatch.Client { return client }}

	code, out, _ := runTestCLI(t, []string{"list", "--workspace", wsA}, opts)
	if code != 0 || !strings.Contains(out, "c-a") || strings.Contains(out, "c-b-arch") {
		t.Fatalf("workspace filter failed: code=%d out=%q", code, out)
	}

	code, out, _ = runTestCLI(t, []string{"list"}, opts)
	if code != 0 || !strings.Contains(out, "c-a") || strings.Contains(out, "c-b-arch") {
		t.Fatalf("default list failed: code=%d out=%q", code, out)
	}

	code, out, _ = runTestCLI(t, []string{"list", "--archived"}, opts)
	if code != 0 || !strings.Contains(out, "c-b-arch") || !strings.Contains(out, "[idle,archived]") || strings.Contains(out, "c-a") {
		t.Fatalf("archived filter failed: code=%d out=%q", code, out)
	}

	code, out, _ = runTestCLI(t, []string{"list", "--all"}, opts)
	if code != 0 || !strings.Contains(out, "c-a") || !strings.Contains(out, "c-b-arch") {
		t.Fatalf("all filter failed: code=%d out=%q", code, out)
	}
}

func TestCLIRenameArchiveUnarchive(t *testing.T) {
	var calls []rpcCall
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		calls = append(calls, rpcCall{method: method, payload: payload})
		return map[string]any{}, nil
	}, nil)
	opts := Options{NewClient: func(string) *dispatch.Client { return client }}

	code, out, _ := runTestCLI(t, []string{"rename", "c-1", "  New Title  "}, opts)
	if code != 0 || !strings.Contains(out, "Renamed c-1 -> New Title") {
		t.Fatalf("rename failed: code=%d out=%q", code, out)
	}

	code, out, _ = runTestCLI(t, []string{"archive", "c-1"}, opts)
	if code != 0 || !strings.Contains(out, "Archived c-1") {
		t.Fatalf("archive failed: code=%d out=%q", code, out)
	}

	code, out, _ = runTestCLI(t, []string{"unarchive", "c-1", "--json"}, opts)
	if code != 0 {
		t.Fatalf("unarchive failed: code=%d", code)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("unmarshal unarchive json: %v", err)
	}
	wantJSON := map[string]any{"type": "unarchived", "conversation_id": "c-1", "archived": false}
	if !reflect.DeepEqual(parsed, wantJSON) {
		t.Fatalf("unarchive json = %#v, want %#v", parsed, wantJSON)
	}

	if len(calls) != 3 {
		t.Fatalf("expected 3 RPC calls, got %d", len(calls))
	}
	for _, c := range calls {
		if c.method != "UpdateConversationAnnotations" {
			t.Fatalf("unexpected method %s", c.method)
		}
	}
	if calls[0].payload["annotations"].(map[string]any)["title"] != "New Title" {
		t.Fatalf("rename annotations = %#v", calls[0].payload)
	}
	if calls[1].payload["annotations"].(map[string]any)["archived"] != true {
		t.Fatalf("archive annotations = %#v", calls[1].payload)
	}
	if calls[2].payload["annotations"].(map[string]any)["archived"] != false {
		t.Fatalf("unarchive annotations = %#v", calls[2].payload)
	}
}

func TestCLICallStatelessModelResponse(t *testing.T) {
	var calls []rpcCall
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		calls = append(calls, rpcCall{method: method, payload: payload})
		return map[string]any{
			"response":    "pong <ok>",
			"servedModel": "gemini-4-helium",
			"usage":       map[string]any{"inputTokens": 3, "outputTokens": 1},
		}, nil
	}, nil)
	opts := Options{NewClient: func(string) *dispatch.Client { return client }}

	code, out, errOut := runTestCLI(t, []string{
		"call", "--model", "MODEL_PLACEHOLDER_M198", "--system", "Be terse", "--thinking-level", "LOW", "ping",
	}, opts)
	if code != 0 || errOut != "" || strings.TrimSpace(out) != "pong <ok>" {
		t.Fatalf("call failed: code=%d out=%q err=%q", code, out, errOut)
	}

	code, out, errOut = runTestCLI(t, []string{"call", "--model", "MODEL_PLACEHOLDER_M198", "--json", "ping"}, opts)
	if code != 0 || errOut != "" {
		t.Fatalf("call --json failed: code=%d err=%q", code, errOut)
	}
	// SetEscapeHTML(false) must keep "<ok>" unescaped
	if !strings.Contains(out, `"pong <ok>"`) {
		t.Fatalf("expected unescaped HTML in JSON output, got:\n%s", out)
	}

	if len(calls) != 2 {
		t.Fatalf("expected 2 calls, got %d", len(calls))
	}
	if calls[0].payload["systemPrompt"] != "Be terse" || calls[0].payload["thinkingLevel"] != "LOW" {
		t.Fatalf("call 0 payload = %#v", calls[0].payload)
	}
	if _, hasSys := calls[1].payload["systemPrompt"]; hasSys {
		t.Fatalf("call 1 should omit systemPrompt: %#v", calls[1].payload)
	}
}

func TestCLIRequiresSubcommandAndValidation(t *testing.T) {
	cases := [][]string{
		nil,
		{"--wait", "Hello"},
		{"unknown-cmd"},
		{"watch"},
		{"rename", "only-one"},
		{"call", "--thinking-level", "INVALID", "hi"},
		{"list", "--bad-flag"},
	}
	for _, args := range cases {
		code, _, errOut := runTestCLI(t, args, Options{})
		if code != 2 {
			t.Fatalf("args=%v got exit code %d, want 2 (stderr=%q)", args, code, errOut)
		}
	}

	code, out, errOut := runTestCLI(t, []string{"--help"}, Options{})
	if code != 0 || errOut != "" || !strings.Contains(out, "commands:") {
		t.Fatalf("--help failed: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestCLIModelsIncludesQuota(t *testing.T) {
	client := newTestClient(func(_ context.Context, method string, _ map[string]any) (map[string]any, error) {
		if method != "GetUserStatus" {
			t.Fatalf("unexpected method %s", method)
		}
		return map[string]any{
			"userStatus": map[string]any{
				"cascadeModelConfigData": map[string]any{
					"clientModelConfigs": []any{
						map[string]any{
							"modelId":      "gemini-4-neon-high",
							"label":        "Gemini 4 Neon (High)",
							"modelOrAlias": map[string]any{"model": "MODEL_PLACEHOLDER_M1"},
							"quotaInfo": map[string]any{
								"remainingFraction": 0.975,
								"resetTime":         "2026-12-25T18:04:31Z",
							},
						},
						map[string]any{
							"modelId":      "no-quota-model",
							"label":        "No Quota",
							"modelOrAlias": map[string]any{"model": "MODEL_PLACEHOLDER_M2"},
						},
					},
				},
			},
		}, nil
	}, nil)
	opts := Options{NewClient: func(string) *dispatch.Client { return client }}

	code, out, _ := runTestCLI(t, []string{"models"}, opts)
	if code != 0 {
		t.Fatalf("models failed: %d", code)
	}
	if !strings.Contains(out, "97.5% (reset 2026-12-25T18:04:31Z)") {
		t.Fatalf("missing quota in output:\n%s", out)
	}
	if !strings.Contains(out, "no-quota-model\tNo Quota\tMODEL_PLACEHOLDER_M2\t-") {
		t.Fatalf("missing no-quota line in output:\n%s", out)
	}

	code, out, _ = runTestCLI(t, []string{"models", "--json"}, opts)
	if code != 0 {
		t.Fatalf("models --json failed: %d", code)
	}
	var data []map[string]any
	if err := json.Unmarshal([]byte(out), &data); err != nil {
		t.Fatal(err)
	}
	wantQ := map[string]any{"remainingFraction": 0.975, "resetTime": "2026-12-25T18:04:31Z"}
	if !reflect.DeepEqual(data[0]["quota"], wantQ) {
		t.Fatalf("quota = %#v, want %#v", data[0]["quota"], wantQ)
	}
	if _, hasQuota := data[1]["quota"]; hasQuota {
		t.Fatalf("expected second model to omit quota, got %#v", data[1])
	}
}

func TestCLICallAttachmentsAndTools(t *testing.T) {
	dir := t.TempDir()
	img := filepath.Join(dir, "dot.png")
	if err := os.WriteFile(img, []byte("\x89PNG\r\n\x1a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	txt := filepath.Join(dir, "extra.txt")
	if err := os.WriteFile(txt, []byte("extra"), 0o600); err != nil {
		t.Fatal(err)
	}
	toolsFile := filepath.Join(dir, "tools.json")
	if err := os.WriteFile(toolsFile, []byte(`[{"name":"get_weather","description":"Get weather","jsonSchemaString":"{\"type\":\"object\"}"}]`), 0o600); err != nil {
		t.Fatal(err)
	}

	var captured map[string]any
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		if method != "GetModelResponse" {
			t.Fatalf("unexpected method %s", method)
		}
		captured = payload
		return map[string]any{
			"toolCalls": []any{
				map[string]any{
					"id":            "call_1",
					"name":          "get_weather",
					"argumentsJson": `{"city":"Tokyo"}`,
				},
			},
		}, nil
	}, nil)

	code, out, errOut := runTestCLI(t, []string{
		"call",
		"--model", "MODEL_PLACEHOLDER_M198",
		"--attach", img,
		"--attach", txt,
		"--tools", "@" + toolsFile,
		"--tool-name", "get_weather",
		"Weather?",
	}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	var toolCalls []map[string]any
	if err := json.Unmarshal([]byte(out), &toolCalls); err != nil {
		t.Fatalf("unmarshal toolCalls: %v\nout=%q", err, out)
	}
	if toolCalls[0]["name"] != "get_weather" {
		t.Fatalf("toolCalls = %#v", toolCalls)
	}
	media := captured["media"].([]any)
	if len(media) != 2 || media[0].(map[string]any)["mimeType"] != "image/png" || media[1].(map[string]any)["mimeType"] != "text/plain" {
		t.Fatalf("media = %#v", media)
	}
	if captured["toolChoice"].(map[string]any)["toolName"] != "get_weather" {
		t.Fatalf("toolChoice = %#v", captured["toolChoice"])
	}
}

func TestCLIStreamExitCodesTimeoutWaitingInterrupt(t *testing.T) {
	// 1. waiting -> exit 2 + NDJSON omits empty data
	waitClient := newTestClient(nil, func(_ context.Context, _ string, _ map[string]any, onFrame func(agentls.ConnectFrame) error) error {
		return onFrame(agentls.ConnectFrame{
			Payload: map[string]any{
				"status": "CASCADE_RUN_STATUS_RUNNING",
				"mainTrajectoryUpdate": map[string]any{
					"stepsUpdate": map[string]any{
						"indices": []any{0},
						"steps": []any{
							map[string]any{
								"type":        "CORTEX_STEP_TYPE_ASK_QUESTION",
								"status":      "CORTEX_STEP_STATUS_WAITING",
								"askQuestion": map[string]any{},
							},
						},
					},
				},
			},
		})
	})
	code, out, _ := runTestCLI(t, []string{"watch", "c-wait", "--json"}, Options{
		NewClient: func(string) *dispatch.Client { return waitClient },
	})
	if code != 2 {
		t.Fatalf("waiting exit code = %d, want 2", code)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 NDJSON lines, got %d:\n%s", len(lines), out)
	}
	var waitLine map[string]any
	_ = json.Unmarshal([]byte(lines[1]), &waitLine)
	if _, hasData := waitLine["data"]; hasData {
		t.Fatalf("expected waiting chunk to omit empty data, got %#v", waitLine)
	}

	// 2. timeout -> exit 124
	slowClient := newTestClient(nil, func(ctx context.Context, _ string, _ map[string]any, _ func(agentls.ConnectFrame) error) error {
		<-ctx.Done()
		return ctx.Err()
	})
	code, _, errOut := runTestCLI(t, []string{"watch", "c-slow", "--timeout", "0.02"}, Options{
		NewClient: func(string) *dispatch.Client { return slowClient },
	})
	if code != 124 || !strings.Contains(errOut, "[timeout]") {
		t.Fatalf("timeout got code=%d stderr=%q", code, errOut)
	}

	// 3. interrupt with --cancel-on-interrupt -> exit 130 + CancelCascadeInvocation called
	var cancelledID string
	cancelClient := newTestClient(
		func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
			if method == "CancelCascadeInvocation" {
				cancelledID, _ = payload["cascadeId"].(string)
			}
			return map[string]any{}, nil
		},
		func(ctx context.Context, _ string, _ map[string]any, _ func(agentls.ConnectFrame) error) error {
			<-ctx.Done()
			return ctx.Err()
		},
	)
	code, _, errOut = runTestCLI(t, []string{"watch", "c-int", "--cancel-on-interrupt"}, Options{
		NewClient: func(string) *dispatch.Client { return cancelClient },
		NotifyCtx: func(parent context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(parent)
			time.AfterFunc(15*time.Millisecond, cancel)
			return ctx, cancel
		},
	})
	if code != 130 || cancelledID != "c-int" || !strings.Contains(errOut, "[cancelled] c-int") {
		t.Fatalf("interrupt got code=%d cancelledID=%q stderr=%q", code, cancelledID, errOut)
	}
}

func TestCLIReorderFlagsBareDashAndStdinAndHubConfig(t *testing.T) {
	reordered := reorderFlags([]string{"-", "--wait", "--attach", "a.png", "--hub-config", "~/h.json"}, map[string]bool{
		"attach":     true,
		"hub-config": true,
	})
	want := []string{"--wait", "--attach", "a.png", "--hub-config", "~/h.json", "-"}
	if !reflect.DeepEqual(reordered, want) {
		t.Fatalf("reorderFlags = %v, want %v", reordered, want)
	}

	var gotHubConfig string
	var sentText string
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		if method == "SendUserCascadeMessage" {
			sentText = payload["items"].([]any)[0].(map[string]any)["text"].(string)
		}
		return map[string]any{}, nil
	}, nil)

	code, _, errOut := runTestCLI(t, []string{"send", "-", "--conversation", "c-1", "--hub-config", "~/custom/hub.json"}, Options{
		HomeDir: "/home/tester",
		Stdin:   strings.NewReader("stdin prompt text"),
		NewClient: func(hub string) *dispatch.Client {
			gotHubConfig = hub
			return client
		},
	})
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if gotHubConfig != "/home/tester/custom/hub.json" {
		t.Fatalf("gotHubConfig = %q", gotHubConfig)
	}
	if sentText != "stdin prompt text" {
		t.Fatalf("sentText = %q", sentText)
	}

	// Preserve "--" terminator so flag-like positional prompts are not rejected by flag.FlagSet.
	termReordered := reorderFlags([]string{"--conversation", "c-1", "--", "--wait", "-x"}, map[string]bool{
		"conversation": true,
	})
	wantTerm := []string{"--conversation", "c-1", "--", "--wait", "-x"}
	if !reflect.DeepEqual(termReordered, wantTerm) {
		t.Fatalf("reorderFlags with -- = %v, want %v", termReordered, wantTerm)
	}

	sentText = ""
	code, _, errOut = runTestCLI(t, []string{"send", "--conversation", "c-1", "--", "--flag-like-prompt"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" || sentText != "--flag-like-prompt" {
		t.Fatalf("send after -- failed: code=%d stderr=%q sentText=%q", code, errOut, sentText)
	}
}

func TestCLICancelTree(t *testing.T) {
	var calls []rpcCall
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		calls = append(calls, rpcCall{method: method, payload: payload})
		if method == "ForceStopCascadeTree" {
			return map[string]any{"stoppedConversationIds": []any{"c-root", "c-child"}}, nil
		}
		return map[string]any{}, nil
	}, nil)

	code, out, errOut := runTestCLI(t, []string{"cancel", "--tree", "c-root"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("cancel --tree failed: code=%d stderr=%q", code, errOut)
	}
	if !strings.Contains(out, "c-root, c-child") {
		t.Fatalf("cancel --tree out = %q", out)
	}
	if calls[0].method != "ForceStopCascadeTree" || calls[0].payload["conversationId"] != "c-root" {
		t.Fatalf("calls[0] = %#v", calls[0])
	}

	code, out, errOut = runTestCLI(t, []string{"cancel", "c-root", "--tree", "--json"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("cancel --tree --json failed: code=%d stderr=%q", code, errOut)
	}
	var res map[string]any
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("unmarshal json: %v\nout=%q", err, out)
	}
	if res["conversation_id"] != "c-root" {
		t.Fatalf("res = %#v", res)
	}
	stopped := res["stopped_conversation_ids"].([]any)
	if len(stopped) != 2 || stopped[0] != "c-root" || stopped[1] != "c-child" {
		t.Fatalf("stopped_conversation_ids = %#v", stopped)
	}

	// Without --tree, regular CancelCascadeInvocation is used.
	code, _, errOut = runTestCLI(t, []string{"cancel", "c-single"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("cancel failed: code=%d stderr=%q", code, errOut)
	}
	if calls[2].method != "CancelCascadeInvocation" || calls[2].payload["cascadeId"] != "c-single" {
		t.Fatalf("calls[2] = %#v", calls[2])
	}
}

func TestCLIFork(t *testing.T) {
	var calls []rpcCall
	returnEmpty := false
	client := newTestClient(func(_ context.Context, method string, payload map[string]any) (map[string]any, error) {
		calls = append(calls, rpcCall{method: method, payload: payload})
		if returnEmpty {
			return map[string]any{}, nil
		}
		step := 12
		if v, ok := payload["forkAtStepIndex"]; ok {
			step = int(v.(float64))
		}
		return map[string]any{
			"newCascadeId":      "c-forked",
			"forkedAtStepIndex": step,
		}, nil
	}, nil)

	// 1. Default (latest step, no forkAtStepIndex)
	code, out, errOut := runTestCLI(t, []string{"fork", "c-src"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" || strings.TrimSpace(out) != "c-forked" {
		t.Fatalf("fork default: code=%d out=%q stderr=%q", code, out, errOut)
	}
	if calls[0].method != "ForkConversation" || calls[0].payload["sourceCascadeId"] != "c-src" {
		t.Fatalf("calls[0] = %#v", calls[0])
	}
	if _, ok := calls[0].payload["forkAtStepIndex"]; ok {
		t.Fatalf("unexpected forkAtStepIndex in default fork: %#v", calls[0].payload)
	}

	// 2. Explicit --step 0 with --json
	code, out, errOut = runTestCLI(t, []string{"fork", "--step", "0", "c-src", "--json"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" {
		t.Fatalf("fork --step 0 --json: code=%d stderr=%q", code, errOut)
	}
	if calls[1].payload["forkAtStepIndex"] != float64(0) {
		t.Fatalf("calls[1] payload = %#v", calls[1].payload)
	}
	var res map[string]any
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("unmarshal json: %v\nout=%q", err, out)
	}
	if res["newCascadeId"] != "c-forked" || res["forkedAtStepIndex"] != float64(0) {
		t.Fatalf("res = %#v", res)
	}

	// 3. Explicit --step 7
	code, out, errOut = runTestCLI(t, []string{"fork", "c-src", "--step", "7"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 0 || errOut != "" || strings.TrimSpace(out) != "c-forked" {
		t.Fatalf("fork --step 7: code=%d out=%q stderr=%q", code, out, errOut)
	}
	if calls[2].payload["forkAtStepIndex"] != float64(7) {
		t.Fatalf("calls[2] payload = %#v", calls[2].payload)
	}

	// 4. Invalid --step < -1 -> usage error (code 2)
	code, _, errOut = runTestCLI(t, []string{"fork", "--step", "-2", "c-src"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 2 || !strings.Contains(errOut, "--step must be >= -1") {
		t.Fatalf("fork --step -2: code=%d stderr=%q", code, errOut)
	}

	// 5. Empty newCascadeId -> error (code 1)
	returnEmpty = true
	code, _, errOut = runTestCLI(t, []string{"fork", "c-src"}, Options{
		NewClient: func(string) *dispatch.Client { return client },
	})
	if code != 1 || !strings.Contains(errOut, "newCascadeId") {
		t.Fatalf("fork empty newCascadeId: code=%d stderr=%q", code, errOut)
	}
}
