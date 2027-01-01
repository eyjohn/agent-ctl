package dispatch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"agent-ctl/internal/agentls"
)

func TestStreamCascadeIncrementalDeltasAndCompletion(t *testing.T) {
	frames := []map[string]any{
		// Initial snapshot (seeded, should not be emitted when SeedInitial=true)
		{
			"status": "CASCADE_RUN_STATUS_IDLE",
			"mainTrajectoryUpdate": map[string]any{
				"stepsUpdate": map[string]any{
					"indices": []any{0},
					"steps": []any{
						map[string]any{
							"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
							"status":          "CORTEX_STEP_STATUS_DONE",
							"plannerResponse": map[string]any{"response": "Old answer"},
						},
					},
				},
			},
		},
		// New turn starts: thinking + partial message + running tool
		{
			"status": "CASCADE_RUN_STATUS_RUNNING",
			"mainTrajectoryUpdate": map[string]any{
				"stepsUpdate": map[string]any{
					"indices": []any{1, 2},
					"steps": []any{
						map[string]any{
							"type":   "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
							"status": "CORTEX_STEP_STATUS_GENERATING",
							"plannerResponse": map[string]any{
								"thinking": "Plan: ",
								"response": "Hello",
							},
						},
						map[string]any{
							"type":       "CORTEX_STEP_TYPE_RUN_COMMAND",
							"status":     "CORTEX_STEP_STATUS_RUNNING",
							"runCommand": map[string]any{"commandLine": "pytest"},
						},
					},
				},
			},
		},
		// Incremental growth + tool completion
		{
			"status": "CASCADE_RUN_STATUS_RUNNING",
			"mainTrajectoryUpdate": map[string]any{
				"stepsUpdate": map[string]any{
					"indices": []any{1, 2},
					"steps": []any{
						map[string]any{
							"type":   "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
							"status": "CORTEX_STEP_STATUS_DONE",
							"plannerResponse": map[string]any{
								"thinking": "Plan: check",
								"response": "Hello world!",
							},
						},
						map[string]any{
							"type":       "CORTEX_STEP_TYPE_RUN_COMMAND",
							"status":     "CORTEX_STEP_STATUS_DONE",
							"runCommand": map[string]any{"commandLine": "pytest"},
						},
					},
				},
			},
		},
		// Cascade goes idle
		{
			"status":    "CASCADE_RUN_STATUS_IDLE",
			"fullyIdle": true,
		},
	}

	ls := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, method string, _ any, onFrame func(agentls.ConnectFrame) error) error {
			if method != "StreamAgentStateUpdates" {
				t.Fatalf("unexpected stream method %q", method)
			}
			for _, f := range frames {
				if err := onFrame(agentls.ConnectFrame{Payload: f}); err != nil {
					return err
				}
			}
			return nil
		},
	})

	client := NewClientWithLS(ls)
	readyCalled := false
	var chunks []StreamChunk
	err := client.StreamCascade(context.Background(), "cid-1", StreamOptions{
		OnReady: func() error {
			readyCalled = true
			return nil
		},
		SeedInitial: true,
		ExpectRun:   true,
	}, func(c StreamChunk) error {
		chunks = append(chunks, c)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamCascade error: %v", err)
	}
	if !readyCalled {
		t.Fatal("expected OnReady to be called")
	}

	type pair struct {
		kind, delta string
	}
	var got []pair
	for _, c := range chunks {
		got = append(got, pair{c.Kind, c.Delta})
	}
	want := []pair{
		{"thought", "Plan: "},
		{"message", "Hello"},
		{"tool", "pytest"},
		{"thought", "check"},
		{"message", " world!"},
		{"tool", "pytest"},
		{"status", ""},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("chunks = %#v, want %#v", got, want)
	}
}

func TestStreamCascadeUnwrapsUpdateEnvelope(t *testing.T) {
	frames := []map[string]any{
		{
			"update": map[string]any{
				"status": "CASCADE_RUN_STATUS_RUNNING",
				"mainTrajectoryUpdate": map[string]any{
					"stepsUpdate": map[string]any{
						"indices": []any{0},
						"steps": []any{
							map[string]any{
								"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
								"status":          "CORTEX_STEP_STATUS_DONE",
								"plannerResponse": map[string]any{"response": "E2E_OK"},
							},
						},
					},
				},
			},
		},
		{
			"update": map[string]any{
				"status": "CASCADE_RUN_STATUS_IDLE",
			},
		},
	}

	ls := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, _ string, _ any, onFrame func(agentls.ConnectFrame) error) error {
			for _, f := range frames {
				if err := onFrame(agentls.ConnectFrame{Payload: f}); err != nil {
					return err
				}
			}
			return nil
		},
	})

	var chunks []StreamChunk
	err := NewClientWithLS(ls).StreamCascade(context.Background(), "cid-env", StreamOptions{
		SeedInitial: false,
		ExpectRun:   true,
	}, func(c StreamChunk) error {
		chunks = append(chunks, c)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamCascade error: %v", err)
	}
	if len(chunks) != 2 || chunks[0].Kind != "message" || chunks[0].Delta != "E2E_OK" || chunks[1].Kind != "status" || chunks[1].Status != "completed" {
		t.Fatalf("unexpected chunks: %#v", chunks)
	}
}

func TestStreamCascadeWaitingAndTimeout(t *testing.T) {
	lsWaiting := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, _ string, _ any, onFrame func(agentls.ConnectFrame) error) error {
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
		},
	})
	var gotKinds []string
	err := NewClientWithLS(lsWaiting).StreamCascade(context.Background(), "cid-w", StreamOptions{ExpectRun: true}, func(c StreamChunk) error {
		gotKinds = append(gotKinds, c.Kind)
		return nil
	})
	if err != nil {
		t.Fatalf("waiting stream err: %v", err)
	}
	if !reflect.DeepEqual(gotKinds, []string{"tool", "waiting", "status"}) {
		t.Fatalf("gotKinds = %v", gotKinds)
	}

	lsSlow := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(ctx context.Context, _ string, _ any, _ func(agentls.ConnectFrame) error) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	err = NewClientWithLS(lsSlow).StreamCascade(context.Background(), "cid-t", StreamOptions{Timeout: 20 * time.Millisecond}, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestPrepareMediaAttachmentsAndMimeStripping(t *testing.T) {
	dir := t.TempDir()
	txt := filepath.Join(dir, "note.txt")
	if err := os.WriteFile(txt, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "blob.unknownext123")
	if err := os.WriteFile(bin, []byte{1, 2, 3}, 0o600); err != nil {
		t.Fatal(err)
	}
	media, err := prepareMediaAttachments([]string{txt, bin})
	if err != nil {
		t.Fatal(err)
	}
	if media[0]["mimeType"] != "text/plain" {
		t.Fatalf("txt mimeType = %v, want text/plain", media[0]["mimeType"])
	}
	if media[1]["mimeType"] != "application/octet-stream" {
		t.Fatalf("bin mimeType = %v, want application/octet-stream", media[1]["mimeType"])
	}
}

func TestStreamCascadeIgnoresPreSendIdleBeforeOnReadyRun(t *testing.T) {
	frames := []map[string]any{
		// Initial empty idle snapshot before OnReady sends the first message.
		{
			"status": "CASCADE_RUN_STATUS_IDLE",
		},
		// Run starts after OnReady.
		{
			"status": "CASCADE_RUN_STATUS_RUNNING",
			"mainTrajectoryUpdate": map[string]any{
				"stepsUpdate": map[string]any{
					"indices": []any{0},
					"steps": []any{
						map[string]any{
							"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
							"status":          "CORTEX_STEP_STATUS_DONE",
							"plannerResponse": map[string]any{"response": "CONV_OPUS_OK"},
						},
					},
				},
			},
		},
		{
			"status": "CASCADE_RUN_STATUS_IDLE",
		},
	}

	ls := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, _ string, _ any, onFrame func(agentls.ConnectFrame) error) error {
			for _, f := range frames {
				if err := onFrame(agentls.ConnectFrame{Payload: f}); err != nil {
					return err
				}
			}
			return nil
		},
	})

	readyCalled := false
	var chunks []StreamChunk
	err := NewClientWithLS(ls).StreamCascade(context.Background(), "cid-new", StreamOptions{
		OnReady: func() error {
			readyCalled = true
			return nil
		},
		SeedInitial: false,
		ExpectRun:   true,
	}, func(c StreamChunk) error {
		chunks = append(chunks, c)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamCascade error: %v", err)
	}
	if !readyCalled {
		t.Fatal("expected OnReady to be called")
	}
	if len(chunks) != 2 || chunks[0].Kind != "message" || chunks[0].Delta != "CONV_OPUS_OK" || chunks[1].Kind != "status" || chunks[1].Status != "completed" {
		t.Fatalf("unexpected chunks: %#v", chunks)
	}
}

func TestStreamCascadeEOFBeforeReadyReturnsError(t *testing.T) {
	ls := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, _ string, _ any, _ func(agentls.ConnectFrame) error) error {
			return nil
		},
	})
	readyCalled := false
	err := NewClientWithLS(ls).StreamCascade(context.Background(), "cid-eof", StreamOptions{
		OnReady: func() error {
			readyCalled = true
			return nil
		},
		ExpectRun: true,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "stream ended before ready") {
		t.Fatalf("expected stream ended before ready error, got %v", err)
	}
	if readyCalled {
		t.Fatal("OnReady should not have been called when stream ended with 0 frames")
	}
}

func TestListCascadesTieBreakerAndPercentDecodedURI(t *testing.T) {
	wsDir := filepath.Join(t.TempDir(), "my repo")
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	escapedURI := "file://" + strings.ReplaceAll(wsDir, " ", "%20")

	ls := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, _ string, _ any, onFrame func(agentls.ConnectFrame) error) error {
			return onFrame(agentls.ConnectFrame{
				Payload: map[string]any{
					"updates": map[string]any{
						"cid-b": map[string]any{
							"summary":          "B",
							"status":           "CASCADE_RUN_STATUS_IDLE",
							"lastModifiedTime": "2026-12-08T10:00:00Z",
							"workspaces":       []any{map[string]any{"workspaceFolderAbsoluteUri": escapedURI}},
						},
						"cid-a": map[string]any{
							"summary":          "A",
							"status":           "CASCADE_RUN_STATUS_IDLE",
							"lastModifiedTime": "2026-12-08T10:00:00Z",
							"workspaces":       []any{map[string]any{"workspaceFolderAbsoluteUri": escapedURI}},
						},
					},
				},
			})
		},
	})

	items, err := NewClientWithLS(ls).ListCascades(context.Background(), ListOptions{CWD: wsDir})
	if err != nil {
		t.Fatalf("ListCascades error: %v", err)
	}
	if len(items) != 2 || items[0].CascadeID != "cid-a" || items[1].CascadeID != "cid-b" {
		t.Fatalf("unexpected sorted items: %#v", items)
	}
}

func TestStreamCascadeWaitFullyIdle(t *testing.T) {
	frames := []map[string]any{
		// Initial idle snapshot before OnReady.
		{"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": true},
		// Turn 1 starts, dispatches background task, goes IDLE with fullyIdle omitted (protojson false).
		{"status": "CASCADE_RUN_STATUS_RUNNING"},
		{
			"status": "CASCADE_RUN_STATUS_IDLE",
			"mainTrajectoryUpdate": map[string]any{
				"stepsUpdate": map[string]any{
					"indices": []any{0},
					"steps": []any{
						map[string]any{
							"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
							"status":          "CORTEX_STEP_STATUS_DONE",
							"plannerResponse": map[string]any{"response": "Waiting on leaves"},
						},
					},
				},
			},
		},
		// Background task completes -> turn 2 runs and finishes with fullyIdle=true.
		{"status": "CASCADE_RUN_STATUS_RUNNING"},
		{
			"status":    "CASCADE_RUN_STATUS_IDLE",
			"fullyIdle": true,
			"mainTrajectoryUpdate": map[string]any{
				"stepsUpdate": map[string]any{
					"indices": []any{1},
					"steps": []any{
						map[string]any{
							"type":            "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
							"status":          "CORTEX_STEP_STATUS_DONE",
							"plannerResponse": map[string]any{"response": "Final synthesis"},
						},
					},
				},
			},
		},
	}

	ls := agentls.NewClient(agentls.ClientOptions{
		CallStream: func(_ context.Context, _ string, _ any, onFrame func(agentls.ConnectFrame) error) error {
			for _, f := range frames {
				if err := onFrame(agentls.ConnectFrame{Payload: f}); err != nil {
					return err
				}
			}
			return nil
		},
	})

	var chunks []StreamChunk
	err := NewClientWithLS(ls).StreamCascade(context.Background(), "cid-fi", StreamOptions{
		OnReady:       func() error { return nil },
		SeedInitial:   false,
		ExpectRun:     true,
		WaitFullyIdle: true,
	}, func(c StreamChunk) error {
		chunks = append(chunks, c)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamCascade error: %v", err)
	}
	if len(chunks) != 3 || chunks[0].Delta != "Waiting on leaves" || chunks[1].Delta != "Final synthesis" || chunks[2].Status != "completed" {
		t.Fatalf("unexpected chunks: %#v", chunks)
	}
}
