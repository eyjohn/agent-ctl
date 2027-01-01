package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func resolveE2EWorkspace(t *testing.T) string {
	t.Helper()
	if ws := strings.TrimSpace(os.Getenv("AGENT_CTL_E2E_WORKSPACE")); ws != "" {
		return ws
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd for e2e workspace: %v", err)
	}
	root, err := filepath.Abs(filepath.Join(wd, "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root from %q: %v", wd, err)
	}
	return root
}

func runBinary(t *testing.T, binPath string, timeout time.Duration, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, binPath, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	// Detach stdin from /dev/null so non-prompt commands don't block reading stdin.
	cmd.Stdin = nil

	err := cmd.Run()
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), stdout.String(), stderr.String()
	}
	t.Fatalf("exec %v failed unexpectedly: %v (stderr=%q)", args, err, stderr.String())
	return -1, "", ""
}

func pollListFor(t *testing.T, binPath, workspace string, extraArgs []string, timeout time.Duration, pred func([]map[string]any) bool) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(timeout)
	args := append([]string{"list", "--workspace", workspace, "--json"}, extraArgs...)
	var lastItems []map[string]any
	for {
		code, out, errOut := runBinary(t, binPath, 15*time.Second, args...)
		if code == 0 {
			var items []map[string]any
			if err := json.Unmarshal([]byte(out), &items); err == nil {
				lastItems = items
				if pred(items) {
					return items
				}
			}
		} else if time.Now().After(deadline) {
			t.Fatalf("list %v failed (code=%d): %s", args, code, errOut)
		}
		if time.Now().After(deadline) {
			return lastItems
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func findConversation(items []map[string]any, id string) (map[string]any, bool) {
	for _, item := range items {
		if cid, _ := item["conversation_id"].(string); cid == id {
			return item, true
		}
	}
	return nil, false
}

func pickFastModel(models []map[string]any) string {
	var flashFallback string
	var firstEnum string
	for _, m := range models {
		id, _ := m["id"].(string)
		mEnum, _ := m["modelEnum"].(string)
		if mEnum == "" {
			continue
		}
		if firstEnum == "" {
			firstEnum = mEnum
		}
		lowID := strings.ToLower(id)
		if strings.Contains(lowID, "helium") && strings.Contains(lowID, "low") {
			return mEnum
		}
		if flashFallback == "" && (strings.Contains(lowID, "helium") || strings.Contains(lowID, "flash")) {
			flashFallback = mEnum
		}
	}
	if flashFallback != "" {
		return flashFallback
	}
	return firstEnum
}

func writeTinyPNG(t *testing.T, path string) {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write png: %v", err)
	}
}

func TestLiveE2E(t *testing.T) {
	if os.Getenv("AGENT_CTL_LIVE_E2E") != "1" {
		t.Skip("set AGENT_CTL_LIVE_E2E=1 to run live E2E tests against Antigravity LS Hub")
	}

	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "agent-ctl")
	buildCmd := exec.Command("go", "build", "-o", binPath, "agent-ctl/cmd/agent-ctl")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build agent-ctl binary: %v\n%s", err, string(out))
	}

	e2eWorkspace := resolveE2EWorkspace(t)
	var fastModel string
	var convID string

	t.Run("models", func(t *testing.T) {
		code, out, errOut := runBinary(t, binPath, 15*time.Second, "models")
		if code != 0 || strings.TrimSpace(out) == "" {
			t.Fatalf("models failed: code=%d stderr=%q out=%q", code, errOut, out)
		}

		code, jsonOut, errOut := runBinary(t, binPath, 15*time.Second, "models", "--json")
		if code != 0 {
			t.Fatalf("models --json failed: code=%d stderr=%q", code, errOut)
		}
		var models []map[string]any
		if err := json.Unmarshal([]byte(jsonOut), &models); err != nil {
			t.Fatalf("unmarshal models --json: %v\nout=%s", err, jsonOut)
		}
		if len(models) == 0 {
			t.Fatal("models --json returned empty list")
		}
		for i, m := range models {
			for _, key := range []string{"id", "label", "modelEnum"} {
				if v, _ := m[key].(string); v == "" {
					t.Fatalf("models[%d] missing non-empty %q: %#v", i, key, m)
				}
			}
		}
		fastModel = pickFastModel(models)
		if fastModel == "" {
			t.Fatalf("could not select fast model from %#v", models)
		}
		t.Logf("selected fastModel=%s (total=%d)", fastModel, len(models))
	})

	if fastModel == "" {
		t.Fatal("models subtest did not select fastModel")
	}

	t.Run("call", func(t *testing.T) {
		code, out, errOut := runBinary(t, binPath, 60*time.Second,
			"call", "--model", fastModel, "--system", "Reply with only the word PONG", "--thinking-level", "MINIMAL", "ping")
		if code != 0 || !strings.Contains(strings.ToUpper(out), "PONG") {
			t.Fatalf("call plain failed: code=%d out=%q err=%q", code, out, errOut)
		}

		code, jsonOut, errOut := runBinary(t, binPath, 60*time.Second,
			"call", "--model", fastModel, "--json", "Reply with OK")
		if code != 0 {
			t.Fatalf("call --json failed: code=%d err=%q", code, errOut)
		}
		var res map[string]any
		if err := json.Unmarshal([]byte(jsonOut), &res); err != nil {
			t.Fatalf("unmarshal call --json: %v\nout=%s", err, jsonOut)
		}
		if resp, _ := res["response"].(string); strings.TrimSpace(resp) == "" {
			t.Fatalf("call --json returned empty response: %#v", res)
		}

		pngPath := filepath.Join(t.TempDir(), "dot.png")
		writeTinyPNG(t, pngPath)
		code, out, errOut = runBinary(t, binPath, 60*time.Second,
			"call", "--model", fastModel, "--attach", pngPath, "Is this an image? Reply yes or no.")
		if code != 0 || strings.TrimSpace(out) == "" {
			t.Fatalf("call --attach failed: code=%d out=%q err=%q", code, out, errOut)
		}
	})

	t.Run("new_list_rename_archive_unarchive", func(t *testing.T) {
		code, out, errOut := runBinary(t, binPath, 20*time.Second,
			"new", "--workspace", e2eWorkspace, "--model", fastModel, "--title", "e2e-initial-title", "--json")
		if code != 0 {
			t.Fatalf("new failed: code=%d out=%q err=%q", code, out, errOut)
		}
		var created map[string]any
		if err := json.Unmarshal([]byte(out), &created); err != nil {
			t.Fatalf("unmarshal new --json: %v\nout=%q", err, out)
		}
		if created["type"] != "created" {
			t.Fatalf("new type = %v, want created", created["type"])
		}
		cid, _ := created["conversation_id"].(string)
		if cid == "" {
			t.Fatalf("new returned empty conversation_id: %#v", created)
		}
		convID = cid
		t.Cleanup(func() {
			_, _, _ = runBinary(t, binPath, 10*time.Second, "cancel", cid)
			cCode, _, cErr := runBinary(t, binPath, 10*time.Second, "archive", cid)
			if cCode != 0 {
				t.Logf("cleanup archive %s failed (code=%d): %s", cid, cCode, cErr)
			}
		})

		items := pollListFor(t, binPath, e2eWorkspace, nil, 10*time.Second, func(items []map[string]any) bool {
			item, ok := findConversation(items, cid)
			return ok && item["title"] == "e2e-initial-title"
		})
		item, ok := findConversation(items, cid)
		if !ok || item["title"] != "e2e-initial-title" || item["is_archived"] != false {
			t.Fatalf("new session not found with expected fields: ok=%v item=%#v", ok, item)
		}

		// rename
		code, out, errOut = runBinary(t, binPath, 15*time.Second,
			"rename", cid, "e2e-renamed-title", "--json")
		if code != 0 {
			t.Fatalf("rename failed: code=%d out=%q err=%q", code, out, errOut)
		}
		var renamed map[string]any
		if err := json.Unmarshal([]byte(out), &renamed); err != nil {
			t.Fatalf("unmarshal rename: %v", err)
		}
		if renamed["type"] != "renamed" || renamed["title"] != "e2e-renamed-title" {
			t.Fatalf("rename output = %#v", renamed)
		}
		items = pollListFor(t, binPath, e2eWorkspace, nil, 10*time.Second, func(items []map[string]any) bool {
			item, ok := findConversation(items, cid)
			return ok && item["title"] == "e2e-renamed-title"
		})
		if item, ok := findConversation(items, cid); !ok || item["title"] != "e2e-renamed-title" {
			t.Fatalf("renamed title not reflected in list: ok=%v item=%#v", ok, item)
		}

		// archive
		code, out, errOut = runBinary(t, binPath, 15*time.Second, "archive", cid, "--json")
		if code != 0 {
			t.Fatalf("archive failed: code=%d out=%q err=%q", code, out, errOut)
		}
		var arch map[string]any
		if err := json.Unmarshal([]byte(out), &arch); err != nil {
			t.Fatalf("unmarshal archive: %v", err)
		}
		if arch["archived"] != true {
			t.Fatalf("archive output = %#v", arch)
		}

		items = pollListFor(t, binPath, e2eWorkspace, nil, 10*time.Second, func(items []map[string]any) bool {
			_, ok := findConversation(items, cid)
			return !ok
		})
		if _, ok := findConversation(items, cid); ok {
			t.Fatalf("archived conversation %s still appeared in default list", cid)
		}

		archItems := pollListFor(t, binPath, e2eWorkspace, []string{"--archived"}, 10*time.Second, func(items []map[string]any) bool {
			item, ok := findConversation(items, cid)
			return ok && item["is_archived"] == true
		})
		if item, ok := findConversation(archItems, cid); !ok || item["is_archived"] != true {
			t.Fatalf("archived conversation %s missing from --archived list: ok=%v item=%#v", cid, ok, item)
		}

		// unarchive
		code, out, errOut = runBinary(t, binPath, 15*time.Second, "unarchive", cid, "--json")
		if code != 0 {
			t.Fatalf("unarchive failed: code=%d out=%q err=%q", code, out, errOut)
		}
		var unarch map[string]any
		if err := json.Unmarshal([]byte(out), &unarch); err != nil {
			t.Fatalf("unmarshal unarchive: %v", err)
		}
		if unarch["archived"] != false {
			t.Fatalf("unarchive output = %#v", unarch)
		}
		items = pollListFor(t, binPath, e2eWorkspace, nil, 10*time.Second, func(items []map[string]any) bool {
			_, ok := findConversation(items, cid)
			return ok
		})
		if item, ok := findConversation(items, cid); !ok || item["is_archived"] != false {
			t.Fatalf("unarchived conversation %s missing from default list: ok=%v item=%#v", cid, ok, item)
		}
	})

	if convID == "" {
		t.Fatal("conversation was not created")
	}

	t.Run("send_and_system", func(t *testing.T) {
		code, out, errOut := runBinary(t, binPath, 75*time.Second,
			"send", "--conversation", convID, "--model", fastModel, "--wait", "--timeout", "60", "--json", "Reply with exactly: E2E_OK")
		if code != 0 {
			t.Fatalf("send --wait failed: code=%d out=%q err=%q", code, out, errOut)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) < 2 {
			t.Fatalf("expected >= 2 NDJSON lines, got %d:\n%s", len(lines), out)
		}
		var first map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
			t.Fatalf("unmarshal first NDJSON line: %v", err)
		}
		if first["type"] != "sent" {
			t.Fatalf("first NDJSON event = %#v, want type=sent", first)
		}

		var msgBuf strings.Builder
		var lastStatus string
		for _, line := range lines[1:] {
			var ev map[string]any
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("unmarshal NDJSON line %q: %v", line, err)
			}
			if ev["type"] == "message" {
				if d, ok := ev["delta"].(string); ok {
					msgBuf.WriteString(d)
				}
			}
			if ev["type"] == "status" {
				lastStatus, _ = ev["status"].(string)
			}
		}
		if !strings.Contains(msgBuf.String(), "E2E_OK") {
			t.Fatalf("concatenated message deltas = %q, want substring E2E_OK", msgBuf.String())
		}
		if lastStatus != "completed" {
			t.Fatalf("final status event = %q, want completed", lastStatus)
		}

		code, out, errOut = runBinary(t, binPath, 20*time.Second,
			"send", "--conversation", convID, "--system", "--sender", "e2e-bot", "--title", "E2E Note", "--json", "System note from E2E test")
		if code != 0 {
			t.Fatalf("send --system failed: code=%d out=%q err=%q", code, out, errOut)
		}
		var sysRes map[string]any
		if err := json.Unmarshal([]byte(out), &sysRes); err != nil {
			t.Fatalf("unmarshal send --system: %v", err)
		}
		if sysRes["type"] != "sent" {
			t.Fatalf("send --system result = %#v", sysRes)
		}
	})

	t.Run("watch_timeout_and_cancel", func(t *testing.T) {
		// Ensure conversation is idle before starting the slow run.
		pollListFor(t, binPath, e2eWorkspace, []string{"--running"}, 10*time.Second, func(items []map[string]any) bool {
			_, ok := findConversation(items, convID)
			return !ok
		})

		longPrompt := "Write a detailed 2000-word essay about the history of computing, do not stop early."
		code, _, errOut := runBinary(t, binPath, 20*time.Second,
			"send", "--conversation", convID, "--model", fastModel, longPrompt)
		if code != 0 {
			t.Fatalf("dispatch slow send failed: code=%d err=%q", code, errOut)
		}

		wCode, wOut, wErr := runBinary(t, binPath, 15*time.Second,
			"watch", "--timeout", "2", convID)
		if wCode != 124 {
			t.Logf("first watch attempt exited %d (out=%q err=%q); retrying with longer prompt and 1s timeout", wCode, wOut, wErr)
			retryPrompt := "Run a command or write an exhaustive 4000-word encyclopedia covering every computer architecture from 1940 to 2025 with full tables and code examples; do not stop early."
			code, _, errOut = runBinary(t, binPath, 20*time.Second,
				"send", "--conversation", convID, "--model", fastModel, retryPrompt)
			if code != 0 {
				t.Fatalf("retry slow send failed: code=%d err=%q", code, errOut)
			}
			wCode, wOut, wErr = runBinary(t, binPath, 15*time.Second,
				"watch", "--timeout", "1", convID)
			if wCode != 124 {
				t.Fatalf("expected watch --timeout to exit 124, got %d (out=%q err=%q)", wCode, wOut, wErr)
			}
		}

		cCode, cOut, cErr := runBinary(t, binPath, 15*time.Second,
			"cancel", convID, "--json")
		if cCode != 0 {
			t.Fatalf("cancel failed: code=%d out=%q err=%q", cCode, cOut, cErr)
		}
		var cancelled map[string]any
		if err := json.Unmarshal([]byte(cOut), &cancelled); err != nil {
			t.Fatalf("unmarshal cancel: %v", err)
		}
		if cancelled["type"] != "cancelled" {
			t.Fatalf("cancel result = %#v", cancelled)
		}

		stillRunning := true
		items := pollListFor(t, binPath, e2eWorkspace, []string{"--running"}, 10*time.Second, func(items []map[string]any) bool {
			_, ok := findConversation(items, convID)
			stillRunning = ok
			return !ok
		})
		if stillRunning {
			item, _ := findConversation(items, convID)
			t.Fatalf("conversation %s still running after cancel: %#v", convID, item)
		}
	})

	// Explicit archive check (t.Cleanup also acts as safety net on early failure).
	code, _, errOut := runBinary(t, binPath, 15*time.Second, "archive", convID, "--json")
	if code != 0 {
		t.Fatalf("final archive %s failed: code=%d err=%q", convID, code, errOut)
	}
	fmt.Fprintf(os.Stderr, "[e2e] archived test conversation %s\n", convID)
}
