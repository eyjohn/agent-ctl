package agentls

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

type connectFixtures struct {
	Cases []struct {
		Name      string   `json:"name"`
		ChunksB64 []string `json:"chunks_b64"`
		Results   []struct {
			Frames []struct {
				Flags   byte           `json:"flags"`
				Payload map[string]any `json:"payload"`
			} `json:"frames"`
			RemainingB64 string `json:"remaining_b64"`
		} `json:"results"`
	} `json:"cases"`
}

func TestParseConnectFramesGolden(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "connect_frames.json"))
	if err != nil {
		t.Fatalf("read testdata/connect_frames.json: %v", err)
	}
	var fixtures connectFixtures
	if err := json.Unmarshal(raw, &fixtures); err != nil {
		t.Fatalf("unmarshal connect_frames.json: %v", err)
	}
	if len(fixtures.Cases) != 7 {
		t.Fatalf("expected 7 golden cases, got %d", len(fixtures.Cases))
	}

	for _, tc := range fixtures.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			if len(tc.ChunksB64) != len(tc.Results) {
				t.Fatalf("chunks/results length mismatch: %d vs %d", len(tc.ChunksB64), len(tc.Results))
			}
			var buf []byte
			for i, b64Chunk := range tc.ChunksB64 {
				chunk, err := base64.StdEncoding.DecodeString(b64Chunk)
				if err != nil {
					t.Fatalf("decode chunk %d: %v", i, err)
				}
				buf = append(buf, chunk...)
				frames, rem, err := ParseConnectFrames(buf)
				if err != nil {
					t.Fatalf("chunk %d ParseConnectFrames error: %v", i, err)
				}
				buf = rem

				want := tc.Results[i]
				if gotRem := base64.StdEncoding.EncodeToString(rem); gotRem != want.RemainingB64 {
					t.Fatalf("chunk %d remaining_b64 = %q, want %q", i, gotRem, want.RemainingB64)
				}
				if len(frames) != len(want.Frames) {
					t.Fatalf("chunk %d frame count = %d, want %d", i, len(frames), len(want.Frames))
				}
				for fi, gotF := range frames {
					wantF := want.Frames[fi]
					if gotF.Flags != wantF.Flags {
						t.Fatalf("chunk %d frame %d flags = %d, want %d", i, fi, gotF.Flags, wantF.Flags)
					}
					if !reflect.DeepEqual(gotF.Payload, wantF.Payload) {
						t.Fatalf("chunk %d frame %d payload = %#v, want %#v", i, fi, gotF.Payload, wantF.Payload)
					}
				}
			}
		})
	}
}

func TestModelEnumToInt(t *testing.T) {
	tests := []struct {
		in   string
		want int
	}{
		{"", 0},
		{"  ", 0},
		{"MODEL_UNSPECIFIED", 0},
		{"MODEL_PLACEHOLDER_M37", 1037},
		{" MODEL_PLACEHOLDER_M0 ", 1000},
		{"1042", 1042},
		{"MODEL_UNKNOWN", 0},
	}
	for _, tc := range tests {
		if got := ModelEnumToInt(tc.in); got != tc.want {
			t.Fatalf("ModelEnumToInt(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestDiscoverHubLiveDeadAndNewest(t *testing.T) {
	dir := t.TempDir()
	pid := os.Getpid()

	deadPath := filepath.Join(dir, "hub_4400.json")
	if err := os.WriteFile(deadPath, []byte(`{"pid":999999,"httpPort":4400,"csrfToken":"dead"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	olderAlive := filepath.Join(dir, "hub_4401.json")
	if err := os.WriteFile(olderAlive, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":4401,"csrfToken":"old-tok"}`, pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-10 * time.Minute)
	_ = os.Chtimes(olderAlive, oldTime, oldTime)

	newerAlive := filepath.Join(dir, "hub_4402.json")
	if err := os.WriteFile(newerAlive, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":"4402","csrfToken":"new-tok"}`, pid)), 0o600); err != nil {
		t.Fatal(err)
	}

	hub, err := DiscoverHub(dir)
	if err != nil {
		t.Fatalf("DiscoverHub() error: %v", err)
	}
	if hub.Port != "4402" || hub.CSRFToken != "new-tok" || hub.PID != pid {
		t.Fatalf("unexpected hub: %+v", hub)
	}

	// Single lockfile mode with dead PID fails
	if _, err := DiscoverHub(deadPath); err == nil {
		t.Fatal("expected error for dead hub lockfile")
	}

	// Empty dir fails fast with "not running"
	if _, err := DiscoverHub(t.TempDir()); err == nil {
		t.Fatal("expected error for empty daemon dir")
	}

	// Home glob scan (~/.gemini/*/daemon/hub_*.json)
	home := t.TempDir()
	daemonDir := filepath.Join(home, ".gemini", "antigravity", "daemon")
	if err := os.MkdirAll(daemonDir, 0o755); err != nil {
		t.Fatal(err)
	}
	oldFile := filepath.Join(daemonDir, "hub_4401.json")
	if err := os.WriteFile(oldFile, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":4401,"csrfToken":"old"}`, pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(oldFile, oldTime, oldTime)

	altDir := filepath.Join(home, ".gemini", "antigravity-alt", "daemon")
	if err := os.MkdirAll(altDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(altDir, "hub_4499.json"), []byte(fmt.Sprintf(`{"pid":%d,"httpPort":4499,"csrfToken":"home-tok"}`, pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	hub2, err := discoverHubWithHome("", home)
	if err != nil || hub2.Port != "4499" || hub2.CSRFToken != "home-tok" {
		t.Fatalf("discoverHubWithHome = (%+v, %v)", hub2, err)
	}
}

func TestClientCallUnaryRetryAndMappedMethods(t *testing.T) {
	dir := t.TempDir()
	pid := os.Getpid()

	var srv2Calls atomic.Int32
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv2Calls.Add(1)
		if r.Header.Get("x-codeium-csrf-token") != "tok-2" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Connect-Protocol-Version") != "1" {
			http.Error(w, "missing protocol header", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case LSSBasePath + "/GetUserStatus":
			_, _ = w.Write([]byte(`{"userStatus":{"email":"test@example.com"}}`))
		case LSSBasePath + "/ListProjects":
			_, _ = w.Write([]byte(`{"projectIds":["proj-1"]}`))
		case LSSBasePath + "/ReadProjects":
			_, _ = w.Write([]byte(`{"projects":[{"id":"proj-1","projectResources":{"resources":[{"folderUri":"file:///tmp/my-ws"}]}},{"id":"proj-2","projectResources":{"resources":[{"folderUri":"file:///tmp/my%20ws"}]}}]}`))
		case LSSBasePath + "/BadRequestMethod":
			http.Error(w, "bad input", http.StatusBadRequest)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv2.Close()

	u2, _ := url.Parse(srv2.URL)
	port2 := u2.Port()

	// srv1 always returns 503 and updates the lockfile to srv2 so retry succeeds.
	var srv1Calls atomic.Int32
	lockPath := filepath.Join(dir, "hub_test.json")
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv1Calls.Add(1)
		_ = os.WriteFile(lockPath, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":%s,"csrfToken":"tok-2"}`, pid, port2)), 0o600)
		http.Error(w, "restarting", http.StatusServiceUnavailable)
	}))
	defer srv1.Close()

	u1, _ := url.Parse(srv1.URL)
	port1 := u1.Port()
	if err := os.WriteFile(lockPath, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":%s,"csrfToken":"tok-1"}`, pid, port1)), 0o600); err != nil {
		t.Fatal(err)
	}

	client := NewClient(ClientOptions{
		DaemonDir: dir,
		CacheTTL:  30 * time.Second,
	})

	// 1. Unary call hits srv1 (503) -> invalidates hub -> refreshes to srv2 -> succeeds on retry
	status, err := client.GetUserStatus(context.Background())
	if err != nil {
		t.Fatalf("GetUserStatus error: %v", err)
	}
	if srv1Calls.Load() != 1 {
		t.Fatalf("expected 1 call to stale srv1, got %d", srv1Calls.Load())
	}
	if status["userStatus"] == nil {
		t.Fatalf("unexpected GetUserStatus response: %#v", status)
	}

	// 2. 400 / 404 do not retry
	before := srv2Calls.Load()
	_, err = client.CallUnary(context.Background(), "BadRequestMethod", nil)
	var httpErr *HTTPStatusError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected HTTPStatusError 400, got %v", err)
	}
	if srv2Calls.Load()-before != 1 {
		t.Fatalf("400 should not retry, calls=%d", srv2Calls.Load()-before)
	}

	// 3. ResolveProjectIDForCWD (including percent-encoded URI paths)
	pidRes, err := client.ResolveProjectIDForCWD(context.Background(), "/tmp/my-ws")
	if err != nil || pidRes != "proj-1" {
		t.Fatalf("ResolveProjectIDForCWD = (%q, %v), want proj-1", pidRes, err)
	}
	pidEsc, err := client.ResolveProjectIDForCWD(context.Background(), "/tmp/my ws")
	if err != nil || pidEsc != "proj-2" {
		t.Fatalf("ResolveProjectIDForCWD escaped = (%q, %v), want proj-2", pidEsc, err)
	}
}

func TestClientCallStream(t *testing.T) {
	dir := t.TempDir()
	pid := os.Getpid()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/connect+json" || r.Header.Get("Connect-Accept-Encoding") != "identity" {
			http.Error(w, "bad headers", http.StatusBadRequest)
			return
		}
		reqBytes, _ := io.ReadAll(r.Body)
		reqFrames, rem, err := ParseConnectFrames(reqBytes)
		if err != nil || len(rem) != 0 || len(reqFrames) != 1 {
			http.Error(w, "bad request envelope", http.StatusBadRequest)
			return
		}

		// Use raw_json_single + end_stream_empty from golden fixtures
		f1, _ := base64.StdEncoding.DecodeString("AAAAACZ7InVwZGF0ZXMiOiB7ImEiOiB7InN1bW1hcnkiOiAiT25lIn19fQ==")
		f2, _ := base64.StdEncoding.DecodeString("AgAAAAA=")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(f1)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		_, _ = w.Write(f2)
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	lockPath := filepath.Join(dir, "hub_stream.json")
	if err := os.WriteFile(lockPath, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":%s,"csrfToken":"stream-tok"}`, pid, u.Port())), 0o600); err != nil {
		t.Fatal(err)
	}

	client := NewClient(ClientOptions{DaemonDir: dir})
	var received []ConnectFrame
	err := client.SubscribeSummaries(context.Background(), func(f ConnectFrame) error {
		received = append(received, f)
		return nil
	})
	if err != nil {
		t.Fatalf("SubscribeSummaries error: %v", err)
	}
	if len(received) != 1 {
		t.Fatalf("expected 1 data frame before EndStream, got %d", len(received))
	}
}

func TestClientCallStreamRetryAndTruncatedEOF(t *testing.T) {
	dir := t.TempDir()
	pid := os.Getpid()

	var srv2Calls atomic.Int32
	var truncatedMode atomic.Bool
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv2Calls.Add(1)
		if r.URL.Path == LSSBasePath+"/BadStream" {
			http.Error(w, "bad stream", http.StatusBadRequest)
			return
		}
		if truncatedMode.Load() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte{0x00, 0x00, 0x00}) // incomplete 5-byte Connect frame header
			return
		}
		f1, _ := base64.StdEncoding.DecodeString("AAAAACZ7InVwZGF0ZXMiOiB7ImEiOiB7InN1bW1hcnkiOiAiT25lIn19fQ==")
		f2, _ := base64.StdEncoding.DecodeString("AgAAAAA=")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(f1)
		_, _ = w.Write(f2)
	}))
	defer srv2.Close()

	u2, _ := url.Parse(srv2.URL)
	lockPath := filepath.Join(dir, "hub_stream_retry.json")
	var srv1Calls atomic.Int32
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv1Calls.Add(1)
		_ = os.WriteFile(lockPath, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":%s,"csrfToken":"tok-2"}`, pid, u2.Port())), 0o600)
		http.Error(w, "restarting", http.StatusServiceUnavailable)
	}))
	defer srv1.Close()

	u1, _ := url.Parse(srv1.URL)
	if err := os.WriteFile(lockPath, []byte(fmt.Sprintf(`{"pid":%d,"httpPort":%s,"csrfToken":"tok-1"}`, pid, u1.Port())), 0o600); err != nil {
		t.Fatal(err)
	}

	client := NewClient(ClientOptions{DaemonDir: dir, CacheTTL: 30 * time.Second})

	var frames int
	err := client.SubscribeSummaries(context.Background(), func(ConnectFrame) error {
		frames++
		return nil
	})
	if err != nil || frames != 1 || srv1Calls.Load() != 1 {
		t.Fatalf("stream retry failed: err=%v frames=%d srv1Calls=%d", err, frames, srv1Calls.Load())
	}

	// 400 should not retry
	before := srv2Calls.Load()
	err = client.CallStream(context.Background(), "BadStream", map[string]any{}, nil)
	var httpErr *HTTPStatusError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected HTTPStatusError 400, got %v", err)
	}
	if srv2Calls.Load()-before != 1 {
		t.Fatalf("400 stream should not retry, calls=%d", srv2Calls.Load()-before)
	}

	// Truncated trailing bytes on EOF -> io.ErrUnexpectedEOF
	truncatedMode.Store(true)
	err = client.SubscribeSummaries(context.Background(), nil)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF, got %v", err)
	}
}

func TestAddedRPCsAndDefaults(t *testing.T) {
	type callRecord struct {
		method  string
		payload map[string]any
	}
	var calls []callRecord
	client := NewClient(ClientOptions{
		CallUnary: func(ctx context.Context, method string, payload any) (map[string]any, error) {
			raw, _ := json.Marshal(payload)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			calls = append(calls, callRecord{method: method, payload: m})
			if method == "StartCascade" {
				return map[string]any{"cascadeId": m["cascadeId"]}, nil
			}
			if method == "GetModelResponse" {
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("expected GetModelResponse to set a default deadline")
				}
				return map[string]any{"response": "ok"}, nil
			}
			return map[string]any{}, nil
		},
		CallStream: func(ctx context.Context, method string, payload any, onFrame func(ConnectFrame) error) error {
			raw, _ := json.Marshal(payload)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			calls = append(calls, callRecord{method: method, payload: m})
			return nil
		},
	})

	cid, err := client.StartCascade(context.Background(), "proj-1", "MODEL_FLASH", "")
	if err != nil || len(cid) != 36 {
		t.Fatalf("StartCascade = (%q, %v)", cid, err)
	}
	if _, err := client.SendUserCascadeMessage(context.Background(), cid, []map[string]any{{"text": "hi"}}, nil, "MODEL_FLASH"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.RenameCascade(context.Background(), cid, "  "); err == nil {
		t.Fatal("expected error for empty title")
	}
	if _, err := client.RenameCascade(context.Background(), cid, " Title "); err != nil {
		t.Fatal(err)
	}
	if _, err := client.SetArchived(context.Background(), cid, true); err != nil {
		t.Fatal(err)
	}
	if _, err := client.SendAgentMessage(context.Background(), cid, "hello", "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetModelResponse(context.Background(), GetModelResponseRequest{Prompt: "p", Model: "MODEL_M"}); err != nil {
		t.Fatal(err)
	}
	if err := client.StreamAgentState(context.Background(), cid, "sub-1", -80, nil); err != nil {
		t.Fatal(err)
	}

	if calls[4].payload["senderId"] != "agent-ctl" {
		t.Fatalf("SendAgentMessage default senderId = %v, want agent-ctl", calls[4].payload["senderId"])
	}
	if calls[6].method != "StreamAgentStateUpdates" || calls[6].payload["conversationId"] != cid {
		t.Fatalf("StreamAgentState payload = %#v", calls[6])
	}
}

func TestForceStopTreeAndForkRPCs(t *testing.T) {
	type callRecord struct {
		method  string
		payload map[string]any
	}
	var calls []callRecord
	client := NewClient(ClientOptions{
		CallUnary: func(ctx context.Context, method string, payload any) (map[string]any, error) {
			raw, _ := json.Marshal(payload)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			calls = append(calls, callRecord{method: method, payload: m})
			if method == "ForceStopCascadeTree" {
				return map[string]any{"stoppedConversationIds": []any{"c-1", "c-2"}}, nil
			}
			if method == "ForkConversation" {
				return map[string]any{"newCascadeId": "c-fork", "forkedAtStepIndex": 3}, nil
			}
			return map[string]any{}, nil
		},
	})

	stopRes, err := client.ForceStopCascadeTree(context.Background(), "c-1")
	if err != nil {
		t.Fatalf("ForceStopCascadeTree error: %v", err)
	}
	if got := stopRes["stoppedConversationIds"].([]any); len(got) != 2 {
		t.Fatalf("stoppedConversationIds = %#v", got)
	}

	if _, err := client.ForkConversation(context.Background(), "c-1", -1); err != nil {
		t.Fatalf("ForkConversation(-1) error: %v", err)
	}
	if _, err := client.ForkConversation(context.Background(), "c-1", 0); err != nil {
		t.Fatalf("ForkConversation(0) error: %v", err)
	}
	if _, err := client.ForkConversation(context.Background(), "c-1", 5); err != nil {
		t.Fatalf("ForkConversation(5) error: %v", err)
	}

	if calls[0].method != "ForceStopCascadeTree" || calls[0].payload["conversationId"] != "c-1" {
		t.Fatalf("call[0] = %#v", calls[0])
	}
	if calls[1].method != "ForkConversation" || calls[1].payload["sourceCascadeId"] != "c-1" {
		t.Fatalf("call[1] = %#v", calls[1])
	}
	if _, hasStep := calls[1].payload["forkAtStepIndex"]; hasStep {
		t.Fatalf("ForkConversation(-1) unexpectedly included forkAtStepIndex: %#v", calls[1].payload)
	}
	if calls[2].payload["forkAtStepIndex"] != float64(0) {
		t.Fatalf("ForkConversation(0) payload = %#v", calls[2].payload)
	}
	if calls[3].payload["forkAtStepIndex"] != float64(5) {
		t.Fatalf("ForkConversation(5) payload = %#v", calls[3].payload)
	}
}

func TestLiveHubSmoke(t *testing.T) {
	if os.Getenv("AGENT_LS_LIVE_SMOKE") != "1" {
		t.Skip("set AGENT_LS_LIVE_SMOKE=1 to run live Hub read-only smoke test")
	}
	client := NewClient(ClientOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	status, err := client.GetUserStatus(ctx)
	if err != nil {
		t.Fatalf("GetUserStatus failed: %v", err)
	}
	if len(status) == 0 {
		t.Fatal("GetUserStatus returned empty response")
	}
	t.Logf("Live Hub smoke OK: userStatus keys=%d", len(status))
}
