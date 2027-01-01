package cli

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDiscoverAndResolveAgentsPrecedence(t *testing.T) {
	home := t.TempDir()
	ws := filepath.Join(home, "repo", "sub")
	if err := os.MkdirAll(filepath.Join(home, "repo", ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}

	write := func(p, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write(filepath.Join(home, "repo", ".agents", "agents", "reviewer.md"), `---
name: reviewer
description: "Workspace reviewer"
---

Be strict workspace.
`)
	write(filepath.Join(home, ".gemini", "config", "agents", "reviewer.md"), `---
name: reviewer
description: "Global reviewer"
---

Be strict global.
`)
	write(filepath.Join(home, ".gemini", "config", "plugins", "demo", "agents", "plugin-agent.md"), `---
description: Plugin helper
---

Plugin body.
`)

	agents := DiscoverAgents(ws, home)
	if len(agents) != 2 {
		t.Fatalf("got %d agents (%#v), want 2", len(agents), agents)
	}
	if agents[0].Name != "reviewer" || agents[0].Description != "Workspace reviewer" || agents[0].Body != "Be strict workspace." {
		t.Fatalf("unexpected workspace agent: %#v", agents[0])
	}
	if agents[1].Name != "plugin-agent" || agents[1].Description != "Plugin helper" || agents[1].Body != "Plugin body." {
		t.Fatalf("unexpected plugin agent: %#v", agents[1])
	}

	resolved, err := ResolveAgent("reviewer", ws, home)
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Body != "Be strict workspace." {
		t.Fatalf("resolved wrong agent: %#v", resolved)
	}

	// Tilde workspace expansion (explicit homeDir and HOME env fallback).
	tildeAgents := DiscoverAgents("~/repo/sub", home)
	if len(tildeAgents) == 0 || tildeAgents[0].Body != "Be strict workspace." {
		t.Fatalf("DiscoverAgents ~/repo/sub with homeDir failed: %#v", tildeAgents)
	}
	t.Setenv("HOME", home)
	tildeEnvAgents := DiscoverAgents("~/repo/sub", "")
	if len(tildeEnvAgents) == 0 || tildeEnvAgents[0].Body != "Be strict workspace." {
		t.Fatalf("DiscoverAgents ~/repo/sub with HOME env failed: %#v", tildeEnvAgents)
	}

	directPath := filepath.Join(home, "custom.md")
	write(directPath, "Direct system prompt.")
	direct, err := ResolveAgent(directPath, ws, home)
	if err != nil {
		t.Fatal(err)
	}
	if direct.Name != "custom" || direct.Body != "Direct system prompt." {
		t.Fatalf("unexpected direct agent: %#v", direct)
	}
}

func TestApplyAgentHelpers(t *testing.T) {
	a := AgentDef{Name: "critic", Body: "Challenge everything."}
	gotPrompt := applyAgentToPrompt(a, "Review this idea")
	wantPrompt := "<agent_instructions name=\"critic\">\nChallenge everything.\n</agent_instructions>\n\nReview this idea"
	if gotPrompt != wantPrompt {
		t.Fatalf("prompt = %q, want %q", gotPrompt, wantPrompt)
	}
	if gotSys := applyAgentToSystem(a, "Return JSON."); gotSys != "Challenge everything.\n\nReturn JSON." {
		t.Fatalf("system = %q", gotSys)
	}
}
