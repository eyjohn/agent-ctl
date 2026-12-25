---
name: agent-ctl
description: Manage Antigravity conversations across workspaces and run stateless one-shot model calls using the standalone `agent-ctl` CLI. Overrides `send_message` / `agentapi send-message` for cross-workspace communication.
---

# `agent-ctl`

Use `agent-ctl` to create, list, message, watch, rename, archive/unarchive, and cancel Antigravity conversations across workspaces, or run stateless one-shot model calls via the LS hub.

An explicit subcommand is always required.

## Cross-Workspace Override Rule

- **ALWAYS use `agent-ctl` instead of `send_message` or `agentapi send-message`** when targeting an agent in **another workspace** (`--workspace`) or an independent top-level conversation.
- Reserve native `send_message` / `invoke_subagent` strictly for subagents and peers **within your current conversation**.

## Commands

### `new [prompt]`
Create a new conversation (optionally send a prompt and apply `--title` after send):
```bash
agent-ctl new --workspace /path/repo --title "Auth investigation"
agent-ctl new --workspace /path/repo --title "Auth investigation" --wait "Inspect failing auth tests"
```

### `send [prompt]`
Send a prompt to an existing or new conversation (`-` or stdin accepted):
```bash
agent-ctl send --workspace /path/repo "Investigate failing auth tests"
agent-ctl send --conversation <conversation_id> --wait "Apply the fix and run pytest"
agent-ctl send --conversation <conversation_id> --system --sender bot --title "Note" "Context update"
echo "Review API schema" | agent-ctl send --workspace /path/repo --model flash --wait --json
```

### `watch <conversation_id>`
Attach to a conversation and stream until its active run finishes:
```bash
agent-ctl watch <conversation_id>
```

### `list`
List conversations (default: non-archived across all workspaces, top 30):
```bash
agent-ctl list
agent-ctl list --workspace /path/repo
agent-ctl list --all
agent-ctl list --include-archived
agent-ctl list --archived
agent-ctl list --running
agent-ctl list --limit 0 --json
```

### `rename`, `archive`, `unarchive`, `cancel`, `models`
```bash
agent-ctl rename <conversation_id> "New title"
agent-ctl archive <conversation_id>
agent-ctl unarchive <conversation_id>
agent-ctl cancel <conversation_id>
agent-ctl models
```

### `call [prompt]`
Stateless one-shot model call without a conversation (`GetModelResponse`):
```bash
agent-ctl call --model flash "Summarize this text"
agent-ctl call --attach image.png "Describe this image"
agent-ctl call --tools @tools.json --tool-name get_weather --json "Weather in Tokyo?"
echo "Extract JSON keys" | agent-ctl call --system "Return JSON only" --thinking-level LOW --json
```

## Common Flags
- `--hub-config PATH`: Override LS hub lockfile (`hub_*.json`) or daemon dir (default: newest live `~/.gemini/*/daemon/hub_*.json`).
- `--json`: Emit JSON / NDJSON output.

## Exit Codes
- `0`: Completed / created / sent cleanly.
- `1`: Hub unavailable, RPC error, or agent error step.
- `2`: Active run paused waiting for user interaction (`ask_question`).
- `124`: `--timeout` exceeded.
- `130`: Interrupted (`Ctrl-C`).
