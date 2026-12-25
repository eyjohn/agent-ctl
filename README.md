# agent-ctl

Standalone CLI and Connect-RPC client for managing Antigravity conversations across workspaces and running stateless one-shot model calls (`GetModelResponse`) against the local Antigravity Language Server hub.

## Install

```bash
uv tool install --editable .
```

Link the Antigravity skill globally:

```bash
ln -sfn "$(pwd)/skill" ~/.gemini/config/skills/agent-ctl
```

## Hub Discovery

By default, `agent-ctl` globs `~/.gemini/*/daemon/hub_*.json` and connects to the newest live LS hub lockfile. Override with `--hub-config <path-to-hub.json-or-daemon-dir>`.

## Development

```bash
uv run ruff format .
uv run ruff check .
uv run mypy src tests
uv run pytest -q
```
