# agent-ctl

Standalone Go CLI (zero external dependencies) and Connect-RPC client for managing Antigravity conversations across workspaces and running stateless one-shot model calls (`GetModelResponse`) against the local Antigravity Language Server hub.

## Build & Install

```bash
make build
make install
```

`make install` builds `bin/agent-ctl` and installs it to `~/.local/bin/agent-ctl`.

Link the Antigravity skill globally:

```bash
ln -sfn "$(pwd)/skill" ~/.gemini/config/skills/agent-ctl
```

## Hub Discovery

By default, `agent-ctl` globs `~/.gemini/*/daemon/hub_*.json` and connects to the newest live LS hub lockfile. Override with `--hub-config <path-to-hub.json-or-daemon-dir>`.

## Development

```bash
gofmt -l .
make vet
make test
make test-e2e   # runs live E2E suite against running Antigravity LS Hub
```
