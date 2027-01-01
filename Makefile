.PHONY: build test test-e2e vet install

build:
	go build -o bin/agent-ctl ./cmd/agent-ctl

test:
	go test -race ./...

test-e2e:
	AGENT_CTL_LIVE_E2E=1 go test -v -count=1 -race ./internal/cli -run TestLiveE2E

vet:
	go vet ./...

install: build
	mkdir -p ~/.local/bin
	rm -f ~/.local/bin/agent-ctl
	install -m 0755 bin/agent-ctl ~/.local/bin/agent-ctl
