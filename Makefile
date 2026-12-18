BIN_DIR     := bin/release
AGENT_BIN   := $(BIN_DIR)/grpc-agent
SERVER_BIN  := $(BIN_DIR)/grpc-server
RUST_TARGET := x86_64-unknown-linux-musl
RUST_BIN    := rust_engine/target/$(RUST_TARGET)/release/rust_engine
MODULE      := github.com/sequoia-phan/high-throughput-io

GO_BIN   ?= go
GO_BUILD := CGO_ENABLED=0 GOOS=linux $(GO_BIN) build

.DEFAULT_GOAL := help
.PHONY: help build build-go build-agent build-server build-rust run-local run-agent \
        test test-go test-rust lint fmt proto validate-config \
        clean clean-go clean-rust scp-agent scp-server scp-rust scp-all

help: ## List the targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

##@ Build (static Linux binaries)
build: build-go build-rust ## Build everything
build-go: build-agent build-server ## Build the agent and the orchestrator

build-agent: ## Build bin/release/grpc-agent
	$(GO_BUILD) -o $(AGENT_BIN) ./cmd/agent
	@echo "Run it: ./$(AGENT_BIN) -server 127.0.0.1:50099   (guide: docs/AGENT.md)"

build-server: ## Build bin/release/grpc-server (the orchestrator)
	$(GO_BUILD) -o $(SERVER_BIN) ./cmd/orchestrator

build-rust: ## Build the Rust engine (needs the musl target)
	cd rust_engine && cargo build --release --locked --target $(RUST_TARGET)

##@ Run
run-local: ## Build and run the engine and orchestrator until Ctrl+C
	scripts/run-local.sh

run-agent: build-agent ## Build and run the agent: SERVER=host:port ID=name INTERVAL=1ms LOG_LEVEL=debug
	./$(AGENT_BIN) $(if $(SERVER),-server $(SERVER)) $(if $(ID),-id $(ID)) $(if $(INTERVAL),-interval $(INTERVAL)) $(if $(LOG_LEVEL),-log-level $(LOG_LEVEL))

##@ Check
test: test-go test-rust ## Run all tests
test-go: ## Run the Go tests with the race detector
	$(GO_BIN) test -race ./...
test-rust: ## Run the Rust tests
	cd rust_engine && cargo test --locked

lint: ## Run the same format and lint checks as CI
	@test -z "$$(gofmt -l cmd internal)" || { echo "run 'make fmt' on:"; gofmt -l cmd internal; exit 1; }
	$(GO_BIN) build -o /dev/null ./...
	$(GO_BIN) vet ./...
	cd rust_engine && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings

fmt: ## Format Go and Rust code
	gofmt -w cmd internal
	cd rust_engine && cargo fmt

validate-config: ## Validate manifests, Helm values and dashboards (needs docker, helm)
	scripts/ci/validate-config.sh

proto: ## Regenerate internal/metricspb from proto/metrics.proto
	protoc --go_out=. --go_opt=module=$(MODULE) \
	  --go-grpc_out=. --go-grpc_opt=module=$(MODULE) proto/metrics.proto

##@ Clean
clean: clean-go clean-rust ## Remove all build output
clean-go:
	rm -rf bin
clean-rust:
	cd rust_engine && cargo clean

##@ Copy binaries: make scp-agent SCP_HOST=... SCP_USER=... SCP_DEST=... SCP_KEY=...
define scp-cmd
	@test -n "$(SCP_KEY)" && test -n "$(SCP_USER)" && test -n "$(SCP_HOST)" && test -n "$(SCP_DEST)" || \
	  { echo "set SCP_KEY, SCP_USER, SCP_HOST and SCP_DEST"; exit 1; }
	scp -i "$(SCP_KEY)" $(1) "$(SCP_USER)@$(SCP_HOST):$(SCP_DEST)/"
endef

scp-agent: build-agent ## Copy the agent to a host
	$(call scp-cmd,$(AGENT_BIN))
scp-server: build-server ## Copy the orchestrator to a host
	$(call scp-cmd,$(SERVER_BIN))
scp-rust: build-rust ## Copy the Rust engine to a host
	$(call scp-cmd,$(RUST_BIN))
scp-all: build ## Copy all three binaries to a host
	$(call scp-cmd,$(AGENT_BIN) $(SERVER_BIN) $(RUST_BIN))
