SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

OS := $(shell uname -s | tr '[:upper:]' '[:lower:]')
ifeq ($(filter darwin linux,$(OS)),)
$(error Unsupported OS: $(OS). Supported: darwin, linux)
endif

AUTO_INSTALL ?= false
export AUTO_INSTALL
export GOTOOLCHAIN := local
export GO_VERSION := $(shell awk '$$1 == "go" { print $$2; exit }' go.mod)
ifeq ($(OS),linux)
export DGDAO_GO := $(or $(XDG_CACHE_HOME),$(HOME)/.cache)/dgdao/go$(GO_VERSION)
export PATH := $(DGDAO_GO)/bin:$(PATH)
endif
ifeq ($(OS)-$(AUTO_INSTALL),darwin-true)
export PATH := /opt/homebrew/bin:/usr/local/bin:$(PATH)
endif

.PHONY: help deps setup deps-go deps-modules deps-cc deps-docker deps-compose
.PHONY: check gen build vet test test-load test-integration

help: ## List targets
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' Makefile

deps: deps-modules deps-cc deps-compose ## Check dependencies (AUTO_INSTALL=true installs missing tools)

setup: ## Install missing tools and download Go modules
	@$(MAKE) deps AUTO_INSTALL=true

deps-go deps-cc deps-docker deps-compose:
	@bash scripts/deps.sh $(OS) $(@:deps-%=%)

deps-cc: deps-go
deps-compose: deps-docker

deps-modules: deps-go
	@go mod download
	@echo "ok: Go modules"

check: build vet test ## Build, vet and run embedded tests

gen: deps-modules ## Check Go dependencies (this module has no generators)

build: gen ## Build all packages
	go build ./...

vet: gen ## Run go vet on all packages
	go vet ./...

test: gen deps-cc ## Run the short suite with embedded Dgraph and the race detector
	go test -short -race -timeout 15m -v ./...

test-load: gen deps-cc ## Run the load tests with the race detector
	go test -race -v ./load_test/...

test-integration: gen deps-cc deps-compose ## Run the full suite with an isolated Dgraph cluster
	DGDAO_ROLLBACK_TESTS="TestTxnRollback TestTxnCommitConflict TestBoundUpsertConflict TestTxnDeleteQuery TestMutationRequest" bash dgtest/run.sh

.PHONY: clean
clean: ## Remove *_gen.go files from the source tree
	@find . -type d ! -name . \( -name .git -o -name .worktrees -o -name .cache -o -name vendor \
		-o -name node_modules -o -name __pycache__ -o -exec test -e '{}/.git' \; \) \
		-prune -o -type f -name '*_gen.go' -exec rm -f {} +
