# code-telemetry build glue
#
# `make build` produces a stamped binary at bin/code-telemetry. Version metadata
# is injected via -ldflags so `code-telemetry --version` reports a real build
# identifier instead of "dev". When the working tree has no commits or no tags
# (e.g. fresh internal clone) the defaults from internal/version/version.go win.

SHELL := /usr/bin/env bash

GO          ?= go
PKG         := github.com/abhirupghosh/code-telemetry
BIN_DIR     := bin
BIN         := $(BIN_DIR)/code-telemetry

VERSION     ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# `git rev-parse HEAD` prints "HEAD" to stdout even when it errors out on a
# repo with no commits, so we route stderr+stdout to /dev/null and fall back
# explicitly. Otherwise the linker sees "HEAD\nunknown" and fails.
COMMIT      ?= $(shell git rev-parse --verify HEAD 2>/dev/null || echo unknown)
BUILD_TIME  ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

LDFLAGS := -X $(PKG)/internal/version.Version=$(VERSION) \
           -X $(PKG)/internal/version.Commit=$(COMMIT) \
           -X $(PKG)/internal/version.BuildTime=$(BUILD_TIME)

.PHONY: build
build: ## Build the daemon with version metadata stamped in.
	@mkdir -p $(BIN_DIR)
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/code-telemetry
	@echo "built $(BIN) ($(VERSION))"

.PHONY: test
test: ## Run all tests with race detector.
	$(GO) test ./... -race -count=1

.PHONY: vet
vet:
	$(GO) vet ./...

.PHONY: fmt-check
fmt-check:
	@out=$$(gofmt -l .); \
	  if [ -n "$$out" ]; then echo "not gofmt clean:"; echo "$$out"; exit 1; fi

.PHONY: tidy
tidy:
	$(GO) mod tidy

.PHONY: clean
clean:
	rm -rf $(BIN_DIR) dist

# Cross-compiled release artifacts. Outputs tarballs under dist/ for each
# target. Invoked by the CI release workflow on tag pushes; safe to run
# locally for smoke-tests.
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.PHONY: release
release:
	@rm -rf dist && mkdir -p dist
	@for p in $(PLATFORMS); do \
	  os=$${p%/*}; arch=$${p#*/}; \
	  name=code-telemetry_$(VERSION)_$${os}_$${arch}; \
	  echo "==> $$name"; \
	  GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 \
	    $(GO) build -ldflags "$(LDFLAGS)" -o dist/$$name/code-telemetry ./cmd/code-telemetry; \
	  cp README.md dist/$$name/ 2>/dev/null || true; \
	  cp -r deploy dist/$$name/ 2>/dev/null || true; \
	  cp -r scripts dist/$$name/ 2>/dev/null || true; \
	  tar -C dist -czf dist/$$name.tar.gz $$name; \
	  rm -rf dist/$$name; \
	done
	@(cd dist && sha256sum *.tar.gz > SHA256SUMS)
	@ls -lh dist/

.PHONY: help
help:
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t/'
