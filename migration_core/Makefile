.PHONY: fmt lint test cover test-omni build clean

GO ?= go
GOIMPORTS ?= goimports
GOLANGCI_LINT ?= golangci-lint

fmt:
	$(GOIMPORTS) -w .

lint:
	@command -v $(GOLANGCI_LINT) >/dev/null 2>&1 || { echo "$(GOLANGCI_LINT) not found; install golangci-lint"; exit 1; }
	$(GOLANGCI_LINT) run ./...

test:
	$(GO) test -race -count=1 ./...

cover:
	$(GO) test -race -count=1 -covermode=atomic -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out

test-omni:
	@if [ -z "$${SPANNER_EMULATOR_HOST}" ] && [ -z "$${CORE_SPANNER_TEST_INSTANCE}" ]; then \
		echo "Set SPANNER_EMULATOR_HOST (e.g. localhost:9010 for Spanner Omni) or CORE_SPANNER_TEST_INSTANCE to run Spanner integration tests"; \
		exit 1; \
	fi
	CORE_REQUIRE_SPANNER_TESTS=1 $(GO) test -race -count=1 ./...

build:
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags="-s -w" -o bin/migration-core ./cmd/migration-core

clean:
	rm -rf bin/ coverage.out
