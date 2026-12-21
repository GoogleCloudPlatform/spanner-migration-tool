.PHONY: fmt lint test test-omni build clean

GO ?= go
GOIMPORTS ?= goimports
GOLANGCI_LINT ?= golangci-lint

fmt:
	$(GOIMPORTS) -w .

lint:
	@command -v $(GOIMPORTS) >/dev/null 2>&1 || { echo "$(GOIMPORTS) not found; install golang.org/x/tools/cmd/goimports"; exit 1; }
	@command -v $(GOLANGCI_LINT) >/dev/null 2>&1 || { echo "$(GOLANGCI_LINT) not found; install golangci-lint"; exit 1; }
	@unformatted=$$($(GOIMPORTS) -l .) || exit 1; \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted files (run make fmt):"; \
		echo "$$unformatted"; \
		exit 1; \
	fi
	$(GO) vet ./...
	$(GOLANGCI_LINT) run ./...

test:
	$(GO) test -race -count=1 ./...

test-omni:
	@if [ -z "$${SPANNER_EMULATOR_HOST}" ] && [ -z "$${CORE_SPANNER_TEST_INSTANCE}" ]; then \
		echo "Set SPANNER_EMULATOR_HOST (e.g. localhost:9010 for Spanner Omni) or CORE_SPANNER_TEST_INSTANCE to run Spanner integration tests"; \
		exit 1; \
	fi
	$(GO) test -race -count=1 ./...

build:
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags="-s -w" -o bin/migration-core ./cmd/migration-core

clean:
	rm -rf bin/
