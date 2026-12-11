SHELL := /bin/sh

GO            ?= go
export CGO_ENABLED ?= 0
BIN           := bin
VERSION       ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS       := -s -w -X github.com/conduitsync/conduit/internal/version.Version=$(VERSION)
STATICCHECK   := $(BIN)/staticcheck
# Paths are relative so the Makefile works from directories whose names
# contain spaces or quotes.
STATICCHECK_VERSION := v0.8.2

# Integration tests create and drop their own conduit_test_* databases
# through this administrative connection.
CONDUIT_TEST_DATABASE_URL ?= postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable
export CONDUIT_TEST_DATABASE_URL

TLA2TOOLS_JAR ?=

.PHONY: all build test test-short race lint vet fmt fmt-check tidy tools tla tla-lag sim e2e clean

all: fmt-check vet lint test build

build:
	@mkdir -p $(BIN)
	$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN)/ ./cmd/...

# Full suite including PostgreSQL integration tests, with the race detector.
# The race detector needs cgo; it is enabled for this target only.
test:
	CGO_ENABLED=1 $(GO) test -race -p 4 -count=1 ./...

# Unit tests only: PostgreSQL integration tests skip without a database URL.
test-short:
	CONDUIT_TEST_DATABASE_URL= $(GO) test -p 4 -count=1 ./...

vet:
	$(GO) vet ./...

lint: vet $(STATICCHECK)
	$(STATICCHECK) ./...

$(STATICCHECK):
	@mkdir -p $(BIN)
	GOBIN="$$(pwd)/$(BIN)" $(GO) install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)

tools: $(STATICCHECK)

fmt:
	gofmt -s -w .

fmt-check:
	@out=$$(gofmt -s -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

tidy:
	$(GO) mod tidy

# Model-check the TLA+ specification of the write-intent protocol.
tla:
	@if [ -z "$(TLA2TOOLS_JAR)" ]; then echo "set TLA2TOOLS_JAR to the path of tla2tools.jar"; exit 2; fi
	cd spec/tla && java -XX:+UseParallelGC -cp "$(TLA2TOOLS_JAR)" tlc2.TLC -workers 4 -deadlock -config IntentProtocol.cfg IntentProtocol.tla

# Model-check the lookup-only configuration whose visibility lag exceeds the
# settle delay. TLC must find the NoDuplicateCreate counterexample (exit 12);
# the target fails if it does not, because then the model no longer shows
# the residual window it documents.
tla-lag:
	@if [ -z "$(TLA2TOOLS_JAR)" ]; then echo "set TLA2TOOLS_JAR to the path of tla2tools.jar"; exit 2; fi
	@cd spec/tla && rc=0; java -XX:+UseParallelGC -cp "$(TLA2TOOLS_JAR)" tlc2.TLC -workers 4 -deadlock \
		-config IntentProtocolLag.cfg IntentProtocol.tla > tlc-output-lag.run.txt 2>&1 || rc=$$?; \
	rm -rf states IntentProtocol_TTrace_*; \
	if [ "$$rc" = 12 ] && grep -q "Invariant NoDuplicateCreate is violated" tlc-output-lag.run.txt; then \
		echo "expected counterexample found: Invariant NoDuplicateCreate is violated (output in spec/tla/tlc-output-lag.run.txt)"; \
	else cat tlc-output-lag.run.txt; echo "TLC exit $$rc: expected the NoDuplicateCreate counterexample"; exit 1; fi

# End-to-end run of the full composition against PostgreSQL (see tests/e2e).
e2e:
	CGO_ENABLED=1 $(GO) test -race -count=1 -v ./tests/e2e/

# Deterministic simulation with many seeds (see internal/sim).
sim:
	$(GO) test -count=1 -run 'TestSimulation' ./internal/sim/... -args -sim.seeds=2000

clean:
	rm -rf $(BIN)
