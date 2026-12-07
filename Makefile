# QuePaxa for Go — developer entry points. Every CI job calls one of these.

GO        ?= go
PKGS      ?= ./...
SEEDS     ?= 200
FUZZTIME  ?= 15s
SIMFLAGS  ?=

.PHONY: all build vet lint test test-short race goldens rewrite sim sim-long canary fuzz-smoke \
        robustness robustness-long e2e tla tla-trace bench bench-micro cover clean ci membership-model \
        kube-test kube-image kube-e2e

all: build vet test

build:
	$(GO) build $(PKGS)

vet:
	$(GO) vet $(PKGS)

lint:
	golangci-lint run $(PKGS)

## Unit tests, datadriven goldens, a short simulator run and short
## robustness runs, with the race detector (multi-process e2e is skipped).
test:
	$(GO) test -race -short -count=1 $(PKGS)

test-short:
	$(GO) test -short -count=1 $(PKGS)

## Regenerate datadriven golden files after an intentional output change.
rewrite:
	$(GO) test ./quepaxatest/... -count=1 -rewrite

## Deterministic simulation over many seeds (see docs/testing.md).
sim:
	$(GO) test ./internal/sim/ -count=1 -run 'TestSim' -sim.seeds=$(SEEDS) $(SIMFLAGS)

sim-long:
	$(GO) test ./internal/sim/ -count=1 -timeout 2h -run 'TestSim' -sim.seeds=20000 -sim.long $(SIMFLAGS)

## Every canary bug must be caught by the simulator.
canary:
	$(GO) test ./internal/sim/ -count=1 -run 'TestCanaries' -v

## Exhaustive small-scope check of the membership planner and restart
## rule, random walks, convergence, and the planner canaries.
membership-model:
	$(GO) test ./membership/ -count=1 -run 'TestPlan' -v

## The kube module (nested Go module): unit tests with the fake clientset,
## the shipped manifests checked, and the e2e test compiled.
kube-test:
	cd kube && $(GO) vet ./... && $(GO) vet -tags e2e ./... && $(GO) test -race -count=1 ./...

## The kind end-to-end test image (see kube/e2e/Dockerfile).
kube-image:
	cd kube && CGO_ENABLED=0 $(GO) build -trimpath -o e2e/bin/app ./e2e/app
	docker build -t quepaxa-e2e:dev kube/e2e

## Kind end-to-end test: needs a cluster from kube/e2e/kind.yaml with the
## image loaded (see .github/workflows/kind.yml).
kube-e2e:
	cd kube && $(GO) test -tags e2e -count=1 -timeout 50m -v ./e2e/

## Short native fuzzing of every fuzz target.
fuzz-smoke:
	@set -e; for pkg in $$($(GO) list ./...); do \
	  for f in $$($(GO) test -list '^Fuzz' $$pkg 2>/dev/null | grep '^Fuzz' || true); do \
	    echo "== $$pkg $$f"; $(GO) test $$pkg -run '^$$' -fuzz "^$$f$$" -fuzztime $(FUZZTIME); \
	  done; done

## Linearizability under faults, in-process cluster.
robustness:
	$(GO) test ./tests/robustness/... -count=1 -timeout 30m -v

## Longer robustness runs with the race detector.
robustness-long:
	QUEPAXA_ROBUSTNESS_DURATION=60s $(GO) test -race ./tests/robustness/... -count=1 -timeout 60m -v

## Multi-process chaos (builds the server binary).
e2e:
	$(GO) test ./tests/e2e/... -count=1 -timeout 30m -v

## TLA+ model checking (downloads a pinned TLC on first use).
## TLAFLAGS=--quick skips the large models marked "nightly".
TLAFLAGS ?=
tla:
	./tla/run.sh $(TLAFLAGS)

## Check simulator traces of the Go code against the TLA+ spec.
TRACE_SEEDS ?= 3
tla-trace:
	./tla/trace.sh $(TRACE_SEEDS)

bench:
	$(GO) test -run '^$$' -bench . -benchmem -count=5 ./qpb/ ./wal/ . ./tests/bench/... | tee bench.txt

## Protocol, codec and WAL micro-benchmarks only (used by the bench workflow).
BENCHOUT ?= bench.txt
bench-micro:
	$(GO) test -run '^$$' -bench . -benchmem -count=6 ./qpb/ ./wal/ . | tee $(BENCHOUT)

cover:
	$(GO) test -count=1 -coverprofile=coverage.out ./ ./qpb/ ./wal/ ./vfs/ ./node/ ./kv/
	$(GO) tool cover -func=coverage.out | tail -1

ci: build vet lint test canary membership-model kube-test sim fuzz-smoke

clean:
	rm -rf coverage.out bench.txt
