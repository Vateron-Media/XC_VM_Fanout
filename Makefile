.DEFAULT_GOAL := help
PYTHON ?= python3
GO ?= go
TEST_FLAGS ?=
COVERAGE_FILE ?= $(OUT)/coverage.out
# Keep bench caches writable in restricted shells; explicit Go env overrides win.
export GOCACHE ?= /tmp/fanout-go-cache-$(shell id -u)
export GOMODCACHE ?= /tmp/fanout-go-modcache-$(shell id -u)
BIN_DIR ?= /tmp/fanout-bin
PROFILE ?= smoke
TOPOLOGY ?= single
CLIENTS ?= 2
STREAMS ?= 2
DURATION ?= 60
SESSION_SECONDS ?= 60
RUN_ID := $(shell date +%s%N)
OUT ?= /tmp/fanout-run-$(RUN_ID)
SOURCES_OUT ?= /tmp/fanout-sources-$(shell id -u)
STREAM ?= control
MODE ?= normal
STEPS ?=
BASELINE ?=
SCENARIO ?=
THRESHOLDS ?=

.PHONY: help build diagrams test coverage check-coverage vet test-core doctor selftest catalog-selftest detector-negative run scenario scenarios smoke regression load soak negative plot check-capture sources-start sources-catalog sources-status sources-fault sources-stop

help:
	@printf '%s\n' \
	  'make build                    Build fanout, agent, node (Go >= 1.23)' \
	  'make diagrams                 Render architecture PNG/SVG (requires Graphviz)' \
	  'make test [TEST_FLAGS="-race -cover"] Run all Go tests from internal/tests' \
	  'make coverage                 Run all Go tests; require exact 100% in the main module' \
	  'make vet                      Analyze source and relocated Go tests' \
	  'make test-core                Run buffer/config/media tests with Go race detector' \
	  'make doctor                   Probe sockets and dist binary versions' \
	  'make selftest                 Check moving/frozen generators without sockets' \
	  'make catalog-selftest         Verify continuous source clock and reader isolation' \
	  'make detector-negative        Offline stale-frame check; expected nonzero' \
	  'make smoke|regression|load|soak Build and run real daemon on this PC' \
	  'make negative                 Daemon stale-frame check; expected nonzero' \
	  'make scenarios                List independent scenario IDs' \
	  'make scenario SCENARIO=direct_ts STREAM=high DURATION=60' \
	  'make sources-start|sources-catalog|sources-status|sources-stop' \
	  'make sources-fault STREAM=control MODE=freeze   (normal removes fault)' \
	  'make plot OUT=/tmp/prior-run   Rebuild interactive HTML + SVG report' \
	  'make check-capture CAPTURE=/path/sample.ts OUT=/tmp/capture-check   Strict offline video check' \
	  'Options: OUT= SOURCES_OUT= CLIENTS= STREAMS= DURATION= SESSION_SECONDS= SCENARIO= STREAM= TOPOLOGY= STEPS="1 4 8" BASELINE= THRESHOLDS='

diagrams:
	$(PYTHON) docs/diagrams/render.py

build:
	@mkdir -p "$(BIN_DIR)"
	CGO_ENABLED=0 GOWORK=off $(GO) build -o "$(BIN_DIR)/xc_fanout" ./cmd/xc_fanout
	CGO_ENABLED=0 GOWORK=off $(GO) build -o "$(BIN_DIR)/xc_agent" ./cmd/xc_agent
	CGO_ENABLED=0 GOWORK=off $(GO) build -o "$(BIN_DIR)/xc_node" ./cmd/xc_node

test:
	GOWORK=off GO="$(GO)" $(GO) run ./internal/tests test $(TEST_FLAGS) ./...

coverage:
	@mkdir -p "$(dir $(COVERAGE_FILE))"
	GOWORK=off GO="$(GO)" $(GO) run ./internal/tests test $(TEST_FLAGS) -coverprofile="$(COVERAGE_FILE)" ./...
	$(MAKE) check-coverage COVERAGE_FILE="$(COVERAGE_FILE)"

check-coverage:
	@awk 'NR > 1 { \
	  counts[$$1] = $$2; hits[$$1] += $$3 \
	} END { \
	  for (block in counts) { \
	    statements += counts[block]; \
	    if (counts[block] > 0 && !hits[block]) { print "Uncovered: " block " (" counts[block] " statements)"; missing += counts[block] } \
	  } \
	  if (!statements) { print "No Go coverage found"; exit 1 } \
	  if (missing) { print "Uncovered Go statements: " missing; exit 1 } \
	  printf "main Go module: 100%% (%d statements)\n", statements \
	}' "$(COVERAGE_FILE)"

vet:
	GOWORK=off GO="$(GO)" $(GO) run ./internal/tests vet ./...

test-core:
	@mkdir -p "$(OUT)"
	GOWORK=off GO="$(GO)" $(GO) run ./internal/tests test -race -json ./internal/fanout/hub ./internal/fanout/ingest ./internal/fanout/config \
	  ./internal/media/ts/... ./internal/media/fmp4 ./internal/media/hlscrypt ./internal/shared/... > "$(OUT)/core-race.jsonl"
	GOWORK=off GO="$(GO)" $(GO) run ./internal/tests test -race -json ./internal/fanout/server \
	  -run '^(TestEvents.*|TestHLSSegmentCache.*|TestGateDropsSegmentCache|TestReRegisteringWithTheSameKeyKeepsTheCache|TestApplyConfigShrinkKeepsViewersInsideTheNewRing|TestIdleStopRespectsRefsAndAccess|TestIdleStopReleasesTheRing)$$' > "$(OUT)/handlers-race.jsonl"
	@printf 'Test results: %s/core-race.jsonl and %s/handlers-race.jsonl\n' "$(OUT)" "$(OUT)"

doctor:
	$(PYTHON) test/bench.py doctor --out "$(OUT)"

selftest:
	$(PYTHON) -m unittest discover -s test -p 'test_bench_*.py' -v
	$(PYTHON) test/bench.py selftest --out "$(OUT)"
	$(PYTHON) test/test_stream_source.py --out "$(OUT)"
	$(PYTHON) test/bench.py plot --out "$(OUT)"

catalog-selftest:
	$(PYTHON) test/test_stream_source.py --out "$(OUT)"
	$(PYTHON) test/bench.py plot --out "$(OUT)"

detector-negative:
	$(PYTHON) test/bench.py selftest --negative --out "$(OUT)"

scenarios:
	$(PYTHON) test/bench.py run --list-scenarios

run scenario smoke regression load soak negative: build
	$(PYTHON) test/bench.py run --profile $(if $(filter run negative scenario,$@),$(PROFILE),$@) \
	  --topology "$(TOPOLOGY)" --fanout-bin "$(BIN_DIR)/xc_fanout" --agent-bin "$(BIN_DIR)/xc_agent" \
	  --clients "$(CLIENTS)" --streams "$(STREAMS)" --duration "$(DURATION)" --session-seconds "$(SESSION_SECONDS)" --stream "$(STREAM)" --out "$(OUT)" \
	  $(if $(filter negative,$@),--negative,) $(if $(STEPS),--steps $(STEPS),) $(if $(BASELINE),--baseline "$(BASELINE)",) \
	  $(foreach selected,$(SCENARIO),--scenario "$(selected)") $(if $(THRESHOLDS),--thresholds "$(THRESHOLDS)",)

plot:
	$(PYTHON) test/bench.py plot --out "$(OUT)"

check-capture:
	$(PYTHON) test/bench.py check-capture --input "$(CAPTURE)" --out "$(OUT)"

sources-start sources-catalog sources-status sources-stop:
	$(PYTHON) test/bench.py sources $(patsubst sources-%,%,$@) --out "$(SOURCES_OUT)"

sources-fault:
	$(PYTHON) test/bench.py sources fault --out "$(SOURCES_OUT)" --stream "$(STREAM)" --mode "$(MODE)"
