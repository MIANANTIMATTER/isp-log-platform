# Developer entry points. Every target must succeed on a clean checkout once `make venv` has run.
# Run `make help` for the list.

SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help
MAKEFLAGS += --no-print-directory

# Python helpers run isolated (-I) from the project venv (hash-pinned, see scripts/requirements.txt).
VENV := .venv
PY   := $(VENV)/bin/python -I

# Baseline for `buf breaking`: a git ref that already contains the proto. CI overrides this with the
# PR base branch or the previous commit. Skipped (with a message) while no baseline exists.
BREAKING_REF ?= main
PROTO_BASELINE := proto/canonical/v1/event.proto

# Fuzzing only: production code builds with the stable toolchain in rust-toolchain.toml.
FUZZ_TOOLCHAIN ?= nightly-2026-11-01
FUZZ_SECONDS ?= 60
FUZZ_CORPUS := fuzz/corpus/parse_record

# Static build for the Rocky Linux 9 server.
STATIC_TARGET := x86_64-unknown-linux-musl
STATIC_BINS := target/$(STATIC_TARGET)/release/isp-parse target/$(STATIC_TARGET)/release/isp-segment target/$(STATIC_TARGET)/release/isp-catalog target/$(STATIC_TARGET)/release/isp-kafka target/$(STATIC_TARGET)/release/isp-inventory target/$(STATIC_TARGET)/release/isp-replay target/$(STATIC_TARGET)/release/isp-forward target/$(STATIC_TARGET)/release/isp-ingest-worker target/$(STATIC_TARGET)/release/isp-segment-writer target/$(STATIC_TARGET)/release/isp-monitor target/$(STATIC_TARGET)/release/isp-search target/$(STATIC_TARGET)/release/isp-search-oracle

# Forward end-to-end test (ADR 0020). Small enough for CI. The rate runs need a real machine:
#   python3 scripts/e2e_forward.py --only rates --only rate-ladder --rate-lines 3600000
E2E_BIN_DIR ?= target/$(STATIC_TARGET)/release
E2E_LINES ?= 50000
E2E_IMPACT_LINES ?= 100000
E2E_IMPACT_RATE ?= 200mb-min
E2E_SCENARIOS ?= config exact byte-identical repeat receiver-crash connection-reset receiver-restart kafka-down rsyslog-restart \
	rsyslog-restart-undrained buffer-full queue-filesystem unknown forged archive-impact
# Ingest worker and segment writer end to end (ADR 0021): quick profile by default.
E2E_PIPELINE_LINES ?= 50000
UI_SEED_DIR ?= $(HOME)/.cache/isp-ui-stack
UI_SEED_LINES ?= 300000
# The lookup benchmark's fictional dataset (Phase 2 part 2.2a): large, so outside the repository and never in CI.
BENCH_DIR ?= $(HOME)/isp-bench/lookup
LOOKUP_ARGS ?=
BENCH_COPY ?= $(HOME)/isp-bench/lookup-bloom
REWRITE_ARGS ?=
BENCH_ARGS ?=
E2E_PIPELINE_SECONDS ?= 420
# Not a CI gate (owner, 3 Dec 2026): they run on every push and every failure is investigated and recorded, but a
# failure blocks nothing when no data was lost, every discard was counted, and the cause (or "unexplained") is in
# docs/handoff.md with diagnostics in place. Their real proof is on the pilot.
E2E_PIPELINE_NOT_GATE ?= kafka-restart kafka-crash long-outage

# Development services (ADR 0015). The password is generated into a git-ignored file.
DEV_COMPOSE := docker compose -f deploy/dev/compose.yaml
DEV_ENV := deploy/dev/.env

# Shell snippets (evaluated inside recipes, not at parse time).
#   rust_members : succeeds if the Cargo workspace has at least one member crate
#   proto_files  : succeeds if there is at least one .proto file under proto/
rust_members = cargo metadata --no-deps --format-version 1 --offline 2>/dev/null | jq -e '.workspace_members | length > 0' >/dev/null
proto_files  = find proto -type f -name '*.proto' -print -quit 2>/dev/null | grep -q .
need_venv    = test -x $(VENV)/bin/python || { echo "error: $(VENV) missing - run 'make venv' first" >&2; exit 1; }

.PHONY: help venv check go-check govulncheck check-vendor test-ui ui-seed ui-stack ui-stack-down bench-data bench-lookup bench-rewrite test-scripts fmt fmt-check lint clippy buf-lint buf-breaking deny test bench build-static fuzz-smoke validate-configs check-fixtures dev-env dev-up dev-down test-integration test-e2e test-pipeline test-pipeline-crash rpm test-rpm test-deploy

help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

venv: ## Create .venv with hash-pinned helper dependencies
	@test -x $(VENV)/bin/python || python3 -m venv $(VENV)
	@$(VENV)/bin/pip install --quiet --disable-pip-version-check --require-hashes -r scripts/requirements.txt
	@echo "==> venv ready ($$($(VENV)/bin/python --version))"

check: fmt-check lint buf-breaking test test-scripts validate-configs check-fixtures check-vendor deny go-check ## CI gate: everything below
	@echo "==> make check: OK"

# isp-api (part 2.4a1, ADR 0002). The Go toolchain is pinned by the toolchain line in services/api-go/go.mod; a
# different local go fetches exactly that release into its module cache. Keep GOVULNCHECK_VERSION in sync with CI.
GO_DIR := services/api-go
GOVULNCHECK_VERSION := v1.11.0

go-check: ## isp-api (Go): gofmt, go mod tidy and verify, go vet, tests with the race detector
	@echo "==> go (services/api-go): $$(cd $(GO_DIR) && go version)"
	@cd $(GO_DIR) && unformatted="$$(gofmt -l .)" && if [ -n "$$unformatted" ]; then echo "gofmt needed: $$unformatted"; exit 1; fi
	@cd $(GO_DIR) && go mod tidy -diff && go mod verify && go vet ./... && go test -race -count=1 ./...

govulncheck: ## Known vulnerabilities in isp-api's code paths, its modules and the Go release (needs the network)
	@echo "==> govulncheck $(GOVULNCHECK_VERSION)"
	@cd $(GO_DIR) && go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

check-vendor: ## Vendored front-end assets match their recorded SHA-256 (ADR 0029, web/static/vendor/SOURCES.md)
	@echo "==> vendored assets"
	@python3 -I scripts/check_vendor.py web/static/vendor

test-ui: ## UI end-to-end tests: Playwright in its pinned image against nginx with the security headers (needs Docker)
	@scripts/ui_test.sh

ui-seed: ## Fictional UI data through the real parser, segment writer and catalog into a NEW dir (needs Docker, build-static)
	@cargo build --release --locked -p ui-seed
	@python3 -I scripts/ui_seed.py seed --bin-dir $(E2E_BIN_DIR) --tool target/release/isp-ui-seed --out $(UI_SEED_DIR) --lines $(UI_SEED_LINES)

bench-data: ## DEV ONLY: fictional production-shaped data for the lookup benchmark into a NEW $(BENCH_DIR) (BENCH_ARGS: shape)
	@cargo build --release --locked -p lookup-bench
	@target/release/isp-lookup-bench generate --out $(BENCH_DIR) $(BENCH_ARGS)

bench-lookup: ## DEV ONLY: lookups on $(BENCH_DIR), every answer checked against a full scan (LOOKUP_ARGS: options)
	@cargo build --release --locked -p lookup-bench
	@target/release/isp-lookup-bench lookup --data $(BENCH_DIR) $(LOOKUP_ARGS)

bench-rewrite: ## DEV ONLY: copy $(BENCH_DIR) to a NEW $(BENCH_COPY) with bloom filters and smaller pages (REWRITE_ARGS)
	@cargo build --release --locked -p lookup-bench
	@target/release/isp-lookup-bench rewrite --from $(BENCH_DIR) --to $(BENCH_COPY) $(REWRITE_ARGS)

ui-stack: ## Run the UI stack on 127.0.0.1: PostgreSQL with the seed (made first if missing) and nginx with web/
	@cargo build --release --locked -p ui-seed
	@python3 -I scripts/ui_seed.py stack --bin-dir $(E2E_BIN_DIR) --tool target/release/isp-ui-seed --out $(UI_SEED_DIR) --lines $(UI_SEED_LINES)

ui-stack-down: ## Stop the UI stack; the seed stays in UI_SEED_DIR
	@python3 -I scripts/ui_seed.py down

test-scripts: ## Unit tests of the deployment's own scripts (no Docker, no network)
	@echo "==> deploy script tests"
	@python3 -I scripts/test_connect_watch.py

fmt: ## Format all code in place (Rust, Protobuf)
	@if $(rust_members); then echo "==> cargo fmt"; cargo fmt --all; else echo "==> cargo fmt: skipped (no workspace members yet)"; fi
	@if $(proto_files); then echo "==> buf format"; buf format -w; else echo "==> buf format: skipped (no .proto files yet)"; fi

fmt-check: ## Verify formatting without changing files
	@if $(rust_members); then echo "==> cargo fmt --check"; cargo fmt --all --check; else echo "==> cargo fmt --check: skipped (no workspace members yet)"; fi
	@if $(proto_files); then echo "==> buf format --diff"; buf format --diff --exit-code; else echo "==> buf format: skipped (no .proto files yet)"; fi

lint: clippy buf-lint ## Run all linters

clippy:
	@if $(rust_members); then echo "==> cargo clippy"; cargo clippy --workspace --all-targets --all-features -- -D warnings; else echo "==> cargo clippy: skipped (no workspace members yet)"; fi

buf-lint:
	@if $(proto_files); then echo "==> buf lint"; buf lint; else echo "==> buf lint: skipped (no .proto files yet)"; fi

buf-breaking: ## Protobuf breaking-change check against BREAKING_REF (default: main)
	@if ! $(proto_files); then echo "==> buf breaking: skipped (no .proto files yet)"; \
	elif ! git cat-file -e "$(BREAKING_REF):$(PROTO_BASELINE)" 2>/dev/null; then \
	  echo "==> buf breaking: skipped (no baseline: $(BREAKING_REF) does not contain $(PROTO_BASELINE) yet)"; \
	else echo "==> buf breaking --against .git#ref=$(BREAKING_REF)"; buf breaking --against ".git#ref=$(BREAKING_REF)"; fi

test: ## Run all tests (proto compiles; every expected fixture satisfies the schema rules)
	@if $(rust_members); then echo "==> cargo test"; cargo test --workspace --all-features; else echo "==> cargo test: skipped (no workspace members yet)"; fi

bench: ## Measure parser throughput (lines per second on one core)
	@cargo bench -p parser-mikrotik --bench parse

# The worker and the writer use mimalloc: musl's allocator does not scale across threads (D-29, ADR 0021).
build-static: ## Build the static platform binaries for Rocky Linux 9 (needs musl-tools)
	@command -v musl-gcc >/dev/null || { echo "error: musl-gcc missing - run: sudo apt-get install -y musl-tools" >&2; exit 1; }
	@CC=musl-gcc HOST_CC=gcc CC_x86_64_unknown_linux_gnu=gcc CC_x86_64_unknown_linux_musl=musl-gcc \
		cargo build --release --locked --target $(STATIC_TARGET) -p isp-parse -p segment-writer -p catalog -p kafka-io -p inventory -p replay-tool -p forward-receiver -p ingest-worker -p segment-service -p monitor -p search-service -p search-oracle \
		--features ingest-worker/mimalloc,segment-service/mimalloc
	@for b in $(STATIC_BINS); do file $$b | grep -Eq 'static-pie linked|statically linked' || { echo "error: $$b is not static" >&2; exit 1; }; done
	@echo "==> static binaries:"
	@sha256sum $(STATIC_BINS)

dev-env: ## Create the git-ignored dev password file if it is missing
	@if [ ! -f $(DEV_ENV) ]; then umask 077; printf 'ISP_DEV_PG_PASSWORD=%s\n' "$$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')" > $(DEV_ENV); echo "==> created $(DEV_ENV)"; fi

dev-up: dev-env ## Start the development PostgreSQL and Kafka (needs Docker)
	@$(DEV_COMPOSE) up -d --wait

dev-down: ## Stop development services and keep their data
	@$(DEV_COMPOSE) down

test-integration: dev-up ## Run catalog, search-core, search-service, isp-api and Kafka tests against the development services
	@set -a; . ./$(DEV_ENV); set +a; cargo test --locked -p catalog --test postgres -- --ignored --test-threads=1
	@set -a; . ./$(DEV_ENV); set +a; cargo test --locked -p search-core --test postgres --test oracle -- --ignored --test-threads=1
	@set -a; . ./$(DEV_ENV); set +a; cargo test --locked -p search-service --test postgres -- --ignored --test-threads=1
	@set -a; . ./$(DEV_ENV); set +a; cd $(GO_DIR) && ISP_API_INTEGRATION=1 go test -race -count=1 -run Integration ./...
	@ISP_TEST_KAFKA_KILL='docker compose -f $(CURDIR)/deploy/dev/compose.yaml kill kafka' \
		ISP_TEST_KAFKA_START='docker compose -f $(CURDIR)/deploy/dev/compose.yaml start kafka' \
		cargo test --locked -p kafka-io --test broker -- --ignored --test-threads=1

test-e2e: ## Forward path end to end in throwaway containers (needs Docker and make build-static)
	@python3 scripts/e2e_forward.py --bin-dir $(E2E_BIN_DIR) --lines $(E2E_LINES) --impact-lines $(E2E_IMPACT_LINES) \
		--impact-rate $(E2E_IMPACT_RATE) $(foreach s,$(E2E_SCENARIOS),--only $(s))

test-pipeline: ## Ingest worker and segment writer end to end, the CI gate scenarios (needs Docker and make build-static)
	@python3 scripts/e2e_pipeline.py --bin-dir $(E2E_BIN_DIR) --lines $(E2E_PIPELINE_LINES) \
		--scenario-seconds $(E2E_PIPELINE_SECONDS) $(foreach s,$(E2E_PIPELINE_NOT_GATE),--skip $(s))

test-pipeline-crash: ## The crash and outage scenarios: run on every push, not a CI gate (owner, 3 Dec 2026)
	@python3 scripts/e2e_pipeline.py --bin-dir $(E2E_BIN_DIR) --lines $(E2E_PIPELINE_LINES) \
		--scenario-seconds $(E2E_PIPELINE_SECONDS) $(foreach s,$(E2E_PIPELINE_NOT_GATE),--only $(s))

rpm: ## Build the platform's RPMs into target/rpm from the static binaries (Step 1.12b; needs Docker and make build-static)
	@python3 scripts/e2e_rpm.py --bin-dir $(E2E_BIN_DIR) --build-only

test-rpm: ## Build the RPMs, then install and remove them in a fresh Rocky 9 container (Step 1.12b)
	@python3 scripts/e2e_rpm.py --bin-dir $(E2E_BIN_DIR)

test-deploy: ## deploy.sh stages 0 to 4 and 7 on fresh Rocky 9 containers; builds the artifact image (online) once (Step 1.12c)
	@python3 scripts/e2e_deploy.py --bin-dir $(E2E_BIN_DIR)

fuzz-smoke: ## Fuzz the MikroTik and BNG parsers for FUZZ_SECONDS, seeded from the fixtures (needs nightly + cargo-fuzz)
	@mkdir -p $(FUZZ_CORPUS)
	@find tests/fixtures -name '*.log' -exec cp -t $(FUZZ_CORPUS) {} +
	@cargo +$(FUZZ_TOOLCHAIN) fuzz run parse_record $(FUZZ_CORPUS) -- -max_total_time=$(FUZZ_SECONDS) -max_len=16384 -rss_limit_mb=2048 -timeout=5 -print_final_stats=1

validate-configs: ## Validate configs/*.example.yaml against their JSON Schemas (+ self-test)
	@$(need_venv)
	@echo "==> validate configs"
	@$(PY) scripts/validate_configs.py
	@$(PY) scripts/validate_configs.py --self-test

check-fixtures: ## Fixture pairing, no-silent-drop accounting, case coverage, PII guard
	@$(need_venv)
	@echo "==> check fixtures"
	@$(PY) scripts/check_fixtures.py

deny: ## License / advisory / source policy (cargo-deny)
	@if $(rust_members); then echo "==> cargo deny check"; cargo deny check; else echo "==> cargo deny check: skipped (no workspace members yet, so no dependencies to check)"; fi
