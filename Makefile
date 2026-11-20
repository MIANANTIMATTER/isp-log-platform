# Developer entry points. Every target must succeed on the (currently empty) project.
# Run `make help` for the list.

SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help
MAKEFLAGS += --no-print-directory

# Shell snippets (evaluated inside recipes, not at parse time).
#   rust_members : succeeds if the Cargo workspace has at least one member crate
#   proto_files  : succeeds if there is at least one .proto file under proto/
rust_members = cargo metadata --no-deps --format-version 1 --offline 2>/dev/null | jq -e '.workspace_members | length > 0' >/dev/null
proto_files  = find proto -type f -name '*.proto' -print -quit 2>/dev/null | grep -q .

.PHONY: help check fmt fmt-check lint clippy buf-lint deny test

help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

check: fmt-check lint deny ## CI gate: format check, lints, dependency policy
	@echo "==> make check: OK"

fmt: ## Format all code in place (Rust, Protobuf)
	@if $(rust_members); then echo "==> cargo fmt"; cargo fmt --all; else echo "==> cargo fmt: skipped (no workspace members yet)"; fi
	@if $(proto_files); then echo "==> buf format"; buf format -w; else echo "==> buf format: skipped (no .proto files yet)"; fi

fmt-check: ## Verify formatting without changing files
	@if $(rust_members); then echo "==> cargo fmt --check"; cargo fmt --all --check; else echo "==> cargo fmt --check: skipped (no workspace members yet)"; fi

lint: clippy buf-lint ## Run all linters

clippy:
	@if $(rust_members); then echo "==> cargo clippy"; cargo clippy --workspace --all-targets --all-features -- -D warnings; else echo "==> cargo clippy: skipped (no workspace members yet)"; fi

buf-lint:
	@if $(proto_files); then echo "==> buf lint"; buf lint; else echo "==> buf lint: skipped (no .proto files yet)"; fi

deny: ## License / advisory / source policy (cargo-deny)
	@if $(rust_members); then echo "==> cargo deny check"; cargo deny check; else echo "==> cargo deny check: skipped (no workspace members yet, so no dependencies to check)"; fi

test: ## Run all tests
	@if $(rust_members); then echo "==> cargo test"; cargo test --workspace --all-features; else echo "==> cargo test: skipped (no workspace members yet)"; fi
