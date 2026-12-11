GO ?= go
PYTHON ?= python3
PKG ?= ./internal/...
RUN ?= .
BENCH ?= .
BENCH_PKGS ?= ./bench ./internal/execution
CHARTS ?=
SQLC_VERSION := v1.30.0
ARCH_LINT_VERSION := v1.19.3

.DEFAULT_GOAL := help
.PHONY: help test tidy-check lint workflow-lint sqlc sqlc-check arch-lint test-db test-opensandbox bench

help:
	@echo "make test [PKG=./internal/execution] [RUN=TestName]"
	@echo "make tidy-check | lint | workflow-lint"
	@echo "make test-db | test-opensandbox CHARTS=path/to/manifests/charts"
	@echo "make sqlc | sqlc-check | arch-lint"
	@echo "make bench [BENCH=BenchmarkName] [BENCH_PKGS=./bench]"

test:
	$(GO) test -count=1 -run "$(RUN)" $(PKG)

tidy-check:
	$(GO) mod tidy -diff

lint:
	$(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run

workflow-lint:
	$(GO) run github.com/rhysd/actionlint/cmd/actionlint@v1.7.11 -shellcheck= -pyflakes=

sqlc:
	$(GO) run github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION) generate

sqlc-check:
	bash scripts/check-sqlc.sh "$(GO)" "$(SQLC_VERSION)"

arch-lint:
	$(PYTHON) scripts/check-architecture.py "$(GO)" run github.com/fe3dback/go-arch-lint@$(ARCH_LINT_VERSION) check --json

test-db:
	bash scripts/test-databases.sh

test-opensandbox:
	bash scripts/test-opensandbox.sh "$(CHARTS)"

bench:
	$(GO) test -run "^$$" -bench "$(BENCH)" -benchmem $(BENCH_PKGS)
