# Contributing to Agent Board

Clone the repository and run the checks for the code you change. The
[Go workflow](.github/workflows/ci.yml) and [SDK workflow](.github/workflows/sdk.yml)
define the tool versions used in CI. See the [repository rules](AGENTS.md) for
component ownership and shared contracts.

## Go services and SDK

From the repository root, build the service with `go build ./cmd/agent-board`.
Format edited Go files with `gofmt`, then run the affected packages and their
callers. For an Inbox-only change, start with `go test ./internal/inbox`; for an
isolated Go SDK change, use `go test ./sdk/go`.

```sh
go mod tidy -diff
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run
```

See [verification](docs/verification.md) for tests that need a database, a split
TLS deployment, or OpenSandbox.

## Python SDK

From `sdk/python`, create a virtual environment and activate it. This example
uses a POSIX shell; in Windows PowerShell use `.venv\Scripts\Activate.ps1`.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
python -m ruff format --check
python -m ruff check
python -m pytest
```

## TypeScript SDK

From `sdk/typescript`:

```sh
npm ci
npm run format:check
npm run lint
npm run typecheck
npm test
```

## Rust SDK

From `sdk/rust`, with `rustfmt` and `clippy` installed:

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

## Open a pull request

Describe what changes for the user or operator and record the checks you ran.
Use the [PR template](.github/pull_request_template.md). For SDK packaging issues,
reproduce the affected language's job in the [SDK workflow](.github/workflows/sdk.yml).
