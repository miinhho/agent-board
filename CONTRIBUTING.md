# Contributing to Agent Board

Clone the repository and run the checks for the code you change. The
[Makefile](Makefile) and the [Core](.github/workflows/ci.yml) and
[SDK](.github/workflows/sdk.yml) workflows specify the commands and tool
versions. See the [repository rules](AGENTS.md) for component ownership and
shared contracts.

## Go services and SDK

From the repository root, build the service with `go build ./cmd/agent-board`.
Format edited Go files with `gofmt`, then run the affected packages and their
callers. For an Inbox-only change, start with `go test ./internal/inbox`; for an
isolated Go SDK change, use `go test ./sdk/go`.

```sh
make tidy-check lint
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
