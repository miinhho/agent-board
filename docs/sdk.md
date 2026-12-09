# Agent Board SDKs

Configure `AgentBoard` once at the application boundary. Pass Gateway, Inbox,
Workspaces, or Execution to code that needs that service. No service is dialed
until it is used. For independently deployed roles, override the address and
credentials in the same configuration instead of opening connections in
business code. Closing `AgentBoard` closes local channels; it does not settle
deliveries, delete environments, or cancel Runs.

Use TLS with trusted roots. Supply the issuer's CA for a private deployment.
Allow plaintext only for trusted local tests. Keep tokens out of source and
logs. For examples using each installed SDK, see the package consumers linked
below.

## Receive and settle a message

```python
from agent_board import AgentBoard, RoleOptions

with AgentBoard(
    default_address,
    user_token,
    inbox=RoleOptions(target=inbox_address, token=workload_token),
) as board:
    delivery = board.inbox.claim("build-notifications")
    if delivery is not None:
        process(delivery.payload)
        delivery.ack()
```

The subscription must already exist. Start with the [Inbox quickstart](quickstart.md)
to create one and send your first message. Settle the received delivery, not
the message ID: `ack()` and `reject()` apply only to that delivery's lease.
Closing the SDK or leaving the handler on failure never acknowledges a message.

## Discover and call a tool

Use `gateway.tools.list` and `gateway.tools.call` for a virtual server, or
`gateway.capabilities.invoke` to call a known revision. Pass a native JSON
object rather than serializing it yourself. An alias call preserves MCP content
and its error flag; a direct invocation returns output and a failure flag.
Neither result suppresses gRPC errors. Registry and grant operations are under
`gateway.admin`; that grouping does not grant operator privileges. Capability
and virtual server discovery remain filtered by the caller's permissions.

## Run a command in a Workspace

```python
with board.workspaces.temporary(operation_id, image=approved_image) as workspace:
    exit_code = board.workspaces.run(workspace.id, ["make", "test"])
```

`create` leaves an environment available for later `run` and `delete` calls.
The temporary scope requests deletion on exit and reports cleanup errors. It
can only delete an environment whose ID it received; reuse the same operation
ID if the create result was ambiguous. Keep the sandbox provider out of
application code: the server deployment selects it. Ordinary commands return
an exit code, not captured output.
Drive Rust's awaited temporary scope to completion to observe cleanup; dropping
the outer future does not run an async delete.

## Start, observe, and resume Runs

Use the Execution task facet to define an executable task and the Run facet to
start it, inspect it, list its attempts, or cancel it. Supply an operation ID
reused for retries of the same start. Use the lazy Run ID iterator to traverse
large histories, or the paged ID method when you need a cursor to resume later.
Read an individual Run's input, checkpoint, or signal payload as a stream.
Only successful end-of-stream proves the read is complete.

Waiting is a client-side poll, not a remote cancellation request. Oversized
Run snapshots use a bounded streaming fallback while waiting; a size limit or
timeout does not terminate the Run. A successful cancellation response does
not mean the remote process exited; inspect the command stop confirmation
when that matters.

For a program that saves a checkpoint or parks, use the Execution worker facet
with its exact Run and Attempt IDs and the Run owner's user credential. A
backend workload credential is not a substitute for the owner.

## Upgrade from the flat SDK

Replace the old flat `Client`/`Connect` setup with `AgentBoard` (`New` in Go).
Move calls to the facility that owns them: `Publish` to Inbox, `GetWorkspace`
to Workspaces, and `ReadRun` to Execution's Run facet. Tool arguments and
results are native JSON; Inbox settlement moves to the delivery. Existing
generated clients remain separately available to code that needs the raw
[protocol](../api/).

The [Go module consumer](../sdk/verification/go_consumer.go),
[Python wheel consumer](../sdk/python/verification/verify_live.py),
[TypeScript package consumer](../sdk/typescript/test/live.mts), and
[Rust crate consumer](../sdk/rust/verification/src/main.rs) show the API
spelling and authentication setup for each language.

## Build and check a checkout

Use the Go, Python, Node and Rust versions in the [SDK workflow](../.github/workflows/sdk.yml).
Live checks also need Git and OpenSSL on `PATH`. Run the following shell
commands from the repository root (each subshell starts in that directory).
They consume local distributions; no package publication or real credentials
are required.

**Go** — the external consumer depends on a Go module ZIP served by a local
file proxy, not a `replace` pointing to the checkout.

```sh
gofmt -w sdk/go/*.go sdk/verification/*.go
go vet ./sdk/go
go test ./sdk/go
python sdk/verification/run.py
```

**Python** — for everyday SDK changes, use a virtual environment and run Ruff
and pytest against the checkout. On Windows, the virtual environment uses
`Scripts` instead of `bin`.

```sh
(cd sdk/python &&
  python -m venv .venv && . .venv/bin/activate &&
  python -m pip install -e '.[dev]' &&
  ruff format --check && ruff check && python -m pytest)
```

To verify the distribution rather than the source tree, install a freshly
built wheel into a separate environment and run its isolated client checks:

```sh
(cd sdk/python &&
  scratch=$(mktemp -d) &&
  trap 'rm -rf "$scratch"' EXIT &&
  python -m venv "$scratch/consumer" && . "$scratch/consumer/bin/activate" &&
  python -m pip wheel --no-deps --wheel-dir "$scratch" . &&
  set -- "$scratch"/agent_board-*.whl &&
  python -m pip install -c requirements-codegen.txt "$1[typing]" &&
  python -I verification/verify_installed.py &&
  python ../verification/run.py python -I verification/verify_live.py)
```

**TypeScript** — check handwritten source and tests with Biome, type-check with
TypeScript, and run the automatically discovered Vitest suite:

```sh
(cd sdk/typescript && npm ci && npm run format:check && npm run lint &&
  npm run typecheck && npm test)
```

Use `npm run format` to apply formatting. Separately, `test:pack` compiles
and exercises an installed npm tarball in a temporary consumer. `test:live`
runs the same packaged checks and also exercises that package against the
TLS service fixture:

```sh
(cd sdk/typescript && npm run test:pack)
(cd sdk/typescript && npm run test:live)
```

**Rust** — the external binary links the unpacked crate. Use `--allow-dirty`
with `cargo package` when intentionally testing uncommitted changes.

```sh
(cd sdk/rust &&
  export CARGO_TARGET_DIR="$PWD/target" &&
  cargo fmt && cargo clippy --locked --all-targets -- -D warnings &&
  cargo package --locked &&
  cargo test --locked --manifest-path target/package/agent-board-sdk-0.1.0/Cargo.toml --test wire &&
  cp Cargo.lock verification/Cargo.lock && cargo build --offline --manifest-path verification/Cargo.toml &&
  python ../verification/run.py "$CARGO_TARGET_DIR/debug/agent-board-sdk-live")
```

The launcher starts disposable TLS endpoints. Hosted checks require an
Execution-only process with explicit TLS links to the Inbox and Workspace
services, plus a distinct Inbox-only endpoint for SDK routing checks. The
default local launcher can use combined roles without adding a CA to system
trust. Packaged consumers exercise native tool results, delivery settlement,
Workspace lifecycle, streamed Run data, and a worker resuming the same Run
after an Inbox wake. The fixture observes cancellation of a command stream,
not physical process exit. Use [live OpenSandbox verification](verification.md#live-opensandbox-tests)
for that separate check.
