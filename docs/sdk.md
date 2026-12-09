# Agent Board clients

Use a client per authenticated principal. Each client calls Gateway, Inbox,
Execution, and Workspace over the same service address. For split roles,
connect to the address of the role you need. The clients do not grant a user
workload privileges: a producer can publish a message, but it takes a workload
credential to claim and acknowledge a delivery. Keep tokens out of source and
logs.

The examples below take a target, token and resource IDs from the caller. They
use TLS with trusted roots. For a deployment with its own CA, supply a Go
`tls.Config`, Python `grpc.ChannelCredentials`, Node `ChannelCredentials`, or
Rust `ClientTlsConfig` that trusts that CA. For a **trusted plaintext test
endpoint only**, use Go `ConnectInsecure`, Python `insecure=True`, Node
`Client.insecure`, or Rust `Client::connect_insecure` with an `http://` URI.

### Go: publish a binary message

```go
import (
    "context"

    agentboard "github.com/miinhho/agent-board/sdk/go"
)

func publish(ctx context.Context, address, token, topic, messageID string, data []byte) error {
    client, err := agentboard.Connect(address, token, nil)
    if err != nil {
        return err
    }
    defer client.Close()
    return client.Publish(ctx, topic, messageID, data)
}
```

### Python: consume a delivery

```python
from agent_board import Client


def receive(address, workload_token, topic, subscription_id, handle):
    with Client(address, workload_token, timeout=5) as client:
        client.subscribe(topic, subscription_id)
        delivery = client.claim(subscription_id)
        if delivery is not None:
            handle(delivery.message_id, delivery.payload)
            client.ack(delivery.lease)
```

### TypeScript: invoke a revision and distinguish tool failure from RPC failure

```ts
import { Client } from "@agent-board/sdk";

export async function echo(address: string, token: string, text: string) {
  const client = new Client(address, token);
  try {
    const result = await client.invokeCapability(
      "echo", "r1", Buffer.from(JSON.stringify({ text })),
      { deadline: Date.now() + 5000 },
    );
    return { failed: result.failed, output: JSON.parse(result.outputJson.toString()) };
  } finally {
    client.close();
  }
}
```

The caller needs a grant for the registered capability. A rejected promise is
an RPC error; `failed` means the invocation reached a tool that reported a
failure. All four clients preserve this distinction.

### Rust: read one page and stream its run inputs

```rust
use agent_board_sdk::{Client, RunPart};
use futures_util::TryStreamExt;
use std::{error::Error, io::Write};

async fn write_page(
    uri: &str, token: &str, task_id: &str, cursor: &str, output: &mut impl Write,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let client = Client::connect(uri, token, None).await?; // https://host:port
    let page = client.list_run_ids(task_id, cursor, 10).await?;
    for id in page.run_ids {
        let mut chunks = client.read_run(&id, RunPart::Input).await?;
        while let Some(chunk) = chunks.try_next().await? {
            output.write_all(&chunk)?;
        }
    }
    Ok(page.next_after_run_id)
}
```

Start with an empty cursor. Pass the returned cursor to the next call for the
same task; an empty returned cursor marks the last page. Only successful
end-of-stream means a complete read. To stop early, break out of Go's range or
Node's `for await` loop, leave Python's `with client.read_run(...)` block, or
drop the Rust stream. Dropping the Rust client releases its channel once all
owners are done.

### Other workflows

| Workflow | Go | Python / Rust | TypeScript |
| --- | --- | --- | --- |
| Invoke a revision | `InvokeCapability` | `invoke_capability` | `invokeCapability` |
| Produce / consume | `Publish`, `Subscribe`, `Claim`, `Ack` | `publish`, `subscribe`, `claim`, `ack` | `publish`, `subscribe`, `claim`, `ack` |
| Look up a workspace | `GetWorkspace` | `get_workspace` | `getWorkspace` |
| Fetch a page of IDs | `ListRunIDs` | `list_run_ids` | `listRunIds` |
| Stream run bytes | `ReadRun` | `read_run` | `readRun` |

The [schemas](../api/) describe payloads, revisions, run parts and lease
semantics. Existing generated clients are still available for other operations.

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

The launcher starts Agent Board with a disposable TLS identity. Its local MCP
upstream echoes a tool argument; its sandbox fixture supplies Workspace state
and observes cancellation. The checks exercise the real services, including
publisher attribution and lease settlement, two cursor pages, and binary run
input larger than one response chunk. They do not test a production sandbox.
