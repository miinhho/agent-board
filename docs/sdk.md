# Agent Board SDKs

Configure `AgentBoard` once at the application boundary. Pass Gateway, Inbox,
Workspaces, or Execution to code that needs that service. No service is dialed
until it is used. For independently deployed roles, override the address and
credentials in the same configuration instead of opening connections in
business code. Closing `AgentBoard` closes local channels; it does not settle
deliveries, delete environments, or cancel Runs.

Use TLS with trusted roots. Supply the issuer's CA for a private deployment.
Allow plaintext only for trusted local tests. Keep tokens out of source and
logs. To install the Python SDK from this checkout and run a first example,
follow the [Inbox quickstart](quickstart.md).

## Publish, receive, and acknowledge a message

Leave the [quickstart's Inbox server](quickstart.md) running and use the same
`AGENT_BOARD_TOKEN`. Each example prints `build complete`. Plaintext is
enabled only for this loopback demo.

Each example subscribes before publishing. A claim may return no delivery.
When it returns one, acknowledge it after processing: settlement applies to
the delivery's lease, not the message ID. Closing the SDK does not settle it.

### Go

From the repository root, save this as `inbox_demo.go` and run
`go run inbox_demo.go`.

```go
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	agentboard "github.com/miinhho/agent-board/sdk/go"
)

func main() {
	if err := deliver(); err != nil {
		log.Fatal(err)
	}
}

func deliver() error {
	board, err := agentboard.New(agentboard.Config{Endpoint: agentboard.Endpoint{
		Target: "127.0.0.1:8080",
		Token:  os.Getenv("AGENT_BOARD_TOKEN"),
		TLS:    agentboard.TLS{Insecure: true},
	}})
	if err != nil {
		return err
	}
	defer board.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inbox := board.Inbox
	if err := inbox.Subscribe(ctx, "go-jobs", "go-reader"); err != nil {
		return err
	}
	if err := inbox.Publish(ctx, "go-jobs", rand.Text(), []byte("build complete")); err != nil {
		return err
	}
	delivery, err := inbox.Claim(ctx, "go-reader")
	if err != nil {
		return err
	}
	if delivery == nil {
		return errors.New("no message was delivered")
	}
	fmt.Println(string(delivery.Payload))
	return delivery.Ack(ctx)
}
```

### Python

Install the SDK from the checkout as shown in the [quickstart](quickstart.md).
Save this as `inbox_demo.py` and run `python inbox_demo.py`.

```python
from os import environ
from uuid import uuid4

from agent_board import AgentBoard

with AgentBoard("127.0.0.1:8080", environ["AGENT_BOARD_TOKEN"], insecure=True) as board:
    inbox = board.inbox
    inbox.subscribe("python-jobs", "python-reader")
    inbox.publish("python-jobs", uuid4().hex, b"build complete")
    delivery = inbox.claim("python-reader")
    if delivery is None:
        raise RuntimeError("No message was delivered")
    print(delivery.payload.decode("utf-8"))
    delivery.ack()
```

### TypeScript

In `sdk/typescript`, run `npm ci` and `npm run build`. Save this in the same
directory as `inbox_demo.mts` and run `node inbox_demo.mts` with Node.js 22.18
or later.

```typescript
import { randomUUID } from "node:crypto";
import { AgentBoard } from "@agent-board/sdk";

const token = process.env.AGENT_BOARD_TOKEN;
if (!token) throw new Error("Set AGENT_BOARD_TOKEN");

const board = new AgentBoard({ address: "127.0.0.1:8080", token, tls: false });
try {
  const inbox = board.inbox;
  await inbox.subscribe("ts-jobs", "ts-reader");
  await inbox.publish("ts-jobs", randomUUID(), Buffer.from("build complete"));
  const delivery = await inbox.claim("ts-reader");
  if (!delivery) throw new Error("No message was delivered");
  console.log(delivery.payload.toString("utf8"));
  await delivery.ack();
} finally {
  board.close();
}
```

### Rust

In a Cargo binary project, add `agent-board-sdk` as a path dependency
pointing to `sdk/rust` in the checkout. Add `tokio` with `macros` and `rt`,
and `uuid` with `v4`. Save this as `src/main.rs` and run `cargo run`.

```rust
use std::{env, error::Error, io};

use agent_board_sdk::{AgentBoard, ConnectionOptions, TlsOptions};
use uuid::Uuid;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let token = env::var("AGENT_BOARD_TOKEN")?;
    let mut options = ConnectionOptions::new("http://127.0.0.1:8080", token);
    options.tls = TlsOptions::Plaintext;
    let board = AgentBoard::new(options)?;
    let inbox = board.inbox();
    inbox.subscribe("rust-jobs", "rust-reader").await?;
    let id = Uuid::new_v4().to_string();
    inbox
        .publish("rust-jobs", &id, b"build complete".to_vec())
        .await?;
    let delivery = inbox
        .claim("rust-reader")
        .await?
        .ok_or_else(|| io::Error::other("no message was delivered"))?;
    println!("{}", String::from_utf8_lossy(&delivery.payload));
    delivery.ack().await?;
    Ok(())
}
```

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

For direct gRPC calls, see the [protocol definitions](../api/).
