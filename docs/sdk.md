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

## Examples by language

The [Go](../sdk/verification/go_consumer.go),
[Python](../sdk/python/verification/verify_live.py),
[TypeScript](../sdk/typescript/test/live.mts), and
[Rust](../sdk/rust/verification/src/main.rs) examples show how to configure each
SDK, settle a delivery, and start and observe a Run. Use the
[generated clients](../api/) when you need to call the gRPC protocol directly.
