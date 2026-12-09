# Agent Board SDKs

Configure one `AgentBoard` client per namespace at the application boundary.
Pass Gateway, Inbox, Workspaces, or Execution to code that needs that service.
The client includes its namespace on every resource request. To work in another
namespace, create another client; you can reuse a credential if its principal
is admitted there. For split roles, override the address and credentials in
the client configuration without changing its namespace. No service is dialed
until it is used. Closing the client closes local channels; it does not settle
deliveries, delete environments, or cancel Runs.

Use TLS with trusted roots. Supply the issuer's CA for a private deployment.
Allow plaintext only for trusted local tests. Keep tokens out of source and
logs. To install the Python SDK from this checkout and run a first example,
follow the [Inbox quickstart](quickstart.md).

## Language guides

- [Go](../sdk/go/README.md): `github.com/miinhho/agent-board/sdk/go`
- [Python](../sdk/python/README.md): install `agent-board`, import `agent_board`
- [TypeScript](../sdk/typescript/README.md): `@agent-board/sdk`
- [Rust](../sdk/rust/README.md): add `agent-board-sdk`, import `agent_board_sdk`

Each guide shows how to publish, receive, and acknowledge a message. Acknowledge
the delivery after processing; settlement applies to its lease, not the message
ID.

Gateway checks permissions when discovering or invoking tools. Pass native
JSON values; MCP alias calls retain the upstream content and error flag.

Workspace creation returns an environment that can be reused and deleted.
A temporary scope requests deletion on exit. If creation returned no ID,
retry with the original operation ID rather than starting another create.

Execution keeps Task definitions separate from individual Runs. Reuse the
operation ID when retrying a start. Page through Run IDs or stream individual
payloads when the full history is too large. A wait timeout does not cancel
the Run, and a cancellation response does not prove the process exited.

For direct gRPC calls, see the [protocol definitions](../api/). Set the namespace
on the request message; a bearer token or gRPC metadata does not select it.
For Inbox, keep the namespace on the lease and the settlement request.
