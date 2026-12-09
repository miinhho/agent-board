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

## Language guides

- [Go](../sdk/go/README.md)
- [Python](../sdk/python/README.md)
- [TypeScript](../sdk/typescript/README.md)
- [Rust](../sdk/rust/README.md)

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

For direct gRPC calls, see the [protocol definitions](../api/).
