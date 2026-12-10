# Agent Board

Agent Board is a backend for applications that need controlled access to tools
and other agents, durable messaging, or scheduled work in sandboxes. Your
application decides what to do; Agent Board provides the services that carry
out those operations. It does not provide a chat UI or choose models, prompts,
or next steps.

**Get started:** [Deliver a message with Inbox](docs/quickstart.md) using one
local service, SQLite, and the Python SDK. No sandbox is needed.

## Choose the roles you need

| Role | Use it to |
| --- | --- |
| Gateway | Control which callers can discover and invoke registered tools. Serve MCP tools and route A2A messages to approved agent backends. |
| Inbox | Publish messages to topics and let consumers claim and acknowledge deliveries from durable subscriptions. |
| Workspace | Create and delete sandbox environments and run commands in them through a separately deployed OpenSandbox provider. |
| Execution | Run commands as Tasks on demand, on a schedule, or on an event. Track Runs and Attempts, and let programs save checkpoints and continue in a new Attempt after an Inbox signal. |

Run only the roles you need, in one process or as separate services.
Namespaces let projects reuse resource names without sharing access. gRPC
requests name a namespace; public MCP and A2A routes use the namespace assigned
in configuration. See [Operations](docs/operation.md) for access and deployment
setup, and [Database setup](docs/db-storage.md) for storage options.

Use the [operator console](ui/README.md) to inspect and manage resources in
those roles from a browser.

## SDKs

Use the [Go, Python, TypeScript, or Rust SDK](docs/sdk.md) to call the roles
your application uses. Configure a client per namespace. For direct gRPC
integration, see the [service definitions](api/).

See [Contributing](CONTRIBUTING.md) to work on Agent Board itself.