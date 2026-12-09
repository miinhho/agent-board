# Agent Board

Agent Board runs programs you supply and gives them a way to call tools, exchange
messages, and resume work after an interruption. It is a headless service: you
bring the program, its model or other dependencies, and any sandbox infrastructure.
There is no chat UI or built-in agent deciding what to do next.

**Get started:** [Deliver a message with Inbox](docs/quickstart.md) using one
local service, SQLite, and the Python SDK. No sandbox is needed.

## Choose the roles your program needs

| Role | Use it to |
| --- | --- |
| Gateway | Grant clients access to registered tools and route MCP or A2A requests to approved backends. |
| Inbox | Publish messages to a tenant's topics and deliver them to durable subscriptions with claim and acknowledgment. |
| Workspace | Create an isolated environment from an image and run commands in it through a sandbox provider. |
| Execution | Schedule Tasks, inspect their Runs and Attempts, and wake waiting programs with Inbox messages. |

Enable only the roles the deployment needs. Roles can run in one process or
separately at their own addresses. See [Operations](docs/operation.md) for
configuration, TLS, and workload credentials, and
[Architecture](docs/architecture.md) for recovery and component boundaries.

Workspace uses OpenSandbox by default; [CubeSandbox](docs/cubesandbox.md) is an
alternative with a required compatible guest template. Agent Board does not
provision either cluster. Roles use SQLite by default; see
[database setup and cutover](docs/db-storage.md) for MySQL and PostgreSQL.

## Clients

Use the [Go, Python, TypeScript, or Rust SDK](docs/sdk.md) to connect as a user
or workload, invoke a tool, settle a delivery, look up a workspace, or read a
Run. The generated gRPC clients remain available for the full [protocol](api/).
[Verification](docs/verification.md) shows how to exercise an installed client
against the server and which checks need a live sandbox.

For contributor setup, see the [documentation index](docs/README.md) and
[repository guidelines](AGENTS.md).