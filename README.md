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
| Inbox | Publish messages to a namespace's topics and deliver them to durable subscriptions with claim and acknowledgment. |
| Workspace | Create an isolated environment from an image and run commands in it through a sandbox provider. |
| Execution | Schedule Tasks, inspect their Runs and Attempts, and wake waiting programs with Inbox messages. |

Enable only the roles the deployment needs. Roles can run in one process or
separately at their own addresses. Every resource request selects a namespace;
the receiving service checks the authenticated principal's membership there.
See [Operations](docs/operation.md) for configuration, TLS, and workload credentials.

Workspace uses OpenSandbox, which you deploy separately. Roles use SQLite by
default; see [database setup and cutover](docs/db-storage.md) for supported
engines and what to do with databases from before namespace support.

## SDKs

Use the [Go, Python, TypeScript, or Rust SDK](docs/sdk.md) to discover and call
tools, deliver messages, run commands in a Workspace, or start and observe
durable Runs. Configure the SDK once and use only the services you need. The
generated gRPC clients remain available for the full [protocol](api/).

See [Contributing](CONTRIBUTING.md) to work on Agent Board itself.