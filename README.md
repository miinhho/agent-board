# Agent Board

Agent Board runs programs you supply and gives them a way to call tools, exchange
messages, and resume work after an interruption. It is a headless service: you
bring the program, its model or other dependencies, and any sandbox infrastructure.
There is no chat UI or built-in agent deciding what to do next.

## Deliver your first message

A worker can subscribe to an Inbox topic, claim a message, and acknowledge it
after processing it. Try this with just the Inbox service on loopback: you don't
need a sandbox, an external database, or an API key.

Open two terminals in the repository root. You'll need a POSIX shell, Go 1.26 or
newer, Python 3.10 or newer, and [uv](https://docs.astral.sh/uv/). In the first
terminal, create a new private demo directory and start Inbox:

```sh
umask 077
python - <<'PY'
import json
import secrets
from pathlib import Path

demo = Path.home() / ".agent-board-inbox-demo"
demo.mkdir(mode=0o700)
principal = {"TenantID": "demo", "SubjectID": "reader", "Kind": "workload"}
credential = {"token": secrets.token_hex(32), "principal": principal}
config = {"data_dir": str(demo), "credentials": [credential], "inbox": {}}
(demo / "config.json").write_text(json.dumps(config), encoding="utf-8")
PY
go run ./cmd/agent-board -role inbox -listen 127.0.0.1:8080 -config "$HOME/.agent-board-inbox-demo/config.json"
```

When the server logs `gRPC listening`, run this in the second terminal. This
client connects without TLS on loopback and acts as both publisher and subscriber:

```sh
uv run --isolated --no-project --with ./sdk/python python - <<'PY'
import json
from pathlib import Path
from uuid import uuid4
from agent_board import Client

config = json.loads((Path.home() / ".agent-board-inbox-demo/config.json").read_text(encoding="utf-8"))
token = config["credentials"][0]["token"]
with Client("127.0.0.1:8080", token, insecure=True, timeout=5) as inbox:
    inbox.subscribe("jobs", "reader")
    inbox.publish("jobs", uuid4().hex, b"build complete")
    delivery = inbox.claim("reader")
    print(delivery.payload.decode())
    inbox.ack(delivery.lease)
    print("queue empty:", inbox.claim("reader") is None)
PY
```

You should see `build complete`, then `queue empty: True`. Press Ctrl+C in the
first terminal to stop Inbox. Restart it with the same `go run` command to keep
using that database, or delete the demo directory and its credential when done.

## Choose the roles your program needs

| Role | Use it to |
| --- | --- |
| Gateway | Grant clients access to registered tools and route MCP or A2A requests to approved backends. |
| Inbox | Publish messages to a tenant's topics and deliver them to durable subscriptions with claim and acknowledgment. |
| Workspace | Create an isolated environment from an image and run commands in it through a sandbox provider. |
| Execution | Schedule Tasks, inspect their Runs and Attempts, and wake waiting programs with Inbox messages. |

Use `-role all` to run the four services in one process, or pass a comma-separated
selection such as `-role gateway,inbox`. Supply a JSON configuration with a section
for each selected role. Without `-config`, the binary serves only bootstrap health.
[Operations](docs/operation.md) covers service connections, TLS, workload
credentials, and tool access. [Architecture](docs/architecture.md) explains how a
program resumes from a checkpoint rather than a process snapshot.

Workspace uses OpenSandbox by default; see the [live OpenSandbox checks](docs/verification.md#live-opensandbox-tests).
You can instead deploy [CubeSandbox](docs/cubesandbox.md) on a dedicated Linux
host. Use the compatible guest template from that guide: the stock v0.8.0 guest
cannot reliably stop a particular command when several are running. Agent Board
does not provision either sandbox cluster.

Each role stores its data in SQLite by default. You can select MySQL or
PostgreSQL separately for each role. Changing the database setting does not
move existing records; see [database setup and cutover](docs/db-storage.md)
before switching a running deployment.

## Clients

Use the [Go, Python, TypeScript, or Rust SDK](docs/sdk.md) to connect as a user
or workload, invoke a tool, settle a delivery, look up a workspace, or read a
Run. The generated gRPC clients remain available for the full [protocol](api/).
[Verification](docs/verification.md) shows how to exercise an installed client
against the server and which checks need a live sandbox.

For contributor setup, see the [documentation index](docs/README.md) and
[repository guidelines](AGENTS.md).