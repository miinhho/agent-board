# Inbox quickstart

Run Inbox by itself, then publish, claim, and acknowledge one message with the
Python SDK. This demo uses SQLite and plaintext gRPC on loopback. It does not
require a sandbox, an external database, or an external API key. For a deployment,
see [Operations](operation.md) for TLS and workload credentials.

## Start Inbox

Open two terminals at the repository root. You'll need a POSIX shell, Go (see
[`go.mod`](../go.mod)), and Python with `venv` and `pip`. In the first terminal,
create a private directory for this demo's configuration and database:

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
```

Start Inbox in the same terminal:

```sh
go run ./cmd/agent-board -role inbox -listen 127.0.0.1:8080 \
  -config "$HOME/.agent-board-inbox-demo/config.json"
```

## Deliver a message

Once the first terminal reports `gRPC listening`, install the SDK from this
checkout into a virtual environment in the second terminal. In Git Bash on
Windows, use `venv/Scripts/activate` instead of `venv/bin/activate`:

```sh
python -m venv "$HOME/.agent-board-inbox-demo/venv"
. "$HOME/.agent-board-inbox-demo/venv/bin/activate"
python -m pip install ./sdk/python
```

Run this example in the same terminal. The local workload is both publisher
and subscriber:

```sh
python - <<'PY'
import json
from pathlib import Path
from uuid import uuid4
from agent_board import AgentBoard

config = json.loads((Path.home() / ".agent-board-inbox-demo/config.json").read_text(encoding="utf-8"))
token = config["credentials"][0]["token"]
with AgentBoard("127.0.0.1:8080", token, insecure=True, timeout=5) as board:
    inbox = board.inbox
    inbox.subscribe("jobs", "reader")
    inbox.publish("jobs", uuid4().hex, b"build complete")
    delivery = inbox.claim("reader")
    if delivery is None:
        raise RuntimeError("No message was delivered")
    print(delivery.payload.decode())
    delivery.ack()
    print("queue empty:", inbox.claim("reader") is None)
PY
```

Expect `build complete`, then `queue empty: True`. Stop Inbox with Ctrl+C. To
reuse the database, start Inbox again with the same `go run` command; don't
recreate the config. To discard the demo, remove the demo directory and its
credential after stopping the server.

See the [SDK guide](sdk.md) for other Agent Board workflows.
