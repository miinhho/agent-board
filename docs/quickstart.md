# Inbox quickstart

Run Inbox by itself, then publish, claim, and acknowledge one message with the
Python SDK. This demo uses SQLite and plaintext gRPC on loopback. It does not
require a sandbox, an external database, or an external API key. For a deployment,
see [Operations](operation.md) for TLS and workload credentials.

## Start Inbox

From the repository root, create a local demo directory:

```sh
umask 077
mkdir .agent-board-inbox-demo
```

Save this as `.agent-board-inbox-demo/config.json`. Replace `<demo-token>`
with a random bearer token of at least 32 characters, for example the output
of `openssl rand -hex 32`. Don't commit the file.

```json
{
  "data_dir": ".",
  "credentials": [
    {
      "token": "<demo-token>",
      "principal": {"kind": "workload", "subject_id": "reader"}
    }
  ],
  "namespaces": {
    "demo": {
      "members": [{"kind": "workload", "subject_id": "reader"}]
    }
  },
  "inbox": {}
}
```

From the repository root, check the config and start Inbox with Go (see
[`go.mod`](../go.mod)). The relative data directory is resolved from the
config file, so the database is created next to it.

```sh
go run ./cmd/agent-board -check-config -role inbox -listen 127.0.0.1:8080 \
  -config .agent-board-inbox-demo/config.json

go run ./cmd/agent-board -role inbox -listen 127.0.0.1:8080 \
  -config .agent-board-inbox-demo/config.json
```

## Deliver a message

Once the first terminal reports `gRPC listening`, install the SDK from this
checkout into a virtual environment in the second terminal. In Git Bash on
Windows, use `venv/Scripts/activate` instead of `venv/bin/activate`:

```sh
python -m venv .agent-board-inbox-demo/venv
. .agent-board-inbox-demo/venv/bin/activate
python -m pip install ./sdk/python
```

Save the following Python example as `.agent-board-inbox-demo/inbox_demo.py`.
The local workload is both publisher and subscriber.

```python
from os import environ
from uuid import uuid4

from agent_board import AgentBoard

with AgentBoard(
    "127.0.0.1:8080",
    environ["AGENT_BOARD_TOKEN"],
    namespace=environ["AGENT_BOARD_NAMESPACE"],
    insecure=True,
    timeout=5,
) as board:
    inbox = board.inbox
    inbox.subscribe("jobs", "reader")
    inbox.publish("jobs", uuid4().hex, b"build complete")
    delivery = inbox.claim("reader")
    if delivery is None:
        raise RuntimeError("No message was delivered")
    print(delivery.payload.decode())
    delivery.ack()
    print("queue empty:", inbox.claim("reader") is None)
```

In Bash, enter the token from `config.json` at the hidden prompt, then run
the script:

```sh
read -rsp 'Inbox demo token: ' AGENT_BOARD_TOKEN
printf '\n'
export AGENT_BOARD_TOKEN
export AGENT_BOARD_NAMESPACE=demo
python .agent-board-inbox-demo/inbox_demo.py
```

Expect `build complete`, then `queue empty: True`. Stop Inbox with Ctrl+C. To
reuse the database, start Inbox again with the same `go run` command; don't
recreate the config. To discard the demo, remove the demo directory and its
credential after stopping the server.

See the [SDK guide](sdk.md) for other Agent Board workflows.
