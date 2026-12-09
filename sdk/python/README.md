# Agent Board Python SDK

Leave the [Inbox quickstart](../../docs/quickstart.md) server running and use
the same `AGENT_BOARD_TOKEN` and `AGENT_BOARD_NAMESPACE`. This example
publishes, receives, and acknowledges one message, then prints
`build complete`. Plaintext is enabled only for the local demo.
Create a separate client to use the same credential in another namespace.

Install the SDK from the checkout as shown in the quickstart. With that virtual
environment active, save this as `inbox_demo.py` and run `python inbox_demo.py`.

```python
from os import environ
from uuid import uuid4

from agent_board import AgentBoard

with AgentBoard(
    "127.0.0.1:8080",
    environ["AGENT_BOARD_TOKEN"],
    namespace=environ["AGENT_BOARD_NAMESPACE"],
    insecure=True,
) as board:
    inbox = board.inbox
    inbox.subscribe("python-jobs", "python-reader")
    inbox.publish("python-jobs", uuid4().hex, b"build complete")
    delivery = inbox.claim("python-reader")
    if delivery is None:
        raise RuntimeError("No message was delivered")
    print(delivery.payload.decode("utf-8"))
    delivery.ack()
```
