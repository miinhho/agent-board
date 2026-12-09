# Agent Board TypeScript SDK

Leave the [Inbox quickstart](../../docs/quickstart.md) server running and use
the same `AGENT_BOARD_TOKEN` and `AGENT_BOARD_NAMESPACE`. This example
publishes, receives, and acknowledges one message, then prints
`build complete`. Plaintext is enabled only for the local demo.
Create a separate client to use the same credential in another namespace.

In `sdk/typescript`, run `npm ci` and `npm run build`. Save this in the same
directory as `inbox_demo.mts` and run `node inbox_demo.mts` with Node.js 22.18
or later.

```typescript
import { randomUUID } from "node:crypto";
import { AgentBoard } from "@agent-board/sdk";

const token = process.env.AGENT_BOARD_TOKEN;
if (!token) throw new Error("Set AGENT_BOARD_TOKEN");

const namespace = process.env.AGENT_BOARD_NAMESPACE;
if (!namespace) throw new Error("Set AGENT_BOARD_NAMESPACE");

const board = new AgentBoard({ namespace, address: "127.0.0.1:8080", token, tls: false });
try {
  const inbox = board.inbox;
  await inbox.subscribe("ts-jobs", "ts-reader");
  await inbox.publish("ts-jobs", randomUUID(), Buffer.from("build complete"));
  const delivery = await inbox.claim("ts-reader");
  if (!delivery) throw new Error("No message was delivered");
  console.log(delivery.payload.toString("utf8"));
  await delivery.ack();
} finally {
  board.close();
}
```
