# agent-board

Headless infrastructure for user-defined programs: capability access, async
messages, isolated workspaces, and durable task execution.

The current bootstrap exposes only the gRPC health service. To start it with
Go 1.26 or newer:

```sh
go run ./cmd/agent-board -listen 127.0.0.1:8080
```

Check the named service `agent-board.bootstrap` to verify the listener is
running. The default health service reports `NOT_SERVING` because the domain
services are not registered yet. The bootstrap listener is plaintext and
defaults to loopback.

See [AGENTS.md](AGENTS.md) for module ownership and verification commands.