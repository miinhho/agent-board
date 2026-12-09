# Operating Agent Board

## Start and verify a deployment

Give each process a configuration file readable only by its service account.
Start only the roles you intend to serve. For example, to run Inbox as a
standalone service:

```sh
agent-board -role inbox -listen 127.0.0.1:8080 -config /config/inbox.json
```

Choose [storage](db-storage.md) before admitting traffic. Use the
[configuration definitions](../internal/app/settings.go) for role settings
and peer addresses. Before opening a route to clients, run an authenticated
request through that route with a test tenant. A healthy listener does not
prove it can authenticate to its peers or use their resources.

## Secure split roles

1. Issue certificates for the names peers will dial. Configure the certificate
   and private key on each receiving service, and install the issuing CA in
   the dialing processes' trust stores.
2. Configure peer addresses on the callers and provision workload credentials
   on the peers that receive those calls. Configure Workspace delegation
   separately from TLS and workload authentication.
3. Start the receiving services, then start the callers. Check an authenticated
   operation that crosses each configured boundary before routing traffic.
   Use the [split-role TLS check](verification.md#split-role-tls) to reproduce
   the wiring in a test environment.

## Connect Workspace to OpenSandbox

Enable HTTPS on the lifecycle endpoint and on the command endpoints
OpenSandbox advertises. From the Workspace host or container, verify that it
can reach both and trust their issuer. Set the lifecycle base URL in the
[Workspace configuration](../internal/app/settings.go), then create an
environment, run a command, and delete the environment before routing
production traffic. If you need to confirm an actual sandbox stopped, use
its ID to check the container or pod in the provider; an accepted delete
request does not establish process exit.

## Replace a SQLite shard process

Assign each tenant to one endpoint per role and keep that assignment
consistent across publishers, subscribers, workers, and callbacks. Do not
round-robin requests for the same tenant across independent SQLite stores.

Use a local filesystem per role and shard; keep SQLite and its WAL together.
On Linux, mount a read-only service config and put a unique identity in
`.agent-board-shard` on the expected volume. Start the component via
[`scripts/start-shard.sh`](../scripts/start-shard.sh) (`jq` and `flock` required).
Pass `new` only for initial provisioning. Use `resume` for normal starts and
replacements: it rejects a wrong volume marker, missing database, or a held
writer lock. Every writer must use the guard; never delete or replace its
lock file. An example restart invocation:

```sh
sh scripts/start-shard.sh resume inbox /config/inbox.json tenant-a-inbox 0.0.0.0:8080
```

Before restarting, withdraw the old writer and confirm that it has stopped.
Check node and volume identity before admitting traffic. Do not force-detach
or move the state while the old writer can still reach it. The file lock is
local fencing, not a cross-host failover mechanism. Same-tenant active/active
and automatic failover are not supported by this SQLite layout.
