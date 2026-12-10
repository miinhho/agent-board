# Operating Agent Board

## Start and verify a deployment

Give each process a configuration file readable only by its service account.
Start only the roles you intend to serve, and provide a configuration section
for each selected role. Check the file with the same role and address flags
you will use at startup. For standalone Inbox:

```sh
agent-board -check-config -role inbox -listen 127.0.0.1:8080 -config /config/inbox.json
agent-board -role inbox -listen 127.0.0.1:8080 -config /config/inbox.json
```

The check validates the configuration without opening databases, binding
listeners, or dialing peers or providers. It reads local inputs such as TLS
files and verifies configured runtime artifacts and handlers. A successful check
does not verify peer credentials, connectivity, or storage compatibility.
After startup, make an authenticated request through each route in a test
namespace before admitting traffic.

Agent Board resolves file paths it manages, such as the SQLite data directory
and TLS files, relative to the directory of the config file's symlink target,
not the process working directory. The PostgreSQL driver handles paths inside
its DSN separately; use absolute paths there for any file references, such as
`sslrootcert`. A config symlink can select a new revision on the next invocation;
rotating it does not reconfigure a running process. See the
[configuration definitions](../internal/app/settings.go) for the full schema
and the [Inbox quickstart](quickstart.md) for a complete example.

## Admit principals to namespaces

A credential identifies a user or workload, not a namespace. Admit the
principal separately to each namespace it can access. There is no default
namespace: each gRPC resource request names its namespace, and each public
Gateway MCP or A2A route fixes its namespace in configuration. A token that
works in one namespace does not confer access to another.

Grant operator rights only to admitted principals that administer resources
in that namespace. Command tool policies and registered runtime bindings are
also namespace-scoped; configure an admitted command workload for each
namespace that invokes Workspace commands through Gateway.

Before updating a Gateway that serves A2A, configure its callers to send
`A2A-Version: 1.0` on JSON-RPC requests. After the update, send a known-good
authenticated request through your proxy. Repeat it without a protocol version
and confirm it returns `VersionNotSupported` without reaching the backend.

For Execution, map each Run owner to a distinct admitted worker within the
namespace, even when roles share a process. Where Execution calls a separate
Inbox or Workspace service, configure the worker's bearer credential and
admit that same principal to the namespace on the receiving peer. Leave
peer addresses unset for co-located roles.

## Register an A2A Agent Card

Deployment approval lives in `gateway.a2a_card_targets`, keyed first by
namespace and then by upstream ID. Set `card_url` and `approved_endpoints`
for each target. A target grants permission to register; it does not
register an upstream or mount a route. The card URL uses HTTPS with
certificate and hostname verification against the process's system trust
store. Plain HTTP is allowed for approved literal loopback URLs for local
development. Use trusted DNS and restrict outbound traffic to approved
destinations; Gateway does not use the environment's HTTP proxy for card
discovery.

In the Web UI, open Gateway **Upstreams** in the target namespace and select
**Register from approved card**. Enter the approved upstream ID. An operator
can also call `RegisterA2ACard` through the Gateway SDK. The receipt reports
the selected endpoint and its committed streaming and push flags. It does
not confirm a mounted route, an invocation grant, or a working agent.

When upgrading from a deployment using `gateway.a2a_cards`, stop every old
startup writer sharing the Gateway database before registering anything
with the new version. Remove the old field (it is rejected), retain the
database and existing HTTP mounts, and carry forward only the card targets
operators may register explicitly. Existing registrations survive restart
and need not be registered again. Keep the old startup writer disarmed if
rolling back.

## Secure split roles

The service binds `-listen` for gRPC. Gateway uses a separate HTTP listener,
`gateway.http_listen`, for MCP and A2A routes. Use distinct fixed ports if
either listener is configured with a hostname instead of a literal IP.
The `execution.inbox_address` and `execution.workspace_address` settings are
outbound destinations from Execution to separate peers, not bind addresses.
Use `tls://host:port` for TLS peers; plaintext peers must be on literal loopback.
`execution.control_address` advertises the Execution gRPC host and port
that sandbox programs can reach for callbacks. It does not open a listener.

1. Issue certificates for the names peers will dial. Configure the certificate
   and private key on each receiving service, and install the issuing CA in
   the dialing processes' trust stores.
2. Configure peer addresses on the callers and provision workload credentials
   and namespace membership on the peers that receive those calls. Configure
   Workspace delegation separately from TLS and workload authentication.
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

Route each namespace consistently to one endpoint per role. Keep that
assignment across publishers, subscribers, workers, and callbacks. Do not
round-robin requests for the same namespace across independent SQLite stores.

Use a local filesystem with SQLite byte-range locking and hard-link support
for initialization. Keep the database and its WAL together.
On Linux, mount a read-only service config and put a unique identity in a
regular `.agent-board-shard` file next to the expected database.
Start one SQLite role with the binary's shard guard:

```sh
agent-board -role inbox -config /config/inbox.json -listen 127.0.0.1:8080 \
  -shard-mode resume -shard-id inbox-shard-a
```

[`scripts/start-shard.sh`](../scripts/start-shard.sh) is a shell wrapper for
those flags. It delegates config resolution and writer locking to the binary.
Use `new` only to provision a shard without a database. Use `resume` for an
existing shard: it requires the expected marker and a nonempty, regular
database file. Both modes take a nonblocking writer lock for the lifetime of
the process and recheck the shard before opening the database. Every writer
must use the guard; never delete or replace its lock file.

Add `-check-config` to inspect the selected shard's marker and database file
state without taking the lock or opening the database. It can succeed while
another writer is running, so it does not reserve the shard or prove schema
compatibility. See [database storage](db-storage.md#databases-from-before-namespace-support)
if startup refuses an existing schema.

Before restarting, withdraw the old writer and confirm that it has stopped.
Check node and volume identity before admitting traffic. Do not force-detach
or move the state while the old writer can still reach it. The file lock is
local fencing, not a cross-host failover mechanism. Active/active access to
the same namespace and automatic failover are not supported by this layout.
