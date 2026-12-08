# Operating Agent Board

## Select roles and manage resources

Use `-role all` for a single process or a comma-separated set such as
`-role gateway,workspace`. Only configure remote dependency addresses for
roles outside that process. See [`settings.go`](../internal/app/settings.go)
for the startup contract. Change listeners, credentials, and backend
addresses through deployment configuration and restart the affected role.

Use the [versioned gRPC APIs](../api/) to manage live resources. Gateway
operators configure capabilities, virtual servers, and grants; authorized
clients manage Inbox subscriptions, Workspace lifecycle, and Execution
tasks using the component APIs. There is no RPC to read or change server
secrets, switch storage, or change the process's role.

## A2A task calls

Keep the Task ID from the original A2A reply. Poll, cancel, or send a
follow-up on the configured route as the same caller. Use the
[A2A 1.0 operation definitions](https://a2a-protocol.org/v1.0.0/specification/#3-a2a-protocol-operations)
for request shapes; Agent Board exposes a configured unary profile, not
Agent Card discovery or streaming.

Before changing an upstream URL, finish the Tasks you still need on the old
route. The new endpoint is not a migration target for their IDs. Configure
one URL per upstream Task namespace rather than registering aliases.

## Cron schedules

Use `schedule.cron` on a recurring Task to express calendar time; for example,
`0 9 * * MON` means Monday at 09:00 UTC. Refer to the
[Execution API](../api/execution/v1/execution.proto) for the schedule shape.
If every missed occurrence matters, backfill explicitly: after downtime,
the scheduler keeps only the latest due occurrence and does not extend
its deadline.

## Reading large Runs and histories

Use [`ListRunIds`](../api/execution/v1/execution.proto) to page through a
Task's history without fetching its payloads. Pass each nonempty continuation
back with the same Task ID. Use `ReadRun` to stream a single payload or a
complete Run. For a complete Run, concatenate the chunks and decode them as
one protobuf `Run` only after the stream finishes successfully. If the stream
fails, discard the partial result and start a new read.

Upgrade the server before using the new SDK methods. They work on existing
databases without rewriting Runs. `GetRun` and `ListRuns` still return their
full unary replies; neither silently drops payloads or history entries to
fit the client's receive limit.

## TLS between split roles

For a split deployment, provision the receiving servers' certificates before
configuring the [service addresses](../internal/app/settings.go). Put the issuing
CA in the Execution host's trust store and use names covered by the certificates.
Provision workload credentials and Workspace delegation separately from TLS.
Use the [Linux TLS check](verification.md#split-role-tls) to test that wiring.

## Approved commands

Configure an executor first. In Workspace, choose a digest-pinned image and
fixed argv that accept one trailing JSON argument as data, then emit a single
JSON object on stdout. For an external executor, set its TLS address in
Gateway. Both setups declare the approved ID, revision, tenant allowlist and
object input and output schemas. See the startup configuration in
[`approved_commands.go`](../internal/app/approved_commands.go).

Gateway never starts the executable itself. A remote executor implements
[`ApprovedCommandService`](../api/workspace/v1/workspace.proto) and must
authenticate the Gateway workload and verify the
`agent-board-command-delegation` metadata for the exact tenant, user, command,
and revision it is about to invoke. Share `command_delegation_secret` only
with peers trusted to mint command delegations; use independent workload
credentials and do not reuse the raw Workspace execution secret. A Gateway
with only external executors does not need Workspace or OpenSandbox.

Register the approved ID and revision as `Capability.command` via Gateway's
`PutCapability`, bind it to an alias with `PutVirtualServer`, and grant the
capability permission. Clients send JSON arguments through MCP or Gateway's
gRPC `CallTool`. Unknown revisions, revoked grants, and malformed arguments
do not start a command. Failed commands do not expose partial output. Use
a new revision when the executable, arguments, or schemas change.

Workspace requests deletion of each private command sandbox. Its cleanup log
includes the sandbox reference so operators can match the request to provider
records. An accepted deletion, a lifecycle `NotFound`, and expiry of the
configured TTL are not proof that the runtime stopped. If termination matters,
check the container or pod through the runtime backend using that reference.
Command success reports the program's result, not sandbox termination.

## Tracing a Run

Configure a collector and send the program's telemetry there too. Extract
W3C `TRACEPARENT` and `TRACESTATE` from the command environment before starting
program spans. In the collector, start with the Run's trace to inspect its
Attempts, including those after a restart. An accepted Inbox signal can link
the publisher's trace to the Run without replacing the Run's parent. Signal
logs and metric exemplars carry the span IDs when the observation is sampled.

## Upgrading an Execution shard from River

Withdraw traffic and stop every Execution process that can open the shard,
including combined-role processes. Wait for them to exit and prevent automatic
restarts. Old and new writers must not share the file.

Before starting the new version, use SQLite’s backup facility from the shard’s
data directory: `sqlite3 -readonly execution.sqlite ".backup 'execution-before.sqlite'"`.
It includes committed data still in the WAL. Do not copy the database alone
or delete its `-wal` file. Keep the backup off the active path and check that
`sqlite3 execution-before.sqlite 'PRAGMA quick_check;'` returns `ok`.

The first open migrates the file in place. Queued Runs retain their ready times;
running Attempts retain their leases and checkpoints. Check known Runs and their
Attempt histories before restoring traffic. There is no reverse migration:
to return to the old binary, stop all writers again and restore the pre-upgrade
backup into a clean location without sidecar files from the newer database.
Restoring it discards every subsequent Execution write and does not undo Inbox
ACKs or external program effects. Reconcile those effects before resuming work.

## Partitioned deployments

Assign whole tenants to role endpoints and issue receiver credentials only
for the assigned tenants. Keep the mapping for Inbox, Execution, Workspace
and program callbacks together. Verify the routes with authenticated RPCs
before routing traffic; gRPC health reports local readiness, not peer health.
Keep one Gateway authority for tenants sharing an A2A upstream Task namespace.

An Inbox shard can scale independently by adding a writer for a disjoint
tenant group. Route that group's publications, subscriptions, and Execution
consumer to its endpoint. Do not round-robin requests for the same tenant
across divergent SQLite files.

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
