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

## Invoke a registered tool

Use [`PutCapability`](../api/gateway/v1/gateway.proto) to register a tool
revision with its input and output JSON object schemas, required permission,
and backend. Grant that permission to the intended principal. The client can
then use `ListCapabilities` and `InvokeCapability` without a virtual server.
Use a new public revision to change the contract or backend binding.

For MCP clients, publish the same ID and revision under an alias with
`PutVirtualServer`. Publishing grants no permission; removing the alias does
not withdraw direct access. Revoke the grant to deny both paths. Existing
alias clients, including gRPC `CallTool`, keep their MCP result format.
Existing registrations and bindings use an empty revision, which always
identifies the unversioned registration, never the newest revision.

Direct calls return the tool's JSON output and indicate whether execution
failed. For an MCP upstream, the output is its structured result if present,
otherwise a JSON object containing its `content` blocks. MCP clients retain
the native blocks even when the upstream also returns a structured result.

## A2A task calls

Keep the Task ID from the Gateway reply. Poll, cancel, subscribe, or send a
follow-up on the same route as the same caller. `SendMessage` waits for a
terminal state or a request for input or authentication. Use `returnImmediately`
to obtain a Task for polling, or `SendStreamingMessage` for progress over SSE.
See the [A2A 1.0 operations](https://a2a-protocol.org/v1.0.0/specification/#3-a2a-protocol-operations).

Keep using `PutUpstream` for known URLs. For startup discovery, add an entry to
`gateway.a2a_cards` with a configured `operator`, `upstream_id`, the full
`card_url` (usually `/.well-known/agent-card.json`), and `approved_endpoints`.
Use `require_streaming` or `require_push` to reject cards missing a needed
feature. The Gateway selects an approved A2A 1.0 JSON-RPC interface before
serving traffic. Register the capability and grants as for a manual upstream.

Push delivery is off unless `gateway.a2a_push` defines a public `relay_url`
and `destinations`. Each entry pins a `tenant`, `capability`, `upstream` URL,
destination `url`, and destination-specific `bearer`. Use HTTPS; only literal
loopback addresses may use HTTP. Protect the configuration as a secret. Neither
card retrieval nor delivery follows redirects. The provider receives a separate
per-registration bearer for the relay, never the destination's credential.

Call `CreateTaskPushNotificationConfig` with an owned Task ID and an approved
URL; omit `authentication` or specify `Bearer` without credentials. Inline push
configuration on a send is not accepted. Configure the receiver to validate its
bearer and local Task ID, tolerate duplicate notifications, and return 2xx
after accepting a `StreamResponse`. Remove a registration with
`DeleteTaskPushNotificationConfig`. Revoking the caller's grant or removing a
destination from deployment policy stops delivery even for existing registrations.

If registration is interrupted, retry the same request. Without an ID, the
same Task, destination and notification token identify one registration, even
if you missed the success response. Use distinct IDs for independent callbacks.
The Gateway checks whether the provider already accepted an interrupted request.
While a request is in flight, a concurrent retry can receive a temporary error;
after a Gateway crash, its claim expires within 30 seconds. Unconfirmed
registrations are neither listed nor authorized to deliver. If the provider
rejects the initial Create, correct the parameters and reuse the ID. After an
uncertain result, keep retrying with the original parameters: a retry rejection
does not rule out a late success for the first request.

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

## Move an existing CubeSandbox deployment to OpenSandbox

Workspace no longer supports the CubeSandbox provider. Before upgrading,
stop new work, drain commands, and delete the old workspaces against the
original cluster using the
[previous deployment guide](https://github.com/miinhho/agent-board/blob/7be50943d5a03fb6a09281b82052fa9060f0435d/docs/cubesandbox.md).
Confirm the resources are gone before stopping the old service.

Deploy OpenSandbox and point Workspace at a fresh store. Remove the old
Cube-specific settings and update callers to use new Workspace IDs. Do not
relabel the old database: Workspace refuses to use a store bound to another
provider. Keep or dispose of that database according to the deployment's
credential and backup policy.

## Approved commands

Configure an executor first. In Workspace, choose a digest-pinned image and
fixed argv that accept one trailing JSON argument as data, then emit a single
JSON object on stdout. For an external executor, set its TLS address in
Gateway. Both setups declare the approved ID, revision, tenant allowlist and
object input and output schemas. See the startup configuration in
[`approved_commands.go`](../internal/app/approved_commands.go).

For image and remote commands, Gateway doesn't start a host process. A remote executor implements
[`ApprovedCommandService`](../api/workspace/v1/workspace.proto) and must
authenticate the Gateway workload and verify the
`agent-board-command-delegation` metadata for the exact tenant, user, command,
and revision it is about to invoke. Share `command_delegation_secret` only
with peers trusted to mint command delegations; use independent workload
credentials and do not reuse the raw Workspace execution secret. A Gateway
with only external executors does not need Workspace or OpenSandbox.

Bind `Capability.command` to the approved executable ID and revision. This
revision identifies the deployment, not the public tool contract. Unknown
executables, revoked grants, and malformed arguments do not start a command.
Failed commands do not expose partial output.

Workspace requests deletion of each private command sandbox. Its cleanup log
includes the sandbox reference so operators can match the request to provider
records. An accepted deletion, a lifecycle `NotFound`, and expiry of the
configured TTL are not proof that the runtime stopped. If termination matters,
check the container or pod through the runtime backend using that reference.
Command success reports the program's result, not sandbox termination.

### OpenSandbox HTTPS

Workspace requires HTTPS for `workspace.url` and for the command (execd)
endpoints advertised by OpenSandbox, including ingress endpoints. Private
IPs and internal DNS names still require TLS. Workspace does not follow
redirects from either endpoint.

Before upgrading a deployment that uses HTTP, enable TLS on the lifecycle
and execd ingress endpoints. Set `workspace.url` to the HTTPS base URL
(without `/v1`) and configure OpenSandbox to advertise HTTPS command
endpoints reachable from Workspace. Use certificates that match those
endpoint hostnames or IPs. If an internal CA issued them, install its CA
certificate in the system trust store used by the Workspace process (inside
its container if applicable), then restart Workspace.

For local development only, set `workspace.allow_loopback_http` to `true`
to permit HTTP to literal loopback addresses such as `127.0.0.1` or `[::1]`.
`localhost` is not a literal address and does not qualify. Live Go fixtures
using loopback HTTP need `AGENT_BOARD_TEST_OPENSANDBOX_ALLOW_LOOPBACK_HTTP=true`.

### Register a WebAssembly function or CLI

To run a tool without a separate service or Workspace, put its compiled `.wasm`
file on the Gateway host. Under `gateway.registered_runtimes`, bind the public
`capability_id` and `capability_revision` to the command `policy`, `timeout`
and `artifact` ([configuration](../internal/app/registered_runtimes.go)).
Set `artifact.path` to that file and `artifact.sha256` to its lowercase hex
digest. Choose one execution contract:

- `wasm-handler-v1`: export `memory`, `alloc(n: i32) -> i32` and a named
  `handler(ptr: i32, len: i32) -> i64`. Set `artifact.handler` to the named
  export. Its argument is UTF-8 JSON; return the output address in the high
  32 bits and its byte length in the low 32 bits.
- `wasi-cli-v1`: use a WASI Preview 1 executable exporting `_start` and
  `memory`. Read the input object from stdin and write one JSON object to
  stdout. This isn't a native CLI runner: no volumes, inherited environment,
  network sockets, or transparent proxy for ordinary HTTP clients.

Compute `policy.revision` from the approved runtime, handler, artifact digest
and credential reference (empty if unused):

```sh
printf '%s\0%s\0%s\0%s' "$runtime" "$handler" "$sha256" "$credential" | sha256sum
```

Restart Gateway to verify and load the artifact, then register its command ID
and computed revision with `PutCapability`. Grant the public capability's
permission and call `InvokeCapability` with its public ID, revision and input.
The same capability can be published under an alias. Replacing the file after
startup doesn't replace loaded code. Publish a new revision to change handlers.

For an authenticated GET, provision a read-only automation token with the
provider, mount its file for the Gateway service account alone, and set
`artifact.credential` to a key in `gateway.runtime_credentials`. Each
[grant](../internal/toolruntime/broker.go) names one exact capability revision,
command revision, list of tenant/user pairs, destination URL and absolute
`token_file` on a trusted local regular-file mount. The broker re-reads it
for each invocation; rotate or withdraw the token there. Don't use a developer
login, a caller's Gateway bearer, or an execution delegation. Use HTTPS except
for literal loopback.

Both runtimes can import `agent_board.authenticated_get(urlPtr, urlLen, outPtr,
outCap) -> i32` (all parameters are `i32`). It returns the response size, or
`-1` and a failed invocation. The broker attaches the token outside the guest,
makes at most one request to the exact approved URL, and never follows a
redirect. Only JSON responses are supported. The broker rejects the literal
token in response bytes or decoded JSON strings (including keys); the runner
applies the same check to the guest's result. Trust the approved service not to
encode, split, or otherwise disclose its credential: these checks block literal
reflection, not deliberate exfiltration. Provision the downstream identity for
that single operation. Workspace images and external executors do not inherit
these grants. See the [WAT examples](../internal/toolruntime/testdata) and run
`go test ./internal/toolruntime ./internal/app -run 'TestPinnedModuleInstanceLifecycle|TestGatewayRuntimeScopedService'`
to exercise both runtimes against an authenticated local service.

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
