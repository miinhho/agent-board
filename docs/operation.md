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

### Start from an enrolled manifest

On Linux/amd64, the installed manifest profile runs Agent Board as the
unprivileged PID 1 of a supervised deployment. Have the launcher supply the
manifest, enrollment, and public trust inputs as individual read-only mounts.
Use the same mounts and service account for the offline check and startup:

```sh
agent-board config check --manifest /etc/agent-board/input/deployment.json
agent-board start --manifest /etc/agent-board/input/deployment.json
```

Choose either a platform-provided plaintext snapshot (`mounted`) or an
encrypted age snapshot with X25519 identity unlock (`age`). For age, mount the
ciphertext and the identity separately; keep the private identity apart from
backups and out of the image, arguments, and environment. The launcher pins both
inputs in its enrollment. See the [mounted source selection](../internal/app/bootstrap_mounted_source.go)
for the exact input locations and enrollment rules.

Rotate by deploying a new pinned snapshot and replacing the service process.
Run the offline check on the replacement before admitting traffic, then perform
an authenticated operation that uses the new credential. The offline check does
not connect to peers or open a database, so it cannot establish that the remote
service accepts the credential. Agent Board does not reload mounted credentials
in place.

The installed manifest uses a separate database for each role. Access uses
SQLite. For Inbox, Workspace, Execution, or Gateway, select SQLite with
`data_dir` or select `mysql` or `postgres` with an explicit server target,
enrolled CA, and a password reference. Supply the client certificate and
private-key reference together if your database requires mutual TLS. The
[manifest and vault entry types](../internal/app/bootstrap_database.go)
define the exact fields. Each vault entry names the role, database, user, and
TLS destination it is allowed to authenticate to. Do not put a DSN or a
password in the manifest.

Provision a dedicated database and role-scoped account before starting. Set
PostgreSQL to require SCRAM over TLS and omit `HOME` and PostgreSQL connection
environment variables from the installed service process. Configure the
MySQL account to require a password and your chosen client certificate policy.
Installed startup does not adopt a legacy Execution database or perform a
Workspace policy cutover. If a store is refused, leave it in place and use an
explicit migration or a dedicated fresh database.

## Maintain an enrolled Vault offline

On Linux/amd64, `agent-board vault --help` lists the offline operations. These
commands require a host administrator to qualify the dedicated local ext4
volume, enroll the separate provisioner and custodian accounts, and install
the root-owned [maintenance record](../internal/app/vault_maintenance_profile_linux_amd64.go).
The maintenance record pins the deployment manifest and its public inputs.
The command does not activate a service or write Vaults on Windows.

On a pristine volume, run `vault install-authority` as the enrolled
provisioner under an installation-purpose record. Have the host administrator
switch the record to maintenance before creating a location. Retain the
location returned by `vault new-location`; use that exact location with
`vault enroll` and `vault init`. Never reinstall authority to recover damaged
or missing control data.

`init`, `set`, `rekey`, and `restore` prepare a revision and print its receipt.
Use `vault publish pristine PROPOSED_RECEIPT` for the first revision, or
`vault publish PREVIOUS_RECEIPT PROPOSED_RECEIPT` to replace one. Receipt IDs
are the `proposed.id` values. Keep both receipts until the outcome is known.
`vault list RECEIPT` checks the selected revision and prints metadata, not
credential values. When prompted for a value in base64, supply the encoded
bytes through the controlling terminal; base64 is not encryption.

`vault backup RECEIPT` copies encrypted bytes for the selected revision.
Keep the corresponding receipt independently of that copy, and keep its
unlock material separately. `vault restore` takes both the current and
archived receipt IDs and prepares a new revision without replacing the
current one until publication succeeds. After an interrupted publication,
`vault reconcile` reports what is visible; it does not prove that a storage
barrier completed. Use the exact retained receipt to resume a reservation,
or cancel an ordinary reservation with its original revision still selected.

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

Call `RegisterA2ACard` through the Gateway SDK or gRPC API in the target
namespace, using the approved upstream ID. The receipt reports the selected
endpoint and its committed streaming and push flags. It does not confirm a
mounted route, an invocation grant, or a working agent.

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

### Recover a pending Gateway A2A push registration on SQLite

Use this procedure when the provider may have accepted a Create, Gateway
lost the response, and the creating credential has since been revoked.
For a confirmed registration, use the authenticated A2A Delete operation.

1. Withdraw Gateway ingress and callbacks, stop the writer, and preserve a
   fresh cold backup outside the state directory. Do not ignore WAL sidecars.
2. On Linux/amd64, as the non-root state owner, run the commands below against
   the absolute path in the private `0700` Gateway state directory. The
   `push-inventory` emits one JSON record per pending configuration, with
   the exact provider task and configuration IDs. Use the output only if
   the command exits zero.
3. Using independently authorized provider administration, confirm that
   the original Create cannot still commit. Delete the exact configuration
   if present, then verify its absence. A Not Found response while the
   original Create may still be in flight proves nothing. If the provider
   cannot establish quiescence, stop; do not retire the local record.
4. Save the matching JSON line verbatim as `record.json`. Run `push-retire`
   only after completing the provider check and preserving the backup.
   The two flags attest to work you already did; the command does not
   contact the provider or take a backup. On `record-changed`, inventory
   again and repeat the exact provider checks. Never force the deletion.

```sh
agent-board gateway push-inventory --offline-sqlite /var/lib/agent-board/gateway/gateway.sqlite
agent-board gateway push-retire --offline-sqlite /var/lib/agent-board/gateway/gateway.sqlite \
  --provider-quiesced-and-absent --cold-backup-preserved < record.json
```

Restart Gateway and verify the replacement registration and callback before
restoring traffic. These commands operate on SQLite only.
