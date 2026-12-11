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
[configuration definitions](../internal/app/config/settings.go) for the full schema
and the [Inbox quickstart](quickstart.md) for a complete example.

### Start from a deployment manifest

Have the deployment supervisor supply the manifest and its referenced files.
Restrict writes to the deployment administrator and give the service account
read access only to the credentials its roles need. Use the same manifest and
service account for the offline check and startup:

```sh
agent-board config check --manifest /etc/agent-board/input/deployment.json
agent-board start --manifest /etc/agent-board/input/deployment.json
```

Provide private keys, passwords and bearer credentials in files, not in
arguments or the manifest. Relative paths resolve from the manifest directory.
Rotate credentials by replacing the files and restarting the process.
Check the replacement before admitting traffic, then make an authenticated
request using the new credential. The offline check does not contact the
remote service and cannot verify that it accepts the credential.

Execution and Workspace must agree on their tracked-command signing keys.
Supply separate `run_key_file` and `stop_key_file` inputs. Each file binds
its key to one Access authority and one purpose (`run` or `stop`); swapping
the files is a configuration error.

The installed manifest uses a separate database for each role, including
Access. Select SQLite with `data_dir`, or select `mysql` or `postgres` with
an explicit server target, trusted CA, and a password file. Supply the client
certificate and private-key file together if your database requires mutual TLS.
The database credential must match the role, database, user and TLS destination
that will use it. Do not put a DSN or password in the manifest.

Provision a dedicated database and role-scoped account before starting. Set
PostgreSQL to require SCRAM over TLS and omit `HOME` and PostgreSQL connection
environment variables from the installed service process. Configure the
MySQL account to require a password and your chosen client certificate policy.
Use a dedicated fresh database for a first install.

### Publish an approved command from a manifest

For a Workspace command, run Gateway and Workspace in the same deployment.
Declare the approved command in [Workspace's manifest section](../internal/app/config/bootstrap_workspace.go)
and bind it to the exact namespace and capability revision in
[Gateway's manifest section](../internal/app/config/bootstrap_gateway.go). For a
WebAssembly command, register the pinned artifact and exact capability revision
in Gateway. If the guest needs an upstream credential, grant it a broker
operation and reference the credential file; do not pass a bearer to the guest.

Run the offline check before startup. Then publish the capability and its
versioned tool alias, grant use to the intended caller, and invoke it. Revoke
the caller's credential and verify that both the Gateway RPC and MCP route
refuse another invocation.

### Correlate traces across service roles

When the manifest selects OTLP traces, set `telemetry.trace_sample_ratio` to
choose the fraction to record, from `0` (none) to `1` (all). Omitting it retains
all traces. Filter by the `agent_board.roles` resource attribute to distinguish
split services from a deployment that runs several roles together.

Use the Run and Attempt IDs when comparing launch and cleanup spans. A
pending stop is not a confirmed process exit. See
[OTLP correlation](verification.md#otlp-correlation) for a verification run.

### Enroll the first Access administrator

Run these commands as the stopped deployment's state-owning account. Use an
absolute local path to `access.sqlite` in the dedicated Access state directory,
not the directory itself. Protect the entire parent path from replacement and
the state directory and its files from other accounts. On Unix the state
directory must be owned by the state account with mode `0700`. On Windows
restrict its ACL to the state account, SYSTEM and local administrators. Do not
use a privileged wrapper that accepts state paths from other users.

```sh
agent-board access initialize-store --database /var/lib/agent-board/access/access.sqlite
```

Record the printed `authority_id` and set the same `access.authority_id` in the
deployment manifest. Initialization never opens or replaces an existing target.
If its output was lost, use `agent-board access inspect-authority --database
PATH` to read the ID from the known, protected, stopped database. Inspection
does not checkpoint or repair it. Do not use inspection to trust an unknown
database or replace a previously recorded pin.

Generate 32 cryptographically random bytes outside Agent Board, encode them as
43 characters of unpadded base64url, and durably store that exact key in your
secret manager before enrolling. Format validation cannot establish that the
key was generated securely. Pipe only that record (optionally followed by one
LF or CRLF) to stdin. Do not put the key on the command line, in an environment
variable, or in an Agent Board file. For example, if using Vault:

```sh
vault kv get -field=access_key secret/agent-board/first-admin |
  agent-board access enroll --database /var/lib/agent-board/access/access.sqlite \
    --authority-id "$AUTHORITY_ID" --administrator first-admin \
    --credential-id first-admin-key --request-id first-enrollment
```

Enrollment opens only an existing authority with the supplied pin. It stores a
verifier, not the key, and prints only a receipt. If the receipt is lost, retry
with the same IDs, administrator and key; this returns the original receipt,
even if the key has since been revoked. A different key or intent cannot
replace the enrolled administrator. Start Access only after enrollment and
verify authentication with the recorded authority ID.

The old `stage` and `commit` commands, supervisor record and age handoff are
retired. If you have staged an artifact but not committed it, finish with the
old binary before upgrading, or explicitly abandon the staged key before
enrolling with a key you retain. For an already-enrolled authority, keep
access to the existing key; neither upgrade nor rollback requires rewriting
the database or reenrolling. Keep the old artifact and the separate decryption
identity until its key is safely in your custody or has been revoked.

To run an enrolled Access authority on MySQL or PostgreSQL, first use this
SQLite enrollment procedure, then [transfer the stopped authority](db-storage.md#transfer-an-access-authority-to-a-server-database).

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
[Workspace configuration](../internal/app/config/settings.go), then create an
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
