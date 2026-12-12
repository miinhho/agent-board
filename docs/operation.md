# Operating Agent Board

## Start from a deployment manifest

Have the deployment supervisor supply the manifest and its referenced files.
Restrict writes to the deployment administrator and give the service account
read access only to the credentials its roles need. Select the roles you intend
to serve in the [manifest](../internal/app/config/manifest/manifest.go).
Use the same manifest and service account for the offline check and startup:

```sh
agent-board config check --manifest /etc/agent-board/input/deployment.json
agent-board start --manifest /etc/agent-board/input/deployment.json
```

Provide private keys, passwords and bearer credentials in files, not in
arguments or the manifest. Relative paths resolve from the directory of the
manifest path you pass, not its symlink target or the process working
directory. Rotate credentials by replacing the referenced inputs and
restarting the process; changing a file does not reconfigure a running
server.

The offline check verifies local inputs such as TLS files and configured
runtime artifacts and handlers. It does not open databases, acquire SQLite
writer locks, bind listeners, or contact peers or providers. After startup,
make an authenticated request through each route in a test namespace before
admitting traffic. To check a credential rotation, use the new credential
against the receiving service. See the [Inbox quickstart](quickstart.md)
for a complete local deployment.

Execution and Workspace must agree on their tracked-command signing keys.
Supply separate `run_key_file` and `stop_key_file` inputs. Each file binds
its key to one Access authority and one purpose (`run` or `stop`); swapping
the files is a configuration error.

Each selected role, including Access, needs its own
[database](db-storage.md). For a local Access role, complete
[enrollment](#enroll-the-first-access-administrator) before starting.

### Publish an approved command from a manifest

For an approved Workspace command that runs in a sandbox, run Gateway and
Workspace in the same deployment. Declare the command in
[Workspace's manifest section](../internal/app/config/manifest/workspace.go)
and bind it to the exact namespace and capability revision in
[Gateway's manifest section](../internal/app/config/manifest/gateway.go).

For a registered WebAssembly command, use the configuration for your topology:

- **Joined Gateway and Workspace:** Keep `gateway.registered_runtimes` and,
  if needed, `gateway.runtime_credentials`. Existing joined manifests do not
  need to move these fields or add a peer listener.
- **Gateway without Workspace in its process:** Configure a separate Workspace
  process. Move the runtime definitions to
  `workspace.registered_listener.registered_runtimes` and any broker
  credential references to `workspace.registered_listener.runtime_credentials`.
  Mount the artifact and any broker credential files only on Workspace.
  In `gateway.registered_workspace.routes`, declare only the route projection:
  the command policy and the exact namespace, capability and command
  revisions, runtime mode, and artifact digest. For a brokered command, copy
  the broker grant's user allowlist into the projection's `subjects` so users
  outside that list do not see the command in Gateway discovery. Remove the old
  `gateway.registered_runtimes` and `gateway.runtime_credentials` fields.

See the [split manifest definition](../internal/app/config/manifest/registered.go)
for the peer and credential inputs and the
[runtime and route definitions](../internal/app/config/commands.go) for their
exact fields. Use the same Agent Board executable for both roles. If a guest
needs an upstream credential, authorize the broker operation and reference
the credential file on the executing side; never pass the bearer to the guest.

#### Set up the split registered runtime peer

1. Give `workspace.registered_listener.receiver` a private address distinct
   from public listeners and other peers. Configure `gateway.registered_workspace.peer`
   to dial that address and trust the Workspace server certificate. Use a
   dedicated Gateway client key pair in `gateway.registered_workspace.tls`
   and enroll its client certificate on the Workspace receiver. Restrict
   network access to the private listener; it is not a Gateway RPC or MCP
   endpoint.
2. In Access, create a dedicated Gateway workload, admit it to each namespace
   served by the route, and issue its bearer. Set the same `workload_id` on
   both ends, put the workload credential in Gateway's `bearer_file`, and
   supply both ends with the same authority-bound `grant_key_file` for the
   `registered_runtime` purpose. The workload bearer is not the caller's
   bearer or the guest's broker credential. Workspace uses live Access
   decisions to verify the workload's namespace admission and the exact
   originating user credential on each delegation. If Access runs separately
   from Workspace, configure Workspace's private Access decision peer as
   described in [Secure split roles](#secure-split-roles).
3. Run `agent-board config check` on both manifests under their service
   accounts. Bring up Access and the Workspace receiver before admitting
   registered runtime traffic through Gateway. The offline check does not
   verify peer reachability or live admission. Keep Workspace's normal
   [database](db-storage.md) and [provider configuration](#connect-workspace-to-opensandbox);
   moving the runtime does not replace those role dependencies.
   Use separate process or container CPU budgets if Workspace guests must not
   compete with Gateway for the host's CPU.

Publish the capability and its versioned tool alias, grant use to the
intended caller, and invoke it through Gateway. Workspace executes only the
matching pin; it does not substitute another revision or digest, and Gateway
does not fall back to local execution when the peer fails. A Workspace outage
reports `approved command unavailable`; a full runtime reports
`approved command capacity exhausted` rather than queuing more invocations.
Check Workspace reachability and its Access decision path for unavailability;
reduce concurrent requests for capacity exhaustion.

Revoke the caller's credential and verify that both the Gateway RPC and MCP
route refuse another invocation. After editing manifests, changing pins, or
rotating peer credentials, restart the affected processes. Coordinate changes
on both ends when their pins or trust inputs must match, then verify an
authenticated invocation before restoring traffic.

### View metrics in Grafana

Import [Agent Board Metrics](../examples/metrics/dashboards/agent-board.json)
into an existing Grafana and select a Prometheus-compatible data source.
Route Agent Board's `metrics` signal through your OTLP collector. Preserve
Prometheus metric names, unit and counter suffixes, and underscored labels
when converting OTLP metrics. The dashboard shows Gateway HTTP traffic and
Execution resume signals, not registered Gateway resources or Run outcomes.

For a local example, run the
[Compose stack](../examples/metrics/compose.yaml) on the same host as Agent
Board. It provisions Grafana, VictoriaMetrics single-node, and a metrics-only
OTLP receiver. No additional Agent Board process or Grafana plugin is needed.
The receiver accepts writes from local clients; do not expose this example on
a shared network. For a shared deployment, configure receiver authentication
and restrict Grafana access to the data source independently of Agent Board
namespace membership.

From the repository root on Linux, with Docker Compose and OpenSSL:

```sh
umask 077
metrics="$(mktemp -d)"
mkdir "$metrics/tls"
openssl req -x509 -newkey rsa:2048 -noenc -days 7 -subj /CN=Agent-Board-metrics-CA \
  -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
  -keyout "$metrics/ca.key" -out "$metrics/ca.pem"
openssl req -new -newkey rsa:2048 -noenc -subj /CN=agent-board-otlp \
  -keyout "$metrics/tls/server.key" -out "$metrics/server.csr"
printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\nkeyUsage=critical,digitalSignature,keyEncipherment\n' > "$metrics/server.ext"
openssl x509 -req -in "$metrics/server.csr" -CA "$metrics/ca.pem" \
  -CAkey "$metrics/ca.key" -CAcreateserial -days 7 -extfile "$metrics/server.ext" \
  -out "$metrics/tls/server.pem"
openssl rand -hex 24 > "$metrics/grafana-password"
# The enclosing directory stays private; Grafana's container user reads the mounted file.
chmod 644 "$metrics/grafana-password"
export OTLP_TLS_DIR="$metrics/tls" GRAFANA_PASSWORD_FILE="$metrics/grafana-password"
export METRICS_UID="$(id -u)" METRICS_GID="$(id -g)"
docker compose -f examples/metrics/compose.yaml up -d
```

Add `telemetry` to the Agent Board manifest and restart Agent Board. Use
`"origin": "https://127.0.0.1:4318"`, `"signals": ["metrics"]`, and `"ca"`
set to the absolute path of `ca.pem` in the directory just created. Select
one instance per role in this example; for replicas, distinguish each
producer's cumulative series in the ingestion path before aggregating.

Sign in at `http://127.0.0.1:3000` as `admin`, using the password file, and
open **Agent Board → Agent Board Metrics**. Send Gateway HTTP traffic or
accept an Execution resume signal and allow two export intervals for the
rate panels. A role that has not emitted samples shows **No data**.
`docker compose -f examples/metrics/compose.yaml down` stops the example
without removing its metric or Grafana data volumes.

### Inspect Gateway inventory over HTTPS

Set `gateway.inventory_path` to a free path, such as `/inventory`, on a
manifest's Gateway HTTPS listener. If the path is omitted, Gateway does
not mount the endpoint. Restart Gateway to apply the change.

Use a current Agent Board bearer with operator access in the requested
namespace. For the example path, send:

| To list | Request |
|---|---|
| Registered upstream IDs and protocols | `GET /inventory?namespace=team&view=upstreams` |
| Managed MCP virtual servers | `GET /inventory?namespace=team&view=servers` |
| Saved tools on one MCP server | `GET /inventory?namespace=team&view=tools&server=tools` |

Each response returns an `items` array. The tool rows describe saved
bindings, including aliases not visible through discovery. They do not
establish that a tool is healthy or that the caller can invoke it.
Upstream URLs, credentials, and schemas are not returned.

A Grafana HTTP data source can read `items` as a table. For per-user
access, configure the [Infinity data source's OAuth passthrough](https://grafana.com/docs/plugins/yesoreyeram-infinity-datasource/latest/configure/#oauth-passthrough)
and ask the identity provider to issue RFC 9068 JWT access tokens for the
dedicated Gateway inventory audience. An ID token, a login token for another
API, and a Grafana role are not Agent Board credentials. Do not put a shared
Agent Board operator token in the data source.
Set the Infinity data source's allowed host to the Gateway HTTPS origin
and configure the Gateway CA when it is not in Grafana's trust store.
Use a JSON URL query with the backend parser and `items` as its rows.

Configure `access.gateway_inventory_oidc` on the **Access authority's**
manifest (not the remote Gateway manifest). For example:

```json
{
  "issuer": "https://idp.example.net",
  "audience": "urn:example:agent-board:gateway-inventory",
  "client_id": "grafana",
  "jwks_url": "https://idp.example.net/.well-known/jwks.json",
  "subjects": {
    "idp-subject-for-alice": "alice",
    "idp-subject-for-bob": "bob"
  }
}
```

Use the issuer's published HTTPS JWKS URL; signing keys are fetched at
runtime. For a private signing-key endpoint, set `ca` to its trust bundle.
Use a dedicated audience distinct from the Grafana client ID. Enable
interactive authorization code login for that client, not client credentials.
The mapping links verified IdP subjects to **existing Access users**. It
does not create users or grant roles. Assign the permitted namespace
operator roles in Access and restart the authority after changing this
configuration. A disabled user or a user whose operator assignment was
removed is denied on the next inventory request. Gateway can still accept
Agent Board bearers; external OAuth tokens do not authorize Gateway
invocation, Tool runtime, or Access administration. The Grafana metrics
data source is configured separately and is not scoped by this mapping.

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

To run an enrolled Access authority on MySQL or PostgreSQL, first use this
SQLite enrollment procedure, then [transfer the stopped authority](db-storage.md#transfer-an-access-authority-to-a-server-database).

## Admit principals to namespaces

Create namespaces, users, and workloads in the Access authority through the
[Access management API](../api/access/v1/access.proto). Use an Access
administrator credential and send the expected authority ID. A credential
identifies a user or workload, not a namespace. Assign the principal a role
in each namespace it can access, then issue a credential for that principal.
There is no default namespace: each gRPC resource request names its
namespace, and each public Gateway MCP or A2A route fixes its namespace in
the manifest. Admission to one namespace does not confer access to another.

Grant operator rights only to admitted principals that administer resources
in that namespace. Command tool policies and registered runtime bindings are
also namespace-scoped; for Workspace commands through Gateway, follow the
[manifest command setup](#publish-an-approved-command-from-a-manifest).

For a Gateway that serves A2A, configure callers to send `A2A-Version: 1.0`
on JSON-RPC requests. Verify this through your proxy with an authenticated
request. Repeat it without a protocol version and confirm it returns
`VersionNotSupported` without reaching the backend.

For Execution, assign an admitted worker to each Run owner within the
namespace, even when roles share a process. Configure the scoped workload
credential files and peer settings in the
[Execution manifest section](../internal/app/config/manifest/execution.go).
The receiving roles must admit the assigned workload to the namespace.

## Register an A2A Agent Card

Deployment approval lives in `gateway.a2a_card_targets`, keyed first by
namespace and then by upstream ID. Set `card_url` and `approved_endpoints`
for each target. A target grants permission to register; it does not
register an upstream or mount a route. Use HTTPS for the card and approved
endpoints. Include the card server's issuing CA in `gateway.upstream_ca`;
Gateway verifies the certificate and hostname and does not use the
environment's HTTP proxy for card discovery. Use trusted DNS and restrict
outbound traffic to approved destinations.

Call `RegisterA2ACard` through the Gateway SDK or gRPC API in the target
namespace, using the approved upstream ID. The receipt reports the selected
endpoint and its committed streaming and push flags. It does not confirm a
mounted route, an invocation grant, or a working agent.

## Secure split roles

Configure the public gRPC addresses and TLS key pairs in the
[manifest listeners](../internal/app/config/manifest/manifest.go).
Gateway's public MCP and A2A routes use a separate TLS listener in
[`gateway.http`](../internal/app/config/manifest/gateway.go).
Execution's `control_address` advertises where sandbox programs reach its
gRPC callbacks; it does not open a listener.

1. Issue certificates for the names peers will dial. Configure the receiving
   listener's certificate and key, and supply the issuing CA to callers in
   their peer settings.
2. When Access runs separately, configure its dedicated decision listeners
   and enrolled role certificates using the
   [Access manifest section](../internal/app/config/manifest/access.go).
   Check that the same authority ID is pinned on both sides. Configure
   workload authentication, namespace admission, and delegation separately
   from peer TLS.
3. Start the receiving services, then the callers. Verify an authenticated
   operation across each configured boundary before routing traffic.

## Connect Workspace to OpenSandbox

Enable HTTPS on the lifecycle endpoint and on the command endpoints
OpenSandbox advertises. From the Workspace host or container, verify that it
can reach both and trust their issuers. Set the origin and trust inputs in
the [Workspace manifest section](../internal/app/config/manifest/workspace.go).
Before routing production traffic, create an environment, run a command,
and delete the environment. If you need to confirm an actual sandbox stopped, use
its ID to check the container or pod in the provider; an accepted delete
request does not establish process exit.

Approved commands normally read their output through stream closure. Set
`workspace.provider.approved_command_output_complete_on_exit` to `true` only
after verifying that every execd endpoint the provider can advertise sends
all foreground stdout and stderr before its native JSON completion event
with an explicit zero exit code. For example, the
[reviewed OpenSandbox revision](https://github.com/alibaba/OpenSandbox/blob/8408f65fbee36f6ffc04f04569ecb8cb3164983f/components/execd/pkg/runtime/command.go#L333-L348)
joins both output readers before reporting successful foreground completion;
keep legacy SSE compatibility disabled. Verify the deployed execd image and
repeat the check before an upgrade or mixed-version rollout. The option
does not change ordinary Workspace commands or skip sandbox deletion.

Workspace binds its database to the exact configured provider origin. Keep
the origin unchanged when rotating trust or credentials, and ensure the new
credential can still access the same sandboxes. Do not repoint DNS or a proxy
at that origin to a different provider deployment: the origin is a configured
address, not a provider-issued deployment ID.

Before upgrading a kind-only installation, stop all old Workspace writers;
this is not a rolling upgrade. An empty database can be pinned at startup.
`workspace-provider-unpinned` means a database has bindings but no recorded
origin; startup cannot establish their ownership. Preserve the original
database and reconcile its sandboxes against the original provider before
cutover. Use a separate database for the new deployment, also required when
startup reports `workspace-provider-mismatch`. Do not edit the provider pin
to make an origin change pass. After a pin is written, older binaries that
check only the provider kind cannot reopen the database; plan rollback
before upgrade.

## Replace a SQLite writer

Route each namespace consistently to the same state for each role, including
publishers, subscribers, workers, and callbacks. Do not round-robin requests
for the same namespace across independent SQLite stores.

Use a local filesystem with working SQLite locking, and give each role a
dedicated state directory. On Unix, that directory must be owned by the
service account and have mode `0700`; on Windows, restrict its ACL to the
service account, SYSTEM, and local administrators. Protect the directory
and its parents from replacement. Keep the database and its WAL together.

Manifest startup takes an exclusive local guard on each SQLite state
directory for the lifetime of the process. `config check` does not take
that guard and can pass while another writer is running. Do not bypass the
guard or treat it as fencing across hosts.
On Windows, leave the guard's `.agent-board-writer.lock` file in place.

To replace a writer, withdraw traffic and confirm the old process has
stopped. Verify the node and volume identity and start the replacement with
the manifest pointing to the same state directories. A wrong path for a
non-Access database can start with empty state: verify expected data and
authenticate through the deployment before routing traffic. Do not detach,
move, or restore the volume while the old writer can still reach it.
This layout does not provide active/active service or automatic failover.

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
