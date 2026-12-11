# Choose a component database

Each role, including Access, has its own `database` section in the
[deployment manifest](operation.md#start-from-a-deployment-manifest).
Choose one of the engines in the
[database manifest definition](../internal/app/config/manifest/database.go):

- **SQLite:** set `driver` to `sqlite` and give each role a separate local
  `data_dir`. The database lives at `<data_dir>/<role>.sqlite`. See
  [SQLite writer replacement](operation.md#replace-a-sqlite-writer) for
  state directory ownership, locking, and cutover.
- **MySQL or PostgreSQL:** select `mysql` or `postgres` and supply an explicit
  server target, trusted CA, and destination-bound password file. If the
  database requires mutual TLS, supply the client certificate and its
  destination-bound private-key file together. Bind each credential to the
  role, database, user, and TLS destination that will use it. Do not put a
  DSN or password in the manifest.

Use separate databases and accounts per role. Provision a fresh database for
a first install. Give the role account DDL rights to initialize its schema
and read/write access for normal operation; it does not need permission to
create databases. Require SCRAM over TLS on PostgreSQL and omit `HOME` and
PostgreSQL connection environment variables from the service process.
Configure the MySQL account to require a password and your chosen client
certificate policy.

Startup errors and timeouts do not fall back to another store. Check database
locks and connectivity before retrying a timed-out deployment.

Provision PostgreSQL databases with `UTF8` database encoding so they can
store all valid text, including Workspace operation IDs. A role rejects
other database encodings before initializing its schema. Roles use `UTF8`
client encoding on every connection. This does not change the database
encoding. To use data from a non-UTF8 database, move it to a `UTF8` database
before pointing the role at it.

## Changing storage and recovering state

Startup refuses incompatible schemas without adopting their data. The
offline configuration check does not open a database and cannot establish
that its schema is usable.

Changing the manifest's database target selects different state; it does not
move rows. A fresh Inbox database does not contain the subscriptions, leases,
or publications from the old one, and a new Execution database cannot resume
its Runs. There is no automatic SQLite import, dual write, online cross-engine
conversion, or replication between independent databases.

- For an empty deployment, start with the freshly provisioned database,
  then check an authenticated write and read through the role's API before
  routing traffic.
- To replace a process without losing state, stop the old writer and point
  the replacement at the same compatible database and Workspace provider.
  Keep namespace routing, workload identities, and delegation configuration
  consistent. A remote database does not by itself provide active/active
  operation for a namespace or automatic failover.
- Before changing storage, quiesce producers and workers, allow in-flight
  work to finish, and take restorable backups of all affected components.
  Use the engine's backup/restore tools for a same-engine move. Rehearse
  restore and restart with representative subscriptions, Runs and permissions.
  Do not switch a populated deployment across engines without an independently
  validated data transfer.
- To roll back before the new target accepts writes, stop the replacement and
  restore the previous configuration. After it accepts writes, switching the
  config back forks the history; reconcile or restore the affected state
  before reopening traffic.

### Transfer an Access authority to a server database

Stop the SQLite Access process and take a restorable backup. Restore that
backup to an isolated location and run the transfer against the restored
SQLite database and a fresh, dedicated MySQL or PostgreSQL database. Select
the destination in the [deployment manifest](operation.md#start-from-a-deployment-manifest)
with the existing `access.authority_id`. Do not open the destination to
traffic before verification.

```sh
agent-board access transfer --source /restore/access.sqlite --manifest /etc/agent-board/input/deployment.json
```

Start Access from that manifest. Verify the authority ID, an existing active
credential, a previously revoked credential, audit history, and replay of a
known management request. Stop and restart Access against the same database and
repeat those checks before switching clients. Transfer refuses a populated
destination; it does not merge authorities or synchronize future writes.
Retain the source backup. Do not restart the old writer after switching traffic
unless you have reconciled writes accepted by the destination.

## Rehearse recovery

For a disposable recovery rehearsal, see
[Database recovery](verification.md#database-recovery).
