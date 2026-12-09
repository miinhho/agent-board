# Choose a component database

Gateway, Workspace, Inbox and Execution each own a database. Omit `database`
from a role's configuration to keep using `<data_dir>/<role>.sqlite`, including
on upgrade. To use a server, provision a database and add `database` to that
role's existing section. These fragments select different engines for Inbox
and Execution:

```json
{
  "inbox": {
    "database": {
      "driver": "mysql",
      "dsn": "inbox:password@tcp(mysql.example:3306)/agent_inbox?tls=true"
    }
  },
  "execution": {
    "database": {
      "driver": "postgres",
      "dsn": "postgres://execution:password@pg.example:5432/agent_execution?sslmode=verify-full"
    }
  }
}
```

Use the same `database` shape under `gateway` or `workspace`. Keep the rest
of the [service configuration](../internal/app/settings.go), including
credentials and split-role addresses. Only enabled SQLite roles require
`data_dir`. Explicit `"driver": "sqlite"` also uses `data_dir`; do not supply
a DSN. A role must connect, initialize its schema, and bind any stored
Workspace provider within the database startup deadline. Errors and timeouts
stop startup rather than falling back to another store. Check database locks
and connectivity before retrying a timed-out deployment.

Provision PostgreSQL databases with `UTF8` database encoding so they can
store all valid text, including Workspace operation IDs. A role rejects
other database encodings before initializing its schema. Roles use `UTF8`
client encoding on every connection, even if the DSN selects a different
client encoding. This does not change the database encoding. To use an
existing non-UTF8 database's data, move it to a `UTF8` database before
pointing the role at it.

Use separate databases and accounts per component and shard. Grant each
account DDL rights for its schema initialization and upgrades, and read/write
access for normal operation. It does not need permission to create databases.
Restrict access to the config file, encode credentials for the driver's DSN
format, and use a trusted CA and certificate-verified TLS outside local tests.
Do not put production DSNs in command lines, logs, or issue reports.

For a server-backed role, start the binary directly, for example:

```sh
agent-board -role inbox -config /config/inbox.json -listen 127.0.0.1:8080
```

The [SQLite shard launcher](../scripts/start-shard.sh) checks a local volume
and holds a local file lock. It rejects a server-backed role because neither
check protects a remote database. Starting the role directly still uses its
database transactions, leases and fencing.

## Cutover and recovery

Changing a DSN selects different state; it does not move rows. A fresh
database starts empty. A new Inbox does not contain the subscriptions,
leases or publications from the old one, and a new Execution database cannot
resume its Runs. There is no automatic SQLite import, dual write, online
cross-engine conversion, or replication between shards.

- For a new tenant or an empty deployment, initialize the target database
  with the intended role, then check an authenticated write and read through
  its API before routing traffic.
- To replace a process without losing state, stop the old writer and point
  the replacement at the same database and Workspace provider. Keep tenant
  routing, workload identities and delegation configuration consistent. A
  remote database is not by itself a same-tenant active/active or automatic
  failover policy.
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

## Verify against disposable servers

From the repository root, with Docker Compose and Bash installed:

```sh
docker compose -f scripts/db-test.compose.yml up -d --wait
bash scripts/db-test-env.sh go test -count=1 -v \
  -run '^Test(ServerDatabaseRestartAfterLostAck|LockedPostgresDatabaseFailsRoleStartupAndAllowsRetry)$' \
  ./internal/app
docker compose -f scripts/db-test.compose.yml down -v
```

The fixtures bind MySQL 8.4 and PostgreSQL 17 to random loopback ports. The
wrapper exports `AGENT_BOARD_TEST_MYSQL_DSN` and `AGENT_BOARD_TEST_POSTGRES_DSN`
to the test process. Use it for the component storage tests as well. Tests
create a fresh database per case and drop it during cleanup. When using other
disposable servers, set those variables to administrative DSNs with create/drop
database permission. Use a URL for PostgreSQL. An unset variable skips that
engine. Never use production accounts for these tests.

The restart check withholds the first Inbox ACK until shutdown, reopens all
four roles on the same databases, and waits for the original delivery with a
new lease. It checks that Execution retains the single completed Run and that
Gateway's registration and Workspace's sandbox binding remain usable.

The locked-startup check holds Gateway's migration lock and Workspace's
provider row lock in separate PostgreSQL sessions. It checks that each role
reports a deadline error without binding its listener and starts once the lock
is released.
