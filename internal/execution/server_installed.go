package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

const installedServerMarker = "execution_installed_schema_namespace_v1"
const installedServerPhase = "execution_installed_format"

// MySQL initializes these tables in order. A prefix can be left by an
// interrupted installation, but nothing may write data before publication.
var installedServerTables = [...]string{
	installedServerMarker,
	installedServerPhase,
	"execution_capacity",
	"execution_tasks",
	"execution_runs",
	"execution_attempts",
	"execution_waits",
	"execution_receipts",
	"execution_command_stops",
	"execution_workload_assignment_namespaces",
	"execution_assignment_workload_owners",
	"execution_workload_assignments",
	"execution_workload_assignment_receipts",
	"execution_task_inbox_consumers",
	"execution_workload_assignment_format",
	"execution_run_workloads",
	"execution_command_stop_dispatch",
}

// OpenInstalledServer opens only a pristine or installed Execution database.
// The returned store owns its pool; no workers are started.
func OpenInstalledServer(ctx context.Context, connector serverdb.Connector) (*WorkloadAssignmentStore, error) {
	driver := connector.Driver()
	if driver != "mysql" && driver != "postgres" {
		return nil, ErrInvalid
	}
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	return openInstalledServer(ctx, driver, db)
}

func openInstalledServer(ctx context.Context, driver string, db *sql.DB) (*WorkloadAssignmentStore, error) {
	var ready bool
	err := schemainit.InitInstalledServer(ctx, db, driver, "execution", "execution_installed", postgresInitLock,
		func(conn schemainit.Conn, current bool) error {
			q := queries{conn: conn, driver: driver}
			var err error
			ready, err = admitInstalledServer(ctx, q, current)
			return err
		}, func(conn schemainit.Conn) error {
			if ready {
				return nil
			}
			return initializeInstalledServer(ctx, queries{conn: conn, driver: driver})
		})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open installed Execution: %w", err), db.Close())
	}
	return &WorkloadAssignmentStore{store: &sqlStore{queries: queries{conn: db, driver: driver}, db: db, installed: true}}, nil
}

func installedSchemaError(msg string) error {
	return fmt.Errorf("%s: %w", msg, schemainit.ErrIncompatible)
}

func admitInstalledServer(ctx context.Context, q queries, current bool) (bool, error) {
	tables, err := installedTablePrefix(ctx, q)
	if err != nil || !current {
		return false, err
	}
	if q.driver == "mysql" {
		if err := verifyMySQLInstalledTables(ctx, q, tables); err != nil {
			return false, err
		}
	} else if err := verifyPostgresInstalledLayout(ctx, q, tables); err != nil {
		return false, err
	}
	if err := requireEmptyInstalledTables(ctx, q, installedServerTables[:1]); err != nil {
		return false, err
	}
	var ready bool
	if tables > 1 {
		ready, err = installedServerReady(ctx, q)
		if err != nil {
			return false, err
		}
	}
	if q.driver == "mysql" {
		if err := verifyMySQLInstalledRuntimeIndexes(ctx, q, tables, ready); err != nil {
			return false, err
		}
	}
	if !ready && q.driver == "mysql" {
		if tables == 1 {
			return false, nil // Interrupted before creating the phase table.
		}
		return false, requireEmptyInstalledTables(ctx, q, installedServerTables[2:tables])
	}
	if !ready || tables != len(installedServerTables) {
		return false, installedSchemaError("incomplete ready Execution schema")
	}
	return true, verifyInstalledServerData(ctx, q)
}

func installedServerReady(ctx context.Context, q queries) (bool, error) {
	var exists, ready bool
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*) <> 0, COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 AND phase = 'ready' THEN 1 END) = 1 FROM execution_installed_format`).Scan(&exists, &ready); err != nil {
		return false, err
	}
	if exists && !ready {
		return false, installedSchemaError("unrecognized installed Execution phase")
	}
	return ready, nil
}

func requireEmptyInstalledTables(ctx context.Context, q queries, tables []string) error {
	for _, name := range tables {
		var exists bool
		if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+name+`)`).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return installedSchemaError("unexpected data in " + name)
		}
	}
	return nil
}

func verifyInstalledServerData(ctx context.Context, q queries) error {
	var capacity, assignment bool
	if err := q.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 THEN 1 END) = 1 FROM execution_capacity),
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 AND version = ? THEN 1 END) = 1 FROM execution_workload_assignment_format)`,
		workloadAssignmentVersion).Scan(&capacity, &assignment); err != nil {
		return err
	}
	if !capacity || !assignment {
		return installedSchemaError("installed Execution capacity or assignment format is missing or invalid")
	}
	return verifyRunWorkloads(ctx, q)
}

func initializeInstalledServer(ctx context.Context, q queries) error {
	base, assignment := postgresSchema, postgresAssignmentSchema
	id, workload, engine, phaseCollation := "BYTEA", "BYTEA", "", ` COLLATE "C"`
	if q.driver == "mysql" {
		base, assignment = mysqlSchema, mysqlAssignmentSchema
		id, workload, engine = "VARBINARY(64)", "LONGBLOB", " ENGINE=InnoDB"
		phaseCollation = " CHARACTER SET ascii COLLATE ascii_bin"
	}
	phase := `CREATE TABLE IF NOT EXISTS execution_installed_format (
		id INTEGER PRIMARY KEY CHECK (id = 1),
		phase VARCHAR(12)` + phaseCollation + ` NOT NULL CHECK (phase = 'ready')
	)`
	// MySQL ignores inline REFERENCES clauses. Use the table-level form on both engines.
	pins := `CREATE TABLE IF NOT EXISTS execution_run_workloads (
		run_id ` + id + ` PRIMARY KEY,
		workload_id ` + workload + ` NOT NULL CHECK (octet_length(workload_id) > 0),
		FOREIGN KEY (run_id) REFERENCES execution_runs (id)
	)`
	ddl := phase + engine + ";" + base + assignment + pins + engine + ";"
	if q.driver == "postgres" {
		ddl = strings.ReplaceAll(ddl, "IF NOT EXISTS ", "")
	}
	if err := execServerSchema(ctx, q, ddl); err != nil {
		return err
	}
	if err := ensureExecutionRuntimeSchema(ctx, q); err != nil {
		return err
	}
	if q.driver == "postgres" {
		tables, err := installedTablePrefix(ctx, q)
		if err != nil {
			return err
		}
		if err := verifyPostgresInstalledLayout(ctx, q, tables); err != nil {
			return err
		}
		return publishInstalledServer(ctx, q)
	}
	if err := verifyMySQLInstalledTables(ctx, q, len(installedServerTables)); err != nil {
		return err
	}
	if err := verifyMySQLInstalledRuntimeIndexes(ctx, q, len(installedServerTables), true); err != nil {
		return err
	}
	// MySQL DDL commits one statement at a time. No ready phase or runtime
	// data can persist until all of the DDL and its validation succeed.
	tx, err := q.conn.(*sql.Conn).BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	q.conn = tx
	if err := publishInstalledServer(ctx, q); err != nil {
		return err
	}
	return tx.Commit()
}

func publishInstalledServer(ctx context.Context, q queries) error {
	if _, err := q.ExecContext(ctx, `INSERT INTO execution_capacity (id) VALUES (1)`); err != nil {
		return err
	}
	if err := recordAssignmentFormat(ctx, q); err != nil {
		return err
	}
	_, err := q.ExecContext(ctx, `INSERT INTO execution_installed_format (id, phase) VALUES (1, 'ready')`)
	return err
}
