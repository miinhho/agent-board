package storage

import (
	"context"
	"database/sql"
	"errors"
	"github.com/miinhho/agent-board/internal/execution"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

type installedOpen func(context.Context) (*WorkloadAssignmentStore, error)

func installedServerFixture(t *testing.T, driver string) (string, installedOpen) {
	t.Helper()
	dsn := dbtest.DSN(t, driver)
	return dsn, func(ctx context.Context) (*WorkloadAssignmentStore, error) {
		// Exercise the storage boundary over the existing disposable databases.
		// Installed app tests cover the TLS-only connector that opens this pool.
		db, err := serverdb.Open(ctx, driver, dsn)
		if err != nil {
			return nil, err
		}
		return openInstalledServer(ctx, driver, db)
	}
}

func TestInstalledServer(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			t.Run("format_race", func(t *testing.T) { testInstalledServerFormatRace(t, driver) })
			t.Run("refuses_legacy", func(t *testing.T) { testInstalledServerRefusesLegacy(t, driver) })
			t.Run("refuses_unknown", func(t *testing.T) { testInstalledServerRefusesUnknown(t, driver) })
			t.Run("refuses_mixed_markers", func(t *testing.T) { testInstalledServerRefusesMixedMarkers(t, driver) })
			t.Run("refuses_missing_pin", func(t *testing.T) { testInstalledServerMissingPin(t, driver) })
			t.Run("locked_occurrence_prefix", func(t *testing.T) { testInstalledLockedOccurrencePrefix(t, driver) })
			if driver == "mysql" {
				const capacity = `CREATE TABLE execution_capacity (id INTEGER PRIMARY KEY CHECK (id = 1)) ENGINE=`
				t.Run("interrupt_before_phase", func(t *testing.T) { testInstalledMySQLInterruptedDDL(t, false) })
				t.Run("interrupt_partial_ddl", func(t *testing.T) {
					testInstalledMySQLInterruptedDDL(t, false, capacity+"InnoDB")
				})
				t.Run("refuse_nontransactional_ddl", func(t *testing.T) {
					testInstalledMySQLInterruptedDDL(t, true, capacity+"MyISAM")
				})
				t.Run("refuse_populated_partial_ddl", func(t *testing.T) {
					testInstalledMySQLInterruptedDDL(t, true, capacity+"InnoDB", `INSERT INTO execution_capacity (id) VALUES (1)`)
				})
			}
		})
	}
}

func testInstalledLockedOccurrencePrefix(t *testing.T, driver string) {
	_, open := installedServerFixture(t, driver)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	connect := func() *WorkloadAssignmentStore {
		store, err := open(ctx)
		check(t, err)
		t.Cleanup(storeCleanup(t, store))
		return store
	}
	holder, worker := connect(), connect()
	now := time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)
	holder.now, worker.now = func() time.Time { return now }, func() time.Time { return now }
	service, assignments := installedServices(t, holder, execution.Config{}, nil)
	setInstalledTestAssignment(t, assignments, "seed", "worker-a", 0)

	req := spec()
	req.Schedule = execution.Schedule{Kind: execution.ScheduleRecurring, At: now.Add(time.Second), Every: time.Minute}
	var prefix [32]execution.Task
	for i := range prefix {
		prefix[i] = makeTask(t, service, "prefix-"+strconv.Itoa(i), req)
	}
	req.Schedule.At = req.Schedule.At.Add(time.Microsecond)
	last := makeTask(t, service, "last", req)
	now = req.Schedule.At

	tx, err := holder.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = tx.Rollback() }()
	for _, task := range prefix {
		lockServerRow(t, holder.sqlStore, tx, "execution_tasks", task.ID)
	}
	wake, err := worker.DiscoverDispatch(ctx, 1, true, execution.WakeBackoff{})
	check(t, err)
	if !wake.Schedule.Equal(now) {
		t.Fatalf("lock-aware discovery did not expose the 33rd Task: %+v", wake)
	}
	check(t, worker.ScheduleOccurrences(ctx, nil, time.Time{}))
	runs, err := worker.ListRuns(ctx, testOwner, last.ID)
	check(t, err)
	if len(runs) != 1 || !runs[0].ReadyAt.Equal(now) {
		t.Fatalf("locked prefix starved the 33rd Task: %+v", runs)
	}
}

func testInstalledServerFormatRace(t *testing.T, driver string) {
	dsn, open := installedServerFixture(t, driver)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	q := installedTestCatalog(t, driver, dsn)
	// Hold the existing Execution lock independently. Both openers must
	// queue on this database lock before either can publish a marker.
	waitFor, release := holdTestExecutionSchemaLock(t, ctx, q)
	installedResult, legacyResult := make(chan error, 1), make(chan error, 1)
	go func() {
		s, err := open(ctx)
		if s != nil {
			err = s.Close()
		}
		installedResult <- err
	}()
	go func() {
		s, err := OpenServerStore(ctx, driver, dsn)
		if s != nil {
			err = s.Close()
		}
		legacyResult <- err
	}()
	waitFor(2)
	if before := installedTestRelations(t, q); len(before) != 0 {
		t.Fatalf("schema published before lock release: %v", before)
	}
	release()
	installedErr, legacyErr := <-installedResult, <-legacyResult
	if (installedErr == nil) == (legacyErr == nil) {
		t.Fatalf("expected exactly one owner, installed=%v, legacy=%v", installedErr, legacyErr)
	}
	before := installedTestRelations(t, q)
	if installedErr != nil {
		wantError(t, installedErr, schemainit.ErrIncompatible)
		s, err := open(ctx)
		if s != nil {
			_ = s.Close()
			t.Fatal("installed opener returned a store for the legacy winner")
		}
		wantError(t, err, schemainit.ErrIncompatible)
	} else {
		wantError(t, legacyErr, schemainit.ErrIncompatible)
		s, err := OpenServerStore(ctx, driver, dsn)
		if s != nil {
			_ = s.Close()
			t.Fatal("legacy opener returned a store for the installed winner")
		}
		wantError(t, err, schemainit.ErrIncompatible)
	}
	if after := installedTestRelations(t, q); !maps.Equal(after, before) {
		t.Fatalf("refusal changed winning schema: before=%v after=%v", before, after)
	}
}

func holdTestExecutionSchemaLock(t *testing.T, ctx context.Context, q queries) (waitFor func(int), release func()) {
	t.Helper()
	var waiting string
	if q.driver == "mysql" {
		conn, err := q.conn.(*sql.DB).Conn(ctx)
		check(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		const key = `SHA2(CONCAT('agent-board.schema:execution:', IF(@@lower_case_table_names = 0, DATABASE(), LOWER(DATABASE()))), 256)`
		var acquired bool
		check(t, conn.QueryRowContext(ctx, `SELECT GET_LOCK(`+key+`, 0)`).Scan(&acquired))
		if !acquired {
			t.Fatal("could not hold the existing MySQL Execution schema lock")
		}
		waiting = `SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_TYPE = 'USER LEVEL LOCK' AND LOCK_STATUS = 'PENDING' AND OBJECT_NAME = ` + key
		release = func() {
			var unlocked bool
			check(t, conn.QueryRowContext(ctx, `SELECT RELEASE_LOCK(`+key+`)`).Scan(&unlocked))
			if !unlocked {
				t.Fatal("could not release the MySQL Execution schema lock")
			}
			check(t, conn.Close())
		}
	} else {
		tx, err := q.conn.(*sql.DB).BeginTx(ctx, nil)
		check(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		_, err = tx.ExecContext(ctx, postgresInitLock)
		check(t, err)
		waiting = `SELECT COUNT(*) FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`
		release = func() { check(t, tx.Commit()) }
	}
	return func(want int) {
		for {
			var blocked int
			check(t, q.QueryRowContext(ctx, waiting).Scan(&blocked))
			if blocked == want {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("observed %d waiters, expected %d", blocked, want)
			case <-time.After(5 * time.Millisecond):
			}
		}
	}, release
}

func testInstalledServerRefusesLegacy(t *testing.T, driver string) {
	dsn, open := installedServerFixture(t, driver)
	ctx := t.Context()
	old, err := OpenServerStore(ctx, driver, dsn)
	check(t, err)
	t.Cleanup(func() { check(t, old.Close()) })
	q := old.(*sqlStore).queries
	before := installedTestRelations(t, q)
	assertInstalledServerRefused(t, open)
	if after := installedTestRelations(t, q); !maps.Equal(after, before) {
		t.Fatalf("refusal modified legacy schema: before=%v after=%v", before, after)
	}

}

func testInstalledServerRefusesUnknown(t *testing.T, driver string) {
	dsn, open := installedServerFixture(t, driver)
	q := installedTestCatalog(t, driver, dsn)
	ctx := t.Context()
	// Not an Execution-prefixed object: the legacy role inspector originally
	// ignored this and could publish a marker into an unrelated database.
	_, err := q.ExecContext(ctx, `CREATE VIEW other_store AS SELECT 1 AS value`)
	check(t, err)
	assertInstalledServerRefused(t, open)
	if relation := installedTestRelations(t, q); len(relation) != 1 || relation["other_store"] == "" {
		t.Fatalf("refusal changed unrelated database: %v", relation)
	}
}

func testInstalledServerRefusesMixedMarkers(t *testing.T, driver string) {
	dsn, open := installedServerFixture(t, driver)
	ctx := t.Context()
	installed, err := open(ctx)
	check(t, err)
	t.Cleanup(storeCleanup(t, installed))
	q := installed.queries
	// Neither marker may silently take precedence in a mixed schema.
	_, err = q.ExecContext(ctx, `CREATE TABLE execution_schema_namespace_v1 (version INTEGER NOT NULL)`)
	check(t, err)
	before := installedTestRelations(t, q)
	assertInstalledServerRefused(t, open)
	legacy, err := OpenServerStore(ctx, driver, dsn)
	if legacy != nil {
		_ = legacy.Close()
		t.Fatal("legacy opener adopted a mixed-marker schema")
	}
	wantError(t, err, schemainit.ErrIncompatible)
	if after := installedTestRelations(t, q); !maps.Equal(after, before) {
		t.Fatalf("refusal changed a mixed schema: before=%v after=%v", before, after)
	}
}

func testInstalledServerMissingPin(t *testing.T, driver string) {
	dsn, open := installedServerFixture(t, driver)
	ctx := t.Context()
	store, err := open(ctx)
	check(t, err)
	t.Cleanup(storeCleanup(t, store))
	s, assignments := installedServices(t, store, execution.Config{}, nil)
	setInstalledTestAssignment(t, assignments, "seed", "worker-a", 0)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "pinned", nil)
	q := installedTestCatalog(t, driver, dsn)
	_, err = q.ExecContext(ctx, `DELETE FROM execution_run_workloads WHERE run_id = ?`, q.value(run.ID))
	check(t, err)
	check(t, store.Close())
	assertInstalledServerRefused(t, open)
	var pins int
	check(t, q.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_run_workloads`).Scan(&pins))
	if pins != 0 {
		t.Fatal("reopen silently repaired the missing pin")
	}
}

func testInstalledMySQLInterruptedDDL(t *testing.T, refuse bool, statements ...string) {
	dsn, open := installedServerFixture(t, "mysql")
	q := installedTestCatalog(t, "mysql", dsn)
	ctx := t.Context()
	interrupted := errors.New("interrupted before publishing ready")
	err := schemainit.InitInstalledServer(ctx, q.conn.(*sql.DB), "mysql", "execution", "execution_installed", "", nil, func(conn schemainit.Conn) error {
		if len(statements) == 0 {
			return interrupted
		}
		if _, err := conn.ExecContext(ctx, `CREATE TABLE execution_installed_format (
			id INTEGER PRIMARY KEY CHECK (id = 1), phase VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL CHECK (phase = 'ready')) ENGINE=InnoDB`); err != nil {
			return err
		}
		for _, stmt := range statements {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		return interrupted
	})
	wantError(t, err, interrupted)
	if refuse {
		before := installedTestRelations(t, q)
		assertInstalledServerRefused(t, open)
		if after := installedTestRelations(t, q); !maps.Equal(after, before) {
			t.Fatalf("refusal advanced interrupted initialization: before=%v after=%v", before, after)
		}
		return
	}
	store, err := open(ctx)
	check(t, err)
	defer func() { check(t, store.Close()) }()
	s, assignments := installedServices(t, store, execution.Config{}, nil)
	setInstalledTestAssignment(t, assignments, "resume", "worker-a", 0)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "manual", nil)
	if in := claimRun(t, s, run.ID); in.WorkloadID != "worker-a" {
		t.Fatalf("resumed schema could not claim installed Run: %+v", in)
	}
}

func storeCleanup(t *testing.T, store *WorkloadAssignmentStore) func() {
	return func() { check(t, store.Close()) }
}

func assertInstalledServerRefused(t *testing.T, open installedOpen) {
	t.Helper()
	store, err := open(t.Context())
	if store != nil {
		_ = store.Close()
		t.Fatal("refused target returned a writable store")
	}
	wantError(t, err, schemainit.ErrIncompatible)
}

func installedTestCatalog(t *testing.T, driver, dsn string) queries {
	t.Helper()
	db, err := serverdb.Open(t.Context(), driver, dsn)
	check(t, err)
	t.Cleanup(func() { check(t, db.Close()) })
	return queries{conn: db, driver: driver}
}

func installedTestRelations(t *testing.T, q queries) map[string]string {
	t.Helper()
	stmt := postgresExecutionCatalog
	if q.driver == "mysql" {
		stmt = mysqlExecutionCatalog
	}
	rows, err := q.QueryContext(t.Context(), stmt)
	check(t, err)
	defer func() { _ = rows.Close() }()
	out := make(map[string]string)
	for rows.Next() {
		var name, kind string
		check(t, rows.Scan(&name, &kind))
		out[name] = kind
	}
	check(t, rows.Err())
	return out
}
