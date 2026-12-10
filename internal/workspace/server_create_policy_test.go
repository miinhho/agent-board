package workspace

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestManagedCreatePolicyServerNamespaceGate(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			dsn := dbtest.DSN(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			first, err := OpenServerStoreWithCreatePolicy(ctx, driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = first.Close() }()
			second, err := OpenServerStoreWithCreatePolicy(ctx, driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = second.Close() }()
			tx, err := first.policyTransaction(ctx, "west")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()

			// A namespace with no policy must not serialize a different
			// namespace, even while its first gate row is uncommitted.
			editor := identity.Actor{Namespace: "east", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
			const image = "test:image"
			cfg := Config{DefaultImage: image, AllowedImages: []string{image}, DefaultTTL: time.Minute, MaxTTL: time.Minute}
			svc, err := NewPolicyService(second, nil, CreatePolicyLimits{
				ApprovedImages: []string{image}, MaxTTL: 2 * time.Minute, ApprovedCommandMaxTTL: time.Minute,
			}, func(context.Context, identity.Actor) (bool, error) { return true, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer svc.StopObservers()
			var zero int64
			req := SetCreatePolicyRequest{RequestID: "init", ExpectedRevision: &zero, Policy: cfg}
			if _, err := svc.SetCreatePolicy(ctx, editor, req); err != nil {
				t.Fatalf("east was blocked by west: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			editor.Namespace = "west"
			// Reusing the same request ID and principal in west must not
			// replay east's receipt or mistake the gate for a policy.
			if receipt, err := svc.SetCreatePolicy(ctx, editor, req); err != nil || receipt.Namespace != "west" || receipt.Policy.Revision != 1 {
				t.Fatalf("initialize west on an existing gate: %+v, %v", receipt, err)
			}
			t.Run("committed_gate", func(t *testing.T) {
				testManagedCreatePolicyCommittedGate(t, ctx, first, second, svc, editor, cfg)
			})
		})
	}
}

func testManagedCreatePolicyCommittedGate(t *testing.T, ctx context.Context, first, second *PolicyServerStore, svc *PolicyService, editor identity.Actor, cfg Config) {
	t.Helper()
	tx, err := first.policyTransaction(ctx, editor.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	pidQuery := `SELECT pg_backend_pid()`
	waitQuery := `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
		WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))`
	if first.dialect == mySQL {
		pidQuery = `SELECT CONNECTION_ID()`
		waitQuery = `SELECT EXISTS(SELECT 1 FROM performance_schema.data_lock_waits w JOIN performance_schema.threads t
			ON t.THREAD_ID = w.BLOCKING_THREAD_ID WHERE t.PROCESSLIST_ID = ?)`
	}
	var blocker int64
	if err := tx.QueryRowContext(ctx, pidQuery).Scan(&blocker); err != nil {
		t.Fatal(err)
	}
	one := int64(1)
	done := make(chan error, 1)
	go func() {
		_, err := svc.SetCreatePolicy(ctx, editor, SetCreatePolicyRequest{RequestID: "west-contender", ExpectedRevision: &one, Policy: cfg})
		done <- err
	}()
	// The holder has not updated the row yet. On PostgreSQL a gate that
	// skips FOR UPDATE would let this contender finish instead of waiting.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		if err := second.db.QueryRowContext(ctx, waitQuery, blocker).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("west contender completed before the gate released: %v", err)
		case <-ctx.Done():
			t.Fatal("server did not observe the west contender waiting")
		case <-tick.C:
		}
	}
	east := editor
	east.Namespace = "east"
	if _, err := svc.SetCreatePolicy(ctx, east, SetCreatePolicyRequest{RequestID: "east-edit", ExpectedRevision: &one, Policy: cfg}); err != nil {
		t.Fatalf("unrelated namespace could not edit while west was contended: %v", err)
	}
	winner := cfg
	winner.DefaultTTL, winner.MaxTTL = 2*time.Minute, 2*time.Minute
	data, err := json.Marshal(winner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, first.queries.update, 2, data, []byte(editor.Namespace)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrCreatePolicyRevision) {
			t.Fatalf("contender did not recheck the winning revision: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("west contender did not finish after the gate released")
	}
	got, err := svc.GetCreatePolicy(ctx, editor)
	if err != nil || got.Revision != 2 || got.DefaultTTL != winner.DefaultTTL {
		t.Fatalf("contender overwrote the winning policy: %+v, %v", got, err)
	}
}

func TestManagedCreatePolicyMySQLResumesDDL(t *testing.T) {
	dsn := dbtest.DSN(t, "mysql")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	legacy, err := OpenServerStore(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = legacy.Close() }()
	owner := identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	record := Record{ID: "existing", Owner: owner, Request: CreateRequest{OperationID: "legacy"}, Image: "test:image"}
	if won, err := legacy.Reserve(ctx, record); err != nil || !won {
		t.Fatalf("reserve legacy operation: won=%t, %v", won, err)
	}
	expires := time.Now().UTC().Add(time.Minute)
	if _, err := legacy.Bind(ctx, record.ID, Runtime{ID: "provider-binding", ExpiresAt: expires}); err != nil {
		t.Fatal(err)
	}
	// Simulate a process lost after the first managed table committed, but
	// before the remaining tables and completion row were published.
	ddl := serverCreatePolicyDDL(mySQL)
	for _, stmt := range ddl[:2] {
		if _, err := legacy.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	var v int
	if err := legacy.db.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&v); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("partial DDL already marked complete: %v", err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	managed, err := OpenServerStoreWithCreatePolicy(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = managed.Close() }()
	bindings, _, err := managed.ListWorkspaces(ctx, owner, "", 1)
	if err != nil || len(bindings) != 1 || bindings[0].ID != record.ID || !bindings[0].RecordedExpiresAt.Equal(expires) {
		t.Fatalf("resumed upgrade lost the legacy binding: %+v, %v", bindings, err)
	}
	const image = "test:image"
	cfg := Config{DefaultImage: image, AllowedImages: []string{image}, DefaultTTL: time.Minute, MaxTTL: time.Minute}
	if receipt, err := managed.writeCreatePolicy(ctx, owner, "init", 0, cfg, Config.Validate); err != nil || receipt.Policy.Revision != 1 {
		t.Fatalf("resumed schema could not atomically save policy and receipt: %+v, %v", receipt, err)
	}
	if err := managed.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenServerStoreWithCreatePolicy(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if receipt, err := reopened.writeCreatePolicy(ctx, owner, "init", 0, cfg, Config.Validate); err != nil || receipt.Policy.Revision != 1 {
		t.Fatalf("completion did not preserve the exact receipt on reopen: %+v, %v", receipt, err)
	}
}

func TestManagedCreatePolicyMySQLRefusesWrongEngine(t *testing.T) {
	dsn := dbtest.DSN(t, "mysql")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	legacy, err := OpenServerStore(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = legacy.Close() }()
	ddl := serverCreatePolicyDDL(mySQL)
	// Match the required receipt columns and key, but provide a table whose
	// writes would survive rollback of the surrounding policy transaction.
	if _, err := legacy.db.ExecContext(ctx, strings.Replace(ddl[2], "ENGINE=InnoDB", "ENGINE=MyISAM", 1)); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	assertRefused := func(stage string) {
		t.Helper()
		got, err := OpenServerStoreWithCreatePolicy(ctx, "mysql", dsn)
		if got != nil {
			_ = got.Close()
		}
		if !errors.Is(err, errMySQLCreatePolicyEngine) {
			t.Fatalf("%s: wrong-engine receipt table was not refused: %v", stage, err)
		}
	}
	assertRefused("incomplete upgrade")
	inspection, err := OpenServerStore(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inspection.Close() }()
	var version int
	if err := inspection.db.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&version); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong-engine upgrade published a version: %d, %v", version, err)
	}
	if _, err := inspection.db.ExecContext(ctx, `ALTER TABLE workspace_create_policy_receipts ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	if err := inspection.Close(); err != nil {
		t.Fatal(err)
	}

	published, err := OpenServerStoreWithCreatePolicy(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = published.Close() }()
	if err := published.db.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&version); err != nil || version != 1 {
		t.Fatalf("the repaired upgrade did not publish version 1: %d, %v", version, err)
	}
	if _, err := published.db.ExecContext(ctx, `ALTER TABLE workspace_create_policy_receipts ENGINE=MyISAM`); err != nil {
		t.Fatal(err)
	}
	const receiptDDL = `SHOW CREATE TABLE workspace_create_policy_receipts`
	var name, before string
	if err := published.db.QueryRowContext(ctx, receiptDDL).Scan(&name, &before); err != nil || !strings.Contains(before, "ENGINE=MyISAM") {
		t.Fatalf("fixture did not install a nontransactional receipt table: %v", err)
	}
	if err := published.Close(); err != nil {
		t.Fatal(err)
	}

	assertRefused("published version")
	after, err := OpenServerStore(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = after.Close() }()
	if err := after.db.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&version); err != nil || version != 1 {
		t.Fatalf("refusing reopen changed the published marker: %d, %v", version, err)
	}
	var definition string
	if err := after.db.QueryRowContext(ctx, receiptDDL).Scan(&name, &definition); err != nil || definition != before {
		t.Fatalf("refusing reopen changed the receipt table definition: %v", err)
	}
}

func TestManagedCreatePolicyPostgresUpgradeRollsBack(t *testing.T) {
	dsn := dbtest.DSN(t, "postgres")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	legacy, err := OpenServerStore(ctx, "postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.db.ExecContext(ctx, `CREATE TABLE workspace_create_inputs (unowned INTEGER NOT NULL)`); err != nil {
		_ = legacy.Close()
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	if unexpected, err := OpenServerStoreWithCreatePolicy(ctx, "postgres", dsn); err == nil {
		_ = unexpected.Close()
		t.Fatal("adopted an unversioned table")
	}
	legacy, err = OpenServerStore(ctx, "postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = legacy.Close() }()
	var managedTables int
	if err := legacy.db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()
		AND table_name IN ('workspace_create_policy_format', 'workspace_create_policies', 'workspace_create_policy_receipts')`).Scan(&managedTables); err != nil || managedTables != 0 {
		t.Fatalf("failed upgrade published %d managed tables: %v", managedTables, err)
	}
	if _, err := legacy.db.ExecContext(ctx, `DROP TABLE workspace_create_inputs`); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	managed, err := OpenServerStoreWithCreatePolicy(ctx, "postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = managed.Close() }()
	actor := identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	const image = "test:image"
	cfg := Config{DefaultImage: image, AllowedImages: []string{image}, DefaultTTL: time.Minute, MaxTTL: time.Minute}
	if receipt, err := managed.writeCreatePolicy(ctx, actor, "init", 0, cfg, Config.Validate); err != nil || receipt.Policy.Revision != 1 {
		t.Fatalf("repaired schema could not save policy: %+v, %v", receipt, err)
	}
}
