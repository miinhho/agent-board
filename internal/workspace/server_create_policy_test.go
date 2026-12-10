package workspace

import (
	"context"
	"database/sql"
	"errors"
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
				ApprovedImages: []string{image}, MaxTTL: time.Minute, ApprovedCommandMaxTTL: time.Minute,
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
		})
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
