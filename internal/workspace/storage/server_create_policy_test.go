package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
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
			tx, _, _, err := first.beginPolicyWrite(ctx, "west")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()

			// A namespace with no policy must not serialize a different
			// namespace, even while its first gate row is uncommitted.
			editor := identity.Actor{Namespace: "east", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
			const image = "test:image"
			cfg := workspace.Config{DefaultImage: image, AllowedImages: []string{image}, DefaultTTL: time.Minute, MaxTTL: time.Minute}
			svc, err := workspace.NewPolicyService(second, nil, workspace.CreatePolicyLimits{
				ApprovedImages: []string{image}, MaxTTL: 2 * time.Minute, ApprovedCommandMaxTTL: time.Minute,
			}, func(context.Context, identity.Actor) (bool, error) { return true, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer svc.StopObservers()
			var zero int64
			req := workspace.SetCreatePolicyRequest{RequestID: "init", ExpectedRevision: &zero, Policy: cfg}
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

func testManagedCreatePolicyCommittedGate(t *testing.T, ctx context.Context, first, second *PolicyServerStore, svc *workspace.PolicyService, editor identity.Actor, cfg workspace.Config) {
	t.Helper()
	tx, q, _, err := first.beginPolicyWrite(ctx, editor.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	pidQuery := `SELECT pg_backend_pid()`
	waitQuery := `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
		WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))`
	if first.mysql != nil {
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
		_, err := svc.SetCreatePolicy(ctx, editor, workspace.SetCreatePolicyRequest{RequestID: "west-contender", ExpectedRevision: &one, Policy: cfg})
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
	if _, err := svc.SetCreatePolicy(ctx, east, workspace.SetCreatePolicyRequest{RequestID: "east-edit", ExpectedRevision: &one, Policy: cfg}); err != nil {
		t.Fatalf("unrelated namespace could not edit while west was contended: %v", err)
	}
	winner := cfg
	winner.DefaultTTL, winner.MaxTTL = 2*time.Minute, 2*time.Minute
	data, err := json.Marshal(winner)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.writePolicyReceipt(ctx, editor, "holder", 1, 2, data); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, workspace.ErrCreatePolicyRevision) {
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

func TestManagedCreatePolicyMySQLRefusesWrongEngine(t *testing.T) {
	dsn := dbtest.DSN(t, "mysql")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	published, err := OpenServerStoreWithCreatePolicy(ctx, "mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = published.Close() }()
	if version, err := published.mysql.ReadPolicyFormat(ctx); err != nil || version != 1 {
		t.Fatalf("fresh store did not publish version 1: %d, %v", version, err)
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

	got, err := OpenServerStoreWithCreatePolicy(ctx, "mysql", dsn)
	if got != nil {
		_ = got.Close()
	}
	if !errors.Is(err, errMySQLCreatePolicyEngine) {
		t.Fatalf("nontransactional receipt table was not refused: %v", err)
	}
	after := openWorkspaceFixture(t, ctx, "mysql", dsn)
	defer func() { _ = after.Close() }()
	if version, err := readServerPolicyVersion(ctx, after, "mysql"); err != nil || version != 1 {
		t.Fatalf("refusing reopen changed the published marker: %d, %v", version, err)
	}
	var definition string
	if err := after.QueryRowContext(ctx, receiptDDL).Scan(&name, &definition); err != nil || definition != before {
		t.Fatalf("refusing reopen changed the receipt table definition: %v", err)
	}
}
