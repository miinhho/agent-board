package storage

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

func TestTransferSQLiteAuthority(t *testing.T) {
	t.Parallel()
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			restoreAccessBackup(t, engine)
		})
	}
}

func restoreAccessBackup(t *testing.T, engine string) {
	t.Helper()
	ctx, dsn := t.Context(), dbtest.DSN(t, engine)
	originalPath := filepath.Join(t.TempDir(), "access.sqlite")
	source := openStore(t, originalPath)
	pin := source.AuthorityID()
	admin := user("admin")
	stage, manager := staged(source, admin, "bootstrap", "bootstrap-credential")
	initial, err := source.Bootstrap(ctx, stage.Intent, stage, manager)
	mustOK(t, err)
	_, err = source.CreateNamespace(ctx, manager, "Create", "red")
	mustOK(t, err)
	// Distinct byte identities must not fold case or Unicode normalization
	// with the destination server's advertised default collation.
	p, q, worker := user("É"), user("E\u0301"), identity.Principal{Kind: identity.Workload, SubjectID: "É"}
	for i, target := range []identity.Principal{p, q, worker} {
		_, err = source.CreatePrincipal(ctx, manager, []string{"create", "créate", "workload"}[i], target)
		mustOK(t, err)
	}
	conditional, err := source.SetAssignmentIfCurrent(ctx, manager, "assign", p, "red", access.Operator, access.AssignmentUnassigned)
	mustOK(t, err)
	spec := access.CredentialSpec{Label: "active \U0001F30F", ExpiresAt: time.Now().UTC().Add(time.Hour)}
	active := issue(t, source, manager, "issue", p, spec)
	revoked := issue(t, source, manager, "issue-revoked", p, access.CredentialSpec{Label: "revoked"})
	_, err = source.RevokeCredential(ctx, manager, "revoke", p, revoked.Receipt.Event.Result.Credential.ID)
	mustOK(t, err)
	before, err := source.ListAudit(ctx, manager, access.PageRequest[int64]{})
	mustOK(t, err)
	mustOK(t, source.Close())

	// Restore a checkpointed backup into a new private SQLite namespace, and
	// transfer from the restored copy rather than the original serving file.
	backup, err := os.ReadFile(originalPath)
	mustOK(t, err)
	restoredPath := filepath.Join(t.TempDir(), "restored", "access.sqlite")
	guard, err := sqlitestate.Hold(restoredPath)
	mustOK(t, err)
	mustOK(t, os.WriteFile(restoredPath, backup, 0o600))
	open := func(ctx context.Context) (*sql.DB, error) { return serverdb.Open(ctx, engine, dsn) }
	if err := transferSQLite(ctx, restoredPath, pin, engine, open); err == nil {
		t.Fatal("transfer proceeded while the source was guarded by another writer")
	}
	mustOK(t, guard.Close())
	wantError(t, transferSQLite(ctx, restoredPath, "wrong-"+pin, engine, open), access.ErrAuthorityMismatch)
	mustOK(t, transferSQLite(ctx, restoredPath, pin, engine, open))
	sourceAfter, err := os.ReadFile(restoredPath)
	mustOK(t, err)
	if !bytes.Equal(backup, sourceAfter) {
		t.Fatal("transfer changed the source backup")
	}
	wantError(t, transferSQLite(ctx, restoredPath, pin, engine, open), schemainit.ErrIncompatible)

	// Reopen against the independently pinned authority, then prove that
	// both credential acceptance and historical/replay intent survived.
	b, err := openTestServer(ctx, engine, dsn, pin)
	mustOK(t, err)
	target := useBackend(b)
	t.Cleanup(func() { _ = target.Close() })
	mustOK(t, target.CheckEnrolled(ctx))
	bootstrap, err := target.ReconcileBootstrap(ctx, stage.Intent, stage, manager)
	mustOK(t, err)
	if !reflect.DeepEqual(bootstrap, initial) {
		t.Fatalf("bootstrap identity or receipt changed after restore: %+v", bootstrap)
	}
	admitted, err := target.Admit(ctx, active.Bearer, "red")
	mustOK(t, err)
	if admitted.AuthorityID != pin || admitted.Principal != p || admitted.CredentialID != active.Receipt.Event.Result.Credential.ID || admitted.Role != access.Operator {
		t.Fatalf("active credential did not retain its exact admission: %+v", admitted)
	}
	_, err = target.GetCaller(ctx, revoked.Bearer)
	wantError(t, err, access.ErrUnauthenticated)
	after, err := target.ListAudit(ctx, manager, access.PageRequest[int64]{})
	mustOK(t, err)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("audit order, attribution or intent changed during transfer")
	}
	got, err := target.GetManagementReceipt(ctx, manager, decoded(revoked.Receipt.Event.Key))
	mustOK(t, err)
	if !reflect.DeepEqual(got, revoked.Receipt) {
		t.Fatal("historical issuance lookup no longer resolves exactly")
	}
	replay, err := target.IssueCredential(ctx, manager, active.Receipt.Event.Key.RequestID, p, decoded(spec))
	mustOK(t, err)
	if replay.Bearer != "" || !reflect.DeepEqual(replay.Receipt, active.Receipt) {
		t.Fatal("issuance replay after transfer changed receipt or exposed a bearer")
	}
	_, err = target.SetAssignment(ctx, manager, conditional.Event.Key.RequestID, p, "red", access.Operator)
	wantError(t, err, access.ErrConflict)
	compareReplay, err := target.SetAssignmentIfCurrent(ctx, manager, conditional.Event.Key.RequestID, p, "red", access.Operator, access.AssignmentUnassigned)
	mustOK(t, err)
	if !reflect.DeepEqual(compareReplay, conditional) {
		t.Fatal("conditional replay lost its original expectation")
	}
	principals, err := target.ListPrincipals(ctx, manager, "", access.PageRequest[identity.Principal]{})
	mustOK(t, err)
	want := []identity.Principal{q, admin, p, worker}
	if len(principals.Items) != len(want) || !slices.EqualFunc(principals.Items, want, func(a access.PrincipalMetadata, p identity.Principal) bool { return a.Principal == p }) {
		t.Fatalf("exact identities collapsed or changed byte order: %+v", principals.Items)
	}
	newReceipt, err := target.CreateNamespace(ctx, manager, "post-transfer", "blue")
	mustOK(t, err)
	if newReceipt.Event.Sequence <= after.Items[len(after.Items)-1].Sequence {
		t.Fatal("first post-transfer audit sequence was not greater than the preserved history")
	}
}
