package access

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestManagementReceiptSurvivesLostIssuanceResponse(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s := openStore(t, path)
	admin := user("admin")
	bearer, _ := enrollAdmin(t, s, admin)
	alice, other := user("alice"), user("other-admin")
	for _, p := range []identity.Principal{alice, other} {
		_, err := s.CreatePrincipal(ctx, bearer, "create-"+p.SubjectID, p)
		mustOK(t, err)
	}
	_, err := s.SetAdmin(ctx, bearer, "make-admin", other, new(true))
	mustOK(t, err)
	otherBearer := issue(t, s, bearer, "other-token", other, CredentialSpec{Label: "other"}).Bearer
	spec := CredentialSpec{Label: "lost response", ExpiresAt: time.Now().Add(time.Hour)}
	original := issue(t, s, bearer, "issue-once", alice, spec)
	_, err = s.CreateNamespace(ctx, bearer, "later-event", "red")
	mustOK(t, err)
	mustOK(t, s.Close())
	s = openStore(t, path)
	key := ReceiptKey{"issue-once", OpIssueCredential, Target{Principal: alice}}
	found, err := s.GetManagementReceipt(ctx, otherBearer, decoded(key))
	mustOK(t, err)
	if !reflect.DeepEqual(found, original.Receipt) || found.Event.Actor != admin {
		t.Fatalf("metadata did not reconcile the exact request: %+v", found)
	}
	for _, key := range []ReceiptKey{
		{"missing", OpIssueCredential, Target{Principal: alice}},
		{"issue-once", OpIssueCredential, Target{Principal: other}},
		{"issue-once", OpDisablePrincipal, Target{Principal: alice}},
	} {
		_, err := s.GetManagementReceipt(ctx, bearer, decoded(key))
		wantError(t, err, ErrNotFound)
	}
	for _, attempt := range []struct {
		bearer string
		p      identity.Principal
		spec   CredentialSpec
	}{
		{otherBearer, alice, spec},
		{bearer, other, spec},
		{bearer, alice, CredentialSpec{Label: "changed", ExpiresAt: spec.ExpiresAt}},
		{bearer, alice, CredentialSpec{Label: spec.Label, ExpiresAt: spec.ExpiresAt.Add(time.Hour)}},
	} {
		_, err := s.IssueCredential(ctx, attempt.bearer, key.RequestID, attempt.p, decoded(attempt.spec))
		wantError(t, err, ErrConflict)
	}
	_, err = s.DisablePrincipal(ctx, bearer, key.RequestID, alice)
	wantError(t, err, ErrConflict)
	replay, err := s.IssueCredential(ctx, bearer, key.RequestID, alice, decoded(spec))
	mustOK(t, err)
	if replay.Bearer != "" || !reflect.DeepEqual(replay.Receipt, found) {
		t.Fatal("issuance replay changed the result or exposed bearer material")
	}
	id := found.Event.Result.Credential.ID
	_, err = s.RevokeCredential(ctx, bearer, "revoke-orphan", alice, id)
	mustOK(t, err)
	_, err = s.GetCaller(ctx, original.Bearer)
	wantError(t, err, ErrUnauthenticated)
	detail, err := s.GetPrincipal(ctx, bearer, alice, PageRequest[string]{}, PageRequest[string]{})
	mustOK(t, err)
	if len(detail.Credentials.Items) != 1 || detail.Credentials.Items[0].ID != id || detail.Credentials.Items[0].RevokedAt.IsZero() {
		t.Fatalf("orphan revoke hit the wrong metadata: %+v", detail.Credentials)
	}
	audit, err := s.ListAudit(ctx, bearer, PageRequest[int64]{})
	mustOK(t, err)
	digest := sha256.Sum256([]byte(original.Bearer))
	metadata, err := json.Marshal([]any{found, replay, detail, audit})
	mustOK(t, err)
	for _, secret := range []string{original.Bearer, hex.EncodeToString(digest[:]), base64.StdEncoding.EncodeToString(digest[:])} {
		if bytes.Contains(metadata, []byte(secret)) {
			t.Fatal("management metadata exposed bearer or digest material")
		}
	}
	mustOK(t, s.Close())
	file, err := os.ReadFile(path)
	mustOK(t, err)
	if bytes.Contains(file, []byte(original.Bearer)) || bytes.Contains(file, []byte(bearer)) {
		t.Fatal("SQLite retained a raw bearer")
	}
}

func TestMutationRollsBackWhenAuditCannotCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t, filepath.Join(t.TempDir(), "access.sqlite"))
	admin := user("admin")
	bearer, _ := enrollAdmin(t, s, admin)
	_, err := s.CreateNamespace(ctx, bearer, "create-red", "red")
	mustOK(t, err)
	first, err := s.SetAssignment(ctx, bearer, "promote", admin, "red", Operator, nil)
	mustOK(t, err)
	_, err = s.db.ExecContext(ctx, `CREATE TRIGGER interrupt_audit BEFORE INSERT ON access_audit
WHEN NEW.request_id = 'downgrade' BEGIN SELECT RAISE(ABORT, 'interrupt audit'); END`)
	mustOK(t, err)
	_, err = s.SetAssignment(ctx, bearer, "downgrade", admin, "red", Member, nil)
	if err == nil {
		t.Fatal("mutation succeeded without its audit event")
	}
	admission, err := s.Admit(ctx, bearer, "red")
	mustOK(t, err)
	if admission.Role != Operator {
		t.Fatal("mutation committed even though its audit event failed")
	}
	key := ReceiptKey{"downgrade", OpSetAssignment, Target{Principal: admin, Namespace: "red"}}
	_, err = s.GetManagementReceipt(ctx, bearer, decoded(key))
	wantError(t, err, ErrNotFound)
	_, err = s.db.ExecContext(ctx, `DROP TRIGGER interrupt_audit`)
	mustOK(t, err)
	downgrade, err := s.SetAssignment(ctx, bearer, key.RequestID, admin, "red", Member, nil)
	mustOK(t, err)
	_, err = s.SetAssignment(ctx, bearer, first.Event.Key.RequestID, admin, "red", Member, nil)
	wantError(t, err, ErrConflict)
	replay, err := s.SetAssignment(ctx, bearer, first.Event.Key.RequestID, admin, "red", Operator, nil)
	mustOK(t, err)
	if !reflect.DeepEqual(replay, first) || replay.Event.Sequence >= downgrade.Event.Sequence {
		t.Fatalf("replay did not preserve the earlier receipt: %+v", replay)
	}
	admission, err = s.Admit(ctx, bearer, "red")
	mustOK(t, err)
	if admission.Role != Member {
		t.Fatal("historical replay changed the current role")
	}
}

func TestConcurrentRevocationCannotRemoveLastNonexpiringAdmin(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s, peer := openStore(t, path), openStore(t, path)
	admin, manager := user("admin"), user("temporary-admin")
	bearer, firstID := enrollAdmin(t, s, admin)
	second := issue(t, s, bearer, "second-durable", admin, CredentialSpec{Label: "second durable"})
	_, err := s.CreatePrincipal(ctx, bearer, "create-manager", manager)
	mustOK(t, err)
	_, err = s.SetAdmin(ctx, bearer, "grant-manager", manager, new(true))
	mustOK(t, err)
	operator := issue(t, s, bearer, "expiring-manager", manager, CredentialSpec{Label: "temporary", ExpiresAt: time.Now().Add(time.Hour)})
	_, err = s.SetAdmin(ctx, operator.Bearer, "grant-manager", manager, new(false))
	wantError(t, err, ErrConflict)
	_, err = s.DisablePrincipal(ctx, operator.Bearer, "disable-last", admin)
	wantError(t, err, ErrLastAdmin)
	_, err = s.SetAdmin(ctx, operator.Bearer, "demote-last", admin, new(false))
	wantError(t, err, ErrLastAdmin)

	type result struct {
		i   int
		err error
	}
	ids := []string{firstID, second.Receipt.Event.Result.Credential.ID}
	keys := []string{"revoke-first", "revoke-second"}
	start := make(chan struct{})
	done := make(chan result, 2)
	for i, store := range []*Store{s, peer} {
		go func() {
			<-start
			_, err := store.RevokeCredential(ctx, operator.Bearer, keys[i], admin, ids[i])
			done <- result{i, err}
		}()
	}
	close(start)
	won, lost := <-done, <-done
	if errors.Is(won.err, ErrLastAdmin) {
		won, lost = lost, won
	}
	mustOK(t, won.err)
	wantError(t, lost.err, ErrLastAdmin)
	mustOK(t, s.Close())
	mustOK(t, peer.Close())
	s = openStore(t, path)
	bearers := []string{bearer, second.Bearer}
	_, err = s.GetCaller(ctx, bearers[won.i])
	wantError(t, err, ErrUnauthenticated)
	remaining, err := s.GetCaller(ctx, bearers[lost.i])
	mustOK(t, err)
	if !remaining.AccessAdmin || remaining.Principal != admin {
		t.Fatalf("last nonexpiring admin was not preserved: %+v", remaining)
	}
	for _, r := range []result{won, lost} {
		key := ReceiptKey{keys[r.i], OpRevokeCredential, Target{Principal: admin, CredentialID: ids[r.i]}}
		receipt, err := s.GetManagementReceipt(ctx, bearers[lost.i], decoded(key))
		if r.i == lost.i {
			wantError(t, err, ErrNotFound)
			continue
		}
		mustOK(t, err)
		if receipt.Event.Actor != manager || receipt.Event.Result.Credential.RevokedAt.IsZero() {
			t.Fatalf("committed revocation has the wrong audit metadata: %+v", receipt)
		}
	}
}

func TestLegacyAssignmentReceiptRetainsOmittedExpectation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s := openStore(t, path)
	admin := user("admin")
	bearer, _ := enrollAdmin(t, s, admin)
	_, err := s.CreateNamespace(ctx, bearer, "create-red", "red")
	mustOK(t, err)
	old, err := s.SetAssignment(ctx, bearer, "legacy-set", admin, "red", Operator, nil)
	mustOK(t, err)
	// This is the exact result object retained by the pre-comparison format.
	_, err = s.db.ExecContext(ctx, `UPDATE access_audit SET result = '{"role":"operator"}' WHERE request_id = ?`, old.Event.Key.RequestID)
	mustOK(t, err)
	mustOK(t, s.Close())
	s = openStore(t, path)
	found, err := s.GetManagementReceipt(ctx, bearer, decoded(old.Event.Key))
	mustOK(t, err)
	if found.Event.Result.Role != Operator || found.Event.ActorCredentialID != "" ||
		found.Event.Result.PreviousAssignment != nil || found.Event.Result.ResultingAssignment != nil {
		t.Fatalf("legacy audit was rewritten with unrecorded attribution or role state: %+v", found)
	}
	_, err = s.RemoveAssignment(ctx, bearer, "remove-after-upgrade", admin, "red")
	mustOK(t, err)
	replayed, err := s.SetAssignment(ctx, bearer, old.Event.Key.RequestID, admin, "red", Operator, nil)
	mustOK(t, err)
	if !reflect.DeepEqual(found, replayed) {
		t.Fatal("omitted expectation no longer correlates the legacy receipt")
	}
	_, err = s.SetAssignment(ctx, bearer, old.Event.Key.RequestID, admin, "red", Operator, new(AssignmentUnassigned))
	wantError(t, err, ErrConflict)
	_, err = s.Admit(ctx, bearer, "red")
	wantError(t, err, ErrPermissionDenied)
}
