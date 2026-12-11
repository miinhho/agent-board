package access

import (
	"crypto/sha256"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func openStore(t *testing.T, path string) *Store {
	t.Helper()
	s, err := OpenSQLite(t.Context(), path)
	mustOK(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mustOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func user(id string) identity.Principal {
	return identity.Principal{Kind: identity.User, SubjectID: id}
}

func staged(s *Store, p identity.Principal, issuance, id string) (BootstrapStageReceipt, string) {
	bearer := GenerateBearer()
	return BootstrapStageReceipt{
		Intent:       BootstrapIntent{AuthorityID: s.AuthorityID(), RequestID: issuance, Principal: p, CredentialID: id},
		BearerDigest: sha256.Sum256([]byte(bearer)),
	}, bearer
}

func enrollAdmin(t *testing.T, s *Store, p identity.Principal) (string, string) {
	t.Helper()
	stage, bearer := staged(s, p, "bootstrap", "original-credential")
	out, err := s.Bootstrap(t.Context(), stage.Intent, stage, bearer)
	mustOK(t, err)
	if out.State != BootstrapCommitted || out.Receipt.Event.Key.Target.CredentialID != stage.Intent.CredentialID {
		t.Fatalf("bootstrap did not commit the staged credential: %+v", out)
	}
	return bearer, stage.Intent.CredentialID
}

func TestBootstrapReconcilesBeforeAndAfterCommitAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s := openStore(t, path)
	admin := user("first-admin")
	stage, bearer := staged(s, admin, "bootstrap-intent", "admin-credential")
	mustOK(t, s.Close())
	s = openStore(t, path)
	if s.AuthorityID() == "" || s.AuthorityID() != stage.Intent.AuthorityID {
		t.Fatal("uninitialized authority changed on reopen")
	}

	wrongProof := stage
	wrongProof.Intent.CredentialID = "different-credential"
	_, err := s.Bootstrap(ctx, stage.Intent, wrongProof, bearer)
	wantError(t, err, ErrInvalidArgument)
	_, err = s.Bootstrap(ctx, stage.Intent, stage, GenerateBearer())
	wantError(t, err, ErrInvalidArgument)
	other := openStore(t, filepath.Join(t.TempDir(), "other.sqlite"))
	_, err = other.Bootstrap(ctx, stage.Intent, stage, bearer)
	wantError(t, err, ErrAuthorityMismatch)

	// Fail at the final write, after staging the principal, verifier and audit in
	// the real transaction. None may remain visible after opening the store again.
	_, err = s.db.ExecContext(ctx, `CREATE TRIGGER interrupt_bootstrap BEFORE INSERT ON access_bootstrap
BEGIN SELECT RAISE(ABORT, 'interrupt bootstrap'); END`)
	mustOK(t, err)
	out, err := s.Bootstrap(ctx, stage.Intent, stage, bearer)
	if err == nil || out.State != BootstrapUnknown {
		t.Fatal("interrupted transaction reported a resolved outcome")
	}
	mustOK(t, s.Close())
	s = openStore(t, path)
	out, err = s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if out.State != BootstrapPending {
		t.Fatalf("rolled-back stage reconciled as %v", out.State)
	}
	_, err = s.GetCaller(ctx, bearer)
	wantError(t, err, ErrUnauthenticated)
	_, err = s.db.ExecContext(ctx, `DROP TRIGGER interrupt_bootstrap`)
	mustOK(t, err)

	// Discard the commit acknowledgment and reopen before reconciliation.
	_, err = s.Bootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	mustOK(t, s.Close())
	out, err = s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	if err == nil || out.State != BootstrapUnknown {
		t.Fatal("unavailable store reported a bootstrap outcome")
	}
	s = openStore(t, path)
	out, err = s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if out.State != BootstrapCommitted || out.Receipt.AuthorityID != s.AuthorityID() ||
		out.Receipt.Event.Actor != admin || out.Receipt.Event.Key.RequestID != stage.Intent.RequestID ||
		out.Receipt.Event.Key.Target != (Target{Principal: admin, CredentialID: stage.Intent.CredentialID}) {
		t.Fatalf("wrong credential reconciled: %+v", out)
	}
	replay, err := s.Bootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if !reflect.DeepEqual(replay, out) {
		t.Fatal("bootstrap replay changed the winning receipt")
	}
	for i, change := range []func(*BootstrapIntent){
		func(in *BootstrapIntent) { in.RequestID = "competing-issuance" },
		func(in *BootstrapIntent) { in.CredentialID = "competing-credential" },
		func(in *BootstrapIntent) { in.Principal = user("competing-admin") },
		func(*BootstrapIntent) {}, // same identifiers, distinct staged bearer
	} {
		competing := stage
		change(&competing.Intent)
		otherBearer := bearer
		if i == 3 {
			otherBearer = GenerateBearer()
			competing.BearerDigest = sha256.Sum256([]byte(otherBearer))
		}
		loser, err := s.Bootstrap(ctx, competing.Intent, competing, otherBearer)
		mustOK(t, err)
		if loser.State != BootstrapSuperseded || loser.Receipt.Event.Sequence != 0 {
			t.Fatal("competing artifact reported a winning credential")
		}
		if otherBearer != bearer {
			_, err = s.GetCaller(ctx, otherBearer)
			wantError(t, err, ErrUnauthenticated)
		}
	}
	audit, err := s.ListAudit(ctx, bearer, PageRequest[int64]{})
	mustOK(t, err)
	if len(audit.Items) != 1 || audit.Items[0].Key != out.Receipt.Event.Key {
		t.Fatalf("bootstrap did not commit exactly one event: %+v", audit)
	}
}

func TestConcurrentBootstrapHasOneWinner(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	stores := []*Store{openStore(t, path), openStore(t, path)}
	stages := make([]BootstrapStageReceipt, 2)
	bearers := make([]string, 2)
	stages[0], bearers[0] = staged(stores[0], user("alice"), "alice-bootstrap", "alice-credential")
	stages[1], bearers[1] = staged(stores[1], user("bob"), "bob-bootstrap", "bob-credential")
	type result struct {
		i   int
		out BootstrapOutcome
		err error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for i, s := range stores {
		go func() {
			<-start
			out, err := s.Bootstrap(t.Context(), stages[i].Intent, stages[i], bearers[i])
			results <- result{i, out, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	mustOK(t, a.err)
	mustOK(t, b.err)
	if b.out.State == BootstrapCommitted {
		a, b = b, a
	}
	if a.out.State != BootstrapCommitted || b.out.State != BootstrapSuperseded {
		t.Fatalf("wrong bootstrap race outcomes: %v and %v", a.out.State, b.out.State)
	}
	for _, s := range stores {
		mustOK(t, s.Close())
	}
	s := openStore(t, path)
	winner, err := s.GetCaller(t.Context(), bearers[a.i])
	mustOK(t, err)
	if !winner.AccessAdmin || winner.Principal != stages[a.i].Intent.Principal {
		t.Fatalf("winning credential has wrong identity: %+v", winner)
	}
	_, err = s.GetCaller(t.Context(), bearers[b.i])
	wantError(t, err, ErrUnauthenticated)
	page, err := s.ListAudit(t.Context(), bearers[a.i], PageRequest[int64]{})
	mustOK(t, err)
	if len(page.Items) != 1 || page.Items[0].Key != a.out.Receipt.Event.Key {
		t.Fatalf("race produced the wrong audit history: %+v", page.Items)
	}
}

func TestBootstrapRefusesInconsistentHistoryAcrossReopen(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		initialized bool
		corrupt     string
	}{
		{"missing marker", true, `DELETE FROM access_bootstrap`},
		{"wrong audit operation", true, `UPDATE access_audit SET operation = 'create_principal'`},
		{"missing original credential", true, `DELETE FROM access_credentials`},
		{"mismatched original issuance time", true, `UPDATE access_credentials SET issued_at = issued_at + 1`},
		{"second bootstrap audit", true, `INSERT INTO access_audit
(request_id, operation, principal_kind, principal_id, namespace, credential_id, actor_kind, actor_id, at, result)
SELECT 'other-bootstrap', operation, principal_kind, principal_id, namespace, credential_id, actor_kind, actor_id, at, result
FROM access_audit WHERE request_id = 'initial-bootstrap'`},
		{"orphan namespace", false, `INSERT INTO access_namespaces (name) VALUES ('red')`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "access.sqlite")
			s := openStore(t, path)
			prior, priorBearer := staged(s, user("first-admin"), "initial-bootstrap", "initial-credential")
			if tt.initialized {
				out, err := s.Bootstrap(ctx, prior.Intent, prior, priorBearer)
				mustOK(t, err)
				if out.State != BootstrapCommitted {
					t.Fatalf("initial enrollment reported %v", out.State)
				}
			}
			_, err := s.db.ExecContext(ctx, tt.corrupt)
			mustOK(t, err)
			mustOK(t, s.Close())

			s = openStore(t, path)
			wantError(t, s.CheckEnrolled(ctx), ErrBootstrapHistory)
			if tt.initialized {
				out, err := s.ReconcileBootstrap(ctx, prior.Intent, prior, priorBearer)
				wantError(t, err, ErrBootstrapHistory)
				if out.State != BootstrapUnknown {
					t.Fatalf("original stage reconciled as %v on inconsistent history", out.State)
				}
			}
			stage, bearer := staged(s, user("other-admin"), "new-bootstrap", "new-credential")
			out, err := s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
			wantError(t, err, ErrBootstrapHistory)
			if out.State != BootstrapUnknown {
				t.Fatalf("reconciliation reported %v on inconsistent history", out.State)
			}
			out, err = s.Bootstrap(ctx, stage.Intent, stage, bearer)
			wantError(t, err, ErrBootstrapHistory)
			if out.State != BootstrapUnknown {
				t.Fatalf("bootstrap reported %v on inconsistent history", out.State)
			}
			_, err = s.GetCaller(ctx, bearer)
			wantError(t, err, ErrUnauthenticated)
		})
	}
}

func TestBootstrapReconcilesHistoricalReceiptAfterAdminRevocation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s := openStore(t, path)
	first, next := user("first-admin"), user("next-admin")
	stage, bearer := staged(s, first, "bootstrap", "first-credential")
	initial, err := s.Bootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	_, err = s.CreatePrincipal(ctx, bearer, "create-next", next)
	mustOK(t, err)
	_, err = s.SetAdmin(ctx, bearer, "promote-next", next, new(true))
	mustOK(t, err)
	nextBearer := issue(t, s, bearer, "issue-next", next, CredentialSpec{Label: "next"}).Bearer
	_, err = s.SetAdmin(ctx, nextBearer, "demote-first", first, new(false))
	mustOK(t, err)
	_, err = s.RevokeCredential(ctx, nextBearer, "revoke-first", first, stage.Intent.CredentialID)
	mustOK(t, err)
	mustOK(t, s.Close())

	s = openStore(t, path)
	mustOK(t, s.CheckEnrolled(ctx))
	replayed, err := s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if !reflect.DeepEqual(replayed, initial) {
		t.Fatal("demotion and revocation changed the historical bootstrap receipt")
	}
	_, err = s.GetCaller(ctx, bearer)
	wantError(t, err, ErrUnauthenticated)
}
