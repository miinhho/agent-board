package storage

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func openStore(t *testing.T, path string) *testStore {
	t.Helper()
	b, err := openSQLite(t.Context(), path, "", false)
	mustOK(t, err)
	s := useBackend(b)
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

func staged(s *testStore, p identity.Principal, issuance, id string) (access.BootstrapStageReceipt, string) {
	bearer := access.GenerateBearer()
	return access.BootstrapStageReceipt{
		Intent:       access.BootstrapIntent{AuthorityID: s.AuthorityID(), RequestID: issuance, Principal: p, CredentialID: id},
		BearerDigest: sha256.Sum256([]byte(bearer)),
	}, bearer
}

func enrollAdmin(t *testing.T, s *testStore, p identity.Principal) (string, string) {
	t.Helper()
	stage, bearer := staged(s, p, "bootstrap", "original-credential")
	out, err := s.Bootstrap(t.Context(), stage.Intent, stage, bearer)
	mustOK(t, err)
	if out.State != access.BootstrapCommitted || out.Receipt.Event.Key.Target.CredentialID != stage.Intent.CredentialID {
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
	wantError(t, err, access.ErrInvalidArgument)
	_, err = s.Bootstrap(ctx, stage.Intent, stage, access.GenerateBearer())
	wantError(t, err, access.ErrInvalidArgument)
	other := openStore(t, filepath.Join(t.TempDir(), "other.sqlite"))
	_, err = other.Bootstrap(ctx, stage.Intent, stage, bearer)
	wantError(t, err, access.ErrAuthorityMismatch)

	// Fail at the final write, after staging the principal, verifier and audit in
	// the real transaction. None may remain visible after opening the store again.
	_, err = s.db.ExecContext(ctx, `CREATE TRIGGER interrupt_bootstrap BEFORE INSERT ON access_bootstrap
BEGIN SELECT RAISE(ABORT, 'interrupt bootstrap'); END`)
	mustOK(t, err)
	out, err := s.Bootstrap(ctx, stage.Intent, stage, bearer)
	if err == nil || out.State != access.BootstrapUnknown {
		t.Fatal("interrupted transaction reported a resolved outcome")
	}
	_, err = s.db.ExecContext(ctx, `DROP TRIGGER interrupt_bootstrap`)
	mustOK(t, err)
	mustOK(t, s.Close())
	s = openStore(t, path)
	out, err = s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if out.State != access.BootstrapPending {
		t.Fatalf("rolled-back stage reconciled as %v", out.State)
	}
	_, err = s.GetCaller(ctx, bearer)
	wantError(t, err, access.ErrUnauthenticated)

	// Discard the commit acknowledgment and reopen before reconciliation.
	_, err = s.Bootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	mustOK(t, s.Close())
	out, err = s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	if err == nil || out.State != access.BootstrapUnknown {
		t.Fatal("unavailable store reported a bootstrap outcome")
	}
	s = openStore(t, path)
	out, err = s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if out.State != access.BootstrapCommitted || out.Receipt.AuthorityID != s.AuthorityID() ||
		out.Receipt.Event.Actor != admin || out.Receipt.Event.Key.RequestID != stage.Intent.RequestID ||
		out.Receipt.Event.Key.Target != (access.Target{Principal: admin, CredentialID: stage.Intent.CredentialID}) {
		t.Fatalf("wrong credential reconciled: %+v", out)
	}
	replay, err := s.Bootstrap(ctx, stage.Intent, stage, bearer)
	mustOK(t, err)
	if !reflect.DeepEqual(replay, out) {
		t.Fatal("bootstrap replay changed the winning receipt")
	}
	for i, change := range []func(*access.BootstrapIntent){
		func(in *access.BootstrapIntent) { in.RequestID = "competing-issuance" },
		func(in *access.BootstrapIntent) { in.CredentialID = "competing-credential" },
		func(in *access.BootstrapIntent) { in.Principal = user("competing-admin") },
		func(*access.BootstrapIntent) {}, // same identifiers, distinct staged bearer
	} {
		competing := stage
		change(&competing.Intent)
		otherBearer := bearer
		if i == 3 {
			otherBearer = access.GenerateBearer()
			competing.BearerDigest = sha256.Sum256([]byte(otherBearer))
		}
		loser, err := s.Bootstrap(ctx, competing.Intent, competing, otherBearer)
		mustOK(t, err)
		if loser.State != access.BootstrapSuperseded || loser.Receipt.Event.Sequence != 0 {
			t.Fatal("competing artifact reported a winning credential")
		}
		if otherBearer != bearer {
			_, err = s.GetCaller(ctx, otherBearer)
			wantError(t, err, access.ErrUnauthenticated)
		}
	}
	audit, err := s.ListAudit(ctx, bearer, access.PageRequest[int64]{})
	mustOK(t, err)
	if len(audit.Items) != 1 || audit.Items[0].Key != out.Receipt.Event.Key {
		t.Fatalf("bootstrap did not commit exactly one event: %+v", audit)
	}
}

func TestConcurrentBootstrapHasOneWinner(t *testing.T) {
	forAccessEngines(t, func(t *testing.T, _ string, open func() *testStore) {
		concurrentBootstrap(t, open)
	})
}

func concurrentBootstrap(t *testing.T, open func() *testStore) {
	stores := []*testStore{open(), open()}
	stages := make([]access.BootstrapStageReceipt, 2)
	bearers := make([]string, 2)
	stages[0], bearers[0] = staged(stores[0], user("alice"), "alice-bootstrap", "alice-credential")
	stages[1], bearers[1] = staged(stores[1], user("bob"), "bob-bootstrap", "bob-credential")
	type result struct {
		i   int
		out access.BootstrapOutcome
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
	if b.out.State == access.BootstrapCommitted {
		a, b = b, a
	}
	if a.out.State != access.BootstrapCommitted || b.out.State != access.BootstrapSuperseded {
		t.Fatalf("wrong bootstrap race outcomes: %v and %v", a.out.State, b.out.State)
	}
	for _, s := range stores {
		mustOK(t, s.Close())
	}
	s := open()
	winner, err := s.GetCaller(t.Context(), bearers[a.i])
	mustOK(t, err)
	if !winner.AccessAdmin || winner.Principal != stages[a.i].Intent.Principal {
		t.Fatalf("winning credential has wrong identity: %+v", winner)
	}
	_, err = s.GetCaller(t.Context(), bearers[b.i])
	wantError(t, err, access.ErrUnauthenticated)
	page, err := s.ListAudit(t.Context(), bearers[a.i], access.PageRequest[int64]{})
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
				if out.State != access.BootstrapCommitted {
					t.Fatalf("initial enrollment reported %v", out.State)
				}
			}
			_, err := s.db.ExecContext(ctx, tt.corrupt)
			mustOK(t, err)
			mustOK(t, s.Close())

			s = openStore(t, path)
			wantError(t, s.CheckEnrolled(ctx), access.ErrBootstrapHistory)
			if tt.initialized {
				out, err := s.ReconcileBootstrap(ctx, prior.Intent, prior, priorBearer)
				wantError(t, err, access.ErrBootstrapHistory)
				if out.State != access.BootstrapUnknown {
					t.Fatalf("original stage reconciled as %v on inconsistent history", out.State)
				}
			}
			stage, bearer := staged(s, user("other-admin"), "new-bootstrap", "new-credential")
			out, err := s.ReconcileBootstrap(ctx, stage.Intent, stage, bearer)
			wantError(t, err, access.ErrBootstrapHistory)
			if out.State != access.BootstrapUnknown {
				t.Fatalf("reconciliation reported %v on inconsistent history", out.State)
			}
			out, err = s.Bootstrap(ctx, stage.Intent, stage, bearer)
			wantError(t, err, access.ErrBootstrapHistory)
			if out.State != access.BootstrapUnknown {
				t.Fatalf("bootstrap reported %v on inconsistent history", out.State)
			}
			_, err = s.GetCaller(ctx, bearer)
			wantError(t, err, access.ErrUnauthenticated)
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
	nextBearer := issue(t, s, bearer, "issue-next", next, access.CredentialSpec{Label: "next"}).Bearer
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
	wantError(t, err, access.ErrUnauthenticated)
}

type testStore struct {
	*access.Store
	db  *sql.DB
	now func() time.Time
}

func useBackend(b *backend) *testStore {
	s := &testStore{db: b.db, now: time.Now}
	s.Store = access.NewStore(b, func() time.Time { return s.now() })
	return s
}
