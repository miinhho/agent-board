package storage

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func issue(t *testing.T, s *testStore, bearer, request string, p identity.Principal, spec access.CredentialSpec) access.Issuance {
	t.Helper()
	out, err := s.IssueCredential(t.Context(), bearer, request, p, decoded(spec))
	mustOK(t, err)
	if out.Bearer == "" || out.Receipt.Event.Result.Credential == nil || out.Receipt.Event.Result.Credential.ID == "" {
		t.Fatal("original issuance did not return a bearer and its metadata")
	}
	return out
}

func decoded[T any](value T) func() (T, error) {
	return func() (T, error) { return value, nil }
}

func TestAdmissionTracksCredentialAndExactNamespaceAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s := openStore(t, path)
	admin := user("admin")
	bearer, _ := enrollAdmin(t, s, admin)
	alice := user("alice")
	worker := identity.Principal{Kind: identity.Workload, SubjectID: alice.SubjectID}
	for _, p := range []identity.Principal{alice, worker} {
		_, err := s.CreatePrincipal(ctx, bearer, "create-"+string(p.Kind), p)
		mustOK(t, err)
	}
	for _, namespace := range []string{"red", "blue"} {
		_, err := s.CreateNamespace(ctx, bearer, "create-"+namespace, namespace)
		mustOK(t, err)
		_, err = s.SetAssignment(ctx, bearer, "alice-"+namespace, alice, namespace, access.Operator)
		mustOK(t, err)
	}
	first := issue(t, s, bearer, "alice-first", alice, access.CredentialSpec{Label: "first"})
	second := issue(t, s, bearer, "alice-second", alice, access.CredentialSpec{Label: "second"})
	work := issue(t, s, bearer, "worker-token", worker, access.CredentialSpec{Label: "worker"})
	_, err := s.GetCaller(ctx, first.Bearer+"=")
	wantError(t, err, access.ErrUnauthenticated)
	_, err = s.Admit(ctx, bearer, "red")
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.Admit(ctx, work.Bearer, "red")
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.Admit(ctx, first.Bearer, "Red")
	wantError(t, err, access.ErrInvalidArgument)
	_, err = s.SetAdmin(ctx, bearer, "worker-admin", worker, new(true))
	wantError(t, err, access.ErrInvalidArgument)

	snapshot, err := s.GetCaller(ctx, first.Bearer)
	mustOK(t, err)
	if snapshot.AuthorityID != s.AuthorityID() || snapshot.Principal != alice || snapshot.AccessAdmin ||
		snapshot.CredentialID != first.Receipt.Event.Result.Credential.ID || len(snapshot.Assignments) != 2 ||
		snapshot.Assignments[0] != (access.Assignment{Principal: alice, Namespace: "blue", Role: access.Operator}) || snapshot.Assignments[1] != (access.Assignment{Principal: alice, Namespace: "red", Role: access.Operator}) {
		t.Fatalf("wrong credential snapshot: %+v", snapshot)
	}
	_, err = s.SetAssignmentIfCurrent(ctx, bearer, "downgrade-red", alice, "red", access.Member, access.AssignmentOperator)
	mustOK(t, err)
	red, err := s.Admit(ctx, first.Bearer, "red")
	mustOK(t, err)
	blue, err := s.Admit(ctx, first.Bearer, "blue")
	mustOK(t, err)
	if red.Role != access.Member || blue.Role != access.Operator {
		t.Fatalf("downgrade affected wrong scopes: red=%v blue=%v", red.Role, blue.Role)
	}
	_, err = s.RemoveAssignment(ctx, bearer, "remove-red", alice, "red")
	mustOK(t, err)
	_, err = s.RevokeCredential(ctx, bearer, "wrong-owner", worker, first.Receipt.Event.Result.Credential.ID)
	wantError(t, err, access.ErrNotFound)
	_, err = s.RevokeCredential(ctx, bearer, "revoke-first", alice, first.Receipt.Event.Result.Credential.ID)
	mustOK(t, err)
	mustOK(t, s.Close())
	s = openStore(t, path)
	_, err = s.Admit(ctx, first.Bearer, "blue")
	wantError(t, err, access.ErrUnauthenticated)
	_, err = s.Admit(ctx, second.Bearer, "red")
	wantError(t, err, access.ErrPermissionDenied)
	stillAdmitted, err := s.Admit(ctx, second.Bearer, "blue")
	mustOK(t, err)
	if stillAdmitted.Role != access.Operator || stillAdmitted.CredentialID != second.Receipt.Event.Result.Credential.ID {
		t.Fatalf("revocation affected a different credential: %+v", stillAdmitted)
	}
	_, err = s.DisablePrincipal(ctx, bearer, "disable-alice", alice)
	mustOK(t, err)
	_, err = s.GetCaller(ctx, second.Bearer)
	wantError(t, err, access.ErrUnauthenticated)
	separate, err := s.GetCaller(ctx, work.Bearer)
	mustOK(t, err)
	if separate.Principal != worker || separate.AccessAdmin {
		t.Fatalf("disabling a user changed the same-named workload: %+v", separate)
	}
	_, err = s.CreatePrincipal(ctx, bearer, "try-reuse-alice", alice)
	wantError(t, err, access.ErrConflict)
	_, err = s.CreateNamespace(ctx, bearer, "try-reuse-red", "red")
	wantError(t, err, access.ErrConflict)
}

func TestPushCredentialExpiresAtItsStoredBoundary(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t, filepath.Join(t.TempDir(), "access.sqlite"))
	manager, _ := enrollAdmin(t, s, user("admin"))
	owner := identity.Actor{Namespace: "red", Principal: user("publisher")}
	_, err := s.CreatePrincipal(ctx, manager, "create-owner", owner.Principal)
	mustOK(t, err)
	_, err = s.CreateNamespace(ctx, manager, "create-namespace", owner.Namespace)
	mustOK(t, err)
	_, err = s.SetAssignment(ctx, manager, "assign-owner", owner.Principal, owner.Namespace, access.Member)
	mustOK(t, err)
	expires := time.Now().Add(time.Hour).UTC()
	first := issue(t, s, manager, "expiring", owner.Principal, access.CredentialSpec{Label: "expiring", ExpiresAt: expires})
	current := issue(t, s, manager, "current", owner.Principal, access.CredentialSpec{Label: "current"})
	firstID := first.Receipt.Event.Result.Credential.ID
	currentID := current.Receipt.Event.Result.Credential.ID
	s.now = func() time.Time { return expires.Add(-time.Nanosecond) }
	mustOK(t, s.CheckPushCredential(ctx, s.AuthorityID(), owner, firstID))
	s.now = func() time.Time { return expires }
	wantError(t, s.CheckPushCredential(ctx, s.AuthorityID(), owner, firstID), access.ErrPermissionDenied)
	mustOK(t, s.CheckPushCredential(ctx, s.AuthorityID(), owner, currentID))
	_, err = s.DisablePrincipal(ctx, manager, "disable-owner", owner.Principal)
	mustOK(t, err)
	wantError(t, s.CheckPushCredential(ctx, s.AuthorityID(), owner, currentID), access.ErrPermissionDenied)
	wantError(t, s.CheckPushCredential(ctx, "different-authority", owner, currentID), access.ErrAuthorityMismatch)
}

func TestAdmissionUsesOneReadSnapshotWhilePolicyChanges(t *testing.T) {
	forAccessEngines(t, func(t *testing.T, _ string, open func() *testStore) {
		readSnapshotDuringPolicyChanges(t, open)
	})
}

func readSnapshotDuringPolicyChanges(t *testing.T, open func() *testStore) {
	ctx := t.Context()
	reader, writer := open(), open()
	admin := user("admin")
	bearer, _ := enrollAdmin(t, writer, admin)
	p := user("operator")
	_, err := writer.CreatePrincipal(ctx, bearer, "operator", p)
	mustOK(t, err)
	_, err = writer.CreateNamespace(ctx, bearer, "red", "red")
	mustOK(t, err)
	_, err = writer.SetAssignment(ctx, bearer, "assign", p, "red", access.Operator)
	mustOK(t, err)
	now := time.Now().UTC()
	c := issue(t, writer, bearer, "operator-token", p, access.CredentialSpec{Label: "operator", ExpiresAt: now.Add(time.Hour)})

	// Pause after reading the credential but before looking up its namespace.
	// A separate writer can commit under WAL, but cannot change this read's view.
	reading, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	reader.now = func() time.Time {
		close(reading)
		<-release
		return now
	}
	type result struct {
		admission access.Admission
		err       error
	}
	read := make(chan result, 1)
	go func() {
		a, err := reader.Admit(ctx, c.Bearer, "red")
		read <- result{a, err}
	}()
	select {
	case <-reading:
	case out := <-read:
		t.Fatalf("read did not resolve the credential first: %v", out.err)
	}
	_, err = writer.RemoveAssignment(ctx, bearer, "remove", p, "red")
	mustOK(t, err)
	_, err = writer.RevokeCredential(ctx, bearer, "revoke", p, c.Receipt.Event.Result.Credential.ID)
	mustOK(t, err)
	unblock()
	out := <-read
	mustOK(t, out.err)
	if out.admission.Role != access.Operator || out.admission.Principal != p {
		t.Fatalf("in-flight decision did not keep its snapshot: %+v", out.admission)
	}
	_, err = reader.Admit(ctx, c.Bearer, "red")
	wantError(t, err, access.ErrUnauthenticated)
}

func TestRegisteredRuntimeRejectsExpiredOriginCredential(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t, filepath.Join(t.TempDir(), "access.sqlite"))
	owner := user("admin")
	admin, _ := enrollAdmin(t, s, owner)
	now := time.Date(2026, 12, 11, 0, 0, 0, 1, time.UTC)
	s.now = func() time.Time { return now }
	workload := identity.Principal{Kind: identity.Workload, SubjectID: "runtime"}
	_, err := s.CreatePrincipal(ctx, admin, "create-runtime", workload)
	mustOK(t, err)
	_, err = s.CreateNamespace(ctx, admin, "create-red", "red")
	mustOK(t, err)
	for _, p := range []identity.Principal{owner, workload} {
		_, err = s.SetAssignment(ctx, admin, "assign-"+p.SubjectID, p, "red", access.Member)
		mustOK(t, err)
	}
	worker := issue(t, s, admin, "workload-key", workload, access.CredentialSpec{Label: "workload"})
	expiry := now.Add(time.Nanosecond)
	origin := issue(t, s, admin, "origin-key", owner, access.CredentialSpec{Label: "origin", ExpiresAt: expiry})
	request := access.RegisteredRuntimeAdmission{
		AuthorityID: s.AuthorityID(), Namespace: "red", OwnerID: owner.SubjectID,
		CredentialID: origin.Receipt.Event.Result.Credential.ID, WorkloadID: workload.SubjectID,
	}
	mustOK(t, s.AdmitRegisteredRuntime(ctx, worker.Bearer, request))
	now = expiry
	wantError(t, s.AdmitRegisteredRuntime(ctx, worker.Bearer, request), access.ErrPermissionDenied)
	_, err = s.Admit(ctx, admin, request.Namespace)
	mustOK(t, err)
}

func TestCredentialExpiresAtExactBoundary(t *testing.T) {
	t.Parallel()
	s := openStore(t, filepath.Join(t.TempDir(), "access.sqlite"))
	p := user("admin")
	bearer, _ := enrollAdmin(t, s, p)
	now := time.Date(2026, 12, 11, 0, 0, 0, 1, time.UTC)
	s.now = func() time.Time { return now }
	expiry := now.Add(time.Nanosecond)
	c := issue(t, s, bearer, "short-lived", p, access.CredentialSpec{Label: "short-lived", ExpiresAt: expiry})
	_, err := s.GetCaller(t.Context(), c.Bearer)
	mustOK(t, err)
	now = expiry
	_, err = s.GetCaller(t.Context(), c.Bearer)
	wantError(t, err, access.ErrUnauthenticated)
	_, err = s.CreateNamespace(t.Context(), c.Bearer, "expired-admin", "red")
	wantError(t, err, access.ErrUnauthenticated)
}
