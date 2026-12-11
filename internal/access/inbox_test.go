package access

import (
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestInboxWorkloadSelectionUsesCurrentScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t, filepath.Join(t.TempDir(), "access.sqlite"))
	admin := setupInboxNamespaces(t, s, "red", "blue", "empty")
	operator := addInboxAssignment(t, s, admin, "red", identity.User, "operator", Operator)
	member := addInboxAssignment(t, s, admin, "red", identity.User, "worker-aa", Member)
	disabled := addInboxAssignment(t, s, admin, "red", identity.Workload, "worker-b", Member)
	addInboxAssignment(t, s, admin, "blue", identity.Workload, "worker-c", Member)
	last := addInboxAssignment(t, s, admin, "red", identity.Workload, "worker-z", Operator)
	target := addInboxAssignment(t, s, admin, "red", identity.Workload, "worker-d", Member)
	first := addInboxAssignment(t, s, admin, "red", identity.Workload, "worker-a 한글%/+?", Member)
	_, err := s.DisablePrincipal(ctx, admin, "disable-worker", disabled)
	mustOK(t, err)
	_, err = s.SetAssignment(ctx, admin, "operator-empty", operator, "empty", Operator)
	mustOK(t, err)
	credential := issue(t, s, admin, "operator-token", operator, CredentialSpec{Label: "operator"})
	memberToken := issue(t, s, admin, "member-token", member, CredentialSpec{Label: "member"}).Bearer
	workloadToken := issue(t, s, admin, "workload-token", last, CredentialSpec{Label: "worker"}).Bearer

	page, err := s.ListInboxWorkloads(ctx, credential.Bearer, "red", PageRequest[string]{Size: 1})
	mustOK(t, err)
	if !slices.Equal(page.Items, []string{first.SubjectID}) || page.Next == "" {
		t.Fatalf("first page: %+v", page)
	}
	token := page.Next
	_, err = s.ListInboxWorkloads(ctx, credential.Bearer, "empty", PageRequest[string]{After: token})
	wantError(t, err, ErrInvalidArgument)
	_, err = s.RemoveAssignment(ctx, admin, "remove-page-anchor", first, "red")
	mustOK(t, err)
	page, err = s.ListInboxWorkloads(ctx, credential.Bearer, "red", PageRequest[string]{After: token, Size: 2})
	mustOK(t, err)
	if !slices.Equal(page.Items, []string{target.SubjectID, last.SubjectID}) || page.Next != "" {
		t.Fatalf("seek after a removed anchor: %+v", page)
	}
	page, err = s.ListInboxWorkloads(ctx, credential.Bearer, "empty", PageRequest[string]{})
	mustOK(t, err)
	if len(page.Items) != 0 || page.Next != "" {
		t.Fatalf("authorized empty namespace: %+v", page)
	}

	for _, denied := range []string{admin, memberToken, workloadToken} {
		page, err = s.ListInboxWorkloads(ctx, denied, "red", PageRequest[string]{After: "malformed"})
		wantError(t, err, ErrPermissionDenied)
		if page.Items != nil || page.Next != "" {
			t.Fatalf("denied list disclosed results: %+v", page)
		}
		_, err = s.AdmitInboxRegistration(ctx, denied, "red", "")
		wantError(t, err, ErrPermissionDenied)
	}
	_, err = s.ListInboxWorkloads(ctx, credential.Bearer, "blue", PageRequest[string]{})
	wantError(t, err, ErrPermissionDenied)
	_, err = s.ListInboxWorkloads(ctx, credential.Bearer, "red", PageRequest[string]{Size: 101})
	wantError(t, err, ErrInvalidArgument)

	for _, id := range []string{"missing", disabled.SubjectID, "worker-c", member.SubjectID} {
		owner, err := s.AdmitInboxRegistration(ctx, credential.Bearer, "red", id)
		wantError(t, err, ErrPermissionDenied)
		if owner != (identity.Actor{}) {
			t.Fatalf("denied target %q returned an owner: %+v", id, owner)
		}
	}
	owner, err := s.AdmitInboxRegistration(ctx, credential.Bearer, "red", target.SubjectID)
	mustOK(t, err)
	if owner != (identity.Actor{Namespace: "red", Principal: target}) {
		t.Fatalf("wrong registration owner: %+v", owner)
	}
	_, err = s.RemoveAssignment(ctx, admin, "remove-target", target, "red")
	mustOK(t, err)
	_, err = s.AdmitInboxRegistration(ctx, credential.Bearer, "red", target.SubjectID)
	wantError(t, err, ErrPermissionDenied)
	_, err = s.SetAssignment(ctx, admin, "downgrade-operator", operator, "red", Member)
	mustOK(t, err)
	_, err = s.ListInboxWorkloads(ctx, credential.Bearer, "red", PageRequest[string]{After: token, Size: 1})
	wantError(t, err, ErrPermissionDenied)
	_, err = s.AdmitInboxRegistration(ctx, credential.Bearer, "red", last.SubjectID)
	wantError(t, err, ErrPermissionDenied)
	_, err = s.SetAssignment(ctx, admin, "worker-empty", last, "empty", Member)
	mustOK(t, err)
	owner, err = s.AdmitInboxRegistration(ctx, credential.Bearer, "empty", last.SubjectID)
	mustOK(t, err)
	if owner != (identity.Actor{Namespace: "empty", Principal: last}) {
		t.Fatalf("registration before revocation: %+v", owner)
	}
	_, err = s.RevokeCredential(ctx, admin, "revoke-operator", operator, credential.Receipt.Event.Result.Credential.ID)
	mustOK(t, err)
	_, err = s.ListInboxWorkloads(ctx, credential.Bearer, "empty", PageRequest[string]{})
	wantError(t, err, ErrUnauthenticated)
	_, err = s.AdmitInboxRegistration(ctx, credential.Bearer, "empty", last.SubjectID)
	wantError(t, err, ErrUnauthenticated)
}

func TestInboxWorkloadSelectionUsesOneReadSnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	writer, listReader, admitReader := openStore(t, path), openStore(t, path), openStore(t, path)
	admin := setupInboxNamespaces(t, writer, "red")
	operator := addInboxAssignment(t, writer, admin, "red", identity.User, "operator", Operator)
	target := addInboxAssignment(t, writer, admin, "red", identity.Workload, "worker", Member)
	now := time.Now()
	credential := issue(t, writer, admin, "operator-token", operator, CredentialSpec{Label: "operator", ExpiresAt: now.Add(time.Hour)})

	// Authentication reads the bearer row before consulting its clock. Pause both
	// reads there so another connection can commit new policy under WAL.
	paused, release := make(chan struct{}, 2), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	pause := func() time.Time {
		paused <- struct{}{}
		<-release
		return now
	}
	listReader.now, admitReader.now = pause, pause
	type listResult struct {
		page Page[string, string]
		err  error
	}
	type admissionResult struct {
		owner identity.Actor
		err   error
	}
	listed, admitted := make(chan listResult, 1), make(chan admissionResult, 1)
	go func() {
		page, err := listReader.ListInboxWorkloads(ctx, credential.Bearer, "red", PageRequest[string]{})
		listed <- listResult{page, err}
	}()
	go func() {
		owner, err := admitReader.AdmitInboxRegistration(ctx, credential.Bearer, "red", target.SubjectID)
		admitted <- admissionResult{owner, err}
	}()
	for range 2 {
		select {
		case <-paused:
		case out := <-listed:
			t.Fatalf("list passed the bearer read without pausing: %v", out.err)
		case out := <-admitted:
			t.Fatalf("admission passed the bearer read without pausing: %v", out.err)
		}
	}
	_, err := writer.RemoveAssignment(ctx, admin, "remove-target", target, "red")
	mustOK(t, err)
	_, err = writer.RemoveAssignment(ctx, admin, "remove-operator", operator, "red")
	mustOK(t, err)
	unblock()
	list, admission := <-listed, <-admitted
	mustOK(t, list.err)
	mustOK(t, admission.err)
	if !slices.Equal(list.page.Items, []string{target.SubjectID}) || list.page.Next != "" ||
		admission.owner != (identity.Actor{Namespace: "red", Principal: target}) {
		t.Fatalf("in-flight decisions mixed snapshots: list %+v, admission %+v", list.page, admission.owner)
	}
	_, err = listReader.ListInboxWorkloads(ctx, credential.Bearer, "red", PageRequest[string]{})
	wantError(t, err, ErrPermissionDenied)
	_, err = admitReader.AdmitInboxRegistration(ctx, credential.Bearer, "red", target.SubjectID)
	wantError(t, err, ErrPermissionDenied)
}

func setupInboxNamespaces(t *testing.T, s *Store, namespaces ...string) string {
	t.Helper()
	admin, _ := enrollAdmin(t, s, user("admin"))
	for _, namespace := range namespaces {
		_, err := s.CreateNamespace(t.Context(), admin, "create-"+namespace, namespace)
		mustOK(t, err)
	}
	return admin
}

func addInboxAssignment(t *testing.T, s *Store, admin, namespace string, kind identity.Kind, id string, role Role) identity.Principal {
	t.Helper()
	p := identity.Principal{Kind: kind, SubjectID: id}
	_, err := s.CreatePrincipal(t.Context(), admin, "create-"+id, p)
	mustOK(t, err)
	_, err = s.SetAssignment(t.Context(), admin, "assign-"+id, p, namespace, role)
	mustOK(t, err)
	return p
}
