package storage

import (
	"slices"
	"testing"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestAdministratorBrowsesWithoutMembershipAndOperatorCannot(t *testing.T) {
	forAccessEngines(t, func(t *testing.T, _ string, open func() *testStore) {
		browseWithoutMembership(t, open())
	})
}

func browseWithoutMembership(t *testing.T, s *testStore) {
	ctx := t.Context()
	admin, alice := user("admin"), user("alice")
	worker := identity.Principal{Kind: identity.Workload, SubjectID: alice.SubjectID}
	bearer, _ := enrollAdmin(t, s, admin)
	for _, principal := range []identity.Principal{worker, alice} {
		_, err := s.CreatePrincipal(ctx, bearer, "create-"+string(principal.Kind), principal)
		mustOK(t, err)
	}
	for _, namespace := range []string{"red", "blue"} {
		_, err := s.CreateNamespace(ctx, bearer, "create-"+namespace, namespace)
		mustOK(t, err)
		_, err = s.SetAssignment(ctx, bearer, "alice-"+namespace, alice, namespace, access.Operator)
		mustOK(t, err)
	}
	_, err := s.SetAssignment(ctx, bearer, "worker-red", worker, "red", access.Member)
	mustOK(t, err)
	first := issue(t, s, bearer, "alice-first", alice, access.CredentialSpec{Label: "first"})
	second := issue(t, s, bearer, "alice-second", alice, access.CredentialSpec{Label: "second"})
	caller, err := s.GetCaller(ctx, bearer)
	mustOK(t, err)
	if len(caller.Assignments) != 0 || !caller.AccessAdmin {
		t.Fatalf("bootstrap was not namespace-free: %+v", caller)
	}

	onePrincipal := access.PageRequest[identity.Principal]{Size: 1}
	var all []identity.Principal
	for i := range 3 {
		page, err := s.ListPrincipals(ctx, bearer, "", onePrincipal)
		mustOK(t, err)
		if len(page.Items) != 1 {
			t.Fatalf("bad principal page: %+v", page)
		}
		all = append(all, page.Items[0].Principal)
		if i < 2 && page.Next != all[i] || i == 2 && page.Next != (identity.Principal{}) {
			t.Fatalf("bad principal cursor: %+v", page)
		}
		onePrincipal.After = page.Next
	}
	if !slices.Equal(all, []identity.Principal{admin, alice, worker}) {
		t.Fatalf("principal sort failed across kinds: %+v", all)
	}
	filtered, err := s.ListPrincipals(ctx, bearer, "red", access.PageRequest[identity.Principal]{})
	mustOK(t, err)
	if len(filtered.Items) != 2 || filtered.Items[0].Principal != alice || filtered.Items[1].Principal != worker {
		t.Fatalf("namespace filter changed authorization or returned wrong principals: %+v", filtered)
	}
	_, err = s.ListPrincipals(ctx, bearer, "", access.PageRequest[identity.Principal]{Size: 101})
	wantError(t, err, access.ErrInvalidArgument)

	one := access.PageRequest[string]{Size: 1}
	ns, err := s.ListNamespaces(ctx, bearer, one)
	mustOK(t, err)
	if !slices.Equal(ns.Items, []string{"blue"}) || ns.Next != "blue" {
		t.Fatalf("bad first namespace page: %+v", ns)
	}
	ns, err = s.ListNamespaces(ctx, bearer, access.PageRequest[string]{Size: 1, After: ns.Next})
	mustOK(t, err)
	if !slices.Equal(ns.Items, []string{"red"}) || ns.Next != "" {
		t.Fatalf("bad final namespace page: %+v", ns)
	}
	detail, err := s.GetPrincipal(ctx, bearer, alice, one, one)
	mustOK(t, err)
	ids := []string{first.Receipt.Event.Result.Credential.ID, second.Receipt.Event.Result.Credential.ID}
	slices.Sort(ids)
	if detail.Principal != alice || !detail.Enabled || detail.AccessAdmin || len(detail.Assignments.Items) != 1 || detail.Assignments.Items[0].Namespace != "blue" ||
		detail.Assignments.Next != "blue" || len(detail.Credentials.Items) != 1 || detail.Credentials.Items[0].ID != ids[0] || detail.Credentials.Next != ids[0] {
		t.Fatalf("bad bookmarked principal detail: %+v", detail)
	}
	tail, err := s.GetPrincipal(ctx, bearer, alice, access.PageRequest[string]{After: detail.Assignments.Next, Size: 1}, access.PageRequest[string]{After: detail.Credentials.Next, Size: 1})
	mustOK(t, err)
	if len(tail.Assignments.Items) != 1 || tail.Assignments.Items[0].Namespace != "red" || tail.Assignments.Next != "" ||
		len(tail.Credentials.Items) != 1 || tail.Credentials.Items[0].ID != ids[1] || tail.Credentials.Next != "" {
		t.Fatalf("wrong detail tail: %+v", tail)
	}
	red, err := s.GetNamespace(ctx, bearer, "red", access.PageRequest[identity.Principal]{Size: 1})
	mustOK(t, err)
	if red.Name != "red" || len(red.Assignments.Items) != 1 || red.Assignments.Items[0] != (access.Assignment{Principal: alice, Namespace: "red", Role: access.Operator}) || red.Assignments.Next != alice {
		t.Fatalf("wrong namespace detail: %+v", red)
	}
	red, err = s.GetNamespace(ctx, bearer, "red", access.PageRequest[identity.Principal]{After: red.Assignments.Next, Size: 1})
	mustOK(t, err)
	if len(red.Assignments.Items) != 1 || red.Assignments.Items[0] != (access.Assignment{Principal: worker, Namespace: "red", Role: access.Member}) || red.Assignments.Next != (identity.Principal{}) {
		t.Fatalf("wrong namespace tail: %+v", red)
	}

	var last int64
	for _, expected := range []string{"bootstrap", "create-workload", "create-user", "create-red", "alice-red", "create-blue", "alice-blue", "worker-red", "alice-first", "alice-second"} {
		audit, err := s.ListAudit(ctx, bearer, access.PageRequest[int64]{After: last, Size: 1})
		mustOK(t, err)
		if len(audit.Items) != 1 || audit.Items[0].Key.RequestID != expected || audit.Items[0].Sequence <= last ||
			(expected != "alice-second" && audit.Next != audit.Items[0].Sequence) || (expected == "alice-second" && audit.Next != 0) {
			t.Fatalf("wrong audit order at %q: %+v", expected, audit)
		}
		last = audit.Items[0].Sequence
	}

	_, err = s.GetPrincipal(ctx, first.Bearer, alice, one, one)
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.ListPrincipals(ctx, first.Bearer, "red", onePrincipal)
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.GetNamespace(ctx, first.Bearer, "red", onePrincipal)
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.ListNamespaces(ctx, first.Bearer, one)
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.ListAudit(ctx, first.Bearer, access.PageRequest[int64]{})
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.GetManagementReceipt(ctx, first.Bearer, decoded(first.Receipt.Event.Key))
	wantError(t, err, access.ErrPermissionDenied)
	_, err = s.SetAssignment(ctx, first.Bearer, "operator-write", alice, "red", access.Member)
	wantError(t, err, access.ErrPermissionDenied)

	_, err = s.SetAdmin(ctx, bearer, "grant-admin", alice, new(true))
	mustOK(t, err)
	_, err = s.GetPrincipal(ctx, first.Bearer, alice, one, one)
	mustOK(t, err)
	_, err = s.SetAdmin(ctx, bearer, "grant-admin", alice, new(false))
	wantError(t, err, access.ErrConflict)
	_, err = s.SetAdmin(ctx, bearer, "take-admin", alice, new(false))
	mustOK(t, err)
	_, err = s.GetManagementReceipt(ctx, first.Bearer, decoded(first.Receipt.Event.Key))
	wantError(t, err, access.ErrPermissionDenied)
	admission, err := s.Admit(ctx, first.Bearer, "red")
	mustOK(t, err)
	if admission.Role != access.Operator || admission.AccessAdmin {
		t.Fatalf("admin demotion changed namespace policy: %+v", admission)
	}
}
