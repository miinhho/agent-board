package grpctransport_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"
)

func TestAssignmentCompareAndReplayAcrossAuthorityRestart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	store, otherStore := openStore(t, ctx, path), openStore(t, ctx, path)
	bearer := bootstrap(t, ctx, store)
	authority := store.AuthorityID()
	serverTLS, clientTLS := testTLS(t)
	address, stop := serve(t, store, serverTLS)
	otherAddress, stopOther := serve(t, otherStore, serverTLS)
	conn := dial(t, address, credentials.NewTLS(clientTLS))
	caller, manage := accessv1.NewAccessServiceClient(conn), accessv1.NewAccessManagementServiceClient(conn)
	other := accessv1.NewAccessManagementServiceClient(dial(t, otherAddress, credentials.NewTLS(clientTLS)))
	admin := outgoing(ctx, authority, bearer)
	alice, manager := userKey("alice"), userKey("other-admin")
	for _, p := range []*accessv1.PrincipalKey{alice, manager} {
		_, err := manage.CreatePrincipal(admin, &accessv1.CreatePrincipalRequest{RequestId: "create-" + p.GetSubjectId(), Principal: p})
		check(t, err)
	}
	_, err := manage.SetAdmin(admin, &accessv1.SetAdminRequest{RequestId: "grant-admin", Principal: manager, AccessAdmin: new(true)})
	check(t, err)
	otherCredential := issue(t, manage, admin, manager, "other-admin-token")
	managerCtx := outgoing(ctx, authority, otherCredential.GetBearer())
	managerID := otherCredential.GetReceipt().GetEvent().GetResult().GetCredential().GetId()
	aliceFirst := issue(t, manage, admin, alice, "alice-first")
	aliceSecond := issue(t, manage, admin, alice, "alice-second")
	aliceCtx := outgoing(ctx, authority, aliceFirst.GetBearer())
	operator, member := accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR, accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER
	unassigned := accessv1.AssignmentState_ASSIGNMENT_STATE_UNASSIGNED
	wasOperator := accessv1.AssignmentState_ASSIGNMENT_STATE_OPERATOR
	wasMember := accessv1.AssignmentState_ASSIGNMENT_STATE_MEMBER
	for _, namespace := range []string{"red", "blue"} {
		_, err := manage.CreateNamespace(admin, &accessv1.CreateNamespaceRequest{RequestId: "create-" + namespace, Namespace: namespace})
		check(t, err)
		grant, err := manage.SetAssignmentIfCurrent(admin, &accessv1.SetAssignmentIfCurrentRequest{
			RequestId: "assign-" + namespace, Principal: alice, Namespace: namespace, Role: operator, ExpectedCurrentRole: unassigned,
		})
		check(t, err)
		wantTransition(t, grant.GetReceipt().GetEvent(), "bootstrap-credential", unassigned, wasOperator)
	}
	for _, invalid := range []accessv1.AssignmentState{accessv1.AssignmentState_ASSIGNMENT_STATE_UNSPECIFIED, 99} {
		_, err := manage.SetAssignmentIfCurrent(admin, &accessv1.SetAssignmentIfCurrentRequest{
			RequestId: "invalid", Principal: alice, Namespace: "red", Role: member, ExpectedCurrentRole: invalid,
		})
		wantStatus(t, err, codes.InvalidArgument, "")
	}

	// The intended edit is derived from an authorized operator view. The other
	// writer removes the assignment before the edit reaches the write gate.
	detail, err := manage.GetNamespace(admin, &accessv1.GetNamespaceRequest{Namespace: "red"})
	check(t, err)
	if len(detail.GetAssignments()) != 1 || detail.GetAssignments()[0].GetRole() != operator {
		t.Fatal("initial read did not observe the operator assignment")
	}
	removed, err := other.RemoveAssignment(managerCtx, &accessv1.RemoveAssignmentRequest{RequestId: "remove-first", Principal: alice, Namespace: "red"})
	check(t, err)
	wantTransition(t, removed.GetReceipt().GetEvent(), managerID, wasOperator, unassigned)
	edit := &accessv1.SetAssignmentIfCurrentRequest{RequestId: "stale-downgrade", Principal: alice, Namespace: "red", Role: member, ExpectedCurrentRole: wasOperator}
	_, err = manage.SetAssignmentIfCurrent(admin, edit)
	wantStatus(t, err, codes.FailedPrecondition, "ASSIGNMENT_CHANGED")
	key := &accessv1.ManagementReceiptKey{
		RequestId: edit.GetRequestId(), Operation: accessv1.ManagementOperation_MANAGEMENT_OPERATION_SET_ASSIGNMENT,
		Target: &accessv1.ManagementTarget{Target: &accessv1.ManagementTarget_Assignment{Assignment: &accessv1.AssignmentTarget{Principal: alice, Namespace: "red"}}},
	}
	_, err = manage.GetManagementReceipt(admin, &accessv1.GetManagementReceiptRequest{Key: key})
	wantStatus(t, err, codes.NotFound, "OUTCOME_UNKNOWN")
	current, err := caller.GetCaller(aliceCtx, &accessv1.GetCallerRequest{})
	check(t, err)
	if !slices.Equal(current.GetNamespaces(), []string{"blue"}) {
		t.Fatal("stale role edit silently re-admitted Alice or changed blue")
	}

	_, err = manage.SetAssignmentIfCurrent(admin, &accessv1.SetAssignmentIfCurrentRequest{
		RequestId: "explicit-readmit", Principal: alice, Namespace: "red", Role: operator, ExpectedCurrentRole: unassigned,
	})
	check(t, err)
	edit.RequestId = "committed-downgrade"
	key.RequestId = edit.GetRequestId()
	// Discard the successful response. Only the exact receipt may later prove it.
	_, err = manage.SetAssignmentIfCurrent(admin, edit)
	check(t, err)
	current, err = caller.GetCaller(aliceCtx, &accessv1.GetCallerRequest{})
	check(t, err)
	admissions := current.GetAdmissions()
	if len(admissions) != 2 || admissions[0].GetNamespace() != "blue" || admissions[0].GetRole() != operator ||
		admissions[1].GetNamespace() != "red" || admissions[1].GetRole() != member {
		t.Fatalf("downgrade did not preserve scoped membership: %v", admissions)
	}
	removed, err = other.RemoveAssignment(managerCtx, &accessv1.RemoveAssignmentRequest{RequestId: "remove-later", Principal: alice, Namespace: "red"})
	check(t, err)
	wantTransition(t, removed.GetReceipt().GetEvent(), managerID, wasMember, unassigned)
	_, err = other.RevokeCredential(managerCtx, &accessv1.RevokeCredentialRequest{RequestId: "revoke-first", Principal: alice,
		CredentialId: aliceFirst.GetReceipt().GetEvent().GetResult().GetCredential().GetId()})
	check(t, err)

	stop()
	stopOther()
	check(t, store.Close())
	check(t, otherStore.Close())
	store = openStore(t, ctx, path)
	address, _ = serve(t, store, serverTLS)
	conn = dial(t, address, credentials.NewTLS(clientTLS))
	caller, manage = accessv1.NewAccessServiceClient(conn), accessv1.NewAccessManagementServiceClient(conn)
	_, err = caller.GetCaller(aliceCtx, &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unauthenticated, "", aliceFirst.GetBearer())
	replacement, err := caller.GetCaller(outgoing(ctx, authority, aliceSecond.GetBearer()), &accessv1.GetCallerRequest{})
	check(t, err)
	if !slices.Equal(replacement.GetNamespaces(), []string{"blue"}) {
		t.Fatal("restart did not preserve exact revocation and scoped removal")
	}
	found, err := manage.GetManagementReceipt(admin, &accessv1.GetManagementReceiptRequest{Key: key})
	check(t, err)
	wantTransition(t, found.GetReceipt().GetEvent(), "bootstrap-credential", wasOperator, wasMember)
	replay, err := manage.SetAssignmentIfCurrent(admin, edit)
	check(t, err)
	if !proto.Equal(found.GetReceipt(), replay.GetReceipt()) {
		t.Fatal("exact replay returned a different committed transition")
	}
	for _, expectation := range []accessv1.AssignmentState{wasMember, unassigned} {
		amended := proto.CloneOf(edit)
		amended.ExpectedCurrentRole = expectation
		_, err := manage.SetAssignmentIfCurrent(admin, amended)
		wantStatus(t, err, codes.AlreadyExists, "")
	}
	_, err = manage.SetAssignment(admin, &accessv1.SetAssignmentRequest{
		RequestId: edit.GetRequestId(), Principal: alice, Namespace: "red", Role: member,
	})
	wantStatus(t, err, codes.AlreadyExists, "")
	ns, err := manage.GetNamespace(admin, &accessv1.GetNamespaceRequest{Namespace: "red"})
	check(t, err)
	if len(ns.GetAssignments()) != 0 {
		t.Fatal("exact replay re-applied a historical change")
	}
	_, err = manage.SetAdmin(admin, &accessv1.SetAdminRequest{RequestId: "demote-other-admin", Principal: manager, AccessAdmin: new(false)})
	check(t, err)
	_, err = manage.GetManagementReceipt(managerCtx, &accessv1.GetManagementReceiptRequest{Key: removed.GetReceipt().GetEvent().GetKey()})
	wantStatus(t, err, codes.PermissionDenied, "")
	_, err = manage.RemoveAssignment(managerCtx, &accessv1.RemoveAssignmentRequest{RequestId: "remove-later", Principal: alice, Namespace: "red"})
	wantStatus(t, err, codes.PermissionDenied, "")
}

func wantTransition(t *testing.T, event *accessv1.AuditEvent, credentialID string, before, after accessv1.AssignmentState) {
	t.Helper()
	result := event.GetResult()
	if event.GetActorCredentialId() != credentialID || result.GetPreviousAssignment() != before || result.GetResultingAssignment() != after {
		t.Fatalf("audit did not bind the credential and committed assignment transition: %v", event)
	}
}
