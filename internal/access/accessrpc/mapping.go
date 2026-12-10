package accessrpc

import (
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func decodePrincipal(p *accessv1.PrincipalKey) identity.Principal {
	if p == nil {
		return identity.Principal{}
	}
	kind := identity.Kind("invalid") // A supplied invalid cursor is not an absent cursor.
	switch p.GetKind() {
	case accessv1.PrincipalKind_PRINCIPAL_KIND_USER:
		kind = identity.User
	case accessv1.PrincipalKind_PRINCIPAL_KIND_WORKLOAD:
		kind = identity.Workload
	}
	return identity.Principal{Kind: kind, SubjectID: p.GetSubjectId()}
}

func encodePrincipal(p identity.Principal) *accessv1.PrincipalKey {
	if p == (identity.Principal{}) {
		return nil
	}
	var kind accessv1.PrincipalKind
	switch p.Kind {
	case identity.User:
		kind = accessv1.PrincipalKind_PRINCIPAL_KIND_USER
	case identity.Workload:
		kind = accessv1.PrincipalKind_PRINCIPAL_KIND_WORKLOAD
	}
	return &accessv1.PrincipalKey{Kind: kind, SubjectId: p.SubjectID}
}

func decodeRole(role accessv1.NamespaceRole) access.Role {
	switch role {
	case accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER:
		return access.Member
	case accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR:
		return access.Operator
	default:
		return ""
	}
}

func encodeRole(role access.Role) accessv1.NamespaceRole {
	switch role {
	case access.Member:
		return accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER
	case access.Operator:
		return accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR
	default:
		return accessv1.NamespaceRole_NAMESPACE_ROLE_UNSPECIFIED
	}
}

var assignmentStates = [...]access.AssignmentState{
	accessv1.AssignmentState_ASSIGNMENT_STATE_UNASSIGNED: access.AssignmentUnassigned,
	accessv1.AssignmentState_ASSIGNMENT_STATE_MEMBER:     access.AssignmentMember,
	accessv1.AssignmentState_ASSIGNMENT_STATE_OPERATOR:   access.AssignmentOperator,
}

func decodeAssignmentState(state *accessv1.AssignmentState) *access.AssignmentState {
	if state == nil {
		return nil
	}
	if *state <= 0 || int(*state) >= len(assignmentStates) {
		return new(access.AssignmentState)
	}
	return new(assignmentStates[*state])
}

func encodeAssignmentState(state *access.AssignmentState) *accessv1.AssignmentState {
	if state != nil {
		for i, value := range assignmentStates {
			if value == *state {
				return new(accessv1.AssignmentState(i))
			}
		}
	}
	return nil
}

var operations = [...]access.Operation{
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_BOOTSTRAP:         access.OpBootstrap,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_CREATE_PRINCIPAL:  access.OpCreatePrincipal,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_DISABLE_PRINCIPAL: access.OpDisablePrincipal,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_CREATE_NAMESPACE:  access.OpCreateNamespace,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_SET_ASSIGNMENT:    access.OpSetAssignment,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_REMOVE_ASSIGNMENT: access.OpRemoveAssignment,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_SET_ADMIN:         access.OpSetAdmin,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_ISSUE_CREDENTIAL:  access.OpIssueCredential,
	accessv1.ManagementOperation_MANAGEMENT_OPERATION_REVOKE_CREDENTIAL: access.OpRevokeCredential,
}

func decodeReceiptKey(in *accessv1.ManagementReceiptKey) (access.ReceiptKey, error) {
	wireOp := in.GetOperation()
	if wireOp <= 0 || int(wireOp) >= len(operations) {
		return access.ReceiptKey{}, access.ErrInvalidArgument
	}
	key := access.ReceiptKey{RequestID: in.GetRequestId(), Operation: operations[wireOp]}
	switch target := in.GetTarget().GetTarget().(type) {
	case *accessv1.ManagementTarget_Principal:
		switch key.Operation {
		case access.OpCreatePrincipal, access.OpDisablePrincipal, access.OpIssueCredential, access.OpSetAdmin:
			key.Target.Principal = decodePrincipal(target.Principal)
			return key, nil
		}
	case *accessv1.ManagementTarget_Namespace:
		if key.Operation == access.OpCreateNamespace {
			key.Target.Namespace = target.Namespace
			return key, nil
		}
	case *accessv1.ManagementTarget_Assignment:
		if key.Operation == access.OpSetAssignment || key.Operation == access.OpRemoveAssignment {
			key.Target.Principal = decodePrincipal(target.Assignment.GetPrincipal())
			key.Target.Namespace = target.Assignment.GetNamespace()
			return key, nil
		}
	case *accessv1.ManagementTarget_Credential:
		if key.Operation == access.OpBootstrap || key.Operation == access.OpRevokeCredential {
			key.Target.Principal = decodePrincipal(target.Credential.GetPrincipal())
			key.Target.CredentialID = target.Credential.GetCredentialId()
			return key, nil
		}
	}
	return access.ReceiptKey{}, access.ErrInvalidArgument
}

func encodeReceiptKey(in access.ReceiptKey) *accessv1.ManagementReceiptKey {
	key := &accessv1.ManagementReceiptKey{RequestId: in.RequestID, Target: &accessv1.ManagementTarget{}}
	for i, op := range operations {
		if op == in.Operation {
			key.Operation = accessv1.ManagementOperation(i)
			break
		}
	}
	p := encodePrincipal(in.Target.Principal)
	switch {
	case in.Target.CredentialID != "":
		key.Target.Target = &accessv1.ManagementTarget_Credential{Credential: &accessv1.CredentialTarget{Principal: p, CredentialId: in.Target.CredentialID}}
	case p != nil && in.Target.Namespace != "":
		key.Target.Target = &accessv1.ManagementTarget_Assignment{Assignment: &accessv1.AssignmentTarget{Principal: p, Namespace: in.Target.Namespace}}
	case p != nil:
		key.Target.Target = &accessv1.ManagementTarget_Principal{Principal: p}
	default:
		key.Target.Target = &accessv1.ManagementTarget_Namespace{Namespace: in.Target.Namespace}
	}
	return key
}

func encodePrincipalMetadata(p access.PrincipalMetadata) *accessv1.PrincipalMetadata {
	return &accessv1.PrincipalMetadata{Principal: encodePrincipal(p.Principal), Enabled: p.Enabled, AccessAdmin: p.AccessAdmin}
}

func encodeAssignment(a access.Assignment) *accessv1.Assignment {
	return &accessv1.Assignment{Principal: encodePrincipal(a.Principal), Namespace: a.Namespace, Role: encodeRole(a.Role)}
}

func encodeCredential(c access.CredentialMetadata) *accessv1.CredentialMetadata {
	return &accessv1.CredentialMetadata{
		Id: c.ID, Label: c.Label, IssuedAt: encodeTime(c.IssuedAt), ExpiresAt: encodeTime(c.ExpiresAt), RevokedAt: encodeTime(c.RevokedAt),
	}
}

func encodeTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func encodeReceipt(r access.Receipt) *accessv1.ManagementReceipt {
	return &accessv1.ManagementReceipt{AuthorityId: r.AuthorityID, Event: encodeEvent(r.Event)}
}

func encodeEvent(e access.AuditEvent) *accessv1.AuditEvent {
	result := &accessv1.ManagementResult{
		AssignmentRole: encodeRole(e.Result.Role), PreviousAssignment: encodeAssignmentState(e.Result.PreviousAssignment),
		ResultingAssignment: encodeAssignmentState(e.Result.ResultingAssignment),
	}
	if e.Key.Operation == access.OpSetAdmin || e.Key.Operation == access.OpBootstrap {
		result.AccessAdmin = new(e.Result.AccessAdmin)
	}
	if e.Result.Credential != nil {
		result.Credential = encodeCredential(*e.Result.Credential)
	}
	out := &accessv1.AuditEvent{Sequence: e.Sequence, Key: encodeReceiptKey(e.Key), Actor: encodePrincipal(e.Actor), OccurredAt: encodeTime(e.At), Result: result}
	if e.ActorCredentialID != "" {
		out.ActorCredentialId = new(e.ActorCredentialID)
	}
	return out
}

func project[T, U any](items []T, encode func(T) U) []U {
	if len(items) == 0 {
		return nil
	}
	out := make([]U, len(items))
	for i, item := range items {
		out[i] = encode(item)
	}
	return out
}
