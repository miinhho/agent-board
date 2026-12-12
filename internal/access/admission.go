package access

import (
	"context"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const DecisionTimeout = 3 * time.Second

// ScopeSource evaluates the presented bearer against current Access state.
type ScopeSource interface {
	Admit(context.Context, string, string) (Admission, error)
}

// ReadScope rejects a response from a different authority or namespace rather
// than treating it as a decision for the requested scope.
func ReadScope(ctx context.Context, source ScopeSource, authority, bearer, namespace string) (Admission, error) {
	if !identity.ValidNamespace(namespace) {
		return Admission{}, ErrInvalidArgument
	}
	call, cancel := context.WithTimeout(ctx, DecisionTimeout)
	defer cancel()
	admission, err := source.Admit(call, bearer, namespace)
	if call.Err() != nil {
		return Admission{}, call.Err()
	}
	if err != nil {
		return Admission{}, err
	}
	if !admission.MatchesScope(authority, namespace) {
		return Admission{}, ErrAuthorityMismatch
	}
	return admission, nil
}

// ExecutionPairSource checks the live owner and delegated workload together.
type ExecutionPairSource interface {
	AdmitExecutionPair(context.Context, string, string, string, string) (ExecutionPairAdmission, error)
}

func ReadExecutionPair(ctx context.Context, source ExecutionPairSource, authority, token string, owner identity.Actor, workload string) error {
	call, cancel := context.WithTimeout(ctx, DecisionTimeout)
	defer cancel()
	pair, err := source.AdmitExecutionPair(call, token, owner.Namespace, owner.SubjectID, workload)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if call.Err() != nil {
		return call.Err()
	}
	if err != nil {
		return err
	}
	if pair.AuthorityID != authority || pair.Namespace != owner.Namespace || pair.OwnerID != owner.SubjectID || pair.WorkloadID != workload {
		return ErrAuthorityMismatch
	}
	return nil
}

type RegisteredRuntimeAdmission struct {
	AuthorityID, Namespace, OwnerID, CredentialID, WorkloadID string
}

type RegisteredRuntimeSource interface {
	AdmitRegisteredRuntime(context.Context, string, RegisteredRuntimeAdmission) error
}

// AdmitRegisteredRuntime checks the delegated workload and exact originating
// user credential together without returning a principal or credential.
func (s *Store) AdmitRegisteredRuntime(ctx context.Context, bearer string, request RegisteredRuntimeAdmission) error {
	if request.AuthorityID != s.AuthorityID() {
		return ErrAuthorityMismatch
	}
	owner := identity.Actor{
		Namespace: request.Namespace,
		Principal: identity.Principal{Kind: identity.User, SubjectID: request.OwnerID},
	}
	workload := identity.Principal{Kind: identity.Workload, SubjectID: request.WorkloadID}
	if !identity.ValidNamespace(owner.Namespace) || !validPrincipal(owner.Principal) ||
		!validPrincipal(workload) || !validText(request.CredentialID, 128) {
		return ErrInvalidArgument
	}
	_, err := readSnapshot(ctx, s, bearer, false, func(r Reader, caller Caller) (struct{}, error) {
		if caller.Principal != workload {
			return struct{}{}, ErrPermissionDenied
		}
		if _, err := namespaceRole(ctx, r, owner.Namespace, workload); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, s.checkExactCredential(ctx, r, owner, request.CredentialID)
	})
	return err
}

func (a Admission) MatchesScope(authority, namespace string) bool {
	return a.AuthorityID == authority && a.Namespace == namespace && a.Principal.Valid() &&
		a.CredentialID != "" && (a.Role == Member || a.Role == Operator)
}
