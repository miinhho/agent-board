package access

import (
	"context"
	"encoding/base64"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type InboxAdmission struct {
	AuthorityID string
	Actor       identity.Actor
	Role        Role
}

func (s *Store) AdmitInbox(ctx context.Context, bearer, namespace string) (InboxAdmission, error) {
	admitted, err := s.Admit(ctx, bearer, namespace)
	if err != nil {
		return InboxAdmission{}, err
	}
	return InboxAdmission{AuthorityID: admitted.AuthorityID, Actor: identity.Actor{Namespace: admitted.Namespace, Principal: admitted.Principal}, Role: admitted.Role}, nil
}

type InboxCaller struct {
	AuthorityID string
	Principal   identity.Principal
	Namespaces  []string
}

func (s *Store) GetInboxCaller(ctx context.Context, bearer string) (InboxCaller, error) {
	caller, err := s.GetCaller(ctx, bearer)
	if err != nil {
		return InboxCaller{}, err
	}
	out := InboxCaller{AuthorityID: caller.AuthorityID, Principal: caller.Principal}
	if len(caller.Assignments) > 0 {
		out.Namespaces = make([]string, len(caller.Assignments))
		for i, a := range caller.Assignments {
			out.Namespaces[i] = a.Namespace
		}
	}
	return out, nil
}

func (s *Store) ListInboxWorkloads(ctx context.Context, bearer, namespace string, page PageRequest[string]) (Page[string, string], error) {
	return readInboxOperator(ctx, s, bearer, namespace, func(r Reader) (Page[string, string], error) {
		after, err := inboxWorkloadCursor(namespace, page.After)
		if err != nil {
			return Page[string, string]{}, err
		}
		return queryPage(page.Size, func(id string) string {
			return base64.RawURLEncoding.EncodeToString([]byte(inboxWorkloadCursorPrefix + namespace + "\x00" + id))
		}, func(limit int) ([]string, error) {
			return r.EnabledWorkloads(ctx, namespace, after, limit)
		})
	})
}

const inboxWorkloadCursorPrefix = "inbox-workloads-v1\x00"

// A cursor supplies only a seek key after the operator and namespace are authorized.
func inboxWorkloadCursor(namespace, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	prefix := inboxWorkloadCursorPrefix + namespace + "\x00"
	if len(token) > base64.RawURLEncoding.EncodedLen(len(prefix)+maxSubjectIDBytes) || strings.ContainsAny(token, "\r\n") {
		return "", ErrInvalidArgument
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil {
		return "", ErrInvalidArgument
	}
	id, ok := strings.CutPrefix(string(raw), prefix)
	if !ok || !validText(id, maxSubjectIDBytes) {
		return "", ErrInvalidArgument
	}
	return id, nil
}
func (s *Store) AdmitInboxRegistration(ctx context.Context, bearer, namespace, workloadID string) (identity.Actor, error) {
	return readInboxOperator(ctx, s, bearer, namespace, func(r Reader) (identity.Actor, error) {
		owner := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workloadID}}
		if !validPrincipal(owner.Principal) {
			return identity.Actor{}, ErrInvalidArgument
		}
		enabled, err := r.HasEnabledAssignment(ctx, namespace, owner.Principal)
		if err != nil {
			return identity.Actor{}, err
		}
		if !enabled {
			return identity.Actor{}, ErrPermissionDenied
		}
		return owner, nil
	})
}

func readInboxOperator[T any](ctx context.Context, s *Store, bearer, namespace string, read func(Reader) (T, error)) (T, error) {
	return readSnapshot(ctx, s, bearer, false, func(r Reader, caller Caller) (T, error) {
		var zero T
		if caller.Principal.Kind != identity.User {
			return zero, ErrPermissionDenied
		}
		role, err := namespaceRole(ctx, r, namespace, caller.Principal)
		if err != nil {
			return zero, err
		}
		if role != Operator {
			return zero, ErrPermissionDenied
		}
		return read(r)
	})
}
