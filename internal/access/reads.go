package access

import (
	"context"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *Store) ListPrincipals(ctx context.Context, bearer, namespace string, page PageRequest[identity.Principal]) (Page[PrincipalMetadata, identity.Principal], error) {
	return adminRead(ctx, s, bearer, func(r Reader) (Page[PrincipalMetadata, identity.Principal], error) {
		if !validPrincipalCursor(page.After) || (namespace != "" && !identity.ValidNamespace(namespace)) {
			return Page[PrincipalMetadata, identity.Principal]{}, ErrInvalidArgument
		}
		return queryPage(page.Size, func(p PrincipalMetadata) identity.Principal { return p.Principal }, func(limit int) ([]PrincipalMetadata, error) {
			return r.Principals(ctx, namespace, page.After, limit)
		})
	})
}

func (s *Store) ListNamespaces(ctx context.Context, bearer string, page PageRequest[string]) (Page[string, string], error) {
	return adminRead(ctx, s, bearer, func(r Reader) (Page[string, string], error) {
		if page.After != "" && !identity.ValidNamespace(page.After) {
			return Page[string, string]{}, ErrInvalidArgument
		}
		return queryPage(page.Size, func(name string) string { return name }, func(limit int) ([]string, error) {
			return r.Namespaces(ctx, page.After, limit)
		})
	})
}

func (s *Store) GetPrincipal(ctx context.Context, bearer string, p identity.Principal, assignments, credentials PageRequest[string]) (PrincipalDetail, error) {
	return adminRead(ctx, s, bearer, func(r Reader) (PrincipalDetail, error) {
		if !validPrincipal(p) || (assignments.After != "" && !identity.ValidNamespace(assignments.After)) ||
			(credentials.After != "" && !validText(credentials.After, 128)) {
			return PrincipalDetail{}, ErrInvalidArgument
		}
		principal, err := r.Principal(ctx, p)
		if err != nil {
			return PrincipalDetail{}, err
		}
		a, err := queryPage(assignments.Size, func(a Assignment) string { return a.Namespace }, func(limit int) ([]Assignment, error) {
			return r.PrincipalAssignments(ctx, p, assignments.After, limit)
		})
		if err != nil {
			return PrincipalDetail{}, err
		}
		c, err := queryPage(credentials.Size, func(c CredentialMetadata) string { return c.ID }, func(limit int) ([]CredentialMetadata, error) {
			return r.PrincipalCredentials(ctx, p, credentials.After, limit)
		})
		if err != nil {
			return PrincipalDetail{}, err
		}
		return PrincipalDetail{PrincipalMetadata: principal, Assignments: a, Credentials: c}, nil
	})
}

func (s *Store) GetNamespace(ctx context.Context, bearer, name string, page PageRequest[identity.Principal]) (NamespaceDetail, error) {
	return adminRead(ctx, s, bearer, func(r Reader) (NamespaceDetail, error) {
		if !identity.ValidNamespace(name) || !validPrincipalCursor(page.After) {
			return NamespaceDetail{}, ErrInvalidArgument
		}
		exists, err := r.NamespaceExists(ctx, name)
		if err != nil {
			return NamespaceDetail{}, err
		}
		if !exists {
			return NamespaceDetail{}, ErrNotFound
		}
		a, err := queryPage(page.Size, func(a Assignment) identity.Principal { return a.Principal }, func(limit int) ([]Assignment, error) {
			return r.NamespaceAssignments(ctx, name, page.After, limit)
		})
		return NamespaceDetail{Name: name, Assignments: a}, err
	})
}

// GetManagementReceipt returns ErrNotFound for an unmatched key. Neither that
// absence nor a read failure resolves whether an interrupted operation failed.
// Decode runs in the authorized read snapshot and must not perform I/O.
func (s *Store) GetManagementReceipt(ctx context.Context, bearer string, decode func() (ReceiptKey, error)) (Receipt, error) {
	return adminRead(ctx, s, bearer, func(r Reader) (Receipt, error) {
		key, err := decode()
		if err != nil {
			return Receipt{}, err
		}
		if !key.valid() {
			return Receipt{}, ErrInvalidArgument
		}
		event, err := r.AuditEvent(ctx, key.RequestID)
		if err != nil {
			return Receipt{}, err
		}
		if event.Key != key {
			return Receipt{}, ErrNotFound
		}
		return Receipt{AuthorityID: s.AuthorityID(), Event: event}, nil
	})
}

func (s *Store) ListAudit(ctx context.Context, bearer string, page PageRequest[int64]) (Page[AuditEvent, int64], error) {
	return adminRead(ctx, s, bearer, func(r Reader) (Page[AuditEvent, int64], error) {
		if page.After < 0 {
			return Page[AuditEvent, int64]{}, ErrInvalidArgument
		}
		return queryPage(page.Size, func(e AuditEvent) int64 { return e.Sequence }, func(limit int) ([]AuditEvent, error) {
			return r.AuditEvents(ctx, page.After, limit)
		})
	})
}

func adminRead[T any](ctx context.Context, s *Store, bearer string, read func(Reader) (T, error)) (T, error) {
	return readSnapshot(ctx, s, bearer, true, func(r Reader, _ Caller) (T, error) { return read(r) })
}

func queryPage[T any, C comparable](size int, cursor func(T) C, query func(int) ([]T, error)) (Page[T, C], error) {
	if size == 0 {
		size = 50
	}
	if size < 0 || size > 100 {
		return Page[T, C]{}, ErrInvalidArgument
	}
	items, err := query(size + 1)
	if err != nil {
		return Page[T, C]{}, err
	}
	out := Page[T, C]{Items: items}
	if len(items) > size {
		clear(items[size:])
		out.Items = items[:size:size]
		out.Next = cursor(items[size-1])
	}
	return out, nil
}

func validPrincipalCursor(p identity.Principal) bool {
	return p == (identity.Principal{}) || validPrincipal(p)
}
