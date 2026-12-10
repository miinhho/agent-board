package access

import (
	"context"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *Store) ListPrincipals(ctx context.Context, bearer, namespace string, page PageRequest[identity.Principal]) (Page[PrincipalMetadata, identity.Principal], error) {
	return adminRead(ctx, s, bearer, func(tx *sql.Tx) (Page[PrincipalMetadata, identity.Principal], error) {
		if !validPrincipalCursor(page.After) || (namespace != "" && !identity.ValidNamespace(namespace)) {
			return Page[PrincipalMetadata, identity.Principal]{}, ErrInvalidArgument
		}
		query := `SELECT p.kind, p.subject_id, p.enabled, p.access_admin FROM access_principals p
WHERE (p.kind, p.subject_id) > (?, ?) ORDER BY p.kind, p.subject_id LIMIT ?`
		args := []any{page.After.Kind, page.After.SubjectID}
		if namespace != "" {
			query = `SELECT p.kind, p.subject_id, p.enabled, p.access_admin
FROM access_assignments a JOIN access_principals p ON (p.kind, p.subject_id) = (a.kind, a.subject_id)
WHERE a.namespace = ? AND (a.kind, a.subject_id) > (?, ?) ORDER BY a.kind, a.subject_id LIMIT ?`
			args = []any{namespace, page.After.Kind, page.After.SubjectID}
		}
		return queryPage(ctx, tx, page.Size, scanPrincipal, func(p PrincipalMetadata) identity.Principal { return p.Principal }, query, args...)
	})
}

func (s *Store) ListNamespaces(ctx context.Context, bearer string, page PageRequest[string]) (Page[string, string], error) {
	return adminRead(ctx, s, bearer, func(tx *sql.Tx) (Page[string, string], error) {
		if page.After != "" && !identity.ValidNamespace(page.After) {
			return Page[string, string]{}, ErrInvalidArgument
		}
		return queryPage(ctx, tx, page.Size, func(r scanner) (string, error) {
			var name string
			err := r.Scan(&name)
			return name, err
		}, func(name string) string { return name }, `SELECT name FROM access_namespaces WHERE name > ? ORDER BY name LIMIT ?`, page.After)
	})
}

func (s *Store) GetPrincipal(ctx context.Context, bearer string, p identity.Principal, assignments, credentials PageRequest[string]) (PrincipalDetail, error) {
	return adminRead(ctx, s, bearer, func(tx *sql.Tx) (PrincipalDetail, error) {
		if !validPrincipal(p) || (assignments.After != "" && !identity.ValidNamespace(assignments.After)) ||
			(credentials.After != "" && !validText(credentials.After, 128)) {
			return PrincipalDetail{}, ErrInvalidArgument
		}
		principal, err := scanPrincipal(tx.QueryRowContext(ctx, `SELECT kind, subject_id, enabled, access_admin
FROM access_principals WHERE kind = ? AND subject_id = ?`, p.Kind, p.SubjectID))
		if err != nil {
			return PrincipalDetail{}, notFound(err)
		}
		a, err := queryPage(ctx, tx, assignments.Size, scanAssignment, func(a Assignment) string { return a.Namespace }, `
SELECT namespace, kind, subject_id, role FROM access_assignments
WHERE kind = ? AND subject_id = ? AND namespace > ? ORDER BY namespace LIMIT ?`, p.Kind, p.SubjectID, assignments.After)
		if err != nil {
			return PrincipalDetail{}, err
		}
		c, err := queryPage(ctx, tx, credentials.Size, scanCredential, func(c CredentialMetadata) string { return c.ID }, `SELECT `+credentialColumns+`
FROM access_credentials WHERE kind = ? AND subject_id = ? AND id > ? ORDER BY id LIMIT ?`, p.Kind, p.SubjectID, credentials.After)
		if err != nil {
			return PrincipalDetail{}, err
		}
		return PrincipalDetail{PrincipalMetadata: principal, Assignments: a, Credentials: c}, nil
	})
}

func (s *Store) GetNamespace(ctx context.Context, bearer, name string, page PageRequest[identity.Principal]) (NamespaceDetail, error) {
	return adminRead(ctx, s, bearer, func(tx *sql.Tx) (NamespaceDetail, error) {
		if !identity.ValidNamespace(name) || !validPrincipalCursor(page.After) {
			return NamespaceDetail{}, ErrInvalidArgument
		}
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM access_namespaces WHERE name = ?)`, name).Scan(&exists); err != nil {
			return NamespaceDetail{}, err
		}
		if !exists {
			return NamespaceDetail{}, ErrNotFound
		}
		a, err := queryPage(ctx, tx, page.Size, scanAssignment, func(a Assignment) identity.Principal { return a.Principal }, `
SELECT namespace, kind, subject_id, role FROM access_assignments
WHERE namespace = ? AND (kind, subject_id) > (?, ?) ORDER BY kind, subject_id LIMIT ?`, name, page.After.Kind, page.After.SubjectID)
		if err != nil {
			return NamespaceDetail{}, err
		}
		return NamespaceDetail{Name: name, Assignments: a}, nil
	})
}

// GetManagementReceipt returns ErrNotFound for an unmatched key. Neither that
// absence nor a read failure resolves whether an interrupted operation failed.
// Decode runs in the authorized read snapshot and must not perform I/O.
func (s *Store) GetManagementReceipt(ctx context.Context, bearer string, decode func() (ReceiptKey, error)) (Receipt, error) {
	return adminRead(ctx, s, bearer, func(tx *sql.Tx) (Receipt, error) {
		key, err := decode()
		if err != nil {
			return Receipt{}, err
		}
		if !key.valid() {
			return Receipt{}, ErrInvalidArgument
		}
		event, err := findAudit(ctx, tx, key.RequestID)
		if err != nil {
			return Receipt{}, notFound(err)
		}
		if event.Key != key {
			return Receipt{}, ErrNotFound
		}
		return Receipt{AuthorityID: s.id, Event: event}, nil
	})
}

func (s *Store) ListAudit(ctx context.Context, bearer string, page PageRequest[int64]) (Page[AuditEvent, int64], error) {
	return adminRead(ctx, s, bearer, func(tx *sql.Tx) (Page[AuditEvent, int64], error) {
		if page.After < 0 {
			return Page[AuditEvent, int64]{}, ErrInvalidArgument
		}
		return queryPage(ctx, tx, page.Size, scanAudit, func(e AuditEvent) int64 { return e.Sequence }, `SELECT `+auditColumns+`
FROM access_audit WHERE sequence > ? ORDER BY sequence LIMIT ?`, page.After)
	})
}

func adminRead[T any](ctx context.Context, s *Store, bearer string, read func(*sql.Tx) (T, error)) (T, error) {
	return readSnapshot(ctx, s, bearer, true, func(tx *sql.Tx, _ Caller) (T, error) { return read(tx) })
}

func queryPage[T any, C comparable](ctx context.Context, tx *sql.Tx, size int, scan func(scanner) (T, error), cursor func(T) C, query string, args ...any) (Page[T, C], error) {
	if size == 0 {
		size = 50
	}
	if size < 0 || size > 100 {
		return Page[T, C]{}, ErrInvalidArgument
	}
	rows, err := tx.QueryContext(ctx, query, append(args, size+1)...)
	if err != nil {
		return Page[T, C]{}, err
	}
	defer func() { _ = rows.Close() }()
	var out Page[T, C]
	for len(out.Items) < size && rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return Page[T, C]{}, err
		}
		out.Items = append(out.Items, item)
	}
	if rows.Next() {
		out.Next = cursor(out.Items[len(out.Items)-1])
	}
	return out, rows.Err()
}

func scanPrincipal(row scanner) (PrincipalMetadata, error) {
	var p PrincipalMetadata
	err := row.Scan(&p.Principal.Kind, &p.Principal.SubjectID, &p.Enabled, &p.AccessAdmin)
	return p, err
}

func scanAssignment(row scanner) (Assignment, error) {
	var a Assignment
	err := row.Scan(&a.Namespace, &a.Principal.Kind, &a.Principal.SubjectID, &a.Role)
	return a, err
}

func validPrincipalCursor(p identity.Principal) bool {
	return p == (identity.Principal{}) || validPrincipal(p)
}

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
