package access

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

const schema = `
CREATE TABLE access_authority (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    id TEXT NOT NULL
) STRICT;
INSERT INTO access_authority VALUES (1, lower(hex(randomblob(16))));
CREATE TABLE access_principals (
    kind TEXT NOT NULL CHECK (kind IN ('user', 'workload')),
    subject_id TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    access_admin INTEGER NOT NULL DEFAULT 0 CHECK (access_admin = 0 OR (access_admin = 1 AND kind = 'user')),
    PRIMARY KEY (kind, subject_id)
) STRICT;
CREATE INDEX access_enabled_admins ON access_principals (kind, subject_id) WHERE enabled = 1 AND access_admin = 1;
CREATE TABLE access_namespaces (
    name TEXT NOT NULL PRIMARY KEY
) STRICT;
CREATE TABLE access_assignments (
    namespace TEXT NOT NULL REFERENCES access_namespaces(name),
    kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('member', 'operator')),
    PRIMARY KEY (namespace, kind, subject_id),
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
) STRICT;
CREATE INDEX access_assignments_by_principal ON access_assignments (kind, subject_id, namespace);
CREATE TABLE access_credentials (
    id TEXT NOT NULL PRIMARY KEY,
    kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    digest BLOB NOT NULL UNIQUE CHECK (length(digest) = 32),
    label TEXT NOT NULL,
    issued_at INTEGER NOT NULL,
    expires_at INTEGER CHECK (expires_at > issued_at),
    revoked_at INTEGER,
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
) STRICT;
CREATE INDEX access_credentials_by_principal ON access_credentials (kind, subject_id, id);
CREATE INDEX access_nonexpiring_credentials ON access_credentials (kind, subject_id) WHERE expires_at IS NULL AND revoked_at IS NULL;
CREATE TABLE access_audit (
    sequence INTEGER PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    principal_kind TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    credential_id TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    result TEXT NOT NULL,
    FOREIGN KEY (actor_kind, actor_id) REFERENCES access_principals(kind, subject_id)
) STRICT;
CREATE TABLE access_bootstrap (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    request_id TEXT NOT NULL REFERENCES access_audit(request_id)
) STRICT;
`

type Store struct {
	db  *sql.DB
	id  string
	now func() time.Time
}

// OpenSQLite opens a provisioned store or creates a fresh authority. Do not
// use it to start an installed Access service.
func OpenSQLite(ctx context.Context, path string) (*Store, error) {
	if path == "" || path == ":memory:" {
		return nil, ErrInvalidArgument
	}
	db, err := schemainit.OpenSQLite(ctx, path, "access", schema)
	if err != nil {
		return nil, fmt.Errorf("open access store: %w", err)
	}
	id, err := readAuthorityID(ctx, db)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &Store{db: db, id: id, now: time.Now}, nil
}

// OpenInstalledSQLite opens an existing Access store bound to the caller's
// independently pinned authority ID. The caller must supply a path in a
// validated, pinned parent directory with a daemon-exclusive SQLite namespace
// (database and sidecars), and must preserve that custody while the store is open.
// It does not create or repair a database, or enroll an administrator.
func OpenInstalledSQLite(ctx context.Context, path, expectedAuthorityID string) (*Store, error) {
	if path == "" || path == ":memory:" || expectedAuthorityID == "" {
		return nil, ErrInvalidArgument
	}
	db, err := schemainit.OpenExistingSQLite(ctx, path, "access", func(ctx context.Context, conn schemainit.Conn) error {
		id, err := readAuthorityID(ctx, conn)
		if err != nil {
			return err
		}
		if id != expectedAuthorityID {
			return ErrAuthorityMismatch
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("open installed access store: %w", err)
	}
	return &Store{db: db, id: expectedAuthorityID, now: time.Now}, nil
}

func readAuthorityID(ctx context.Context, conn schemainit.Conn) (string, error) {
	var id string
	if err := conn.QueryRowContext(ctx, `SELECT id FROM access_authority WHERE singleton = 1`).Scan(&id); err != nil {
		return "", fmt.Errorf("read access authority ID: %w", err)
	}
	return id, nil
}

func (s *Store) Close() error        { return s.db.Close() }
func (s *Store) AuthorityID() string { return s.id }

func (s *Store) GetCaller(ctx context.Context, bearer string) (CallerSnapshot, error) {
	return readSnapshot(ctx, s, bearer, false, func(tx *sql.Tx, caller Caller) (CallerSnapshot, error) {
		rows, err := tx.QueryContext(ctx, `SELECT namespace, role FROM access_assignments
WHERE kind = ? AND subject_id = ? ORDER BY namespace`, caller.Principal.Kind, caller.Principal.SubjectID)
		if err != nil {
			return CallerSnapshot{}, err
		}
		defer func() { _ = rows.Close() }()
		out := CallerSnapshot{Caller: caller}
		for rows.Next() {
			item := Assignment{Principal: caller.Principal}
			if err := rows.Scan(&item.Namespace, &item.Role); err != nil {
				return CallerSnapshot{}, err
			}
			out.Assignments = append(out.Assignments, item)
		}
		return out, rows.Err()
	})
}

func (s *Store) Admit(ctx context.Context, bearer, namespace string) (Admission, error) {
	return readSnapshot(ctx, s, bearer, false, func(tx *sql.Tx, caller Caller) (Admission, error) {
		role, err := namespaceRole(ctx, tx, namespace, caller.Principal)
		if err != nil {
			return Admission{}, err
		}
		return Admission{Caller: caller, Namespace: namespace, Role: role}, nil
	})
}

// CheckPushCredential rechecks an exact credential bound to a Gateway push.
// Its result cannot authenticate a caller or grant a task or destination.
func (s *Store) CheckPushCredential(ctx context.Context, authority string, owner identity.Actor, credentialID string) error {
	if authority != s.id {
		return ErrAuthorityMismatch
	}
	if !identity.ValidNamespace(owner.Namespace) || !validPrincipal(owner.Principal) || !validText(credentialID, 128) {
		return ErrInvalidArgument
	}
	var expires sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT c.expires_at FROM access_credentials c
JOIN access_principals p ON (p.kind, p.subject_id) = (c.kind, c.subject_id)
JOIN access_assignments a ON (a.kind, a.subject_id) = (c.kind, c.subject_id)
WHERE c.id = ? AND c.kind = ? AND c.subject_id = ? AND a.namespace = ?
  AND c.revoked_at IS NULL AND p.enabled = 1`,
		credentialID, owner.Kind, owner.SubjectID, owner.Namespace).Scan(&expires)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrPermissionDenied
	}
	if err == nil && expires.Valid && !s.now().Before(fromUnixNano(expires.Int64)) {
		return ErrPermissionDenied
	}
	return err
}

func namespaceRole(ctx context.Context, tx *sql.Tx, namespace string, p identity.Principal) (Role, error) {
	if !identity.ValidNamespace(namespace) {
		return "", ErrInvalidArgument
	}
	var role Role
	err := tx.QueryRowContext(ctx, `SELECT role FROM access_assignments
WHERE namespace = ? AND kind = ? AND subject_id = ?`, namespace, p.Kind, p.SubjectID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrPermissionDenied
	}
	return role, err
}

func readSnapshot[T any](ctx context.Context, s *Store, bearer string, admin bool, read func(*sql.Tx, Caller) (T, error)) (T, error) {
	var zero T
	digest, ok := bearerDigest(bearer)
	if !ok {
		return zero, ErrUnauthenticated
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer func() { _ = tx.Rollback() }()
	caller, err := s.authenticate(ctx, tx, digest)
	if err != nil {
		return zero, err
	}
	if admin && !caller.AccessAdmin {
		return zero, ErrPermissionDenied
	}
	out, err := read(tx, caller)
	if err != nil {
		return zero, err
	}
	return out, nil
}

func (s *Store) authenticate(ctx context.Context, tx *sql.Tx, digest [sha256.Size]byte) (Caller, error) {
	caller := Caller{AuthorityID: s.id}
	var expires sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT p.kind, p.subject_id, p.access_admin, c.id, c.expires_at
FROM access_credentials c JOIN access_principals p ON (p.kind, p.subject_id) = (c.kind, c.subject_id)
WHERE c.digest = ? AND c.revoked_at IS NULL AND p.enabled = 1`, digest[:]).Scan(
		&caller.Principal.Kind, &caller.Principal.SubjectID, &caller.AccessAdmin, &caller.CredentialID, &expires,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Caller{}, ErrUnauthenticated
	}
	if err != nil {
		return Caller{}, err
	}
	if expires.Valid && !s.now().Before(fromUnixNano(expires.Int64)) {
		return Caller{}, ErrUnauthenticated
	}
	return caller, nil
}

const bearerBytes = 32

var bearerEncoding = base64.RawURLEncoding.Strict()

func bearerDigest(bearer string) ([sha256.Size]byte, bool) {
	var raw [bearerBytes]byte
	if len(bearer) != bearerEncoding.EncodedLen(len(raw)) {
		return [sha256.Size]byte{}, false
	}
	if n, err := bearerEncoding.Decode(raw[:], []byte(bearer)); err != nil || n != len(raw) {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256([]byte(bearer)), true
}

// GenerateBearer prepares a bearer for issuance or offline staging, not an
// accepted credential. It becomes usable only when its verifier commits.
func GenerateBearer() string {
	var raw [bearerBytes]byte
	rand.Read(raw[:])
	return bearerEncoding.EncodeToString(raw[:])
}

func credentialID() string {
	var raw [16]byte
	rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}

func fromUnixNano(n int64) time.Time { return time.Unix(0, n).UTC() }

func optionalTime(n sql.NullInt64) time.Time {
	if !n.Valid {
		return time.Time{}
	}
	return fromUnixNano(n.Int64)
}
