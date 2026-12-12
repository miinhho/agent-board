package access

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// Backend scopes a consistent read snapshot or a serialized, atomic authority
// write. An unsuccessful callback must not commit. No state view outlives it.
// The adapter owns isolation and the order in which writer locks are acquired.
type Backend interface {
	Close() error
	AuthorityID() string
	Read(context.Context, func(Reader) error) error
	Write(context.Context, func(Writer) error) error
}

// Reader provides authority records, not authorization decisions. A missing
// record is ErrNotFound; an empty list is not an error.
type Reader interface {
	CredentialCaller(context.Context, [sha256.Size]byte) (Caller, time.Time, error)
	PushCredentialExpiry(context.Context, identity.Actor, string) (time.Time, error)
	AssignmentsForCaller(context.Context, identity.Principal) ([]Assignment, error)
	AssignmentRole(context.Context, string, identity.Principal) (Role, error)
	HasEnabledAssignment(context.Context, string, identity.Principal) (bool, error)
	EnabledWorkloads(context.Context, string, string, int) ([]string, error)
	Principals(context.Context, string, identity.Principal, int) ([]PrincipalMetadata, error)
	Namespaces(context.Context, string, int) ([]string, error)
	Principal(context.Context, identity.Principal) (PrincipalMetadata, error)
	NamespaceExists(context.Context, string) (bool, error)
	PrincipalAssignments(context.Context, identity.Principal, string, int) ([]Assignment, error)
	PrincipalCredentials(context.Context, identity.Principal, string, int) ([]CredentialMetadata, error)
	NamespaceAssignments(context.Context, string, identity.Principal, int) ([]Assignment, error)
	AuditEvent(context.Context, string) (AuditEvent, error)
	AuditEvents(context.Context, int64, int) ([]AuditEvent, error)
	BootstrapRequest(context.Context) (string, error)
	HasAuthorityRecords(context.Context) (bool, error)
	FirstAuditIsOnlyBootstrap(context.Context, string) (AuditEvent, error)
	BootstrapVerifier(context.Context, identity.Principal, CredentialMetadata) ([]byte, error)
}

// Writer changes authority records inside the same snapshot used to authorize
// and deduplicate the command. The audit event commits with the record change.
type Writer interface {
	Reader
	InsertPrincipal(context.Context, identity.Principal, bool) error
	DisablePrincipal(context.Context, identity.Principal) error
	InsertNamespace(context.Context, string) error
	InsertAssignment(context.Context, Assignment) error
	UpdateAssignment(context.Context, Assignment) error
	DeleteAssignment(context.Context, string, identity.Principal) error
	SetAdmin(context.Context, identity.Principal, bool) error
	InsertCredential(context.Context, identity.Principal, CredentialMetadata, [sha256.Size]byte) error
	RevokeCredential(context.Context, identity.Principal, string, time.Time) (CredentialMetadata, error)
	HasUsableAdmin(context.Context) (bool, error)
	AppendAudit(context.Context, AuditEvent) (int64, error)
	RecordBootstrap(context.Context, string) error
}

type Store struct {
	backend Backend
	now     func() time.Time
}

func NewStore(backend Backend, now func() time.Time) *Store {
	return &Store{backend: backend, now: now}
}

func (s *Store) Close() error        { return s.backend.Close() }
func (s *Store) AuthorityID() string { return s.backend.AuthorityID() }

func (s *Store) GetCaller(ctx context.Context, bearer string) (CallerSnapshot, error) {
	return readSnapshot(ctx, s, bearer, false, func(r Reader, caller Caller) (CallerSnapshot, error) {
		assignments, err := r.AssignmentsForCaller(ctx, caller.Principal)
		return CallerSnapshot{Caller: caller, Assignments: assignments}, err
	})
}

func (s *Store) Admit(ctx context.Context, bearer, namespace string) (Admission, error) {
	return readSnapshot(ctx, s, bearer, false, func(r Reader, caller Caller) (Admission, error) {
		role, err := namespaceRole(ctx, r, namespace, caller.Principal)
		return Admission{Caller: caller, Namespace: namespace, Role: role}, err
	})
}

// CheckPushCredential rechecks an exact credential bound to a Gateway push.
// Its result cannot authenticate a caller or grant a task or destination.
func (s *Store) CheckPushCredential(ctx context.Context, authority string, owner identity.Actor, credentialID string) error {
	if authority != s.AuthorityID() {
		return ErrAuthorityMismatch
	}
	if !identity.ValidNamespace(owner.Namespace) || !validPrincipal(owner.Principal) || !validText(credentialID, 128) {
		return ErrInvalidArgument
	}
	return s.backend.Read(ctx, func(r Reader) error {
		return s.checkExactCredential(ctx, r, owner, credentialID)
	})
}

func (s *Store) checkExactCredential(ctx context.Context, r Reader, owner identity.Actor, credentialID string) error {
	expires, err := r.PushCredentialExpiry(ctx, owner, credentialID)
	if errors.Is(err, ErrNotFound) || (err == nil && !expires.IsZero() && !s.now().Before(expires)) {
		return ErrPermissionDenied
	}
	return err
}

func namespaceRole(ctx context.Context, r Reader, namespace string, p identity.Principal) (Role, error) {
	if !identity.ValidNamespace(namespace) {
		return "", ErrInvalidArgument
	}
	role, err := r.AssignmentRole(ctx, namespace, p)
	if errors.Is(err, ErrNotFound) {
		return "", ErrPermissionDenied
	}
	return role, err
}

func readSnapshot[T any](ctx context.Context, s *Store, bearer string, admin bool, read func(Reader, Caller) (T, error)) (T, error) {
	var out T
	digest, ok := bearerDigest(bearer)
	if !ok {
		return out, ErrUnauthenticated
	}
	err := s.backend.Read(ctx, func(r Reader) error {
		caller, err := s.authenticate(ctx, r, digest)
		if err != nil {
			return err
		}
		if admin && !caller.AccessAdmin {
			return ErrPermissionDenied
		}
		out, err = read(r, caller)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func (s *Store) authenticate(ctx context.Context, r Reader, digest [sha256.Size]byte) (Caller, error) {
	caller, expires, err := r.CredentialCaller(ctx, digest)
	if errors.Is(err, ErrNotFound) || (err == nil && !expires.IsZero() && !s.now().Before(expires)) {
		return Caller{}, ErrUnauthenticated
	}
	if err != nil {
		return Caller{}, err
	}
	caller.AuthorityID = s.AuthorityID()
	return caller, nil
}

const bearerBytes = 32

// BearerLength is the length of a canonical unpadded base64url Access key.
const BearerLength = (bearerBytes*8 + 5) / 6

var bearerEncoding = base64.RawURLEncoding.Strict()

// ValidBearer reports whether bearer is a canonical Access key, not whether it
// was generated securely or identifies an active credential.
func ValidBearer(bearer string) bool {
	if len(bearer) != BearerLength {
		return false
	}
	var raw [bearerBytes]byte
	n, err := bearerEncoding.Decode(raw[:], []byte(bearer))
	return err == nil && n == len(raw)
}

func bearerDigest(bearer string) ([sha256.Size]byte, bool) {
	if !ValidBearer(bearer) {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256([]byte(bearer)), true
}

// GenerateBearer generates an Access key. It becomes an accepted credential
// only when its verifier commits.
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
