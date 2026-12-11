package access

import (
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrInvalidArgument   = errors.New("invalid access argument")
	ErrUnauthenticated   = errors.New("invalid access credential")
	ErrPermissionDenied  = errors.New("access denied")
	ErrNotFound          = errors.New("access record not found")
	ErrConflict          = errors.New("access record conflicts with request")
	ErrAssignmentChanged = errors.New("assignment no longer matches the expected role")
	ErrLastAdmin         = errors.New("last enabled administrator needs a usable nonexpiring credential")
	ErrAuthorityMismatch = errors.New("access authority does not match")
	ErrBootstrapHistory  = errors.New("inconsistent access bootstrap history")
	ErrBootstrapRequired = errors.New("access requires a committed first administrator")
)

type Role string

const (
	Member   Role = "member"
	Operator Role = "operator"
)

type AssignmentState string

const (
	AssignmentUnassigned AssignmentState = "unassigned"
	AssignmentMember     AssignmentState = AssignmentState(Member)
	AssignmentOperator   AssignmentState = AssignmentState(Operator)
)

func (s AssignmentState) valid() bool {
	return s == AssignmentUnassigned || s == AssignmentMember || s == AssignmentOperator
}

type Caller struct {
	AuthorityID  string
	Principal    identity.Principal
	CredentialID string
	AccessAdmin  bool
}

type CallerSnapshot struct {
	Caller
	Assignments []Assignment
}

type Admission struct {
	Caller
	Namespace string
	Role      Role
}

type PrincipalMetadata struct {
	Principal   identity.Principal
	Enabled     bool
	AccessAdmin bool
}

type Assignment struct {
	Principal identity.Principal
	Namespace string
	Role      Role
}

type CredentialSpec struct {
	Label     string
	ExpiresAt time.Time // zero means nonexpiring
}

type CredentialMetadata struct {
	ID string
	CredentialSpec
	IssuedAt  time.Time
	RevokedAt time.Time
}

type Operation string

const (
	OpBootstrap        Operation = "bootstrap"
	OpCreatePrincipal  Operation = "create_principal"
	OpDisablePrincipal Operation = "disable_principal"
	OpCreateNamespace  Operation = "create_namespace"
	OpSetAssignment    Operation = "set_assignment"
	OpRemoveAssignment Operation = "remove_assignment"
	OpSetAdmin         Operation = "set_admin"
	OpIssueCredential  Operation = "issue_credential"
	OpRevokeCredential Operation = "revoke_credential"
)

// Target identifies the exact record addressed by an operation. Credential
// issuance targets a principal; its new public ID is part of the result.
type Target struct {
	Principal    identity.Principal
	Namespace    string
	CredentialID string
}

type ReceiptKey struct {
	RequestID string
	Operation Operation
	Target    Target
}

type Result struct {
	Role                Role                `json:"role,omitempty"`
	AccessAdmin         bool                `json:"access_admin,omitempty"`
	Credential          *CredentialMetadata `json:"credential,omitempty"`
	PreviousAssignment  *AssignmentState    `json:"previous_assignment,omitempty"`
	ResultingAssignment *AssignmentState    `json:"resulting_assignment,omitempty"`
}

type AuditEvent struct {
	Sequence           int64
	Key                ReceiptKey
	Actor              identity.Principal
	ActorCredentialID  string
	At                 time.Time
	Result             Result
	ExpectedAssignment *AssignmentState `json:"-"`
}

type Receipt struct {
	AuthorityID string
	Event       AuditEvent
}

// Issuance carries the bearer only on the original successful call, never on
// a replay or lookup of its receipt.
type Issuance struct {
	Receipt Receipt
	Bearer  string
}

type PageRequest[C comparable] struct {
	After C
	Size  int
}

type Page[T any, C comparable] struct {
	Items []T
	Next  C
}

type PrincipalDetail struct {
	PrincipalMetadata
	Assignments Page[Assignment, string]
	Credentials Page[CredentialMetadata, string]
}

type NamespaceDetail struct {
	Name        string
	Assignments Page[Assignment, identity.Principal]
}

const maxSubjectIDBytes = 256

func validPrincipal(p identity.Principal) bool {
	return p.Valid() && validText(p.SubjectID, maxSubjectIDBytes)
}

func validText(s string, maxBytes int) bool {
	return s != "" && len(s) <= maxBytes && utf8.ValidString(s) && strings.TrimSpace(s) == s && !strings.ContainsFunc(s, unicode.IsControl)
}

func (k ReceiptKey) valid() bool {
	if !validText(k.RequestID, 128) {
		return false
	}
	p, n, c := k.Target.Principal, k.Target.Namespace, k.Target.CredentialID
	switch k.Operation {
	case OpCreatePrincipal, OpDisablePrincipal, OpIssueCredential:
		return validPrincipal(p) && n == "" && c == ""
	case OpSetAdmin:
		return validPrincipal(p) && p.Kind == identity.User && n == "" && c == ""
	case OpCreateNamespace:
		return p == (identity.Principal{}) && identity.ValidNamespace(n) && c == ""
	case OpSetAssignment, OpRemoveAssignment:
		return validPrincipal(p) && identity.ValidNamespace(n) && c == ""
	case OpBootstrap:
		return validPrincipal(p) && p.Kind == identity.User && n == "" && validText(c, 128)
	case OpRevokeCredential:
		return validPrincipal(p) && n == "" && validText(c, 128)
	default:
		return false
	}
}

func validExpiry(t time.Time) bool {
	return t.IsZero() || time.Unix(0, t.UnixNano()).Equal(t)
}
