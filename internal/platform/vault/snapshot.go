package vault

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

const (
	snapshotVersion  = 1
	maxSnapshotBytes = 1 << 20
	maxEntries       = 256
	maxEntryBytes    = 64 << 10
	// Leave room for base64, field names, and deployment metadata within maxSnapshotBytes.
	maxValueBytes = 704 << 10
	maxRoles      = 16
)

var (
	ErrInvalidSnapshot = errors.New("invalid secret snapshot")
	ErrBindingMismatch = errors.New("secret snapshot scope or roles do not match deployment")
	ErrContentMismatch = errors.New("secret snapshot content does not match enrollment")
	ErrTooLarge        = errors.New("secret input exceeds size limit")
	ErrRead            = errors.New("cannot read or authenticate secret input")
	ErrEntryNotFound   = errors.New("required secret entry is absent")
	ErrEntryType       = errors.New("secret entry type does not match reference")
)

// Binding is the deployment's scope and exact set of role names. The bootstrap
// planner owns the role vocabulary and decides which references are required.
// Scope and role names use ASCII letters, digits, '.', '_' and '-'.
type Binding struct {
	ScopeID string
	Roles   []string
}

// EntryID is an opaque 128-bit identifier in lowercase hexadecimal. It carries
// no credential purpose, account, path, or other routing information.
type EntryID string

type EntryType string

const (
	TLSPrivateKey          EntryType = "tls_private_key"
	DatabasePassword       EntryType = "database_password"
	DatabaseClientKey      EntryType = "database_client_key"
	WorkspaceAPIKey        EntryType = "workspace_api_key"
	WorkloadBearer         EntryType = "workload_bearer"
	WorkspaceDelegationKey EntryType = "workspace_delegation_key"
	TrackedRunGrantKey     EntryType = "tracked_run_grant_key"
	TrackedStopGrantKey    EntryType = "tracked_stop_grant_key"
	CommandDelegationKey   EntryType = "command_delegation_key"
	GatewayPushBearer      EntryType = "gateway_push_bearer"
	GatewayRuntimeBearer   EntryType = "gateway_runtime_bearer"
	OTLPHeader             EntryType = "otlp_header"
	OTLPClientKey          EntryType = "otlp_client_key"
	ProxyCredential        EntryType = "proxy_credential"
	FirstAdminArtifact     EntryType = "first_admin_artifact"
)

// Ref is the typed, nonsecret reference carried by a manifest. The planner
// checks that its type is the required type for the field using it.
type Ref struct {
	ID   EntryID   `json:"id"`
	Type EntryType `json:"type"`
}

// Entry is provisioner input. Value is binary; the snapshot wire format uses
// canonical padded standard base64. Consumers validate purpose-specific content.
type Entry struct {
	Type  EntryType `json:"type"`
	Value []byte    `json:"value"`
}

type Metadata struct {
	ScopeID    string   `json:"scope_id"`
	Roles      []string `json:"roles"`
	Generation uint64   `json:"generation"`
	Entries    []Ref    `json:"entries"`
}

// Snapshot holds one validated generation. Keep it at the provisioning or
// bootstrap boundary, not in components or request-time credential lookup.
type Snapshot struct {
	binding    Binding
	generation uint64
	entries    map[EntryID]Entry
}

// NewSnapshot validates and copies provisioner input without publishing it.
func NewSnapshot(binding Binding, generation uint64, entries map[EntryID]Entry) (*Snapshot, error) {
	binding, err := normalizeBinding(binding)
	if err != nil || generation == 0 {
		return nil, ErrInvalidSnapshot
	}
	if len(entries) > maxEntries {
		return nil, ErrTooLarge
	}
	total := 0
	tooLarge := false
	for id, entry := range entries {
		if !validID(id) || !entry.Type.Valid() || len(entry.Value) == 0 {
			return nil, ErrInvalidSnapshot
		}
		if len(entry.Value) > maxEntryBytes || len(entry.Value) > maxValueBytes-total {
			tooLarge = true
			continue
		}
		total += len(entry.Value)
	}
	if tooLarge {
		return nil, ErrTooLarge
	}
	owned := make(map[EntryID]Entry, len(entries))
	for id, entry := range entries {
		entry.Value = slices.Clone(entry.Value)
		owned[id] = entry
	}
	return &Snapshot{binding: binding, generation: generation, entries: owned}, nil
}

// Format keeps diagnostic output redacted even for verbs that would otherwise
// print the fields as numbers.
func (Snapshot) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted secret snapshot]")
}

// Metadata returns only scope, roles, generation and sorted entry references.
func (s *Snapshot) Metadata() Metadata {
	refs := make([]Ref, 0, len(s.entries))
	for id, entry := range s.entries {
		refs = append(refs, Ref{ID: id, Type: entry.Type})
	}
	slices.SortFunc(refs, func(a, b Ref) int { return strings.Compare(string(a.ID), string(b.ID)) })
	return Metadata{ScopeID: s.binding.ScopeID, Roles: slices.Clone(s.binding.Roles), Generation: s.generation, Entries: refs}
}

// Resolve gives preflight an owned copy. It must pass only the validated,
// purpose-bound value to the consumer and discard the snapshot after planning.
func (s *Snapshot) Resolve(ref Ref) ([]byte, error) {
	entry, ok := s.entries[ref.ID]
	if !ok {
		return nil, ErrEntryNotFound
	}
	if entry.Type != ref.Type {
		return nil, ErrEntryType
	}
	return slices.Clone(entry.Value), nil
}

func normalizeBinding(binding Binding) (Binding, error) {
	if !validName(binding.ScopeID, 128) || len(binding.Roles) == 0 || len(binding.Roles) > maxRoles {
		return Binding{}, ErrInvalidSnapshot
	}
	roles := slices.Clone(binding.Roles)
	slices.Sort(roles)
	for i, role := range roles {
		if !validName(role, 64) || (i > 0 && role == roles[i-1]) {
			return Binding{}, ErrInvalidSnapshot
		}
	}
	return Binding{ScopeID: binding.ScopeID, Roles: roles}, nil
}

func validName(name string, maxLen int) bool {
	if len(name) == 0 || len(name) > maxLen {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if !asciiLetter(c) && (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

func asciiLetter(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
}

func validID(id EntryID) bool {
	if len(id) != 32 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// Valid reports whether the entry type is supported by the snapshot format.
func (t EntryType) Valid() bool {
	switch t {
	case TLSPrivateKey, DatabasePassword, DatabaseClientKey, WorkspaceAPIKey, WorkloadBearer,
		WorkspaceDelegationKey, TrackedRunGrantKey, TrackedStopGrantKey, CommandDelegationKey, GatewayPushBearer, GatewayRuntimeBearer,
		OTLPHeader, OTLPClientKey, ProxyCredential, FirstAdminArtifact:
		return true
	default:
		return false
	}
}
