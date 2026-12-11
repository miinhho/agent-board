package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrStaleGrantSource = errors.New("saved grant source changed")
	ErrStaleGrantPage   = errors.New("configured grant permission changed")
)

type GrantSourceKind uint8

const (
	GrantSourceBinding GrantSourceKind = iota + 1
	GrantSourceCommand
	GrantSourceA2A
)

type ConfiguredGrantSource struct {
	kind                 GrantSourceKind
	publication, alias   string
	capability, revision string
	mountScope           [sha256.Size]byte
}

// BindingGrantSource names the expected saved binding. An empty revision is exact.
func BindingGrantSource(publication, alias, capability, revision string) ConfiguredGrantSource {
	return ConfiguredGrantSource{kind: GrantSourceBinding, publication: publication, alias: alias, capability: capability, revision: revision}
}

func CommandGrantSource(capability, revision string) ConfiguredGrantSource {
	return ConfiguredGrantSource{kind: GrantSourceCommand, capability: capability, revision: revision}
}

// A2AGrantSource is for the owning listener after resolving the admitted exact
// mount. mountScope identifies that listener and exact path for cursor binding.
func A2AGrantSource(capability string, mountScope [sha256.Size]byte) ConfiguredGrantSource {
	return ConfiguredGrantSource{kind: GrantSourceA2A, capability: capability, mountScope: mountScope}
}

type ConfiguredGrantPrincipal struct {
	Kind      identity.Kind
	SubjectID string
}

type ConfiguredGrantPage struct {
	Permission    string
	Principals    []ConfiguredGrantPrincipal
	NextPageToken string
}

func (s *Service) ReadConfiguredGrantContext(ctx context.Context, actor identity.Actor, source ConfiguredGrantSource, pageSize int, pageToken string) (ConfiguredGrantPage, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return ConfiguredGrantPage{}, err
	}
	return s.store.ReadConfiguredGrantContext(ctx, actor.Namespace, source, pageSize, pageToken)
}

func (source ConfiguredGrantSource) valid() bool {
	if !registryID.MatchString(source.capability) {
		return false
	}
	switch source.kind {
	case GrantSourceBinding:
		return registryID.MatchString(source.publication) && toolName.MatchString(source.alias) &&
			(source.revision == "" || registryID.MatchString(source.revision))
	case GrantSourceCommand:
		return registryID.MatchString(source.revision)
	case GrantSourceA2A:
		return source.mountScope != ([sha256.Size]byte{})
	default:
		return false
	}
}

type GrantContextLookup struct {
	Kind                 GrantSourceKind
	Publication, Alias   string
	Capability, Revision string
	AfterPermission      string
	After                ConfiguredGrantPrincipal
	Limit                int
}

// GrantContextResult describes one snapshot. An existing source with no
// permission means an expected binding no longer matches.
type GrantContextResult struct {
	Found      bool
	Permission string
	Principals []ConfiguredGrantPrincipal
}

func (source ConfiguredGrantSource) ReadPage(namespace string, pageSize int, pageToken string, read func(GrantContextLookup) (GrantContextResult, error)) (ConfiguredGrantPage, error) {
	if !source.valid() || pageSize < 0 || pageSize > 100 {
		return ConfiguredGrantPage{}, ErrInvalid
	}
	if pageSize == 0 {
		pageSize = 50
	}
	var cursor grantContextCursor
	var scope string
	if pageToken != "" {
		var ok bool
		scope = source.cursorScope(namespace)
		cursor, ok = parseGrantContextCursor(scope, pageToken)
		if !ok {
			return ConfiguredGrantPage{}, ErrInvalid
		}
	}
	result, err := read(GrantContextLookup{
		Kind: source.kind, Publication: source.publication, Alias: source.alias,
		Capability: source.capability, Revision: source.revision, AfterPermission: cursor.permission,
		After: ConfiguredGrantPrincipal{Kind: identity.Kind(cursor.kind), SubjectID: cursor.subject},
		Limit: pageSize + 1,
	})
	if err != nil {
		return ConfiguredGrantPage{}, err
	}
	if !result.Found {
		return ConfiguredGrantPage{}, ErrNotFound
	}
	if result.Permission == "" {
		return ConfiguredGrantPage{}, ErrStaleGrantSource
	}
	if pageToken != "" && result.Permission != cursor.permission {
		return ConfiguredGrantPage{}, ErrStaleGrantPage
	}
	page := ConfiguredGrantPage{Permission: result.Permission, Principals: result.Principals}
	if len(page.Principals) > pageSize {
		page.Principals = page.Principals[:pageSize:pageSize]
		last := page.Principals[pageSize-1]
		if scope == "" {
			scope = source.cursorScope(namespace)
		}
		page.NextPageToken = grantContextCursor{page.Permission, string(last.Kind), last.SubjectID}.encode(scope)
	}
	return page, nil
}

func (source ConfiguredGrantSource) cursorScope(namespace string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join([]string{
		namespace, string(rune(source.kind)), source.publication, source.alias, source.capability, source.revision,
		hex.EncodeToString(source.mountScope[:]),
	}, "\x00"))))
}

type grantContextCursor struct {
	permission, kind, subject string
}

func (cursor grantContextCursor) encode(scope string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strings.Join([]string{
		"1", scope, cursor.permission, cursor.kind, cursor.subject,
	}, "\x00")))
}

func parseGrantContextCursor(scope, token string) (grantContextCursor, bool) {
	const maxTokenLength = 640 // Version, scope hash, permission, kind, and a subject of at most 256 bytes.
	if len(token) > maxTokenLength || strings.ContainsAny(token, "\r\n") {
		return grantContextCursor{}, false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil {
		return grantContextCursor{}, false
	}
	parts := strings.SplitN(string(raw), "\x00", 6)
	if len(parts) != 5 || parts[0] != "1" || parts[1] != scope ||
		!registryID.MatchString(parts[2]) || !validKind(identity.Kind(parts[3])) || !validIdentityID(parts[4]) {
		return grantContextCursor{}, false
	}
	return grantContextCursor{parts[2], parts[3], parts[4]}, true
}
