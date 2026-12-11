package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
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

type grantSourceKind uint8

const (
	grantSourceBinding grantSourceKind = iota + 1
	grantSourceCommand
	grantSourceA2A
)

type ConfiguredGrantSource struct {
	kind                 grantSourceKind
	publication, alias   string
	capability, revision string
	mountScope           [sha256.Size]byte
}

// BindingGrantSource names the expected saved binding. An empty revision is exact.
func BindingGrantSource(publication, alias, capability, revision string) ConfiguredGrantSource {
	return ConfiguredGrantSource{kind: grantSourceBinding, publication: publication, alias: alias, capability: capability, revision: revision}
}

func CommandGrantSource(capability, revision string) ConfiguredGrantSource {
	return ConfiguredGrantSource{kind: grantSourceCommand, capability: capability, revision: revision}
}

// A2AGrantSource is for the owning listener after resolving the admitted exact
// mount. mountScope identifies that listener and exact path for cursor binding.
func A2AGrantSource(capability string, mountScope [sha256.Size]byte) ConfiguredGrantSource {
	return ConfiguredGrantSource{kind: grantSourceA2A, capability: capability, mountScope: mountScope}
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

const bindingGrantAnchor = `SELECT v.namespace, r.permission
FROM gateway_virtual_servers v
LEFT JOIN gateway_publications b ON b.namespace=v.namespace AND b.server_id=v.id AND b.alias=?
LEFT JOIN gateway_tool_revisions r ON r.namespace=b.namespace AND r.id=b.capability_id AND r.public_revision=b.public_revision
    AND b.capability_id=? AND b.public_revision=?
WHERE v.namespace=? AND v.id=?`

const commandGrantAnchor = `SELECT namespace, permission
FROM gateway_tool_revisions WHERE namespace=? AND id=? AND public_revision=? AND command_id<>''`

const a2aGrantAnchor = `SELECT c.namespace, c.permission
FROM gateway_capabilities c
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.protocol='a2a'
WHERE c.namespace=? AND c.id=? AND c.protocol='a2a'`

func (source ConfiguredGrantSource) anchor(namespace string, args []any) (string, []any) {
	if !registryID.MatchString(source.capability) {
		return "", nil
	}
	switch source.kind {
	case grantSourceBinding:
		if registryID.MatchString(source.publication) && toolName.MatchString(source.alias) &&
			(source.revision == "" || registryID.MatchString(source.revision)) {
			return bindingGrantAnchor, append(args, source.alias, source.capability, source.revision, namespace, source.publication)
		}
	case grantSourceCommand:
		if registryID.MatchString(source.revision) {
			return commandGrantAnchor, append(args, namespace, source.capability, source.revision)
		}
	case grantSourceA2A:
		if source.mountScope != ([sha256.Size]byte{}) {
			return a2aGrantAnchor, append(args, namespace, source.capability)
		}
	}
	return "", nil
}

// The outer source row distinguishes missing, changed, and empty without
// splitting source resolution and permission-filtered paging into two reads.
const grantPageHead = `), page AS (
SELECT g.kind, g.subject FROM source s
JOIN gateway_grants g ON g.namespace=s.namespace AND g.permission=s.permission`

const grantPageAfter = `
WHERE s.permission=? AND (g.kind>? OR (g.kind=? AND g.subject>?))`

const grantPageTail = `
ORDER BY g.kind, g.subject LIMIT ?
)
SELECT s.permission, p.kind, p.subject FROM source s
LEFT JOIN page p ON 1=1 ORDER BY p.kind, p.subject`

func (s *registryReader) ReadConfiguredGrantContext(ctx context.Context, namespace string, source ConfiguredGrantSource, pageSize int, pageToken string) (ConfiguredGrantPage, error) {
	var parameters [10]any // Longest anchor, four continuation parameters, and the limit.
	anchor, args := source.anchor(namespace, parameters[:0])
	if anchor == "" || pageSize < 0 || pageSize > 100 {
		return ConfiguredGrantPage{}, ErrInvalid
	}
	if pageSize == 0 {
		pageSize = 50
	}
	var cursor grantContextCursor
	var scope, after string
	if pageToken != "" {
		var ok bool
		scope = source.cursorScope(namespace)
		cursor, ok = parseGrantContextCursor(scope, pageToken)
		if !ok {
			return ConfiguredGrantPage{}, ErrInvalid
		}
		after = grantPageAfter
		args = append(args, cursor.permission, cursor.kind, cursor.kind, cursor.subject)
	}
	rows, err := s.query(ctx, "WITH source AS ("+anchor+grantPageHead+after+grantPageTail, append(args, pageSize+1)...)
	if err != nil {
		return ConfiguredGrantPage{}, err
	}
	defer func() { _ = rows.Close() }()
	var page ConfiguredGrantPage
	for rows.Next() {
		var permission, kind, subject sql.NullString
		if err := rows.Scan(&permission, &kind, &subject); err != nil {
			return ConfiguredGrantPage{}, err
		}
		if !permission.Valid {
			return ConfiguredGrantPage{}, ErrStaleGrantSource
		}
		if pageToken != "" && permission.String != cursor.permission {
			return ConfiguredGrantPage{}, ErrStaleGrantPage
		}
		page.Permission = permission.String
		if !kind.Valid {
			break
		}
		if len(page.Principals) == pageSize {
			last := page.Principals[pageSize-1]
			if scope == "" {
				scope = source.cursorScope(namespace)
			}
			page.NextPageToken = grantContextCursor{page.Permission, string(last.Kind), last.SubjectID}.encode(scope)
			break
		}
		page.Principals = append(page.Principals, ConfiguredGrantPrincipal{Kind: identity.Kind(kind.String), SubjectID: subject.String})
	}
	if err := rows.Err(); err != nil {
		return ConfiguredGrantPage{}, err
	}
	if page.Permission == "" {
		return ConfiguredGrantPage{}, ErrNotFound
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
