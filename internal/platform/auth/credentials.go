// Package auth authenticates ingress credentials and scoped Workspace delegation.
package auth

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type Credential struct {
	Token     string         `json:"token"`
	Principal identity.Actor `json:"principal"`
}

// Credentials stores token digests rather than retaining the presented tokens.
type Credentials struct {
	principals map[[sha256.Size]byte]identity.Actor
}

var errBearerToken = errors.New("bearer token must contain at least 32 bytes of printable ASCII without spaces")

// ValidateBearerToken checks that a token can be sent in HTTP and gRPC authorization headers.
func ValidateBearerToken(token string) error {
	if len(token) < 32 {
		return errBearerToken
	}
	for i := range len(token) {
		if token[i] < '!' || token[i] > '~' {
			return errBearerToken
		}
	}
	return nil
}

func NewCredentials(entries []Credential) (*Credentials, error) {
	principals := make(map[[sha256.Size]byte]identity.Actor, len(entries))
	for i, entry := range entries {
		principal := entry.Principal
		if err := ValidateBearerToken(entry.Token); err != nil {
			return nil, fmt.Errorf("credential %d: %w", i+1, err)
		}
		if principal.Namespace == "" || principal.SubjectID == "" ||
			(principal.Kind != identity.User && principal.Kind != identity.Workload) {
			return nil, fmt.Errorf("credential %d: invalid principal", i+1)
		}
		digest := sha256.Sum256([]byte(entry.Token))
		if _, exists := principals[digest]; exists {
			return nil, fmt.Errorf("credential %d: duplicate token", i+1)
		}
		principals[digest] = principal
	}
	return &Credentials{principals: principals}, nil
}

// ErrUnauthenticated never reveals whether a presented credential was known.
var ErrUnauthenticated = errors.New("invalid or missing bearer credential")

func (c *Credentials) Authenticate(header string) (identity.Actor, error) {
	scheme, raw, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "bearer") || raw == "" {
		return identity.Actor{}, ErrUnauthenticated
	}
	actor, ok := c.principals[sha256.Sum256([]byte(raw))]
	if !ok {
		return identity.Actor{}, ErrUnauthenticated
	}
	return actor, nil
}
