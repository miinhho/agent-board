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
	Token     string
	Principal identity.Principal
}

// Credentials stores token digests rather than retaining the presented tokens.
type Credentials struct {
	principals map[[sha256.Size]byte]identity.Principal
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
	principals := make(map[[sha256.Size]byte]identity.Principal, len(entries))
	for i, entry := range entries {
		principal := entry.Principal
		if err := ValidateBearerToken(entry.Token); err != nil {
			return nil, fmt.Errorf("credential %d: %w", i+1, err)
		}
		if !principal.Valid() {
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

// ParseBearer extracts a credential without deciding whether it is accepted.
func ParseBearer(header string) (string, error) {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "bearer") || token == "" {
		return "", ErrUnauthenticated
	}
	return token, nil
}

// ParseBearerHeaders requires one bounded credential on a live Access request.
func ParseBearerHeaders(headers []string) (string, error) {
	if len(headers) != 1 {
		return "", ErrUnauthenticated
	}
	bearer, err := ParseBearer(headers[0])
	if err != nil || len(bearer) > 256 || ValidateBearerToken(bearer) != nil {
		return "", ErrUnauthenticated
	}
	return bearer, nil
}

func (c *Credentials) Authenticate(header string) (identity.Principal, error) {
	raw, err := ParseBearer(header)
	if err != nil {
		return identity.Principal{}, err
	}
	principal, ok := c.principals[sha256.Sum256([]byte(raw))]
	if !ok {
		return identity.Principal{}, ErrUnauthenticated
	}
	return principal, nil
}
