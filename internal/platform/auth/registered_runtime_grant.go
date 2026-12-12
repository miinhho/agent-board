package auth

import (
	"bytes"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const registeredRuntimeIssuer = "agent-board/installed-gateway"
const registeredRuntimeAudience = "workspace:registered-runtime"

// RegisteredRuntimeGrant binds a Gateway user and originating credential to
// an exact Workspace runtime. The receiver must independently admit both
// identities and the originating credential with its live Access authority.
type RegisteredRuntimeGrant struct {
	authority string
	key       []byte
}

// RegisteredTarget is the exact command pin signed by a registered runtime
// grant. The command owner validates the pin before it crosses the boundary.
type RegisteredTarget struct {
	Namespace, CapabilityID, CapabilityRevision, CommandID, CommandRevision, Mode, Digest string
}

type registeredRuntimeClaims struct {
	jwt.RegisteredClaims
	Authority          string        `json:"authority"`
	Workload           string        `json:"workload"`
	CallerKind         identity.Kind `json:"caller_kind"`
	CredentialID       string        `json:"credential_id"`
	Namespace          string        `json:"namespace"`
	CapabilityID       string        `json:"capability_id"`
	CapabilityRevision string        `json:"capability_revision"`
	CommandID          string        `json:"command_id"`
	CommandRevision    string        `json:"command_revision"`
	Mode               string        `json:"mode"`
	Digest             string        `json:"digest"`
}

func NewRegisteredRuntimeGrant(authority string, key []byte) (*RegisteredRuntimeGrant, error) {
	if !validRegisteredReference(authority, 128) || len(key) < 32 {
		return nil, ErrDelegation
	}
	return &RegisteredRuntimeGrant{authority: authority, key: bytes.Clone(key)}, nil
}

func (g *RegisteredRuntimeGrant) AuthorityID() string { return g.authority }

func (g *RegisteredRuntimeGrant) Issue(actor identity.Actor, workload, credentialID string, pin RegisteredTarget, now time.Time) (string, error) {
	if g.authority == "" || !actor.Valid() || actor.Namespace != pin.Namespace || actor.Kind != identity.User ||
		!validRegisteredReference(actor.SubjectID, 256) || !validRegisteredReference(workload, 256) ||
		!validRegisteredReference(credentialID, 128) {
		return "", ErrDelegation
	}
	claims := registeredRuntimeClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: registeredRuntimeIssuer, Subject: actor.SubjectID, Audience: jwt.ClaimStrings{registeredRuntimeAudience},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(lifetime)),
		},
		Authority: g.authority, Workload: workload, CallerKind: actor.Kind, CredentialID: credentialID,
		Namespace: pin.Namespace, CapabilityID: pin.CapabilityID, CapabilityRevision: pin.CapabilityRevision,
		CommandID: pin.CommandID, CommandRevision: pin.CommandRevision, Mode: pin.Mode, Digest: pin.Digest,
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(g.key)
}

func (g *RegisteredRuntimeGrant) Verify(raw, expectedWorkload string, pin RegisteredTarget, now time.Time) (identity.Actor, string, error) {
	if g.authority == "" || len(raw) > 8192 || !identity.ValidNamespace(pin.Namespace) || !validRegisteredReference(expectedWorkload, 256) {
		return identity.Actor{}, "", ErrDelegation
	}
	var claims registeredRuntimeClaims
	if !parseDelegation(raw, &claims, &claims.RegisteredClaims, g.key, registeredRuntimeIssuer, registeredRuntimeAudience, now) ||
		len(claims.Audience) != 1 || claims.Authority != g.authority || claims.Workload != expectedWorkload ||
		claims.CallerKind != identity.User || !validRegisteredReference(claims.Subject, 256) ||
		!validRegisteredReference(claims.CredentialID, 128) {
		return identity.Actor{}, "", ErrDelegation
	}
	signedPin := RegisteredTarget{
		Namespace: claims.Namespace, CapabilityID: claims.CapabilityID, CapabilityRevision: claims.CapabilityRevision,
		CommandID: claims.CommandID, CommandRevision: claims.CommandRevision, Mode: claims.Mode, Digest: claims.Digest,
	}
	if signedPin != pin {
		return identity.Actor{}, "", ErrDelegation
	}
	return identity.Actor{Namespace: pin.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: claims.Subject}}, claims.CredentialID, nil
}

func validRegisteredReference(value string, maxBytes int) bool {
	return value != "" && len(value) <= maxBytes && utf8.ValidString(value) && strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}
