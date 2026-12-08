package auth

import (
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	issuer       = "agent-board/execution"
	audience     = "agent-board/workspace"
	scope        = "workspace:run"
	lifetime     = time.Minute
	issuedAtSkew = 5 * time.Second
)

var ErrDelegation = errors.New("invalid Workspace execution delegation")

type delegationClaims struct {
	jwt.RegisteredClaims
	Tenant      string `json:"tenant"`
	Executor    string `json:"executor"`
	WorkspaceID string `json:"workspace"`
	Scope       string `json:"scope"`
}

// Delegation authorizes a specific Execution workload to run in a single Workspace
// as a specific user. It is not an ingress credential and must not be persisted.
type Delegation struct{ key []byte }

func NewDelegation(secret string) (*Delegation, error) {
	if len(secret) < 32 {
		return nil, errors.New("delegation secret must contain at least 32 bytes")
	}
	return &Delegation{key: []byte(secret)}, nil
}

func (d *Delegation) Issue(user identity.Principal, executor, workspace string, now time.Time) (string, error) {
	if user.Kind != identity.User || user.SubjectID == "" || user.TenantID == "" || executor == "" || workspace == "" {
		return "", ErrDelegation
	}
	claims := delegationClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: issuer, Subject: user.SubjectID, Audience: jwt.ClaimStrings{audience},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(lifetime)),
		},
		Tenant: user.TenantID, Executor: executor, WorkspaceID: workspace, Scope: scope,
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(d.key)
}

func (d *Delegation) Verify(raw string, workload identity.Principal, workspace string, now time.Time) (identity.Principal, error) {
	if workload.Kind != identity.Workload || workload.SubjectID == "" || workspace == "" {
		return identity.Principal{}, ErrDelegation
	}
	claims := new(delegationClaims)
	_, err := jwt.ParseWithClaims(raw, claims, func(*jwt.Token) (any, error) { return d.key, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithIssuer(issuer), jwt.WithAudience(audience),
		jwt.WithExpirationRequired(), jwt.WithTimeFunc(func() time.Time { return now }))
	// Tolerate clock skew only for issuance; JWT leeway would also extend expiry.
	if err != nil || claims.Subject == "" || claims.Tenant == "" || claims.Tenant != workload.TenantID ||
		claims.Executor != workload.SubjectID || claims.WorkspaceID != workspace || claims.Scope != scope ||
		claims.IssuedAt == nil || claims.IssuedAt.After(now.Add(issuedAtSkew)) {
		return identity.Principal{}, ErrDelegation
	}
	if validity := claims.ExpiresAt.Sub(claims.IssuedAt.Time); validity <= 0 || validity > lifetime {
		return identity.Principal{}, ErrDelegation
	}
	return identity.Principal{TenantID: claims.Tenant, SubjectID: claims.Subject, Kind: identity.User}, nil
}
