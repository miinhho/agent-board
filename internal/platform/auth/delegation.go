package auth

import (
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	issuer          = "agent-board/execution"
	audience        = "agent-board/workspace"
	scope           = "workspace:run"
	commandIssuer   = "agent-board/gateway"
	commandAudience = "agent-board/approved-command"
	commandScope    = "workspace:approved-command"
	lifetime        = time.Minute
	issuedAtSkew    = 5 * time.Second
)

var ErrDelegation = errors.New("invalid Workspace execution delegation")

type delegationClaims struct {
	jwt.RegisteredClaims
	Tenant      string `json:"tenant"`
	Executor    string `json:"executor"`
	WorkspaceID string `json:"workspace"`
	Scope       string `json:"scope"`
	Revision    string `json:"revision,omitempty"`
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
	return d.issue(user, executor, workspace, "", issuer, audience, scope, now)
}

// The scope binds a tracked command to one attempt and one action. A launch
// credential cannot be reused to interrupt even that same command.
func attemptScope(attempt string, stop bool) string {
	if stop {
		return "workspace:stop-attempt:" + attempt
	}
	return "workspace:run-attempt:" + attempt
}

func (d *Delegation) IssueAttempt(user identity.Principal, executor, workspace, attempt string, stop bool, now time.Time) (string, error) {
	if attempt == "" {
		return "", ErrDelegation
	}
	return d.issue(user, executor, workspace, "", issuer, audience, attemptScope(attempt, stop), now)
}

func (d *Delegation) VerifyAttempt(raw string, workload identity.Principal, workspace, attempt string, stop bool, now time.Time) (identity.Principal, error) {
	if attempt == "" {
		return identity.Principal{}, ErrDelegation
	}
	return d.verify(raw, workload, workspace, "", issuer, audience, attemptScope(attempt, stop), now)
}

func (d *Delegation) IssueCommand(user identity.Principal, executor, commandID, revision string, now time.Time) (string, error) {
	if revision == "" {
		return "", ErrDelegation
	}
	return d.issue(user, executor, commandID, revision, commandIssuer, commandAudience, commandScope, now)
}

func (d *Delegation) issue(user identity.Principal, executor, workspace, revision, tokenIssuer, tokenAudience, tokenScope string, now time.Time) (string, error) {
	if user.Kind != identity.User || user.SubjectID == "" || user.TenantID == "" || executor == "" || workspace == "" {
		return "", ErrDelegation
	}
	claims := delegationClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: tokenIssuer, Subject: user.SubjectID, Audience: jwt.ClaimStrings{tokenAudience},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(lifetime)),
		},
		Tenant: user.TenantID, Executor: executor, WorkspaceID: workspace, Scope: tokenScope, Revision: revision,
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(d.key)
}

func (d *Delegation) Verify(raw string, workload identity.Principal, workspace string, now time.Time) (identity.Principal, error) {
	return d.verify(raw, workload, workspace, "", issuer, audience, scope, now)
}

func (d *Delegation) VerifyCommand(raw string, workload identity.Principal, commandID, revision string, now time.Time) (identity.Principal, error) {
	if revision == "" {
		return identity.Principal{}, ErrDelegation
	}
	return d.verify(raw, workload, commandID, revision, commandIssuer, commandAudience, commandScope, now)
}

func (d *Delegation) verify(raw string, workload identity.Principal, workspace, revision, tokenIssuer, tokenAudience, tokenScope string, now time.Time) (identity.Principal, error) {
	if workload.Kind != identity.Workload || workload.SubjectID == "" || workspace == "" {
		return identity.Principal{}, ErrDelegation
	}
	claims := new(delegationClaims)
	_, err := jwt.ParseWithClaims(raw, claims, func(*jwt.Token) (any, error) { return d.key, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithIssuer(tokenIssuer), jwt.WithAudience(tokenAudience),
		jwt.WithExpirationRequired(), jwt.WithTimeFunc(func() time.Time { return now }))
	// Tolerate clock skew only for issuance; JWT leeway would also extend expiry.
	if err != nil || claims.Subject == "" || claims.Tenant == "" || claims.Tenant != workload.TenantID ||
		claims.Executor != workload.SubjectID || claims.WorkspaceID != workspace || claims.Scope != tokenScope || claims.Revision != revision ||
		claims.IssuedAt == nil || claims.IssuedAt.After(now.Add(issuedAtSkew)) {
		return identity.Principal{}, ErrDelegation
	}
	if validity := claims.ExpiresAt.Sub(claims.IssuedAt.Time); validity <= 0 || validity > lifetime {
		return identity.Principal{}, ErrDelegation
	}
	return identity.Principal{TenantID: claims.Tenant, SubjectID: claims.Subject, Kind: identity.User}, nil
}
