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
	Namespace   string `json:"namespace"`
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

func (d *Delegation) Issue(user identity.Actor, executor, workspace string, now time.Time) (string, error) {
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

func (d *Delegation) IssueAttempt(user identity.Actor, executor, workspace, attempt string, stop bool, now time.Time) (string, error) {
	if attempt == "" {
		return "", ErrDelegation
	}
	return d.issue(user, executor, workspace, "", issuer, audience, attemptScope(attempt, stop), now)
}

func (d *Delegation) VerifyAttempt(raw string, workload identity.Actor, workspace, attempt string, stop bool, now time.Time) (identity.Actor, error) {
	if attempt == "" {
		return identity.Actor{}, ErrDelegation
	}
	return d.verify(raw, workload, workspace, "", issuer, audience, attemptScope(attempt, stop), now)
}

func (d *Delegation) IssueCommand(user identity.Actor, executor, commandID, revision string, now time.Time) (string, error) {
	if revision == "" {
		return "", ErrDelegation
	}
	return d.issue(user, executor, commandID, revision, commandIssuer, commandAudience, commandScope, now)
}

func (d *Delegation) issue(user identity.Actor, executor, workspace, revision, tokenIssuer, tokenAudience, tokenScope string, now time.Time) (string, error) {
	if user.Kind != identity.User || !user.Valid() || executor == "" || workspace == "" {
		return "", ErrDelegation
	}
	claims := delegationClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: tokenIssuer, Subject: user.SubjectID, Audience: jwt.ClaimStrings{tokenAudience},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(lifetime)),
		},
		Namespace: user.Namespace, Executor: executor, WorkspaceID: workspace, Scope: tokenScope, Revision: revision,
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(d.key)
}

func (d *Delegation) Verify(raw string, workload identity.Actor, workspace string, now time.Time) (identity.Actor, error) {
	return d.verify(raw, workload, workspace, "", issuer, audience, scope, now)
}

func (d *Delegation) VerifyCommand(raw string, workload identity.Actor, commandID, revision string, now time.Time) (identity.Actor, error) {
	if revision == "" {
		return identity.Actor{}, ErrDelegation
	}
	return d.verify(raw, workload, commandID, revision, commandIssuer, commandAudience, commandScope, now)
}

func (d *Delegation) verify(raw string, workload identity.Actor, workspace, revision, tokenIssuer, tokenAudience, tokenScope string, now time.Time) (identity.Actor, error) {
	if workload.Kind != identity.Workload || !workload.Valid() || workspace == "" {
		return identity.Actor{}, ErrDelegation
	}
	var claims delegationClaims
	if !parseDelegation(raw, &claims, &claims.RegisteredClaims, d.key, tokenIssuer, tokenAudience, now) ||
		claims.Subject == "" || claims.Namespace != workload.Namespace || claims.Executor != workload.SubjectID ||
		claims.WorkspaceID != workspace || claims.Scope != tokenScope || claims.Revision != revision {
		return identity.Actor{}, ErrDelegation
	}
	return identity.Actor{Namespace: claims.Namespace, Principal: identity.Principal{SubjectID: claims.Subject, Kind: identity.User}}, nil
}

func parseDelegation(raw string, claims jwt.Claims, times *jwt.RegisteredClaims, key []byte, tokenIssuer, tokenAudience string, now time.Time) bool {
	_, err := jwt.ParseWithClaims(raw, claims, func(*jwt.Token) (any, error) { return key, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithIssuer(tokenIssuer), jwt.WithAudience(tokenAudience),
		jwt.WithExpirationRequired(), jwt.WithTimeFunc(func() time.Time { return now }))
	// Tolerate clock skew only for issuance; JWT leeway would also extend expiry.
	if err != nil || times.IssuedAt == nil || times.IssuedAt.After(now.Add(issuedAtSkew)) {
		return false
	}
	validity := times.ExpiresAt.Sub(times.IssuedAt.Time)
	return validity > 0 && validity <= lifetime
}
