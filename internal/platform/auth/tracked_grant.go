package auth

import (
	"bytes"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const trackedIssuer = "agent-board/installed-execution"
const trackedRun = "workspace:tracked-run"
const trackedStop = "workspace:tracked-stop"

// TrackedGrant binds an installed Execution service assertion to a single
// Workspace attempt. Verification also requires a separately authenticated peer.
// A run grant needs live Access at the receiver; a stop grant does not.
type TrackedGrant struct {
	authority       string
	runKey, stopKey []byte
}

type trackedClaims struct {
	jwt.RegisteredClaims
	Authority string `json:"authority"`
	Namespace string `json:"namespace"`
	Workspace string `json:"workspace"`
	Attempt   string `json:"attempt"`
	Workload  string `json:"workload"`
}

type TrackedTarget struct{ Namespace, Workspace, Attempt string }

func (t TrackedTarget) valid() bool {
	return identity.ValidNamespace(t.Namespace) && t.Workspace != "" && t.Attempt != ""
}

func NewTrackedGrant(authority string, runKey, stopKey []byte) (*TrackedGrant, error) {
	if authority == "" || len(runKey) < 32 || len(stopKey) < 32 || bytes.Equal(runKey, stopKey) {
		return nil, ErrDelegation
	}
	return &TrackedGrant{authority: authority, runKey: bytes.Clone(runKey), stopKey: bytes.Clone(stopKey)}, nil
}

func (g *TrackedGrant) IssueRun(owner identity.Actor, workload, workspace, attempt string, now time.Time) (string, error) {
	return g.issue(owner, workload, TrackedTarget{owner.Namespace, workspace, attempt}, trackedRun, g.runKey, now)
}

func (g *TrackedGrant) IssueStop(owner identity.Actor, workload, workspace, attempt string, now time.Time) (string, error) {
	return g.issue(owner, workload, TrackedTarget{owner.Namespace, workspace, attempt}, trackedStop, g.stopKey, now)
}

func (g *TrackedGrant) issue(owner identity.Actor, workload string, target TrackedTarget, purpose string, key []byte, now time.Time) (string, error) {
	worker := identity.Principal{Kind: identity.Workload, SubjectID: workload}
	if !target.valid() || !owner.Valid() || owner.Kind != identity.User || !worker.Valid() {
		return "", ErrDelegation
	}
	claims := trackedClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: trackedIssuer, Subject: owner.SubjectID, Audience: jwt.ClaimStrings{purpose},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(lifetime)),
		},
		Authority: g.authority, Namespace: target.Namespace, Workspace: target.Workspace, Attempt: target.Attempt, Workload: workload,
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(key)
}

func (g *TrackedGrant) VerifyRun(raw string, target TrackedTarget, now time.Time) (owner identity.Actor, workload string, err error) {
	return g.verify(raw, target, trackedRun, g.runKey, now)
}

func (g *TrackedGrant) VerifyStop(raw string, target TrackedTarget, now time.Time) (owner identity.Actor, err error) {
	owner, _, err = g.verify(raw, target, trackedStop, g.stopKey, now)
	return owner, err
}

func (g *TrackedGrant) verify(raw string, target TrackedTarget, purpose string, key []byte, now time.Time) (identity.Actor, string, error) {
	if !target.valid() || len(raw) > 4096 {
		return identity.Actor{}, "", ErrDelegation
	}
	var claims trackedClaims
	_, err := jwt.ParseWithClaims(raw, &claims, func(*jwt.Token) (any, error) { return key, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithIssuer(trackedIssuer), jwt.WithAudience(purpose),
		jwt.WithExpirationRequired(), jwt.WithTimeFunc(func() time.Time { return now }))
	if err != nil || claims.Authority != g.authority || claims.Namespace != target.Namespace ||
		claims.Workspace != target.Workspace || claims.Attempt != target.Attempt || len(claims.Audience) != 1 ||
		claims.IssuedAt == nil || claims.IssuedAt.After(now.Add(issuedAtSkew)) {
		return identity.Actor{}, "", ErrDelegation
	}
	if validity := claims.ExpiresAt.Sub(claims.IssuedAt.Time); validity <= 0 || validity > lifetime {
		return identity.Actor{}, "", ErrDelegation
	}
	owner := identity.Actor{Namespace: target.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: claims.Subject}}
	worker := identity.Principal{Kind: identity.Workload, SubjectID: claims.Workload}
	if !owner.Valid() || !worker.Valid() {
		return identity.Actor{}, "", ErrDelegation
	}
	return owner, worker.SubjectID, nil
}
