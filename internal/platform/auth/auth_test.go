package auth

import (
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestBearerCredentialIsNotDelegatedAuthority(t *testing.T) {
	secret := strings.Repeat("a", 32)
	actor := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	credentials, err := NewCredentials([]Credential{{Token: secret, Principal: actor}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := credentials.Authenticate("Bearer " + secret); err != nil || got != actor {
		t.Fatalf("authenticate = (%+v, %v), want %+v", got, err, actor)
	}
	for _, header := range []string{"", "Bearer " + strings.Repeat("b", 32), "Basic " + secret, "Bearer " + secret + " "} {
		if got, err := credentials.Authenticate(header); err == nil || got != (identity.Actor{}) {
			t.Fatal("invalid credential authenticated")
		}
	}
}

func TestBearerCredentialTokenBoundaries(t *testing.T) {
	actor := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	prefix := strings.Repeat("a", 31)
	cases := []struct {
		name  string
		token string
		valid bool
	}{
		{"below minimum length", prefix, false},
		{"lowest visible ASCII", prefix + "!", true},
		{"highest visible ASCII", prefix + "~", true},
		{"space", prefix + " ", false},
		{"tab", prefix + "\t", false},
		{"carriage return", prefix + "\r", false},
		{"line feed", prefix + "\n", false},
		{"other control byte", prefix + "\x1f", false},
		{"delete", prefix + "\x7f", false},
		{"non-ASCII", prefix + "é", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			credentials, err := NewCredentials([]Credential{{Token: tc.token, Principal: actor}})
			if !tc.valid {
				if err == nil {
					t.Fatal("invalid bearer token accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, err := credentials.Authenticate("Bearer " + tc.token); err != nil || got != actor {
				t.Fatalf("authenticate = (%+v, %v), want %+v", got, err, actor)
			}
		})
	}
}

func TestWorkspaceDelegationRejectsWrongActorResourceAndTime(t *testing.T) {
	delegation, err := NewDelegation(strings.Repeat("k", 32))
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewDelegation(strings.Repeat("z", 32))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	user := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "alice", Kind: identity.User}}
	workload := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "runner", Kind: identity.Workload}}
	token, err := delegation.Issue(user, workload.SubjectID, "ws-1", now)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := delegation.IssueAttempt(user, workload.SubjectID, "ws-1", "target", true, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := delegation.VerifyAttempt(token, workload, "ws-1", "target", true, now); err == nil {
		t.Fatal("ordinary run delegation allowed interrupt")
	}
	if _, err := delegation.VerifyAttempt(stop, workload, "ws-1", "other", true, now); err == nil {
		t.Fatal("interrupt delegation allowed a different command")
	}
	if _, err := delegation.VerifyAttempt(stop, workload, "ws-1", "target", false, now); err == nil {
		t.Fatal("interrupt delegation allowed launch")
	}
	for _, at := range []time.Time{now.Add(-5 * time.Second), now, now.Add(time.Minute - time.Nanosecond)} {
		if got, err := delegation.Verify(token, workload, "ws-1", at); err != nil || got != user {
			t.Fatalf("verify at %s = (%+v, %v), want %+v", at, got, err, user)
		}
	}
	cases := []struct {
		name       string
		verifier   *Delegation
		caller     identity.Actor
		workspace  string
		at         time.Time
		credential string
	}{
		{"different workspace", delegation, workload, "ws-2", now, token},
		{"wrong tenant", delegation, identity.Actor{Namespace: "blue", Principal: identity.Principal{SubjectID: "runner", Kind: identity.Workload}}, "ws-1", now, token},
		{"different workload", delegation, identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "other", Kind: identity.Workload}}, "ws-1", now, token},
		{"end user credential", delegation, user, "ws-1", now, token},
		{"issued too far in future", delegation, workload, "ws-1", now.Add(-5*time.Second - time.Nanosecond), token},
		{"expired", delegation, workload, "ws-1", now.Add(time.Minute), token},
		{"bad signature", other, workload, "ws-1", now, token},
		{"absent", delegation, workload, "ws-1", now, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := tc.verifier.Verify(tc.credential, tc.caller, tc.workspace, tc.at); err == nil || got != (identity.Actor{}) {
				t.Fatal("invalid delegation authenticated")
			}
		})
	}
}

func TestWorkspaceDelegationRejectsInvalidLifetimes(t *testing.T) {
	delegation, err := NewDelegation(strings.Repeat("k", 32))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	issuedAt := now.Add(2 * time.Second)
	workload := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "runner", Kind: identity.Workload}}
	for _, validity := range []time.Duration{-time.Second, 0, 61 * time.Second} {
		t.Run(validity.String(), func(t *testing.T) {
			claims := delegationClaims{
				RegisteredClaims: jwt.RegisteredClaims{
					Issuer: issuer, Subject: "alice", Audience: jwt.ClaimStrings{audience},
					IssuedAt: jwt.NewNumericDate(issuedAt), ExpiresAt: jwt.NewNumericDate(issuedAt.Add(validity)),
				},
				Tenant: workload.Namespace, Executor: workload.SubjectID, WorkspaceID: "ws-1", Scope: scope,
			}
			token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(delegation.key)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := delegation.Verify(token, workload, "ws-1", now); err != ErrDelegation || got != (identity.Actor{}) {
				t.Fatalf("verify = (%+v, %v), want invalid delegation", got, err)
			}
		})
	}
}
