package auth

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestRegisteredRuntimeGrantExactHandoff(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	grant, err := NewRegisteredRuntimeGrant("authority-a", key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1760000000, 0)
	pin := RegisteredTarget{"red", "cap", "v1", "command", "v2", "wasm-handler-v1", strings.Repeat("d", 64)}
	actor := identity.Actor{Namespace: pin.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	token, err := grant.Issue(actor, "gateway", "origin", pin, now)
	if err != nil {
		t.Fatal(err)
	}
	if got, origin, err := grant.Verify(token, "gateway", pin, now); err != nil || got != actor || origin != "origin" {
		t.Fatalf("verify = (%v, %q, %v)", got, origin, err)
	}
	for name, change := range map[string]func(*RegisteredTarget){
		"namespace":           func(p *RegisteredTarget) { p.Namespace = "blue" },
		"capability":          func(p *RegisteredTarget) { p.CapabilityID += "b" },
		"capability revision": func(p *RegisteredTarget) { p.CapabilityRevision += "b" },
		"command":             func(p *RegisteredTarget) { p.CommandID += "b" },
		"command revision":    func(p *RegisteredTarget) { p.CommandRevision += "b" },
		"mode":                func(p *RegisteredTarget) { p.Mode = "wasi-cli-v1" },
		"digest":              func(p *RegisteredTarget) { p.Digest = strings.Repeat("e", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			changed := pin
			change(&changed)
			if _, _, err := grant.Verify(token, "gateway", changed, now); !errors.Is(err, ErrDelegation) {
				t.Fatalf("verify mismatch: %v", err)
			}
		})
	}
	wrongAuthority, err := NewRegisteredRuntimeGrant("authority-b", key)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		grant    *RegisteredRuntimeGrant
		workload string
		now      time.Time
	}{
		{"wrong authority", wrongAuthority, "gateway", now},
		{"wrong workload", grant, "other", now},
		{"exact expiry", grant, "gateway", now.Add(lifetime)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := tc.grant.Verify(token, tc.workload, pin, tc.now); !errors.Is(err, ErrDelegation) {
				t.Fatalf("verify mismatch: %v", err)
			}
		})
	}

	var claims jwt.MapClaims
	decoded, _, err := jwt.NewParser().ParseUnverified(token, jwt.MapClaims{})
	if err != nil {
		t.Fatal(err)
	}
	claims = decoded.Claims.(jwt.MapClaims)
	for _, tc := range []struct {
		field string
		value any
	}{
		{"iss", commandIssuer}, {"aud", []string{registeredRuntimeAudience, trackedRun}},
		{"caller_kind", identity.Workload}, {"credential_id", 1}, {"command_revision", []string{"v2"}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			previous := claims[tc.field]
			defer func() { claims[tc.field] = previous }()
			claims[tc.field] = tc.value
			wrong, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(key)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := grant.Verify(wrong, "gateway", pin, now); !errors.Is(err, ErrDelegation) {
				t.Fatalf("verify invalid claim: %v", err)
			}
		})
	}
}
