package auth_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestTrackedGrantBindsAuthorityPurposeAndExactAttempt(t *testing.T) {
	runKey, stopKey := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	grant, err := auth.NewTrackedGrant("authority-a", runKey, stopKey)
	if err != nil {
		t.Fatal(err)
	}
	other, err := auth.NewTrackedGrant("authority-b", runKey, stopKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.NewTrackedGrant("authority-a", runKey, runKey); !errors.Is(err, auth.ErrDelegation) {
		t.Fatalf("reused key: %v", err)
	}
	owner := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	target := auth.TrackedTarget{Namespace: "red", Workspace: "workspace-a", Attempt: "attempt-a"}
	now := time.Unix(1_700_000_000, 0)
	run, err := grant.IssueRun(owner, "worker-a", target.Workspace, target.Attempt, now)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := grant.IssueStop(owner, "worker-a", target.Workspace, target.Attempt, now)
	if err != nil {
		t.Fatal(err)
	}
	if got, worker, err := grant.VerifyRun(run, target, now); err != nil || got != owner || worker != "worker-a" {
		t.Fatalf("run scope: %v %q %v", got, worker, err)
	}
	if got, err := grant.VerifyStop(stop, target, now); err != nil || got != owner {
		t.Fatalf("stop scope: %v %v", got, err)
	}
	for _, tc := range []struct {
		name, token string
		checker     *auth.TrackedGrant
		target      auth.TrackedTarget
		at          time.Time
	}{
		{"run as stop", run, grant, target, now},
		{"different authority", stop, other, target, now},
		{"different namespace", stop, grant, auth.TrackedTarget{Namespace: "blue", Workspace: target.Workspace, Attempt: target.Attempt}, now},
		{"different workspace", stop, grant, auth.TrackedTarget{Namespace: target.Namespace, Workspace: "workspace-b", Attempt: target.Attempt}, now},
		{"different attempt", stop, grant, auth.TrackedTarget{Namespace: target.Namespace, Workspace: target.Workspace, Attempt: "attempt-b"}, now},
		{"expired", stop, grant, target, now.Add(time.Minute)},
		{"future", stop, grant, target, now.Add(-10 * time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := tc.checker.VerifyStop(tc.token, tc.target, tc.at); !errors.Is(err, auth.ErrDelegation) || got.Valid() {
				t.Fatalf("accepted stop: %v %v", got, err)
			}
		})
	}
	if _, _, err := grant.VerifyRun(stop, target, now); !errors.Is(err, auth.ErrDelegation) {
		t.Fatalf("stop used to launch: %v", err)
	}
}
