package auth

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestCommandDelegationCannotAuthorizeRawWorkspaceCommand(t *testing.T) {
	d, err := NewDelegation(strings.Repeat("k", 32))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	user := identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}
	worker := identity.Actor{Namespace: user.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "gateway"}}
	token, err := d.IssueCommand(user, worker.SubjectID, "command", "v1", now)
	if err != nil {
		t.Fatal(err)
	}
	if owner, err := d.VerifyCommand(token, worker, "command", "v1", now); err != nil || owner != user {
		t.Fatalf("approved command owner: %+v, %v", owner, err)
	}
	if _, err := d.Verify(token, worker, "command", now); !errors.Is(err, ErrDelegation) {
		t.Fatalf("command token accepted by raw Workspace verifier: %v", err)
	}
	if _, err := d.VerifyCommand(token, worker, "command", "v2", now); !errors.Is(err, ErrDelegation) {
		t.Fatalf("command token accepted for a different revision: %v", err)
	}
	raw, err := d.Issue(user, worker.SubjectID, "command", now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.VerifyCommand(raw, worker, "command", "v1", now); !errors.Is(err, ErrDelegation) {
		t.Fatalf("raw Workspace token accepted by approved command verifier: %v", err)
	}
}
