package workspace_test

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

type directCommandFixture struct {
	workspace.Provider
	expiry      time.Time
	deadline    time.Time
	submissions int
}

func (p *directCommandFixture) Create(context.Context, string, string, time.Duration) (workspace.Runtime, error) {
	return workspace.Runtime{ID: "provider-binding", State: "Running", ExpiresAt: p.expiry}, nil
}

func (p *directCommandFixture) Run(context.Context, string, workspace.Command) (workspace.RunResult, error) {
	p.submissions++
	return workspace.RunResult{}, io.ErrUnexpectedEOF
}

func (p *directCommandFixture) RunDirect(ctx context.Context, id string, command workspace.Command, beforeSubmit func() error) (workspace.RunResult, error) {
	p.deadline, _ = ctx.Deadline()
	if err := beforeSubmit(); err != nil {
		return workspace.RunResult{}, err
	}
	return p.Run(ctx, id, command)
}

func TestDirectCommandSubmissionBoundary(t *testing.T) {
	ctx := t.Context()
	provider := &directCommandFixture{expiry: time.Now().UTC().Truncate(time.Second).Add(time.Minute)}
	store, err := workspacestorage.OpenSQLiteWithCreatePolicy(ctx, filepath.Join(t.TempDir(), "workspace.sqlite"))
	requireError(t, err, nil)
	t.Cleanup(func() { closeWorkspace(t, store) })
	operator := func(context.Context, identity.Actor) (bool, error) { return true, nil }
	svc, err := workspace.NewPolicyService(store, provider, managedPolicyLimits(), operator)
	requireError(t, err, nil)
	t.Cleanup(svc.StopObservers)
	_, err = svc.SetCreatePolicy(ctx, policyOperator, policyMutation("set", 0, ubuntuPolicy()))
	requireError(t, err, nil)
	binding, err := svc.Create(ctx, policyOperator, workspace.CreateRequest{OperationID: "create"})
	requireError(t, err, nil)
	command := workspace.Command{Argv: []string{"program"}}
	denied := errors.New("caller no longer admitted")
	var checkDeadline time.Time
	_, err = svc.RunDirect(ctx, policyOperator, binding.ID, command, func(ctx context.Context) error {
		checkDeadline, _ = ctx.Deadline()
		return denied
	})
	var refusal *workspace.DirectCommandNotSubmitted
	if !errors.As(err, &refusal) || !errors.Is(err, denied) || provider.submissions != 0 ||
		!checkDeadline.Equal(binding.ExpiresAt) || !provider.deadline.Equal(checkDeadline) {
		t.Fatalf("veto = %v, provider submissions = %d, binding/gate/provider deadlines %v/%v/%v",
			err, provider.submissions, binding.ExpiresAt, checkDeadline, provider.deadline)
	}

	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	limit, _ := short.Deadline()
	_, err = svc.RunDirect(short, policyOperator, binding.ID, command, func(ctx context.Context) error {
		checkDeadline, _ = ctx.Deadline()
		return nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &refusal) || provider.submissions != 1 ||
		!checkDeadline.Equal(limit) || !provider.deadline.Equal(limit) {
		t.Fatalf("post-submit error = %v, submissions = %d, caller/gate/provider deadlines %v/%v/%v",
			err, provider.submissions, limit, checkDeadline, provider.deadline)
	}

	// Erasing the optional capability must not invoke the ordinary Run path.
	ungated, err := workspace.NewPolicyService(store, struct{ workspace.Provider }{provider}, managedPolicyLimits(), operator)
	requireError(t, err, nil)
	t.Cleanup(ungated.StopObservers)
	_, err = ungated.RunDirect(ctx, policyOperator, binding.ID, command, func(context.Context) error { return nil })
	if !errors.As(err, &refusal) || !errors.Is(err, workspace.ErrDirectCommandUnavailable) || provider.submissions != 1 {
		t.Fatalf("ungated provider: error = %v, submissions = %d", err, provider.submissions)
	}
}
