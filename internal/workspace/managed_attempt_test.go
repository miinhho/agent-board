package workspace_test

import (
	"context"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

const managedConnector = "provider-installation"

func openManagedAttempts(t *testing.T, ctx context.Context, base durableStore) workspace.ManagedAttemptStore {
	t.Helper()
	store, err := base.(interface {
		OpenManagedAttempts(context.Context) (*workspacestorage.ManagedAttemptStore, error)
	}).OpenManagedAttempts(ctx)
	requireError(t, err, nil)
	return store
}

func managedBinding(attempt string) workspace.ManagedAttemptBinding {
	return workspace.ManagedAttemptBinding{
		AuthorityID: "authority", ExecutionID: "execution", WorkspaceServiceID: "workspace-role",
		Owner:    identity.Actor{Namespace: "space", Principal: identity.Principal{Kind: identity.User, SubjectID: "original-owner"}},
		Workload: identity.Principal{Kind: identity.Workload, SubjectID: "original-worker"},
		RunID:    "run-" + attempt, AttemptID: attempt, WorkspaceID: "workspace", CommandID: "command-" + attempt,
	}
}

func createManagedAttemptWorkspace(t *testing.T, ctx context.Context, base durableStore, binding workspace.ManagedAttemptBinding) {
	t.Helper()
	created, err := base.Reserve(ctx, workspace.Record{ID: binding.WorkspaceID, Owner: binding.Owner,
		Request: workspace.CreateRequest{OperationID: "create-" + binding.WorkspaceID}, Image: "image"})
	requireError(t, err, nil)
	if !created {
		t.Fatal("workspace creation was not reserved")
	}
	_, err = base.Bind(ctx, binding.WorkspaceID, workspace.Runtime{ID: "resource-" + binding.WorkspaceID, ExpiresAt: time.Now().Add(time.Hour)})
	requireError(t, err, nil)
}

func requireManagedState(t *testing.T, got workspace.ManagedAttemptEvidence, err error, want workspace.ManagedAttemptState) {
	t.Helper()
	requireError(t, err, nil)
	if got.State != want {
		t.Fatalf("evidence = %+v, want state %q", got, want)
	}
}

func TestManagedAttemptFenceRestart(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, f storeFixture) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		denied, fenced, running := managedBinding("denied"), managedBinding("fenced"), managedBinding("running")
		base := f.open(t)
		createManagedAttemptWorkspace(t, ctx, base, denied)
		store := openManagedAttempts(t, ctx, base)

		// A legacy fence is not evidence of a managed command's disposition.
		_, stopped, err := base.StopCommand(ctx, fenced.WorkspaceID, fenced.AttemptID)
		requireError(t, err, nil)
		if !stopped {
			t.Fatal("legacy no-start fixture was not persisted")
		}
		evidence, err := store.RequestStop(ctx, fenced)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptUnknown)
		for _, binding := range []workspace.ManagedAttemptBinding{denied, fenced, running} {
			evidence, err = store.Prepare(ctx, binding, managedConnector)
			requireManagedState(t, evidence, err, workspace.ManagedAttemptPrepared)
			if evidence.ProviderCommand.ResourceID != "resource-workspace" || evidence.ProviderCommand.Handle != "" {
				t.Fatalf("unexpected prepared target: %+v", evidence)
			}
		}
		// An aborted seal is neither a refusal receipt nor a reservation.
		closed, stopSeal := context.WithCancel(ctx)
		stopSeal()
		evidence, err = store.SealNoSubmit(closed, denied, workspace.ManagedAdmissionUnavailable)
		requireError(t, err, context.Canceled)
		if evidence != (workspace.ManagedAttemptEvidence{}) {
			t.Fatalf("failed seal returned evidence: %+v", evidence)
		}
		evidence, err = store.Read(ctx, denied)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptPrepared)
		// Drop the first successful refusal reply and recover it after reopen.
		_, err = store.SealNoSubmit(ctx, denied, workspace.ManagedAdmissionDenied)
		requireError(t, err, nil)
		evidence, err = store.RequestStop(ctx, fenced)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptNoStart)
		won, err := store.ReserveSubmission(ctx, running)
		requireError(t, err, nil)
		if !won {
			t.Fatal("prepared attempt did not reserve")
		}
		evidence, err = store.SealNoSubmit(ctx, running, workspace.ManagedAdmissionUnavailable)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptReserved)
		if evidence.AdmissionReason != "" {
			t.Fatalf("reservation became no-submit evidence: %+v", evidence)
		}
		evidence, err = store.RequestStop(ctx, running)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptStopping)
		closeWorkspace(t, base)

		base = f.open(t)
		store = openManagedAttempts(t, ctx, base)
		evidence, err = store.Read(ctx, denied)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptNoSubmit)
		if evidence.AdmissionReason != workspace.ManagedAdmissionDenied {
			t.Fatalf("lost exact refusal reason: %+v", evidence)
		}
		evidence, err = store.SealNoSubmit(ctx, denied, workspace.ManagedAdmissionUnavailable)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptNoSubmit)
		if evidence.AdmissionReason != workspace.ManagedAdmissionDenied {
			t.Fatalf("replay rewrote the refusal: %+v", evidence)
		}
		evidence, err = store.RequestStop(ctx, fenced)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptNoStart)
		for _, binding := range []workspace.ManagedAttemptBinding{denied, fenced, running} {
			won, err := store.ReserveSubmission(ctx, binding)
			requireError(t, err, nil)
			if won {
				t.Fatalf("reopen enabled a new send for %s", binding.AttemptID)
			}
		}
		evidence, err = store.RequestStop(ctx, running)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptStopping)
		if evidence.ProviderCommand.Handle != "" {
			t.Fatalf("guessed a missing handle: %+v", evidence)
		}
		target := workspace.ManagedProviderCommand{ConnectorID: managedConnector, ResourceID: "resource-workspace", Handle: "instance-1"}
		_, err = store.RecordExit(ctx, running, target)
		requireError(t, err, workspace.ErrManagedAttemptConflict)
		evidence, err = store.BindHandle(ctx, running, target)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptStopping)
		other := target
		other.Handle = "unrelated-instance"
		_, err = store.BindHandle(ctx, running, other)
		requireError(t, err, workspace.ErrManagedAttemptConflict)
		_, err = store.RecordExit(ctx, running, other)
		requireError(t, err, workspace.ErrManagedAttemptConflict)
		_, err = store.RecordExit(ctx, running, target)
		requireError(t, err, nil)
		closeWorkspace(t, base)

		store = openManagedAttempts(t, ctx, f.open(t))
		evidence, err = store.RequestStop(ctx, running)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptExited)
		if evidence.ProviderCommand != target {
			t.Fatalf("exit evidence lost exact provider target: %+v", evidence)
		}
	})
}

func TestManagedAttemptExactBinding(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, f storeFixture) {
		ctx := t.Context()
		base := f.open(t)
		binding := managedBinding("exact")
		createManagedAttemptWorkspace(t, ctx, base, binding)
		store := openManagedAttempts(t, ctx, base)
		wrongOwner := binding
		wrongOwner.Owner.SubjectID = "different-owner"
		_, err := store.Prepare(ctx, wrongOwner, managedConnector)
		requireError(t, err, workspace.ErrNotFound)
		evidence, err := store.Prepare(ctx, binding, managedConnector)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptPrepared)
		_, err = store.Prepare(ctx, binding, "other-connector")
		requireError(t, err, workspace.ErrManagedAttemptConflict)
		for _, alter := range []func(*workspace.ManagedAttemptBinding){
			func(b *workspace.ManagedAttemptBinding) { b.AuthorityID = "other-authority" },
			func(b *workspace.ManagedAttemptBinding) { b.ExecutionID = "other-execution" },
			func(b *workspace.ManagedAttemptBinding) { b.WorkspaceServiceID = "other-receiver" },
			func(b *workspace.ManagedAttemptBinding) { b.Owner.Namespace = "foreign" },
			func(b *workspace.ManagedAttemptBinding) { b.Owner.SubjectID = "ORIGINAL-OWNER" },
			func(b *workspace.ManagedAttemptBinding) { b.Workload.SubjectID = "other-worker" },
			func(b *workspace.ManagedAttemptBinding) { b.RunID = "other-run" },
			func(b *workspace.ManagedAttemptBinding) { b.WorkspaceID = "other-workspace" },
			func(b *workspace.ManagedAttemptBinding) { b.CommandID = "other-command" },
		} {
			wrong := binding
			alter(&wrong)
			_, err := store.RequestStop(ctx, wrong)
			requireError(t, err, workspace.ErrManagedAttemptConflict)
		}
		wrongAttempt := binding
		wrongAttempt.AttemptID = "unrelated-attempt"
		evidence, err = store.RequestStop(ctx, wrongAttempt)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptUnknown)
		_, err = store.Prepare(ctx, wrongAttempt, managedConnector)
		requireError(t, err, workspace.ErrManagedAttemptConflict)
		evidence, err = store.Read(ctx, binding)
		requireManagedState(t, evidence, err, workspace.ManagedAttemptPrepared)
	})
}

func TestManagedAttemptCompetingTransitions(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, f storeFixture) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		base := f.open(t)
		createManagedAttemptWorkspace(t, ctx, base, managedBinding("shared"))
		first := openManagedAttempts(t, ctx, base)
		second := openManagedAttempts(t, ctx, f.open(t))
		for _, tc := range []struct {
			name            string
			signal          func(workspace.ManagedAttemptBinding) (workspace.ManagedAttemptEvidence, error)
			first, reserved workspace.ManagedAttemptState
		}{
			{"seal", func(b workspace.ManagedAttemptBinding) (workspace.ManagedAttemptEvidence, error) {
				return first.SealNoSubmit(ctx, b, workspace.ManagedAdmissionUnavailable)
			}, workspace.ManagedAttemptNoSubmit, workspace.ManagedAttemptReserved},
			{"stop", func(b workspace.ManagedAttemptBinding) (workspace.ManagedAttemptEvidence, error) {
				return first.RequestStop(ctx, b)
			}, workspace.ManagedAttemptNoStart, workspace.ManagedAttemptStopping},
		} {
			t.Run(tc.name, func(t *testing.T) {
				binding := managedBinding(tc.name)
				evidence, err := first.Prepare(ctx, binding, managedConnector)
				requireManagedState(t, evidence, err, workspace.ManagedAttemptPrepared)
				type launchResult struct {
					won bool
					err error
				}
				type signalResult struct {
					evidence workspace.ManagedAttemptEvidence
					err      error
				}
				signaled := make(chan signalResult, 1)
				ready, start, launch := make(chan struct{}, 2), make(chan struct{}), make(chan launchResult, 1)
				go func() {
					ready <- struct{}{}
					<-start
					won, err := second.ReserveSubmission(ctx, binding)
					launch <- launchResult{won, err}
				}()
				go func() {
					ready <- struct{}{}
					<-start
					evidence, err := tc.signal(binding)
					signaled <- signalResult{evidence, err}
				}()
				<-ready
				<-ready
				close(start)
				signal := <-signaled
				result := <-launch
				requireError(t, result.err, nil)
				want := tc.first
				if result.won {
					want = tc.reserved
				}
				requireManagedState(t, signal.evidence, signal.err, want)
				evidence, err = second.Read(ctx, binding)
				requireManagedState(t, evidence, err, want)
				won, err := first.ReserveSubmission(ctx, binding)
				requireError(t, err, nil)
				if won {
					t.Fatal("competing transition allowed a second provider send")
				}
			})
		}
	})
}
