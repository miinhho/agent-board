package storage

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
)

const policyTestImage = "ubuntu:test"

var policyTestActor = identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}

type policyTestProvider struct {
	workspace.Provider
	created, found atomic.Int32
	reference      atomic.Pointer[string]
	runtime        workspace.Runtime
	createErr      error
}

func (p *policyTestProvider) Create(_ context.Context, reference, _ string, _ time.Duration) (workspace.Runtime, error) {
	p.created.Add(1)
	p.reference.Store(&reference)
	return p.runtime, p.createErr
}

func (p *policyTestProvider) Find(_ context.Context, reference string) (workspace.Runtime, error) {
	p.found.Add(1)
	if want := p.reference.Load(); want == nil || reference != *want {
		return workspace.Runtime{}, workspace.ErrNotFound
	}
	return p.runtime, nil
}

func policyServiceForTest(t *testing.T, store workspace.PolicyStore, provider workspace.Provider) *workspace.PolicyService {
	t.Helper()
	s, err := workspace.NewPolicyService(store, provider, workspace.CreatePolicyLimits{
		ApprovedImages: []string{policyTestImage, "debian:test"}, MaxTTL: time.Minute, ApprovedCommandMaxTTL: time.Minute,
	}, func(context.Context, identity.Actor) (bool, error) { return true, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.StopObservers)
	return s
}

func setTestPolicy(t *testing.T, ctx context.Context, s *workspace.PolicyService, id, image string, before int64) {
	t.Helper()
	_, err := s.SetCreatePolicy(ctx, policyTestActor, workspace.SetCreatePolicyRequest{RequestID: id, ExpectedRevision: &before,
		Policy: workspace.Config{DefaultImage: image, AllowedImages: []string{image}, DefaultTTL: time.Minute, MaxTTL: time.Minute}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestManagedCreatePolicyReplayWaitsForReservationGate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "workspace.sqlite")
	store, err := OpenSQLiteWithCreatePolicy(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	provider := &policyTestProvider{runtime: workspace.Runtime{ID: "provider-sandbox", ExpiresAt: time.Now().UTC().Add(time.Minute)},
		createErr: errors.New("provider response lost")}
	editor := policyServiceForTest(t, store, provider)
	setTestPolicy(t, ctx, editor, "initial", policyTestImage, 0)

	winnerAtCommit, allowCommit := make(chan struct{}), make(chan struct{})
	replayAtBegin, allowBegin := make(chan struct{}), make(chan struct{})
	releaseCommit := sync.OnceFunc(func() { close(allowCommit) })
	releaseBegin := sync.OnceFunc(func() { close(allowBegin) })
	defer releaseCommit()
	defer releaseBegin()
	winner := policyServiceForTest(t, openSQLitePolicyAtGate(t, path, nil, func() {
		close(winnerAtCommit)
		select {
		case <-allowCommit:
		case <-ctx.Done():
		}
	}), provider)
	replayer := policyServiceForTest(t, openSQLitePolicyAtGate(t, path, func() {
		close(replayAtBegin)
		select {
		case <-allowBegin:
		case <-ctx.Done():
		}
	}, nil), provider)
	req := workspace.CreateRequest{OperationID: "contended", Image: policyTestImage, TTL: time.Minute}
	winnerReply := make(chan error, 1)
	go func() {
		_, err := winner.Create(ctx, policyTestActor, req)
		winnerReply <- err
	}()
	select {
	case <-winnerAtCommit:
	case <-ctx.Done():
		t.Fatal("winner did not reach reservation commit")
	}
	type reply struct {
		space workspace.Workspace
		err   error
	}
	replayReply := make(chan reply, 1)
	go func() {
		space, err := replayer.Create(ctx, policyTestActor, req)
		replayReply <- reply{space, err}
	}()
	select {
	case <-replayAtBegin:
	case result := <-replayReply:
		t.Fatalf("replay completed before entering its transaction: %+v", result)
	case <-ctx.Done():
		t.Fatal("replay did not reach reservation gate")
	}
	// An unlocked read by the contender could only have cached a miss.
	if _, err := store.FindOperation(ctx, policyTestActor, req.OperationID); !errors.Is(err, workspace.ErrNotFound) {
		t.Fatalf("uncommitted reservation visible: %v", err)
	}
	releaseCommit()
	select {
	case err := <-winnerReply:
		if !errors.Is(err, workspace.ErrCreateUnknown) {
			t.Fatalf("winning create should be ambiguous: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("winning create did not return after commit")
	}
	setTestPolicy(t, ctx, editor, "remove-old-image", "debian:test", 1)
	releaseBegin()
	select {
	case got := <-replayReply:
		if id := provider.reference.Load(); got.err != nil || id == nil || got.space.ID != *id || got.space.Image != req.Image || !got.space.ExpiresAt.Equal(provider.runtime.ExpiresAt) {
			t.Fatalf("replay returned the wrong original binding: %+v (%v)", got.space, got.err)
		}
	case <-ctx.Done():
		t.Fatal("replay did not complete after the edit")
	}
	if submitted, lookedUp := provider.created.Load(), provider.found.Load(); submitted != 1 || lookedUp != 1 {
		t.Fatalf("provider creates = %d, finds = %d; want one of each", submitted, lookedUp)
	}
}

func TestManagedCreatePolicyReservationRollback(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			var store interface {
				workspace.PolicyStore
				io.Closer
			}
			var db *sql.DB
			var install []string
			drop := `DROP TRIGGER workspace_test_pin_failure`
			switch engine {
			case "sqlite":
				s, err := OpenSQLiteWithCreatePolicy(ctx, filepath.Join(t.TempDir(), "workspace.sqlite"))
				if err != nil {
					t.Fatal(err)
				}
				store, db = s, s.db
				install = []string{`CREATE TRIGGER workspace_test_pin_failure BEFORE INSERT ON workspace_create_inputs
					BEGIN SELECT RAISE(ABORT, 'pin refused'); END`}
			case "mysql", "postgres":
				s, err := OpenServerStoreWithCreatePolicy(ctx, engine, dbtest.DSN(t, engine))
				if err != nil {
					t.Fatal(err)
				}
				store, db = s, s.db
				if engine == "mysql" {
					install = []string{`CREATE TRIGGER workspace_test_pin_failure BEFORE INSERT ON workspace_create_inputs
						FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'pin refused'`}
				} else {
					install = []string{`CREATE FUNCTION workspace_test_refuse_pin() RETURNS trigger LANGUAGE plpgsql AS $$
						BEGIN RAISE EXCEPTION 'pin refused'; END; $$`,
						`CREATE TRIGGER workspace_test_pin_failure BEFORE INSERT ON workspace_create_inputs
						FOR EACH ROW EXECUTE FUNCTION workspace_test_refuse_pin()`}
					drop += ` ON workspace_create_inputs`
				}
			}
			t.Cleanup(func() { _ = store.Close() })
			provider := &policyTestProvider{runtime: workspace.Runtime{ID: "provider-sandbox", ExpiresAt: time.Now().UTC().Add(time.Minute)}}
			svc := policyServiceForTest(t, store, provider)
			setTestPolicy(t, ctx, svc, "initial", policyTestImage, 0)
			for _, stmt := range install {
				if _, err := db.ExecContext(ctx, stmt); err != nil {
					t.Fatal(err)
				}
			}
			req := workspace.CreateRequest{OperationID: "retry-after-rollback"}
			if _, err := svc.Create(ctx, policyTestActor, req); err == nil || !strings.Contains(err.Error(), "pin refused") {
				t.Fatalf("creation did not fail at the pin write: %v", err)
			}
			if provider.created.Load() != 0 {
				t.Fatal("provider contacted before both reservation writes committed")
			}
			if _, err := store.FindOperation(ctx, policyTestActor, req.OperationID); !errors.Is(err, workspace.ErrNotFound) {
				t.Fatalf("failed pin left a reservation behind: %v", err)
			}
			if _, err := db.ExecContext(ctx, drop); err != nil {
				t.Fatal(err)
			}
			got, err := svc.Create(ctx, policyTestActor, req)
			if err != nil || provider.created.Load() != 1 || got.Image != policyTestImage || !got.ExpiresAt.Equal(provider.runtime.ExpiresAt) {
				t.Fatalf("retry could not submit and bind the same operation: %+v (%v)", got, err)
			}
		})
	}
}
