package workspace

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestManagedAttemptWorkspaceLifecycle(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "lifecycle.sqlite")
			if driver != "sqlite" {
				path = dbtest.DSN(t, driver)
			}
			var now atomic.Pointer[time.Time]
			previous := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
			expires := previous.Add(time.Hour)
			now.Store(&previous)
			open := func() (lifecycleWorkspaceStore, *ManagedAttemptStore) {
				t.Helper()
				var base lifecycleWorkspaceStore
				var err error
				if driver == "sqlite" {
					base, err = OpenSQLite(ctx, path)
				} else {
					base, err = OpenServerStore(ctx, driver, path)
				}
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = base.Close() })
				store, err := base.OpenManagedAttempts(ctx)
				if err != nil {
					t.Fatal(err)
				}
				store.now = func() time.Time { return *now.Load() }
				return base, store
			}
			check := func(state ManagedAttemptState, wantErr error) func(ManagedAttemptEvidence, error) {
				t.Helper()
				return func(evidence ManagedAttemptEvidence, err error) {
					t.Helper()
					if !errors.Is(err, wantErr) || evidence.State != state || evidence.AdmissionReason != "" {
						t.Fatalf("evidence = %+v (%v), want state %q, no Access reason and error %v", evidence, err, state, wantErr)
					}
				}
			}
			binding := func(id, workspace string) ManagedAttemptBinding {
				return ManagedAttemptBinding{
					AuthorityID: "authority", ExecutionID: "execution", WorkspaceServiceID: "workspace-role",
					Owner:    identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}},
					Workload: identity.Principal{Kind: identity.Workload, SubjectID: "original-worker"},
					RunID:    "run-" + id, AttemptID: id, WorkspaceID: workspace, CommandID: "command-" + id,
				}
			}
			base, store := open()
			aEarly, aLate := binding("a-early", "expires"), binding("a-late", "expires")
			dEarly, dLate := binding("d-early", "deleted"), binding("d-late", "deleted")
			for _, b := range []ManagedAttemptBinding{aEarly, dEarly} {
				until := expires
				if b == dEarly {
					until = expires.Add(time.Hour)
				}
				made, err := base.Reserve(ctx, Record{ID: b.WorkspaceID, Owner: b.Owner, Image: "image",
					Request: CreateRequest{OperationID: "create-" + b.WorkspaceID}})
				if err != nil || !made {
					t.Fatalf("reserve Workspace: %t %v", made, err)
				}
				if _, err := base.Bind(ctx, b.WorkspaceID, Runtime{ID: "provider-" + b.WorkspaceID, ExpiresAt: until}); err != nil {
					t.Fatal(err)
				}
			}
			for _, b := range []ManagedAttemptBinding{aEarly, aLate, dEarly, dLate} {
				check(ManagedAttemptPrepared, nil)(store.Prepare(ctx, b, "connector"))
			}
			for _, b := range []ManagedAttemptBinding{aEarly, dEarly} {
				won, err := store.ReserveSubmission(ctx, b)
				if err != nil || !won {
					t.Fatalf("active Workspace did not reserve: %t %v", won, err)
				}
			}
			wrong := binding("wrong-owner", aLate.WorkspaceID)
			wrong.Owner.SubjectID = "someone-else"
			check(ManagedAttemptUnknown, ErrNotFound)(store.Prepare(ctx, wrong, "connector"))
			wrong = aLate
			wrong.Owner.SubjectID = "someone-else"
			if won, err := store.ReserveSubmission(ctx, wrong); won || !errors.Is(err, ErrManagedAttemptConflict) {
				t.Fatalf("wrong owner affected the original reservation: %t %v", won, err)
			}
			if err := base.Close(); err != nil {
				t.Fatal(err)
			}
			base, store = open()
			check(ManagedAttemptPrepared, nil)(store.Read(ctx, aLate))
			reserveAfterWorkspaceClockAdvance(t, ctx, store, aLate, func() { now.Store(&expires) })
			check(ManagedAttemptNoStart, nil)(store.RequestStop(ctx, aLate))
			unprepared := binding("never-prepared", aLate.WorkspaceID)
			check(ManagedAttemptUnknown, ErrNotFound)(store.Prepare(ctx, unprepared, "connector"))
			check(ManagedAttemptUnknown, nil)(store.Read(ctx, unprepared))
			if err := base.MarkDeleted(ctx, dLate.WorkspaceID); err != nil {
				t.Fatal(err)
			}
			check(ManagedAttemptUnknown, ErrNotFound)(store.Prepare(ctx, dLate, "connector"))
			if won, err := store.ReserveSubmission(ctx, dLate); won || err != nil {
				t.Fatalf("deleted Workspace opened a new submission: %t %v", won, err)
			}
			check(ManagedAttemptNoStart, nil)(store.Read(ctx, dLate))
			for _, b := range []ManagedAttemptBinding{aEarly, dEarly} {
				check(ManagedAttemptReserved, nil)(store.SealNoSubmit(ctx, b, ManagedAdmissionDenied))
				check(ManagedAttemptStopping, nil)(store.RequestStop(ctx, b))
				command := ManagedProviderCommand{ConnectorID: "connector", ResourceID: "provider-" + b.WorkspaceID, Handle: "original-" + b.AttemptID}
				check(ManagedAttemptStopping, nil)(store.BindHandle(ctx, b, command))
				check(ManagedAttemptExited, nil)(store.RecordExit(ctx, b, command))
			}
			if err := base.Close(); err != nil {
				t.Fatal(err)
			}
			_, store = open()
			check(ManagedAttemptNoStart, nil)(store.Read(ctx, aLate))
			check(ManagedAttemptNoStart, nil)(store.Read(ctx, dLate))
			check(ManagedAttemptExited, nil)(store.Read(ctx, aEarly))
			check(ManagedAttemptExited, nil)(store.Read(ctx, dEarly))
		})
	}
}

type lifecycleWorkspaceStore interface {
	Store
	io.Closer
	OpenManagedAttempts(context.Context) (*ManagedAttemptStore, error)
}

func reserveAfterWorkspaceClockAdvance(t *testing.T, ctx context.Context, store *ManagedAttemptStore, binding ManagedAttemptBinding, advance func()) {
	t.Helper()
	// Hold the pool's only connection so the reservation has to wait before
	// it can lock and read the Workspace. Advance the clock while it waits.
	store.db.SetMaxOpenConns(1)
	conn, err := store.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	waits := store.db.Stats().WaitCount
	type result struct {
		won bool
		err error
	}
	done := make(chan result, 1)
	go func() {
		won, err := store.ReserveSubmission(ctx, binding)
		done <- result{won, err}
	}()
	for store.db.Stats().WaitCount == waits {
		select {
		case got := <-done:
			t.Fatalf("reservation bypassed the held connection: %+v", got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		default:
			runtime.Gosched()
		}
	}
	advance()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if got := <-done; got.won || got.err != nil {
		t.Fatalf("Workspace expired while waiting, reservation = %t %v", got.won, got.err)
	}
}
