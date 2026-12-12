package execution

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestInstalledSQLiteTrackedStopsUseExactClaimAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "installed.db")
	testInstalledTrackedStopsAcrossRestart(t, func(ctx context.Context) (*WorkloadAssignmentStore, error) {
		return OpenInstalledSQLite(ctx, path)
	})
}

func testInstalledTrackedStopsAcrossRestart(t *testing.T, open installedOpen) {
	t.Helper()
	ctx := t.Context()
	store, err := open(ctx)
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	now := ClockTime(time.Now())
	store.store.setClock(func() time.Time { return now })
	var foreground []CommandStopClaim
	runner := installedTestRunner{stop: func(claim CommandStopClaim) (bool, error) {
		peer, err := store.store.ClaimCommandStop(ctx, claim.RunID, claim.AttemptID)
		check(t, err)
		if peer.Token != "" {
			t.Fatal("runner received a claim before the stop lease committed")
		}
		due, sampled, err := store.store.NextCommandStop(ctx)
		check(t, err)
		if !due.After(sampled) {
			t.Fatalf("leased stop still appears due: deadline=%v sampled=%v", due, sampled)
		}
		foreground = append(foreground, claim)
		return len(foreground) == 1, nil
	}}
	s, assignments := installedServices(t, store, Config{Runner: runner}, nil)
	setInstalledTestAssignment(t, assignments, "enroll-a", "worker-a", 0)
	task := makeTask(t, s, "plain", spec())
	first := makeRun(t, s, task, "confirmed-in-rpc", nil)
	inFirst := claimRun(t, s, first.ID)
	now = now.Add(time.Microsecond)
	second := makeRun(t, s, task, "pending-on-restart", nil)
	inSecond := claimRun(t, s, second.ID)
	setInstalledTestAssignment(t, assignments, "rotate-b", "worker-b", 1)

	for i, in := range []AttemptInput{inFirst, inSecond} {
		canceled, err := s.CancelRun(ctx, testOwner, in.Run.ID)
		check(t, err)
		want := "confirmed"
		if i == 1 {
			want = "pending"
		}
		if canceled.Status != RunCanceled || canceled.CommandStop != want || len(foreground) != i+1 {
			t.Fatalf("foreground cancellation = %+v with %d calls, want %s and %d calls", canceled, len(foreground), want, i+1)
		}
		assertInstalledStopClaim(t, foreground[i], in)
	}
	check(t, store.Close())

	store, err = open(ctx)
	check(t, err)
	defer func() { check(t, store.Close()) }()
	store.store.setClock(func() time.Time { return now })
	due, sampled, err := store.store.NextCommandStop(ctx)
	check(t, err)
	if !sampled.Equal(now) || !due.Equal(now.Add(time.Second)) {
		t.Fatalf("reopen lost pending cooldown: deadline=%v sampled=%v", due, sampled)
	}
	now = due
	background := make(chan CommandStopClaim, 2)
	s, _ = installedServices(t, store, Config{Runner: installedTestRunner{stop: func(claim CommandStopClaim) (bool, error) {
		background <- claim
		return true, nil
	}}}, nil)
	fresh := makeRun(t, s, task, "fresh-after-reopen", nil)
	in := claimRun(t, s, fresh.ID)
	if in.WorkloadID != "worker-b" {
		t.Fatalf("fresh Run after restart did not use B: %+v", in)
	}
	check(t, s.finishProgram(ctx, in, Outcome{}, nil))
	check(t, s.Start(ctx))
	defer func() { check(t, s.Stop(context.Background())) }()
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	select {
	case claim := <-background:
		assertInstalledStopClaim(t, claim, inSecond)
		if claim.Token == foreground[1].Token {
			t.Fatal("startup reused the previously settled lease token")
		}
	case <-deadline.Done():
		t.Fatal("startup never dispatched the pending stop")
	}
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		run, err := s.GetRun(deadline, testOwner, second.ID)
		check(t, err)
		if run.CommandStop == "confirmed" {
			break
		}
		select {
		case <-tick.C:
		case <-deadline.Done():
			t.Fatal("startup did not persist confirmation of the exact stop")
		}
	}
}

func assertInstalledStopClaim(t *testing.T, claim CommandStopClaim, in AttemptInput) {
	t.Helper()
	if claim.Owner != testOwner || claim.WorkspaceID != in.Spec.WorkspaceID || claim.RunID != in.Run.ID ||
		claim.AttemptID != in.Attempt.ID || claim.WorkloadID != "worker-a" || claim.Token == "" {
		t.Fatalf("stop claim did not target the exact original attempt: %+v", claim)
	}
}

func TestInstalledSQLiteRejectsLegacyStopCapability(t *testing.T) {
	ctx := t.Context()
	store, err := OpenInstalledSQLite(ctx, filepath.Join(t.TempDir(), "installed.db"))
	check(t, err)
	defer func() { check(t, store.Close()) }()
	_, _, err = NewManagedWorkloadAssignmentServices(store, Config{Runner: stoppingRunner{}},
		func(context.Context, identity.Actor) (bool, error) { return true, nil },
		func(context.Context, string, string, string) error { return nil })
	wantError(t, err, ErrInvalid)
}

func TestInstalledServerTrackedStopsUseExactClaimAcrossRestart(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			_, open := installedServerFixture(t, driver)
			testInstalledTrackedStopsAcrossRestart(t, open)
		})
	}
}
