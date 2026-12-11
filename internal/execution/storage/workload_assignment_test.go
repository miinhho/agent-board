package storage

import (
	"context"
	"errors"
	"github.com/miinhho/agent-board/internal/execution"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func sqliteAssignmentFixture(t *testing.T) installedOpen {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	return func(ctx context.Context) (*WorkloadAssignmentStore, error) {
		return OpenInstalledSQLite(ctx, path)
	}
}

func TestWorkloadAssignmentRestartAndScope(t *testing.T) {
	testWorkloadAssignmentRestartAndScope(t, sqliteAssignmentFixture(t))
}

func testWorkloadAssignmentRestartAndScope(t *testing.T, open installedOpen) {
	ctx := t.Context()
	store, err := open(ctx)
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	operator, otherOperator := testOwner, testOwner
	otherOperator.SubjectID = "second-operator"
	otherNamespace := operator
	otherNamespace.Namespace = "second"
	member, worker := operator, operator
	member.SubjectID = "member"
	worker.Kind = identity.Workload
	outage := errors.New("Access unavailable")
	var operatorErr, targetErr error
	var admitted int
	service := func() *execution.WorkloadAssignmentService {
		svc, err := execution.NewWorkloadAssignmentService(store, func(_ context.Context, actor identity.Actor) (bool, error) {
			return actor == operator || actor == otherOperator || actor == otherNamespace, operatorErr
		}, func(_ context.Context, ns, owner, workload string) error {
			admitted++
			if (ns != operator.Namespace && ns != otherNamespace.Namespace) || owner == "" || workload == "" {
				t.Errorf("unscoped target admission: %q %q %q", ns, owner, workload)
			}
			return targetErr
		})
		check(t, err)
		return svc
	}
	svc := service()
	initial, err := svc.GetWorkloadAssignment(ctx, operator, "owner")
	check(t, err)
	if initial != (execution.WorkloadAssignment{Namespace: operator.Namespace, OwnerID: "owner"}) {
		t.Fatalf("never initialized: %+v", initial)
	}
	create := execution.SetWorkloadAssignmentRequest{RequestID: "set", OwnerID: "owner", WorkloadID: "worker-a", ExpectedRevision: new(execution.AssignmentRevision(0))}
	wrongNamespace := operator
	wrongNamespace.Namespace = "unadmitted"
	for _, denied := range []identity.Actor{member, worker, wrongNamespace} {
		_, err := svc.SetWorkloadAssignment(ctx, denied, create)
		wantError(t, err, execution.ErrAssignmentDenied)
		_, err = svc.GetWorkloadAssignment(ctx, denied, "owner")
		wantError(t, err, execution.ErrAssignmentDenied)
		_, err = svc.ClearWorkloadAssignment(ctx, denied, execution.ClearWorkloadAssignmentRequest{RequestID: "clear", OwnerID: "owner", ExpectedRevision: new(execution.AssignmentRevision(0))})
		wantError(t, err, execution.ErrAssignmentDenied)
	}
	missing := create
	missing.ExpectedRevision = nil
	_, err = svc.SetWorkloadAssignment(ctx, operator, missing)
	wantError(t, err, execution.ErrInvalid)
	if admitted != 0 {
		t.Fatal("unauthorized or malformed requests reached target admission")
	}
	targetErr = execution.ErrAssignmentUnavailable
	_, err = svc.SetWorkloadAssignment(ctx, operator, create)
	wantError(t, err, execution.ErrAssignmentUnavailable)
	targetErr = nil
	created, err := svc.SetWorkloadAssignment(ctx, operator, create)
	check(t, err)
	if created.Action != execution.WorkloadAssignmentSet || created.ExpectedRevision != 0 || created.Assignment.Revision != 1 || created.Assignment.WorkloadID != "worker-a" {
		t.Fatalf("incorrect original receipt: %+v", created)
	}
	// Scoped request IDs permit the same ID from another operator and namespace.
	rotated, err := svc.SetWorkloadAssignment(ctx, otherOperator, execution.SetWorkloadAssignmentRequest{RequestID: "set", OwnerID: "owner", WorkloadID: "worker-b", ExpectedRevision: new(execution.AssignmentRevision(1))})
	check(t, err)
	if rotated.Assignment.Revision != 2 || rotated.Assignment.WorkloadID != "worker-b" {
		t.Fatalf("rotation receipt: %+v", rotated)
	}
	_, err = svc.SetWorkloadAssignment(ctx, operator, execution.SetWorkloadAssignmentRequest{RequestID: "reassign", OwnerID: "different-owner", WorkloadID: "worker-a", ExpectedRevision: new(execution.AssignmentRevision(0))})
	wantError(t, err, execution.ErrAssignmentUnavailable)
	foreign, err := svc.SetWorkloadAssignment(ctx, otherNamespace, execution.SetWorkloadAssignmentRequest{RequestID: "set", OwnerID: "different-owner", WorkloadID: "worker-a", ExpectedRevision: new(execution.AssignmentRevision(0))})
	check(t, err)
	if foreign.Assignment.Namespace != otherNamespace.Namespace || foreign.Assignment.OwnerID != "different-owner" {
		t.Fatalf("wrong namespace or owner for independent assignment: %+v", foreign)
	}
	stale := execution.SetWorkloadAssignmentRequest{RequestID: "stale", OwnerID: "owner", WorkloadID: "worker-c", ExpectedRevision: new(execution.AssignmentRevision(1))}
	targetErr = outage
	_, err = svc.SetWorkloadAssignment(ctx, operator, stale)
	wantError(t, err, execution.ErrAssignmentRevision)
	targetErr = nil
	conflicting := create
	conflicting.WorkloadID = ""
	_, err = svc.SetWorkloadAssignment(ctx, operator, conflicting)
	wantError(t, err, execution.ErrConflict)
	_, err = svc.ClearWorkloadAssignment(ctx, operator, execution.ClearWorkloadAssignmentRequest{RequestID: "set", OwnerID: "owner", ExpectedRevision: new(execution.AssignmentRevision(0))})
	wantError(t, err, execution.ErrConflict)
	clear := execution.ClearWorkloadAssignmentRequest{RequestID: "clear", OwnerID: "owner", ExpectedRevision: new(execution.AssignmentRevision(2))}
	targetErr = outage
	beforeClear := admitted
	cleared, err := svc.ClearWorkloadAssignment(ctx, operator, clear)
	check(t, err)
	if cleared.Action != execution.WorkloadAssignmentClear || cleared.Assignment.Revision != 3 || cleared.Assignment.WorkloadID != "" || admitted != beforeClear {
		t.Fatalf("clear depended on target admission or erased revision: %+v", cleared)
	}
	operatorErr = outage
	_, err = svc.SetWorkloadAssignment(ctx, operator, create)
	wantError(t, err, outage)
	_, err = svc.ClearWorkloadAssignment(ctx, operator, clear)
	wantError(t, err, outage)
	operatorErr = nil
	_, err = svc.SetWorkloadAssignment(ctx, member, create)
	wantError(t, err, execution.ErrAssignmentDenied)

	check(t, store.Close())
	store, err = open(ctx)
	check(t, err)
	svc = service()
	got, err := svc.GetWorkloadAssignment(ctx, operator, "owner")
	check(t, err)
	if got != cleared.Assignment {
		t.Fatalf("cleared revision lost on restart: %+v", got)
	}
	replayed, err := svc.SetWorkloadAssignment(ctx, operator, create)
	check(t, err)
	if replayed != created || admitted != beforeClear {
		t.Fatalf("exact replay called target admission or did not return the original receipt: %+v", replayed)
	}
	replayed, err = svc.ClearWorkloadAssignment(ctx, operator, clear)
	check(t, err)
	if replayed != cleared {
		t.Fatalf("clear receipt changed: %+v", replayed)
	}
	targetErr = nil
	_, err = svc.SetWorkloadAssignment(ctx, operator, execution.SetWorkloadAssignmentRequest{RequestID: "reuse-b", OwnerID: "different-owner", WorkloadID: "worker-b", ExpectedRevision: new(execution.AssignmentRevision(0))})
	wantError(t, err, execution.ErrAssignmentUnavailable)
	reuse, err := svc.SetWorkloadAssignment(ctx, operator, execution.SetWorkloadAssignmentRequest{RequestID: "reuse-a", OwnerID: "owner", WorkloadID: "worker-a", ExpectedRevision: new(execution.AssignmentRevision(3))})
	check(t, err)
	if reuse.Assignment.Revision != 4 || reuse.Assignment.WorkloadID != "worker-a" {
		t.Fatalf("historical owner could not reuse worker: %+v", reuse)
	}
	got, err = svc.GetWorkloadAssignment(ctx, otherNamespace, "different-owner")
	check(t, err)
	if got != foreign.Assignment {
		t.Fatalf("same worker's other namespace assignment changed: %+v", got)
	}
}

func TestWorkloadAssignmentInterleavedWrites(t *testing.T) {
	testWorkloadAssignmentInterleavedWrites(t, sqliteAssignmentFixture(t))
}

func testWorkloadAssignmentInterleavedWrites(t *testing.T, open installedOpen) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	connect := func() *WorkloadAssignmentStore {
		store, err := open(ctx)
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		return store
	}
	firstStore, secondStore := connect(), connect()
	operator := func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }
	allow := func(context.Context, string, string, string) error { return nil }
	type result struct {
		receipt execution.WorkloadAssignmentReceipt
		err     error
	}
	await := func(signal <-chan struct{}, completed <-chan result) {
		t.Helper()
		select {
		case <-signal:
		case got := <-completed:
			t.Fatalf("assignment returned before admission was reached: %+v", got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	entered, release := make(chan struct{}), make(chan struct{})
	paused, err := execution.NewWorkloadAssignmentService(firstStore, operator, func(ctx context.Context, _, _, _ string) error {
		close(entered)
		select {
		case <-release:
			return errors.New("candidate admission unavailable")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	check(t, err)
	fast, err := execution.NewWorkloadAssignmentService(secondStore, operator, allow)
	check(t, err)
	set := func(svc *execution.WorkloadAssignmentService, req execution.SetWorkloadAssignmentRequest, output chan<- result) {
		r, err := svc.SetWorkloadAssignment(ctx, testOwner, req)
		output <- result{r, err}
	}
	req := execution.SetWorkloadAssignmentRequest{RequestID: "create", OwnerID: "owner", WorkloadID: "worker-a", ExpectedRevision: new(execution.AssignmentRevision(0))}
	pending := make(chan result, 1)
	go set(paused, req, pending)
	await(entered, pending)
	won, err := fast.SetWorkloadAssignment(ctx, testOwner, req)
	check(t, err)
	_, err = fast.SetWorkloadAssignment(ctx, testOwner, execution.SetWorkloadAssignmentRequest{RequestID: "rotate", OwnerID: "owner", WorkloadID: "worker-b", ExpectedRevision: new(execution.AssignmentRevision(1))})
	check(t, err)
	close(release)
	late := <-pending
	if late.err != nil || late.receipt != won {
		t.Fatalf("replay lost to admission outage or stale revision: %+v", late)
	}

	ready, goWrite := make(chan struct{}, 2), make(chan struct{})
	barrier := func(ctx context.Context, _, _, _ string) error {
		ready <- struct{}{}
		select {
		case <-goWrite:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a, err := execution.NewWorkloadAssignmentService(firstStore, operator, barrier)
	check(t, err)
	b, err := execution.NewWorkloadAssignmentService(secondStore, operator, barrier)
	check(t, err)
	results := make(chan result, 2)
	go set(a, execution.SetWorkloadAssignmentRequest{RequestID: "one", OwnerID: "owner", WorkloadID: "worker-c", ExpectedRevision: new(execution.AssignmentRevision(2))}, results)
	go set(b, execution.SetWorkloadAssignmentRequest{RequestID: "two", OwnerID: "owner", WorkloadID: "worker-d", ExpectedRevision: new(execution.AssignmentRevision(2))}, results)
	await(ready, results)
	await(ready, results)
	close(goWrite)
	one, two := <-results, <-results
	if two.err == nil {
		one, two = two, one
	}
	if one.err != nil || !errors.Is(two.err, execution.ErrAssignmentRevision) || one.receipt.Assignment.Revision != 3 {
		t.Fatalf("concurrent revision writers were not fenced: %+v %+v", one, two)
	}
	current, err := fast.GetWorkloadAssignment(ctx, testOwner, "owner")
	check(t, err)
	if current != one.receipt.Assignment {
		t.Fatalf("stored assignment does not match the winning receipt: %+v", current)
	}
}
