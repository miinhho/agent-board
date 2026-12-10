package execution

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type openAssignmentStore func(context.Context, WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error)

func sqliteAssignmentFixture(t *testing.T) openAssignmentStore {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	return func(ctx context.Context, cutover WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error) {
		return OpenSQLiteWithWorkloadAssignments(ctx, path, cutover)
	}
}

func TestWorkloadAssignmentRestartAndScope(t *testing.T) {
	testWorkloadAssignmentRestartAndScope(t, sqliteAssignmentFixture(t))
}

func testWorkloadAssignmentRestartAndScope(t *testing.T, open openAssignmentStore) {
	ctx := t.Context()
	store, err := open(ctx, WorkloadAssignmentCutover{})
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
	service := func() *WorkloadAssignmentService {
		svc, err := NewWorkloadAssignmentService(store, func(_ context.Context, actor identity.Actor) (bool, error) {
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
	if initial != (WorkloadAssignment{Namespace: operator.Namespace, OwnerID: "owner"}) {
		t.Fatalf("never initialized: %+v", initial)
	}
	create := SetWorkloadAssignmentRequest{"set", "owner", "worker-a", new(AssignmentRevision(0))}
	wrongNamespace := operator
	wrongNamespace.Namespace = "unadmitted"
	for _, denied := range []identity.Actor{member, worker, wrongNamespace} {
		_, err := svc.SetWorkloadAssignment(ctx, denied, create)
		wantError(t, err, ErrAssignmentDenied)
		_, err = svc.GetWorkloadAssignment(ctx, denied, "owner")
		wantError(t, err, ErrAssignmentDenied)
		_, err = svc.ClearWorkloadAssignment(ctx, denied, ClearWorkloadAssignmentRequest{"clear", "owner", new(AssignmentRevision(0))})
		wantError(t, err, ErrAssignmentDenied)
	}
	missing := create
	missing.ExpectedRevision = nil
	_, err = svc.SetWorkloadAssignment(ctx, operator, missing)
	wantError(t, err, ErrInvalid)
	if admitted != 0 {
		t.Fatal("unauthorized or malformed requests reached target admission")
	}
	targetErr = ErrAssignmentUnavailable
	_, err = svc.SetWorkloadAssignment(ctx, operator, create)
	wantError(t, err, ErrAssignmentUnavailable)
	targetErr = nil
	created, err := svc.SetWorkloadAssignment(ctx, operator, create)
	check(t, err)
	if created.Action != WorkloadAssignmentSet || created.ExpectedRevision != 0 || created.Assignment.Revision != 1 || created.Assignment.WorkloadID != "worker-a" {
		t.Fatalf("incorrect original receipt: %+v", created)
	}
	// Scoped request IDs permit the same ID from another operator and namespace.
	rotated, err := svc.SetWorkloadAssignment(ctx, otherOperator, SetWorkloadAssignmentRequest{"set", "owner", "worker-b", new(AssignmentRevision(1))})
	check(t, err)
	if rotated.Assignment.Revision != 2 || rotated.Assignment.WorkloadID != "worker-b" {
		t.Fatalf("rotation receipt: %+v", rotated)
	}
	_, err = svc.SetWorkloadAssignment(ctx, operator, SetWorkloadAssignmentRequest{"reassign", "different-owner", "worker-a", new(AssignmentRevision(0))})
	wantError(t, err, ErrAssignmentUnavailable)
	foreign, err := svc.SetWorkloadAssignment(ctx, otherNamespace, SetWorkloadAssignmentRequest{"set", "different-owner", "worker-a", new(AssignmentRevision(0))})
	check(t, err)
	if foreign.Assignment.Namespace != otherNamespace.Namespace || foreign.Assignment.OwnerID != "different-owner" {
		t.Fatalf("wrong namespace or owner for independent assignment: %+v", foreign)
	}
	stale := SetWorkloadAssignmentRequest{"stale", "owner", "worker-c", new(AssignmentRevision(1))}
	targetErr = outage
	_, err = svc.SetWorkloadAssignment(ctx, operator, stale)
	wantError(t, err, ErrAssignmentRevision)
	targetErr = nil
	conflicting := create
	conflicting.WorkloadID = ""
	_, err = svc.SetWorkloadAssignment(ctx, operator, conflicting)
	wantError(t, err, ErrConflict)
	_, err = svc.ClearWorkloadAssignment(ctx, operator, ClearWorkloadAssignmentRequest{"set", "owner", new(AssignmentRevision(0))})
	wantError(t, err, ErrConflict)
	clear := ClearWorkloadAssignmentRequest{"clear", "owner", new(AssignmentRevision(2))}
	targetErr = outage
	beforeClear := admitted
	cleared, err := svc.ClearWorkloadAssignment(ctx, operator, clear)
	check(t, err)
	if cleared.Action != WorkloadAssignmentClear || cleared.Assignment.Revision != 3 || cleared.Assignment.WorkloadID != "" || admitted != beforeClear {
		t.Fatalf("clear depended on target admission or erased revision: %+v", cleared)
	}
	operatorErr = outage
	_, err = svc.SetWorkloadAssignment(ctx, operator, create)
	wantError(t, err, outage)
	_, err = svc.ClearWorkloadAssignment(ctx, operator, clear)
	wantError(t, err, outage)
	operatorErr = nil
	_, err = svc.SetWorkloadAssignment(ctx, member, create)
	wantError(t, err, ErrAssignmentDenied)

	check(t, store.Close())
	store, err = open(ctx, WorkloadAssignmentCutover{})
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
	_, err = svc.SetWorkloadAssignment(ctx, operator, SetWorkloadAssignmentRequest{"reuse-b", "different-owner", "worker-b", new(AssignmentRevision(0))})
	wantError(t, err, ErrAssignmentUnavailable)
	reuse, err := svc.SetWorkloadAssignment(ctx, operator, SetWorkloadAssignmentRequest{"reuse-a", "owner", "worker-a", new(AssignmentRevision(3))})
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

func testWorkloadAssignmentInterleavedWrites(t *testing.T, open openAssignmentStore) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	connect := func() *WorkloadAssignmentStore {
		store, err := open(ctx, WorkloadAssignmentCutover{})
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		return store
	}
	firstStore, secondStore := connect(), connect()
	operator := func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }
	allow := func(context.Context, string, string, string) error { return nil }
	type result struct {
		receipt WorkloadAssignmentReceipt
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
	paused, err := NewWorkloadAssignmentService(firstStore, operator, func(ctx context.Context, _, _, _ string) error {
		close(entered)
		select {
		case <-release:
			return errors.New("candidate admission unavailable")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	check(t, err)
	fast, err := NewWorkloadAssignmentService(secondStore, operator, allow)
	check(t, err)
	set := func(svc *WorkloadAssignmentService, req SetWorkloadAssignmentRequest, output chan<- result) {
		r, err := svc.SetWorkloadAssignment(ctx, testOwner, req)
		output <- result{r, err}
	}
	req := SetWorkloadAssignmentRequest{"create", "owner", "worker-a", new(AssignmentRevision(0))}
	pending := make(chan result, 1)
	go set(paused, req, pending)
	await(entered, pending)
	won, err := fast.SetWorkloadAssignment(ctx, testOwner, req)
	check(t, err)
	_, err = fast.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{"rotate", "owner", "worker-b", new(AssignmentRevision(1))})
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
	a, err := NewWorkloadAssignmentService(firstStore, operator, barrier)
	check(t, err)
	b, err := NewWorkloadAssignmentService(secondStore, operator, barrier)
	check(t, err)
	results := make(chan result, 2)
	go set(a, SetWorkloadAssignmentRequest{"one", "owner", "worker-c", new(AssignmentRevision(2))}, results)
	go set(b, SetWorkloadAssignmentRequest{"two", "owner", "worker-d", new(AssignmentRevision(2))}, results)
	await(ready, results)
	await(ready, results)
	close(goWrite)
	one, two := <-results, <-results
	if two.err == nil {
		one, two = two, one
	}
	if one.err != nil || !errors.Is(two.err, ErrAssignmentRevision) || one.receipt.Assignment.Revision != 3 {
		t.Fatalf("concurrent revision writers were not fenced: %+v %+v", one, two)
	}
	current, err := fast.GetWorkloadAssignment(ctx, testOwner, "owner")
	check(t, err)
	if current != one.receipt.Assignment {
		t.Fatalf("stored assignment does not match the winning receipt: %+v", current)
	}
}

func TestWorkloadAssignmentSQLiteCutover(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "populated.sqlite")
	legacy := testOpen(t, path)
	matchingSpec := signalSpec()
	matchingSpec.SignalSubscriptionID = "registered"
	matching := makeTask(t, legacy, "registered", matchingSpec)
	notRegistered := signalSpec()
	notRegistered.SignalSubscriptionID = "not-registered"
	unregistered := makeTask(t, legacy, "not-registered", notRegistered)
	unbound := makeTask(t, legacy, "no-inbox", spec())
	run, err := legacy.StartRun(ctx, testOwner, matching.ID, "existing", []byte("payload"))
	check(t, err)
	// Preserve the namespace-v1 marker and populated data, but start with the pre-discovery schema.
	legacyStore := legacy.store.(*sqlStore)
	_, err = legacyStore.ExecContext(ctx, `DROP INDEX `+taskDiscoveryIndex)
	check(t, err)
	schemaSnapshot := func() []string {
		t.Helper()
		rows, err := legacyStore.QueryContext(ctx, `SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name`)
		check(t, err)
		defer func() { _ = rows.Close() }()
		var schema []string
		for rows.Next() {
			var statement string
			check(t, rows.Scan(&statement))
			schema = append(schema, statement)
		}
		check(t, rows.Err())
		return schema
	}
	legacySchema := schemaSnapshot()

	seed := WorkloadAssignmentSeed{testOwner.Namespace, testOwner.SubjectID, "worker-a"}
	admit := func(_ context.Context, namespace, owner, workload string) error {
		if namespace != seed.Namespace || owner != seed.OwnerID || (workload != seed.WorkloadID && workload != "worker-b") {
			return ErrAssignmentUnavailable
		}
		return nil
	}
	lookedUp := make(map[string]int)
	lookup := func(_ context.Context, ns, sub string) (string, bool, error) {
		if ns != testOwner.Namespace {
			t.Errorf("Inbox lookup escaped the owner's namespace: %q", ns)
		}
		lookedUp[sub]++
		if sub == matchingSpec.SignalSubscriptionID {
			return seed.WorkloadID, true, nil
		}
		return "", false, nil
	}
	valid := WorkloadAssignmentCutover{[]WorkloadAssignmentSeed{seed}, admit, lookup}
	outage := errors.New("Inbox lookup unavailable")
	reject := func(input WorkloadAssignmentCutover, cause error) {
		t.Helper()
		store, err := OpenSQLiteWithWorkloadAssignments(ctx, path, input)
		if store != nil {
			_ = store.Close()
			t.Fatal("refused upgrade returned a writable assignment store")
		}
		wantError(t, err, ErrAssignmentCutover)
		wantError(t, err, cause)
		if !slices.Equal(schemaSnapshot(), legacySchema) {
			t.Fatal("refused cutover changed the legacy schema")
		}
	}
	reject(WorkloadAssignmentCutover{LookupInboxConsumer: lookup}, ErrAssignmentCutover)
	reject(WorkloadAssignmentCutover{Seeds: valid.Seeds, LookupInboxConsumer: lookup}, ErrAssignmentCutover)
	reject(WorkloadAssignmentCutover{valid.Seeds, admit, func(context.Context, string, string) (string, bool, error) {
		return "other-worker", true, nil
	}}, ErrAssignmentCutover)
	reject(WorkloadAssignmentCutover{valid.Seeds, admit, func(context.Context, string, string) (string, bool, error) {
		return "", false, outage
	}}, outage)
	reused := valid
	reused.Seeds = []WorkloadAssignmentSeed{seed, {seed.Namespace, "unrelated-owner", seed.WorkloadID}}
	reused.Admit = func(context.Context, string, string, string) error { return nil }
	reject(reused, ErrAssignmentUnavailable)
	var inserted Task
	interleaved := valid
	interleaved.LookupInboxConsumer = func(ctx context.Context, ns, sub string) (string, bool, error) {
		if inserted.ID == "" {
			late := notRegistered
			late.SignalSubscriptionID = "arrived-during-inspection"
			inserted = makeTask(t, legacy, late.SignalSubscriptionID, late)
		}
		return lookup(ctx, ns, sub)
	}
	reject(interleaved, ErrAssignmentCutover)
	clear(lookedUp)
	check(t, legacy.Close())
	store, err := OpenSQLiteWithWorkloadAssignments(ctx, path, valid)
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	var indexed bool
	check(t, store.store.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = ?)`,
		taskDiscoveryIndex).Scan(&indexed))
	if !indexed {
		t.Fatal("validated cutover did not install the Task discovery index")
	}
	if len(lookedUp) != 3 || lookedUp["registered"] != 1 || lookedUp["not-registered"] != 1 || lookedUp["arrived-during-inspection"] != 1 {
		t.Fatalf("did not independently verify every prior signal-enabled Task: %v", lookedUp)
	}
	operator := func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }
	assignments, err := NewWorkloadAssignmentService(store, operator, admit)
	check(t, err)
	seeded, err := assignments.GetWorkloadAssignment(ctx, testOwner, seed.OwnerID)
	check(t, err)
	if seeded.Revision != 1 || seeded.WorkloadID != seed.WorkloadID {
		t.Fatalf("validated prior assignment did not survive upgrade: %+v", seeded)
	}
	_, err = assignments.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{"rotate", seed.OwnerID, "worker-b", new(AssignmentRevision(1))})
	check(t, err)
	check(t, store.Close())
	store, err = OpenSQLiteWithWorkloadAssignments(ctx, path, WorkloadAssignmentCutover{})
	check(t, err)
	for _, task := range []Task{matching, unregistered, inserted} {
		consumer, err := store.TaskInboxConsumer(ctx, testOwner, task.ID)
		check(t, err)
		if consumer != seed.WorkloadID {
			t.Fatalf("rotation or restart redirected Task %q to %q", task.ID, consumer)
		}
	}
	_, err = store.TaskInboxConsumer(ctx, testOwner, unbound.ID)
	wantError(t, err, ErrNotFound)
	wrongOwner, wrongNamespace := testOwner, testOwner
	wrongOwner.SubjectID = "other-owner"
	wrongNamespace.Namespace = "another"
	for _, caller := range []identity.Actor{wrongOwner, wrongNamespace} {
		_, err = store.TaskInboxConsumer(ctx, caller, matching.ID)
		wantError(t, err, ErrNotFound)
	}
	reopened, err := store.store.GetRun(ctx, testOwner, run.ID)
	check(t, err)
	if reopened.ID != run.ID || reopened.TaskID != matching.ID || string(reopened.Input) != "payload" {
		t.Fatalf("upgrade changed the existing Run: %+v", reopened)
	}
}
