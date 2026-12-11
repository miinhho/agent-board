package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func openWorkflowDatabase(t *testing.T, ctx context.Context, settings *databaseSettings) *sql.DB {
	t.Helper()
	db, err := serverdb.Open(ctx, settings.Driver, settings.DSN)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, db.Close()) })
	return db
}

type signalReceipt struct {
	namespace, taskID, messageID, runID, waitKey, payload string
}

type waitpointSnapshot struct {
	state, waitKey               string
	checkpoint, signal           []byte
	receiptRunID, receiptWaitKey sql.NullString
	receiptPayloadHash           []byte
}

// One non-locking statement sees the original Run and receipt in the same
// committed snapshot, including when the receipt does not exist yet.
func (r signalReceipt) snapshot(ctx context.Context, db *sql.DB, driver string) (waitpointSnapshot, error) {
	filter := `q.message_id = ? WHERE r.task_id = ? AND r.id = ? AND t.namespace = ?`
	if driver == "postgres" {
		filter = `q.message_id = $1 WHERE r.task_id = $2 AND r.id = $3 AND t.namespace = $4`
	}
	messageKey := sha256.Sum256([]byte(r.messageID))
	var s waitpointSnapshot
	err := db.QueryRowContext(ctx, `SELECT r.status, r.wait_key, r.checkpoint, r.signal, q.run_id, q.wait_key, q.payload_hash
		FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
		LEFT JOIN execution_receipts q ON q.task_id = r.task_id AND `+filter,
		messageKey[:], []byte(r.taskID), []byte(r.runID), []byte(r.namespace)).
		Scan(&s.state, &s.waitKey, &s.checkpoint, &s.signal, &s.receiptRunID, &s.receiptWaitKey, &s.receiptPayloadHash)
	return s, err
}

func (r signalReceipt) checkWake(ctx context.Context, db *sql.DB, driver, checkpoint string) error {
	s, err := r.snapshot(ctx, db, driver)
	if err != nil {
		return err
	}
	wantHash := sha256.Sum256([]byte(r.payload))
	if !s.receiptRunID.Valid || s.receiptRunID.String != r.runID || s.receiptWaitKey.String != r.waitKey ||
		!bytes.Equal(s.receiptPayloadHash, wantHash[:]) {
		return fmt.Errorf("incorrect receipt: run=%v wait=%v payload hash=%x", s.receiptRunID, s.receiptWaitKey, s.receiptPayloadHash)
	}
	switch s.state {
	case "queued", "running", "succeeded":
	default:
		return fmt.Errorf("original Run did not wake: state=%q", s.state)
	}
	if s.waitKey != r.waitKey || string(s.checkpoint) != checkpoint || string(s.signal) != r.payload {
		return fmt.Errorf("incorrect wake: wait=%q checkpoint=%q signal=%q", s.waitKey, s.checkpoint, s.signal)
	}
	return nil
}

// Block the receipt INSERT without blocking independent reads of committed rows.
// The wait query witnesses a lock waiter in the database, not just a claimed delivery.
func (r signalReceipt) holdInsert(t *testing.T, ctx context.Context, db *sql.DB, driver string) (*sql.Tx, func() bool) {
	t.Helper()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	mustWork(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	pidQuery := `SELECT pg_backend_pid()`
	waitQuery := `SELECT EXISTS(SELECT 1 FROM pg_locks
		WHERE relation = 'execution_receipts'::regclass AND mode = 'RowExclusiveLock'
		AND NOT granted AND $1 = ANY(pg_blocking_pids(pid)))`
	if driver == "mysql" {
		pidQuery = `SELECT CONNECTION_ID()`
		waitQuery = `SELECT EXISTS(SELECT 1 FROM performance_schema.data_lock_waits w
			JOIN performance_schema.threads t ON t.THREAD_ID = w.BLOCKING_THREAD_ID WHERE t.PROCESSLIST_ID = ?)`
		// InnoDB locks the gap for this absent primary key at repeatable read.
		messageKey := sha256.Sum256([]byte(r.messageID))
		var unused []byte
		err := tx.QueryRowContext(ctx, `SELECT run_id FROM execution_receipts WHERE task_id = ? AND message_id = ? FOR UPDATE`,
			[]byte(r.taskID), messageKey[:]).Scan(&unused)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("expected an empty receipt key before publish: %v", err)
		}
	} else {
		_, err := tx.ExecContext(ctx, `LOCK TABLE execution_receipts IN SHARE MODE`)
		mustWork(t, err)
	}
	var blocker int64
	mustWork(t, tx.QueryRowContext(ctx, pidQuery).Scan(&blocker))
	return tx, func() bool {
		var blocked bool
		mustWork(t, db.QueryRowContext(ctx, waitQuery, blocker).Scan(&blocked))
		return blocked
	}
}

func awaitReceiptBlocked(t *testing.T, ctx context.Context, blocked func() bool, ackEntered <-chan struct{}) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !blocked() {
		select {
		case <-ackEntered:
			t.Fatal("ACK arrived before the receipt INSERT reached the database lock")
		case <-ctx.Done():
			t.Fatal("Execution never reached the blocked receipt INSERT")
		case <-ticker.C:
		}
	}
}

func checkDatabaseDelivery(t *testing.T, ctx context.Context, db *sql.DB, driver, namespace string, lease *inboxv1.Lease, subscription, message, wantState string) {
	t.Helper()
	if lease.GetNamespace() != namespace || lease.GetSubscriptionId() != subscription {
		t.Fatalf("lease for %q/%q, want %q/%q", lease.GetNamespace(), lease.GetSubscriptionId(), namespace, subscription)
	}
	filter := `d.id = ? AND n.namespace_id = ?`
	if driver == "postgres" {
		filter = `d.id = $1 AND n.namespace_id = $2`
	}
	var state, name, id string
	var token []byte
	err := db.QueryRowContext(ctx, `SELECT d.state, s.name, m.message_id, d.token FROM inbox_deliveries d
		JOIN inbox_subscriptions s ON s.id = d.subscription_id
		JOIN inbox_namespaces n ON n.id = s.namespace
		JOIN inbox_messages m ON m.seq = d.message_seq AND m.namespace = n.id WHERE `+filter,
		[]byte(lease.GetDeliveryId()), []byte(namespace)).Scan(&state, &name, &id, &token)
	mustWork(t, err)
	if state != wantState || name != subscription || id != message {
		t.Fatalf("Inbox delivery state=%q subscription=%q message=%q; want state=%q subscription=%q message=%q", state, name, id, wantState, subscription, message)
	}
	if state == "pending" && (len(token) == 0 || string(token) != lease.GetToken()) {
		t.Fatal("pending delivery does not hold the expected current lease")
	}
}

func awaitResumedRun(t *testing.T, user context.Context, c databaseClients, r signalReceipt, checkpoint, parked, resumed string) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		got, err := c.execution.GetRun(user, &executionv1.GetRunRequest{Namespace: r.namespace, RunId: r.runID})
		mustWork(t, err)
		run := got.GetRun()
		switch run.GetState() {
		case "succeeded":
			if run.GetId() != r.runID || string(run.GetCheckpoint()) != checkpoint || string(run.GetSignalPayload()) != r.payload {
				t.Fatalf("resumed Run lost its checkpoint or signal: %v", run)
			}
		case "queued", "running":
			select {
			case <-user.Done():
				t.Fatalf("resumed Run did not finish: %v", run)
			case <-ticker.C:
				continue
			}
		default:
			t.Fatalf("unexpected resumed Run state: %v", run)
		}
		break
	}
	runs, err := c.execution.ListRuns(user, &executionv1.ListRunsRequest{Namespace: r.namespace, TaskId: r.taskID})
	mustWork(t, err)
	if got := runs.GetRuns(); len(got) != 1 || got[0].GetId() != r.runID {
		t.Fatalf("signal did not resume only the original Run: %v", runs)
	}
	attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{Namespace: r.namespace, RunId: r.runID})
	mustWork(t, err)
	if a := attempts.GetAttempts(); len(a) != 2 || a[0].GetId() != parked || a[0].GetState() != "waiting" ||
		a[1].GetId() != resumed || a[1].GetState() != "succeeded" {
		t.Fatalf("want the original parked Attempt and one successful resume Attempt: %v", attempts)
	}
}

type databaseWaitpoint struct {
	signalReceipt
	checkpoint, parked, resumed string
}

func (p *databaseWaitpoint) park(t *testing.T, user, consumer context.Context, c databaseClients, publisher identity.Principal, topic string, streams <-chan workspaceCommandStream) {
	t.Helper()
	ns := p.namespace
	_, err := c.inbox.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: ns, Topic: topic, SubscriptionId: topic})
	mustWork(t, err)
	space, err := c.workspace.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "create"})
	mustWork(t, err)
	task, err := c.execution.CreateTask(user, &executionv1.CreateTaskRequest{Namespace: ns, OperationId: "task", Spec: &executionv1.TaskSpec{
		WorkspaceId: space.GetWorkspace().GetId(), Argv: []string{"program"},
		Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
		SignalSubscriptionId: topic, SignalPublisher: &executionv1.Publisher{SubjectId: publisher.SubjectID, Kind: string(publisher.Kind)},
		RunTimeout: durationpb.New(2 * time.Minute), AttemptTimeout: durationpb.New(2 * time.Minute),
	}})
	mustWork(t, err)
	p.taskID = task.GetTask().GetId()
	start, err := c.execution.StartRun(user, &executionv1.StartRunRequest{Namespace: ns, TaskId: p.taskID, OperationId: "run"})
	mustWork(t, err)
	p.runID = start.GetRun().GetId()
	p.parked = p.awaitAttempt(t, user, streams, "")
	_, err = c.execution.PrepareWait(user, &executionv1.PrepareWaitRequest{Namespace: ns, RunId: p.runID, AttemptId: p.parked, Key: p.waitKey})
	mustWork(t, err)
	_, err = c.execution.SaveCheckpoint(user, &executionv1.SaveCheckpointRequest{Namespace: ns, RunId: p.runID, AttemptId: p.parked, Checkpoint: []byte(p.checkpoint)})
	mustWork(t, err)
	_, err = c.execution.ParkAttempt(user, &executionv1.ParkAttemptRequest{Namespace: ns, RunId: p.runID, AttemptId: p.parked, Key: p.waitKey})
	mustWork(t, err)
	p.checkParked(t, c, user)
}

func (p *databaseWaitpoint) awaitAttempt(t *testing.T, ctx context.Context, streams <-chan workspaceCommandStream, previous string) string {
	t.Helper()
	select {
	case stream := <-streams:
		cmd := stream.command
		attempt := cmd.Env["AGENT_BOARD_ATTEMPT_ID"]
		if cmd.Env["AGENT_BOARD_NAMESPACE"] != p.namespace || cmd.Env["AGENT_BOARD_RUN_ID"] != p.runID ||
			attempt == "" || attempt == previous || len(cmd.Argv) != 1 || cmd.Argv[0] != "program" {
			t.Fatalf("%s: unexpected Workspace command: %+v", p.namespace, cmd)
		}
		return attempt
	case <-ctx.Done():
		t.Fatalf("%s: no Workspace command for Run %s", p.namespace, p.runID)
		return ""
	}
}

func (p *databaseWaitpoint) checkParked(t *testing.T, c databaseClients, user context.Context) {
	t.Helper()
	got, err := c.execution.GetRun(user, &executionv1.GetRunRequest{Namespace: p.namespace, RunId: p.runID})
	mustWork(t, err)
	run := got.GetRun()
	if run.GetId() != p.runID || run.GetState() != "waiting" || run.GetWaitKey() != p.waitKey ||
		string(run.GetCheckpoint()) != p.checkpoint || len(run.GetSignalPayload()) != 0 {
		t.Fatalf("%s: Run did not retain its parked checkpoint: %v", p.namespace, run)
	}
	attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{Namespace: p.namespace, RunId: p.runID})
	mustWork(t, err)
	if a := attempts.GetAttempts(); len(a) != 1 || a[0].GetId() != p.parked || a[0].GetState() != "waiting" {
		t.Fatalf("%s: want exactly the original parked Attempt: %v", p.namespace, attempts)
	}
}

func (p *databaseWaitpoint) checkUnwoken(t *testing.T, ctx context.Context, db *sql.DB, driver string) {
	t.Helper()
	snapshot, err := p.snapshot(ctx, db, driver)
	mustWork(t, err)
	if snapshot.receiptRunID.Valid || snapshot.state != "waiting" || snapshot.waitKey != p.waitKey ||
		string(snapshot.checkpoint) != p.checkpoint || len(snapshot.signal) != 0 {
		t.Fatalf("%s: receipt or wake unexpectedly visible: %+v", p.namespace, snapshot)
	}
}

func testDatabaseWaitpoint(t *testing.T, driver string) {
	const topic, key, message = "waitpoint", "wake", "correlated-signal"
	streams := make(chan workspaceCommandStream, 4)
	release, allowExit := make(chan struct{}), make(chan struct{})
	provider := workspaceStreamProvider(t, streams, release, make(chan struct{}, 4), allowExit, allowExit, allowExit, "waitpoint")
	t.Cleanup(provider.Close)
	t.Cleanup(func() { close(release) })
	f := newDatabaseWorkflow(t, driver, provider.URL, "2s")
	owner := f.owner.Principal
	siblingOwner := owner
	siblingOwner.Namespace = "blue"
	fixtureMember(&f.settings, siblingOwner)
	fixtureExecutionWorkload(&f.settings, siblingOwner, workload{SubjectID: f.worker.Principal.SubjectID, Token: f.worker.Token})
	origin := databaseWaitpoint{
		signalReceipt: signalReceipt{namespace: owner.Namespace, waitKey: key, messageID: message, payload: `{ "approved" : true }`},
		checkpoint:    "origin\x00\xff\\",
	}
	sibling := databaseWaitpoint{
		signalReceipt: signalReceipt{namespace: siblingOwner.Namespace, waitKey: key, messageID: message, payload: `{ "approved" : false }`},
		checkpoint:    "sibling\x00\xff\\",
	}
	if !t.Run("park", func(t *testing.T) {
		c := startDatabaseClients(t, f.settings, "", nil)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user, consumer := rpcauth.Outgoing(ctx, f.owner.Token), rpcauth.Outgoing(ctx, f.worker.Token)
		origin.park(t, user, consumer, c, owner.Principal, topic, streams)
		sibling.park(t, user, consumer, c, owner.Principal, topic, streams)
		if origin.taskID == sibling.taskID || origin.runID == sibling.runID {
			t.Fatal("identical request keys must create separate Tasks and Runs in different namespaces")
		}
		close(allowExit)
	}) {
		return
	}
	var firstLease *inboxv1.Lease
	if !t.Run("restart", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		execDB := openWorkflowDatabase(t, ctx, f.settings.Execution.Database)
		inboxDB := openWorkflowDatabase(t, ctx, f.settings.Inbox.Database)
		type receiptCheck struct {
			namespace string
			err       error
		}
		observed := make(chan receiptCheck, 1)
		ackEntered := make(chan struct{}, 1)
		c := startDatabaseClients(t, f.settings, origin.namespace, func(ackCtx context.Context, lease *inboxv1.Lease) {
			select {
			case ackEntered <- struct{}{}:
			default:
			}
			p := &origin
			if lease.GetNamespace() == sibling.namespace {
				p = &sibling
			}
			check := receiptCheck{lease.GetNamespace(), p.checkWake(ackCtx, execDB, driver, p.checkpoint)}
			select {
			case observed <- check:
			case <-ackCtx.Done():
			}
		})
		user := rpcauth.Outgoing(ctx, f.owner.Token)
		// Settle the sibling first so the origin's deliberately lost ACK can
		// only be reclaimed by the next deployment.
		for _, p := range []*databaseWaitpoint{&sibling, &origin} {
			p.checkParked(t, c, user)
			lock, blocked := p.holdInsert(t, ctx, execDB, driver)
			_, err := c.inbox.Publish(user, &inboxv1.PublishRequest{Namespace: p.namespace, Topic: topic, MessageId: message,
				Payload: fmt.Appendf(nil, `{"run_id":%q,"wait_key":%q,"payload":%s}`, p.runID, key, p.payload)})
			mustWork(t, err)
			awaitReceiptBlocked(t, ctx, blocked, ackEntered)
			p.checkUnwoken(t, ctx, execDB, driver)
			if p == &sibling {
				origin.checkUnwoken(t, ctx, execDB, driver)
			}
			select {
			case <-ackEntered:
				t.Fatal("ACK arrived while the receipt write was blocked")
			default:
			}
			mustWork(t, lock.Rollback())
			select {
			case check := <-observed:
				if check.namespace != p.namespace || check.err != nil {
					t.Fatalf("%s ACK arrived without its committed receipt and Run wake: namespace=%q, err=%v", p.namespace, check.namespace, check.err)
				}
			case <-ctx.Done():
				t.Fatalf("%s: no ACK arrived after releasing the receipt write", p.namespace)
			}
			<-ackEntered // The callback emits this before checking the receipt.
			lease := c.awaitAck(t, ctx)
			if p == &origin {
				firstLease = lease
				checkDatabaseDelivery(t, ctx, inboxDB, driver, p.namespace, lease, topic, message, "pending")
			} else {
				checkDatabaseDelivery(t, ctx, inboxDB, driver, p.namespace, lease, topic, message, "acked")
			}
			p.resumed = p.awaitAttempt(t, ctx, streams, p.parked)
			awaitResumedRun(t, user, c, p.signalReceipt, p.checkpoint, p.parked, p.resumed)
		}
	}) {
		return
	}
	t.Run("redelivery", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		inboxDB := openWorkflowDatabase(t, ctx, f.settings.Inbox.Database)
		inFlight, proceed := make(chan *inboxv1.Lease, 1), make(chan struct{})
		c := startDatabaseClients(t, f.settings, "", func(ackCtx context.Context, lease *inboxv1.Lease) {
			select {
			case inFlight <- lease:
			case <-ackCtx.Done():
				return
			}
			select {
			case <-proceed:
			case <-ackCtx.Done():
			}
		})
		user, consumer := rpcauth.Outgoing(ctx, f.owner.Token), rpcauth.Outgoing(ctx, f.worker.Token)
		var current *inboxv1.Lease
		select {
		case current = <-inFlight:
		case <-ctx.Done():
			t.Fatal("origin wake did not get a second ACK attempt")
		}
		if firstLease.GetDeliveryId() != current.GetDeliveryId() || firstLease.GetToken() == current.GetToken() {
			t.Fatal("origin wake was not reclaimed under a fresh lease")
		}
		// Bypass the gate for the stale ACK while it holds Execution's fresh
		// ACK. The same fresh token must stay pending and then settle normally.
		checkDatabaseDelivery(t, ctx, inboxDB, driver, origin.namespace, current, topic, message, "pending")
		if _, err := c.inbox.Ack(consumer, &inboxv1.AckRequest{Namespace: origin.namespace, Lease: firstLease}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("old lease settled or returned an unexpected error while the new lease was current: %v", err)
		}
		checkDatabaseDelivery(t, ctx, inboxDB, driver, origin.namespace, current, topic, message, "pending")
		close(proceed)
		settled := c.awaitAck(t, ctx)
		if settled.GetDeliveryId() != current.GetDeliveryId() || settled.GetToken() != current.GetToken() {
			t.Fatal("the held fresh lease was not the one that settled")
		}
		checkDatabaseDelivery(t, ctx, inboxDB, driver, origin.namespace, settled, topic, message, "acked")
		for _, p := range []*databaseWaitpoint{&origin, &sibling} {
			awaitResumedRun(t, user, c, p.signalReceipt, p.checkpoint, p.parked, p.resumed)
		}
	})
}
