package execution

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"modernc.org/sqlite"
)

func TestManagedInboxAssignmentChangesBeforeSettlement(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	writer, err := OpenSQLiteWithWorkloadAssignments(ctx, path, WorkloadAssignmentCutover{})
	check(t, err)
	defer func() { check(t, writer.Close()) }()
	operator := func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }
	admit := func(context.Context, string, string, string) error { return nil }
	assignment, err := NewWorkloadAssignmentService(writer, operator, admit)
	check(t, err)
	receipt, err := assignment.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{
		RequestID: "initial", OwnerID: testOwner.SubjectID, WorkloadID: "worker-a", ExpectedRevision: new(AssignmentRevision(0)),
	})
	check(t, err)

	committed, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var admissions, binds, acks int
	var delivery Delivery
	consumer := &oneDelivery{ack: func(lease Lease) error {
		if lease != delivery.Lease {
			t.Errorf("ACK lease = %+v; want exact original %+v", lease, delivery.Lease)
		}
		acks++
		return nil
	}}
	file := filepath.ToSlash(path)
	if !strings.HasPrefix(file, "/") {
		file = "/" + file
	}
	dsn := url.URL{Scheme: "file", Path: file, RawQuery: "mode=rw&_busy_timeout=1000&_foreign_keys=1&_txlock=immediate"}
	pause := sync.OnceFunc(func() {
		close(committed)
		select {
		case <-release:
		case <-ctx.Done():
		}
	})
	db := sql.OpenDB(inboxCommitConnector{dsn: dsn.String(), committed: func() {
		if admissions == 2 {
			pause()
		}
	}})
	db.SetMaxOpenConns(1)
	defer func() { check(t, db.Close()) }()
	defer unblock()
	pollStore := &WorkloadAssignmentStore{store: &sqlStore{queries: queries{conn: db}, db: db, now: time.Now}}
	service, _, err := NewManagedWorkloadAssignmentServices(ctx, pollStore, Config{
		Runner:       programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil }),
		DecodeSignal: func(d Delivery) (Signal, error) { return Signal{Payload: d.Payload}, nil },
		ManagedInboxFor: func(_ context.Context, binding InboxBinding, worker string) (ManagedInboxConsumer, error) {
			binds++
			if worker != "worker-a" || binding.Owner != testOwner {
				return ManagedInboxConsumer{}, ErrUnauthorized
			}
			return ManagedInboxConsumer{Inbox: consumer, Admit: func(context.Context) error { admissions++; return nil }}, nil
		},
	}, operator, admit)
	check(t, err)
	taskSpec := signalSpec()
	taskSpec.Schedule = Schedule{Kind: ScheduleEvent}
	task := makeTask(t, service, "task", taskSpec)
	delivery = crashDelivery(task)
	consumer.delivery = delivery
	done := make(chan error, 1)
	go func() { done <- service.consumeManagedInbox(ctx, bindingForTask(task)) }()
	select {
	case <-committed:
	case err := <-done:
		t.Fatalf("poll finished before its real receipt commit: %v", err)
	case <-ctx.Done():
		t.Fatal("poll never reached the receipt commit boundary")
	}
	var runID string
	check(t, writer.store.QueryRowContext(ctx, `SELECT run_id FROM execution_receipts WHERE task_id = ? AND message_id = ?`,
		task.ID, delivery.MessageID).Scan(&runID))
	if runID == "" || acks != 0 {
		t.Fatal("receipt must be durable and settlement not yet invoked")
	}
	advanced, err := assignment.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{
		RequestID: "replace", OwnerID: testOwner.SubjectID, WorkloadID: "worker-b", ExpectedRevision: &receipt.Assignment.Revision,
	})
	check(t, err)
	if advanced.Assignment.WorkloadID != "worker-b" || advanced.Assignment.Revision <= receipt.Assignment.Revision {
		t.Fatalf("assignment did not advance before settlement: %+v", advanced.Assignment)
	}
	unblock()
	select {
	case err := <-done:
		check(t, err)
	case <-ctx.Done():
		t.Fatal("original poll did not finish settlement")
	}
	if binds != 1 || admissions != 2 || acks != 1 {
		t.Fatalf("expected one pinned binder, two admissions and one original ACK; got %d/%d/%d", binds, admissions, acks)
	}
}

// This wraps real transactions only in this fixture. A proof read on a separate
// connection distinguishes the actual receipt commit from an earlier fence.
type inboxCommitConnector struct {
	dsn       string
	committed func()
}

func (c inboxCommitConnector) Driver() driver.Driver { return new(sqlite.Driver) }

func (c inboxCommitConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.Driver().Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return inboxCommitConn{Conn: conn, committed: c.committed}, nil
}

type inboxCommitConn struct {
	driver.Conn
	committed func()
}

func (c inboxCommitConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return inboxCommitTx{Tx: tx, committed: c.committed}, nil
}

type inboxCommitTx struct {
	driver.Tx
	committed func()
}

func (t inboxCommitTx) Commit() error {
	if err := t.Tx.Commit(); err != nil {
		return err
	}
	t.committed()
	return nil
}
