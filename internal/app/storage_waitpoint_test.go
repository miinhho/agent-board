package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func openWorkflowDatabase(t *testing.T, ctx context.Context, settings *databaseSettings) *sql.DB {
	t.Helper()
	db, err := serverdb.Open(ctx, settings.Driver, settings.DSN)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, db.Close()) })
	return db
}

type signalReceipt struct {
	taskID, messageID, runID, waitKey, payload string
}

func (r signalReceipt) check(ctx context.Context, db *sql.DB, driver string) error {
	query := `SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = ? AND message_id = ?`
	if driver == "postgres" {
		query = `SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = $1 AND message_id = $2`
	}
	messageKey := sha256.Sum256([]byte(r.messageID))
	var runID, waitKey string
	var hash []byte
	if err := db.QueryRowContext(ctx, query, []byte(r.taskID), messageKey[:]).Scan(&runID, &waitKey, &hash); err != nil {
		return err
	}
	wantHash := sha256.Sum256([]byte(r.payload))
	if runID != r.runID || waitKey != r.waitKey || !bytes.Equal(hash, wantHash[:]) {
		return fmt.Errorf("incorrect receipt: run=%q wait=%q payload hash=%x", runID, waitKey, hash)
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
	waitQuery := `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
		WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)) AND query LIKE 'INSERT INTO execution_receipts%')`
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

func checkDatabaseAck(t *testing.T, ctx context.Context, db *sql.DB, driver, deliveryID, subscription, message string) {
	t.Helper()
	filter := `d.id = ?`
	if driver == "postgres" {
		filter = `d.id = $1`
	}
	var state, name, id string
	err := db.QueryRowContext(ctx, `SELECT d.state, s.name, m.message_id FROM inbox_deliveries d
		JOIN inbox_subscriptions s ON s.id = d.subscription_id
		JOIN inbox_messages m ON m.seq = d.message_seq WHERE `+filter, []byte(deliveryID)).Scan(&state, &name, &id)
	mustWork(t, err)
	if state != "acked" || name != subscription || id != message {
		t.Fatalf("unexpected Inbox settlement: state=%q subscription=%q message=%q", state, name, id)
	}
}

func awaitResumedRun(t *testing.T, user context.Context, c databaseClients, r signalReceipt, checkpoint, parked, resumed string) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		got, err := c.execution.GetRun(user, &executionv1.GetRunRequest{RunId: r.runID})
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
	runs, err := c.execution.ListRuns(user, &executionv1.ListRunsRequest{TaskId: r.taskID})
	mustWork(t, err)
	if got := runs.GetRuns(); len(got) != 1 || got[0].GetId() != r.runID {
		t.Fatalf("signal did not resume only the original Run: %v", runs)
	}
	attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{RunId: r.runID})
	mustWork(t, err)
	if a := attempts.GetAttempts(); len(a) != 2 || a[0].GetId() != parked || a[0].GetState() != "waiting" ||
		a[1].GetId() != resumed || a[1].GetState() != "succeeded" {
		t.Fatalf("want the original parked Attempt and one successful resume Attempt: %v", attempts)
	}
}
