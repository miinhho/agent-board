package storage

import (
	"context"
	"crypto/sha256"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/sqlitegen"
)

func (q queries) insertRun(ctx context.Context, run execution.Run, trigger, key, traceContext string) error {
	status, created, ready, deadline, finished := string(run.Status), micros(run.CreatedAt), micros(run.ReadyAt), micros(run.Deadline), micros(run.FinishedAt)
	if q.driver == "" {
		return sqlitegen.New(q.conn).InsertRun(ctx, sqlitegen.InsertRunParams{
			ID: run.ID, TaskID: run.TaskID, Trigger: trigger, TriggerKey: key, Status: status,
			CreatedAt: created, ReadyAt: ready, Deadline: deadline, Input: run.Input,
			FinishedAt: finished, Error: run.Error, TraceContext: traceContext,
		})
	}
	digest := sha256.Sum256([]byte(key))
	if q.driver == "mysql" {
		return mysqlgen.New(q.conn).InsertRun(ctx, mysqlgen.InsertRunParams{
			ID: []byte(run.ID), TaskID: []byte(run.TaskID), Trigger: trigger, TriggerKey: digest[:], Status: status,
			CreatedAt: created, ReadyAt: ready, Deadline: deadline, Input: run.Input,
			FinishedAt: finished, Error: run.Error, TraceContext: traceContext,
		})
	}
	return postgresgen.New(q.conn).InsertRun(ctx, postgresgen.InsertRunParams{
		ID: []byte(run.ID), TaskID: []byte(run.TaskID), Trigger: trigger, TriggerKey: digest[:], Status: status,
		CreatedAt: created, ReadyAt: ready, Deadline: deadline, Input: run.Input,
		FinishedAt: finished, Error: run.Error, TraceContext: traceContext,
	})
}

func (q queries) insertRunWorkload(ctx context.Context, runID, workloadID string) error {
	switch q.driver {
	case "mysql":
		return mysqlgen.New(q.conn).InsertRunWorkload(ctx, mysqlgen.InsertRunWorkloadParams{RunID: []byte(runID), WorkloadID: []byte(workloadID)})
	case "postgres":
		return postgresgen.New(q.conn).InsertRunWorkload(ctx, postgresgen.InsertRunWorkloadParams{RunID: []byte(runID), WorkloadID: []byte(workloadID)})
	default:
		return sqlitegen.New(q.conn).InsertRunWorkload(ctx, sqlitegen.InsertRunWorkloadParams{RunID: runID, WorkloadID: workloadID})
	}
}

func (q queries) insertSignalReceipt(ctx context.Context, taskID, messageID, runID, waitKey string, payloadHash []byte) error {
	if q.driver == "" {
		return sqlitegen.New(q.conn).InsertSignalReceipt(ctx, sqlitegen.InsertSignalReceiptParams{
			TaskID: taskID, MessageID: messageID, RunID: runID, WaitKey: waitKey, PayloadHash: payloadHash,
		})
	}
	digest := sha256.Sum256([]byte(messageID))
	if q.driver == "mysql" {
		return mysqlgen.New(q.conn).InsertSignalReceipt(ctx, mysqlgen.InsertSignalReceiptParams{
			TaskID: []byte(taskID), MessageID: digest[:], RunID: []byte(runID), WaitKey: []byte(waitKey), PayloadHash: payloadHash,
		})
	}
	return postgresgen.New(q.conn).InsertSignalReceipt(ctx, postgresgen.InsertSignalReceiptParams{
		TaskID: []byte(taskID), MessageID: digest[:], RunID: []byte(runID), WaitKey: []byte(waitKey), PayloadHash: payloadHash,
	})
}

func (q queries) confirmStop(ctx context.Context, runID string) error {
	switch q.driver {
	case "mysql":
		return mysqlgen.New(q.conn).ConfirmStop(ctx, []byte(runID))
	case "postgres":
		return postgresgen.New(q.conn).ConfirmStop(ctx, []byte(runID))
	default:
		return sqlitegen.New(q.conn).ConfirmStop(ctx, runID)
	}
}
