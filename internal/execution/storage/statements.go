package storage

import (
	"github.com/miinhho/agent-board/internal/execution/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/sqlitegen"
)

// engineStatement selects the generated SQL for an operation. The adapter
// streams rows directly where materializing a result slice would duplicate
// allocations or defeat pagination's bounded scan.
type engineStatement struct{ sqlite, mysql, postgres string }

func (q queries) statement(s engineStatement) string {
	switch q.driver {
	case "mysql":
		return s.mysql
	case "postgres":
		return s.postgres
	default:
		return s.sqlite
	}
}

var (
	qSetCheckpoint                 = engineStatement{sqlitegen.SetCheckpoint, mysqlgen.SetCheckpoint, postgresgen.SetCheckpoint}
	qTaskSubscription              = engineStatement{sqlitegen.TaskSubscription, mysqlgen.TaskSubscription, postgresgen.TaskSubscription}
	qInsertWait                    = engineStatement{sqlitegen.InsertWait, mysqlgen.InsertWait, postgresgen.InsertWait}
	qWaitPreparation               = engineStatement{sqlitegen.WaitPreparation, mysqlgen.WaitPreparation, postgresgen.WaitPreparation}
	qPrepareWait                   = engineStatement{sqlitegen.PrepareWait, mysqlgen.PrepareWait, postgresgen.PrepareWait}
	qWaitRegistration              = engineStatement{sqlitegen.WaitRegistration, mysqlgen.WaitRegistration, postgresgen.WaitRegistration}
	qRegisterWait                  = engineStatement{sqlitegen.RegisterWait, mysqlgen.RegisterWait, postgresgen.RegisterWait}
	qParkRun                       = engineStatement{sqlitegen.ParkRun, mysqlgen.ParkRun, postgresgen.ParkRun}
	qWakeRun                       = engineStatement{sqlitegen.WakeRun, mysqlgen.WakeRun, postgresgen.WakeRun}
	qPendingStopAttempt            = engineStatement{sqlitegen.PendingStopAttempt, mysqlgen.PendingStopAttempt, postgresgen.PendingStopAttempt}
	qRecordCommandStop             = engineStatement{sqlitegen.RecordCommandStop, mysqlgen.RecordCommandStop, postgresgen.RecordCommandStop}
	qFinishAttempt                 = engineStatement{sqlitegen.FinishAttempt, mysqlgen.FinishAttempt, postgresgen.FinishAttempt}
	qFinishRun                     = engineStatement{sqlitegen.FinishRun, mysqlgen.FinishRun, postgresgen.FinishRun}
	qIncrementFailures             = engineStatement{sqlitegen.IncrementFailures, mysqlgen.IncrementFailures, postgresgen.IncrementFailures}
	qRetryRun                      = engineStatement{sqlitegen.RetryRun, mysqlgen.RetryRun, postgresgen.RetryRun}
	qDeferRun                      = engineStatement{sqlitegen.DeferRun, mysqlgen.DeferRun, postgresgen.DeferRun}
	qInsertStopLease               = engineStatement{sqlitegen.InsertStopLease, mysqlgen.InsertStopLease, postgresgen.InsertStopLease}
	qStopTarget                    = engineStatement{sqlitegen.StopTarget, mysqlgen.StopTarget, postgresgen.StopTarget}
	qLockPendingStop               = engineStatement{sqlitegen.LockPendingStop, mysqlgen.LockPendingStop, postgresgen.LockPendingStop}
	qInboxAssignmentPin            = engineStatement{sqlitegen.InboxAssignmentPin, mysqlgen.InboxAssignmentPin, postgresgen.InboxAssignmentPin}
	qRunWorkload                   = engineStatement{sqlitegen.RunWorkload, mysqlgen.RunWorkload, postgresgen.RunWorkload}
	qHasMissingRunWorkloads        = engineStatement{sqlitegen.HasMissingRunWorkloads, mysqlgen.HasMissingRunWorkloads, postgresgen.HasMissingRunWorkloads}
	qInstalledServerPhase          = engineStatement{"", mysqlgen.InstalledServerPhase, postgresgen.InstalledServerPhase}
	qVerifyInstalledServerData     = engineStatement{"", mysqlgen.VerifyInstalledServerData, postgresgen.VerifyInstalledServerData}
	qPublishCapacity               = engineStatement{"", mysqlgen.PublishCapacity, postgresgen.PublishCapacity}
	qPublishServerFormat           = engineStatement{"", mysqlgen.PublishServerFormat, postgresgen.PublishServerFormat}
	qEnsureCapacity                = engineStatement{"", mysqlgen.EnsureCapacity, postgresgen.EnsureCapacity}
	qActiveAttempts                = engineStatement{sqlitegen.ActiveAttempts, mysqlgen.ActiveAttempts, postgresgen.ActiveAttempts}
	qLockCapacity                  = engineStatement{"", mysqlgen.LockCapacity, postgresgen.LockCapacity}
	qInsertAttempt                 = engineStatement{sqlitegen.InsertAttempt, mysqlgen.InsertAttempt, postgresgen.InsertAttempt}
	qStartAttempt                  = engineStatement{sqlitegen.StartAttempt, mysqlgen.StartAttempt, postgresgen.StartAttempt}
	qLockTaskOccurrences           = engineStatement{sqlitegen.LockTaskOccurrences, mysqlgen.LockTaskOccurrences, postgresgen.LockTaskOccurrences}
	qTaskOccurrenceCandidates      = engineStatement{"", mysqlgen.TaskOccurrenceCandidates, postgresgen.TaskOccurrenceCandidates}
	qSetTaskNextOccurrence         = engineStatement{sqlitegen.SetTaskNextOccurrence, mysqlgen.SetTaskNextOccurrence, postgresgen.SetTaskNextOccurrence}
	qSignalReceipt                 = engineStatement{sqlitegen.SignalReceipt, mysqlgen.SignalReceipt, postgresgen.SignalReceipt}
	qWaitSignal                    = engineStatement{sqlitegen.WaitSignal, mysqlgen.WaitSignal, postgresgen.WaitSignal}
	qBufferWake                    = engineStatement{sqlitegen.BufferWake, mysqlgen.BufferWake, postgresgen.BufferWake}
	qInboxBindings                 = engineStatement{sqlitegen.InboxBindings, mysqlgen.InboxBindings, postgresgen.InboxBindings}
	qInstalledSQLitePhase          = engineStatement{sqlitegen.InstalledSQLitePhase, "", ""}
	qVerifyAssignmentFormat        = engineStatement{sqlitegen.VerifyAssignmentFormat, "", ""}
	qPublishSQLiteFormat           = engineStatement{sqlitegen.PublishSQLiteFormat, "", ""}
	qReplayTask                    = engineStatement{sqlitegen.ReplayTask, mysqlgen.ReplayTask, postgresgen.ReplayTask}
	qInsertTask                    = engineStatement{sqlitegen.InsertTask, mysqlgen.InsertTask, postgresgen.InsertTask}
	qInsertTaskInboxConsumer       = engineStatement{sqlitegen.InsertTaskInboxConsumer, mysqlgen.InsertTaskInboxConsumer, postgresgen.InsertTaskInboxConsumer}
	qSetTaskInitialRun             = engineStatement{sqlitegen.SetTaskInitialRun, mysqlgen.SetTaskInitialRun, postgresgen.SetTaskInitialRun}
	qLockRun                       = engineStatement{"", mysqlgen.LockRun, postgresgen.LockRun}
	qRunCursor                     = engineStatement{sqlitegen.RunCursor, mysqlgen.RunCursor, postgresgen.RunCursor}
	qListRunIDs                    = engineStatement{sqlitegen.ListRunIDs, mysqlgen.ListRunIDs, postgresgen.ListRunIDs}
	qLockAssignmentNamespace       = engineStatement{"", "", postgresgen.LockAssignmentNamespace}
	qWriteAssignmentReceipt        = engineStatement{sqlitegen.WriteAssignmentReceipt, mysqlgen.WriteAssignmentReceipt, postgresgen.WriteAssignmentReceipt}
	qInsertAssignmentWorkloadOwner = engineStatement{sqlitegen.InsertAssignmentWorkloadOwner, mysqlgen.InsertAssignmentWorkloadOwner, postgresgen.InsertAssignmentWorkloadOwner}
	qInsertAssignment              = engineStatement{sqlitegen.InsertAssignment, mysqlgen.InsertAssignment, postgresgen.InsertAssignment}
	qTaskInboxConsumer             = engineStatement{sqlitegen.TaskInboxConsumer, mysqlgen.TaskInboxConsumer, postgresgen.TaskInboxConsumer}
	qRecordAssignmentFormat        = engineStatement{sqlitegen.RecordAssignmentFormat, mysqlgen.RecordAssignmentFormat, postgresgen.RecordAssignmentFormat}
	qOwnerTask                     = engineStatement{sqlitegen.OwnerTask, mysqlgen.OwnerTask, postgresgen.OwnerTask}
	qOwnerTaskForUpdate            = engineStatement{sqlitegen.OwnerTaskForUpdate, mysqlgen.OwnerTaskForUpdate, postgresgen.OwnerTaskForUpdate}
	qTaskCreatedAt                 = engineStatement{sqlitegen.TaskCreatedAt, mysqlgen.TaskCreatedAt, postgresgen.TaskCreatedAt}
	qCheckTaskOwner                = engineStatement{sqlitegen.CheckTaskOwner, mysqlgen.CheckTaskOwner, postgresgen.CheckTaskOwner}
	qLockTaskOwner                 = engineStatement{sqlitegen.LockTaskOwner, mysqlgen.LockTaskOwner, postgresgen.LockTaskOwner}
	qOwnerRun                      = engineStatement{sqlitegen.OwnerRun, mysqlgen.OwnerRun, postgresgen.OwnerRun}
	qTaskRuns                      = engineStatement{sqlitegen.TaskRuns, mysqlgen.TaskRuns, postgresgen.TaskRuns}
	qReplayManualRun               = engineStatement{sqlitegen.ReplayManualRun, mysqlgen.ReplayManualRun, postgresgen.ReplayManualRun}
	qRunInput                      = engineStatement{sqlitegen.RunInput, mysqlgen.RunInput, postgresgen.RunInput}
	qRunCheckpoint                 = engineStatement{sqlitegen.RunCheckpoint, mysqlgen.RunCheckpoint, postgresgen.RunCheckpoint}
	qRunSignal                     = engineStatement{sqlitegen.RunSignal, mysqlgen.RunSignal, postgresgen.RunSignal}
	qListAttempts                  = engineStatement{"", mysqlgen.ListAttempts, postgresgen.ListAttempts}
	qListAttemptsAt                = engineStatement{sqlitegen.ListAttemptsAt, mysqlgen.ListAttemptsAt, postgresgen.ListAttemptsAt}
	qVisibleWake                   = engineStatement{sqlitegen.VisibleWake, mysqlgen.VisibleWake, postgresgen.VisibleWake}
	qAvailableWake                 = engineStatement{"", mysqlgen.AvailableWake, postgresgen.AvailableWake}
	qClaimRunnableRun              = engineStatement{sqlitegen.ClaimRunnableRun, mysqlgen.ClaimRunnableRun, postgresgen.ClaimRunnableRun}
	qClaimOverdueRuns              = engineStatement{sqlitegen.ClaimOverdueRuns, mysqlgen.ClaimOverdueRuns, postgresgen.ClaimOverdueRuns}
	qTaskByID                      = engineStatement{sqlitegen.TaskByID, mysqlgen.TaskByID, postgresgen.TaskByID}
	qLockTaskOccurrence            = engineStatement{"", mysqlgen.LockTaskOccurrence, postgresgen.LockTaskOccurrence}
	qHasStopDue                    = engineStatement{sqlitegen.HasStopDue, mysqlgen.HasStopDue, postgresgen.HasStopDue}
	qNextCommandStop               = engineStatement{sqlitegen.NextCommandStop, mysqlgen.NextCommandStop, postgresgen.NextCommandStop}
	qClaimDueStop                  = engineStatement{sqlitegen.ClaimDueStop, mysqlgen.ClaimDueStop, postgresgen.ClaimDueStop}
	qClaimExactStop                = engineStatement{sqlitegen.ClaimExactStop, mysqlgen.ClaimExactStop, postgresgen.ClaimExactStop}
	qLeaseExactStop                = engineStatement{sqlitegen.LeaseExactStop, mysqlgen.LeaseExactStop, postgresgen.LeaseExactStop}
	qLeaseDueStop                  = engineStatement{sqlitegen.LeaseDueStop, mysqlgen.LeaseDueStop, postgresgen.LeaseDueStop}
	qDeleteStopLease               = engineStatement{sqlitegen.DeleteStopLease, mysqlgen.DeleteStopLease, postgresgen.DeleteStopLease}
	qRetryStopLease                = engineStatement{sqlitegen.RetryStopLease, mysqlgen.RetryStopLease, postgresgen.RetryStopLease}
	qEnsureAssignmentNamespace     = engineStatement{"", "", postgresgen.EnsureAssignmentNamespace}
	qUpsertAssignmentNamespace     = engineStatement{"", mysqlgen.UpsertAssignmentNamespace, ""}
	qReadAssignment                = engineStatement{sqlitegen.ReadAssignment, mysqlgen.ReadAssignment, postgresgen.ReadAssignment}
	qReplayAssignment              = engineStatement{sqlitegen.ReplayAssignment, mysqlgen.ReplayAssignment, postgresgen.ReplayAssignment}
	qUpdateAssignment              = engineStatement{sqlitegen.UpdateAssignment, mysqlgen.UpdateAssignment, postgresgen.UpdateAssignment}
	qReadAssignmentWorkloadOwner   = engineStatement{sqlitegen.ReadAssignmentWorkloadOwner, mysqlgen.ReadAssignmentWorkloadOwner, postgresgen.ReadAssignmentWorkloadOwner}
	qListTasks                     = engineStatement{sqlitegen.ListTasks, mysqlgen.ListTasks, postgresgen.ListTasks}
	qSeekTasks                     = engineStatement{sqlitegen.SeekTasks, mysqlgen.SeekTasks, postgresgen.SeekTasks}
	qRunSummary                    = engineStatement{sqlitegen.RunSummary, mysqlgen.RunSummary, postgresgen.RunSummary}
	qRunSummaryCursor              = engineStatement{sqlitegen.RunSummaryCursor, mysqlgen.RunSummaryCursor, postgresgen.RunSummaryCursor}
	qTaskRunSummaryCursor          = engineStatement{sqlitegen.TaskRunSummaryCursor, mysqlgen.TaskRunSummaryCursor, postgresgen.TaskRunSummaryCursor}
	qListRunSummaries              = engineStatement{sqlitegen.ListRunSummaries, mysqlgen.ListRunSummaries, postgresgen.ListRunSummaries}
	qListRunSummariesForTask       = engineStatement{sqlitegen.ListRunSummariesForTask, mysqlgen.ListRunSummariesForTask, postgresgen.ListRunSummariesForTask}
	qListRunSummariesAfter         = engineStatement{sqlitegen.ListRunSummariesAfter, mysqlgen.ListRunSummariesAfter, postgresgen.ListRunSummariesAfter}
	qListRunSummariesForTaskAfter  = engineStatement{sqlitegen.ListRunSummariesForTaskAfter, mysqlgen.ListRunSummariesForTaskAfter, postgresgen.ListRunSummariesForTaskAfter}
	qTaskSummaryParents            = engineStatement{sqlitegen.TaskSummaryParents, mysqlgen.TaskSummaryParents, postgresgen.TaskSummaryParents}
)
