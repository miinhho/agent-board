package grpctransport

import (
	"context"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type executionServer struct {
	executionv1.UnimplementedExecutionServiceServer
	svc           *execution.Service
	createAllowed func(identity.Actor) bool
}

func RegisterConfiguredExecution(server grpc.ServiceRegistrar, svc *execution.Service, createAllowed func(identity.Actor) bool) {
	if createAllowed == nil {
		panic("configured Execution requires workload admission")
	}
	executionv1.RegisterExecutionServiceServer(server, &executionServer{svc: svc, createAllowed: createAllowed})
}

func RegisterManagedExecution(server grpc.ServiceRegistrar, tasks *execution.Service, assignments *execution.WorkloadAssignmentService) {
	executionv1.RegisterExecutionServiceServer(server, &executionServer{svc: tasks})
	RegisterWorkloadAssignments(server, assignments)
}

func RegisterWorkloadAssignments(server grpc.ServiceRegistrar, assignments *execution.WorkloadAssignmentService) {
	executionv1.RegisterExecutionWorkloadAssignmentServiceServer(server, &executionAssignmentServer{svc: assignments})
}

func (r *executionServer) CreateTask(ctx context.Context, request *executionv1.CreateTaskRequest) (*executionv1.CreateTaskResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	spec, err := executionIncomingTaskSpec(request.GetSpec())
	if err != nil {
		return nil, err
	}
	if r.createAllowed != nil && !r.createAllowed(actor) {
		return nil, status.Error(codes.PermissionDenied, "no Execution workload configured for caller")
	}
	task, err := r.svc.CreateTask(ctx, actor, request.GetOperationId(), spec)
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.CreateTaskResponse{Task: executionTask(task)}, nil
}
func (r *executionServer) GetTask(ctx context.Context, request *executionv1.GetTaskRequest) (*executionv1.GetTaskResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	task, err := r.svc.GetTask(ctx, actor, request.GetTaskId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetTaskResponse{Task: executionTask(task)}, nil
}

func (r *executionServer) ListTasks(ctx context.Context, request *executionv1.ListTasksRequest) (*executionv1.ListTasksResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	tasks, next, err := r.svc.ListTasks(ctx, actor, request.GetWorkspaceId(), request.GetPageToken(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.ListTasksResponse{Tasks: executionTaskItems(tasks), NextPageToken: next}, nil
}

func (r *executionServer) SearchTasks(ctx context.Context, request *executionv1.SearchTasksRequest) (*executionv1.SearchTasksResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	tasks, next, err := r.svc.SearchTasks(ctx, actor, request.GetWorkspaceId(), request.GetExecutableQuery(), request.GetPageToken(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.SearchTasksResponse{Tasks: executionTaskItems(tasks), NextPageToken: next}, nil
}

func executionTaskItems(tasks []execution.TaskListItem) []*executionv1.TaskListItem {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]*executionv1.TaskListItem, len(tasks))
	for i, task := range tasks {
		out[i] = &executionv1.TaskListItem{
			Id: task.ID, WorkspaceId: task.WorkspaceID, Executable: task.Executable, ScheduleKind: executionProtoScheduleKind(task.ScheduleKind),
			CreatedAt: rpcwire.OptionalTime(task.CreatedAt), WorkspaceIdOmitted: task.WorkspaceIDOmitted,
		}
	}
	return out
}

func (r *executionServer) StartRun(ctx context.Context, request *executionv1.StartRunRequest) (*executionv1.StartRunResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.StartRun(ctx, actor, request.GetTaskId(), request.GetOperationId(), request.GetInput())
	if err != nil {
		return nil, executionError(err)
	}
	if request.GetSummaryOnly() {
		return &executionv1.StartRunResponse{Summary: executionRunSummary(run.Summary())}, nil
	}
	return &executionv1.StartRunResponse{Run: executionRun(run)}, nil
}
func (r *executionServer) GetRun(ctx context.Context, request *executionv1.GetRunRequest) (*executionv1.GetRunResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.GetRun(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetRunResponse{Run: executionRun(run)}, nil
}

func (r *executionServer) GetRunSummary(ctx context.Context, request *executionv1.GetRunSummaryRequest) (*executionv1.GetRunSummaryResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.GetRunSummary(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetRunSummaryResponse{Summary: executionRunSummary(run)}, nil
}

func (r *executionServer) ListRunSummaries(ctx context.Context, request *executionv1.ListRunSummariesRequest) (*executionv1.ListRunSummariesResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	runs, parents, next, err := r.svc.ListRunSummaries(ctx, actor, request.GetTaskId(), request.GetPageToken(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	out := make([]*executionv1.RunSummary, len(runs))
	for i, run := range runs {
		out[i] = executionRunSummary(run)
	}
	return &executionv1.ListRunSummariesResponse{Runs: out, NextPageToken: next, Parents: executionTaskItems(parents)}, nil
}

func (r *executionServer) ListRuns(ctx context.Context, request *executionv1.ListRunsRequest) (*executionv1.ListRunsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	runs, err := r.svc.ListRuns(ctx, actor, request.GetTaskId())
	if err != nil {
		return nil, executionError(err)
	}
	result := make([]*executionv1.Run, len(runs))
	for i, run := range runs {
		result[i] = executionRun(run)
	}
	return &executionv1.ListRunsResponse{Runs: result}, nil
}

func (r *executionServer) ListRunIds(ctx context.Context, request *executionv1.ListRunIdsRequest) (*executionv1.ListRunIdsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	ids, next, err := r.svc.ListRunIDs(ctx, actor, request.GetTaskId(), request.GetAfterRunId(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.ListRunIdsResponse{RunIds: ids, NextAfterRunId: next}, nil
}

func (r *executionServer) ReadRun(request *executionv1.ReadRunRequest, stream grpc.ServerStreamingServer[executionv1.ReadRunResponse]) error {
	ctx := stream.Context()
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return err
	}
	// Read one snapshot and release the store's connection before sending to
	// a potentially slow client. Checkpoints and signal payloads can change.
	var data []byte
	if request.GetPart() == executionv1.RunPart_RUN_PART_FULL {
		run, err := r.svc.GetRun(ctx, actor, request.GetRunId())
		if err != nil {
			return executionError(err)
		}
		data, err = proto.Marshal(executionRun(run))
		if err != nil {
			return executionError(err)
		}
	} else {
		var field execution.RunPayload
		switch request.GetPart() {
		case executionv1.RunPart_RUN_PART_INPUT:
			field = execution.InputPayload
		case executionv1.RunPart_RUN_PART_CHECKPOINT:
			field = execution.CheckpointPayload
		case executionv1.RunPart_RUN_PART_SIGNAL_PAYLOAD:
			field = execution.SignalPayload
		default:
			return executionError(execution.ErrInvalid)
		}
		data, err = r.svc.GetRunPayload(ctx, actor, request.GetRunId(), field)
		if err != nil {
			return executionError(err)
		}
	}
	const chunkSize = 256 << 10
	for len(data) > 0 {
		n := min(len(data), chunkSize)
		if err := stream.Send(&executionv1.ReadRunResponse{Data: data[:n]}); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (r *executionServer) ListAttempts(ctx context.Context, request *executionv1.ListAttemptsRequest) (*executionv1.ListAttemptsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	attempts, err := r.svc.ListAttempts(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	result := make([]*executionv1.Attempt, len(attempts))
	for i, a := range attempts {
		result[i] = &executionv1.Attempt{
			Id: a.ID, State: string(a.Status), StartedAt: rpcwire.OptionalTime(a.StartedAt), FinishedAt: rpcwire.OptionalTime(a.FinishedAt),
			ExitCode: executionOptionalExitCode(a.ExitCode), Number: int32(a.Number), Reason: executionAttemptReason(a.Reason),
			RetriedAsAttempt: int32(a.RetriedAsAttempt), ResumedAsAttempt: int32(a.ResumedAsAttempt), RetryEligibleAt: rpcwire.OptionalTime(a.RetryEligibleAt),
		}
	}
	return &executionv1.ListAttemptsResponse{Attempts: result}, nil
}

func executionAttemptReason(reason execution.AttemptReason) executionv1.AttemptReason {
	switch reason {
	case execution.AttemptNonzeroExit:
		return executionv1.AttemptReason_ATTEMPT_REASON_NONZERO_EXIT
	case execution.AttemptRunnerError:
		return executionv1.AttemptReason_ATTEMPT_REASON_RUNNER_ERROR
	case execution.AttemptInvalidWait:
		return executionv1.AttemptReason_ATTEMPT_REASON_INVALID_WAIT
	case execution.AttemptLeaseExpired:
		return executionv1.AttemptReason_ATTEMPT_REASON_LEASE_EXPIRED
	case execution.AttemptRunDeadline:
		return executionv1.AttemptReason_ATTEMPT_REASON_RUN_DEADLINE
	case execution.AttemptRunCanceled:
		return executionv1.AttemptReason_ATTEMPT_REASON_CANCELED
	case execution.AttemptAdmissionDenied:
		return executionv1.AttemptReason_ATTEMPT_REASON_ADMISSION_DENIED
	case execution.AttemptAdmissionUnavailable:
		return executionv1.AttemptReason_ATTEMPT_REASON_ADMISSION_UNAVAILABLE
	default:
		return executionv1.AttemptReason_ATTEMPT_REASON_UNSPECIFIED
	}
}

func (r *executionServer) CancelRun(ctx context.Context, request *executionv1.CancelRunRequest) (*executionv1.CancelRunResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.CancelRun(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	if request.GetSummaryOnly() {
		return &executionv1.CancelRunResponse{Summary: executionRunSummary(run.Summary())}, nil
	}
	return &executionv1.CancelRunResponse{Run: executionRun(run)}, nil
}
func (r *executionServer) SaveCheckpoint(ctx context.Context, request *executionv1.SaveCheckpointRequest) (*executionv1.SaveCheckpointResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	return &executionv1.SaveCheckpointResponse{}, executionError(r.svc.CheckpointAttempt(ctx, actor, request.GetRunId(), request.GetAttemptId(), request.GetCheckpoint()))
}
func (r *executionServer) PrepareWait(ctx context.Context, request *executionv1.PrepareWaitRequest) (*executionv1.PrepareWaitResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	return &executionv1.PrepareWaitResponse{}, executionError(r.svc.PrepareWait(ctx, actor, request.GetRunId(), request.GetAttemptId(), request.GetKey()))
}
func (r *executionServer) ParkAttempt(ctx context.Context, request *executionv1.ParkAttemptRequest) (*executionv1.ParkAttemptResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	return &executionv1.ParkAttemptResponse{}, executionError(r.svc.ParkAttempt(ctx, actor, request.GetRunId(), request.GetAttemptId(), request.GetKey()))
}

func executionIncomingTaskSpec(spec *executionv1.TaskSpec) (execution.TaskSpec, error) {
	if spec == nil {
		return execution.TaskSpec{}, status.Error(codes.InvalidArgument, "task specification required")
	}
	subscription := spec.GetSignalSubscriptionId()
	if len(subscription) > inbox.MaxSubscriptionIDBytes {
		return execution.TaskSpec{}, status.Error(codes.InvalidArgument, "signal subscription ID exceeds Inbox limit")
	}
	runTimeout, err := rpcwire.IncomingDuration(spec.GetRunTimeout())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	attemptTimeout, err := rpcwire.IncomingDuration(spec.GetAttemptTimeout())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	retryDelay, err := rpcwire.IncomingDuration(spec.GetRetryDelay())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	schedule := spec.GetSchedule()
	if schedule.GetCron() != "" && (schedule.GetEvery() != nil || schedule.GetAt() != nil) {
		return execution.TaskSpec{}, status.Error(codes.InvalidArgument, "cron cannot be combined with at or every")
	}
	every, err := rpcwire.IncomingDuration(schedule.GetEvery())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	at, err := rpcwire.IncomingTime(schedule.GetAt())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	kind, err := executionScheduleKind(schedule.GetKind())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	result := execution.TaskSpec{
		WorkspaceID: spec.GetWorkspaceId(), Argv: spec.GetArgv(), SignalSubscriptionID: subscription,
		RunTimeout: runTimeout, AttemptTimeout: attemptTimeout, RetryDelay: retryDelay, MaxFailures: int(spec.GetMaxFailures()),
		Schedule: execution.Schedule{Kind: kind, At: at, Every: every, Cron: schedule.GetCron()},
	}
	if publisher := spec.GetSignalPublisher(); publisher != nil {
		result.SignalPublisher = identity.Principal{SubjectID: publisher.GetSubjectId(), Kind: identity.Kind(publisher.GetKind())}
	}
	return result, nil
}

func executionTask(task execution.Task) *executionv1.Task {
	spec := task.Spec
	result := &executionv1.TaskSpec{
		WorkspaceId: spec.WorkspaceID, Argv: spec.Argv, SignalSubscriptionId: spec.SignalSubscriptionID,
		Schedule:   &executionv1.Schedule{Kind: executionProtoScheduleKind(spec.Schedule.Kind), At: rpcwire.OptionalTime(spec.Schedule.At), Cron: spec.Schedule.Cron},
		RunTimeout: durationpb.New(spec.RunTimeout), AttemptTimeout: durationpb.New(spec.AttemptTimeout),
		RetryDelay: durationpb.New(spec.RetryDelay), MaxFailures: int32(spec.MaxFailures),
	}
	if spec.Schedule.Cron == "" {
		result.Schedule.Every = durationpb.New(spec.Schedule.Every)
	}
	if spec.SignalPublisher.SubjectID != "" {
		result.SignalPublisher = &executionv1.Publisher{SubjectId: spec.SignalPublisher.SubjectID, Kind: string(spec.SignalPublisher.Kind)}
	}
	return &executionv1.Task{Id: task.ID, Spec: result, InitialRunId: task.InitialRunID}
}
func executionRun(run execution.Run) *executionv1.Run {
	return &executionv1.Run{
		Id: run.ID, TaskId: run.TaskID, State: string(run.Status), Input: run.Input,
		Checkpoint: run.Checkpoint, SignalPayload: run.Signal, WaitKey: run.WaitKey,
		ActiveAttemptId: run.ActiveAttemptID, Deadline: rpcwire.OptionalTime(run.Deadline),
		CommandStop: run.CommandStop,
		FinishedAt:  rpcwire.OptionalTime(run.FinishedAt), ExitCode: executionOptionalExitCode(run.ExitCode),
	}
}

func executionRunSummary(run execution.RunSummary) *executionv1.RunSummary {
	return &executionv1.RunSummary{
		Id: run.ID, TaskId: run.TaskID, State: string(run.Status),
		CreatedAt: rpcwire.OptionalTime(run.CreatedAt), Deadline: rpcwire.OptionalTime(run.Deadline), FinishedAt: rpcwire.OptionalTime(run.FinishedAt),
		ExitCode: executionOptionalExitCode(run.ExitCode), CommandStop: run.CommandStop, HasCheckpoint: run.HasCheckpoint,
		WaitKey: run.WaitKey, WaitKeyOmitted: run.WaitKeyOmitted,
	}
}

func executionOptionalExitCode(value *int) *int32 {
	if value == nil {
		return nil
	}
	code := int32(*value)
	return &code
}

var executionScheduleValues = [...]execution.ScheduleKind{"", "manual", "immediate", "once", "recurring", "event"}

func executionScheduleKind(kind executionv1.ScheduleKind) (execution.ScheduleKind, error) {
	if kind < 0 || int(kind) >= len(executionScheduleValues) {
		return "", status.Error(codes.InvalidArgument, "unknown scheduling kind")
	}
	return executionScheduleValues[kind], nil
}
func executionProtoScheduleKind(kind execution.ScheduleKind) executionv1.ScheduleKind {
	for wire, local := range executionScheduleValues {
		if kind == local {
			return executionv1.ScheduleKind(wire)
		}
	}
	return executionv1.ScheduleKind_SCHEDULE_KIND_UNSPECIFIED
}

func executionError(err error) error {
	return rpcwire.PublicError(err,
		rpcwire.ErrorCode{Err: execution.ErrInvalid, Code: codes.InvalidArgument}, rpcwire.ErrorCode{Err: execution.ErrUnauthorized, Code: codes.PermissionDenied},
		rpcwire.ErrorCode{Err: execution.ErrNotFound, Code: codes.NotFound}, rpcwire.ErrorCode{Err: execution.ErrConflict, Code: codes.AlreadyExists},
		rpcwire.ErrorCode{Err: execution.ErrStaleAttempt, Code: codes.FailedPrecondition}, rpcwire.ErrorCode{Err: execution.ErrInvalidSignal, Code: codes.InvalidArgument},
		rpcwire.ErrorCode{Err: execution.ErrAssignmentDenied, Code: codes.PermissionDenied}, rpcwire.ErrorCode{Err: execution.ErrAssignmentRevision, Code: codes.Aborted},
		rpcwire.ErrorCode{Err: execution.ErrAssignmentUnavailable, Code: codes.FailedPrecondition}, rpcwire.ErrorCode{Err: execution.ErrAssignmentAuthorityUnavailable, Code: codes.Unavailable})
}

type executionAssignmentServer struct {
	executionv1.UnimplementedExecutionWorkloadAssignmentServiceServer
	svc *execution.WorkloadAssignmentService
}

func (r *executionAssignmentServer) GetWorkloadAssignment(ctx context.Context, req *executionv1.GetWorkloadAssignmentRequest) (*executionv1.GetWorkloadAssignmentResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	assignment, err := r.svc.GetWorkloadAssignment(ctx, actor, req.GetOwnerId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetWorkloadAssignmentResponse{Assignment: executionAssignment(assignment)}, nil
}

func (r *executionAssignmentServer) SetWorkloadAssignment(ctx context.Context, req *executionv1.SetWorkloadAssignmentRequest) (*executionv1.SetWorkloadAssignmentResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	var expected *execution.AssignmentRevision
	if req != nil {
		expected = (*execution.AssignmentRevision)(req.ExpectedRevision)
	}
	receipt, err := r.svc.SetWorkloadAssignment(ctx, actor, execution.SetWorkloadAssignmentRequest{
		OwnerID: req.GetOwnerId(), WorkloadID: req.GetWorkloadId(), RequestID: req.GetRequestId(), ExpectedRevision: expected,
	})
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.SetWorkloadAssignmentResponse{Receipt: executionAssignmentReceipt(receipt)}, nil
}

func (r *executionAssignmentServer) ClearWorkloadAssignment(ctx context.Context, req *executionv1.ClearWorkloadAssignmentRequest) (*executionv1.ClearWorkloadAssignmentResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	var expected *execution.AssignmentRevision
	if req != nil {
		expected = (*execution.AssignmentRevision)(req.ExpectedRevision)
	}
	receipt, err := r.svc.ClearWorkloadAssignment(ctx, actor, execution.ClearWorkloadAssignmentRequest{
		OwnerID: req.GetOwnerId(), RequestID: req.GetRequestId(), ExpectedRevision: expected,
	})
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.ClearWorkloadAssignmentResponse{Receipt: executionAssignmentReceipt(receipt)}, nil
}

func executionAssignment(value execution.WorkloadAssignment) *executionv1.WorkloadAssignment {
	return &executionv1.WorkloadAssignment{Namespace: value.Namespace, OwnerId: value.OwnerID, WorkloadId: value.WorkloadID, Revision: int64(value.Revision)}
}

func executionAssignmentReceipt(value execution.WorkloadAssignmentReceipt) *executionv1.WorkloadAssignmentReceipt {
	action := executionv1.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_CLEAR
	if value.Action == execution.WorkloadAssignmentSet {
		action = executionv1.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_SET
	}
	return &executionv1.WorkloadAssignmentReceipt{RequestId: value.RequestID, ExpectedRevision: int64(value.ExpectedRevision), Action: action, Assignment: executionAssignment(value.Assignment)}
}
