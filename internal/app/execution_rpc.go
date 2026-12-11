package app

import (
	"context"
	"encoding/json"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type executionRPC struct {
	executionv1.UnimplementedExecutionServiceServer
	svc          *execution.Service
	config       *executionSettings
	managedTasks bool
}

func (r *executionRPC) CreateTask(ctx context.Context, request *executionv1.CreateTaskRequest) (*executionv1.CreateTaskResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	spec, err := incomingTaskSpec(request.GetSpec())
	if err != nil {
		return nil, err
	}
	if !r.managedTasks {
		if _, ok := r.config.workloadFor(actor); !ok {
			return nil, status.Error(codes.PermissionDenied, "no Execution workload configured for caller")
		}
	}
	task, err := r.svc.CreateTask(ctx, actor, request.GetOperationId(), spec)
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.CreateTaskResponse{Task: asProtoTask(task)}, nil
}
func (r *executionRPC) GetTask(ctx context.Context, request *executionv1.GetTaskRequest) (*executionv1.GetTaskResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	task, err := r.svc.GetTask(ctx, actor, request.GetTaskId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetTaskResponse{Task: asProtoTask(task)}, nil
}

func (r *executionRPC) ListTasks(ctx context.Context, request *executionv1.ListTasksRequest) (*executionv1.ListTasksResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	tasks, next, err := r.svc.ListTasks(ctx, actor, request.GetWorkspaceId(), request.GetPageToken(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.ListTasksResponse{Tasks: asProtoTaskItems(tasks), NextPageToken: next}, nil
}

func (r *executionRPC) SearchTasks(ctx context.Context, request *executionv1.SearchTasksRequest) (*executionv1.SearchTasksResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	tasks, next, err := r.svc.SearchTasks(ctx, actor, request.GetWorkspaceId(), request.GetExecutableQuery(), request.GetPageToken(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.SearchTasksResponse{Tasks: asProtoTaskItems(tasks), NextPageToken: next}, nil
}

func asProtoTaskItems(tasks []execution.TaskListItem) []*executionv1.TaskListItem {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]*executionv1.TaskListItem, len(tasks))
	for i, task := range tasks {
		out[i] = &executionv1.TaskListItem{
			Id: task.ID, WorkspaceId: task.WorkspaceID, Executable: task.Executable, ScheduleKind: protoScheduleKind(task.ScheduleKind),
			CreatedAt: optionalTime(task.CreatedAt), WorkspaceIdOmitted: task.WorkspaceIDOmitted,
		}
	}
	return out
}

func (r *executionRPC) StartRun(ctx context.Context, request *executionv1.StartRunRequest) (*executionv1.StartRunResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.StartRun(ctx, actor, request.GetTaskId(), request.GetOperationId(), request.GetInput())
	if err != nil {
		return nil, executionError(err)
	}
	if request.GetSummaryOnly() {
		return &executionv1.StartRunResponse{Summary: asProtoRunSummary(run.Summary())}, nil
	}
	return &executionv1.StartRunResponse{Run: asProtoRun(run)}, nil
}
func (r *executionRPC) GetRun(ctx context.Context, request *executionv1.GetRunRequest) (*executionv1.GetRunResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.GetRun(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetRunResponse{Run: asProtoRun(run)}, nil
}

func (r *executionRPC) GetRunSummary(ctx context.Context, request *executionv1.GetRunSummaryRequest) (*executionv1.GetRunSummaryResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.GetRunSummary(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.GetRunSummaryResponse{Summary: asProtoRunSummary(run)}, nil
}

func (r *executionRPC) ListRunSummaries(ctx context.Context, request *executionv1.ListRunSummariesRequest) (*executionv1.ListRunSummariesResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	runs, parents, next, err := r.svc.ListRunSummaries(ctx, actor, request.GetTaskId(), request.GetPageToken(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	out := make([]*executionv1.RunSummary, len(runs))
	for i, run := range runs {
		out[i] = asProtoRunSummary(run)
	}
	return &executionv1.ListRunSummariesResponse{Runs: out, NextPageToken: next, Parents: asProtoTaskItems(parents)}, nil
}

func (r *executionRPC) ListRuns(ctx context.Context, request *executionv1.ListRunsRequest) (*executionv1.ListRunsResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	runs, err := r.svc.ListRuns(ctx, actor, request.GetTaskId())
	if err != nil {
		return nil, executionError(err)
	}
	result := make([]*executionv1.Run, len(runs))
	for i, run := range runs {
		result[i] = asProtoRun(run)
	}
	return &executionv1.ListRunsResponse{Runs: result}, nil
}

func (r *executionRPC) ListRunIds(ctx context.Context, request *executionv1.ListRunIdsRequest) (*executionv1.ListRunIdsResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	ids, next, err := r.svc.ListRunIDs(ctx, actor, request.GetTaskId(), request.GetAfterRunId(), int(request.GetPageSize()))
	if err != nil {
		return nil, executionError(err)
	}
	return &executionv1.ListRunIdsResponse{RunIds: ids, NextAfterRunId: next}, nil
}

func (r *executionRPC) ReadRun(request *executionv1.ReadRunRequest, stream grpc.ServerStreamingServer[executionv1.ReadRunResponse]) error {
	ctx := stream.Context()
	actor, err := actorFrom(ctx)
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
		data, err = proto.Marshal(asProtoRun(run))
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

func (r *executionRPC) ListAttempts(ctx context.Context, request *executionv1.ListAttemptsRequest) (*executionv1.ListAttemptsResponse, error) {
	actor, err := actorFrom(ctx)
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
			Id: a.ID, State: string(a.Status), StartedAt: optionalTime(a.StartedAt), FinishedAt: optionalTime(a.FinishedAt),
			ExitCode: optionalExitCode(a.ExitCode), Number: int32(a.Number), Reason: protoAttemptReason(a.Reason),
			RetriedAsAttempt: int32(a.RetriedAsAttempt), ResumedAsAttempt: int32(a.ResumedAsAttempt), RetryEligibleAt: optionalTime(a.RetryEligibleAt),
		}
	}
	return &executionv1.ListAttemptsResponse{Attempts: result}, nil
}

func protoAttemptReason(reason execution.AttemptReason) executionv1.AttemptReason {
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

func (r *executionRPC) CancelRun(ctx context.Context, request *executionv1.CancelRunRequest) (*executionv1.CancelRunResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	run, err := r.svc.CancelRun(ctx, actor, request.GetRunId())
	if err != nil {
		return nil, executionError(err)
	}
	if request.GetSummaryOnly() {
		return &executionv1.CancelRunResponse{Summary: asProtoRunSummary(run.Summary())}, nil
	}
	return &executionv1.CancelRunResponse{Run: asProtoRun(run)}, nil
}
func (r *executionRPC) SaveCheckpoint(ctx context.Context, request *executionv1.SaveCheckpointRequest) (*executionv1.SaveCheckpointResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	return &executionv1.SaveCheckpointResponse{}, executionError(r.svc.CheckpointAttempt(ctx, actor, request.GetRunId(), request.GetAttemptId(), request.GetCheckpoint()))
}
func (r *executionRPC) PrepareWait(ctx context.Context, request *executionv1.PrepareWaitRequest) (*executionv1.PrepareWaitResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	return &executionv1.PrepareWaitResponse{}, executionError(r.svc.PrepareWait(ctx, actor, request.GetRunId(), request.GetAttemptId(), request.GetKey()))
}
func (r *executionRPC) ParkAttempt(ctx context.Context, request *executionv1.ParkAttemptRequest) (*executionv1.ParkAttemptResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	return &executionv1.ParkAttemptResponse{}, executionError(r.svc.ParkAttempt(ctx, actor, request.GetRunId(), request.GetAttemptId(), request.GetKey()))
}

func incomingTaskSpec(spec *executionv1.TaskSpec) (execution.TaskSpec, error) {
	if spec == nil {
		return execution.TaskSpec{}, status.Error(codes.InvalidArgument, "task specification required")
	}
	subscription := spec.GetSignalSubscriptionId()
	if len(subscription) > maxInboxSubscriptionIDBytes {
		return execution.TaskSpec{}, status.Error(codes.InvalidArgument, "signal subscription ID exceeds Inbox limit")
	}
	runTimeout, err := incomingDuration(spec.GetRunTimeout())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	attemptTimeout, err := incomingDuration(spec.GetAttemptTimeout())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	retryDelay, err := incomingDuration(spec.GetRetryDelay())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	schedule := spec.GetSchedule()
	if schedule.GetCron() != "" && (schedule.GetEvery() != nil || schedule.GetAt() != nil) {
		return execution.TaskSpec{}, status.Error(codes.InvalidArgument, "cron cannot be combined with at or every")
	}
	every, err := incomingDuration(schedule.GetEvery())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	at, err := incomingTime(schedule.GetAt())
	if err != nil {
		return execution.TaskSpec{}, err
	}
	kind, err := scheduleKind(schedule.GetKind())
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

func asProtoTask(task execution.Task) *executionv1.Task {
	spec := task.Spec
	result := &executionv1.TaskSpec{
		WorkspaceId: spec.WorkspaceID, Argv: spec.Argv, SignalSubscriptionId: spec.SignalSubscriptionID,
		Schedule:   &executionv1.Schedule{Kind: protoScheduleKind(spec.Schedule.Kind), At: optionalTime(spec.Schedule.At), Cron: spec.Schedule.Cron},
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
func asProtoRun(run execution.Run) *executionv1.Run {
	return &executionv1.Run{
		Id: run.ID, TaskId: run.TaskID, State: string(run.Status), Input: run.Input,
		Checkpoint: run.Checkpoint, SignalPayload: run.Signal, WaitKey: run.WaitKey,
		ActiveAttemptId: run.ActiveAttemptID, Deadline: optionalTime(run.Deadline),
		CommandStop: run.CommandStop,
		FinishedAt:  optionalTime(run.FinishedAt), ExitCode: optionalExitCode(run.ExitCode),
	}
}

func asProtoRunSummary(run execution.RunSummary) *executionv1.RunSummary {
	return &executionv1.RunSummary{
		Id: run.ID, TaskId: run.TaskID, State: string(run.Status),
		CreatedAt: optionalTime(run.CreatedAt), Deadline: optionalTime(run.Deadline), FinishedAt: optionalTime(run.FinishedAt),
		ExitCode: optionalExitCode(run.ExitCode), CommandStop: run.CommandStop, HasCheckpoint: run.HasCheckpoint,
		WaitKey: run.WaitKey, WaitKeyOmitted: run.WaitKeyOmitted,
	}
}

func optionalExitCode(value *int) *int32 {
	if value == nil {
		return nil
	}
	code := int32(*value)
	return &code
}

var scheduleValues = [...]execution.ScheduleKind{"", "manual", "immediate", "once", "recurring", "event"}

func scheduleKind(kind executionv1.ScheduleKind) (execution.ScheduleKind, error) {
	if kind < 0 || int(kind) >= len(scheduleValues) {
		return "", status.Error(codes.InvalidArgument, "unknown scheduling kind")
	}
	return scheduleValues[kind], nil
}
func protoScheduleKind(kind execution.ScheduleKind) executionv1.ScheduleKind {
	for wire, local := range scheduleValues {
		if kind == local {
			return executionv1.ScheduleKind(wire)
		}
	}
	return executionv1.ScheduleKind_SCHEDULE_KIND_UNSPECIFIED
}

func executionError(err error) error {
	return publicError(err,
		errorCode{execution.ErrInvalid, codes.InvalidArgument}, errorCode{execution.ErrUnauthorized, codes.PermissionDenied},
		errorCode{execution.ErrNotFound, codes.NotFound}, errorCode{execution.ErrConflict, codes.AlreadyExists},
		errorCode{execution.ErrStaleAttempt, codes.FailedPrecondition}, errorCode{execution.ErrInvalidSignal, codes.InvalidArgument},
		errorCode{execution.ErrAssignmentDenied, codes.PermissionDenied}, errorCode{execution.ErrAssignmentRevision, codes.Aborted},
		errorCode{execution.ErrAssignmentUnavailable, codes.FailedPrecondition}, errorCode{execution.ErrAssignmentAuthorityUnavailable, codes.Unavailable})
}

// Program signals use a JSON envelope on an authenticated Inbox delivery. The
// publish operation ID and publisher are outside the envelope and not forgeable through it.
func decodeSignal(delivery execution.Delivery) (execution.Signal, error) {
	var value struct {
		RunID   string          `json:"run_id"`
		WaitKey string          `json:"wait_key"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(delivery.Payload, &value); err != nil {
		return execution.Signal{}, err
	}
	return execution.Signal{RunID: value.RunID, WaitKey: value.WaitKey, Payload: value.Payload}, nil
}
