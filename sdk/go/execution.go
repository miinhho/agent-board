package agentboard

import (
	"context"
	"io"
	"iter"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Execution creates tasks, observes Runs and controls their lifecycle.
type Execution struct {
	Tasks Tasks
	Runs  Runs
	role  role
}

// Tasks defines and retrieves tasks and their policies.
type Tasks struct{ role *role }

// Runs starts, observes and controls Runs of existing tasks.
type Runs struct{ role *role }

type ScheduleKind int32

const (
	ScheduleManual    ScheduleKind = 1
	ScheduleImmediate ScheduleKind = 2
	ScheduleOnce      ScheduleKind = 3
	ScheduleRecurring ScheduleKind = 4
	ScheduleEvent     ScheduleKind = 5
)

type Schedule struct {
	Kind  ScheduleKind
	At    time.Time
	Every time.Duration
	Cron  string
}

type Publisher struct{ SubjectID, Kind string }

type TaskSpec struct {
	WorkspaceID                            string
	Argv                                   []string
	Schedule                               Schedule
	SignalSubscriptionID                   string
	SignalPublisher                        *Publisher
	RunTimeout, AttemptTimeout, RetryDelay time.Duration
	MaxFailures                            int32
}

type Task struct {
	ID           string
	Spec         TaskSpec
	InitialRunID string
}

type TaskListItem struct {
	ID, WorkspaceID, Executable string
	ScheduleKind                ScheduleKind
	CreatedAt                   time.Time
	WorkspaceIDOmitted          bool
}

type TaskPage struct {
	Tasks         []TaskListItem
	NextPageToken string
}

type Run struct {
	ID, TaskID, State                string
	Input, Checkpoint, SignalPayload []byte
	WaitKey, ActiveAttemptID         string
	Deadline, FinishedAt             time.Time
	ExitCode                         *int32
	CommandStop                      string
}

type RunSummary struct {
	ID, TaskID, State               string
	CreatedAt, Deadline, FinishedAt time.Time
	ExitCode                        *int32
	CommandStop, WaitKey            string
	HasCheckpoint, WaitKeyOmitted   bool
}

type RunSummaryPage struct {
	Runs          []RunSummary
	Parents       []TaskListItem
	NextPageToken string
}

type AttemptReason = wire.AttemptReason

const (
	AttemptReasonUnspecified          = wire.AttemptReason_ATTEMPT_REASON_UNSPECIFIED
	AttemptReasonNonzeroExit          = wire.AttemptReason_ATTEMPT_REASON_NONZERO_EXIT
	AttemptReasonRunnerError          = wire.AttemptReason_ATTEMPT_REASON_RUNNER_ERROR
	AttemptReasonInvalidWait          = wire.AttemptReason_ATTEMPT_REASON_INVALID_WAIT
	AttemptReasonLeaseExpired         = wire.AttemptReason_ATTEMPT_REASON_LEASE_EXPIRED
	AttemptReasonRunDeadline          = wire.AttemptReason_ATTEMPT_REASON_RUN_DEADLINE
	AttemptReasonCanceled             = wire.AttemptReason_ATTEMPT_REASON_CANCELED
	AttemptReasonAdmissionDenied      = wire.AttemptReason_ATTEMPT_REASON_ADMISSION_DENIED
	AttemptReasonAdmissionUnavailable = wire.AttemptReason_ATTEMPT_REASON_ADMISSION_UNAVAILABLE
)

type Attempt struct {
	ID, State                          string
	StartedAt, FinishedAt              time.Time
	ExitCode                           *int32
	Number                             int32
	Reason                             AttemptReason
	RetriedAsAttempt, ResumedAsAttempt int32
	RetryEligibleAt                    time.Time
}

type RunIDPage struct {
	IDs            []string
	NextAfterRunID string
}

// RunPart selects a raw payload returned by Runs.Read.
type RunPart int32

const (
	RunInput         RunPart = 2
	RunCheckpoint    RunPart = 3
	RunSignalPayload RunPart = 4
)

func (e *Tasks) Create(ctx context.Context, operationID string, spec TaskSpec) (*Task, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.CreateTask, &wire.CreateTaskRequest{Namespace: e.role.namespace, OperationId: operationID, Spec: taskSpecWire(spec)})
	if err != nil {
		return nil, err
	}
	return taskValue(res.GetTask())
}

func (e *Tasks) Get(ctx context.Context, id string) (*Task, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.GetTask, &wire.GetTaskRequest{Namespace: e.role.namespace, TaskId: id})
	if err != nil {
		return nil, err
	}
	return taskValue(res.GetTask())
}

// List fetches a page of Tasks. An empty workspaceID leaves the list unfiltered.
// A page with a next token may be empty without exhausting the list.
func (e *Tasks) List(ctx context.Context, workspaceID, pageToken string, pageSize int32) (TaskPage, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ListTasks, &wire.ListTasksRequest{Namespace: e.role.namespace, WorkspaceId: workspaceID, PageToken: pageToken, PageSize: pageSize})
	if err != nil {
		return TaskPage{}, err
	}
	return TaskPage{Tasks: mapSlice(res.GetTasks(), taskListItemValue), NextPageToken: res.GetNextPageToken()}, nil
}

// Search matches the executable and exact Workspace within the selected namespace.
// Pass the token with the same filters, even when the batch contains no Tasks.
func (e *Tasks) Search(ctx context.Context, workspaceID, executableQuery, pageToken string, pageSize int32) (TaskPage, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.SearchTasks, &wire.SearchTasksRequest{Namespace: e.role.namespace, WorkspaceId: workspaceID, ExecutableQuery: executableQuery, PageToken: pageToken, PageSize: pageSize})
	if err != nil {
		return TaskPage{}, err
	}
	return TaskPage{Tasks: mapSlice(res.GetTasks(), taskListItemValue), NextPageToken: res.GetNextPageToken()}, nil
}

func taskListItemValue(t *wire.TaskListItem) TaskListItem {
	return TaskListItem{ID: t.GetId(), WorkspaceID: t.GetWorkspaceId(), Executable: t.GetExecutable(),
		ScheduleKind: ScheduleKind(t.GetScheduleKind()), CreatedAt: timestamp(t.GetCreatedAt()), WorkspaceIDOmitted: t.GetWorkspaceIdOmitted()}
}

func (e *Runs) Start(ctx context.Context, taskID, operationID string, input []byte) (*Run, error) {
	res, err := e.start(ctx, taskID, operationID, input, false)
	if err != nil {
		return nil, err
	}
	return runValue(res.GetRun())
}

func (e *Runs) StartSummary(ctx context.Context, taskID, operationID string, input []byte) (*RunSummary, error) {
	res, err := e.start(ctx, taskID, operationID, input, true)
	if err != nil {
		return nil, err
	}
	return runSummaryValue(res.GetSummary())
}

func (e *Runs) start(ctx context.Context, taskID, operationID string, input []byte, summaryOnly bool) (*wire.StartRunResponse, error) {
	return unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.StartRun, &wire.StartRunRequest{Namespace: e.role.namespace, TaskId: taskID, OperationId: operationID, Input: input, SummaryOnly: summaryOnly})
}

func (e *Runs) Get(ctx context.Context, id string) (*Run, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.GetRun, &wire.GetRunRequest{Namespace: e.role.namespace, RunId: id})
	if err != nil {
		return nil, err
	}
	return runValue(res.GetRun())
}

func (e *Runs) List(ctx context.Context, taskID string) ([]Run, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ListRuns, &wire.ListRunsRequest{Namespace: e.role.namespace, TaskId: taskID})
	if err != nil {
		return nil, err
	}
	items := res.GetRuns()
	runs := make([]Run, len(items))
	for i, item := range items {
		if item.GetId() == "" {
			return nil, status.Error(codes.Internal, "Execution response omitted a Run ID")
		}
		runs[i] = runFields(item)
	}
	return runs, nil
}

func (e *Runs) Summary(ctx context.Context, id string) (*RunSummary, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.GetRunSummary, &wire.GetRunSummaryRequest{Namespace: e.role.namespace, RunId: id})
	if err != nil {
		return nil, err
	}
	return runSummaryValue(res.GetSummary())
}

// ListSummaries fetches a page without payload bytes. An empty taskID leaves the list unfiltered.
func (e *Runs) ListSummaries(ctx context.Context, taskID, pageToken string, pageSize int32) (RunSummaryPage, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ListRunSummaries, &wire.ListRunSummariesRequest{Namespace: e.role.namespace, TaskId: taskID, PageToken: pageToken, PageSize: pageSize})
	if err != nil {
		return RunSummaryPage{}, err
	}
	runs := make([]RunSummary, len(res.GetRuns()))
	for i, r := range res.GetRuns() {
		if r.GetId() == "" {
			return RunSummaryPage{}, status.Error(codes.Internal, "Execution response omitted a Run ID")
		}
		runs[i] = runSummaryFields(r)
	}
	return RunSummaryPage{Runs: runs, Parents: mapSlice(res.GetParents(), taskListItemValue), NextPageToken: res.GetNextPageToken()}, nil
}

// ListIDs fetches a page in insertion order. Pass NextAfterRunID as the
// next cursor; an empty cursor in the response means this is the last page.
func (e *Runs) ListIDs(ctx context.Context, taskID, after string, size int32) (RunIDPage, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ListRunIds, &wire.ListRunIdsRequest{Namespace: e.role.namespace, TaskId: taskID, AfterRunId: after, PageSize: size})
	return RunIDPage{IDs: res.GetRunIds(), NextAfterRunID: res.GetNextAfterRunId()}, err
}

// IDs iterates Run IDs in insertion order without loading Run snapshots.
// Each page is fetched only when needed. Stop iteration to stop fetching pages.
func (e *Runs) IDs(ctx context.Context, taskID string, pageSize int32) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		var after string
		for {
			page, err := e.ListIDs(ctx, taskID, after, pageSize)
			if err != nil {
				yield("", err)
				return
			}
			for _, id := range page.IDs {
				if !yield(id, nil) {
					return
				}
			}
			after = page.NextAfterRunID
			if after == "" {
				return
			}
		}
	}
}

func (e *Runs) ListAttempts(ctx context.Context, id string) ([]Attempt, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ListAttempts, &wire.ListAttemptsRequest{Namespace: e.role.namespace, RunId: id})
	if err != nil {
		return nil, err
	}
	return mapSlice(res.GetAttempts(), func(a *wire.Attempt) Attempt {
		return Attempt{ID: a.GetId(), State: a.GetState(), StartedAt: timestamp(a.GetStartedAt()), FinishedAt: timestamp(a.GetFinishedAt()), ExitCode: a.ExitCode,
			Number: a.GetNumber(), Reason: a.GetReason(), RetriedAsAttempt: a.GetRetriedAsAttempt(),
			ResumedAsAttempt: a.GetResumedAsAttempt(), RetryEligibleAt: timestamp(a.GetRetryEligibleAt())}
	}), nil
}

// Cancel records a cancellation request. After a transport error, use
// Get to reconcile; failure to receive the reply does not undo cancellation.
func (e *Runs) Cancel(ctx context.Context, id string) (*Run, error) {
	res, err := e.cancel(ctx, id, false)
	if err != nil {
		return nil, err
	}
	return runValue(res.GetRun())
}

func (e *Runs) CancelSummary(ctx context.Context, id string) (*RunSummary, error) {
	res, err := e.cancel(ctx, id, true)
	if err != nil {
		return nil, err
	}
	return runSummaryValue(res.GetSummary())
}

func (e *Runs) cancel(ctx context.Context, id string, summaryOnly bool) (*wire.CancelRunResponse, error) {
	return unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.CancelRun, &wire.CancelRunRequest{Namespace: e.role.namespace, RunId: id, SummaryOnly: summaryOnly})
}

// Read yields one chunk at a time. An error means the read is incomplete;
// breaking iteration early cancels the stream, not the Run.
func (e *Runs) Read(ctx context.Context, id string, part RunPart) iter.Seq2[[]byte, error] {
	switch part {
	case RunInput, RunCheckpoint, RunSignalPayload:
		return e.read(ctx, id, wire.RunPart(part))
	default:
		return func(yield func([]byte, error) bool) {
			yield(nil, status.Error(codes.InvalidArgument, "unknown raw Run part"))
		}
	}
}

func (e *Runs) read(ctx context.Context, id string, part wire.RunPart) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		ctx, cancel := e.role.scope(ctx)
		defer cancel()
		conn, err := e.role.connection(ctx)
		if err != nil {
			yield(nil, err)
			return
		}
		stream, err := wire.NewExecutionServiceClient(conn).ReadRun(ctx, &wire.ReadRunRequest{Namespace: e.role.namespace, RunId: id, Part: part})
		if err != nil {
			yield(nil, err)
			return
		}
		for {
			reply, err := stream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(reply.GetData(), nil) {
				return
			}
		}
	}
}

// WaitOptions controls local polling and the aggregate FULL stream budget.
// Zero values select a 100 ms poll interval and a 32 MiB budget.
type WaitOptions struct {
	PollInterval     time.Duration
	MaxSnapshotBytes int
}

// Wait observes a terminal Run. A timeout stops observation without requesting
// cancellation; terminal lifecycle state is not proof of physical process exit.
func (e *Runs) Wait(ctx context.Context, id string, options WaitOptions) (*Run, error) {
	interval, maximum := options.PollInterval, options.MaxSnapshotBytes
	if interval < 0 || maximum < 0 {
		return nil, status.Error(codes.InvalidArgument, "negative wait option")
	}
	if interval == 0 {
		interval = 100 * time.Millisecond
	}
	if maximum == 0 {
		maximum = 32 << 20
	}
	ctx, cancel := e.role.scope(ctx)
	defer cancel()
	for {
		run, err := e.Get(ctx, id)
		if status.Code(err) == codes.ResourceExhausted {
			run, err = e.readSnapshot(ctx, id, maximum)
		}
		if err != nil {
			return nil, err
		}
		switch run.State {
		case "succeeded", "failed", "canceled", "deadline_exceeded":
			return run, nil
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}
}

func (e *Runs) readSnapshot(ctx context.Context, id string, maximum int) (*Run, error) {
	var data []byte
	for chunk, err := range e.read(ctx, id, wire.RunPart_RUN_PART_FULL) {
		if err != nil {
			return nil, err
		}
		if len(chunk) > maximum-len(data) {
			return nil, status.Error(codes.ResourceExhausted, "Run snapshot exceeds wait byte limit")
		}
		data = append(data, chunk...)
	}
	var run wire.Run
	if err := proto.Unmarshal(data, &run); err != nil {
		return nil, status.Errorf(codes.Internal, "invalid Run snapshot: %v", err)
	}
	if got := run.GetId(); got != "" && got != id {
		return nil, status.Error(codes.DataLoss, "full Run snapshot has the wrong ID")
	}
	return runValue(&run)
}

// Worker binds program operations to an actual Run and active Attempt, using
// the verified owner's token supplied by the launcher or operator. It does not
// reuse the Execution role's default credential or impersonate the owner.
func (e *Execution) Worker(ownerToken, runID, attemptID string) *Worker {
	r := e.role
	r.endpoint.Token = ownerToken
	return &Worker{role: r, runID: runID, attemptID: attemptID}
}

// Worker exposes attempt-level operations for a running program.
type Worker struct {
	role             role
	runID, attemptID string
}

func (w *Worker) Checkpoint(ctx context.Context, checkpoint []byte) error {
	_, err := unary(ctx, w.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.SaveCheckpoint, &wire.SaveCheckpointRequest{Namespace: w.role.namespace, RunId: w.runID, AttemptId: w.attemptID, Checkpoint: checkpoint})
	return err
}

func (w *Worker) PrepareWait(ctx context.Context, key string) error {
	_, err := unary(ctx, w.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.PrepareWait, &wire.PrepareWaitRequest{Namespace: w.role.namespace, RunId: w.runID, AttemptId: w.attemptID, Key: key})
	return err
}

func (w *Worker) Park(ctx context.Context, key string) error {
	_, err := unary(ctx, w.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ParkAttempt, &wire.ParkAttemptRequest{Namespace: w.role.namespace, RunId: w.runID, AttemptId: w.attemptID, Key: key})
	return err
}

func taskSpecWire(s TaskSpec) *wire.TaskSpec {
	value := &wire.TaskSpec{WorkspaceId: s.WorkspaceID, Argv: s.Argv, SignalSubscriptionId: s.SignalSubscriptionID,
		RunTimeout: duration(s.RunTimeout), AttemptTimeout: duration(s.AttemptTimeout), RetryDelay: duration(s.RetryDelay), MaxFailures: s.MaxFailures}
	if s.Schedule != (Schedule{}) {
		schedule := &wire.Schedule{Kind: wire.ScheduleKind(s.Schedule.Kind), Every: duration(s.Schedule.Every), Cron: s.Schedule.Cron}
		if !s.Schedule.At.IsZero() {
			schedule.At = timestamppb.New(s.Schedule.At)
		}
		value.Schedule = schedule
	}
	if p := s.SignalPublisher; p != nil {
		value.SignalPublisher = &wire.Publisher{SubjectId: p.SubjectID, Kind: p.Kind}
	}
	return value
}

func taskValue(t *wire.Task) (*Task, error) {
	if t.GetId() == "" || t.GetSpec() == nil {
		return nil, status.Error(codes.Internal, "Execution response omitted its Task ID or spec")
	}
	s := t.GetSpec()
	policy := TaskSpec{WorkspaceID: s.GetWorkspaceId(), Argv: s.GetArgv(), SignalSubscriptionID: s.GetSignalSubscriptionId(),
		RunTimeout: s.GetRunTimeout().AsDuration(), AttemptTimeout: s.GetAttemptTimeout().AsDuration(), RetryDelay: s.GetRetryDelay().AsDuration(), MaxFailures: s.GetMaxFailures()}
	if sch := s.GetSchedule(); sch != nil {
		policy.Schedule = Schedule{Kind: ScheduleKind(sch.GetKind()), At: timestamp(sch.GetAt()), Every: sch.GetEvery().AsDuration(), Cron: sch.GetCron()}
	}
	if p := s.GetSignalPublisher(); p != nil {
		policy.SignalPublisher = &Publisher{SubjectID: p.GetSubjectId(), Kind: p.GetKind()}
	}
	return &Task{ID: t.GetId(), InitialRunID: t.GetInitialRunId(), Spec: policy}, nil
}

func runValue(r *wire.Run) (*Run, error) {
	if r.GetId() == "" {
		return nil, status.Error(codes.Internal, "Execution response omitted its Run ID")
	}
	value := runFields(r)
	return &value, nil
}

func runFields(r *wire.Run) Run {
	return Run{ID: r.GetId(), TaskID: r.GetTaskId(), State: r.GetState(), Input: r.GetInput(), Checkpoint: r.GetCheckpoint(), SignalPayload: r.GetSignalPayload(),
		WaitKey: r.GetWaitKey(), ActiveAttemptID: r.GetActiveAttemptId(), Deadline: timestamp(r.GetDeadline()), FinishedAt: timestamp(r.GetFinishedAt()), ExitCode: r.ExitCode, CommandStop: r.GetCommandStop()}
}

func runSummaryValue(r *wire.RunSummary) (*RunSummary, error) {
	if r.GetId() == "" {
		return nil, status.Error(codes.Internal, "Execution response omitted its Run ID")
	}
	value := runSummaryFields(r)
	return &value, nil
}

func runSummaryFields(r *wire.RunSummary) RunSummary {
	return RunSummary{ID: r.GetId(), TaskID: r.GetTaskId(), State: r.GetState(), CreatedAt: timestamp(r.GetCreatedAt()),
		Deadline: timestamp(r.GetDeadline()), FinishedAt: timestamp(r.GetFinishedAt()), ExitCode: r.ExitCode,
		CommandStop: r.GetCommandStop(), HasCheckpoint: r.GetHasCheckpoint(), WaitKey: r.GetWaitKey(), WaitKeyOmitted: r.GetWaitKeyOmitted()}
}
