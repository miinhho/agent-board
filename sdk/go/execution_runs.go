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
)

// Runs starts, observes and controls Runs of existing tasks.
type Runs struct{ role *role }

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
	return RunSummaryPage{Runs: runs, Parents: taskListItems(res.GetParents()), NextPageToken: res.GetNextPageToken()}, nil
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
	items := res.GetAttempts()
	attempts := make([]Attempt, len(items))
	for i, a := range items {
		attempts[i] = Attempt{ID: a.GetId(), State: a.GetState(), StartedAt: timestamp(a.GetStartedAt()), FinishedAt: timestamp(a.GetFinishedAt()), ExitCode: a.ExitCode,
			Number: a.GetNumber(), Reason: a.GetReason(), RetriedAsAttempt: a.GetRetriedAsAttempt(),
			ResumedAsAttempt: a.GetResumedAsAttempt(), RetryEligibleAt: timestamp(a.GetRetryEligibleAt())}
	}
	return attempts, nil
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
