package agentboard

import (
	"context"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Tasks defines and retrieves tasks and their policies.
type Tasks struct{ role *role }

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
	return TaskPage{Tasks: taskListItems(res.GetTasks()), NextPageToken: res.GetNextPageToken()}, nil
}

// Search matches the executable and exact Workspace within the selected namespace.
// Pass the token with the same filters, even when the batch contains no Tasks.
func (e *Tasks) Search(ctx context.Context, workspaceID, executableQuery, pageToken string, pageSize int32) (TaskPage, error) {
	res, err := unary(ctx, *e.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.SearchTasks, &wire.SearchTasksRequest{Namespace: e.role.namespace, WorkspaceId: workspaceID, ExecutableQuery: executableQuery, PageToken: pageToken, PageSize: pageSize})
	if err != nil {
		return TaskPage{}, err
	}
	return TaskPage{Tasks: taskListItems(res.GetTasks()), NextPageToken: res.GetNextPageToken()}, nil
}

func taskListItems(items []*wire.TaskListItem) []TaskListItem {
	out := make([]TaskListItem, len(items))
	for i, t := range items {
		out[i] = TaskListItem{ID: t.GetId(), WorkspaceID: t.GetWorkspaceId(), Executable: t.GetExecutable(),
			ScheduleKind: ScheduleKind(t.GetScheduleKind()), CreatedAt: timestamp(t.GetCreatedAt()), WorkspaceIDOmitted: t.GetWorkspaceIdOmitted()}
	}
	return out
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
