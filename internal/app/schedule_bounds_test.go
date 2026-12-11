package app

import (
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"strings"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestScheduleAdmissionBounds(t *testing.T) {
	owner := identity.Actor{Namespace: "schedule", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	token := strings.Repeat("t", 32)
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Gateway: &gatewaySettings{}, Inbox: &inboxSettings{}, Execution: &executionSettings{},
		Workspace: &workspaceSettings{URL: "http://127.0.0.1:1", AllowLoopbackHTTP: true, DefaultImage: "test:image"},
	}, []fixtureCredential{{Token: token, Principal: owner}})
	fixtureExecutionWorkload(&cfg, owner, workload{SubjectID: "worker"})
	server := startRole(t, All, cfg)
	ctx := rpcauth.Outgoing(t.Context(), token)
	client := executionv1.NewExecutionServiceClient(testConnection(t, server))
	create := func(key string, schedule *executionv1.Schedule, timeout time.Duration) (*executionv1.CreateTaskResponse, error) {
		return client.CreateTask(ctx, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: key, Spec: &executionv1.TaskSpec{
			WorkspaceId: "workspace", Argv: []string{"program"}, Schedule: schedule, RunTimeout: durationpb.New(timeout),
		}})
	}

	t.Run("interval", func(t *testing.T) {
		schedule := &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_RECURRING,
			At: timestamppb.New(time.Now().Add(time.Hour)), Every: durationpb.New(1500 * time.Nanosecond)}
		if _, err := create("interval", schedule, time.Minute); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("1500ns interval: got %v, want InvalidArgument", err)
		}
		schedule.Every = durationpb.New(time.Microsecond)
		created, err := create("interval", schedule, time.Minute)
		mustWork(t, err)
		stored, err := client.GetTask(ctx, &executionv1.GetTaskRequest{Namespace: owner.Namespace, TaskId: created.GetTask().GetId()})
		mustWork(t, err)
		if got := stored.GetTask().GetSpec().GetSchedule().GetEvery().AsDuration(); got != time.Microsecond {
			t.Fatalf("stored interval = %v, want 1µs", got)
		}
	})

	t.Run("one-shot deadline", func(t *testing.T) {
		last := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
		schedule := &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_ONCE, At: timestamppb.New(last.Add(-time.Microsecond))}
		if _, err := create("once", schedule, 2*time.Microsecond); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("year 10000 deadline: got %v, want InvalidArgument", err)
		}
		created, err := create("once", schedule, time.Microsecond)
		mustWork(t, err)
		stored, err := client.GetRun(ctx, &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: created.GetTask().GetInitialRunId()})
		mustWork(t, err)
		deadline := stored.GetRun().GetDeadline()
		if err := deadline.CheckValid(); err != nil || !deadline.AsTime().Equal(last) {
			t.Fatalf("stored deadline = %v (%v), want %v", deadline, err, last)
		}
	})
}
