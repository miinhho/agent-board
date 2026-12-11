package grpctransport_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestScheduleAdmissionBounds(t *testing.T) {
	const namespace = "schedule"
	ctx, client := scheduleReceiver(t, namespace)
	create := func(key string, schedule *executionv1.Schedule, timeout time.Duration) (*executionv1.CreateTaskResponse, error) {
		return client.CreateTask(ctx, &executionv1.CreateTaskRequest{Namespace: namespace, OperationId: key, Spec: &executionv1.TaskSpec{
			WorkspaceId: "workspace", Argv: []string{"program"}, Schedule: schedule, RunTimeout: durationpb.New(timeout),
		}})
	}

	t.Run("interval", func(t *testing.T) {
		at := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
		schedule := &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_RECURRING,
			At: timestamppb.New(at), Every: durationpb.New(1500 * time.Nanosecond)}
		if _, err := create("interval", schedule, time.Minute); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("1500ns interval: got %v, want InvalidArgument", err)
		}
		schedule.Every = durationpb.New(time.Microsecond)
		created, err := create("interval", schedule, time.Minute)
		check(t, err)
		stored, err := client.GetTask(ctx, &executionv1.GetTaskRequest{Namespace: namespace, TaskId: created.GetTask().GetId()})
		check(t, err)
		persisted := stored.GetTask().GetSpec().GetSchedule()
		if got := persisted.GetEvery().AsDuration(); got != time.Microsecond {
			t.Fatalf("stored interval = %v, want 1µs", got)
		}
		if got := persisted.GetAt(); got.CheckValid() != nil || !got.AsTime().Equal(at) {
			t.Fatalf("stored interval anchor = %v, want %v", got, at)
		}
	})

	t.Run("one-shot deadline", func(t *testing.T) {
		last := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
		schedule := &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_ONCE, At: timestamppb.New(last.Add(time.Microsecond))}
		if _, err := create("once", schedule, time.Microsecond); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("year 10000 anchor: got %v, want InvalidArgument", err)
		}
		schedule.At = timestamppb.New(last.Add(-time.Microsecond))
		if _, err := create("once", schedule, 2*time.Microsecond); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("year 10000 deadline: got %v, want InvalidArgument", err)
		}
		created, err := create("once", schedule, time.Microsecond)
		check(t, err)
		stored, err := client.GetRun(ctx, &executionv1.GetRunRequest{Namespace: namespace, RunId: created.GetTask().GetInitialRunId()})
		check(t, err)
		deadline := stored.GetRun().GetDeadline()
		if err := deadline.CheckValid(); err != nil || !deadline.AsTime().Equal(last) {
			t.Fatalf("stored deadline = %v (%v), want %v", deadline, err, last)
		}
	})
}

func scheduleReceiver(t *testing.T, namespace string) (context.Context, executionv1.ExecutionServiceClient) {
	t.Helper()
	ctx := wireTestContext(t)
	owner := identity.Principal{Kind: identity.User, SubjectID: "owner"}
	worker := identity.Principal{Kind: identity.Workload, SubjectID: "worker"}
	token := strings.Repeat("t", 32)
	store, err := executionstorage.OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "execution.sqlite"))
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	service, err := execution.NewService(store, execution.Config{Runner: idleExecutionRunner{}})
	check(t, err)
	server, _ := configuredWireServer(t, []auth.Credential{{Token: token, Principal: owner}}, map[string]identity.Membership{
		namespace: {Members: []identity.Principal{owner, worker}},
	})
	grpctransport.RegisterConfiguredExecution(server, service, func(actor identity.Actor) bool {
		return actor.Namespace == namespace && actor.Principal == owner
	})
	conn, _ := connectWireServer(t, server, insecure.NewCredentials())
	return rpcauth.Outgoing(ctx, token), executionv1.NewExecutionServiceClient(conn)
}

// These RPCs reserve tasks and runs without starting Execution workers.
type idleExecutionRunner struct{}

func (idleExecutionRunner) Run(context.Context, execution.AttemptInput) (execution.Outcome, error) {
	panic("task receiver started a program")
}

func (idleExecutionRunner) StopClaim(context.Context, execution.CommandStopClaim) (bool, error) {
	panic("task receiver stopped a program")
}
