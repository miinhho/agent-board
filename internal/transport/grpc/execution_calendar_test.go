package grpctransport_test

import (
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCalendarSchedulePublicContract(t *testing.T) {
	const namespace = "calendar"
	ctx, client := scheduleReceiver(t, namespace)
	create := func(key string, schedule *executionv1.Schedule) (*executionv1.CreateTaskResponse, error) {
		return client.CreateTask(ctx, &executionv1.CreateTaskRequest{Namespace: namespace, OperationId: key, Spec: &executionv1.TaskSpec{
			WorkspaceId: "workspace", Argv: []string{"program"}, Schedule: schedule,
		}})
	}
	const recurring = executionv1.ScheduleKind_SCHEDULE_KIND_RECURRING
	for _, tc := range []struct {
		name     string
		schedule *executionv1.Schedule
	}{
		{"timezone prefix", &executionv1.Schedule{Kind: recurring, Cron: "TZ=UTC 0 0 * * *"}},
		{"seconds field", &executionv1.Schedule{Kind: recurring, Cron: "0 0 0 * * *"}},
		{"descriptor", &executionv1.Schedule{Kind: recurring, Cron: "@daily"}},
		{"white space", &executionv1.Schedule{Kind: recurring, Cron: " \t "}},
		{"impossible date", &executionv1.Schedule{Kind: recurring, Cron: "0 0 31 2 *"}},
		{"wildcard range", &executionv1.Schedule{Kind: recurring, Cron: "*-typo 0 * * *"}},
		{"question wildcard range", &executionv1.Schedule{Kind: recurring, Cron: "0 0 ?-typo * *"}},
		{"empty list member", &executionv1.Schedule{Kind: recurring, Cron: "0,,15 0 * * *"}},
		{"anchor with cron", &executionv1.Schedule{Kind: recurring, At: timestamppb.Now(), Cron: "0 0 * * *"}},
		{"interval with cron", &executionv1.Schedule{Kind: recurring, Every: durationpb.New(time.Minute), Cron: "0 0 * * *"}},
		{"present zero interval with cron", &executionv1.Schedule{Kind: recurring, Every: durationpb.New(0), Cron: "0 0 * * *"}},
		{"wrong kind", &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL, Cron: "0 0 * * *"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := create(tc.name, tc.schedule); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("CreateTask returned %v; want InvalidArgument", err)
			}
		})
	}
	created, err := create("calendar-task", &executionv1.Schedule{Kind: recurring, Cron: " 0\t0 29 2 * "})
	check(t, err)
	got, err := client.GetTask(ctx, &executionv1.GetTaskRequest{Namespace: namespace, TaskId: created.GetTask().GetId()})
	check(t, err)
	for _, task := range []*executionv1.Task{created.GetTask(), got.GetTask()} {
		schedule := task.GetSpec().GetSchedule()
		if schedule.GetKind() != recurring || schedule.GetCron() != "0 0 29 2 *" ||
			schedule.GetAt() != nil || schedule.GetEvery() != nil || task.GetInitialRunId() != "" {
			t.Fatalf("expected only a calendar schedule: %v", task)
		}
	}
	interval := &executionv1.Schedule{Kind: recurring, At: timestamppb.New(time.Now().Add(time.Hour)), Every: durationpb.New(time.Minute)}
	created, err = create("interval-task", interval)
	check(t, err)
	got, err = client.GetTask(ctx, &executionv1.GetTaskRequest{Namespace: namespace, TaskId: created.GetTask().GetId()})
	check(t, err)
	for _, task := range []*executionv1.Task{created.GetTask(), got.GetTask()} {
		schedule := task.GetSpec().GetSchedule()
		if schedule.GetCron() != "" || schedule.GetEvery().AsDuration() != time.Minute {
			t.Fatalf("expected configured interval: %v", task)
		}
	}
}
