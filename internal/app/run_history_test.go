package app

import (
	"bytes"
	"context"
	"fmt"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRunHistoryDefaultSDKAcrossRestart(t *testing.T) {
	owner := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	stranger := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "other", Kind: identity.User}}
	ownerToken, workerToken, otherToken := strings.Repeat("u", 32), strings.Repeat("w", 32), strings.Repeat("s", 32)
	commands := make(chan workflowCommand, 8)
	release := make(chan struct{})
	provider := workflowProvider(t, commands, release, new(atomic.Int64))
	defer provider.Close()
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Gateway: &gatewaySettings{}, Inbox: &inboxSettings{},
		Workspace: &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Execution: &executionSettings{},
	}, []fixtureCredential{{Token: ownerToken, Principal: owner}, {Token: workerToken, Principal: worker}, {Token: otherToken, Principal: stranger}})
	fixtureExecutionWorkload(&cfg, owner, workload{SubjectID: worker.SubjectID, Token: workerToken})
	second := owner
	second.Namespace = "another"
	fixtureMember(&cfg, second)
	connect := func(t *testing.T) *grpc.ClientConn {
		t.Helper()
		server := startRole(t, All, cfg)
		conn, err := grpc.NewClient(server.listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return conn
	}
	input := bytes.Repeat([]byte("input"), (2<<20)/5+1)
	checkpoint := bytes.Repeat([]byte("checkpoint"), (2<<20)/10+1)
	signal := []byte(`{"approved":true}`)
	var taskID, cursor string
	var ids []string
	if !t.Run("write", func(t *testing.T) {
		conn := connect(t)
		defer close(release)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		user := rpcauth.Outgoing(ctx, ownerToken)
		exec := executionv1.NewExecutionServiceClient(conn)
		inbox := inboxv1.NewInboxServiceClient(conn)
		_, err := inbox.Subscribe(rpcauth.Outgoing(ctx, workerToken), &inboxv1.SubscribeRequest{Namespace: owner.Namespace, Topic: "wake", SubscriptionId: "sub"})
		mustWork(t, err)
		ws, err := workspacev1.NewWorkspaceServiceClient(conn).CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "workspace"})
		mustWork(t, err)
		task, err := exec.CreateTask(user, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: "task", Spec: &executionv1.TaskSpec{
			WorkspaceId: ws.GetWorkspace().GetId(), Argv: []string{"program"}, Schedule: &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
			SignalSubscriptionId: "sub", SignalPublisher: &executionv1.Publisher{SubjectId: owner.SubjectID, Kind: string(identity.User)},
		}})
		mustWork(t, err)
		taskID = task.GetTask().GetId()
		start := func(key string) string {
			run, err := exec.StartRun(user, &executionv1.StartRunRequest{Namespace: owner.Namespace, TaskId: taskID, OperationId: key, Input: input})
			mustWork(t, err)
			return run.GetRun().GetId()
		}
		first := start("first")
		cmd := awaitCommand(t, ctx, commands)
		attempt := cmd.Env["AGENT_BOARD_ATTEMPT_ID"]
		// The legacy unary list still includes the payload when it fits.
		legacy, err := exec.ListRuns(user, &executionv1.ListRunsRequest{Namespace: owner.Namespace, TaskId: taskID})
		mustWork(t, err)
		if len(legacy.Runs) != 1 || !bytes.Equal(legacy.Runs[0].Input, input) {
			t.Fatal("legacy list dropped run data")
		}
		ids = []string{first, start("second"), start("third")}
		_, err = exec.ListRuns(user, &executionv1.ListRunsRequest{Namespace: owner.Namespace, TaskId: taskID})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("oversize unary history: %v", err)
		}
		_, err = exec.SaveCheckpoint(user, &executionv1.SaveCheckpointRequest{Namespace: owner.Namespace, RunId: first, AttemptId: attempt, Checkpoint: checkpoint})
		mustWork(t, err)
		_, err = exec.PrepareWait(user, &executionv1.PrepareWaitRequest{Namespace: owner.Namespace, RunId: first, AttemptId: attempt, Key: "key"})
		mustWork(t, err)
		_, err = exec.ParkAttempt(user, &executionv1.ParkAttemptRequest{Namespace: owner.Namespace, RunId: first, AttemptId: attempt, Key: "key"})
		mustWork(t, err)
		_, err = inbox.Publish(user, &inboxv1.PublishRequest{Namespace: owner.Namespace, Topic: "wake", MessageId: "wake", Payload: fmt.Appendf(nil, `{"run_id":%q,"wait_key":"key","payload":%s}`, first, signal)})
		mustWork(t, err)
		for {
			if next := awaitCommand(t, ctx, commands); next.Env["AGENT_BOARD_RUN_ID"] == first && next.Env["AGENT_BOARD_ATTEMPT_ID"] != attempt {
				break
			}
		}
		page, err := exec.ListRunIds(user, &executionv1.ListRunIdsRequest{Namespace: owner.Namespace, TaskId: taskID, PageSize: 1})
		mustWork(t, err)
		if !slices.Equal(page.RunIds, ids[:1]) || page.NextAfterRunId == "" {
			t.Fatalf("first history page: %v", page)
		}
		cursor = page.NextAfterRunId
	}) {
		return
	}
	t.Run("reopen", func(t *testing.T) {
		conn := connect(t)
		exec := executionv1.NewExecutionServiceClient(conn)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		user := rpcauth.Outgoing(ctx, ownerToken)
		watchCtx, stopWatch := context.WithCancel(ctx)
		defer stopWatch()
		watch, err := healthpb.NewHealthClient(conn).Watch(watchCtx, &healthpb.HealthCheckRequest{})
		mustWork(t, err)
		ready, err := watch.Recv()
		mustWork(t, err)
		if ready.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("public health watch: %v", ready)
		}
		stopWatch()

		// Don't send a request: the transport must reject unauthorized streams
		// before the generated handler even tries to receive its input.
		for _, denied := range []context.Context{ctx, rpcauth.Outgoing(ctx, strings.Repeat("x", 32))} {
			stream, err := conn.NewStream(denied, &grpc.StreamDesc{ServerStreams: true}, executionv1.ExecutionService_ReadRun_FullMethodName)
			mustWork(t, err)
			if err := stream.RecvMsg(new(executionv1.ReadRunResponse)); status.Code(err) != codes.Unauthenticated {
				t.Fatalf("unauthenticated stream: %v", err)
			}
		}
		for _, scope := range []struct {
			name string
			want codes.Code
		}{{"", codes.InvalidArgument}, {"unknown", codes.PermissionDenied}, {second.Namespace, codes.NotFound}} {
			stream, err := exec.ReadRun(user, &executionv1.ReadRunRequest{Namespace: scope.name, RunId: ids[0], Part: executionv1.RunPart_RUN_PART_INPUT})
			mustWork(t, err)
			if _, err := stream.Recv(); status.Code(err) != scope.want {
				t.Fatalf("read existing run with namespace %q: got %v, want %v", scope.name, err, scope.want)
			}
		}
		page, err := exec.ListRunIds(user, &executionv1.ListRunIdsRequest{Namespace: owner.Namespace, TaskId: taskID, PageSize: 2, AfterRunId: cursor})
		mustWork(t, err)
		if !slices.Equal(page.RunIds, ids[1:]) || page.NextAfterRunId != "" {
			t.Fatalf("final history page: %v", page)
		}
		_, err = exec.GetRun(user, &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: ids[0]})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("oversize unary run: %v", err)
		}
		tasks, err := exec.ListTasks(user, &executionv1.ListTasksRequest{Namespace: owner.Namespace, PageSize: 1})
		mustWork(t, err)
		if len(tasks.Tasks) != 1 || tasks.Tasks[0].Id != taskID || tasks.Tasks[0].Executable != "program" || tasks.NextPageToken != "" {
			t.Fatalf("unexpected Task discovery: %v", tasks)
		}
		matched, err := exec.SearchTasks(user, &executionv1.SearchTasksRequest{Namespace: owner.Namespace, ExecutableQuery: " RoGR "})
		mustWork(t, err)
		if len(matched.Tasks) != 1 || matched.Tasks[0].Id != taskID {
			t.Fatalf("executable search lost the scoped Task: %v", matched)
		}
		_, err = exec.SearchTasks(user, &executionv1.SearchTasksRequest{ExecutableQuery: "program"})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("search without a namespace: %v", err)
		}
		summaries, err := exec.ListRunSummaries(user, &executionv1.ListRunSummariesRequest{Namespace: owner.Namespace, PageSize: 3})
		mustWork(t, err)
		if len(summaries.Runs) != 3 || summaries.NextPageToken != "" ||
			len(summaries.Parents) != 1 || summaries.Parents[0].Id != taskID || summaries.Parents[0].Executable != "program" {
			t.Fatalf("unexpected Run discovery: %v", summaries)
		}
		replay, err := exec.StartRun(user, &executionv1.StartRunRequest{
			Namespace: owner.Namespace, TaskId: taskID, OperationId: "first", Input: input, SummaryOnly: true,
		})
		mustWork(t, err)
		if replay.Run != nil || replay.GetSummary().GetId() != ids[0] || !replay.GetSummary().GetHasCheckpoint() {
			t.Fatalf("compact replay lost its original Run: %v", replay)
		}
		for _, id := range ids {
			var run executionv1.Run
			mustWork(t, proto.Unmarshal(readRunBytes(t, user, exec, owner.Namespace, id, executionv1.RunPart_RUN_PART_FULL), &run))
			if run.Id != id || run.TaskId != taskID || run.Deadline == nil || !bytes.Equal(run.Input, input) {
				t.Fatalf("stream lost state for run %s", id)
			}
			if id == ids[0] && (!bytes.Equal(run.Checkpoint, checkpoint) || !bytes.Equal(run.SignalPayload, signal)) {
				t.Fatal("stream lost checkpoint or signal")
			}
		}
		for part, want := range map[executionv1.RunPart][]byte{
			executionv1.RunPart_RUN_PART_INPUT: input, executionv1.RunPart_RUN_PART_CHECKPOINT: checkpoint, executionv1.RunPart_RUN_PART_SIGNAL_PAYLOAD: signal,
		} {
			if got := readRunBytes(t, user, exec, owner.Namespace, ids[0], part); !bytes.Equal(got, want) {
				t.Errorf("incorrect %s bytes", part)
			}
		}
		if got := readRunBytes(t, user, exec, owner.Namespace, ids[1], executionv1.RunPart_RUN_PART_CHECKPOINT); len(got) != 0 {
			t.Error("nonempty checkpoint on untouched run")
		}
		for _, invalid := range []*executionv1.ListRunIdsRequest{
			{Namespace: owner.Namespace, TaskId: taskID, AfterRunId: "unknown"}, {Namespace: owner.Namespace, TaskId: taskID, PageSize: -1}, {Namespace: owner.Namespace, TaskId: taskID, PageSize: 1001},
		} {
			if _, err := exec.ListRunIds(user, invalid); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("invalid page %v: %v", invalid, err)
			}
		}
		other := rpcauth.Outgoing(ctx, otherToken)
		_, err = exec.ListRunIds(other, &executionv1.ListRunIdsRequest{Namespace: owner.Namespace, TaskId: taskID})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("another owner's history: %v", err)
		}
		_, err = exec.GetRunSummary(other, &executionv1.GetRunSummaryRequest{Namespace: owner.Namespace, RunId: ids[0]})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("another owner's Run summary: %v", err)
		}
		stream, err := exec.ReadRun(other, &executionv1.ReadRunRequest{Namespace: owner.Namespace, RunId: ids[0], Part: executionv1.RunPart_RUN_PART_INPUT})
		mustWork(t, err)
		if _, err := stream.Recv(); status.Code(err) != codes.NotFound {
			t.Fatalf("another owner's input: %v", err)
		}
		canceled, err := exec.CancelRun(user, &executionv1.CancelRunRequest{Namespace: owner.Namespace, RunId: ids[0], SummaryOnly: true})
		mustWork(t, err)
		view, err := exec.GetRunSummary(user, &executionv1.GetRunSummaryRequest{Namespace: owner.Namespace, RunId: ids[0]})
		mustWork(t, err)
		if got, observed := canceled.GetSummary(), view.GetSummary(); canceled.Run != nil ||
			got.GetId() != ids[0] || got.GetState() != observed.GetState() || !observed.GetHasCheckpoint() {
			t.Fatalf("compact cancel and observed Run disagree: %v, %v", canceled, view)
		}
	})
}

func readRunBytes(t *testing.T, ctx context.Context, client executionv1.ExecutionServiceClient, namespace, id string, part executionv1.RunPart) []byte {
	t.Helper()
	stream, err := client.ReadRun(ctx, &executionv1.ReadRunRequest{Namespace: namespace, RunId: id, Part: part})
	mustWork(t, err)
	var data bytes.Buffer
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			return data.Bytes()
		}
		mustWork(t, err)
		data.Write(chunk.Data)
	}
}
