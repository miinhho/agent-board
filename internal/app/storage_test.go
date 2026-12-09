package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
)

func TestSelectedDatabaseFailsClosed(t *testing.T) {
	for _, db := range []databaseSettings{
		{Driver: "unknown", DSN: "secret"}, {DSN: "secret"}, {Driver: "sqlite", DSN: "secret"},
		{Driver: "mysql"}, {Driver: "postgres"}, {Driver: "postgres", DSN: "bad%secret"},
	} {
		t.Run(db.Driver, func(t *testing.T) {
			cfg := serviceSettings{DataDir: filepath.Join(t.TempDir(), "unused"), Inbox: &inboxSettings{Database: &db},
				Credentials: []auth.Credential{{Token: strings.Repeat("u", 32), Principal: identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}}}}
			options, err := configuredOptions(Config{Role: Inbox, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, cfg)})
			mustWork(t, err)
			err = fx.New(options, fx.NopLogger).Err()
			if err == nil || !strings.Contains(err.Error(), "database") || strings.Contains(err.Error(), "secret") {
				t.Fatal("expected a redacted database configuration failure")
			}
			if _, err := os.Stat(cfg.DataDir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid database selection touched local storage: %v", err)
			}
		})
	}
}

// The gate observes ACK RPCs and optionally drops them before they reach the
// real Inbox store. Claims and all other RPCs use the normal implementation.
type ackGate struct {
	*inboxRPC
	lose      bool
	beforeAck func(context.Context)
	ack       chan *inboxv1.Lease
}

func (g *ackGate) Ack(ctx context.Context, req *inboxv1.AckRequest) (*inboxv1.AckResponse, error) {
	if g.beforeAck != nil {
		g.beforeAck(ctx)
	}
	var reply *inboxv1.AckResponse
	var err error
	if !g.lose {
		reply, err = g.inboxRPC.Ack(ctx, req)
		if err != nil {
			return nil, err
		}
	}
	select {
	case g.ack <- req.GetLease():
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if g.lose {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return reply, nil
}

func serveAckGate(t *testing.T, cfg serviceSettings, svc *inbox.Service, lose bool, beforeAck func(context.Context)) (string, <-chan *inboxv1.Lease) {
	t.Helper()
	creds, err := auth.NewCredentials(cfg.Credentials)
	mustWork(t, err)
	server, err := configuredGRPC("127.0.0.1:0", tlsFiles{}, creds)
	mustWork(t, err)
	gate := &ackGate{inboxRPC: &inboxRPC{svc: svc}, lose: lose, beforeAck: beforeAck, ack: make(chan *inboxv1.Lease, 1)}
	inboxv1.RegisterInboxServiceServer(server, gate)
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	mustWork(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String(), gate.ack
}

type databaseClients struct {
	inbox     inboxv1.InboxServiceClient
	execution executionv1.ExecutionServiceClient
	gateway   gatewayv1.GatewayServiceClient
	workspace workspacev1.WorkspaceServiceClient
	acks      <-chan *inboxv1.Lease
}

func startDatabaseClients(t *testing.T, cfg serviceSettings, loseAck bool, beforeAck func(context.Context)) databaseClients {
	t.Helper()
	cfg.DataDir = filepath.Join(t.TempDir(), "not-used")
	var svc *inbox.Service
	i := inboxv1.NewInboxServiceClient(testConnection(t, startRole(t, Inbox, cfg, fx.Populate(&svc))))
	address, acks := serveAckGate(t, cfg, svc, loseAck, beforeAck)
	cfg.Execution.InboxAddress = address
	conn := testConnection(t, startRole(t, "gateway,workspace,execution", cfg))
	if _, err := os.Stat(cfg.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("server-only deployment touched local storage: %v", err)
	}
	return databaseClients{i, executionv1.NewExecutionServiceClient(conn), gatewayv1.NewGatewayServiceClient(conn), workspacev1.NewWorkspaceServiceClient(conn), acks}
}

func (c databaseClients) awaitAck(t *testing.T, ctx context.Context) *inboxv1.Lease {
	t.Helper()
	select {
	case lease := <-c.acks:
		return lease
	case <-ctx.Done():
		t.Fatal("Execution did not ACK the delivery")
		return nil
	}
}

func (c databaseClients) committedRun(t *testing.T, ctx context.Context, task, input string) *executionv1.Run {
	t.Helper()
	runs, err := c.execution.ListRuns(ctx, &executionv1.ListRunsRequest{TaskId: task})
	mustWork(t, err)
	if len(runs.GetRuns()) != 1 || string(runs.GetRuns()[0].GetInput()) != input {
		t.Fatalf("ACK without exactly one committed event Run: %v", runs)
	}
	return runs.GetRuns()[0]
}

func TestServerDatabaseRestartAfterLostAck(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) { testDatabaseRestart(t, driver) })
	}
}

type databaseWorkflow struct {
	settings      serviceSettings
	owner, worker auth.Credential
}

func newDatabaseWorkflow(t *testing.T, driver, providerURL, lease string) databaseWorkflow {
	t.Helper()
	newDB := func() *databaseSettings { return &databaseSettings{Driver: driver, DSN: dbtest.DSN(t, driver)} }
	owner := identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "consumer"}}
	f := databaseWorkflow{
		owner:  auth.Credential{Token: strings.Repeat("o", 32), Principal: owner},
		worker: auth.Credential{Token: strings.Repeat("w", 32), Principal: worker},
	}
	f.settings = serviceSettings{
		Credentials: []auth.Credential{f.owner, f.worker},
		Gateway:     &gatewaySettings{Database: newDB(), Operators: []identity.Actor{owner}},
		Workspace:   &workspaceSettings{Database: newDB(), URL: providerURL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Inbox:       &inboxSettings{Database: newDB(), LeaseDuration: lease},
		Execution: &executionSettings{Database: newDB(), Workloads: map[string]map[string]workload{
			owner.Namespace: {owner.SubjectID: {SubjectID: worker.SubjectID, Token: f.worker.Token}},
		}},
	}
	return f
}

func testDatabaseRestart(t *testing.T, driver string) {
	commands := make(chan workflowCommand, 4)
	provider := splitTLSProvider(t, commands)
	t.Cleanup(provider.Close)
	f := newDatabaseWorkflow(t, driver, provider.URL, "350ms")
	owner := f.owner.Principal
	const topic = "events"
	const payload = `{ "approved" : true }`
	var taskID, runID, workspaceID string
	var firstLease *inboxv1.Lease
	if !t.Run("lose-ack", func(t *testing.T) {
		c := startDatabaseClients(t, f.settings, true, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user, consumer := outgoingCredential(ctx, f.owner.Token), outgoingCredential(ctx, f.worker.Token)
		_, err := c.gateway.PutUpstream(user, &gatewayv1.PutUpstreamRequest{Upstream: &gatewayv1.Upstream{Id: "provider", Endpoint: provider.URL, Protocol: gatewayv1.Protocol_PROTOCOL_MCP}})
		mustWork(t, err)
		space, err := c.workspace.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{OperationId: "create"})
		mustWork(t, err)
		workspaceID = space.GetWorkspace().GetId()
		_, err = c.inbox.Subscribe(consumer, &inboxv1.SubscribeRequest{Topic: topic, SubscriptionId: topic})
		mustWork(t, err)
		task, err := c.execution.CreateTask(user, &executionv1.CreateTaskRequest{OperationId: "task", Spec: &executionv1.TaskSpec{
			WorkspaceId: workspaceID, Argv: []string{"program"}, MaxFailures: 1,
			Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_EVENT},
			SignalSubscriptionId: topic, SignalPublisher: &executionv1.Publisher{SubjectId: owner.SubjectID, Kind: string(owner.Kind)},
		}})
		mustWork(t, err)
		taskID = task.GetTask().GetId()
		_, err = c.inbox.Publish(user, &inboxv1.PublishRequest{Topic: topic, MessageId: "event", Payload: []byte(`{"payload":` + payload + `}`)})
		mustWork(t, err)
		firstLease = c.awaitAck(t, ctx)
		runID = c.committedRun(t, user, taskID, payload).GetId()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			run, err := c.execution.GetRun(user, &executionv1.GetRunRequest{RunId: runID})
			mustWork(t, err)
			if run.GetRun().GetState() == "succeeded" {
				return
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("event Run did not finish: %v", run)
			}
		}
	}) {
		return
	}
	t.Run("restart", func(t *testing.T) {
		c := startDatabaseClients(t, f.settings, false, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user := outgoingCredential(ctx, f.owner.Token)
		lease := c.awaitAck(t, ctx)
		if firstLease.GetDeliveryId() != lease.GetDeliveryId() || firstLease.GetToken() == lease.GetToken() {
			t.Fatal("restart did not settle the original delivery under a new lease")
		}
		run := c.committedRun(t, user, taskID, payload)
		attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{RunId: runID})
		mustWork(t, err)
		if run.GetId() != runID || run.GetState() != "succeeded" || len(attempts.GetAttempts()) != 1 {
			t.Fatalf("redelivery repeated the event: %v, %v", run, attempts)
		}
		upstreams, err := c.gateway.ListUpstreams(user, &gatewayv1.ListUpstreamsRequest{})
		mustWork(t, err)
		if len(upstreams.GetUpstreams()) != 1 || upstreams.GetUpstreams()[0].GetEndpoint() != provider.URL {
			t.Fatal("Gateway lost its registration")
		}
		_, err = c.workspace.RunCommand(user, &workspacev1.RunCommandRequest{WorkspaceId: workspaceID, Argv: []string{"after-restart"}})
		mustWork(t, err)
		for _, argv := range [][]string{{"program"}, {"after-restart"}} {
			if cmd := awaitCommand(t, ctx, commands); !slices.Equal(cmd.Argv, argv) {
				t.Fatalf("provider saw %q, want %q", cmd.Argv, argv)
			}
		}
	})
}

func TestServerDatabaseWaitpointAcrossRestart(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) { testDatabaseWaitpoint(t, driver) })
	}
}

func testDatabaseWaitpoint(t *testing.T, driver string) {
	const topic, key, message = "waitpoint", "wake", "correlated-signal"
	const checkpoint, payload = "checkpoint\x00\xff\\", `{ "approved" : true }`
	commands := make(chan workflowCommand, 4)
	release := make(chan struct{})
	var providerCalls atomic.Int64
	provider := workflowProvider(t, commands, release, &providerCalls)
	t.Cleanup(provider.Close)
	f := newDatabaseWorkflow(t, driver, provider.URL, "2s")
	var taskID, runID, attemptID, resumed string
	var firstLease *inboxv1.Lease
	receipt := signalReceipt{waitKey: key, messageID: message, payload: payload}
	checkParked := func(t *testing.T, c databaseClients, user context.Context) {
		t.Helper()
		got, err := c.execution.GetRun(user, &executionv1.GetRunRequest{RunId: runID})
		mustWork(t, err)
		run := got.GetRun()
		if run.GetId() != runID || run.GetState() != "waiting" || run.GetWaitKey() != key ||
			string(run.GetCheckpoint()) != checkpoint || len(run.GetSignalPayload()) != 0 {
			t.Fatalf("Run did not retain its parked checkpoint: %v", run)
		}
		attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{RunId: runID})
		mustWork(t, err)
		if a := attempts.GetAttempts(); len(a) != 1 || a[0].GetId() != attemptID || a[0].GetState() != "waiting" {
			t.Fatalf("want exactly the original parked Attempt: %v", attempts)
		}
	}
	if !t.Run("park", func(t *testing.T) {
		c := startDatabaseClients(t, f.settings, false, nil)
		defer close(release)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user, consumer := outgoingCredential(ctx, f.owner.Token), outgoingCredential(ctx, f.worker.Token)
		_, err := c.inbox.Subscribe(consumer, &inboxv1.SubscribeRequest{Topic: topic, SubscriptionId: topic})
		mustWork(t, err)
		space, err := c.workspace.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{OperationId: "create"})
		mustWork(t, err)
		task, err := c.execution.CreateTask(user, &executionv1.CreateTaskRequest{OperationId: "task", Spec: &executionv1.TaskSpec{
			WorkspaceId: space.GetWorkspace().GetId(), Argv: []string{"program"},
			Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
			SignalSubscriptionId: topic, SignalPublisher: &executionv1.Publisher{SubjectId: f.owner.Principal.SubjectID, Kind: string(f.owner.Principal.Kind)},
		}})
		mustWork(t, err)
		taskID = task.GetTask().GetId()
		start, err := c.execution.StartRun(user, &executionv1.StartRunRequest{TaskId: taskID, OperationId: "run"})
		mustWork(t, err)
		runID = start.GetRun().GetId()
		command := awaitCommand(t, ctx, commands)
		attemptID = command.Env["AGENT_BOARD_ATTEMPT_ID"]
		if command.Env["AGENT_BOARD_RUN_ID"] != runID || attemptID == "" {
			t.Fatalf("unexpected initial Workspace command: %+v", command)
		}
		_, err = c.execution.PrepareWait(user, &executionv1.PrepareWaitRequest{RunId: runID, AttemptId: attemptID, Key: key})
		mustWork(t, err)
		_, err = c.execution.SaveCheckpoint(user, &executionv1.SaveCheckpointRequest{RunId: runID, AttemptId: attemptID, Checkpoint: []byte(checkpoint)})
		mustWork(t, err)
		_, err = c.execution.ParkAttempt(user, &executionv1.ParkAttemptRequest{RunId: runID, AttemptId: attemptID, Key: key})
		mustWork(t, err)
		checkParked(t, c, user)
	}) {
		return
	}
	receipt.taskID, receipt.runID = taskID, runID
	if !t.Run("restart", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		execDB := openWorkflowDatabase(t, ctx, f.settings.Execution.Database)
		inboxDB := openWorkflowDatabase(t, ctx, f.settings.Inbox.Database)
		observed := make(chan error, 1)
		ackEntered := make(chan struct{}, 1)
		c := startDatabaseClients(t, f.settings, true, func(ackCtx context.Context) {
			select {
			case ackEntered <- struct{}{}:
			default:
			}
			err := receipt.checkWake(ackCtx, execDB, driver, checkpoint)
			select {
			case observed <- err:
			default:
			}
		})
		user := outgoingCredential(ctx, f.owner.Token)
		checkParked(t, c, user)

		lock, blocked := receipt.holdInsert(t, ctx, execDB, driver)
		_, err := c.inbox.Publish(user, &inboxv1.PublishRequest{Topic: topic, MessageId: message,
			Payload: fmt.Appendf(nil, `{"run_id":%q,"wait_key":%q,"payload":%s}`, runID, key, payload)})
		mustWork(t, err)
		awaitReceiptBlocked(t, ctx, blocked, ackEntered)
		snapshot, err := receipt.snapshot(ctx, execDB, driver)
		mustWork(t, err)
		if snapshot.receiptRunID.Valid || snapshot.state != "waiting" || snapshot.waitKey != key ||
			string(snapshot.checkpoint) != checkpoint || len(snapshot.signal) != 0 {
			t.Fatalf("receipt or wake became visible while INSERT was blocked: %+v", snapshot)
		}
		select {
		case <-ackEntered:
			t.Fatal("ACK arrived while the receipt write was blocked")
		default:
		}
		mustWork(t, lock.Rollback())

		select {
		case err := <-observed:
			if err != nil {
				t.Fatalf("ACK arrived without the committed receipt and Run wake: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("no ACK arrived after releasing the receipt write")
		}
		firstLease = c.awaitAck(t, ctx)
		checkDatabaseDelivery(t, ctx, inboxDB, driver, firstLease.GetDeliveryId(), topic, message, "pending")
		command := awaitCommand(t, ctx, commands)
		resumed = command.Env["AGENT_BOARD_ATTEMPT_ID"]
		if command.Env["AGENT_BOARD_RUN_ID"] != runID || resumed == "" || resumed == attemptID || !slices.Equal(command.Argv, []string{"program"}) {
			t.Fatalf("unexpected resumed Workspace command: %+v", command)
		}
		awaitResumedRun(t, user, c, receipt, checkpoint, attemptID, resumed)
	}) {
		return
	}
	t.Run("redelivery", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		inboxDB := openWorkflowDatabase(t, ctx, f.settings.Inbox.Database)
		c := startDatabaseClients(t, f.settings, false, nil)
		user := outgoingCredential(ctx, f.owner.Token)
		lease := c.awaitAck(t, ctx)
		if firstLease.GetDeliveryId() != lease.GetDeliveryId() || firstLease.GetToken() == lease.GetToken() {
			t.Fatal("restart did not acknowledge the original wake under a fresh lease")
		}
		checkDatabaseDelivery(t, ctx, inboxDB, driver, lease.GetDeliveryId(), topic, message, "acked")
		awaitResumedRun(t, user, c, receipt, checkpoint, attemptID, resumed)
	})
}
