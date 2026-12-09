package app

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
				Credentials: []auth.Credential{{Token: strings.Repeat("u", 32), Principal: identity.Principal{Kind: identity.User, TenantID: "tenant", SubjectID: "user"}}}}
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

// The only fault is a lost ACK before Inbox receives it. The normal Claim,
// settlement and publisher checks all run against Inbox's actual store.
type ackGate struct {
	*inboxRPC
	lose bool
	ack  chan *inboxv1.Lease
}

func (g *ackGate) Ack(ctx context.Context, req *inboxv1.AckRequest) (*inboxv1.AckResponse, error) {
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

func serveAckGate(t *testing.T, cfg serviceSettings, svc *inbox.Service, lose bool) (string, <-chan *inboxv1.Lease) {
	t.Helper()
	creds, err := auth.NewCredentials(cfg.Credentials)
	mustWork(t, err)
	server, err := configuredGRPC("127.0.0.1:0", tlsFiles{}, creds)
	mustWork(t, err)
	gate := &ackGate{inboxRPC: &inboxRPC{svc: svc}, lose: lose, ack: make(chan *inboxv1.Lease, 1)}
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

func startDatabaseClients(t *testing.T, cfg serviceSettings, loseAck bool) databaseClients {
	t.Helper()
	cfg.DataDir = filepath.Join(t.TempDir(), "not-used")
	var svc *inbox.Service
	i := inboxv1.NewInboxServiceClient(testConnection(t, startRole(t, Inbox, cfg, fx.Populate(&svc))))
	address, acks := serveAckGate(t, cfg, svc, loseAck)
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
		t.Fatal("Execution did not ACK the event")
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

func testDatabaseRestart(t *testing.T, driver string) {
	newDB := func() *databaseSettings { return &databaseSettings{Driver: driver, DSN: dbtest.DSN(t, driver)} }
	owner := identity.Principal{Kind: identity.User, TenantID: "tenant", SubjectID: "owner"}
	worker := identity.Principal{Kind: identity.Workload, TenantID: owner.TenantID, SubjectID: "consumer"}
	ownerToken, workerToken := strings.Repeat("o", 32), strings.Repeat("w", 32)
	commands := make(chan workflowCommand, 4)
	provider := splitTLSProvider(t, commands)
	t.Cleanup(provider.Close)
	cfg := serviceSettings{
		Credentials: []auth.Credential{{Token: ownerToken, Principal: owner}, {Token: workerToken, Principal: worker}},
		Gateway:     &gatewaySettings{Database: newDB(), Operators: []identity.Principal{owner}},
		Workspace:   &workspaceSettings{Database: newDB(), URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Inbox:       &inboxSettings{Database: newDB(), LeaseDuration: "350ms"},
		Execution: &executionSettings{Database: newDB(), Workloads: map[string]map[string]workload{
			owner.TenantID: {owner.SubjectID: {SubjectID: worker.SubjectID, Token: workerToken}},
		}},
	}
	const topic = "events"
	const payload = `{ "approved" : true }`
	var taskID, runID, workspaceID string
	var firstLease *inboxv1.Lease
	if !t.Run("lose-ack", func(t *testing.T) {
		c := startDatabaseClients(t, cfg, true)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user, consumer := outgoingCredential(ctx, ownerToken), outgoingCredential(ctx, workerToken)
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
		c := startDatabaseClients(t, cfg, false)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user := outgoingCredential(ctx, ownerToken)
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
