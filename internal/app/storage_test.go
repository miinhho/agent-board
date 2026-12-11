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
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"go.uber.org/fx"
)

func TestSelectedDatabaseFailsClosed(t *testing.T) {
	for _, db := range []databaseSettings{
		{Driver: "unknown", DSN: "secret"}, {DSN: "secret"}, {Driver: "sqlite", DSN: "secret"},
		{Driver: "mysql"}, {Driver: "postgres"}, {Driver: "postgres", DSN: "bad%secret"},
	} {
		t.Run(db.Driver, func(t *testing.T) {
			cfg := startupAdmission(serviceSettings{DataDir: filepath.Join(t.TempDir(), "unused"), Inbox: &inboxSettings{Database: &db}})
			err := startupConfigError(t, Inbox, cfg)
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
	*grpctransport.InboxServer
	loseNamespace string
	beforeAck     func(context.Context, *inboxv1.Lease)
	ack           chan *inboxv1.Lease
}

func (g *ackGate) Ack(ctx context.Context, req *inboxv1.AckRequest) (*inboxv1.AckResponse, error) {
	lease := req.GetLease()
	lose := g.loseNamespace != "" && req.GetNamespace() == g.loseNamespace
	if g.beforeAck != nil {
		g.beforeAck(ctx, lease)
	}
	var reply *inboxv1.AckResponse
	var err error
	if !lose {
		reply, err = g.InboxServer.Ack(ctx, req)
		if err != nil {
			return nil, err
		}
	}
	select {
	case g.ack <- lease:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if lose {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return reply, nil
}

func serveAckGate(t *testing.T, cfg serviceSettings, svc *inbox.Service, loseNamespace string, beforeAck func(context.Context, *inboxv1.Lease)) (string, <-chan *inboxv1.Lease) {
	t.Helper()
	settings, err := config.Resolve(Config{Role: Inbox, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, cfg)})
	mustWork(t, err)
	server := configuredGRPC(settings.RPCTLS, settings.Credentials, settings.Identity)
	gate := &ackGate{InboxServer: grpctransport.NewConfiguredInbox(svc), loseNamespace: loseNamespace, beforeAck: beforeAck, ack: make(chan *inboxv1.Lease, 1)}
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

func startDatabaseClients(t *testing.T, cfg serviceSettings, loseNamespace string, beforeAck func(context.Context, *inboxv1.Lease)) databaseClients {
	t.Helper()
	cfg.DataDir = filepath.Join(t.TempDir(), "not-used")
	var svc *inbox.Service
	i := inboxv1.NewInboxServiceClient(testConnection(t, startRole(t, Inbox, cfg, fx.Populate(&svc))))
	address, acks := serveAckGate(t, cfg, svc, loseNamespace, beforeAck)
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

func (c databaseClients) committedRun(t *testing.T, ctx context.Context, namespace, task, input string) *executionv1.Run {
	t.Helper()
	runs, err := c.execution.ListRuns(ctx, &executionv1.ListRunsRequest{Namespace: namespace, TaskId: task})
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
	owner, worker fixtureCredential
}

func newDatabaseWorkflow(t *testing.T, driver, providerURL, lease string) databaseWorkflow {
	t.Helper()
	newDB := func() *databaseSettings { return &databaseSettings{Driver: driver, DSN: dbtest.DSN(t, driver)} }
	owner := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "consumer"}}
	f := databaseWorkflow{
		owner:  fixtureCredential{Token: strings.Repeat("o", 32), Principal: owner},
		worker: fixtureCredential{Token: strings.Repeat("w", 32), Principal: worker},
	}
	f.settings = fixtureAdmission(serviceSettings{
		Gateway:   &gatewaySettings{Database: newDB()},
		Workspace: &workspaceSettings{Database: newDB(), URL: providerURL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Inbox:     &inboxSettings{Database: newDB(), LeaseDuration: lease},
		Execution: &executionSettings{Database: newDB()},
	}, []fixtureCredential{f.owner, f.worker}, owner)
	fixtureExecutionWorkload(&f.settings, owner, workload{SubjectID: worker.SubjectID, Token: f.worker.Token})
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
		c := startDatabaseClients(t, f.settings, owner.Namespace, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user, consumer := rpcauth.Outgoing(ctx, f.owner.Token), rpcauth.Outgoing(ctx, f.worker.Token)
		_, err := c.gateway.PutUpstream(user, &gatewayv1.PutUpstreamRequest{Namespace: owner.Namespace, Upstream: &gatewayv1.Upstream{Id: "provider", Endpoint: provider.URL, Protocol: gatewayv1.Protocol_PROTOCOL_MCP}})
		mustWork(t, err)
		space, err := c.workspace.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "create"})
		mustWork(t, err)
		workspaceID = space.GetWorkspace().GetId()
		_, err = c.inbox.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: owner.Namespace, Topic: topic, SubscriptionId: topic})
		mustWork(t, err)
		task, err := c.execution.CreateTask(user, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: "task", Spec: &executionv1.TaskSpec{
			WorkspaceId: workspaceID, Argv: []string{"program"}, MaxFailures: 1,
			Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_EVENT},
			SignalSubscriptionId: topic, SignalPublisher: &executionv1.Publisher{SubjectId: owner.SubjectID, Kind: string(owner.Kind)},
		}})
		mustWork(t, err)
		taskID = task.GetTask().GetId()
		_, err = c.inbox.Publish(user, &inboxv1.PublishRequest{Namespace: owner.Namespace, Topic: topic, MessageId: "event", Payload: []byte(`{"payload":` + payload + `}`)})
		mustWork(t, err)
		firstLease = c.awaitAck(t, ctx)
		runID = c.committedRun(t, user, owner.Namespace, taskID, payload).GetId()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			run, err := c.execution.GetRun(user, &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: runID})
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
		c := startDatabaseClients(t, f.settings, "", nil)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user := rpcauth.Outgoing(ctx, f.owner.Token)
		lease := c.awaitAck(t, ctx)
		if firstLease.GetDeliveryId() != lease.GetDeliveryId() || firstLease.GetToken() == lease.GetToken() {
			t.Fatal("restart did not settle the original delivery under a new lease")
		}
		run := c.committedRun(t, user, owner.Namespace, taskID, payload)
		attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{Namespace: owner.Namespace, RunId: runID})
		mustWork(t, err)
		if run.GetId() != runID || run.GetState() != "succeeded" || len(attempts.GetAttempts()) != 1 {
			t.Fatalf("redelivery repeated the event: %v, %v", run, attempts)
		}
		upstreams, err := c.gateway.ListUpstreams(user, &gatewayv1.ListUpstreamsRequest{Namespace: owner.Namespace})
		mustWork(t, err)
		if len(upstreams.GetUpstreams()) != 1 || upstreams.GetUpstreams()[0].GetEndpoint() != provider.URL {
			t.Fatal("Gateway lost its registration")
		}
		_, err = c.workspace.RunCommand(user, &workspacev1.RunCommandRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID, Argv: []string{"after-restart"}})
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
