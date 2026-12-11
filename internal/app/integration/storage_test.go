package integration

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
)

func TestSelectedDatabaseFailsClosed(t *testing.T) {
	type fields = map[string]any
	dir := t.TempDir()
	ca, _ := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	const secret = "fixture-password-must-not-appear"
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{
		"database-ca.pem": []byte(configtest.BootstrapTestCertificatePEM(ca)),
		"password.json":   []byte(`{"password":"` + secret + `"}`),
	})
	server := fields{
		"target": fields{"host": "127.0.0.1", "port": 1, "user": "inbox", "database": "inbox", "tls_name": "database.test"},
		"ca":     "database-ca.pem", "password_file": "password.json",
	}
	listener := func(address, name string) fields {
		return fields{"grpc": address, "tls": fields{"cert": name + ".pem", "key_file": name + "-key.pem"}}
	}
	for _, tc := range []struct {
		name     string
		database fields
	}{
		{"unknown-driver", fields{"driver": "unknown", "server": server}},
		{"missing-driver", fields{"server": server}},
		{"sqlite-with-server", fields{"driver": "sqlite", "data_dir": "unused", "server": server}},
		{"mysql-without-server", fields{"driver": "mysql", "data_dir": "unused"}},
		{"postgres-without-server", fields{"driver": "postgres", "data_dir": "unused"}},
		{"invalid-postgres-credential", fields{"driver": "postgres", "server": server}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listeners := listener("127.0.0.1:41001", "access")
			listeners["inbox"] = listener("127.0.0.1:41002", "inbox")
			raw, err := json.Marshal(fields{
				"version": 1, "roles": []string{"access", "inbox"}, "listeners": listeners,
				"access": fields{"authority_id": configtest.TestAuthorityID, "database": fields{"driver": "sqlite", "data_dir": "access"}},
				"inbox":  fields{"database": tc.database},
			})
			mustWork(t, err)
			path := filepath.Join(dir, tc.name+".json")
			mustWork(t, os.WriteFile(path, raw, 0600))
			_, err = manifest.Prepare(path)
			if err == nil || !strings.Contains(err.Error(), "inbox.database") || strings.Contains(err.Error(), secret) {
				t.Fatal("expected a redacted Inbox database configuration failure")
			}
			for _, state := range []string{"access", "unused"} {
				if _, err := os.Stat(filepath.Join(dir, state)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("invalid database selection touched local storage %q: %v", state, err)
				}
			}
		})
	}
}

// The gate sees only Execution's outbound ACKs. Manual Inbox RPCs use a
// separate, ungated connection to the same live receiver and store.
type databaseAckGate struct {
	loseNamespace string
	beforeAck     func(context.Context, *inboxv1.Lease)
	acks          chan *inboxv1.Lease
}

func (g *databaseAckGate) invoke(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ack, ok := req.(*inboxv1.AckRequest)
	if !ok {
		return invoke(ctx, method, req, reply, conn, opts...)
	}
	lease := ack.GetLease()
	if g.beforeAck != nil {
		g.beforeAck(ctx, lease)
	}
	lose := ack.GetNamespace() == g.loseNamespace
	if !lose {
		if err := invoke(ctx, method, req, reply, conn, opts...); err != nil {
			return err
		}
	}
	select {
	case g.acks <- lease:
	case <-ctx.Done():
		return ctx.Err()
	}
	if lose {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

type databaseClients struct {
	inbox       inboxv1.InboxServiceClient
	execution   executionv1.ExecutionServiceClient
	workspace   workspacev1.WorkspaceServiceClient
	acks        <-chan *inboxv1.Lease
	workspaces  *workspace.PolicyService
	assignments *execution.WorkloadAssignmentService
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

func committedEventReceipt(ctx context.Context, db *sql.DB, driver, namespace, message, input string) (string, error) {
	filter := `t.namespace = ? AND q.message_id = ?`
	if driver == "postgres" {
		filter = `t.namespace = $1 AND q.message_id = $2`
	}
	key := sha256.Sum256([]byte(message))
	var runID string
	var payload []byte
	err := db.QueryRowContext(ctx, `SELECT r.id, r.input FROM execution_receipts q
		JOIN execution_runs r ON r.id = q.run_id AND r.task_id = q.task_id
		JOIN execution_tasks t ON t.id = r.task_id WHERE `+filter, []byte(namespace), key[:]).Scan(&runID, &payload)
	if err != nil {
		return "", err
	}
	if string(payload) != input {
		return "", fmt.Errorf("receipt links to Run %q with input %q, want %q", runID, payload, input)
	}
	return runID, nil
}

func testDatabaseRestart(t *testing.T, driver string) {
	f := newDatabaseWorkflow(t, driver, 350*time.Millisecond)
	commands := make(chan databaseProviderCommand, 4)
	provider, endpoint := serveDatabaseWorkflowProvider(t, commands, nil)
	gatewayDB := pollFixtureDatabase{driver, dbtest.DSN(t, driver)}
	owner := f.owner
	const topic, message = "events", "event"
	const payload = `{ "approved" : true }`
	var taskID, runID, workspaceID string
	var firstLease *inboxv1.Lease
	if !t.Run("lose-ack", func(t *testing.T) {
		execDB := openWorkflowDatabase(t, t.Context(), f.executionDB)
		type eventCommit struct {
			runID string
			err   error
		}
		committed := make(chan eventCommit, 1)
		c := f.start(t, provider, owner.Namespace, func(ackCtx context.Context, _ *inboxv1.Lease) {
			id, err := committedEventReceipt(ackCtx, execDB, driver, owner.Namespace, message, payload)
			select {
			case committed <- eventCommit{id, err}:
			case <-ackCtx.Done():
			}
		})
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user, consumer := rpcauth.Outgoing(ctx, f.ownerToken), rpcauth.Outgoing(ctx, f.workerToken)
		f.prepareNamespace(t, user, c, owner.Namespace)
		registry := f.openGateway(t, ctx, gatewayDB)
		err := registry.PutUpstream(user, owner, gateway.Upstream{ID: "provider", Endpoint: endpoint, Protocol: gateway.MCP})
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
		_, err = c.inbox.Publish(user, &inboxv1.PublishRequest{Namespace: owner.Namespace, Topic: topic, MessageId: message, Payload: []byte(`{"payload":` + payload + `}`)})
		mustWork(t, err)
		firstLease = c.awaitAck(t, ctx)
		inboxDB := openWorkflowDatabase(t, ctx, f.inboxDB)
		checkDatabaseDelivery(t, ctx, inboxDB, driver, owner.Namespace, firstLease, topic, message, "pending")
		runID = c.committedRun(t, user, owner.Namespace, taskID, payload).GetId()
		// The ACK gate sends its lease only after the independent read.
		select {
		case check := <-committed:
			if check.err != nil || check.runID != runID {
				t.Fatalf("event ACK preceded the receipt and committed Run %q: %+v", runID, check)
			}
		case <-ctx.Done():
			t.Fatal("no committed event receipt was observed at ACK")
		}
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
		c := f.start(t, provider, "", nil)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		user := rpcauth.Outgoing(ctx, f.ownerToken)
		lease := c.awaitAck(t, ctx)
		if firstLease.GetDeliveryId() != lease.GetDeliveryId() || firstLease.GetToken() == lease.GetToken() {
			t.Fatal("restart did not settle the original delivery under a new lease")
		}
		inboxDB := openWorkflowDatabase(t, ctx, f.inboxDB)
		checkDatabaseDelivery(t, ctx, inboxDB, driver, owner.Namespace, lease, topic, message, "acked")
		run := c.committedRun(t, user, owner.Namespace, taskID, payload)
		attempts, err := c.execution.ListAttempts(user, &executionv1.ListAttemptsRequest{Namespace: owner.Namespace, RunId: runID})
		mustWork(t, err)
		if run.GetId() != runID || run.GetState() != "succeeded" || len(attempts.GetAttempts()) != 1 {
			t.Fatalf("redelivery repeated the event: %v, %v", run, attempts)
		}
		registry := f.openGateway(t, ctx, gatewayDB)
		upstreams, err := registry.ListUpstreams(user, owner)
		mustWork(t, err)
		if len(upstreams) != 1 || upstreams[0].Endpoint != endpoint {
			t.Fatalf("Gateway lost its registration: %v", upstreams)
		}
		reply, err := c.workspace.RunCommand(user, &workspacev1.RunCommandRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID, Argv: []string{"after-restart"}})
		mustWork(t, err)
		if reply.GetExitCode() != 0 {
			t.Fatalf("Workspace command did not succeed after restart: %v", reply)
		}
		event, direct := awaitDatabaseProviderCommand(t, ctx, commands), awaitDatabaseProviderCommand(t, ctx, commands)
		if !slices.Equal(event.Argv, []string{"program"}) || event.Env["AGENT_BOARD_NAMESPACE"] != owner.Namespace ||
			event.Env["AGENT_BOARD_RUN_ID"] != runID || event.Env["AGENT_BOARD_ATTEMPT_ID"] != attempts.GetAttempts()[0].GetId() ||
			!slices.Equal(direct.Argv, []string{"after-restart"}) || event.providerID != direct.providerID {
			t.Fatalf("provider did not see the original Attempt and direct command on the same Workspace: %+v; %+v", event, direct)
		}
	})
}

func TestServerDatabaseWaitpointAcrossRestart(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) { testDatabaseWaitpoint(t, driver) })
	}
}
