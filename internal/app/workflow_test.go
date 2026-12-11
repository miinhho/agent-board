package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	_ "modernc.org/sqlite"
)

func TestExecutionWaitpointAcrossBindings(t *testing.T) {
	for _, tc := range []struct{ remoteInbox, remoteWorkspace, tracing, signalFirst bool }{
		{}, {tracing: true}, {tracing: true, signalFirst: true},
		{remoteInbox: true, remoteWorkspace: true},
		{remoteInbox: true, remoteWorkspace: true, tracing: true},
		{remoteInbox: true, remoteWorkspace: true, tracing: true, signalFirst: true},
		{remoteInbox: true}, {remoteWorkspace: true},
	} {
		name := fmt.Sprintf("remote-inbox=%t/remote-workspace=%t/tracing=%t", tc.remoteInbox, tc.remoteWorkspace, tc.tracing)
		if tc.signalFirst {
			name += "/signal-first"
		}
		t.Run(name, func(t *testing.T) {
			spans := collectExecutionSpans(t, tc.tracing)
			const namespace = "test-namespace"
			user := identity.Actor{Namespace: namespace, Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
			worker := identity.Actor{Namespace: namespace, Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
			otherWorker := identity.Actor{Namespace: namespace, Principal: identity.Principal{SubjectID: "other-worker", Kind: identity.Workload}}
			userToken, workerToken, otherToken := strings.Repeat("u", 32), strings.Repeat("w", 32), strings.Repeat("o", 32)
			commands := make(chan workflowCommand, 4)
			release := make(chan struct{})
			var providerCalls atomic.Int64
			provider := workflowProvider(t, commands, release, &providerCalls)
			defer provider.Close()
			cfg := fixtureAdmission(serviceSettings{
				DataDir: t.TempDir(), Gateway: &gatewaySettings{}, Inbox: &inboxSettings{},
				Workspace:           &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
				Execution:           &executionSettings{},
				WorkspaceDelegation: strings.Repeat("d", 32),
			}, []fixtureCredential{
				{Token: userToken, Principal: user},
				{Token: workerToken, Principal: worker},
				{Token: otherToken, Principal: otherWorker},
			})
			fixtureExecutionWorkload(&cfg, user, workload{SubjectID: worker.SubjectID, Token: workerToken})
			var inboxConn, spaceConn, execConn *grpc.ClientConn
			role := Execution
			if tc.remoteInbox {
				inboxServer := startRole(t, Inbox, cfg)
				cfg.Execution.InboxAddress = inboxServer.listener.Addr().String()
				inboxConn = testConnection(t, inboxServer)
			} else {
				role += ",inbox"
			}
			if tc.remoteWorkspace {
				spaceServer := startRole(t, Workspace, cfg)
				cfg.Execution.WorkspaceAddress = spaceServer.listener.Addr().String()
				spaceConn = testConnection(t, spaceServer)
			} else {
				role += ",workspace"
			}
			if !tc.remoteInbox && !tc.remoteWorkspace {
				role = All
			}
			execConn = testConnection(t, startRole(t, role, cfg))
			if inboxConn == nil {
				inboxConn = execConn
			}
			if spaceConn == nil {
				spaceConn = execConn
			}
			defer close(release)
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			ownerCtx, consumerCtx := rpcauth.Outgoing(ctx, userToken), rpcauth.Outgoing(ctx, workerToken)
			inbox, workspace := inboxv1.NewInboxServiceClient(inboxConn), workspacev1.NewWorkspaceServiceClient(spaceConn)
			execution := executionv1.NewExecutionServiceClient(execConn)
			if tc.remoteInbox {
				checkInboxWorkloadMismatch(t, ownerCtx, inbox, otherToken, otherWorker, worker)
			}
			created, err := workspace.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: namespace, OperationId: "create-workspace"})
			mustWork(t, err)
			workspaceID := created.GetWorkspace().GetId()
			checkInvalidWorkspaceDelegation(t, consumerCtx, workspace, cfg.WorkspaceDelegation, user, worker, workspaceID, &providerCalls)
			argv := []string{"program", "literal arg"}
			subscription := strings.Repeat("ø", 512)
			request := &executionv1.CreateTaskRequest{Namespace: namespace, OperationId: "task", Spec: &executionv1.TaskSpec{
				WorkspaceId: workspaceID, Argv: argv,
				Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
				SignalSubscriptionId: subscription + "x", SignalPublisher: &executionv1.Publisher{SubjectId: user.SubjectID, Kind: string(identity.User)},
			}}
			if _, err := execution.CreateTask(ownerCtx, request); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("task accepted an unregistrable subscription ID: %v", err)
			}
			request.Spec.SignalSubscriptionId = subscription
			task, err := execution.CreateTask(ownerCtx, request)
			mustWork(t, err)
			_, err = inbox.Subscribe(consumerCtx, &inboxv1.SubscribeRequest{Namespace: namespace, Topic: "signal", SubscriptionId: subscription})
			mustWork(t, err)
			const runTraceID, runTraceState = "0123456789abcdef0123456789abcdef", "vendor=admission"
			startCtx := metadata.AppendToOutgoingContext(ownerCtx, "traceparent", "00-"+runTraceID+"-0123456789abcdef-01",
				"tracestate", runTraceState, "baggage", "admission=private")
			start, err := execution.StartRun(startCtx, &executionv1.StartRunRequest{Namespace: namespace, TaskId: task.GetTask().GetId(), OperationId: "run"})
			mustWork(t, err)
			runID := start.GetRun().GetId()
			first := awaitCommand(t, ctx, commands)
			attempt := first.Env["AGENT_BOARD_ATTEMPT_ID"]
			if first.Env["AGENT_BOARD_RUN_ID"] != runID || attempt == "" || !slices.Equal(first.Argv, argv) {
				t.Fatalf("unexpected first Workspace command: %+v", first)
			}
			_, err = execution.PrepareWait(ownerCtx, &executionv1.PrepareWaitRequest{Namespace: namespace, RunId: runID, AttemptId: attempt, Key: "wake"})
			mustWork(t, err)
			_, err = execution.SaveCheckpoint(ownerCtx, &executionv1.SaveCheckpointRequest{Namespace: namespace, RunId: runID, AttemptId: attempt, Checkpoint: []byte("saved")})
			mustWork(t, err)
			park := func() {
				_, err := execution.ParkAttempt(ownerCtx, &executionv1.ParkAttemptRequest{Namespace: namespace, RunId: runID, AttemptId: attempt, Key: "wake"})
				mustWork(t, err)
			}
			publish := func() {
				publication := &inboxv1.PublishRequest{Namespace: namespace, Topic: "signal", MessageId: "unique-signal", Payload: fmt.Appendf(nil, `{"run_id":%q,"wait_key":"wake","payload":{"approved":true}}`, runID)}
				wakeCtx := metadata.AppendToOutgoingContext(ownerCtx, "traceparent", "00-abcdef0123456789abcdef0123456789-abcdef0123456789-01", "tracestate", "vendor=wake")
				_, err := inbox.Publish(wakeCtx, publication)
				mustWork(t, err)
				_, err = inbox.Publish(ownerCtx, publication)
				mustWork(t, err)
				awaitSignalAck(t, ctx, cfg.database("inbox"), namespace, subscription, publication.GetMessageId())
			}
			if tc.signalFirst {
				publish()
				park()
			} else {
				park()
				publish()
			}
			second := awaitCommand(t, ctx, commands)
			resumed := second.Env["AGENT_BOARD_ATTEMPT_ID"]
			if second.Env["AGENT_BOARD_RUN_ID"] != runID || resumed == "" || resumed == attempt || !slices.Equal(second.Argv, argv) {
				t.Fatalf("unexpected resumed Workspace command: %+v", second)
			}
			for {
				run, err := execution.GetRun(ownerCtx, &executionv1.GetRunRequest{Namespace: namespace, RunId: runID})
				mustWork(t, err)
				if run.GetRun().GetState() == "succeeded" {
					if string(run.GetRun().GetCheckpoint()) != "saved" || string(run.GetRun().GetSignalPayload()) != `{"approved":true}` {
						t.Fatalf("resume did not carry the checkpoint and signal: %v", run)
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("Run did not succeed: %v", run)
				case <-time.After(10 * time.Millisecond):
				}
			}
			attempts, err := execution.ListAttempts(ownerCtx, &executionv1.ListAttemptsRequest{Namespace: namespace, RunId: runID})
			mustWork(t, err)
			gotAttempts := attempts.GetAttempts()
			if len(gotAttempts) != 2 ||
				!slices.ContainsFunc(gotAttempts, func(a *executionv1.Attempt) bool { return a.GetId() == attempt }) ||
				!slices.ContainsFunc(gotAttempts, func(a *executionv1.Attempt) bool { return a.GetId() == resumed }) {
				t.Fatalf("expected exactly the two observed Workspace attempts: %v", attempts)
			}
			outcome := "wake_ready"
			if tc.signalFirst {
				outcome = "wake_buffered"
			}
			verifyRunTrace(t, ctx, first.Env, second.Env, spans, runTraceID, runTraceState, outcome)
		})
	}
}

func checkInvalidWorkspaceDelegation(t *testing.T, workerCtx context.Context, workspace workspacev1.WorkspaceServiceClient, secret string, owner, worker identity.Actor, workspaceID string, providerCalls *atomic.Int64) {
	t.Helper()
	delegation, err := auth.NewDelegation(secret)
	mustWork(t, err)
	token, err := delegation.Issue(owner, worker.SubjectID, workspaceID+"-other", time.Now())
	mustWork(t, err)
	priorCalls := providerCalls.Load()
	_, err = workspace.RunCommand(metadata.AppendToOutgoingContext(workerCtx, grpctransport.WorkspaceDelegationHeader, token), &workspacev1.RunCommandRequest{
		Namespace:   owner.Namespace,
		WorkspaceId: workspaceID,
		Argv:        []string{"unauthorized-probe"},
	})
	if calls := providerCalls.Load() - priorCalls; status.Code(err) != codes.PermissionDenied ||
		status.Convert(err).Message() != auth.ErrDelegation.Error() || calls != 0 {
		t.Fatalf("delegation for a different Workspace: error = %v, provider calls = %d; want invalid delegation and no calls", err, calls)
	}
}

func checkInboxWorkloadMismatch(t *testing.T, publisherCtx context.Context, client inboxv1.InboxServiceClient, token string, actual, expected identity.Actor) {
	t.Helper()
	const subscription = "other-work-sub"
	const message = "other-work-message"
	// This credential owns the probe subscription, so domain authorization alone would let all three calls through.
	_, err := client.Subscribe(rpcauth.Outgoing(publisherCtx, token), &inboxv1.SubscribeRequest{Namespace: actual.Namespace, Topic: "other-work", SubscriptionId: subscription})
	mustWork(t, err)
	_, err = client.Publish(publisherCtx, &inboxv1.PublishRequest{Namespace: actual.Namespace, Topic: "other-work", MessageId: message})
	mustWork(t, err)
	mismatch := grpctransport.NewInboxClient(client, expected, token)
	match := grpctransport.NewInboxClient(client, actual, token)
	const diagnostic = "Inbox workload credential mismatch"
	if _, _, err := mismatch.Claim(publisherCtx, subscription); status.Code(err) != codes.PermissionDenied || status.Convert(err).Message() != diagnostic {
		t.Fatalf("claim with mismatched workload: %v; want PermissionDenied: %s", err, diagnostic)
	}
	delivery, found, err := match.Claim(publisherCtx, subscription)
	mustWork(t, err)
	if !found || delivery.MessageID != message {
		t.Fatalf("matching workload did not receive the probe delivery: %+v, found = %t", delivery, found)
	}
	if err := mismatch.Ack(publisherCtx, delivery.Lease); status.Code(err) != codes.PermissionDenied || status.Convert(err).Message() != diagnostic {
		t.Fatalf("ack with mismatched workload: %v; want PermissionDenied: %s", err, diagnostic)
	}
	if err := mismatch.Reject(publisherCtx, delivery.Lease, "mismatched workload"); status.Code(err) != codes.PermissionDenied || status.Convert(err).Message() != diagnostic {
		t.Fatalf("reject with mismatched workload: %v; want PermissionDenied: %s", err, diagnostic)
	}
	mustWork(t, match.Ack(publisherCtx, delivery.Lease))
}

func awaitSignalAck(t *testing.T, ctx context.Context, database, namespace, subscription, message string) {
	t.Helper()
	path := filepath.ToSlash(database)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	mustWork(t, err)
	defer func() { mustWork(t, db.Close()) }()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		var state string
		err := db.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(MAX(d.state), '')
FROM inbox_deliveries d
JOIN inbox_subscriptions s ON s.id = d.subscription
JOIN inbox_messages m ON m.sequence = d.message
WHERE s.namespace = ? AND s.name = ? AND m.message_id = ?`,
			namespace, subscription, message).Scan(&count, &state)
		mustWork(t, err)
		if count != 1 {
			t.Fatalf("signal %q has %d deliveries for subscription %q; want exactly one", message, count, subscription)
		}
		switch state {
		case "acked":
			return
		case "pending":
		default:
			t.Fatalf("signal %q settled as %q; want acked", message, state)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("signal %q remains unacknowledged: %v", message, ctx.Err())
		case <-ticker.C:
		}
	}
}

type workflowCommand struct {
	Argv []string          `json:"argv"`
	Env  map[string]string `json:"envs"`
}

func workflowProvider(t *testing.T, commands chan<- workflowCommand, release <-chan struct{}, calls *atomic.Int64) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(map[string]any{"id": "sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Hour)}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /v1/sandboxes/sandbox/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]string{"endpoint": "http://" + r.Host + "/execd"}); err != nil {
			t.Error(err)
		}
	})
	var first atomic.Bool
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		var request workflowCommand
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		hold := request.Env["AGENT_BOARD_ATTEMPT_ID"] != "" && !first.Swap(true)
		select {
		case commands <- request:
		case <-r.Context().Done():
			return
		}
		if hold {
			<-release
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := io.WriteString(w, "data: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n"); err != nil {
			t.Error(err)
		}
	})
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		mux.ServeHTTP(w, r)
	}))
}

func awaitCommand(t *testing.T, ctx context.Context, commands <-chan workflowCommand) workflowCommand {
	t.Helper()
	select {
	case command := <-commands:
		return command
	case <-ctx.Done():
		t.Fatal("timed out waiting for Workspace command")
		return workflowCommand{}
	}
}

func testConnection(t *testing.T, server *transport) *grpc.ClientConn {
	t.Helper()
	conn, err := dialService(server.listener.Addr().String())
	mustWork(t, err)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return conn
}

func mustWork(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
