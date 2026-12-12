package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestExecutionWaitpointAcrossBindings(t *testing.T) {
	for _, tc := range []struct{ remoteInbox, remoteWorkspace, tracing, signalFirst bool }{
		{}, {tracing: true}, {tracing: true, signalFirst: true},
		{remoteInbox: true, remoteWorkspace: true}, {remoteInbox: true, remoteWorkspace: true, tracing: true},
		{remoteInbox: true, remoteWorkspace: true, tracing: true, signalFirst: true},
		{remoteInbox: true}, {remoteWorkspace: true},
	} {
		name := fmt.Sprintf("remote-inbox=%t/remote-workspace=%t/tracing=%t", tc.remoteInbox, tc.remoteWorkspace, tc.tracing)
		if tc.signalFirst {
			name += "/signal-first"
		}
		t.Run(name, func(t *testing.T) {
			if tc.tracing && !config.OTLPIncluded {
				t.Skip("requires the full build")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const namespace = "waitpoint"
			f := newInstalledFixture(t)
			store, admin := openAccessFixture(t, ctx, f.dir)
			createInstalledNamespaces(t, ctx, store, admin, namespace)
			user := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "owner", identity.User, namespace, access.Operator)}
			worker := addInstalledPrincipal(t, ctx, store, admin, "worker", identity.Workload, namespace, access.Member)
			userToken := issueInstalledBearer(t, ctx, store, admin, "owner", user.Principal)
			workerToken := issueInstalledBearer(t, ctx, store, admin, "worker", worker)
			authority := store.AuthorityID()
			mustWork(t, store.Close())

			commands := make(chan installedWorkflowCommand, 4)
			_, provider := f.workspaceProvider(func(mux *http.ServeMux) {
				var posts atomic.Int32
				mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
					var command installedWorkflowCommand
					if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
						t.Error(err)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					if posts.Add(1) == 1 {
						_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"first\"}\n\n")
						if err := http.NewResponseController(w).Flush(); err != nil {
							t.Error(err)
							return
						}
						commands <- command
						<-r.Context().Done()
						return
					}
					commands <- command
					_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"second\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n")
				})
				mux.HandleFunc("DELETE /execd/command", func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Get("id") != "first" {
						t.Error("stop did not target the parked attempt")
					}
					w.WriteHeader(http.StatusNoContent)
				})
				mux.HandleFunc("GET /execd/command/status/first", func(w http.ResponseWriter, _ *http.Request) {
					_ = json.NewEncoder(w).Encode(map[string]any{"id": "first", "finished_at": time.Now().UTC()})
				})
			})
			var traces *installedExecutionTrace
			var telemetry installedFields
			if tc.tracing {
				traces, telemetry = startInstalledExecutionTraceSink(f, userToken, workerToken, "admission=private")
			}
			w := waitpointManifests(f, authority, namespace, worker.SubjectID, workerToken, provider, telemetry, tc.remoteInbox, tc.remoteWorkspace)
			stop := w.start(f, ctx)
			defer stop()
			waitCommand := func() installedWorkflowCommand {
				t.Helper()
				select {
				case c := <-commands:
					return c
				case <-ctx.Done():
					t.Fatalf("Workspace did not receive a command: %v", ctx.Err())
					return installedWorkflowCommand{}
				}
			}
			ownerCtx := rpcauth.Outgoing(ctx, userToken)
			trust := f.clientTLS()
			inbox := inboxv1.NewInboxServiceClient(dialInstalledRPC(t, w.inbox.GRPC, trust))
			spaceConn := dialInstalledRPC(t, w.workspace.GRPC, trust)
			execConn := dialInstalledRPC(t, w.execution.GRPC, trust)
			workspace := workspacev1.NewWorkspaceServiceClient(spaceConn)
			execution := executionv1.NewExecutionServiceClient(execConn)
			configureInstalledWorkflow(t, ownerCtx, user, worker, spaceConn, execConn)
			created, err := workspace.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: namespace, OperationId: "create-workspace"})
			mustWork(t, err)
			argv := []string{"program", "literal arg"}
			subscription := strings.Repeat("ø", 512)
			request := &executionv1.CreateTaskRequest{Namespace: namespace, OperationId: "task", Spec: &executionv1.TaskSpec{
				WorkspaceId: created.GetWorkspace().GetId(), Argv: argv,
				Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
				SignalSubscriptionId: subscription + "x", SignalPublisher: &executionv1.Publisher{SubjectId: user.SubjectID, Kind: string(identity.User)},
			}}
			if _, err := execution.CreateTask(ownerCtx, request); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("task accepted an unregistrable subscription ID: %v", err)
			}
			request.Spec.SignalSubscriptionId = subscription
			task, err := execution.CreateTask(ownerCtx, request)
			mustWork(t, err)
			_, err = inbox.RegisterSubscription(ownerCtx, &inboxv1.RegisterSubscriptionRequest{Namespace: namespace, Topic: "signal", SubscriptionId: subscription, WorkloadId: worker.SubjectID})
			mustWork(t, err)
			const runParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
			const signalParent = "00-abcdef0123456789abcdef0123456789-abcdef0123456789-01"
			startCtx := metadata.AppendToOutgoingContext(ownerCtx, "traceparent", runParent, "tracestate", "vendor=admission", "baggage", "admission=private")
			start, err := execution.StartRun(startCtx, &executionv1.StartRunRequest{Namespace: namespace, TaskId: task.GetTask().GetId(), OperationId: "run"})
			mustWork(t, err)
			runID := start.GetRun().GetId()
			first := waitCommand()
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
				_, err := inbox.Publish(metadata.AppendToOutgoingContext(ownerCtx, "traceparent", signalParent, "tracestate", "vendor=wake"), publication)
				mustWork(t, err)
				_, err = inbox.Publish(ownerCtx, publication)
				mustWork(t, err)
				awaitLiveSignalAck(t, ownerCtx, inbox, namespace, subscription, publication.GetMessageId())
			}
			if tc.signalFirst {
				publish()
				park()
			} else {
				park()
				publish()
			}
			second := waitCommand()
			resumed := second.Env["AGENT_BOARD_ATTEMPT_ID"]
			if second.Env["AGENT_BOARD_RUN_ID"] != runID || resumed == "" || resumed == attempt || !slices.Equal(second.Argv, argv) {
				t.Fatalf("unexpected resumed Workspace command: %+v", second)
			}
			untilInstalledExecution(t, ctx, func() bool {
				run, err := execution.GetRun(ownerCtx, &executionv1.GetRunRequest{Namespace: namespace, RunId: runID})
				mustWork(t, err)
				if run.GetRun().GetState() != "succeeded" {
					return false
				}
				if string(run.GetRun().GetCheckpoint()) != "saved" || string(run.GetRun().GetSignalPayload()) != `{"approved":true}` {
					t.Fatalf("resume did not carry the checkpoint and signal: %v", run)
				}
				return true
			})
			attempts, err := execution.ListAttempts(ownerCtx, &executionv1.ListAttemptsRequest{Namespace: namespace, RunId: runID})
			mustWork(t, err)
			if got := attempts.GetAttempts(); len(got) != 2 || got[0].GetId() != attempt || got[1].GetId() != resumed {
				t.Fatalf("expected exactly the two observed Workspace attempts: %v", attempts)
			}
			stop()
			if traces != nil {
				signalID := tracecontext.Parse(signalParent).TraceID()
				runTrace := tracecontext.Parse(runParent).TraceID()
				outcome := "wake_ready"
				if tc.signalFirst {
					outcome = "wake_buffered"
				}
				traces.mu.Lock()
				linked := slices.ContainsFunc(traces.spans, func(span installedSpan) bool {
					return span.GetName() == "execution.run.resume_signal" && bytes.Equal(span.GetTraceId(), runTrace[:]) &&
						slices.ContainsFunc(span.GetLinks(), func(link *tracev1.Span_Link) bool { return bytes.Equal(link.GetTraceId(), signalID[:]) }) &&
						slices.ContainsFunc(span.GetEvents(), func(event *tracev1.Span_Event) bool {
							return event.GetName() == "execution.signal.accepted" && hasOTLPValue(event.GetAttributes(), "agent_board.signal.outcome", outcome)
						})
				})
				traces.mu.Unlock()
				if !linked {
					t.Fatalf("%s did not export the signal's publisher link", outcome)
				}
			}
		})
	}
}

func waitpointManifests(f *installedFixture, authority, ns, worker, bearer string, provider, telemetry installedFields, remoteInbox, remoteWorkspace bool) installedWorkflow {
	w := installedWorkflow{access: f.listener("access"), inbox: f.listener("inbox"), workspace: f.listener("workspace"), execution: f.listener("execution")}
	doc := installedAccessDocument(authority, w.access)
	doc.Roles = append(doc.Roles, "execution")
	doc.Listeners["execution"] = w.execution
	doc.Telemetry = telemetry
	doc.Execution = installedFields{"database": installedDatabase("execution")}
	var credentials []installedFields
	for _, purpose := range []string{config.ExecutionLaunchPurpose, config.ExecutionInboxPurpose} {
		scope := config.WorkloadScope{Namespace: ns, WorkloadID: worker, Purpose: purpose}
		file := purpose + "-bearer.json"
		f.writeJSON(file, installedFields{"authority_id": authority, "scope": scope, "bearer": bearer})
		credentials = append(credentials, installedFields{"scope": scope, "bearer_file": file})
	}
	doc.Execution["credentials"] = credentials
	grants := installedFields{}
	for i, purpose := range []string{"run", "stop"} {
		file := purpose + "-key.json"
		f.writeJSON(file, installedFields{"authority_id": authority, "purpose": purpose, "key": bytes.Repeat([]byte{byte(i + 1)}, 32)})
		grants[purpose+"_key_file"] = file
	}
	doc.TrackedGrants = grants
	inbox := installedFields{"database": installedDatabase("inbox")}
	if remoteInbox {
		decision := f.peer("inbox-decision")
		doc.Access["inbox_decision"] = decision.listenerFields()
		remote := newInstalledDocument(w.inbox, installedFields{
			"authority_id": authority, "address": "tls://" + decision.server.GRPC, "ca": installedRootFile,
			"inbox_server_cert": decision.server.TLS.Cert, "clients": map[string]installedKeyPair{"inbox": decision.client},
		}, "inbox")
		remote.Inbox = inbox
		w.paths = append(w.paths, f.writeJSON("inbox.json", remote))
		doc.Execution["inbox_peer"] = installedFields{"address": "tls://" + w.inbox.GRPC, "ca": installedRootFile, "server_cert": w.inbox.TLS.Cert}
	} else {
		doc.Roles = append(doc.Roles, "inbox")
		doc.Listeners["inbox"], doc.Inbox = w.inbox, inbox
	}
	if remoteWorkspace {
		decision, tracked := f.peer("workspace-decision"), f.peer("workspace-execution")
		doc.Access["workspace_decision"] = decision.listenerFields()
		remote := newInstalledDocument(w.workspace, decision.accessFields(authority, "workspace"), "workspace")
		remote.Listeners["workspace_execution"], remote.Workspace, remote.TrackedGrants = tracked.listenerFields(), provider, grants
		w.paths = append(w.paths, f.writeJSON("workspace.json", remote))
		doc.Execution["workspace_peer"], doc.Execution["workspace_client"] = tracked.targetFields(), tracked.client
	} else {
		doc.Roles = append(doc.Roles, "workspace")
		doc.Listeners["workspace"], doc.Workspace = w.workspace, provider
	}
	w.paths = append([]string{f.writeJSON("workflow-waitpoint.json", doc)}, w.paths...)
	return w
}
