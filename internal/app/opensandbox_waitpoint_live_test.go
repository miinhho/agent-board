package app

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestLiveOpenSandboxWaitpointAcrossRestart(t *testing.T) {
	image := os.Getenv("AGENT_BOARD_TEST_WAITPOINT_IMAGE")
	if image == "" {
		t.Skip("set AGENT_BOARD_TEST_WAITPOINT_IMAGE to the disposable shell sample image")
	}
	endpoint := os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_URL")
	providerKey := os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_KEY")
	binary := os.Getenv("AGENT_BOARD_TEST_BINARY")
	ownerToken := os.Getenv("AGENT_BOARD_TEST_PROGRAM_TOKEN")
	serverTLS := tlsFiles{Cert: os.Getenv("AGENT_BOARD_TEST_CONTROL_CERT"), Key: os.Getenv("AGENT_BOARD_TEST_CONTROL_KEY")}
	if endpoint == "" || providerKey == "" || ownerToken == "" || serverTLS.Cert == "" || serverTLS.Key == "" || binary == "" {
		t.Fatal("live waitpoint test requires provider, program credential, control TLS and an agent-board binary")
	}
	controlHost := os.Getenv("AGENT_BOARD_TEST_CONTROL_HOST")
	if controlHost == "" {
		controlHost = "host.k3d.internal"
	}
	bindHost := os.Getenv("AGENT_BOARD_TEST_CONTROL_BIND_HOST")
	if bindHost == "" {
		bindHost = "127.0.0.1"
	}
	splitTLS := os.Getenv("AGENT_BOARD_TEST_SPLIT_TLS") == "1"
	trust, err := credentials.NewClientTLSFromFile(serverTLS.Cert, "")
	mustWork(t, err)
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprintf("split=%t", split), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 85*time.Second)
			defer cancel()
			owner := identity.Principal{TenantID: "live-waitpoint", SubjectID: "program", Kind: identity.User}
			worker := identity.Principal{TenantID: owner.TenantID, SubjectID: "worker", Kind: identity.Workload}
			workerToken := rand.Text() + rand.Text()
			settings := serviceSettings{
				DataDir: t.TempDir(), Gateway: &gatewaySettings{}, Inbox: &inboxSettings{},
				Workspace:           &workspaceSettings{URL: endpoint, APIKey: providerKey, AllowLoopbackHTTP: liveOpenSandboxLoopbackHTTP(), DefaultImage: image, DefaultTTL: "3m"},
				WorkspaceDelegation: rand.Text() + rand.Text(),
				Credentials:         []auth.Credential{{Token: ownerToken, Principal: owner}, {Token: workerToken, Principal: worker}},
				Execution: &executionSettings{Workloads: map[string]map[string]workload{
					owner.TenantID: {owner.SubjectID: {SubjectID: worker.SubjectID, Token: workerToken}},
				}},
			}
			var inboxConn, spaceConn *grpc.ClientConn
			role := All
			if split {
				role = Execution
				if splitTLS {
					settings.TLS = serverTLS
				}
				inboxServer, spaceServer := startRole(t, Inbox, settings), startRole(t, Workspace, settings)
				settings.Execution.InboxAddress = inboxServer.listener.Addr().String()
				settings.Execution.WorkspaceAddress = spaceServer.listener.Addr().String()
				if splitTLS {
					inboxConn = liveWaitpointConnection(t, settings.Execution.InboxAddress, trust)
					spaceConn = liveWaitpointConnection(t, settings.Execution.WorkspaceAddress, trust)
					settings.Execution.InboxAddress = "tls://" + settings.Execution.InboxAddress
					settings.Execution.WorkspaceAddress = "tls://" + settings.Execution.WorkspaceAddress
					t.Logf("Execution internal links: Inbox %s, Workspace %s", settings.Execution.InboxAddress, settings.Execution.WorkspaceAddress)
				} else {
					inboxConn, spaceConn = testConnection(t, inboxServer), testConnection(t, spaceServer)
				}
			}

			listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", net.JoinHostPort(bindHost, "0"))
			mustWork(t, err)
			address := listener.Addr().String()
			_, port, err := net.SplitHostPort(address)
			mustWork(t, err)
			mustWork(t, listener.Close())
			settings.TLS = serverTLS
			settings.Execution.ControlAddress = net.JoinHostPort(controlHost, port)
			process := startLiveControl(t, binary, role, address, settings)
			t.Cleanup(func() {
				if process != nil {
					stopLiveControl(t, process)
				}
			})
			conn := liveWaitpointConnection(t, address, trust)
			if !split {
				inboxConn, spaceConn = conn, conn
			}
			inbox, space := inboxv1.NewInboxServiceClient(inboxConn), workspacev1.NewWorkspaceServiceClient(spaceConn)
			execution := executionv1.NewExecutionServiceClient(conn)
			ownerCtx, workerCtx := outgoingCredential(ctx, ownerToken), outgoingCredential(ctx, workerToken)

			const subscription = "sandbox-wait"
			_, err = inbox.Subscribe(workerCtx, &inboxv1.SubscribeRequest{Topic: subscription, SubscriptionId: subscription})
			mustWork(t, err)
			created, err := space.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{OperationId: rand.Text()})
			mustWork(t, err)
			workspaceID := created.GetWorkspace().GetId()
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				_, err := space.DeleteWorkspace(outgoingCredential(cleanup, ownerToken), &workspacev1.DeleteWorkspaceRequest{WorkspaceId: workspaceID})
				if err != nil {
					t.Error(err)
				}
			})
			awaitLiveSandbox(t, ctx, "program Workspace to be running", func() bool {
				current, err := space.GetWorkspace(ownerCtx, &workspacev1.GetWorkspaceRequest{WorkspaceId: workspaceID})
				mustWork(t, err)
				return current.GetWorkspace().GetState() == "Running"
			})
			task, err := execution.CreateTask(ownerCtx, &executionv1.CreateTaskRequest{OperationId: rand.Text(), Spec: &executionv1.TaskSpec{
				WorkspaceId: workspaceID, Argv: []string{"/opt/agent-board/waitpoint.sh"},
				Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
				SignalSubscriptionId: subscription, SignalPublisher: &executionv1.Publisher{SubjectId: owner.SubjectID, Kind: string(owner.Kind)},
			}})
			mustWork(t, err)
			started, err := execution.StartRun(ownerCtx, &executionv1.StartRunRequest{TaskId: task.GetTask().GetId(), OperationId: rand.Text()})
			mustWork(t, err)
			run := &executionv1.GetRunRequest{RunId: started.GetRun().GetId()}
			awaitLiveSandbox(t, ctx, "program to checkpoint and park", func() bool {
				current, err := execution.GetRun(ownerCtx, run)
				mustWork(t, err)
				state := current.GetRun().GetState()
				if state != "waiting" && state != "queued" && state != "running" {
					t.Fatalf("program did not park: %v", current.GetRun())
				}
				return state == "waiting" && string(current.GetRun().GetCheckpoint()) == "sandbox checkpoint"
			})
			before, err := execution.ListAttempts(ownerCtx, &executionv1.ListAttemptsRequest{RunId: run.GetRunId()})
			mustWork(t, err)
			if len(before.GetAttempts()) != 1 {
				t.Fatalf("expected one attempt before restart: %v", before)
			}
			t.Logf("Run %s parked in the real Workspace with a checkpoint and one attempt", run.GetRunId())

			stopLiveControl(t, process)
			process = nil
			process = startLiveControl(t, binary, role, address, settings)
			signal := &inboxv1.PublishRequest{Topic: subscription, MessageId: rand.Text(), Payload: fmt.Appendf(nil, `{"run_id":%q,"wait_key":"sample-wake","payload":{"approved":true}}`, run.GetRunId())}
			_, err = inbox.Publish(ownerCtx, signal)
			mustWork(t, err)
			awaitLiveSandbox(t, ctx, "restarted program to read checkpoint and signal", func() bool {
				current, err := execution.GetRun(ownerCtx, run)
				mustWork(t, err)
				state := current.GetRun().GetState()
				if state != "succeeded" && state != "queued" && state != "running" && state != "waiting" {
					t.Fatalf("resumed program did not succeed: %v", current.GetRun())
				}
				return state == "succeeded"
			})
			awaitSignalAck(t, ctx, settings.database("inbox"), owner.TenantID, subscription, signal.GetMessageId())
			_, err = inbox.Publish(ownerCtx, signal)
			mustWork(t, err)
			awaitSignalAck(t, ctx, settings.database("inbox"), owner.TenantID, subscription, signal.GetMessageId())
			after, err := execution.ListAttempts(ownerCtx, &executionv1.ListAttemptsRequest{RunId: run.GetRunId()})
			mustWork(t, err)
			if len(after.GetAttempts()) != 2 || after.GetAttempts()[0].GetId() != before.GetAttempts()[0].GetId() ||
				after.GetAttempts()[1].GetId() == before.GetAttempts()[0].GetId() {
				t.Fatalf("restart did not preserve the original attempt and add exactly one resume: %v", after)
			}
			t.Logf("Run %s succeeded after CLI restart and signal; original attempt preserved, one resume attempt added, Inbox delivery ACKed", run.GetRunId())
		})
	}
}

func liveWaitpointConnection(t *testing.T, address string, trust credentials.TransportCredentials) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(trust), grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	return conn
}

func startLiveControl(t *testing.T, binary string, role Role, address string, settings serviceSettings) *exec.Cmd {
	t.Helper()
	file := writeTestSettings(t, settings)
	process := exec.Command(binary, "-role", string(role), "-listen", address, "-config", file)
	process.Stdout, process.Stderr = os.Stdout, os.Stderr
	mustWork(t, process.Start())
	return process
}

func stopLiveControl(t *testing.T, process *exec.Cmd) {
	t.Helper()
	if err := process.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Error(err)
	}
	var exit *exec.ExitError
	if err := process.Wait(); err != nil && !errors.As(err, &exit) {
		t.Error(err)
	}
}
