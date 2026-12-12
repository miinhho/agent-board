package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestLiveOpenSandboxWaitpointAcrossRestart(t *testing.T) {
	image := os.Getenv("AGENT_BOARD_TEST_WAITPOINT_IMAGE")
	if image == "" {
		t.Skip("set AGENT_BOARD_TEST_WAITPOINT_IMAGE to the disposable shell sample image")
	}
	controlHost := os.Getenv("AGENT_BOARD_TEST_CONTROL_HOST")
	binary := os.Getenv("AGENT_BOARD_TEST_BINARY")
	if binary == "" || controlHost == "" {
		t.Fatal("live waitpoint test requires AGENT_BOARD_TEST_BINARY and AGENT_BOARD_TEST_CONTROL_HOST")
	}
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprintf("split=%t", split), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 85*time.Second)
			defer cancel()
			owner := identity.Actor{Namespace: "live-waitpoint", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
			worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
			const otherNamespace = "live-waitpoint-other"
			const ttl = 3 * time.Minute
			fixture := newLiveSandboxDeployment(t, image, ttl, owner.Namespace, otherNamespace, controlHost, true, split)
			if split {
				fixture.serve(t)
			}
			process := startLiveControl(t, binary, fixture.execution)
			t.Cleanup(func() {
				if process != nil {
					stopLiveControl(t, process)
				}
			})
			inbox, space := fixture.inbox(t), fixture.workspace(t)
			ownerCtx, workerCtx := fixture.auth(ctx, fixture.ownerToken), fixture.auth(ctx, fixture.workerToken)
			fixture.setCreatePolicy(t, ownerCtx, image, ttl)
			execution := fixture.executionClient(t, ownerCtx)

			const subscription, auditSubscription = "sandbox-wait", "sandbox-wait-audit"
			for _, id := range []string{subscription, auditSubscription} {
				_, err := inbox.RegisterSubscription(ownerCtx, &inboxv1.RegisterSubscriptionRequest{
					Namespace: owner.Namespace, Topic: subscription, SubscriptionId: id, WorkloadId: worker.SubjectID,
				})
				mustWork(t, err)
			}
			created, err := space.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: rand.Text()})
			mustWork(t, err)
			workspaceID := created.GetWorkspace().GetId()
			if workspaceID == "" {
				t.Fatal("CreateWorkspace did not return an ID")
			}
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				_, err := space.DeleteWorkspace(fixture.auth(cleanup, fixture.ownerToken), &workspacev1.DeleteWorkspaceRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID})
				if err != nil {
					t.Error(err)
				}
			})
			awaitLiveSandbox(t, ctx, "program Workspace to be running", func() bool {
				current, err := space.GetWorkspace(ownerCtx, &workspacev1.GetWorkspaceRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID})
				mustWork(t, err)
				return current.GetWorkspace().GetState() == "Running"
			})
			// Keep the short-lived program token out of the image and TaskSpec.
			installed, err := space.RunCommand(ownerCtx, &workspacev1.RunCommandRequest{
				Namespace:   owner.Namespace,
				WorkspaceId: workspaceID,
				Argv:        []string{"/bin/sh", "-ec", `umask 077; printf %s "$PROBE_TOKEN" > /tmp/agent-board-waitpoint-token`},
				Env:         map[string]string{"PROBE_TOKEN": fixture.ownerToken},
			})
			mustWork(t, err)
			if installed.GetExitCode() != 0 {
				t.Fatalf("installing the guest program credential exited %d", installed.GetExitCode())
			}
			task, err := execution.CreateTask(ownerCtx, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: rand.Text(), Spec: &executionv1.TaskSpec{
				WorkspaceId: workspaceID, Argv: []string{"/bin/sh", "/opt/agent-board/waitpoint.sh", otherNamespace, fixture.authority},
				Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
				SignalSubscriptionId: subscription, SignalPublisher: &executionv1.Publisher{SubjectId: owner.SubjectID, Kind: string(owner.Kind)},
			}})
			mustWork(t, err)
			started, err := execution.StartRun(ownerCtx, &executionv1.StartRunRequest{Namespace: owner.Namespace, TaskId: task.GetTask().GetId(), OperationId: rand.Text()})
			mustWork(t, err)
			run := &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: started.GetRun().GetId()}
			if run.GetRunId() == "" {
				t.Fatal("StartRun did not return an ID")
			}
			attempts := &executionv1.ListAttemptsRequest{Namespace: owner.Namespace, RunId: run.GetRunId()}
			const checkpoint, waitKey = "sandbox checkpoint", "sample-wake"
			var parked *executionv1.Run
			awaitLiveSandbox(t, ctx, "program to checkpoint and park", func() bool {
				current, err := execution.GetRun(ownerCtx, run)
				mustWork(t, err)
				switch current.GetRun().GetState() {
				case "queued", "running":
					return false
				case "waiting":
					parked = current.GetRun()
					return true
				default:
					t.Fatalf("program did not park: %v", current.GetRun())
					return false
				}
			})
			if string(parked.GetCheckpoint()) != checkpoint || parked.GetWaitKey() != waitKey ||
				parked.GetActiveAttemptId() != "" || len(parked.GetSignalPayload()) != 0 {
				t.Fatalf("unexpected parked Run: %v", parked)
			}
			before, err := execution.ListAttempts(ownerCtx, attempts)
			mustWork(t, err)
			if len(before.GetAttempts()) != 1 || before.GetAttempts()[0].GetState() != "waiting" ||
				before.GetAttempts()[0].GetFinishedAt() == nil {
				t.Fatalf("expected one parked attempt before restart: %v", before)
			}
			t.Logf("Run %s parked by the shell guest over control TLS; checkpoint and parked attempt recorded", run.GetRunId())

			stopLiveControl(t, process)
			process = nil
			process = startLiveControl(t, binary, fixture.execution)
			execution = executionv1.NewExecutionServiceClient(liveSandboxConnection(t, fixture.executionAddress, fixture.controlTrust))
			reopened, err := execution.GetRun(ownerCtx, run)
			mustWork(t, err)
			reopenedAttempts, err := execution.ListAttempts(ownerCtx, attempts)
			mustWork(t, err)
			if !proto.Equal(parked, reopened.GetRun()) || !proto.Equal(before, reopenedAttempts) {
				t.Fatalf("service restart changed the parked Run or attempts: %v; %v", reopened.GetRun(), reopenedAttempts)
			}

			payload := fmt.Sprintf(`{"approved":true,"run_id":%q}`, run.GetRunId())
			signal := &inboxv1.PublishRequest{Namespace: owner.Namespace, Topic: subscription, MessageId: rand.Text(),
				Payload: fmt.Appendf(nil, `{"run_id":%q,"wait_key":%q,"payload":%s}`, run.GetRunId(), waitKey, payload)}
			_, err = inbox.Publish(ownerCtx, signal)
			mustWork(t, err)
			// Execution cannot consume from this separate subscription. Its
			// empty queue after ACK is an observable publish-replay result.
			claim := &inboxv1.ClaimRequest{Namespace: owner.Namespace, SubscriptionId: auditSubscription}
			audit, err := inbox.Claim(workerCtx, claim)
			mustWork(t, err)
			delivery := audit.GetDelivery()
			if delivery.GetMessageId() != signal.GetMessageId() || string(delivery.GetPayload()) != string(signal.GetPayload()) ||
				delivery.GetLease().GetNamespace() != owner.Namespace || delivery.GetLease().GetSubscriptionId() != auditSubscription {
				t.Fatalf("audit subscription did not receive its original signal: %v", delivery)
			}
			_, err = inbox.Ack(workerCtx, &inboxv1.AckRequest{Namespace: owner.Namespace, Lease: delivery.GetLease()})
			mustWork(t, err)
			var succeeded *executionv1.Run
			awaitLiveSandbox(t, ctx, "restarted program to read checkpoint and signal", func() bool {
				current, err := execution.GetRun(ownerCtx, run)
				mustWork(t, err)
				state := current.GetRun().GetState()
				if state != "succeeded" && state != "queued" && state != "running" && state != "waiting" {
					t.Fatalf("resumed program did not succeed: %v", current.GetRun())
				}
				if state == "succeeded" {
					succeeded = current.GetRun()
				}
				return succeeded != nil
			})
			awaitLiveSignalAck(t, ownerCtx, inbox, owner.Namespace, subscription, signal.GetMessageId())
			after, err := execution.ListAttempts(ownerCtx, attempts)
			mustWork(t, err)
			parkedAttempt := proto.CloneOf(before.GetAttempts()[0])
			parkedAttempt.ResumedAsAttempt = 2
			if len(after.GetAttempts()) != 2 || !proto.Equal(after.GetAttempts()[0], parkedAttempt) {
				t.Fatalf("restart did not preserve the parked attempt and add exactly one resume: %v", after)
			}
			resume := after.GetAttempts()[1]
			if resume.GetId() == "" || resume.GetId() == before.GetAttempts()[0].GetId() ||
				resume.GetState() != "succeeded" || resume.ExitCode == nil || resume.GetExitCode() != 0 ||
				succeeded.ExitCode == nil || succeeded.GetExitCode() != 0 || succeeded.GetFinishedAt() == nil ||
				string(succeeded.GetCheckpoint()) != checkpoint || string(succeeded.GetSignalPayload()) != payload {
				t.Fatalf("resumed attempt did not complete with the original checkpoint and exact signal: %v; %v", resume, succeeded)
			}
			proof, err := space.RunCommand(ownerCtx, &workspacev1.RunCommandRequest{
				Namespace:   owner.Namespace,
				WorkspaceId: workspaceID,
				Argv: []string{"/bin/sh", "-ec", `test "$(cat /tmp/agent-board-waitpoint-resumed)" = "$1 $2"`,
					"resume-observer", run.GetRunId(), resume.GetId()},
			})
			mustWork(t, err)
			if proof.GetExitCode() != 0 {
				t.Fatalf("Workspace probe did not match Run %s and its resumed attempt %s", run.GetRunId(), resume.GetId())
			}
			t.Logf("Run %s resumed after service restart: guest verified checkpoint and signal over control TLS; matching attempt marker and successful exit observed", run.GetRunId())
			if split {
				t.Log("Split recovery also required Execution's distinct TLS links to Inbox (signal claim and ACK) and Workspace (guest dispatch); combined mode uses local calls")
			}

			_, err = inbox.Publish(ownerCtx, signal)
			mustWork(t, err)
			awaitLiveSignalAck(t, ownerCtx, inbox, owner.Namespace, subscription, signal.GetMessageId())
			conflict := &inboxv1.PublishRequest{Namespace: owner.Namespace, Topic: subscription, MessageId: signal.GetMessageId(), Payload: []byte(`{"changed":true}`)}
			if _, err := inbox.Publish(ownerCtx, conflict); status.Code(err) != codes.AlreadyExists {
				t.Fatalf("reusing a Message ID with a changed payload returned %v, want AlreadyExists", err)
			}
			audit, err = inbox.Claim(workerCtx, claim)
			mustWork(t, err)
			if audit.GetDelivery() != nil {
				t.Fatalf("duplicate Publish enqueued another audit delivery: %v", audit.GetDelivery())
			}
			replayed, err := execution.GetRun(ownerCtx, run)
			mustWork(t, err)
			replayedAttempts, err := execution.ListAttempts(ownerCtx, attempts)
			mustWork(t, err)
			if !proto.Equal(succeeded, replayed.GetRun()) || !proto.Equal(after, replayedAttempts) {
				t.Fatalf("duplicate Publish changed the completed Run or attempts: %v; %v", replayed.GetRun(), replayedAttempts)
			}
			t.Log("Identical Publish replay created no new claimable delivery and left the completed Run and attempt history unchanged (no forced redelivery)")
		})
	}
}

func awaitLiveSignalAck(t *testing.T, ctx context.Context, inbox inboxv1.InboxServiceClient, namespace, subscription, message string) {
	t.Helper()
	awaitLiveSandbox(t, ctx, "Inbox to acknowledge the signal", func() bool {
		page, err := inbox.ListPublicationDeliveries(ctx, &inboxv1.ListPublicationDeliveriesRequest{Namespace: namespace, MessageId: message})
		mustWork(t, err)
		var matching *inboxv1.PublicationDeliverySummary
		count := 0
		for _, delivery := range page.GetDeliveries() {
			if delivery.GetSubscriptionId() == subscription {
				count++
				matching = delivery
			}
		}
		if count != 1 || page.GetNextAfterDeliveryId() != "" {
			t.Fatalf("expected one signal delivery for %q: %v", subscription, page)
		}
		switch matching.GetState() {
		case "acked":
			return true
		case "pending":
			return false
		default:
			t.Fatalf("signal %q settled as %q; want acked", message, matching.GetState())
			return false
		}
	})
}

func startLiveControl(t *testing.T, binary, manifest string) *exec.Cmd {
	t.Helper()
	if category := app.CheckManifest(manifest, nil); category != "" {
		t.Fatalf("check manifest: %s", category)
	}
	process := exec.Command(binary, "start", "--manifest", manifest)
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
