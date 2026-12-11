package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestManagedExecutionAssignmentReceiver(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const namespace, another, workerA, workerB = "alpha", "beta", "worker-a", "worker-b"
	operator := identity.Principal{Kind: identity.User, SubjectID: "operator"}
	owner := identity.Principal{Kind: identity.User, SubjectID: "owner"}
	worker := identity.Principal{Kind: identity.Workload, SubjectID: workerA}
	operatorToken, ownerToken, workloadToken := strings.Repeat("o", 32), strings.Repeat("u", 32), strings.Repeat("w", 32)
	creds, err := auth.NewCredentials([]auth.Credential{{Token: operatorToken, Principal: operator}, {Token: ownerToken, Principal: owner}, {Token: workloadToken, Principal: worker}})
	mustWork(t, err)
	policy, err := identity.NewNamespaces(map[string]identity.Membership{
		namespace: {Members: []identity.Principal{operator, owner, worker}},
		another:   {Members: []identity.Principal{operator}},
	})
	mustWork(t, err)
	var outage atomic.Bool
	var revoked atomic.Bool
	var blockA atomic.Bool
	operatorDecision := func(_ context.Context, actor identity.Actor) (bool, error) {
		if outage.Load() {
			return false, execution.ErrAssignmentAuthorityUnavailable
		}
		return !revoked.Load() && actor.Namespace == namespace && actor.Principal == operator, nil
	}
	admit := func(_ context.Context, ns, ownerID, workload string) error {
		if outage.Load() {
			return execution.ErrAssignmentAuthorityUnavailable
		}
		if ns != namespace || ownerID != owner.SubjectID || (workload != workerB && (workload != workerA || blockA.Load())) {
			return execution.ErrAssignmentUnavailable
		}
		return nil
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "execution.sqlite")
	writeSplitTLSChain(t, dir, "assignment")
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "assignment-leaf.pem"), filepath.Join(dir, "assignment-key.pem"))
	mustWork(t, err)
	ca, err := os.ReadFile(filepath.Join(dir, "assignment-ca.pem"))
	mustWork(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid fixture CA")
	}
	start := func() (*executionstorage.WorkloadAssignmentStore, wire.ExecutionWorkloadAssignmentServiceClient, wire.ExecutionServiceClient, func()) {
		store, err := executionstorage.OpenInstalledSQLite(ctx, path)
		mustWork(t, err)
		taskService, assignmentService, err := execution.NewManagedWorkloadAssignmentServices(store, execution.Config{Runner: selectedFixtureRunner{}}, operatorDecision, admit)
		mustWork(t, err)
		server := configuredGRPC(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, creds, policy)
		grpctransport.RegisterManagedExecution(server, taskService, assignmentService)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		mustWork(t, err)
		go func() { _ = server.Serve(lis) }()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: roots, MinVersion: tls.VersionTLS12,
		})))
		mustWork(t, err)
		var closed bool
		closeServer := func() {
			if !closed {
				closed = true
				server.Stop()
				mustWork(t, conn.Close())
				mustWork(t, store.Close())
			}
		}
		t.Cleanup(closeServer)
		return store, wire.NewExecutionWorkloadAssignmentServiceClient(conn), wire.NewExecutionServiceClient(conn), closeServer
	}
	statusIs := func(err error, want codes.Code) {
		t.Helper()
		if status.Code(err) != want {
			t.Fatalf("status of %v = %s; want %s", err, status.Code(err), want)
		}
	}
	store, assignmentRPC, taskRPC, stop := start()
	admin, member, workload := rpcauth.Outgoing(ctx, operatorToken), rpcauth.Outgoing(ctx, ownerToken), rpcauth.Outgoing(ctx, workloadToken)
	checkTasks := func(want ...string) {
		t.Helper()
		list, err := taskRPC.ListTasks(member, &wire.ListTasksRequest{Namespace: namespace})
		mustWork(t, err)
		var got []string
		for _, item := range list.GetTasks() {
			got = append(got, item.GetId())
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) || list.GetNextPageToken() != "" {
			t.Fatalf("owner's Task inventory = %v (next page: %t); want exactly %v", got, list.GetNextPageToken() != "", want)
		}
	}
	get := &wire.GetWorkloadAssignmentRequest{Namespace: namespace, OwnerId: owner.SubjectID}
	set := &wire.SetWorkloadAssignmentRequest{Namespace: namespace, OwnerId: owner.SubjectID, WorkloadId: workerA, RequestId: "assign"}
	_, err = assignmentRPC.GetWorkloadAssignment(ctx, get)
	statusIs(err, codes.Unauthenticated)
	_, err = assignmentRPC.SetWorkloadAssignment(member, set)
	statusIs(err, codes.PermissionDenied)
	_, err = assignmentRPC.SetWorkloadAssignment(workload, set)
	statusIs(err, codes.PermissionDenied)
	set.Namespace = another
	_, err = assignmentRPC.SetWorkloadAssignment(admin, set)
	statusIs(err, codes.PermissionDenied)
	set.Namespace = namespace
	_, err = assignmentRPC.SetWorkloadAssignment(admin, set)
	statusIs(err, codes.InvalidArgument)
	before, err := assignmentRPC.GetWorkloadAssignment(admin, get)
	mustWork(t, err)
	if got := before.GetAssignment(); got.GetRevision() != 0 || got.GetWorkloadId() != "" || got.GetOwnerId() != owner.SubjectID {
		t.Fatalf("never-set assignment = %v", got)
	}
	task := &wire.CreateTaskRequest{Namespace: namespace, OperationId: "before-rotation", Spec: &wire.TaskSpec{
		WorkspaceId: "workspace", Argv: []string{"program"}, SignalSubscriptionId: "subscription-a",
		Schedule: &wire.Schedule{Kind: wire.ScheduleKind_SCHEDULE_KIND_MANUAL}, SignalPublisher: &wire.Publisher{Kind: "workload", SubjectId: "publisher"},
	}}
	_, err = taskRPC.CreateTask(member, task)
	statusIs(err, codes.FailedPrecondition)
	checkTasks()
	set.ExpectedRevision = new(int64(0))
	original, err := assignmentRPC.SetWorkloadAssignment(admin, set)
	mustWork(t, err)
	oldTask, err := taskRPC.CreateTask(member, task)
	mustWork(t, err)
	ownerActor := identity.Actor{Namespace: namespace, Principal: owner}
	pin, err := store.TaskInboxConsumer(ctx, ownerActor, oldTask.GetTask().GetId())
	mustWork(t, err)
	if pin != workerA {
		t.Fatalf("old Task pin = %q", pin)
	}
	oldID := oldTask.GetTask().GetId()
	blockA.Store(true)
	denied := proto.CloneOf(task)
	denied.OperationId, denied.Spec.SignalSubscriptionId = "denied-by-enrollment", "subscription-denied"
	_, err = taskRPC.CreateTask(member, denied)
	statusIs(err, codes.FailedPrecondition)
	checkTasks(oldID)

	rotation := proto.CloneOf(set)
	rotation.RequestId, rotation.WorkloadId, rotation.ExpectedRevision = "rotate", workerB, new(int64(1))
	_, err = assignmentRPC.SetWorkloadAssignment(admin, rotation)
	mustWork(t, err)
	stop()
	store, assignmentRPC, taskRPC, _ = start()
	outage.Store(true)
	_, err = assignmentRPC.SetWorkloadAssignment(admin, set)
	statusIs(err, codes.Unavailable)
	replayed, err := taskRPC.CreateTask(member, task)
	mustWork(t, err)
	if !proto.Equal(replayed, oldTask) {
		t.Fatalf("Task replay with unavailable enrollment = %v; want %v", replayed, oldTask)
	}
	task.OperationId, task.Spec.SignalSubscriptionId = "after-rotation", "subscription-b"
	_, err = taskRPC.CreateTask(member, task)
	statusIs(err, codes.Unavailable)
	checkTasks(oldID)
	outage.Store(false)
	revoked.Store(true)
	_, err = assignmentRPC.SetWorkloadAssignment(admin, set)
	statusIs(err, codes.PermissionDenied)
	revoked.Store(false)
	got, err := assignmentRPC.SetWorkloadAssignment(admin, set)
	mustWork(t, err)
	if !proto.Equal(got, original) || got.GetReceipt().GetAssignment().GetWorkloadId() != workerA {
		t.Fatalf("original receipt after rotation/reopen = %v; want %v", got, original)
	}
	changed := proto.CloneOf(set)
	changed.WorkloadId = workerB
	_, err = assignmentRPC.SetWorkloadAssignment(admin, changed)
	statusIs(err, codes.AlreadyExists)
	changed.RequestId = "stale"
	_, err = assignmentRPC.SetWorkloadAssignment(admin, changed)
	statusIs(err, codes.Aborted)
	fresh, err := taskRPC.CreateTask(member, task)
	mustWork(t, err)
	pin, err = store.TaskInboxConsumer(ctx, ownerActor, fresh.GetTask().GetId())
	mustWork(t, err)
	if pin != workerB {
		t.Fatalf("fresh Task was not pinned to new workload: %q", pin)
	}
	freshID := fresh.GetTask().GetId()
	checkTasks(oldID, freshID)
	clear := &wire.ClearWorkloadAssignmentRequest{Namespace: namespace, OwnerId: owner.SubjectID, RequestId: "clear", ExpectedRevision: new(int64(2))}
	cleared, err := assignmentRPC.ClearWorkloadAssignment(admin, clear)
	mustWork(t, err)
	getResult, err := assignmentRPC.GetWorkloadAssignment(admin, get)
	mustWork(t, err)
	if receipt := cleared.GetReceipt(); receipt.GetAction() != wire.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_CLEAR || receipt.GetAssignment().GetRevision() != 3 || receipt.GetAssignment().GetWorkloadId() != "" || !proto.Equal(receipt.GetAssignment(), getResult.GetAssignment()) {
		t.Fatalf("Clear not reflected by authoritative Get: receipt=%v get=%v", receipt, getResult)
	}
	afterClear := proto.CloneOf(task)
	afterClear.OperationId, afterClear.Spec.SignalSubscriptionId = "after-clear", "subscription-after-clear"
	_, err = taskRPC.CreateTask(member, afterClear)
	statusIs(err, codes.FailedPrecondition)
	checkTasks(oldID, freshID)
}
