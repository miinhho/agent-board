package integration

import (
	"context"
	"crypto/tls"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/apptest"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func TestSelectedSplitInboxRedeliveryAfterLostExecutionAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	dir := t.TempDir()
	authority, err := accessstorage.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, authority.Close()) })
	admin := apptest.BootstrapAuthority(t, authority)
	const ns, sub, message = "red", "events", "signal"
	_, err = authority.CreateNamespace(ctx, admin, "namespace", ns)
	mustWork(t, err)
	user := apptest.AddPrincipal(t, authority, admin, "publisher", identity.User, ns, access.Member)
	worker := apptest.AddPrincipal(t, authority, admin, "worker", identity.Workload, ns, access.Member)
	issue := func(p identity.Principal) string {
		t.Helper()
		issued, err := authority.IssueCredential(ctx, admin, "token-"+p.SubjectID, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: p.SubjectID}, nil
		})
		mustWork(t, err)
		return issued.Bearer
	}
	userBearer, workerBearer := issue(user), issue(worker)

	certs := inboxAuthorityTLS(t)
	private, err := grpctransport.NewInboxAdmissionServer(authority, certs.accessServer, certs.enrolled.Leaf)
	mustWork(t, err)
	privateAddr, _ := apptest.ServeRPC(t, private)
	decisions, err := grpctransport.NewInboxAdmissionClient(privateAddr, authority.AuthorityID(), &tls.Config{
		RootCAs: certs.roots, ServerName: "access.test", Certificates: []tls.Certificate{certs.enrolled},
	})
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, decisions.Close()) })
	inboxPath, executionPath := filepath.Join(dir, "inbox.sqlite"), filepath.Join(dir, "execution.sqlite")
	owner := identity.Actor{Namespace: ns, Principal: user}
	consumer := identity.Actor{Namespace: ns, Principal: worker}
	var taskID string
	start := func(dropBeforeCommit bool) (*execution.Service, inboxv1.InboxServiceClient, <-chan *inboxv1.Lease, func()) {
		t.Helper()
		inboxStore, err := inboxstorage.OpenSQLite(ctx, inboxPath)
		mustWork(t, err)
		server, _, err := grpctransport.NewInboxServer(certs.inboxServer, inboxStore, 500*time.Millisecond, authority.AuthorityID(), decisions)
		mustWork(t, err)
		addr, stopInbox := apptest.ServeRPC(t, server)
		settlement := make(chan *inboxv1.Lease, 1)
		var committedAck atomic.Bool
		var svc *execution.Service
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: certs.roots, ServerName: "inbox.test"})),
			grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				ack, ok := req.(*inboxv1.AckRequest)
				if !ok {
					return invoke(ctx, method, req, reply, conn, opts...)
				}
				if dropBeforeCommit {
					ids, next, err := svc.ListRunIDs(ctx, owner, taskID, "", 2)
					if err != nil || len(ids) != 1 || next != "" {
						t.Errorf("Execution attempted the Inbox ACK before its Run was visible: ids=%v next=%q err=%v", ids, next, err)
					}
				}
				if !dropBeforeCommit {
					if err := invoke(ctx, method, req, reply, conn, opts...); err != nil {
						return err
					}
					// Fence any next poll before releasing the final ACK witness.
					committedAck.Store(true)
				}
				select {
				case settlement <- ack.GetLease():
				default:
				}
				if dropBeforeCommit {
					return status.Error(codes.Unavailable, "fixture dropped ACK before it reached Inbox")
				}
				return status.Error(codes.Unavailable, "fixture dropped the response to a committed ACK")
			}))
		mustWork(t, err)
		client := inboxv1.NewInboxServiceClient(conn)
		executionStore, err := executionstorage.OpenSQLiteStore(ctx, executionPath)
		mustWork(t, err)
		svc, err = execution.NewService(executionStore, execution.Config{Runner: selectedFixtureRunner{}, DecodeSignal: execution.DecodeInboxSignal,
			InboxFor: func(a identity.Actor) execution.Inbox {
				if a != owner || committedAck.Load() {
					return nil
				}
				return grpctransport.NewInboxClient(client, consumer, workerBearer)
			},
		})
		mustWork(t, err)
		stop := sync.OnceFunc(func() {
			shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			mustWork(t, svc.Stop(shutdown))
			mustWork(t, svc.Close())
			mustWork(t, conn.Close())
			stopInbox()
			mustWork(t, inboxStore.Close())
		})
		t.Cleanup(stop)
		return svc, client, settlement, stop
	}
	await := func(settlements <-chan *inboxv1.Lease) *inboxv1.Lease {
		t.Helper()
		select {
		case lease := <-settlements:
			return lease
		case <-ctx.Done():
			t.Fatal("Execution did not attempt the scoped Inbox ACK")
			return nil
		}
	}
	first, client, settlements, stop := start(true)
	_, err = client.Subscribe(rpcauth.Outgoing(ctx, workerBearer), &inboxv1.SubscribeRequest{Namespace: ns, Topic: sub, SubscriptionId: sub})
	mustWork(t, err)
	task, err := first.CreateTask(ctx, owner, "task", execution.TaskSpec{WorkspaceID: "workspace", Argv: []string{"program"}, MaxFailures: 1,
		Schedule: execution.Schedule{Kind: execution.ScheduleEvent}, SignalSubscriptionID: sub, SignalPublisher: user})
	mustWork(t, err)
	taskID = task.ID
	_, err = client.Publish(rpcauth.Outgoing(ctx, userBearer), &inboxv1.PublishRequest{Namespace: ns, Topic: sub, MessageId: message, Payload: []byte(`{"payload":{"signal":1}}`)})
	mustWork(t, err)
	mustWork(t, first.Start(ctx))
	old := await(settlements)
	inspect := func(svc *execution.Service) string {
		t.Helper()
		ids, next, err := svc.ListRunIDs(ctx, owner, task.ID, "", 2)
		mustWork(t, err)
		if len(ids) != 1 || next != "" {
			t.Fatalf("signal produced the wrong Runs: %v next=%q", ids, next)
		}
		db := selectedFixtureDB(t, executionPath)
		var count int
		var runID string
		err = db.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(MAX(run_id), '') FROM execution_receipts WHERE task_id = ? AND message_id = ?`, task.ID, message).Scan(&count, &runID)
		mustWork(t, err)
		if count != 1 || !slices.Equal(ids, []string{runID}) {
			t.Fatalf("committed receipts = %d for Run %q; observed Runs %v", count, runID, ids)
		}
		return runID
	}
	runID := inspect(first)
	stop()

	restarted, client, settlements, _ := start(false)
	mustWork(t, restarted.Start(ctx))
	fresh := await(settlements)
	mustWork(t, restarted.Stop(ctx))
	if fresh.GetDeliveryId() != old.GetDeliveryId() || fresh.GetToken() == old.GetToken() {
		t.Fatalf("redelivery did not replace the lease for the original delivery: %v", fresh)
	}
	if got := inspect(restarted); got != runID {
		t.Fatalf("redelivery created Run %q, want original %q", got, runID)
	}
	_, err = client.Ack(rpcauth.Outgoing(ctx, workerBearer), &inboxv1.AckRequest{Namespace: ns, Lease: old})
	assertInboxCode(t, err, codes.FailedPrecondition)
	awaitSignalAck(t, ctx, inboxPath, ns, sub, message)
	_, err = client.Ack(rpcauth.Outgoing(ctx, workerBearer), &inboxv1.AckRequest{Namespace: ns, Lease: fresh})
	assertInboxCode(t, err, codes.FailedPrecondition)
	next, err := client.Claim(rpcauth.Outgoing(ctx, workerBearer), &inboxv1.ClaimRequest{Namespace: ns, SubscriptionId: sub})
	mustWork(t, err)
	if next.GetDelivery() != nil {
		t.Fatalf("lost ACK response reopened an already settled delivery: %v", next)
	}
}

type selectedFixtureRunner struct{}

func (selectedFixtureRunner) Run(context.Context, execution.AttemptInput) (execution.Outcome, error) {
	return execution.Outcome{}, nil
}

func (selectedFixtureRunner) StopClaim(context.Context, execution.CommandStopClaim) (bool, error) {
	return false, errors.New("unexpected command stop in Inbox fixture")
}
