package integration

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"errors"
	"log/slog"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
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
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	pairv1 "github.com/miinhho/agent-board/internal/transport/grpc/wire/executiondecisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const managedSignal = `{"payload":{"event":1}}`

func TestManagedInboxDecisionFences(t *testing.T) {
	testManagedInboxDecisionFences(t, "")
}

func TestManagedInboxServerStores(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			t.Run("decision_fences", func(t *testing.T) { testManagedInboxDecisionFences(t, driver) })
			t.Run("exact_scope", func(t *testing.T) { testManagedInboxChoosesExactTaskConsumerAcrossNamespaces(t, driver) })
			t.Run("redelivery", func(t *testing.T) { testManagedInboxExactReceiptSurvivesAckLossAndRestart(t, driver) })
			t.Run("original_claimant", func(t *testing.T) { testManagedInboxSettlesWithOriginalClaimantAfterReceipt(t, driver) })
		})
	}
}

func testManagedInboxDecisionFences(t *testing.T, driver string) {
	for _, tc := range []struct {
		name, hold, change, payload string
		wantClaims, wantRejects     int32
	}{
		{name: "old_durable_pin", change: "replace", payload: managedSignal},
		{name: "valid_wrong_bearer", change: "wrong_bearer", payload: managedSignal},
		{name: "authority_outage", change: "outage", payload: managedSignal},
		{name: "clear_before_claim_fence", hold: "before_claim", change: "clear", payload: managedSignal},
		{name: "reassigned_while_claim_held", hold: "claim", change: "replace", payload: managedSignal, wantClaims: 1},
		{name: "owner_removed_while_claim_held", hold: "claim", change: "remove_owner", payload: managedSignal, wantClaims: 1},
		{name: "owner_removed_on_malformed_claim", hold: "claim", change: "remove_owner", payload: "{", wantClaims: 1},
		{name: "stale_revision_during_receipt", hold: "after_claim", change: "aba", payload: managedSignal, wantClaims: 1},
		{name: "stale_revision_during_reject", hold: "after_claim", change: "aba", payload: "{", wantClaims: 1},
		{name: "current_worker_rejects_malformed", payload: "{", wantClaims: 1, wantRejects: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newManagedPollFixture(t, driver, time.Minute)
			f.publish(tc.payload)
			var claims, acks, rejects, decisions atomic.Int32
			held, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			pause := func(ctx context.Context) error {
				close(held)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			var claimed *inboxv1.Lease
			pairHook := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				err := invoke(ctx, method, req, reply, cc, opts...)
				if err == nil {
					n := decisions.Add(1)
					if (tc.hold == "before_claim" && n == 1) || (tc.hold == "after_claim" && n == 2) {
						return pause(ctx)
					}
				}
				return err
			}
			inboxHook := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				switch request := req.(type) {
				case *inboxv1.ClaimRequest:
					claims.Add(1)
					if request.GetNamespace() != f.owner.Namespace || request.GetSubscriptionId() != "events" {
						return errors.New("claim used the wrong Task binding")
					}
					err := invoke(ctx, method, req, reply, cc, opts...)
					if err == nil {
						claimed = reply.(*inboxv1.ClaimResponse).GetDelivery().GetLease()
						if claimed != nil && tc.hold == "claim" {
							return pause(ctx)
						}
					}
					return err
				case *inboxv1.AckRequest:
					acks.Add(1)
				case *inboxv1.RejectRequest:
					rejects.Add(1)
					if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
						return err
					}
					return status.Error(codes.Unavailable, "fixture lost the committed Reject response")
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			service, reports, stop := f.openPoll(pairHook, inboxHook, tc.change == "wrong_bearer")
			change := func() {
				switch tc.change {
				case "replace", "aba":
					f.assign(f.workerB.SubjectID)
					if tc.change == "aba" {
						f.assign(f.workerA.SubjectID)
					}
				case "clear":
					f.assign("")
				case "remove_owner":
					_, err := f.authority.RemoveAssignment(f.ctx, f.admin, "remove-owner", f.owner.Principal, f.owner.Namespace)
					mustWork(t, err)
				case "outage":
					f.stopPair()
				}
			}
			if tc.hold == "" {
				change()
			}
			mustWork(t, service.Start(f.ctx))
			if tc.hold != "" {
				apptest.Await(t, f.ctx, held)
				change()
				unblock()
			}
			report := apptest.Await(t, f.ctx, reports)
			if strings.Contains(report, "deadline") || strings.Contains(report, "context canceled") {
				t.Fatalf("poll was not completed by the intended decision: %s", report)
			}
			stop()
			if claims.Load() != tc.wantClaims || acks.Load() != 0 || rejects.Load() != tc.wantRejects {
				t.Fatalf("Claim/Ack/Reject = %d/%d/%d, want %d/0/%d", claims.Load(), acks.Load(), rejects.Load(), tc.wantClaims, tc.wantRejects)
			}
			f.assertEffect(0, "")
			f.assertDelivery(claimed, tc.wantRejects > 0)
		})
	}
}

func TestManagedInboxChoosesExactTaskConsumerAcrossNamespaces(t *testing.T) {
	testManagedInboxChoosesExactTaskConsumerAcrossNamespaces(t, "")
}

func testManagedInboxChoosesExactTaskConsumerAcrossNamespaces(t *testing.T, driver string) {
	f := newManagedPollFixture(t, driver, time.Minute)
	blue := f.owner
	blue.Namespace = "blue"
	_, err := f.authority.SetAssignment(f.ctx, f.admin, "blue-owner", blue.Principal, blue.Namespace, access.Member)
	mustWork(t, err)
	other := identity.Actor{Namespace: "red", Principal: apptest.AddPrincipal(t, f.authority, f.admin, "other-owner", identity.User, "red", access.Member)}
	f.assignOwner(blue, f.workerA.SubjectID, 0)
	f.assignOwner(other, f.workerB.SubjectID, 0)
	_, err = f.manual.Subscribe(rpcauth.Outgoing(f.ctx, f.tokenA), &inboxv1.SubscribeRequest{Namespace: "blue", Topic: "events", SubscriptionId: "events"})
	mustWork(t, err)
	_, err = f.manual.Subscribe(rpcauth.Outgoing(f.ctx, f.tokenB), &inboxv1.SubscribeRequest{Namespace: "red", Topic: "events", SubscriptionId: "other"})
	mustWork(t, err)
	service, _, stop := f.openPoll(nil, nil, false)
	blueTask := f.createTask(service, blue, "events")
	otherTask := f.createTask(service, other, "other")
	stop()
	f.publish(managedSignal)
	_, err = f.manual.Publish(rpcauth.Outgoing(f.ctx, f.userToken),
		&inboxv1.PublishRequest{Namespace: "blue", Topic: "events", MessageId: "signal", Payload: []byte(managedSignal)})
	mustWork(t, err)
	_, err = f.authority.RemoveAssignment(f.ctx, f.admin, "remove-blue-owner", blue.Principal, "blue")
	mustWork(t, err)

	acks := make(chan string, 2)
	var wrongClaims atomic.Int32
	service, reports, stop := f.openPoll(nil, func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if claim, ok := req.(*inboxv1.ClaimRequest); ok {
			md, _ := metadata.FromOutgoingContext(ctx)
			values := md.Get(grpctransport.InboxExpectedWorkload)
			want := f.workerA.SubjectID
			if claim.GetSubscriptionId() == "other" {
				want = f.workerB.SubjectID
			}
			if claim.GetNamespace() != "red" || len(values) != 1 || values[0] != want {
				wrongClaims.Add(1)
			}
		}
		if err := invoke(ctx, method, req, reply, conn, opts...); err != nil {
			return err
		}
		if ack, ok := req.(*inboxv1.AckRequest); ok {
			acks <- ack.GetLease().GetSubscriptionId()
		}
		return nil
	}, false)
	mustWork(t, service.Start(f.ctx))
	seen := map[string]bool{}
	for range 2 {
		seen[apptest.Await(t, f.ctx, acks)] = true
	}
	report := apptest.Await(t, f.ctx, reports)
	stop()
	if wrongClaims.Load() != 0 || !seen["events"] || !seen["other"] || !strings.Contains(report, blueTask.ID) {
		t.Fatalf("unexpected cross-scope claims or denial: wrong=%d acks=%v report=%s", wrongClaims.Load(), seen, report)
	}
	f.assertEffectFor(f.task, 1, "")
	f.assertEffectFor(otherTask, 1, "")
	f.assertEffectFor(blueTask, 0, "")
}

func TestGuardedManagedInboxRefreshDoesNotStarveNewBinding(t *testing.T) {
	f := newManagedPollFixture(t, "", time.Minute, func(f *managedPollFixture) {
		f.executionPath = filepath.Join(filepath.Dir(f.executionPath), "execution", "execution.sqlite")
		guard, err := sqlitestate.Hold(f.executionPath)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, guard.Close()) })
	})
	subscribe := func(name string) {
		t.Helper()
		_, err := f.manual.Subscribe(rpcauth.Outgoing(f.ctx, f.tokenA), &inboxv1.SubscribeRequest{
			Namespace: f.owner.Namespace, Topic: "events", SubscriptionId: name,
		})
		mustWork(t, err)
	}
	for _, name := range []string{"old-1", "old-2", "old-3", "old-4", "fresh"} {
		subscribe(name)
	}
	f.publish(managedSignal)

	type heldClaim struct {
		release chan struct{}
		done    <-chan struct{}
	}
	started := make(chan heldClaim, 4)
	acked := make(chan *inboxv1.Lease, 1)
	var held atomic.Int32
	service, _, stop := f.openPoll(nil, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
			return err
		}
		switch request := req.(type) {
		case *inboxv1.ClaimRequest:
			if request.GetSubscriptionId() != "fresh" && reply.(*inboxv1.ClaimResponse).GetDelivery() != nil && held.Add(1) <= 4 {
				release := make(chan struct{})
				started <- heldClaim{release, ctx.Done()}
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		case *inboxv1.AckRequest:
			if request.GetLease().GetSubscriptionId() == "fresh" {
				acked <- request.GetLease()
			}
		}
		return nil
	}, false, func(cfg *execution.Config) { cfg.ExclusiveDispatch = true })
	defer stop()
	create := func(name string) execution.Task {
		t.Helper()
		task, err := service.CreateTask(f.ctx, f.owner, name, execution.TaskSpec{
			WorkspaceID: "workspace", Argv: []string{"unused"}, Schedule: execution.Schedule{Kind: execution.ScheduleEvent},
			SignalSubscriptionID: name, SignalPublisher: f.owner.Principal,
		})
		mustWork(t, err)
		return task
	}
	for _, name := range []string{"old-1", "old-2", "old-3", "old-4"} {
		create(name)
	}
	mustWork(t, service.Start(f.ctx))
	slow := apptest.Await(t, f.ctx, started)
	var others [3]heldClaim
	for i := range others {
		others[i] = apptest.Await(t, f.ctx, started)
	}
	fresh := create("fresh")
	for _, claim := range others {
		close(claim.release)
	}
	lease := apptest.Await(t, f.ctx, acked)
	select {
	case <-slow.done:
		t.Fatal("new binding did not settle while the slow claim was still held")
	default:
	}
	f.assertEffectFor(fresh, 1, "")
	f.assertInboxState("acked", lease)
	close(slow.release)
}

func TestManagedInboxExactReceiptSurvivesAckLossAndRestart(t *testing.T) {
	testManagedInboxExactReceiptSurvivesAckLossAndRestart(t, "")
}

func testManagedInboxExactReceiptSurvivesAckLossAndRestart(t *testing.T, driver string) {
	f := newManagedPollFixture(t, driver, 600*time.Millisecond)
	f.publish(managedSignal)
	start := func(drop bool) (*inboxv1.Lease, func()) {
		settlement := make(chan *inboxv1.Lease, 1)
		service, reports, stop := f.openPoll(nil, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			ack, isAck := req.(*inboxv1.AckRequest)
			if !isAck {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			if !drop {
				if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
					return err
				}
			}
			settlement <- ack.GetLease()
			return status.Error(codes.Unavailable, "fixture lost ACK")
		}, false)
		mustWork(t, service.Start(f.ctx))
		lease := apptest.Await(t, f.ctx, settlement)
		apptest.Await(t, f.ctx, reports)
		return lease, stop
	}
	old, stop := start(true)
	run := f.assertEffect(1, "")
	f.assertDelivery(old, false)
	stop()
	f.reopenInbox()
	// The original worker stays selected; the lease clock, not a replacement
	// credential or an invented token, makes the delivery claimable again.
	f.waitLeaseExpiry(old.GetExpiresAt().AsTime())
	fresh, stop := start(false)
	stop()
	if fresh.GetDeliveryId() != old.GetDeliveryId() || fresh.GetToken() == old.GetToken() {
		t.Fatalf("unexpected redelivery lease: got %v from %v", fresh, old)
	}
	f.assertEffect(1, run)
	_, err := f.manual.Ack(rpcauth.Outgoing(f.ctx, f.tokenA), &inboxv1.AckRequest{Namespace: "red", Lease: old})
	assertInboxCode(t, err, codes.FailedPrecondition)
	f.assertInboxState("acked", fresh)
	next, err := f.manual.Claim(rpcauth.Outgoing(f.ctx, f.tokenA), &inboxv1.ClaimRequest{Namespace: "red", SubscriptionId: "events"})
	mustWork(t, err)
	if next.GetDelivery() != nil {
		t.Fatal("lost second ACK response reopened the settled delivery")
	}
}

func TestManagedInboxSettlesWithOriginalClaimantAfterReceipt(t *testing.T) {
	testManagedInboxSettlesWithOriginalClaimantAfterReceipt(t, "")
}

func testManagedInboxSettlesWithOriginalClaimantAfterReceipt(t *testing.T, driver string) {
	f := newManagedPollFixture(t, driver, time.Minute)
	f.publish(managedSignal)
	held, release := make(chan *inboxv1.AckRequest, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	service, reports, stop := f.openPoll(nil, func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ack, ok := req.(*inboxv1.AckRequest)
		if !ok {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		held <- ack
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "fixture lost committed original ACK")
	}, false)
	mustWork(t, service.Start(f.ctx))
	ack := apptest.Await(t, f.ctx, held)
	run := f.assertEffect(1, "")
	f.assertDelivery(ack.GetLease(), false)
	f.assign(f.workerB.SubjectID)
	unblock()
	report := apptest.Await(t, f.ctx, reports)
	stop()
	if !strings.Contains(report, "fixture lost committed original ACK") {
		t.Fatalf("original claimant did not commit ACK: %s", report)
	}
	f.assertInboxState("acked", ack.GetLease())
	f.assertEffect(1, run)
}

// A failure is observed after the exact single poll leaves its receipt/settlement path.
type managedPollReports chan string

func (w managedPollReports) Write(p []byte) (int, error) {
	s := string(p)
	if strings.Contains(s, "consume execution signal") {
		select {
		case w <- s:
		default:
		}
	}
	return len(p), nil
}

type managedPollFixture struct {
	t                                             *testing.T
	ctx                                           context.Context
	authority                                     *access.Store
	admin, userToken, tokenA, tokenB              string
	owner                                         identity.Actor
	driver                                        string
	workerA, workerB                              identity.Principal
	certs                                         inboxTLSFixture
	decisions                                     *grpctransport.InboxAdmissionClient
	pairAddr, inboxAddr, inboxPath, executionPath string
	stopPair, stopInbox                           func()
	manual                                        inboxv1.InboxServiceClient
	task                                          execution.Task
	leaseDuration                                 time.Duration
	revision                                      execution.AssignmentRevision
}

func newManagedPollFixture(t *testing.T, driver string, leaseDuration time.Duration, opts ...func(*managedPollFixture)) *managedPollFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	t.Cleanup(cancel)
	dir := t.TempDir()
	inboxPath, executionPath := filepath.Join(dir, "inbox.sqlite"), filepath.Join(dir, "execution.sqlite")
	if driver != "" {
		inboxPath, executionPath = dbtest.DSN(t, driver), dbtest.DSN(t, driver)
	}
	f := &managedPollFixture{t: t, ctx: ctx, certs: inboxAuthorityTLS(t), driver: driver,
		inboxPath: inboxPath, executionPath: executionPath, leaseDuration: leaseDuration}
	for _, opt := range opts {
		opt(f)
	}
	var err error
	f.authority, err = accessstorage.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, f.authority.Close()) })
	f.admin = apptest.BootstrapAuthority(t, f.authority)
	for _, ns := range []string{"red", "blue"} {
		_, err = f.authority.CreateNamespace(ctx, f.admin, "create-"+ns, ns)
		mustWork(t, err)
	}
	f.owner = identity.Actor{Namespace: "red", Principal: apptest.AddPrincipal(t, f.authority, f.admin, "owner", identity.User, "red", access.Member)}
	f.workerA = apptest.AddPrincipal(t, f.authority, f.admin, "worker-a", identity.Workload, "red", access.Member)
	f.workerB = apptest.AddPrincipal(t, f.authority, f.admin, "worker-b", identity.Workload, "red", access.Member)
	_, err = f.authority.SetAssignment(ctx, f.admin, "blue-worker", f.workerA, "blue", access.Member)
	mustWork(t, err)
	issue := func(p identity.Principal) string {
		out, err := f.authority.IssueCredential(ctx, f.admin, "token-"+p.SubjectID, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: p.SubjectID}, nil
		})
		mustWork(t, err)
		return out.Bearer
	}
	f.userToken, f.tokenA, f.tokenB = issue(f.owner.Principal), issue(f.workerA), issue(f.workerB)
	inboxDecision, err := grpctransport.NewInboxAdmissionServer(f.authority, f.certs.accessServer, f.certs.enrolled.Leaf)
	mustWork(t, err)
	inboxDecisionAddr, _ := apptest.ServeRPC(t, inboxDecision)
	f.decisions, err = grpctransport.NewInboxAdmissionClient(inboxDecisionAddr, f.authority.AuthorityID(), &tls.Config{RootCAs: f.certs.roots, ServerName: "access.test", Certificates: []tls.Certificate{f.certs.enrolled}})
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, f.decisions.Close()) })
	// This fixture leaf is not enrolled for the Inbox Access endpoint.
	pairDecision, err := grpctransport.NewExecutionAdmissionServer(f.authority, f.certs.accessServer, f.certs.unenrolled.Leaf)
	mustWork(t, err)
	f.pairAddr, f.stopPair = apptest.ServeRPC(t, pairDecision)
	f.reopenInbox()
	_, err = f.manual.Subscribe(rpcauth.Outgoing(ctx, f.tokenA), &inboxv1.SubscribeRequest{Namespace: "red", Topic: "events", SubscriptionId: "events"})
	mustWork(t, err)
	f.assign(f.workerA.SubjectID)
	service, _, stop := f.openPoll(nil, nil, false)
	f.task = f.createTask(service, f.owner, "events")
	stop()
	return f
}

func (f *managedPollFixture) publish(payload string) {
	f.t.Helper()
	_, err := f.manual.Publish(rpcauth.Outgoing(f.ctx, f.userToken), &inboxv1.PublishRequest{Namespace: "red", Topic: "events", MessageId: "signal", Payload: []byte(payload)})
	mustWork(f.t, err)
}

func (f *managedPollFixture) reopenInbox() {
	f.t.Helper()
	if f.stopInbox != nil {
		f.stopInbox()
	}
	var store interface {
		inbox.Store
		Close() error
	}
	var err error
	if f.driver == "" {
		store, err = inboxstorage.OpenSQLite(f.ctx, f.inboxPath)
	} else {
		store, err = inboxstorage.OpenServerStore(f.ctx, f.driver, f.inboxPath)
	}
	mustWork(f.t, err)
	server, _, err := grpctransport.NewInboxServer(f.certs.inboxServer, store, f.leaseDuration, f.authority.AuthorityID(), f.decisions)
	mustWork(f.t, err)
	var stop func()
	f.inboxAddr, stop = apptest.ServeRPC(f.t, server)
	conn := f.dial(f.inboxAddr, "inbox.test", nil, nil)
	f.manual = inboxv1.NewInboxServiceClient(conn)
	f.stopInbox = sync.OnceFunc(func() { stop(); mustWork(f.t, store.Close()) })
	f.t.Cleanup(f.stopInbox)
}

func (f *managedPollFixture) dial(addr, name string, certs []tls.Certificate, hook grpc.UnaryClientInterceptor) *grpc.ClientConn {
	f.t.Helper()
	opts := []grpc.DialOption{grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: f.certs.roots, ServerName: name, Certificates: certs}))}
	if hook != nil {
		opts = append(opts, grpc.WithUnaryInterceptor(hook))
	}
	conn, err := grpc.NewClient(addr, opts...)
	mustWork(f.t, err)
	f.t.Cleanup(func() { mustWork(f.t, conn.Close()) })
	return conn
}

func (f *managedPollFixture) openPoll(pairHook, inboxHook grpc.UnaryClientInterceptor, wrongBearer bool, opts ...func(*execution.Config)) (*execution.Service, <-chan string, func()) {
	f.t.Helper()
	pair := pairv1.NewExecutionAdmissionClient(f.dial(f.pairAddr, "access.test", []tls.Certificate{f.certs.unenrolled}, pairHook))
	peer := inboxv1.NewInboxServiceClient(f.dial(f.inboxAddr, "inbox.test", nil, inboxHook))
	binding := f.binder(pair, peer, wrongBearer)
	reports := make(managedPollReports, 1)
	store, err := f.openExecutionStore()
	mustWork(f.t, err)
	cfg := execution.Config{
		Runner: selectedFixtureRunner{}, PollInterval: time.Hour, DecodeSignal: execution.DecodeInboxSignal, ManagedInboxFor: binding,
		Logger: slog.New(slog.NewTextHandler(reports, nil)),
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	service, _, err := execution.NewManagedWorkloadAssignmentServices(store, cfg, f.operator, f.admitAssignment)
	mustWork(f.t, err)
	stop := sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		mustWork(f.t, service.Stop(ctx))
		mustWork(f.t, service.Close())
	})
	f.t.Cleanup(stop)
	return service, reports, stop
}

func (f *managedPollFixture) binder(pair pairv1.ExecutionAdmissionClient, peer inboxv1.InboxServiceClient, wrong bool) func(context.Context, execution.InboxBinding, string) (execution.ManagedInboxConsumer, error) {
	authority := f.authority.AuthorityID()
	source := testExecutionPair{rpc: pair, authority: authority}
	return execution.BindManagedInbox(func(actor identity.Actor, token string) execution.Inbox {
		return grpctransport.NewInboxClient(peer, actor, token)
	}, func(_ context.Context, actor identity.Actor) (string, error) {
		if (actor.Namespace != "red" && actor.Namespace != "blue") || actor.Kind != identity.Workload {
			return "", execution.ErrUnauthorized
		}
		switch actor.Principal {
		case f.workerA:
			if !wrong {
				return f.tokenA, nil
			}
			return f.tokenB, nil
		case f.workerB:
			return f.tokenB, nil
		default:
			return "", execution.ErrUnauthorized
		}
	}, func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		return execution.AdmitWorkloadPair(ctx, source, authority, token, owner, workload)
	})
}

type testExecutionPair struct {
	rpc       pairv1.ExecutionAdmissionClient
	authority string
}

func (p testExecutionPair) AdmitExecutionPair(ctx context.Context, token, namespace, owner, workload string) (access.ExecutionPairAdmission, error) {
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(grpctransport.AuthorityIDHeader, p.authority, "authorization", "Bearer "+token))
	result, err := p.rpc.AdmitPair(ctx, &decisionv1.AdmitPairRequest{Namespace: namespace, OwnerId: owner, ExpectedWorkloadId: workload})
	return access.ExecutionPairAdmission{AuthorityID: result.GetAuthorityId(), Namespace: result.GetNamespace(),
		OwnerID: result.GetOwnerId(), WorkloadID: result.GetWorkloadId()}, grpctransport.DecodeAccessDecisionError(err)
}

func (f *managedPollFixture) operator(_ context.Context, actor identity.Actor) (bool, error) {
	return actor.Kind == identity.User, nil // Operator authorization is a different lane.
}

func (f *managedPollFixture) admitAssignment(ctx context.Context, ns, owner, worker string) error {
	// Task setup uses the real private Access decision, separately from poll barriers.
	bearer := f.tokenA
	if worker == f.workerB.SubjectID {
		bearer = f.tokenB
	}
	_, err := f.authority.AdmitExecutionPair(ctx, bearer, ns, owner, worker)
	return err
}

func (f *managedPollFixture) assign(worker string) {
	f.revision = f.assignOwner(f.owner, worker, f.revision)
}

func (f *managedPollFixture) assignOwner(owner identity.Actor, worker string, revision execution.AssignmentRevision) execution.AssignmentRevision {
	f.t.Helper()
	store, err := f.openExecutionStore()
	mustWork(f.t, err)
	defer func() { mustWork(f.t, store.Close()) }()
	service, err := execution.NewWorkloadAssignmentService(store, f.operator, f.admitAssignment)
	mustWork(f.t, err)
	request := "assignment-" + strconv.FormatUint(uint64(revision), 10)
	var receipt execution.WorkloadAssignmentReceipt
	if worker == "" {
		receipt, err = service.ClearWorkloadAssignment(f.ctx, owner, execution.ClearWorkloadAssignmentRequest{RequestID: request, OwnerID: owner.SubjectID, ExpectedRevision: &revision})
	} else {
		receipt, err = service.SetWorkloadAssignment(f.ctx, owner, execution.SetWorkloadAssignmentRequest{RequestID: request, OwnerID: owner.SubjectID, WorkloadID: worker, ExpectedRevision: &revision})
	}
	mustWork(f.t, err)
	return receipt.Assignment.Revision
}

type pollFixtureDatabase struct{ driver, dsn string }

func (db pollFixtureDatabase) Driver() string { return db.driver }

func (db pollFixtureDatabase) Open(ctx context.Context) (*sql.DB, error) {
	return serverdb.Open(ctx, db.driver, db.dsn)
}

func (f *managedPollFixture) openExecutionStore() (*executionstorage.WorkloadAssignmentStore, error) {
	if f.driver == "" {
		return executionstorage.OpenInstalledSQLite(f.ctx, f.executionPath)
	}
	return executionstorage.OpenInstalledServer(f.ctx, pollFixtureDatabase{f.driver, f.executionPath})
}

func (f *managedPollFixture) assertEffect(count int, expectedRun string) string {
	f.t.Helper()
	return f.assertEffectFor(f.task, count, expectedRun)
}

func (f *managedPollFixture) createTask(service *execution.Service, owner identity.Actor, subscription string) execution.Task {
	f.t.Helper()
	task, err := service.CreateTask(f.ctx, owner, "task", execution.TaskSpec{WorkspaceID: "workspace", Argv: []string{"unused"},
		Schedule: execution.Schedule{Kind: execution.ScheduleEvent}, SignalSubscriptionID: subscription, SignalPublisher: f.owner.Principal})
	mustWork(f.t, err)
	return task
}

func (f *managedPollFixture) assertEffectFor(task execution.Task, count int, expectedRun string) string {
	f.t.Helper()
	db := f.reader(f.executionPath)
	defer func() { mustWork(f.t, db.Close()) }()
	taskID := f.value(task.ID)
	var runs, receipts int
	mustWork(f.t, f.query(db, `SELECT COUNT(*) FROM execution_runs WHERE task_id = ?`, taskID).Scan(&runs))
	mustWork(f.t, f.query(db, `SELECT COUNT(*) FROM execution_receipts WHERE task_id = ?`, taskID).Scan(&receipts))
	if runs != count || receipts != count {
		f.t.Fatalf("expected %d exact Runs and receipts, got %d/%d", count, runs, receipts)
	}
	if count == 0 {
		return ""
	}
	var messageKey any = "signal"
	if f.driver != "" {
		digest := sha256.Sum256([]byte("signal"))
		messageKey = digest[:]
	}
	var runID, receiptRunID string
	mustWork(f.t, f.query(db, `SELECT id FROM execution_runs WHERE task_id = ?`, taskID).Scan(&runID))
	mustWork(f.t, f.query(db, `SELECT run_id FROM execution_receipts WHERE task_id = ? AND message_id = ?`, taskID, messageKey).Scan(&receiptRunID))
	if runID != receiptRunID || (expectedRun != "" && expectedRun != runID) {
		f.t.Fatalf("wrong receipt/Run identity: got %q/%q, expected prior Run %q", receiptRunID, runID, expectedRun)
	}
	return runID
}

func (f *managedPollFixture) assertDelivery(lease *inboxv1.Lease, rejected bool) {
	f.t.Helper()
	state := "pending"
	if rejected {
		state = "rejected"
	}
	f.assertInboxState(state, lease)
}

func (f *managedPollFixture) assertInboxState(want string, lease *inboxv1.Lease) {
	f.t.Helper()
	db := f.reader(f.inboxPath)
	defer func() { mustWork(f.t, db.Close()) }()
	query := `
SELECT d.id, d.state, d.token, d.expires_seconds, d.expires_nanos FROM inbox_deliveries d
JOIN inbox_subscriptions s ON s.id = d.subscription
JOIN inbox_messages m ON m.sequence = d.message
WHERE s.namespace = ? AND s.name = ? AND m.message_id = ?`
	if f.driver != "" {
		query = `
SELECT d.id, d.state, d.token, d.expires_seconds, d.expires_nanos FROM inbox_deliveries d
JOIN inbox_subscriptions s ON s.id = d.subscription_id
JOIN inbox_namespaces n ON n.id = s.namespace
JOIN inbox_messages m ON m.seq = d.message_seq
WHERE n.namespace_id = ? AND s.name = ? AND m.message_id = ?`
	}
	var id, state string
	var token sql.NullString
	var seconds, nanos sql.NullInt64
	subscription := "events"
	if lease != nil {
		subscription = lease.GetSubscriptionId()
	}
	mustWork(f.t, f.query(db, query, f.value("red"), f.value(subscription), f.value("signal")).Scan(&id, &state, &token, &seconds, &nanos))
	if state != want || (lease != nil && id != lease.GetDeliveryId()) {
		f.t.Fatalf("unexpected delivery or state: %s/%s; want state %s for exact delivery", id, state, want)
	}
	if lease == nil || state != "pending" {
		if token.Valid || seconds.Valid || nanos.Valid {
			f.t.Fatal("unclaimed or settled delivery still has lease fields")
		}
		return
	}
	if !f.inboxNow(db).Before(lease.GetExpiresAt().AsTime()) {
		f.t.Fatal("fixture lease expired before the negative observation")
	}
	if !token.Valid || !seconds.Valid || !nanos.Valid || token.String != lease.GetToken() ||
		seconds.Int64 != lease.GetExpiresAt().GetSeconds() || nanos.Int64 != int64(lease.GetExpiresAt().GetNanos()) {
		f.t.Fatal("refusal changed the original lease token or persisted expiry")
	}
}

func (f *managedPollFixture) value(value string) any {
	if f.driver == "" {
		return value
	}
	return []byte(value)
}

func (f *managedPollFixture) query(db *sql.DB, query string, args ...any) *sql.Row {
	if f.driver == "postgres" {
		for i := range args {
			query = strings.Replace(query, "?", "$"+strconv.Itoa(i+1), 1)
		}
	}
	return db.QueryRowContext(f.ctx, query, args...)
}

func (f *managedPollFixture) waitLeaseExpiry(expires time.Time) {
	f.t.Helper()
	db := f.reader(f.inboxPath)
	defer func() { mustWork(f.t, db.Close()) }()
	for delay := expires.Sub(f.inboxNow(db)); delay > 0; delay = expires.Sub(f.inboxNow(db)) {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-f.ctx.Done():
			timer.Stop()
			f.t.Fatal("Inbox clock did not reach the stored lease expiry")
		}
	}
}

func (f *managedPollFixture) inboxNow(db *sql.DB) time.Time {
	f.t.Helper()
	var query string
	switch f.driver {
	case "mysql":
		query = `SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6))`
	case "postgres":
		query = `SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint`
	default:
		return time.Now()
	}
	var micros int64
	mustWork(f.t, db.QueryRowContext(f.ctx, query).Scan(&micros))
	return time.UnixMicro(micros)
}

func (f *managedPollFixture) reader(path string) *sql.DB {
	f.t.Helper()
	if f.driver != "" {
		db, err := serverdb.Open(f.ctx, f.driver, path)
		mustWork(f.t, err)
		return db
	}
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_pragma=busy_timeout(1000)"}
	db, err := sql.Open("sqlite", dsn.String())
	mustWork(f.t, err)
	return db
}
