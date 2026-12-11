package app

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/inboxclient"
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestInboxRegistrationUsesLiveAccessAuthority(t *testing.T) {
	for _, split := range []bool{false, true} {
		mode := "joined"
		if split {
			mode = "split"
		}
		t.Run(mode, func(t *testing.T) { testInboxLiveAuthority(t, split) })
	}
}

func TestLegacyInboxRetainsManualRegistrationWithoutSelector(t *testing.T) {
	operator := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	worker := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	bearer := access.GenerateBearer()
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Inbox: &inboxSettings{}},
		[]fixtureCredential{{Token: bearer, Principal: operator}}, operator)
	fixtureMember(&cfg, worker)
	client := inboxv1.NewInboxServiceClient(testConnection(t, startRole(t, Inbox, cfg)))
	ctx := rpcauth.Outgoing(t.Context(), bearer)
	_, err := client.ListSubscriptionWorkloads(ctx, &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "red"})
	assertInboxCode(t, err, codes.Unimplemented)
	reply, err := client.RegisterSubscription(ctx, &inboxv1.RegisterSubscriptionRequest{
		Namespace: "red", SubscriptionId: "legacy", Topic: "events", WorkloadId: worker.SubjectID,
	})
	mustWork(t, err)
	if reply.GetReceipt().GetSubscriptionId() != "legacy" {
		t.Fatalf("legacy manual registration receipt: %v", reply)
	}
}

func testInboxLiveAuthority(t *testing.T, split bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	dir := t.TempDir()
	authority, err := accessstorage.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	closeAuthority := sync.OnceFunc(func() { mustWork(t, authority.Close()) })
	t.Cleanup(closeAuthority)
	admin := bootstrapInboxAuthority(t, authority)
	for _, namespace := range []string{"red", "blue", "empty"} {
		_, err = authority.CreateNamespace(ctx, admin, "namespace-"+namespace, namespace)
		mustWork(t, err)
	}
	operator := addInboxAuthorityPrincipal(t, authority, admin, "operator", identity.User, "red", access.Operator)
	_, err = authority.SetAssignment(ctx, admin, "operator-empty", operator, "empty", access.Operator)
	mustWork(t, err)
	member := addInboxAuthorityPrincipal(t, authority, admin, "publisher", identity.User, "red", access.Member)
	first := addInboxAuthorityPrincipal(t, authority, admin, "worker-a", identity.Workload, "red", access.Member)
	disabled := addInboxAuthorityPrincipal(t, authority, admin, "worker-b-disabled", identity.Workload, "red", access.Member)
	outside := addInboxAuthorityPrincipal(t, authority, admin, "worker-c-outside", identity.Workload, "blue", access.Member)
	second := addInboxAuthorityPrincipal(t, authority, admin, "worker-z", identity.Workload, "red", access.Operator)
	_, err = authority.DisablePrincipal(ctx, admin, "disable-workload", disabled)
	mustWork(t, err)
	issue := func(p identity.Principal, name string) access.Issuance {
		t.Helper()
		out, err := authority.IssueCredential(ctx, admin, name, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: name}, nil
		})
		mustWork(t, err)
		return out
	}
	operatorToken := issue(operator, "operator-access-only").Bearer
	stale := issue(operator, "operator-also-legacy")
	memberToken := issue(member, "ordinary-publisher").Bearer
	workloadToken := issue(second, "workload-also-operator").Bearer
	revocableWorkerToken := issue(second, "revocable-workload-token")
	unassignedWorkload := identity.Principal{Kind: identity.Workload, SubjectID: "unassigned"}
	_, err = authority.CreatePrincipal(ctx, admin, "unassigned-workload", unassignedWorkload)
	mustWork(t, err)
	unassignedToken := issue(unassignedWorkload, "unassigned-token").Bearer

	tlsFixture := inboxAuthorityTLS(t, dir)
	var decisions grpctransport.InboxAuthority = authority
	unavailable := closeAuthority
	if split {
		receiver, err := grpctransport.NewInboxAdmissionServer(authority, tlsFixture.accessServer, tlsFixture.enrolled.Leaf)
		mustWork(t, err)
		addr, stop := serveInboxGRPC(t, receiver)
		unavailable = stop
		privateConfig := &tls.Config{RootCAs: tlsFixture.roots, ServerName: "access.test", Certificates: []tls.Certificate{tlsFixture.enrolled}}
		private, err := grpctransport.NewInboxAdmissionClient(addr, authority.AuthorityID(), privateConfig)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, private.Close()) })
		decisions = private
		_, err = private.ListInboxWorkloads(ctx, access.GenerateBearer(), "red", access.PageRequest[string]{})
		assertInboxCode(t, err, codes.Unauthenticated)
		wrongConfig := privateConfig.Clone()
		wrongConfig.Certificates = []tls.Certificate{tlsFixture.unenrolled}
		wrongPeer, err := grpctransport.NewInboxAdmissionClient(addr, authority.AuthorityID(), wrongConfig)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, wrongPeer.Close()) })
		_, err = wrongPeer.GetInboxCaller(ctx, operatorToken)
		assertInboxCode(t, err, codes.Unavailable)
		wrongAuthority, err := grpctransport.NewInboxAdmissionClient(addr, "wrong-authority", privateConfig)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, wrongAuthority.Close()) })
		_, err = wrongAuthority.AdmitInbox(ctx, operatorToken, "red")
		assertInboxCode(t, err, codes.Unavailable)
	}

	path := filepath.Join(dir, "inbox.sqlite")
	store, err := inboxstorage.OpenSQLite(ctx, path)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	server, service, err := grpctransport.NewInboxServer(tlsFixture.inboxServer, store, time.Minute, authority.AuthorityID(), decisions)
	mustWork(t, err)
	addr, _ := serveInboxGRPC(t, server)
	var lost atomic.Bool
	conn, err := grpc.NewClient(addr, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: tlsFixture.roots, ServerName: "inbox.test",
	})), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, conn, opts...)
		if r, ok := req.(*inboxv1.RegisterSubscriptionRequest); ok && err == nil && r.GetSubscriptionId() == "saved" && lost.CompareAndSwap(false, true) {
			return status.Error(codes.Unavailable, "fixture dropped the committed response")
		}
		return err
	}))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	client := inboxv1.NewInboxServiceClient(conn)
	discovery := accessv1.NewAccessServiceClient(conn)
	operatorCtx := rpcauth.Outgoing(ctx, operatorToken)
	for _, c := range []struct {
		bearer string
		kind   identity.Kind
		id     string
		scopes []string
	}{
		{operatorToken, identity.User, operator.SubjectID, []string{"empty", "red"}},
		{admin, identity.User, "admin", nil},
		{unassignedToken, identity.Workload, unassignedWorkload.SubjectID, nil},
	} {
		view, err := discovery.GetCaller(rpcauth.Outgoing(ctx, c.bearer), &accessv1.GetCallerRequest{})
		mustWork(t, err)
		if view.GetAuthorityId() != authority.AuthorityID() || view.GetPrincipalKind() != string(c.kind) ||
			view.GetSubjectId() != c.id || !slices.Equal(view.GetNamespaces(), c.scopes) || view.GetAccessAdmin() || len(view.GetAdmissions()) != 0 {
			t.Fatalf("wrong live caller projection: %v", view)
		}
	}
	_, err = discovery.GetCaller(ctx, &accessv1.GetCallerRequest{})
	assertInboxCode(t, err, codes.Unauthenticated)
	err = conn.Invoke(operatorCtx, "/inbox.v1.InboxService/Unknown", &inboxv1.ListSubscriptionsRequest{}, &inboxv1.ListSubscriptionsResponse{})
	assertInboxCode(t, err, codes.Unimplemented)
	_, err = client.ListSubscriptions(operatorCtx, &inboxv1.ListSubscriptionsRequest{Namespace: "red"})
	mustWork(t, err)
	listReq := &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "red", PageSize: 1}
	_, err = client.ListSubscriptionWorkloads(ctx, listReq)
	assertInboxCode(t, err, codes.Unauthenticated)
	visible, err := client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, operatorToken), listReq)
	mustWork(t, err)
	if !slices.Equal(visible.GetWorkloadIds(), []string{first.SubjectID}) || visible.GetNextPageToken() == "" {
		t.Fatalf("wrong first workload page: %v", visible)
	}
	token := visible.GetNextPageToken()
	visible, err = client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, stale.Bearer), &inboxv1.ListSubscriptionWorkloadsRequest{
		Namespace: "red", PageSize: 1, PageToken: token,
	})
	mustWork(t, err)
	if !slices.Equal(visible.GetWorkloadIds(), []string{second.SubjectID}) || visible.GetNextPageToken() != "" {
		t.Fatalf("wrong second workload page: %v", visible)
	}
	empty, err := client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, operatorToken), &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "empty"})
	mustWork(t, err)
	if len(empty.GetWorkloadIds()) != 0 || empty.GetNextPageToken() != "" {
		t.Fatalf("authorized empty returned workload metadata: %v", empty)
	}
	_, err = client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, operatorToken), &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "empty", PageToken: token})
	assertInboxCode(t, err, codes.InvalidArgument)
	for _, denied := range []struct {
		bearer string
		code   codes.Code
	}{{admin, codes.PermissionDenied}, {memberToken, codes.PermissionDenied}, {workloadToken, codes.PermissionDenied}, {access.GenerateBearer(), codes.Unauthenticated}} {
		page, err := client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, denied.bearer), &inboxv1.ListSubscriptionWorkloadsRequest{
			Namespace: "red", PageToken: "malformed",
		})
		assertInboxCode(t, err, denied.code)
		if page != nil {
			t.Fatalf("denied list reached workload metadata: %v", page)
		}
	}

	register := func(bearer, subscription, id, topic string, code codes.Code) {
		t.Helper()
		reply, err := client.RegisterSubscription(rpcauth.Outgoing(ctx, bearer), &inboxv1.RegisterSubscriptionRequest{
			Namespace: "red", Topic: topic, SubscriptionId: subscription, WorkloadId: id,
		})
		assertInboxCode(t, err, code)
		if code == codes.OK {
			if reply.GetReceipt().GetSubscriptionId() != subscription {
				t.Fatalf("wrong registration receipt: %v", reply)
			}
		} else if reply != nil {
			t.Fatalf("failed registration returned a receipt: %v", reply)
		}
	}
	assertStored := func(want ...string) {
		t.Helper()
		list, err := client.ListSubscriptions(operatorCtx, &inboxv1.ListSubscriptionsRequest{Namespace: "red"})
		mustWork(t, err)
		var ids []string
		for _, sub := range list.GetSubscriptions() {
			ids = append(ids, sub.GetSubscriptionId())
			if sub.GetSubscriptionId() == "saved" && (sub.GetTopic() != "jobs" || sub.GetWorkloadId() != second.SubjectID) {
				t.Fatalf("saved subscription changed: %v", sub)
			}
		}
		if !slices.Equal(ids, want) {
			t.Fatalf("stored subscriptions = %v, want %v", ids, want)
		}
	}
	_, err = authority.RemoveAssignment(ctx, admin, "revoke-after-list", first, "red")
	mustWork(t, err)
	register(stale.Bearer, "revoked-target", first.SubjectID, "jobs", codes.PermissionDenied)
	register(stale.Bearer, "disabled-target", disabled.SubjectID, "jobs", codes.PermissionDenied)
	register(stale.Bearer, "foreign-target", outside.SubjectID, "jobs", codes.PermissionDenied)
	assertStored()

	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.Unavailable)
	assertStored("saved")
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.OK)
	_, err = authority.RemoveAssignment(ctx, admin, "revoke-before-replay", second, "red")
	mustWork(t, err)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.PermissionDenied)
	assertStored("saved")
	_, err = authority.SetAssignment(ctx, admin, "restore-before-replay", second, "red", access.Member)
	mustWork(t, err)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.OK)
	register(stale.Bearer, "saved", second.SubjectID, "changed-topic", codes.AlreadyExists)

	found, err := client.SearchSubscriptions(operatorCtx, &inboxv1.SearchSubscriptionsRequest{Namespace: "red", SubscriptionId: "saved"})
	mustWork(t, err)
	if len(found.GetSubscriptions()) != 1 || found.GetSubscriptions()[0].GetWorkloadId() != second.SubjectID {
		t.Fatalf("exact receipt search: %v", found)
	}
	invocation, actor, err := service.AdmitScope(ctx, operatorToken, "red")
	mustWork(t, err)
	assertSelectedDomainBinding(t, ctx, invocation, service, actor)
	workerCtx := rpcauth.Outgoing(ctx, workloadToken)
	_, err = client.Subscribe(workerCtx, &inboxv1.SubscribeRequest{Namespace: "red", Topic: "jobs", SubscriptionId: "worker-owned"})
	mustWork(t, err)
	payload := []byte{0x6f, 0x6b}
	publisherCtx := rpcauth.Outgoing(ctx, memberToken)
	ordinary, err := client.Publish(publisherCtx, &inboxv1.PublishRequest{Namespace: "red", Topic: "jobs", MessageId: "ordinary-publication", Payload: payload})
	mustWork(t, err)
	if ordinary.GetReceipt().GetMessageId() != "ordinary-publication" {
		t.Fatalf("ordinary publisher receipt: %v", ordinary)
	}
	_, err = client.Publish(workerCtx, &inboxv1.PublishRequest{Namespace: "red", Topic: "jobs", MessageId: "workload-publication"})
	mustWork(t, err)
	_, err = client.Publish(publisherCtx, &inboxv1.PublishRequest{Namespace: "red", Topic: "without-recipients", MessageId: "zero"})
	mustWork(t, err)
	zero, err := client.ListPublicationDeliveries(operatorCtx, &inboxv1.ListPublicationDeliveriesRequest{Namespace: "red", MessageId: "zero"})
	mustWork(t, err)
	if len(zero.GetDeliveries()) != 0 || zero.GetNextAfterDeliveryId() != "" {
		t.Fatalf("known zero-recipient publication was not empty: %v", zero)
	}
	_, err = client.ListPublicationDeliveries(operatorCtx, &inboxv1.ListPublicationDeliveriesRequest{Namespace: "red", MessageId: "missing"})
	assertInboxCode(t, err, codes.NotFound)
	for _, bearer := range []string{memberToken, workloadToken, admin} {
		reply, err := client.ListPublicationDeliveries(rpcauth.Outgoing(ctx, bearer), &inboxv1.ListPublicationDeliveriesRequest{Namespace: "red", MessageId: "ordinary-publication"})
		assertInboxCode(t, err, codes.PermissionDenied)
		if reply != nil {
			t.Fatalf("non-operator got delivery metadata: %v", reply)
		}
	}
	lease := assertSelectedInboxJourney(t, operatorCtx, workerCtx, client, member.SubjectID, payload)
	ack := &inboxv1.AckRequest{Namespace: "red", Lease: lease}
	typedLease, err := grpctransport.DecodeInboxLease(lease)
	mustWork(t, err)
	executionLease := execution.Lease(typedLease)
	joined := inboxclient.Joined(service)
	workerActor := identity.Actor{Namespace: "red", Principal: second}
	direct := joined(workerActor, workloadToken)
	wrongWorker := identity.Actor{Namespace: "red", Principal: first}
	wrongDirect := joined(wrongWorker, revocableWorkerToken.Bearer)
	assertDirectError := func(err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("direct Inbox error = %v, want %v", err, want)
		}
	}
	assertDirectError(wrongDirect.Ack(ctx, executionLease), inbox.ErrConsumerMismatch)
	wrongRemote := grpctransport.NewInboxClient(client, wrongWorker, revocableWorkerToken.Bearer)
	assertInboxCode(t, wrongRemote.Ack(ctx, executionLease), codes.PermissionDenied)
	_, err = authority.RevokeCredential(ctx, admin, "revoke-workload-token", second, revocableWorkerToken.Receipt.Event.Result.Credential.ID)
	mustWork(t, err)
	assertDirectError(wrongDirect.Ack(ctx, executionLease), auth.ErrUnauthenticated)
	assertInboxCode(t, wrongRemote.Ack(ctx, executionLease), codes.Unauthenticated)
	wrongExpected := metadata.AppendToOutgoingContext(workerCtx, grpctransport.InboxExpectedWorkload, first.SubjectID)
	_, err = client.Ack(wrongExpected, ack)
	assertInboxCode(t, err, codes.PermissionDenied)
	_, err = client.Ack(operatorCtx, ack)
	assertInboxCode(t, err, codes.PermissionDenied)
	_, err = authority.RemoveAssignment(ctx, admin, "revoke-before-ack", second, "red")
	mustWork(t, err)
	// A denied write cannot consume the current lease.
	_, err = client.Ack(workerCtx, ack)
	assertInboxCode(t, err, codes.PermissionDenied)
	assertDirectError(direct.Ack(ctx, executionLease), inbox.ErrPermissionDenied)
	assertStoredLiveInboxLease(t, ctx, path, lease)
	_, err = authority.SetAssignment(ctx, admin, "restore-before-ack", second, "red", access.Member)
	mustWork(t, err)
	mustWork(t, direct.Ack(ctx, executionLease))
	_, err = client.Ack(workerCtx, ack)
	assertInboxCode(t, err, codes.FailedPrecondition)
	assertDirectError(direct.Ack(ctx, executionLease), execution.ErrStaleLease)
	claimed, foundDelivery, err := direct.Claim(ctx, "saved")
	mustWork(t, err)
	held := grpctransport.EncodeInboxLease(inbox.Lease(claimed.Lease))
	if !foundDelivery || claimed.MessageID != "workload-publication" {
		t.Fatalf("wrong workload delivery: %+v", claimed)
	}
	if claimed.Publisher != second {
		t.Fatalf("wrong attested workload publisher: %+v", claimed.Publisher)
	}
	toReject, claimedDelivery, err := direct.Claim(ctx, "worker-owned")
	mustWork(t, err)
	if !claimedDelivery || toReject.MessageID != "ordinary-publication" || toReject.Publisher != member || !slices.Equal(toReject.Payload, payload) {
		t.Fatalf("wrong direct delivery: %+v", toReject)
	}
	toReject.Payload[0] ^= 0xff
	detail, err := client.GetDelivery(operatorCtx, &inboxv1.GetDeliveryRequest{
		Namespace: "red", SubscriptionId: "worker-owned", DeliveryId: toReject.DeliveryID,
	})
	mustWork(t, err)
	if detail.GetDelivery().GetPublisherSubjectId() != member.SubjectID || !slices.Equal(detail.GetPayloadPreview(), payload) {
		t.Fatalf("mutated claim changed stored publication: %v", detail)
	}
	staleLease := toReject.Lease
	staleLease.Token = executionLease.Token
	assertDirectError(direct.Ack(ctx, staleLease), execution.ErrStaleLease)
	mustWork(t, direct.Reject(ctx, toReject.Lease, "fixture reject"))
	rejected, err := client.SearchDeliveries(operatorCtx, &inboxv1.SearchDeliveriesRequest{Namespace: "red", SubscriptionId: "worker-owned", State: "rejected"})
	mustWork(t, err)
	if len(rejected.GetDeliveries()) != 1 || rejected.GetDeliveries()[0].GetDeliveryId() != toReject.DeliveryID {
		t.Fatalf("wrong delivery rejected: %v", rejected)
	}
	_, err = authority.RevokeCredential(ctx, admin, "revoke-stale-bearer", operator, stale.Receipt.Event.Result.Credential.ID)
	mustWork(t, err)
	_, err = client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, stale.Bearer), listReq)
	assertInboxCode(t, err, codes.Unauthenticated)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.Unauthenticated)
	register(stale.Bearer, "revoked-bearer", second.SubjectID, "jobs", codes.Unauthenticated)
	_, err = discovery.GetCaller(rpcauth.Outgoing(ctx, stale.Bearer), &accessv1.GetCallerRequest{})
	assertInboxCode(t, err, codes.Unauthenticated)
	unavailable()
	_, err = client.ListSubscriptionWorkloads(rpcauth.Outgoing(ctx, operatorToken), &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "empty"})
	assertInboxCode(t, err, codes.Unavailable)
	register(stale.Bearer, "outage", second.SubjectID, "jobs", codes.Unavailable)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.Unavailable)
	_, err = discovery.GetCaller(operatorCtx, &accessv1.GetCallerRequest{})
	assertInboxCode(t, err, codes.Unavailable)
	_, err = client.SearchSubscriptions(operatorCtx, &inboxv1.SearchSubscriptionsRequest{Namespace: "red", SubscriptionId: "saved"})
	assertInboxCode(t, err, codes.Unavailable)
	_, err = client.Publish(publisherCtx, &inboxv1.PublishRequest{Namespace: "red", Topic: "jobs", MessageId: "outage"})
	assertInboxCode(t, err, codes.Unavailable)
	_, err = client.Reject(workerCtx, &inboxv1.RejectRequest{Namespace: "red", Lease: held, Reason: "failed outage settlement"})
	assertInboxCode(t, err, codes.Unavailable)
	assertDirectError(direct.Reject(ctx, claimed.Lease, "failed direct outage settlement"), inbox.ErrAuthorityUnavailable)
	assertStoredLiveInboxLease(t, ctx, path, held)
	db := selectedFixtureDB(t, path)
	var messages, subscriptions int
	mustWork(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_messages WHERE namespace = ?`, "red").Scan(&messages))
	mustWork(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_subscriptions WHERE namespace = ?`, "red").Scan(&subscriptions))
	if messages != 3 || subscriptions != 2 {
		t.Fatalf("refused operations changed Inbox storage: %d messages, %d subscriptions", messages, subscriptions)
	}
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	mustWork(t, err)
}

func assertSelectedInboxJourney(t *testing.T, operator, worker context.Context, client inboxv1.InboxServiceClient, publisher string, payload []byte) *inboxv1.Lease {
	t.Helper()
	const ns, sub, message = "red", "saved", "ordinary-publication"
	list, err := client.ListDeliveries(operator, &inboxv1.ListDeliveriesRequest{Namespace: ns, SubscriptionId: sub})
	mustWork(t, err)
	if len(list.GetDeliveries()) != 2 {
		t.Fatalf("saved subscription deliveries: %v", list)
	}
	filtered, err := client.SearchDeliveries(operator, &inboxv1.SearchDeliveriesRequest{Namespace: ns, SubscriptionId: sub, MessageId: message})
	mustWork(t, err)
	if len(filtered.GetDeliveries()) != 1 || filtered.GetDeliveries()[0].GetMessageId() != message {
		t.Fatalf("search exact delivery: %v", filtered)
	}
	deliveryID := filtered.GetDeliveries()[0].GetDeliveryId()
	detail, err := client.GetDelivery(operator, &inboxv1.GetDeliveryRequest{Namespace: ns, SubscriptionId: sub, DeliveryId: deliveryID})
	mustWork(t, err)
	if detail.GetDelivery().GetPublisherSubjectId() != publisher || detail.GetDelivery().GetPublisherKind() != "user" ||
		!slices.Equal(detail.GetPayloadPreview(), payload) {
		t.Fatalf("wrong attested publisher or payload: %v", detail)
	}
	request := &inboxv1.ListPublicationDeliveriesRequest{Namespace: ns, MessageId: message, PageSize: 1}
	first, err := client.ListPublicationDeliveries(operator, request)
	mustWork(t, err)
	request.AfterDeliveryId = first.GetNextAfterDeliveryId()
	next, err := client.ListPublicationDeliveries(operator, request)
	mustWork(t, err)
	if len(first.GetDeliveries()) != 1 || len(next.GetDeliveries()) != 1 || first.GetNextAfterDeliveryId() == "" ||
		next.GetNextAfterDeliveryId() != "" {
		t.Fatalf("publication exact pages: %v then %v", first, next)
	}
	recipients := map[string]string{}
	for _, result := range []*inboxv1.PublicationDeliverySummary{first.GetDeliveries()[0], next.GetDeliveries()[0]} {
		recipients[result.GetSubscriptionId()] = result.GetDeliveryId()
	}
	if recipients[sub] != deliveryID || recipients["worker-owned"] == "" || recipients["worker-owned"] == deliveryID {
		t.Fatalf("wrong publication fanout: %v", recipients)
	}
	claim, err := client.Claim(worker, &inboxv1.ClaimRequest{Namespace: ns, SubscriptionId: sub})
	mustWork(t, err)
	lease := claim.GetDelivery().GetLease()
	if lease.GetDeliveryId() != deliveryID || lease.GetToken() == "" {
		t.Fatalf("claim did not return the exact observed delivery: %v", claim)
	}
	return lease
}

func assertSelectedDomainBinding(t *testing.T, ctx, invocation context.Context, svc *inbox.Service, actor identity.Actor) {
	t.Helper()
	principal := actor.Principal
	items, _, err := svc.ListSubscriptions(invocation, actor, "", 1)
	mustWork(t, err)
	if len(items) != 1 || items[0].ID != "saved" {
		t.Fatalf("matching request decision did not admit the exact record: %v", items)
	}
	for _, impostor := range []identity.Actor{
		{Namespace: "empty", Principal: principal},
		{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "different"}},
		{Namespace: "red", Principal: identity.Principal{Kind: identity.Workload, SubjectID: principal.SubjectID}},
	} {
		if _, _, err := svc.ListSubscriptions(invocation, impostor, "", 1); !errors.Is(err, inbox.ErrPermissionDenied) {
			t.Fatalf("mismatched request decision returned %v", err)
		}
	}
	if _, _, err := svc.ListSubscriptions(ctx, actor, "", 1); !errors.Is(err, inbox.ErrPermissionDenied) {
		t.Fatalf("missing request decision returned %v", err)
	}
}

func assertStoredLiveInboxLease(t *testing.T, ctx context.Context, path string, lease *inboxv1.Lease) {
	t.Helper()
	db := selectedFixtureDB(t, path)
	var token, state string
	var seconds int64
	var nanos int32
	err := db.QueryRowContext(ctx, `SELECT state, token, expires_seconds, expires_nanos FROM inbox_deliveries WHERE id = ?`, lease.GetDeliveryId()).
		Scan(&state, &token, &seconds, &nanos)
	mustWork(t, err)
	if state != "pending" || token != lease.GetToken() || seconds != lease.GetExpiresAt().GetSeconds() || nanos != lease.GetExpiresAt().GetNanos() {
		t.Fatal("refused settlement changed persisted lease or expiry")
	}
}

func selectedFixtureDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, db.Close()) })
	return db
}

func bootstrapInboxAuthority(t *testing.T, store *access.Store) string {
	t.Helper()
	bearer := access.GenerateBearer()
	intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "bootstrap", CredentialID: "bootstrap-token",
		Principal: identity.Principal{Kind: identity.User, SubjectID: "admin"}}
	out, err := store.Bootstrap(t.Context(), intent, access.BootstrapStageReceipt{Intent: intent, BearerDigest: sha256.Sum256([]byte(bearer))}, bearer)
	mustWork(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("fixture credential did not commit")
	}
	return bearer
}

func addInboxAuthorityPrincipal(t *testing.T, store *access.Store, admin, id string, kind identity.Kind, namespace string, role access.Role) identity.Principal {
	t.Helper()
	p := identity.Principal{Kind: kind, SubjectID: id}
	_, err := store.CreatePrincipal(t.Context(), admin, "principal-"+id, p)
	mustWork(t, err)
	_, err = store.SetAssignment(t.Context(), admin, "assignment-"+id, p, namespace, role)
	mustWork(t, err)
	return p
}

func assertInboxCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("got %v, want %v: %v", got, want, err)
	}
}

func serveInboxGRPC(t *testing.T, receiver roleRPCReceiver) (string, func()) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	mustWork(t, err)
	served := make(chan error, 1)
	go func() { served <- receiver.Serve(listener) }()
	stop := sync.OnceFunc(func() {
		receiver.Stop()
		mustWork(t, <-served)
	})
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

type inboxTLSFixture struct {
	roots                     *x509.CertPool
	accessServer, inboxServer *tls.Config
	enrolled, unenrolled      tls.Certificate
}

func inboxAuthorityTLS(t *testing.T, dir string) inboxTLSFixture {
	t.Helper()
	ca, signer := writeTestTLSIssuer(t, dir, "inbox-authority")
	pem, err := os.ReadFile(filepath.Join(dir, "inbox-authority-ca.pem"))
	mustWork(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("fixture root certificate failed to load")
	}
	server := func(name string) *tls.Config {
		t.Helper()
		writeSplitTLSLeaf(t, dir, name, name+".test", ca, signer)
		cert, err := tls.LoadX509KeyPair(filepath.Join(dir, name+"-leaf.pem"), filepath.Join(dir, name+"-key.pem"))
		mustWork(t, err)
		return &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots}
	}
	client := func() tls.Certificate {
		t.Helper()
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		mustWork(t, err)
		leaf := &x509.Certificate{NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, signer)
		mustWork(t, err)
		leaf, err = x509.ParseCertificate(der)
		mustWork(t, err)
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
	}
	return inboxTLSFixture{roots: roots, accessServer: server("access"), inboxServer: server("inbox"), enrolled: client(), unenrolled: client()}
}
