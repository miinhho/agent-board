package app

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	gatewaydomain "github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	httptransport "github.com/miinhho/agent-board/internal/transport/http"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestDirectGatewayAdmission(t *testing.T) {
	for _, split := range []bool{false, true} {
		name := "joined"
		if split {
			name = "split"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			store, err := accessstorage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "access.sqlite"))
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, store.Close()) })
			admin := identity.Principal{Kind: identity.User, SubjectID: "access-admin"}
			operator := identity.Principal{Kind: identity.User, SubjectID: "gateway-operator"}
			adminBearer := access.GenerateBearer()
			intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "bootstrap", Principal: admin, CredentialID: "admin"}
			result, err := store.Bootstrap(ctx, intent, adminBearer)
			mustWork(t, err)
			if result.State != access.BootstrapCommitted {
				t.Fatal("Access bootstrap did not commit")
			}
			_, err = store.CreatePrincipal(ctx, adminBearer, "create-operator", operator)
			mustWork(t, err)
			for namespace, role := range map[string]access.Role{"red": access.Operator, "blue": access.Member} {
				_, err = store.CreateNamespace(ctx, adminBearer, "create-"+namespace, namespace)
				mustWork(t, err)
				_, err = store.SetAssignment(ctx, adminBearer, "assign-"+namespace, operator, namespace, role)
				mustWork(t, err)
			}
			_, err = store.SetAssignment(ctx, adminBearer, "provision-blue", admin, "blue", access.Operator)
			mustWork(t, err)
			issued, err := store.IssueCredential(ctx, adminBearer, "issue-operator", operator, func() (access.CredentialSpec, error) {
				return access.CredentialSpec{Label: "gateway"}, nil
			})
			mustWork(t, err)
			credentialID := issued.Receipt.Event.Result.Credential.ID
			unassigned := identity.Principal{Kind: identity.User, SubjectID: "unassigned"}
			_, err = store.CreatePrincipal(ctx, adminBearer, "create-unassigned", unassigned)
			mustWork(t, err)
			discoveryOnly, err := store.IssueCredential(ctx, adminBearer, "issue-unassigned", unassigned, func() (access.CredentialSpec, error) {
				return access.CredentialSpec{Label: "discovery"}, nil
			})
			mustWork(t, err)

			source := access.ScopeSource(store)
			readCaller := store.GetCaller
			var wrongRole *grpctransport.GatewayAdmissionClient
			var stopAccess func()
			if split {
				accessAddress, publicAddress, clientTLS, otherTLS, stop := startGatewayAdmissionReceiver(t, store)
				stopAccess = stop
				client := dialGatewayAdmission(t, accessAddress, store.AuthorityID(), clientTLS)
				source, readCaller = client, client.GetCaller
				wrongRole = dialGatewayAdmission(t, accessAddress, store.AuthorityID(), otherTLS)
				_, err := dialGatewayAdmission(t, accessAddress, "not-this-authority", clientTLS).Admit(ctx, issued.Bearer, "red")
				wantAdmissionReason(t, err, "AUTHORITY_MISMATCH")
				_, err = wrongRole.Admit(ctx, issued.Bearer, "red")
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("private Access listener accepted an unenrolled certificate: %v", err)
				}
				_, err = client.Admit(ctx, "", "red")
				if !errors.Is(err, access.ErrUnauthenticated) {
					t.Fatalf("Gateway service certificate substituted for caller bearer: %v", err)
				}
				// Public discovery remains usable without the enrolled Gateway certificate.
				publicTLS := clientTLS.Clone()
				publicTLS.Certificates = nil
				dial := func(address string) *grpc.ClientConn {
					conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(publicTLS)))
					mustWork(t, err)
					t.Cleanup(func() { mustWork(t, conn.Close()) })
					return conn
				}
				pinned := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, issued.Bearer), grpctransport.AuthorityIDHeader, store.AuthorityID())
				_, err = decisionv1.NewGatewayAdmissionClient(dial(accessAddress)).GetCaller(pinned, &accessv1.GetCallerRequest{})
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("private Access listener accepted a caller without a workload certificate: %v", err)
				}
				public := dial(publicAddress)
				discovery, err := accessv1.NewAccessServiceClient(public).GetCaller(pinned, &accessv1.GetCallerRequest{})
				mustWork(t, err)
				if discovery.GetSubjectId() != operator.SubjectID || len(discovery.GetAdmissions()) != 2 {
					t.Fatalf("wrong public discovery: %v", discovery)
				}
				_, err = decisionv1.NewGatewayAdmissionClient(public).GetCaller(pinned, &accessv1.GetCallerRequest{})
				if status.Code(err) != codes.Unimplemented {
					t.Fatalf("public Access listener exposed private Gateway decisions: %v", err)
				}
			}

			legacyBearer := strings.Repeat("l", 32)
			legacyOperator := identity.Actor{Namespace: "blue", Principal: operator}
			settings := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{
				HTTPListen: "127.0.0.1:0",
				A2A: map[string]a2aRoute{
					"/red-agent":  {Namespace: "red", CapabilityID: "agent"},
					"/blue-agent": {Namespace: "blue", CapabilityID: "agent"},
				},
				A2AOperator: &a2aOperatorSettings{IndexPath: "/ops/a2a"},
			}}, []fixtureCredential{{Token: legacyBearer, Principal: legacyOperator}}, legacyOperator)
			fixtureMember(&settings, identity.Actor{Namespace: "red", Principal: operator})
			cfg := Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)}
			resolved, err := config.Resolve(cfg)
			mustWork(t, err)
			held := &heldAdmissionSource{ScopeSource: source}
			decision := &gatewayAdmission{authority: store.AuthorityID(), source: held, caller: readCaller}
			conn, web := startAdmissionGraph(t, ctx, resolved.Deployment, decision)
			gateway := gatewayv1.NewGatewayServiceClient(conn)
			discover := func(bearer string, want codes.Code) *accessv1.GetCallerResponse {
				t.Helper()
				reply, err := accessv1.NewAccessServiceClient(conn).GetCaller(rpcauth.Outgoing(ctx, bearer), &accessv1.GetCallerRequest{})
				if status.Code(err) != want {
					t.Fatalf("GetCaller: got %v, want %s", err, want)
				}
				return reply
			}
			discovery := discover(discoveryOnly.Bearer, codes.OK)
			if discovery.GetSubjectId() != unassigned.SubjectID || discovery.GetAuthorityId() != store.AuthorityID() ||
				len(discovery.GetNamespaces()) != 0 || len(discovery.GetAdmissions()) != 0 {
				t.Fatalf("wrong discovery for unassigned Access principal: %v", discovery)
			}
			discovery = discover(issued.Bearer, codes.OK)
			admissions := discovery.GetAdmissions()
			if discovery.GetSubjectId() != operator.SubjectID || discovery.GetPrincipalKind() != string(operator.Kind) ||
				discovery.GetAuthorityId() != store.AuthorityID() || discovery.GetAccessAdmin() ||
				!slices.Equal(discovery.GetNamespaces(), []string{"blue", "red"}) || len(admissions) != 2 ||
				admissions[0].GetNamespace() != "blue" || admissions[0].GetRole() != accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER ||
				admissions[1].GetNamespace() != "red" || admissions[1].GetRole() != accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR {
				t.Fatalf("wrong discovery projection for admitted Access caller: %v", discovery)
			}
			if discovery := discover(adminBearer, codes.OK); discovery.GetSubjectId() != admin.SubjectID || !discovery.GetAccessAdmin() {
				t.Fatalf("wrong discovery projection for Access administrator: %v", discovery)
			}
			discover(legacyBearer, codes.Unauthenticated)
			streams := make(chan admissionStream, 1)
			var calls atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("Authorization") != "" {
					t.Error("caller bearer reached A2A provider")
				}
				var call struct{ ID, Method string }
				if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
					t.Errorf("decode provider call: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if call.Method == "SendStreamingMessage" {
					serveAdmissionStream(w, r, call.ID, streams)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":{"message":{"messageId":"reply","contextId":"conversation","role":"ROLE_AGENT","parts":[{"text":"provider reached"}]}}}`, call.ID)
			}))
			t.Cleanup(provider.Close)
			caller := rpcauth.Outgoing(ctx, issued.Bearer)
			blueOperator := rpcauth.Outgoing(ctx, adminBearer)
			for ns, setup := range map[string]context.Context{"red": caller, "blue": blueOperator} {
				_, err = gateway.PutUpstream(setup, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{
					Id: "provider", Endpoint: provider.URL, Protocol: gatewayv1.Protocol_PROTOCOL_A2A,
				}})
				mustWork(t, err)
				_, err = gateway.PutCapability(setup, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{
					Id: "agent", UpstreamId: "provider", Permission: "send", Protocol: gatewayv1.Protocol_PROTOCOL_A2A,
				}})
				mustWork(t, err)
			}
			upstreams := func(bearer, namespace string, want codes.Code) {
				t.Helper()
				call := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, bearer), "x-agent-board-namespace", "red")
				_, err := gateway.ListUpstreams(call, &gatewayv1.ListUpstreamsRequest{Namespace: namespace})
				if status.Code(err) != want {
					t.Fatalf("ListUpstreams(%s): got %v, want %s", namespace, err, want)
				}
			}
			webTransport := &http.Transport{DisableKeepAlives: true}
			t.Cleanup(webTransport.CloseIdleConnections)
			webClient := &http.Client{Transport: webTransport}
			request := func(method, path, bearer string, want int) string {
				t.Helper()
				const send = `{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"call","role":"ROLE_USER","parts":[{"text":"test"}]}}}`
				req, err := http.NewRequestWithContext(ctx, method, "http://"+web.address.String()+path, strings.NewReader(send))
				mustWork(t, err)
				req.Header.Set("Authorization", "Bearer "+bearer)
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("A2A-Version", "1.0")
				req.Header.Set("X-Agent-Board-Namespace", "red")
				response, err := webClient.Do(req)
				mustWork(t, err)
				body, err := io.ReadAll(response.Body)
				mustWork(t, err)
				mustWork(t, response.Body.Close())
				if response.StatusCode != want {
					t.Fatalf("%s %s: got %s (%s), want %d", method, path, response.Status, body, want)
				}
				return string(body)
			}
			invoke := func(path, bearer string, code int, dispatch bool) {
				t.Helper()
				before := calls.Load()
				body := request(http.MethodPost, path, bearer, code)
				after := calls.Load()
				if dispatch && (after != before+1 || !strings.Contains(body, "provider reached")) || !dispatch && after != before {
					t.Fatalf("%s: unexpected provider dispatch count %d → %d, reply %s", path, before, after, body)
				}
			}

			upstreams(issued.Bearer, "red", codes.OK)
			upstreams(issued.Bearer, "blue", codes.PermissionDenied)
			upstreams(issued.Bearer, "Red", codes.InvalidArgument)
			upstreams(adminBearer, "red", codes.PermissionDenied)
			upstreams(legacyBearer, "blue", codes.Unauthenticated)
			if wrongRole != nil {
				bad := &gatewayAdmission{authority: store.AuthorityID(), source: wrongRole, caller: wrongRole.GetCaller}
				badConn, badWeb := startAdmissionGraph(t, ctx, resolved.Deployment, bad)
				_, err := gatewayv1.NewGatewayServiceClient(badConn).ListUpstreams(caller, &gatewayv1.ListUpstreamsRequest{Namespace: "red"})
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("unenrolled service credential reported a caller decision: %v", err)
				}
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+badWeb.address.String()+"/ops/a2a?namespace=red", nil)
				mustWork(t, err)
				req.Header.Set("Authorization", "Bearer "+issued.Bearer)
				response, err := webClient.Do(req)
				mustWork(t, err)
				mustWork(t, response.Body.Close())
				if response.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("unenrolled Gateway returned caller denial: %s", response.Status)
				}
			}
			request(http.MethodGet, "/ops/a2a?namespace=red", issued.Bearer, http.StatusOK)
			request(http.MethodGet, "/ops/a2a?namespace=blue", issued.Bearer, http.StatusForbidden)
			invoke("/blue-agent?namespace=red", issued.Bearer, http.StatusNotFound, false)
			for ns, setup := range map[string]context.Context{"red": caller, "blue": blueOperator} {
				_, err = gateway.SetGrant(setup, &gatewayv1.SetGrantRequest{Namespace: ns, Allowed: true, Grant: &gatewayv1.Grant{
					PrincipalKind: string(operator.Kind), SubjectId: operator.SubjectID, Permission: "send",
				}})
				mustWork(t, err)
			}
			invoke("/blue-agent?namespace=red", issued.Bearer, http.StatusOK, true)
			changeBlueGrant := func(allowed bool) {
				t.Helper()
				_, err := gateway.SetGrant(blueOperator, &gatewayv1.SetGrantRequest{Namespace: "blue", Allowed: allowed, Grant: &gatewayv1.Grant{
					PrincipalKind: string(operator.Kind), SubjectId: operator.SubjectID, Permission: "send",
				}})
				mustWork(t, err)
			}
			changeBlueEndpoint := func(endpoint string) {
				t.Helper()
				_, err := gateway.PutUpstream(blueOperator, &gatewayv1.PutUpstreamRequest{Namespace: "blue", Upstream: &gatewayv1.Upstream{
					Id: "provider", Endpoint: endpoint, Protocol: gatewayv1.Protocol_PROTOCOL_A2A,
				}})
				mustWork(t, err)
			}
			wantRefusedStreamDispatch(t, ctx, webClient, web, held, "/blue-agent", issued.Bearer, "blue", false, &calls, func() { changeBlueGrant(false) })
			changeBlueGrant(true)
			wantRefusedStreamDispatch(t, ctx, webClient, web, held, "/blue-agent", issued.Bearer, "blue", false, &calls, func() { changeBlueEndpoint(provider.URL + "/replacement") })
			changeBlueEndpoint(provider.URL)
			_, err = store.SetAssignment(ctx, adminBearer, "downgrade", operator, "red", access.Member)
			mustWork(t, err)
			upstreams(issued.Bearer, "red", codes.PermissionDenied)
			request(http.MethodGet, "/ops/a2a?namespace=red", issued.Bearer, http.StatusForbidden)
			_, err = store.RemoveAssignment(ctx, adminBearer, "remove-blue", operator, "blue")
			mustWork(t, err)
			invoke("/blue-agent?namespace=red", issued.Bearer, http.StatusForbidden, false)
			invoke("/red-agent", issued.Bearer, http.StatusOK, true)
			providerFailure := openAdmissionStream(t, ctx, webClient, web, issued.Bearer, streams)
			providerFailure(true, -32603, "")
			next := openAdmissionStream(t, ctx, webClient, web, issued.Bearer, streams)
			// The new request passed initial admission and is about to reauthorize
			// for dispatch. Revoke now; the already-open stream must stop too.
			wantRefusedStreamDispatch(t, ctx, webClient, web, held, "/red-agent", issued.Bearer, "red", true, &calls, func() {
				_, err := store.RevokeCredential(ctx, adminBearer, "revoke", operator, credentialID)
				mustWork(t, err)
			})
			next(false, -32001, "")
			discover(issued.Bearer, codes.Unauthenticated)
			upstreams(issued.Bearer, "red", codes.Unauthenticated)
			invoke("/red-agent", issued.Bearer, http.StatusUnauthorized, false)
			if split {
				current, err := store.IssueCredential(ctx, adminBearer, "issue-current", operator, func() (access.CredentialSpec, error) {
					return access.CredentialSpec{Label: "outage witness"}, nil
				})
				mustWork(t, err)
				invoke("/red-agent", current.Bearer, http.StatusOK, true)
				next := openAdmissionStream(t, ctx, webClient, web, current.Bearer, streams)
				stopAccess()
				next(false, -32603, "unavailable")
				discover(current.Bearer, codes.Unavailable)
				upstreams(current.Bearer, "red", codes.Unavailable)
				invoke("/red-agent", current.Bearer, http.StatusServiceUnavailable, false)
			}
		})
	}
}

func startAdmissionGraph(t *testing.T, ctx context.Context, plan config.Deployment, decision *gatewayAdmission) (*grpc.ClientConn, *gatewayHTTP) {
	t.Helper()
	rpc, web := startLiveGatewayFixture(t, ctx, plan, decision)
	conn, err := dialService(rpc)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	address, err := net.ResolveTCPAddr("tcp", web)
	mustWork(t, err)
	return conn, &gatewayHTTP{address: address}
}

func startLiveGatewayFixture(t *testing.T, ctx context.Context, plan config.Deployment, decision *gatewayAdmission) (string, string) {
	t.Helper()
	db := plan.Databases[Gateway]
	mustWork(t, prepareDatabaseDir(db))
	commands := gatewaydomain.NewCommandRouter(0, true)
	// These adapter tests use a loopback HTTP provider; the installed Gateway
	// is also exercised separately with its strict TLS transport.
	service, store, err := buildGateway(ctx, db, rpcauth.IsOperator, nil)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	upstream := directhttp.NewTransport()
	discovery := newCardDiscoveryTransport().Transport
	t.Cleanup(upstream.CloseIdleConnections)
	t.Cleanup(discovery.CloseIdleConnections)
	protocols, err := gatewayProtocolsWithTransport(nil, upstream)
	mustWork(t, err)
	srv := newLiveGatewayRPC(plan.RPCTLS, service, decision, commands, protocols, plan.GatewayRoutes.A2ACardTargets, discovery, nil)
	status := health.NewServer()
	healthpb.RegisterHealthServer(srv, status)
	rpcAddress, _ := serveDirectWorkspaceTest(t, srv.Serve, srv.Stop)
	if plan.GatewayRoutes.HTTPListen == "" {
		return rpcAddress, ""
	}
	handler, err := newGatewayIngress(plan.GatewayRoutes, httptransport.GatewayAccess{Live: decision.admit}, service, commands, protocols, nil)
	mustWork(t, err)
	web := newManifestHTTP(plan.RPCTLS, handler)
	webAddress, _ := serveDirectWorkspaceTest(t, func(listener net.Listener) error {
		if err := web.Serve(listener); !errors.Is(err, grpc.ErrServerStopped) {
			return err
		}
		return nil
	}, web.Stop)
	return rpcAddress, webAddress
}

func wantAdmissionReason(t *testing.T, err error, reason string) {
	t.Helper()
	st := status.Convert(err)
	if st.Code() == codes.Unavailable {
		for _, d := range st.Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == "access.v1" && info.GetReason() == reason {
				return
			}
		}
	}
	t.Fatalf("want Unavailable/%s, got %v", reason, err)
}

// Bracket the real dispatch-time Access read: credential revocation precedes
// the read; registry changes follow it so the local selection check must catch them.
type heldAdmissionSource struct {
	access.ScopeSource
	gate atomic.Pointer[heldAdmission]
}

type heldAdmission struct {
	bearer, namespace string
	beforeRead        bool
	count             atomic.Int32
	ready             chan struct{}
	release           chan struct{}
}

func (s *heldAdmissionSource) Admit(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	gate := s.gate.Load()
	if gate == nil || gate.bearer != bearer || gate.namespace != namespace || gate.count.Add(1) != 2 {
		return s.ScopeSource.Admit(ctx, bearer, namespace)
	}
	if gate.beforeRead {
		if err := gate.wait(ctx); err != nil {
			return access.Admission{}, err
		}
		return s.ScopeSource.Admit(ctx, bearer, namespace)
	}
	reply, err := s.ScopeSource.Admit(ctx, bearer, namespace)
	if err != nil {
		return access.Admission{}, err
	}
	return reply, gate.wait(ctx)
}

func (gate *heldAdmission) wait(ctx context.Context) error {
	close(gate.ready)
	select {
	case <-gate.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func wantRefusedStreamDispatch(t *testing.T, ctx context.Context, client *http.Client, web *gatewayHTTP, held *heldAdmissionSource, path, bearer, namespace string, beforeRead bool, dispatches *atomic.Int32, change func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	gate := &heldAdmission{bearer: bearer, namespace: namespace, beforeRead: beforeRead, ready: make(chan struct{}), release: make(chan struct{})}
	held.gate.Store(gate)
	defer held.gate.Store(nil)
	before := dispatches.Load()
	req := admissionStreamRequest(t, ctx, web, path, bearer)
	done := make(chan error, 1)
	go func() {
		reply, err := client.Do(req)
		if err == nil {
			defer func() { _ = reply.Body.Close() }()
			if reply.StatusCode != http.StatusOK {
				done <- fmt.Errorf("got status %s after initial admission, want A2A response", reply.Status)
				return
			}
			decoder := json.NewDecoder(reply.Body)
			if strings.HasPrefix(reply.Header.Get("Content-Type"), "text/event-stream") {
				done <- errors.New("unmodified route unexpectedly opened provider stream")
				return
			}
			var rpcErr struct{ Error struct{ Code int } }
			err = decoder.Decode(&rpcErr)
			if err == nil && rpcErr.Error.Code != -32001 {
				err = fmt.Errorf("got A2A code %d, want task not found", rpcErr.Error.Code)
			}
		}
		done <- err
	}()
	select {
	case <-gate.ready:
	case err := <-done:
		t.Fatalf("stream resolved before reaching the dispatch decision: %v", err)
	case <-ctx.Done():
		t.Fatal("stream never reached the decision barrier")
	}
	change()
	close(gate.release)
	select {
	case err := <-done:
		mustWork(t, err)
	case <-ctx.Done():
		t.Fatal("stream did not finish after releasing the dispatch decision")
	}
	if after := dispatches.Load(); after != before {
		t.Fatalf("provider was contacted after request was fenced: %d → %d", before, after)
	}
}

type admissionStream struct {
	send chan bool
	done chan struct{}
}

func serveAdmissionStream(w http.ResponseWriter, r *http.Request, id string, streams chan<- admissionStream) {
	stream := admissionStream{send: make(chan bool, 1), done: make(chan struct{})}
	defer close(stream.done)
	select {
	case streams <- stream:
	case <-r.Context().Done():
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{\"task\":{\"id\":\"remote\",\"contextId\":\"conversation\",\"status\":{\"state\":\"TASK_STATE_WORKING\"}}}}\n\n", id)
	w.(http.Flusher).Flush()
	select {
	case fail := <-stream.send:
		if fail {
			_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"error\":{\"code\":-32603,\"message\":\"private provider failure\"}}\n\n", id)
		} else {
			_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{\"statusUpdate\":{\"taskId\":\"remote\",\"contextId\":\"conversation\",\"status\":{\"state\":\"TASK_STATE_COMPLETED\",\"message\":{\"messageId\":\"reply\",\"contextId\":\"conversation\",\"role\":\"ROLE_AGENT\",\"parts\":[{\"text\":\"withheld event\"}]}}}}}\n\n", id)
		}
	case <-r.Context().Done():
		return
	}
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

func admissionStreamRequest(t *testing.T, ctx context.Context, web *gatewayHTTP, path, bearer string) *http.Request {
	t.Helper()
	const send = `{"jsonrpc":"2.0","id":17,"method":"SendStreamingMessage","params":{"message":{"messageId":"stream","role":"ROLE_USER","parts":[{"text":"test"}]}}}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+web.address.String()+path, strings.NewReader(send))
	mustWork(t, err)
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("A2A-Version", "1.0")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	return req
}

func openAdmissionStream(t *testing.T, ctx context.Context, client *http.Client, web *gatewayHTTP, bearer string, streams <-chan admissionStream) func(bool, int, string) {
	t.Helper()
	req := admissionStreamRequest(t, ctx, web, "/red-agent", bearer)
	reply, err := client.Do(req)
	mustWork(t, err)
	t.Cleanup(func() { _ = reply.Body.Close() })
	if reply.StatusCode != http.StatusOK || !strings.HasPrefix(reply.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("stream did not open: %s %s", reply.Status, reply.Header.Get("Content-Type"))
	}
	events := bufio.NewScanner(reply.Body)
	readEvent := func() string {
		t.Helper()
		for events.Scan() {
			if payload, ok := strings.CutPrefix(events.Text(), "data: "); ok {
				return payload
			}
		}
		t.Fatalf("missing SSE frame: %v", events.Err())
		return ""
	}
	if first := readEvent(); !strings.Contains(first, "TASK_STATE_WORKING") || strings.Contains(first, `"error"`) {
		t.Fatalf("missing authorized first event: %s", first)
	}
	var stream admissionStream
	select {
	case stream = <-streams:
	case <-ctx.Done():
		t.Fatal("missing provider stream")
	}
	return func(providerFailure bool, code int, reason string) {
		t.Helper()
		stream.send <- providerFailure
		next := readEvent()
		var envelope struct {
			Result json.RawMessage
			Error  struct {
				Code int
				Data []struct{ Metadata map[string]string }
			}
		}
		mustWork(t, json.Unmarshal([]byte(next), &envelope))
		var accessReason string
		for _, detail := range envelope.Error.Data {
			if got := detail.Metadata["agentBoardAccess"]; got != "" {
				accessReason = got
			}
		}
		if envelope.Error.Code != code || accessReason != reason || envelope.Result != nil ||
			strings.Contains(next, "private provider failure") || strings.Contains(next, "withheld event") {
			t.Fatalf("expected protocol error %d, reason %q, and no protected event: %s", code, reason, next)
		}
		select {
		case <-stream.done:
		case <-ctx.Done():
			t.Fatal("upstream remained open after admission failed")
		}
	}
}

func dialGatewayAdmission(t *testing.T, address, authority string, config *tls.Config) *grpctransport.GatewayAdmissionClient {
	t.Helper()
	client, err := grpctransport.NewGatewayAdmissionClient(address, authority, config)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, client.Close()) })
	return client
}

func startGatewayAdmissionReceiver(t *testing.T, store *access.Store) (string, string, *tls.Config, *tls.Config, func()) {
	t.Helper()
	dir := t.TempDir()
	serverCA, serverKey := writeTestTLSIssuer(t, dir, "server")
	clientCA, clientKey := writeTestTLSIssuer(t, dir, "client")
	writeSplitTLSLeaf(t, dir, "access", "127.0.0.1", serverCA, serverKey)
	serverCert, err := tls.LoadX509KeyPair(filepath.Join(dir, "access-leaf.pem"), filepath.Join(dir, "access-key.pem"))
	mustWork(t, err)
	roots := func(name string) *x509.CertPool {
		t.Helper()
		pem, err := os.ReadFile(filepath.Join(dir, name+"-ca.pem"))
		mustWork(t, err)
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			t.Fatal("missing dedicated TLS trust root")
		}
		return pool
	}
	gatewayCert := admissionClientCertificate(t, clientCA, clientKey)
	otherCert := admissionClientCertificate(t, clientCA, clientKey)
	publicConfig := &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS12}
	publicReceiver, err := grpctransport.NewAccessServer(store, publicConfig)
	mustWork(t, err)
	privateConfig := publicConfig.Clone()
	privateConfig.ClientCAs = roots("client")
	privateConfig.ClientAuth = tls.RequireAndVerifyClientCert
	privateReceiver, err := grpctransport.NewSelectedGatewayAdmissionServer(store, privateConfig, gatewayCert.Leaf)
	mustWork(t, err)
	serve := func(receiver *grpctransport.AccessReceiver) (string, func()) {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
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
	publicAddress, _ := serve(publicReceiver)
	privateAddress, stop := serve(privateReceiver)
	clientTLS := &tls.Config{Certificates: []tls.Certificate{gatewayCert}, RootCAs: roots("server"), ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	otherTLS := clientTLS.Clone()
	otherTLS.Certificates = []tls.Certificate{otherCert}
	return privateAddress, publicAddress, clientTLS, otherTLS, stop
}

func admissionClientCertificate(t *testing.T, ca *x509.Certificate, key ed25519.PrivateKey) tls.Certificate {
	t.Helper()
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	mustWork(t, err)
	leaf := &x509.Certificate{
		Subject: pkix.Name{CommonName: "shared test name"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
	mustWork(t, err)
	leaf, err = x509.ParseCertificate(der)
	mustWork(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: private, Leaf: leaf}
}
