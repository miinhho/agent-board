package app

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGatewayApprovedCardRegistration(t *testing.T) {
	const isolated = "AGENT_BOARD_TEST_CARD_DISCOVERY_PROXY"
	if os.Getenv(isolated) == "1" {
		checkGatewayApprovedCardRegistration(t)
		return
	}
	// Go caches the environment proxy after its first use; isolate this test
	// from unrelated HTTP clients and from ambient proxy configuration.
	binary, err := os.Executable()
	mustWork(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, binary, "-test.run=^TestGatewayApprovedCardRegistration$", "-test.v", "-test.timeout=20s")
	child.Env = append(child.Environ(), isolated+"=1", "OTEL_SDK_DISABLED=true")
	output, err := child.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated card discovery: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}

func checkGatewayApprovedCardRegistration(t *testing.T) {
	var proxyHits, dials, cards, interfaces, redirects atomic.Int32
	var refresh, replacementAvailable atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(proxy.Close)
	for _, key := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
		t.Setenv(key, proxy.URL)
	}
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	mux := http.NewServeMux()
	provider := httptest.NewUnstartedServer(mux)
	provider.Config.ErrorLog = log.New(io.Discard, "", 0)
	provider.StartTLS()
	t.Cleanup(provider.Close)
	cert := provider.Certificate()
	const hostname, wrongHostname = "example.com", "wrong.invalid"
	mustWork(t, cert.VerifyHostname(hostname))
	addr := provider.Listener.Addr().String()
	_, port, err := net.SplitHostPort(addr)
	mustWork(t, err)
	origin := "https://" + net.JoinHostPort(hostname, port)
	endpointA, endpointB := origin+"/agent/a", origin+"/agent/b"
	for _, path := range []string{"/agent/a", "/agent/b"} {
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			interfaces.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		})
	}
	card := func(path, endpoint string, flags func() a2a.AgentCapabilities) {
		mux.HandleFunc(path, func(w http.ResponseWriter, req *http.Request) {
			cards.Add(1)
			if req.Method != http.MethodGet || req.URL.RequestURI() != path || req.Host != net.JoinHostPort(hostname, port) || req.TLS.ServerName != hostname {
				t.Errorf("discovery request did not match approved target: %s %s %s SNI=%s", req.Method, req.Host, req.URL, req.TLS.ServerName)
			}
			for _, header := range []string{"Authorization", "Proxy-Authorization", "Cookie", "X-Agent-Board-Caller"} {
				if req.Header.Get(header) != "" {
					t.Errorf("card request forwarded %s", header)
				}
			}
			if path == "/card/b" && !replacementAvailable.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(a2a.AgentCard{
				Name: "Local approvals fixture", Version: "1", Capabilities: flags(),
				SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(endpoint, a2a.TransportProtocolJSONRPC)},
			}); err != nil {
				t.Errorf("writing fixture Agent Card: %v", err)
			}
		})
	}
	card("/card/a", endpointA, func() a2a.AgentCapabilities {
		return a2a.AgentCapabilities{Streaming: refresh.Load(), PushNotifications: !refresh.Load()}
	})
	card("/card/b", endpointB, func() a2a.AgentCapabilities { return a2a.AgentCapabilities{} })
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, req *http.Request) {
		cards.Add(1)
		http.Redirect(w, req, origin+"/redirect-target", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/redirect-target", func(w http.ResponseWriter, _ *http.Request) {
		redirects.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	})

	const upstreamID, capID = "provider", "approval"
	op := identity.Actor{Namespace: "approval", Principal: identity.Principal{SubjectID: "operator", Kind: identity.User}}
	member := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{SubjectID: "member", Kind: identity.User}}
	other := identity.Actor{Namespace: "other", Principal: identity.Principal{SubjectID: "other-operator", Kind: identity.User}}
	opToken, memberToken, otherToken := strings.Repeat("s", 32), strings.Repeat("m", 32), strings.Repeat("o", 32)
	target := func(url, endpoint string) gateway.CardTarget {
		return gateway.CardTarget{CardURL: url, ApprovedEndpoints: []string{endpoint}}
	}
	targets := map[string]gateway.CardTarget{
		upstreamID:             target(origin+"/card/a", endpointA),
		"wrong-host":           target("https://"+net.JoinHostPort(wrongHostname, port)+"/card/a", endpointA),
		"redirect":             target(origin+"/redirect", endpointA),
		"unapproved-interface": target(origin+"/card/a", endpointB),
		"requires-streaming":   {CardURL: origin + "/card/a", ApprovedEndpoints: []string{endpointA}, RequireStreaming: true},
	}
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{
		A2ACardTargets: gateway.CardTargets{op.Namespace: targets},
	}}, []fixtureCredential{{Token: opToken, Principal: op}, {Token: memberToken, Principal: member}, {Token: otherToken, Principal: other}}, op, other)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	start := func(t *testing.T, roots *x509.CertPool) (gatewayv1.GatewayServiceClient, *gateway.Service) {
		t.Helper()
		var service *gateway.Service
		// Supply fixture roots and local name resolution to the production
		// transport without replacing its proxy, HTTP client, or TLS checks.
		server := startRole(t, Gateway, cfg, fx.Populate(&service), fx.Decorate(func(transport cardDiscoveryTransport) cardDiscoveryTransport {
			transport.TLSClientConfig.RootCAs = roots
			transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				dials.Add(1)
				switch address {
				case net.JoinHostPort(hostname, port), net.JoinHostPort(wrongHostname, port):
					address = addr
				case proxy.Listener.Addr().String():
				default:
					return nil, errors.New("unexpected fixture dial")
				}
				return (&net.Dialer{}).DialContext(ctx, network, address)
			}
			return transport
		}))
		return gatewayv1.NewGatewayServiceClient(testConnection(t, server)), service
	}
	register := func(ctx context.Context, client gatewayv1.GatewayServiceClient, namespace, id string) (*gatewayv1.RegisterA2ACardResponse, error) {
		return client.RegisterA2ACard(ctx, &gatewayv1.RegisterA2ACardRequest{Namespace: namespace, UpstreamId: id})
	}
	wantStatus := func(t *testing.T, err error, want codes.Code) {
		t.Helper()
		if status.Code(err) != want {
			t.Fatalf("got %v, want %s", err, want)
		}
	}
	checkCounts := func(t *testing.T, wantDials, wantCards int32) {
		t.Helper()
		if dials.Load() != wantDials || cards.Load() != wantCards || interfaces.Load() != 0 || proxyHits.Load() != 0 || redirects.Load() != 0 {
			t.Fatalf("outbound counts: dials=%d (want %d), cards=%d (want %d), interface=%d, proxy=%d, redirected=%d (want 0 each)", dials.Load(), wantDials, cards.Load(), wantCards, interfaces.Load(), proxyHits.Load(), redirects.Load())
		}
	}
	checkReceipt := func(t *testing.T, receipt *gatewayv1.RegisterA2ACardResponse, endpoint string, streaming, push bool) {
		t.Helper()
		if u := receipt.GetUpstream(); u.GetId() != upstreamID || u.GetEndpoint() != endpoint || u.GetProtocol() != gatewayv1.Protocol_PROTOCOL_A2A || receipt.GetStreaming() != streaming || receipt.GetPush() != push {
			t.Fatalf("registration receipt: %+v; want %s/%s streaming=%t push=%t", receipt, upstreamID, endpoint, streaming, push)
		}
	}
	checkRegistry := func(t *testing.T, client gatewayv1.GatewayServiceClient, service *gateway.Service, ctx context.Context, endpoint string, streaming, push bool) {
		t.Helper()
		registered, err := client.ListUpstreams(ctx, &gatewayv1.ListUpstreamsRequest{Namespace: op.Namespace})
		mustWork(t, err)
		if list := registered.GetUpstreams(); len(list) != 1 || list[0].GetId() != upstreamID || list[0].GetEndpoint() != endpoint {
			t.Fatalf("persisted upstreams: %v, want %s", list, endpoint)
		}
		s, p, err := service.A2AFeatures(ctx, op, capID, endpoint)
		mustWork(t, err)
		if s != streaming || p != push {
			t.Fatalf("stored streaming=%t push=%t, want streaming=%t push=%t", s, p, streaming, push)
		}
	}

	t.Run("reject untrusted chain", func(t *testing.T) {
		client, _ := start(t, x509.NewCertPool())
		_, err := register(rpcauth.Outgoing(t.Context(), opToken), client, op.Namespace, upstreamID)
		wantStatus(t, err, codes.Unavailable)
		checkCounts(t, 1, 0)
	})
	if t.Failed() {
		return
	}
	original := gateway.A2ATaskRoute{Endpoint: endpointA, UpstreamID: "remote-task", ContextID: "remote-context"}
	var handle, callbackBearer string
	checkOriginalBindings := func(t *testing.T, service *gateway.Service) {
		t.Helper()
		resolved, err := service.ResolveA2ATask(t.Context(), op, capID, handle)
		mustWork(t, err)
		want := original
		want.RegistryUpstreamID = upstreamID
		if resolved != want {
			t.Fatalf("task route: %+v, want %+v", resolved, want)
		}
		delivery, err := service.ResolvePushDelivery(t.Context(), callbackBearer)
		mustWork(t, err)
		if delivery.Task != handle || delivery.Owner != op || delivery.A2ATaskRoute != want {
			t.Fatalf("callback route changed: %+v", delivery)
		}
	}
	t.Run("admission, direct GET and same endpoint refresh", func(t *testing.T) {
		client, service := start(t, roots)
		ctx := rpcauth.Outgoing(t.Context(), opToken)
		initial, err := client.ListUpstreams(ctx, &gatewayv1.ListUpstreamsRequest{Namespace: op.Namespace})
		mustWork(t, err)
		if len(initial.GetUpstreams()) != 0 {
			t.Fatal("approval-only startup registered an upstream")
		}
		for _, denied := range []struct {
			ctx           context.Context
			namespace, id string
			want          codes.Code
		}{
			{t.Context(), op.Namespace, upstreamID, codes.Unauthenticated},
			{rpcauth.Outgoing(t.Context(), memberToken), op.Namespace, upstreamID, codes.PermissionDenied},
			{rpcauth.Outgoing(t.Context(), otherToken), op.Namespace, upstreamID, codes.PermissionDenied},
			{rpcauth.Outgoing(t.Context(), otherToken), other.Namespace, upstreamID, codes.NotFound},
			{ctx, op.Namespace, "unknown", codes.NotFound},
		} {
			_, err := register(denied.ctx, client, denied.namespace, denied.id)
			wantStatus(t, err, denied.want)
		}
		checkCounts(t, 1, 0)
		for _, rejected := range []struct {
			id   string
			code codes.Code
		}{
			{"wrong-host", codes.Unavailable}, {"redirect", codes.Unavailable},
			{"unapproved-interface", codes.InvalidArgument}, {"requires-streaming", codes.InvalidArgument},
		} {
			_, err := register(ctx, client, op.Namespace, rejected.id)
			wantStatus(t, err, rejected.code)
		}
		checkCounts(t, 5, 3)
		ctx = metadata.AppendToOutgoingContext(ctx, "cookie", "ingress=secret", "x-agent-board-caller", "operator")
		receipt, err := register(ctx, client, op.Namespace, upstreamID)
		mustWork(t, err)
		checkReceipt(t, receipt, endpointA, false, true)
		checkCounts(t, 6, 4)
		_, err = client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Namespace: op.Namespace, Capability: &gatewayv1.Capability{Id: capID, UpstreamId: upstreamID, Protocol: gatewayv1.Protocol_PROTOCOL_A2A, Permission: "review"}})
		mustWork(t, err)
		_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: op.Namespace, Grant: &gatewayv1.Grant{PrincipalKind: string(op.Kind), SubjectId: op.SubjectID, Permission: "review"}, Allowed: true})
		mustWork(t, err)
		checkRegistry(t, client, service, ctx, endpointA, false, true)
		handle, err = service.BindA2ATask(ctx, op, capID, original)
		mustWork(t, err)
		task, err := service.ResolvePushTask(ctx, op, capID, handle)
		mustWork(t, err)
		binding, err := task.Reserve(ctx, gateway.PushBinding{ID: "notifications", Destination: endpointA + "/callback"}, time.Now().Add(time.Minute))
		mustWork(t, err)
		mustWork(t, task.Settle(ctx, binding, gateway.PushConfirmed))
		callbackBearer = binding.Credential
		checkOriginalBindings(t, service)

		refresh.Store(true)
		receipt, err = register(ctx, client, op.Namespace, upstreamID)
		mustWork(t, err)
		checkReceipt(t, receipt, endpointA, true, false)
		checkRegistry(t, client, service, ctx, endpointA, true, false)
		checkOriginalBindings(t, service)
		checkCounts(t, 7, 5)
	})
	if t.Failed() {
		return
	}

	targets[upstreamID] = target(origin+"/card/b", endpointB)
	t.Run("restart, failed registration and endpoint replacement", func(t *testing.T) {
		client, service := start(t, roots)
		ctx := rpcauth.Outgoing(t.Context(), opToken)
		checkCounts(t, 7, 5)
		checkRegistry(t, client, service, ctx, endpointA, true, false)
		checkOriginalBindings(t, service)

		_, err := register(ctx, client, op.Namespace, upstreamID)
		wantStatus(t, err, codes.Unavailable)
		checkRegistry(t, client, service, ctx, endpointA, true, false)
		checkCounts(t, 8, 6)
		replacementAvailable.Store(true)
		receipt, err := register(ctx, client, op.Namespace, upstreamID)
		mustWork(t, err)
		checkReceipt(t, receipt, endpointB, false, false)
		checkRegistry(t, client, service, ctx, endpointB, false, false)
		_, err = service.ResolveA2ATask(ctx, op, capID, handle)
		if !errors.Is(err, gateway.ErrNotFound) {
			t.Fatalf("replacement left old task accessible: %v", err)
		}
		_, err = service.ResolvePushDelivery(ctx, callbackBearer)
		if !errors.Is(err, gateway.ErrNotFound) {
			t.Fatalf("replacement left old callback authorized: %v", err)
		}

		_, err = client.PutUpstream(ctx, &gatewayv1.PutUpstreamRequest{Namespace: op.Namespace, Upstream: &gatewayv1.Upstream{Id: upstreamID, Protocol: gatewayv1.Protocol_PROTOCOL_A2A, Endpoint: endpointA}})
		mustWork(t, err)
		checkRegistry(t, client, service, ctx, endpointA, true, true)
		checkOriginalBindings(t, service)
		checkCounts(t, 9, 7)
	})
}

func TestGatewayRejectsLegacyCardConfiguration(t *testing.T) {
	path := writeTestSettings(t, serviceSettings{})
	mustWork(t, os.WriteFile(path, []byte(`{"gateway":{"a2a_cards":[]}}`), 0o600))
	_, err := config.Resolve(Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: path})
	if err == nil || !strings.Contains(err.Error(), "invalid or ambiguous configuration JSON") {
		t.Fatalf("legacy startup field was not rejected by the strict loader: %v", err)
	}
}
