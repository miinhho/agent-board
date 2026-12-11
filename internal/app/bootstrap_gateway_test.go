package app

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	gatewaydomain "github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	metricexport "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	traceexport "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func TestBootstrapInstalledGatewayLiveAuthorityAndTelemetry(t *testing.T) {
	for _, split := range []bool{false, true} {
		name := "joined"
		if split {
			name = "split"
		}
		t.Run(name, func(t *testing.T) { testInstalledGateway(t, split) })
	}
}

func testInstalledGateway(t *testing.T, split bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const ns = "red"
	dir := t.TempDir()
	accessDB := bootstrapStatePath(t, dir, "access")
	store, err := accessstorage.OpenSQLite(ctx, accessDB)
	mustWork(t, err)
	admin := bootstrapInboxAuthority(t, store)
	_, err = store.CreateNamespace(ctx, admin, "red", ns)
	mustWork(t, err)
	actor := addInboxAuthorityPrincipal(t, store, admin, "gateway-user", identity.User, ns, access.Operator)
	issue := func(name string) access.Issuance {
		out, err := store.IssueCredential(ctx, admin, name, actor, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: name}, nil })
		mustWork(t, err)
		return out
	}
	issued, spare := issue("operator-live"), issue("operator-spare")
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	var dispatches atomic.Int32
	var mcpRequests atomic.Int32
	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "installed-peer"}, nil)
	mcpServer.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "exact MCP result"}}}, nil
	})
	mcpHTTP := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	releaseSecond := make(chan struct{})
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("upstream received ingress credentials")
		}
		switch r.URL.Path {
		case "/mcp":
			mcpRequests.Add(1)
			mcpHTTP.ServeHTTP(w, r)
			return
		case "/card":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(a2a.AgentCard{
				Name: "Fixture", Version: "1", Description: "Installed Gateway fixture",
				SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface("https://"+r.Host+"/a2a", a2a.TransportProtocolJSONRPC)},
				Capabilities:        a2a.AgentCapabilities{Streaming: true}, DefaultInputModes: []string{"text/plain"},
				DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{},
			})
			return
		}
		if r.Header.Get("A2A-Version") != "1.0" {
			t.Error("upstream received wrong A2A protocol version")
		}
		var request struct {
			ID     string
			Method string
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		if request.Method == "SendStreamingMessage" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{\"task\":{\"id\":\"remote-work\",\"contextId\":\"fixture-context\",\"status\":{\"state\":\"TASK_STATE_WORKING\"}}}}\n\n", request.ID)
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-releaseSecond:
				_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{\"task\":{\"id\":\"remote-work\",\"contextId\":\"fixture-context\",\"status\":{\"state\":\"TASK_STATE_COMPLETED\",\"message\":{\"messageId\":\"private-later\",\"role\":\"ROLE_AGENT\",\"parts\":[{\"text\":\"must not reach revoked caller\"}]}}}}}\n\n", request.ID)
				_ = http.NewResponseController(w).Flush()
			case <-r.Context().Done():
			}
			return
		}
		if request.Method != "SendMessage" {
			t.Errorf("unexpected upstream request: %s", request.Method)
			return
		}
		dispatches.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": map[string]any{
			"message": map[string]any{"messageId": "fixture-reply", "contextId": "fixture-context", "role": "ROLE_AGENT",
				"parts": []any{map[string]any{"text": "exact upstream"}}},
		}})
	}))
	t.Cleanup(upstream.Close)
	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(upstream.Certificate())

	var tracesHTTP, tracesGRPC, metricsHTTP atomic.Bool
	collector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer collector-fixture" {
			t.Error("OTLP did not use the destination credential")
		}
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		switch r.URL.Path {
		case "/v1/traces":
			var spans traceexport.ExportTraceServiceRequest
			if err := proto.Unmarshal(payload, &spans); err != nil {
				t.Error(err)
				return
			}
			for _, resource := range spans.GetResourceSpans() {
				for _, scope := range resource.GetScopeSpans() {
					for _, span := range scope.GetSpans() {
						if span.GetName() == "gateway.a2a.http" {
							tracesHTTP.Store(true)
						}
						if strings.Contains(span.GetName(), "GatewayService/PutUpstream") {
							tracesGRPC.Store(true)
						}
					}
				}
			}
		case "/v1/metrics":
			var metrics metricexport.ExportMetricsServiceRequest
			if err := proto.Unmarshal(payload, &metrics); err != nil {
				t.Error(err)
				return
			}
			for _, resource := range metrics.GetResourceMetrics() {
				for _, scope := range resource.GetScopeMetrics() {
					for _, metric := range scope.GetMetrics() {
						if metric.GetName() == "agent_board.gateway.request.duration" && len(metric.GetHistogram().GetDataPoints()) > 0 {
							metricsHTTP.Store(true)
						}
					}
				}
			}
		default:
			t.Errorf("unselected OTLP path: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)
	collectorRoots := x509.NewCertPool()
	collectorRoots.AddCert(collector.Certificate())
	tel := &config.OTLPReady{Signals: config.ParseOTLPSignals([]string{"traces", "metrics"}), HeaderName: "Authorization", HeaderValue: "Bearer collector-fixture",
		TLS: &tls.Config{RootCAs: collectorRoots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}}
	tel.Endpoints[0], tel.Endpoints[1] = collector.URL+"/v1/traces", collector.URL+"/v1/metrics"

	ca, key := bootstrapTestCertificate(t, 1, nil, nil, 0)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	leaf := func(serial int64, usage x509.ExtKeyUsage) tls.Certificate {
		cert, _ := bootstrapTestCertificate(t, serial, ca.Leaf, key, usage)
		return cert
	}
	server := func(cert tls.Certificate) *tls.Config {
		return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	clientTLS := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	addr := func() string {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		mustWork(t, err)
		address := ln.Addr().String()
		mustWork(t, ln.Close())
		return address
	}
	accessAddress, gatewayAddress, httpAddress := addr(), addr(), addr()
	accessTLS, gatewayTLS, httpTLS := server(leaf(2, x509.ExtKeyUsageServerAuth)), server(leaf(3, x509.ExtKeyUsageServerAuth)), server(leaf(4, x509.ExtKeyUsageServerAuth))
	accessReady := config.BootstrapReady{Deployment: config.Deployment{Roles: []Role{config.Access}, Listen: accessAddress, RPCTLS: accessTLS,
		Databases: map[Role]config.Database{config.Access: {SQLite: accessDB}}},
		ManagedServices: config.ManagedServices{Access: config.AccessReady{AuthorityID: authority}}}
	gatewayInputs := &config.GatewayReady{HTTP: config.ListenerReady{Address: httpAddress, TLS: httpTLS}, Roots: upstreamRoots}
	routes := &config.GatewayRoutes{
		A2A: map[string]a2aRoute{"/agent": {Namespace: ns, CapabilityID: "agent"}},
		MCP: map[string]mcpRoute{"/mcp": {Namespace: ns, VirtualServerID: "mcp-tools"}},
		A2ACardTargets: gatewaydomain.CardTargets{ns: {"provider": {
			CardURL: upstream.URL + "/card", ApprovedEndpoints: []string{upstream.URL + "/a2a"}, RequireStreaming: true,
		}}},
	}
	gatewayReady := config.BootstrapReady{Deployment: config.Deployment{Roles: []Role{Gateway}, Listen: gatewayAddress, RPCTLS: gatewayTLS, GatewayRoutes: routes,
		Databases: map[Role]config.Database{Gateway: {SQLite: bootstrapStatePath(t, dir, "gateway")}}},
		ManagedServices: config.ManagedServices{Gateway: gatewayInputs}, Telemetry: tel}
	start := func(ready config.BootstrapReady) func() {
		life, end := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() {
			result <- serveManifest(life, ready)
		}()
		stop := sync.OnceFunc(func() { end(); mustWork(t, <-result) })
		t.Cleanup(stop)
		return stop
	}
	var stopAccess, stopGateway func()
	if split {
		client, private := leaf(5, x509.ExtKeyUsageClientAuth), leaf(6, x509.ExtKeyUsageServerAuth)
		decision := server(private)
		decision.ClientCAs = roots
		privateAddr := addr()
		accessReady.Access.GatewayDecision = &config.DecisionReady{ListenerReady: config.ListenerReady{Address: privateAddr, TLS: decision}, Client: client.Leaf}
		service := clientTLS.Clone()
		service.Certificates = []tls.Certificate{client}
		service.VerifyConnection = bootstrapVerifyPeerLeaf(private.Leaf)
		gatewayReady.Access = config.AccessReady{AuthorityID: authority, GatewayTarget: privateAddr, Clients: map[Role]*tls.Config{Gateway: service}}
		stopAccess = start(accessReady)
		stopGateway = start(gatewayReady)
		decisionConn, err := dialInstalledPeer(privateAddr, service)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, decisionConn.Close()) })
		_, err = accessv1.NewAccessManagementServiceClient(decisionConn).ListAudit(ctx, &accessv1.ListAuditRequest{}, grpc.WaitForReady(true))
		assertInboxCode(t, err, codes.Unimplemented)
	} else {
		accessReady.Gateway, accessReady.GatewayRoutes, accessReady.Telemetry = gatewayInputs, routes, tel
		accessReady.Roles = append(accessReady.Roles, Gateway)
		accessReady.Databases[Gateway] = gatewayReady.Databases[Gateway]
		accessReady.GatewayListener = config.ListenerReady{Address: gatewayAddress, TLS: gatewayTLS}
		stopGateway = start(accessReady)
	}
	conn, err := dialInstalledPeer(gatewayAddress, clientTLS)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	adminConn, err := dialInstalledPeer(accessAddress, clientTLS)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, adminConn.Close()) })
	management := accessv1.NewAccessManagementServiceClient(adminConn)
	adminCtx := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, admin), grpctransport.AuthorityIDHeader, authority)
	gateway := gatewayv1.NewGatewayServiceClient(conn)
	user, spareCtx := rpcauth.Outgoing(ctx, issued.Bearer), rpcauth.Outgoing(ctx, spare.Bearer)
	_, err = accessv1.NewAccessManagementServiceClient(conn).ListAudit(ctx, &accessv1.ListAuditRequest{}, grpc.WaitForReady(true))
	assertInboxCode(t, err, codes.Unimplemented)
	call := func(endpoint string, who context.Context, want codes.Code) {
		_, err := gateway.PutUpstream(who, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{Id: "provider", Endpoint: endpoint, Protocol: gatewayv1.Protocol_PROTOCOL_A2A}}, grpc.WaitForReady(true))
		assertInboxCode(t, err, want)
	}
	call(strings.Replace(upstream.URL, "https://", "http://", 1)+"/a2a", user, codes.InvalidArgument)
	call(upstream.URL+"/a2a", user, codes.OK)
	_, err = gateway.RegisterA2ACard(user, &gatewayv1.RegisterA2ACardRequest{Namespace: ns, UpstreamId: "provider"})
	mustWork(t, err)
	_, err = gateway.PutCapability(user, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{Id: "agent", UpstreamId: "provider", Protocol: gatewayv1.Protocol_PROTOCOL_A2A, Permission: "invoke"}})
	mustWork(t, err)
	_, err = gateway.SetGrant(user, &gatewayv1.SetGrantRequest{Namespace: ns, Allowed: true, Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: actor.SubjectID, Permission: "invoke"}})
	mustWork(t, err)
	_, err = gateway.PutUpstream(user, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{Id: "mcp", Endpoint: upstream.URL + "/mcp", Protocol: gatewayv1.Protocol_PROTOCOL_MCP}})
	mustWork(t, err)
	_, err = gateway.PutCapability(user, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{Id: "echo", UpstreamId: "mcp", UpstreamTool: "echo", Protocol: gatewayv1.Protocol_PROTOCOL_MCP, Permission: "invoke"}})
	mustWork(t, err)
	_, err = gateway.PutVirtualServer(user, &gatewayv1.PutVirtualServerRequest{Namespace: ns, VirtualServer: &gatewayv1.VirtualServer{Id: "mcp-tools", Tools: []*gatewayv1.ToolBinding{{Alias: "echo", CapabilityId: "echo"}}}})
	mustWork(t, err)

	transport := &http.Transport{TLSClientConfig: clientTLS.Clone()}
	t.Cleanup(transport.CloseIdleConnections)
	web := &http.Client{Transport: transport}
	invoke := func(token string, count int32, code int) {
		t.Helper()
		body := `{"jsonrpc":"2.0","id":"public-1","method":"SendMessage","params":{"message":{"messageId":"source","role":"ROLE_USER","parts":[{"text":"request"}]}}}`
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+httpAddress+"/agent", strings.NewReader(body))
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("A2A-Version", "1.0")
		req.Header.Set("Content-Type", "application/json")
		resp, err := web.Do(req)
		mustWork(t, err)
		data, err := io.ReadAll(resp.Body)
		mustWork(t, err)
		mustWork(t, resp.Body.Close())
		if resp.StatusCode != code || dispatches.Load() != count || code == http.StatusOK && !strings.Contains(string(data), "exact upstream") {
			t.Fatalf("A2A status=%d dispatches=%d body=%s", resp.StatusCode, dispatches.Load(), data)
		}
	}
	openMCP := func(bearer string) (*mcp.ClientSession, *installedMCPClientTransport) {
		t.Helper()
		authenticated := &installedMCPClientTransport{base: transport, bearer: bearer}
		session, err := mcp.NewClient(&mcp.Implementation{Name: "installed-caller"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
			Endpoint: "https://" + httpAddress + "/mcp", HTTPClient: &http.Client{Transport: authenticated}, DisableStandaloneSSE: true,
		}, nil)
		mustWork(t, err)
		t.Cleanup(func() { _ = session.Close() })
		return session, authenticated
	}
	useMCP := func(session *mcp.ClientSession) {
		t.Helper()
		before := mcpRequests.Load()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo"})
		mustWork(t, err)
		if len(result.Content) != 1 || result.IsError || mcpRequests.Load() <= before {
			t.Fatalf("MCP did not dispatch successfully: %+v", result)
		}
		if text, ok := result.Content[0].(*mcp.TextContent); !ok || text.Text != "exact MCP result" {
			t.Fatalf("MCP returned unexpected content: %+v", result.Content)
		}
	}
	rejectMCP := func(session *mcp.ClientSession, transport *installedMCPClientTransport, want int) {
		t.Helper()
		before := mcpRequests.Load()
		transport.status.Store(0)
		_, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo"})
		if err == nil || int(transport.status.Load()) != want || mcpRequests.Load() != before {
			t.Fatalf("MCP error=%v HTTP status=%d, want %d, provider requests=%d (was %d)", err, transport.status.Load(), want, mcpRequests.Load(), before)
		}
	}
	mcpSession, mcpClient := openMCP(issued.Bearer)
	useMCP(mcpSession)
	streamReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+httpAddress+"/agent", strings.NewReader(
		`{"jsonrpc":"2.0","id":"stream-1","method":"SendStreamingMessage","params":{"message":{"messageId":"stream-source","role":"ROLE_USER","parts":[{"text":"request"}]}}}`))
	mustWork(t, err)
	streamReq.Header.Set("Authorization", "Bearer "+issued.Bearer)
	streamReq.Header.Set("A2A-Version", "1.0")
	streamReq.Header.Set("Content-Type", "application/json")
	streamReq.Header.Set("Accept", "text/event-stream")
	stream, err := web.Do(streamReq)
	mustWork(t, err)
	defer func() { _ = stream.Body.Close() }()
	if stream.StatusCode != http.StatusOK || !strings.HasPrefix(stream.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected stream response: %d %s", stream.StatusCode, stream.Header.Get("Content-Type"))
	}
	scanner := bufio.NewScanner(stream.Body)
	next := func() string {
		t.Helper()
		for scanner.Scan() {
			if data, ok := strings.CutPrefix(scanner.Text(), "data:"); ok {
				return data
			}
		}
		mustWork(t, scanner.Err())
		t.Fatal("missing next A2A event")
		return ""
	}
	if first := next(); !strings.Contains(first, `"id":"stream-1"`) || !strings.Contains(first, "TASK_STATE_WORKING") || strings.Contains(first, "remote-work") {
		t.Fatalf("unexpected first A2A event: %s", first)
	}
	invoke(issued.Bearer, 1, http.StatusOK)
	_, err = management.RevokeCredential(adminCtx, &accessv1.RevokeCredentialRequest{RequestId: "revoke-gateway", Principal: &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_USER, SubjectId: actor.SubjectID}, CredentialId: issued.Receipt.Event.Result.Credential.ID})
	mustWork(t, err)
	close(releaseSecond)
	if denied := next(); !strings.Contains(denied, `"code":-32001`) || strings.Contains(denied, "must not reach revoked caller") {
		t.Fatalf("revoked A2A stream emitted unexpected event: %s", denied)
	}
	rejectMCP(mcpSession, mcpClient, http.StatusUnauthorized)
	call(upstream.URL, user, codes.Unauthenticated)
	invoke(issued.Bearer, 1, http.StatusUnauthorized)
	if split {
		invoke(spare.Bearer, 2, http.StatusOK)
		spareSession, spareClient := openMCP(spare.Bearer)
		useMCP(spareSession)
		stopAccess()
		call(upstream.URL, spareCtx, codes.Unavailable)
		invoke(spare.Bearer, 2, http.StatusServiceUnavailable)
		rejectMCP(spareSession, spareClient, http.StatusServiceUnavailable)
	}
	stopGateway()
	if !tracesHTTP.Load() || !tracesGRPC.Load() || !metricsHTTP.Load() {
		t.Fatalf("installed activity not flushed: HTTP spans=%t gRPC spans=%t HTTP metrics=%t", tracesHTTP.Load(), tracesGRPC.Load(), metricsHTTP.Load())
	}
}

type installedMCPClientTransport struct {
	base   http.RoundTripper
	bearer string
	status atomic.Int32
}

func (c *installedMCPClientTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+c.bearer)
	resp, err := c.base.RoundTrip(req)
	if err == nil {
		c.status.Store(int32(resp.StatusCode))
	}
	return resp, err
}

func TestBootstrapLastListenerConflictDoesNotActivateTelemetryOrStores(t *testing.T) {
	var accepts atomic.Int32
	collector := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("collector should not receive a request") }))
	collector.Listener = manifestAcceptWitness{Listener: collector.Listener, accepts: &accepts}
	collector.StartTLS()
	t.Cleanup(collector.Close)
	roots := x509.NewCertPool()
	roots.AddCert(collector.Certificate())
	httpSocket, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	t.Cleanup(func() { _ = httpSocket.Close() })
	root, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	address := root.Addr().String()
	mustWork(t, root.Close())
	ready := config.BootstrapReady{Deployment: config.Deployment{Roles: []Role{config.Access, Gateway}, Listen: address,
		GatewayRoutes: &config.GatewayRoutes{},
		Databases: map[Role]config.Database{config.Access: {SQLite: filepath.Join(t.TempDir(), "state", "access.sqlite")},
			Gateway: {SQLite: filepath.Join(t.TempDir(), "state", "gateway.sqlite")}}},
		GatewayListener: config.ListenerReady{Address: "127.0.0.1:0"},
		ManagedServices: config.ManagedServices{Gateway: &config.GatewayReady{
			HTTP: config.ListenerReady{Address: httpSocket.Addr().String()}}},
		Telemetry: &config.OTLPReady{Signals: config.ParseOTLPSignals([]string{"traces"}),
			Endpoints: [3]string{collector.URL + "/v1/traces"}, TLS: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}}}
	err = serveManifest(t.Context(), ready)
	for _, path := range []string{ready.Databases[config.Access].SQLite, ready.Databases[Gateway].SQLite} {
		if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
			t.Fatalf("reserved storage before all binds succeeded: %v", err)
		}
	}
	if err == nil || accepts.Load() != 0 {
		t.Fatalf("failed reservation: %v, collector TCP accepts: %d", err, accepts.Load())
	}
	bound, err := net.Listen("tcp4", address)
	mustWork(t, err)
	mustWork(t, bound.Close())
}

type manifestAcceptWitness struct {
	net.Listener
	accepts *atomic.Int32
}

func (l manifestAcceptWitness) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepts.Add(1)
	}
	return c, err
}

func TestInstalledGatewayHTTPForcesPartialBodyAndJoinsHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ca, key := bootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, _ := bootstrapTestCertificate(t, 2, ca.Leaf, key, x509.ExtKeyUsageServerAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	reading, closed, release := make(chan struct{}), make(chan error, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	server := newManifestHTTP(&tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12}, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(reading)
		_, err := io.Copy(io.Discard, r.Body)
		closed <- err
		<-release
	}))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	client, err := (&tls.Dialer{Config: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}}).DialContext(ctx, "tcp", listener.Addr().String())
	mustWork(t, err)
	defer func() { _ = client.Close() }()
	_, err = fmt.Fprint(client, "POST /tool HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\npartial")
	mustWork(t, err)
	select {
	case <-reading:
	case <-ctx.Done():
		t.Fatal("handler never began reading the incomplete body")
	}
	stopped := make(chan struct{})
	go func() { server.Stop(); close(stopped) }()
	select {
	case err := <-closed:
		if err == nil {
			t.Error("partial body looked complete")
		}
	case <-ctx.Done():
		t.Fatal("forced close did not unblock client read")
	}
	select {
	case <-stopped:
		t.Fatal("shutdown returned before handler joined")
	case <-time.After(40 * time.Millisecond):
	}
	unblock()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("handler exited but shutdown did not finish")
	}
	if err := <-done; err != grpc.ErrServerStopped {
		t.Fatalf("Serve returned %v", err)
	}
}
