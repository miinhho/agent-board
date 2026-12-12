//go:build !sqlite_only

package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/apptest"
	gatewaydomain "github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	metricexport "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	traceexport "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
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
	fixture := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, fixture.dir)
	_, err := store.CreateNamespace(ctx, admin, "red", ns)
	mustWork(t, err)
	actor := addInstalledPrincipal(t, ctx, store, admin, "gateway-user", identity.User, ns, access.Operator)
	issue := func(name string) access.Issuance {
		out, err := store.IssueCredential(ctx, admin, name, actor, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: name}, nil })
		mustWork(t, err)
		return out
	}
	issued, spare := issue("operator-live"), issue("operator-spare")
	member := addInstalledPrincipal(t, ctx, store, admin, "gateway-member", identity.User, ns, access.Member)
	memberToken := issueA2AFixtureCredential(t, ctx, store, admin, member)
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
	const upstreamCA = "upstream-ca.pem"
	upstream := fixture.serveTrustedEndpoint(upstreamCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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

	var tracesHTTP, tracesGRPC, metricsHTTP atomic.Bool
	const collectorCA, headerFile = "collector-ca.pem", "collector-header.json"
	const collectorBearer = "Bearer collector-fixture"
	collector := fixture.serveTrustedEndpoint(collectorCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != collectorBearer {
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
	signals := []string{"traces", "metrics"}
	fixture.writeJSON(headerFile, installedFields{
		"destination": installedFields{"origin": collector.URL, "signals": signals},
		"name":        "Authorization", "value": collectorBearer,
	})
	telemetry := installedFields{"origin": collector.URL, "signals": signals, "ca": collectorCA, "header_file": headerFile}
	accessRPC, gatewayRPC, gatewayHTTP := fixture.listener("access"), fixture.listener("gateway"), fixture.listener("gateway-http")
	httpAddress := gatewayHTTP.GRPC
	gatewayFields := installedFields{
		"database": installedDatabase("gateway"), "http": gatewayHTTP, "upstream_ca": upstreamCA,
		"inventory_path": "/inventory",
		"a2a_paths":      map[string]a2ahttp.Route{"/agent": {Namespace: ns, CapabilityID: "agent"}},
		"mcp_paths":      map[string]mcphttp.Route{"/mcp": {Namespace: ns, VirtualServerID: "mcp-tools"}},
		"a2a_card_targets": gatewaydomain.CardTargets{ns: {"provider": {
			CardURL: upstream.URL + "/card", ApprovedEndpoints: []string{upstream.URL + "/a2a"}, RequireStreaming: true,
		}}},
	}
	accessManifest, gatewayManifest, decision := fixture.gatewayManifests(split, authority, accessRPC, gatewayRPC, gatewayFields, telemetry)
	var stopAccess func()
	if split {
		stopAccess = fixture.start(ctx, accessManifest)
	}
	stopGateway := fixture.start(ctx, gatewayManifest)
	if split {
		decisionConn := dialInstalledRPC(t, decision.server.GRPC, fixture.peerClientTLS(decision))
		_, err := accessv1.NewAccessManagementServiceClient(decisionConn).ListAudit(ctx, &accessv1.ListAuditRequest{}, grpc.WaitForReady(true))
		assertInstalledRPCCode(t, err, codes.Unimplemented)
	}
	clientTLS := fixture.clientTLS()
	conn := dialInstalledRPC(t, gatewayRPC.GRPC, clientTLS)
	management := accessv1.NewAccessManagementServiceClient(dialInstalledRPC(t, accessRPC.GRPC, clientTLS))
	adminCtx := installedAdminContext(ctx, admin, authority)
	gateway := gatewayv1.NewGatewayServiceClient(conn)
	user, spareCtx := rpcauth.Outgoing(ctx, issued.Bearer), rpcauth.Outgoing(ctx, spare.Bearer)
	_, err = accessv1.NewAccessManagementServiceClient(conn).ListAudit(ctx, &accessv1.ListAuditRequest{}, grpc.WaitForReady(true))
	assertInstalledRPCCode(t, err, codes.Unimplemented)
	call := func(endpoint string, who context.Context, want codes.Code) {
		_, err := gateway.PutUpstream(who, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{Id: "provider", Endpoint: endpoint, Protocol: gatewayv1.Protocol_PROTOCOL_A2A}}, grpc.WaitForReady(true))
		assertInstalledRPCCode(t, err, want)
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
	inventory := func(method, query, token string, want int, expected ...string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "https://"+httpAddress+"/inventory?"+query, nil)
		mustWork(t, err)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := web.Do(req)
		mustWork(t, err)
		body, err := io.ReadAll(resp.Body)
		mustWork(t, err)
		mustWork(t, resp.Body.Close())
		if resp.StatusCode != want || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("inventory %s: status=%d body=%s", query, resp.StatusCode, body)
		}
		if want == http.StatusOK && (resp.Header.Get("Content-Type") != "application/json" || strings.Contains(string(body), upstream.URL)) {
			t.Fatalf("unexpected inventory response: %s", body)
		}
		for _, fragment := range expected {
			if !strings.Contains(string(body), fragment) {
				t.Fatalf("missing %q in inventory: %s", fragment, body)
			}
		}
	}
	const upstreams = "namespace=red&view=upstreams"
	inventory(http.MethodGet, upstreams, issued.Bearer, http.StatusOK, `"id":"mcp"`, `"protocol":"mcp"`, `"id":"provider"`)
	inventory(http.MethodGet, "namespace=red&view=servers", issued.Bearer, http.StatusOK, `"id":"mcp-tools"`)
	inventory(http.MethodGet, "namespace=red&view=tools&server=mcp-tools", issued.Bearer, http.StatusOK, `"alias":"echo"`, `"capability_id":"echo"`)
	inventory(http.MethodGet, "namespace=red&view=tools&server=missing", issued.Bearer, http.StatusNotFound)
	inventory(http.MethodGet, "namespace=red&namespace=blue&view=upstreams", issued.Bearer, http.StatusBadRequest)
	inventory(http.MethodGet, "namespace=blue&view=upstreams", issued.Bearer, http.StatusForbidden)
	inventory(http.MethodGet, upstreams, memberToken, http.StatusForbidden)
	inventory(http.MethodGet, upstreams, "", http.StatusUnauthorized)
	inventory(http.MethodPost, upstreams, issued.Bearer, http.StatusMethodNotAllowed)
	if dispatches.Load() != 0 || mcpRequests.Load() != 0 {
		t.Fatal("inventory dispatched an upstream request")
	}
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
	openMCP := func(bearer string) (*mcp.ClientSession, *apptest.BearerTransport) {
		t.Helper()
		authenticated := &apptest.BearerTransport{Base: transport, Bearer: bearer}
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
	rejectMCP := func(session *mcp.ClientSession, transport *apptest.BearerTransport, want int) {
		t.Helper()
		before := mcpRequests.Load()
		transport.Status.Store(0)
		_, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo"})
		if err == nil || int(transport.Status.Load()) != want || mcpRequests.Load() != before {
			t.Fatalf("MCP error=%v HTTP status=%d, want %d, provider requests=%d (was %d)", err, transport.Status.Load(), want, mcpRequests.Load(), before)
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
	inventory(http.MethodGet, upstreams, issued.Bearer, http.StatusUnauthorized)
	if split {
		invoke(spare.Bearer, 2, http.StatusOK)
		spareSession, spareClient := openMCP(spare.Bearer)
		useMCP(spareSession)
		stopAccess()
		call(upstream.URL, spareCtx, codes.Unavailable)
		invoke(spare.Bearer, 2, http.StatusServiceUnavailable)
		rejectMCP(spareSession, spareClient, http.StatusServiceUnavailable)
		inventory(http.MethodGet, upstreams, spare.Bearer, http.StatusServiceUnavailable)
	}
	stopGateway()
	if !tracesHTTP.Load() || !tracesGRPC.Load() || !metricsHTTP.Load() {
		t.Fatalf("installed activity not flushed: HTTP spans=%t gRPC spans=%t HTTP metrics=%t", tracesHTTP.Load(), tracesGRPC.Load(), metricsHTTP.Load())
	}
}
