package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/trace"
	logs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	traces "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const joinedParent = "00-89abcdef0123456789abcdef01234567-0123456789abcdef-01"
const privateObservationValue = "private-value-must-not-be-exported"
const privateA2ABody = "private-a2a-description-sentinel"
const privateMCPHTTPBody = "private-mcp-http-argument-sentinel"
const privateMCPGRPCBody = "private-mcp-grpc-argument-sentinel"

func TestGatewayInboxOTLP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const namespace = "joined"
	fixture := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, fixture.dir)
	createInstalledNamespaces(t, ctx, store, admin, namespace)
	user := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "user", identity.User, namespace, access.Operator)}
	worker := addInstalledPrincipal(t, ctx, store, admin, "worker", identity.Workload, namespace, access.Member)
	userToken := issueInstalledBearer(t, ctx, store, admin, "user", user.Principal)
	workerToken := issueInstalledBearer(t, ctx, store, admin, "worker", worker)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	exports, telemetry := startSignalSink(fixture, admin, userToken, workerToken, "provider-key", "grpc-ingress", privateA2ABody, privateMCPHTTPBody, privateMCPGRPCBody)
	commands := make(chan installedWorkflowCommand, 2)
	_, workspace := fixture.workspaceProvider(func(mux *http.ServeMux) {
		mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
			var command installedWorkflowCommand
			if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
				t.Error(err)
				http.Error(w, "invalid command", http.StatusBadRequest)
				return
			}
			select {
			case commands <- command:
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, err := fmt.Fprintf(w, "data: {\"type\":\"init\",\"text\":%q}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n", command.Env["AGENT_BOARD_ATTEMPT_ID"])
			if err != nil {
				t.Error(err)
			}
		})
	})
	var inbox inboxv1.InboxServiceClient
	inboxReady := make(chan struct{})
	publisher := rpcauth.Outgoing(ctx, userToken)

	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "joined-fixture"}, nil)
	mcpWire := [2]chan trace.SpanContext{make(chan trace.SpanContext, 1), make(chan trace.SpanContext, 1)}
	mcpServer.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var input struct{ Proof string }
		if err := json.Unmarshal(req.Params.Arguments, &input); err != nil {
			return nil, err
		}
		i := 0
		switch input.Proof {
		case privateMCPHTTPBody:
		case privateMCPGRPCBody:
			i = 1
		default:
			return nil, fmt.Errorf("missing expected MCP fixture argument")
		}
		select {
		case mcpWire[i] <- trace.SpanContextFromContext(ctx):
		default:
			t.Error("unexpected second MCP tool call for one fixture argument")
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "mcp executed"}}}, nil
	})
	mcpProxy := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	var mcpCalls, a2aCalls atomic.Int32
	parents := make(chan trace.SpanContext, 1)
	const upstreamCA = "joined-upstream-ca.pem"
	providerRPC := fixture.serveTrustedEndpoint(upstreamCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/card" {
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(a2a.AgentCard{
				Name: "Fixture", Version: "1", Description: "Joined trace fixture",
				SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface("https://"+r.Host+"/a2a", a2a.TransportProtocolJSONRPC)},
				DefaultInputModes:   []string{"text/plain"}, DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{},
			}); err != nil {
				t.Error(err)
			}
			return
		}
		parent := tracecontext.Parse(r.Header.Get(tracecontext.Header))
		if !parent.IsValid() || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Baggage") != "" || r.Header.Get("Tracestate") != "" {
			t.Error("upstream lost trace identity or received ingress credentials/metadata")
			http.Error(w, "bad upstream context", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/mcp":
			mcpCalls.Add(1)
			mcpProxy.ServeHTTP(w, r.WithContext(trace.ContextWithRemoteSpanContext(r.Context(), parent)))
		case "/a2a":
			a2aCalls.Add(1)
			var call struct{ ID, Params json.RawMessage }
			if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
				t.Error(err)
				return
			}
			if !bytes.Contains(call.Params, []byte(privateA2ABody)) {
				t.Error("A2A upstream did not receive the fixture request body")
			}
			select {
			case parents <- parent:
			default:
				t.Error("unexpected additional A2A call")
			}
			select {
			case <-inboxReady:
			case <-r.Context().Done():
				return
			}
			pub := metadata.AppendToOutgoingContext(rpcauth.Outgoing(r.Context(), userToken), tracecontext.Header, r.Header.Get(tracecontext.Header))
			if _, err := inbox.Publish(pub, &inboxv1.PublishRequest{Namespace: user.Namespace, Topic: "wake", MessageId: "joined-event", Payload: []byte(`{"payload":"` + privateObservationValue + `"}`)}); err != nil {
				t.Error(err)
				http.Error(w, "publication failed", http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"message":{"contextId":"conversation","messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"a2a published"}]}}}`, call.ID); err != nil {
				t.Error(err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	gatewayRPC, gatewayHTTP := fixture.listener("gateway"), fixture.listener("gateway-http")
	workflow := fixture.workflow(authority, namespace, worker.SubjectID, workerToken, workspace, false, true, func(doc *installedDocument) {
		doc.Roles = append(doc.Roles, "gateway")
		doc.Listeners["gateway"] = gatewayRPC
		doc.Gateway = installedFields{
			"database": installedDatabase("gateway"), "http": gatewayHTTP, "upstream_ca": upstreamCA,
			"a2a_paths": map[string]a2ahttp.Route{"/a2a": {Namespace: namespace, CapabilityID: "a2a-cap"}},
			"mcp_paths": map[string]mcphttp.Route{"/mcp": {Namespace: namespace, VirtualServerID: "mcp-tools"}},
			"a2a_card_targets": gateway.CardTargets{namespace: {"a2a": {
				CardURL: providerRPC.URL + "/card", ApprovedEndpoints: []string{providerRPC.URL + "/a2a"},
			}}},
		}
		doc.Telemetry = telemetry
	})
	stop := workflow.start(fixture, ctx)
	tls := fixture.clientTLS()
	workspaceConn := dialInstalledRPC(t, workflow.workspace.GRPC, tls)
	executionConn := dialInstalledRPC(t, workflow.execution.GRPC, tls)
	inbox = inboxv1.NewInboxServiceClient(dialInstalledRPC(t, workflow.inbox.GRPC, tls))
	close(inboxReady)
	gatewayClient := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, tls))
	configureInstalledWorkflow(t, publisher, user, worker, workspaceConn, executionConn)
	_, err := inbox.RegisterSubscription(publisher, &inboxv1.RegisterSubscriptionRequest{
		Namespace: namespace, Topic: "wake", SubscriptionId: "event-trigger", WorkloadId: worker.SubjectID,
	}, grpc.WaitForReady(true))
	mustWork(t, err)
	space, err := workspacev1.NewWorkspaceServiceClient(workspaceConn).CreateWorkspace(publisher, &workspacev1.CreateWorkspaceRequest{Namespace: namespace, OperationId: "joined-space"})
	mustWork(t, err)
	_, err = executionv1.NewExecutionServiceClient(executionConn).CreateTask(publisher, &executionv1.CreateTaskRequest{Namespace: namespace, OperationId: "joined-task", Spec: &executionv1.TaskSpec{
		WorkspaceId: space.GetWorkspace().GetId(), Argv: []string{"program"}, Schedule: &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_EVENT},
		SignalSubscriptionId: "event-trigger", SignalPublisher: &executionv1.Publisher{SubjectId: user.SubjectID, Kind: string(user.Kind)},
	}})
	mustWork(t, err)
	bindTelemetryRoutes(t, publisher, gatewayClient, providerRPC.URL, user)
	base := "https://" + gatewayHTTP.GRPC
	transport := &http.Transport{TLSClientConfig: tls.Clone()}
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{Transport: transport}
	const send = `{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"joined","role":"ROLE_USER","parts":[{"text":"` + privateA2ABody + `"}]}}}`
	invoke := func(token string) (int, string) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/a2a", strings.NewReader(send))
		mustWork(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("A2A-Version", "1.0")
		addJoinedHeaders(r, token)
		resp, err := httpClient.Do(r)
		mustWork(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		mustWork(t, err)
		return resp.StatusCode, string(body)
	}
	if code, _ := invoke(workerToken); code != http.StatusNotFound || a2aCalls.Load() != 0 {
		t.Fatalf("denied A2A request reached upstream: %d / %d calls", code, a2aCalls.Load())
	}
	if code, body := invoke(userToken); code != http.StatusOK || !strings.Contains(body, "a2a published") {
		t.Fatalf("A2A reply: %d %s", code, body)
	}
	readWireParent := func(src <-chan trace.SpanContext) trace.SpanContext {
		t.Helper()
		select {
		case parent := <-src:
			if parent.IsValid() {
				return parent
			}
			t.Fatal("invalid traceparent observed upstream")
		case <-ctx.Done():
			t.Fatal("no traceparent observed upstream")
		}
		return trace.SpanContext{}
	}
	parent := readWireParent(parents)
	session, err := mcp.NewClient(&mcp.Implementation{Name: "otel-test"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: base + "/mcp", HTTPClient: &http.Client{Transport: joinedClientTransport{base: transport, token: userToken}}, DisableStandaloneSSE: true,
	}, nil)
	mustWork(t, err)
	defer func() { _ = session.Close() }()
	toolResult, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"proof": privateMCPHTTPBody}})
	mustWork(t, err)
	if len(toolResult.Content) != 1 || toolResult.Content[0].(*mcp.TextContent).Text != "mcp executed" {
		t.Fatalf("unexpected MCP HTTP result: %v", toolResult)
	}
	grpcTrace := metadata.AppendToOutgoingContext(publisher, tracecontext.Header, joinedParent, "tracestate", "vendor=grpc-ingress", "baggage", "private="+privateObservationValue)
	tool, err := gatewayClient.CallTool(grpcTrace, &gatewayv1.CallToolRequest{Namespace: namespace,
		VirtualServerId: "mcp-tools", Alias: "echo", ArgumentsJson: []byte(`{"proof":"` + privateMCPGRPCBody + `"}`),
	})
	mustWork(t, err)
	if !bytes.Contains(tool.GetResultJson(), []byte("mcp executed")) || mcpCalls.Load() == 0 {
		t.Fatalf("MCP gRPC did not invoke upstream: %s", tool.GetResultJson())
	}
	var command installedWorkflowCommand
	select {
	case command = <-commands:
	case <-ctx.Done():
		t.Fatal("timed out waiting for the event Run's Workspace command")
	}
	runID := command.Env["AGENT_BOARD_RUN_ID"]
	if runID == "" || !tracecontext.Parse(command.Env["TRACEPARENT"]).IsValid() {
		t.Fatalf("missing trace identity for event Run %q", runID)
	}
	for _, key := range []string{"TRACESTATE", "BAGGAGE", "AUTHORIZATION"} {
		if _, found := command.Env[key]; found {
			t.Errorf("Workspace command received %s", key)
		}
	}
	awaitLiveSignalAck(t, publisher, inbox, namespace, "event-trigger", "joined-event")
	exports.verify(t, ctx, runID, parent, [2]trace.SpanContext{readWireParent(mcpWire[0]), readWireParent(mcpWire[1])})
	accessClient := accessv1.NewAccessServiceClient(dialInstalledRPC(t, workflow.access.GRPC, tls))
	_, err = accessClient.GetCaller(installedAdminContext(ctx, admin, authority), &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
	mustWork(t, err)
	gate := &exportGate{entered: make(chan struct{}, 1), release: make(chan struct{}), canceled: make(chan struct{})}
	exports.gate.Store(gate)
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	_, err = gatewayClient.ListUpstreams(publisher, &gatewayv1.ListUpstreamsRequest{Namespace: namespace})
	mustWork(t, err)
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("the OTLP trace request never reached the blocked collector")
	}
	held, cancelHeld := context.WithTimeout(ctx, 3*time.Second)
	defer cancelHeld()
	heldPublisher := rpcauth.Outgoing(held, userToken)
	_, err = inbox.Publish(heldPublisher, &inboxv1.PublishRequest{Namespace: namespace, Topic: "wake", MessageId: "during-export", Payload: []byte(`{"payload":"next"}`)})
	mustWork(t, err)
	awaitLiveSignalAck(t, heldPublisher, inbox, namespace, "event-trigger", "during-export")
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		stop()
	}()
	// The Access listener closes after Execution joins its workers. It must
	// become unavailable while the same collector request is still held.
	untilInstalledExecution(t, held, func() bool {
		_, err := accessClient.GetCaller(installedAdminContext(held, admin, authority), &accessv1.GetCallerRequest{})
		return status.Code(err) == codes.Unavailable
	})
	select {
	case <-stopped:
		t.Fatal("manifest returned before the held OTLP export was released")
	case <-gate.canceled:
		t.Fatal("the collector request did not remain held through worker shutdown")
	default:
	}
	release()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("manifest did not shut down after collector release")
	}
}

func bindTelemetryRoutes(t *testing.T, ctx context.Context, g gatewayv1.GatewayServiceClient, base string, user identity.Actor) {
	t.Helper()
	for _, pair := range []struct {
		name, tool string
		protocol   gatewayv1.Protocol
	}{{"mcp", "echo", gatewayv1.Protocol_PROTOCOL_MCP}, {"a2a", "", gatewayv1.Protocol_PROTOCOL_A2A}} {
		_, err := g.PutUpstream(ctx, &gatewayv1.PutUpstreamRequest{Namespace: user.Namespace, Upstream: &gatewayv1.Upstream{Id: pair.name, Protocol: pair.protocol, Endpoint: base + "/" + pair.name}})
		mustWork(t, err)
		if pair.name == "a2a" {
			_, err = g.RegisterA2ACard(ctx, &gatewayv1.RegisterA2ACardRequest{Namespace: user.Namespace, UpstreamId: pair.name})
			mustWork(t, err)
		}
		_, err = g.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Namespace: user.Namespace, Capability: &gatewayv1.Capability{
			Id: pair.name + "-cap", Protocol: pair.protocol, UpstreamId: pair.name, UpstreamTool: pair.tool, Permission: pair.name + ".invoke",
		}})
		mustWork(t, err)
		_, err = g.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: user.Namespace, Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: user.SubjectID, Permission: pair.name + ".invoke"}, Allowed: true})
		mustWork(t, err)
	}
	_, err := g.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{Namespace: user.Namespace, VirtualServer: &gatewayv1.VirtualServer{Id: "mcp-tools", Tools: []*gatewayv1.ToolBinding{{Alias: "echo", CapabilityId: "mcp-cap"}}}})
	mustWork(t, err)
}

func addJoinedHeaders(r *http.Request, token string) {
	r.Header.Set(tracecontext.Header, joinedParent)
	r.Header.Set("tracestate", "vendor="+privateObservationValue)
	r.Header.Set("baggage", "private="+privateObservationValue)
	r.Header.Set("Cookie", "private="+privateObservationValue)
	r.Header.Set("Authorization", "Bearer "+token)
}

type joinedClientTransport struct {
	base  http.RoundTripper
	token string
}

func (c joinedClientTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	addJoinedHeaders(r, c.token)
	return c.base.RoundTrip(r)
}

type signalSink struct {
	spans   chan *traces.ExportTraceServiceRequest
	logs    chan *logs.ExportLogsServiceRequest
	metrics chan *metrics.ExportMetricsServiceRequest
	gate    *atomic.Pointer[exportGate]
}

type exportGate struct {
	entered    chan struct{}
	release    chan struct{}
	canceled   chan struct{}
	cancelOnce sync.Once
}

func startSignalSink(fixture *installedFixture, secrets ...string) (signalSink, installedFields) {
	t := fixture.t
	t.Helper()
	sink := signalSink{
		spans: make(chan *traces.ExportTraceServiceRequest, 64), logs: make(chan *logs.ExportLogsServiceRequest, 16),
		metrics: make(chan *metrics.ExportMetricsServiceRequest, 64), gate: new(atomic.Pointer[exportGate]),
	}
	secrets = append(secrets, privateObservationValue)
	const ca = "joined-collector-ca.pem"
	server := fixture.serveTrustedEndpoint(ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil || r.Method != http.MethodPost {
			http.Error(w, "invalid OTLP request", http.StatusBadRequest)
			return
		}
		for _, secret := range secrets {
			if bytes.Contains(raw, []byte(secret)) {
				t.Error("OTLP contained private input or credentials")
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		switch r.URL.Path {
		case "/v1/traces":
			if gate := sink.gate.Load(); gate != nil {
				select {
				case gate.entered <- struct{}{}:
				default:
				}
				select {
				case <-gate.release:
				case <-r.Context().Done():
					gate.cancelOnce.Do(func() { close(gate.canceled) })
					return
				}
			}
			collectSignal(t, raw, new(traces.ExportTraceServiceRequest), sink.spans)
		case "/v1/logs":
			collectSignal(t, raw, new(logs.ExportLogsServiceRequest), sink.logs)
		case "/v1/metrics":
			collectSignal(t, raw, new(metrics.ExportMetricsServiceRequest), sink.metrics)
		default:
			http.NotFound(w, r)
		}
	}))
	return sink, installedFields{"origin": server.URL, "signals": []string{"traces", "logs", "metrics"}, "ca": ca}
}

func collectSignal[T proto.Message](t *testing.T, raw []byte, msg T, dest chan<- T) {
	t.Helper()
	if err := proto.Unmarshal(raw, msg); err != nil {
		t.Error(err)
		return
	}
	select {
	case dest <- msg:
	default:
		// Periodic exports continue during application shutdown.
	}
}

func (s signalSink) verify(t *testing.T, ctx context.Context, runID string, publisher trace.SpanContext, mcpWire [2]trace.SpanContext) {
	t.Helper()
	var origin, a2aHandler, outbound *tracev1.Span
	var gatewayLatency bool
	var mcpOutbound [2]*tracev1.Span
	var logIDs, exemplarIDs []string
	client := tracecontext.Parse(joinedParent)
	publisherTrace, publisherSpan, clientSpan := publisher.TraceID(), publisher.SpanID(), client.SpanID()
	clientTrace := client.TraceID()
	fromCaller := func(span *tracev1.Span) bool {
		return bytes.Equal(span.GetTraceId(), clientTrace[:]) && bytes.Equal(span.GetParentSpanId(), clientSpan[:])
	}
	mcpParents := make(map[string]string)
	spanKey := func(traceID, spanID []byte) string { return string(traceID) + string(spanID) }
	mcpParentKind := func(span *tracev1.Span) string {
		return mcpParents[spanKey(span.GetTraceId(), span.GetParentSpanId())]
	}
	a2aHandlers := make(map[string]*tracev1.Span)
	for {
		if outbound != nil {
			a2aHandler = a2aHandlers[string(outbound.GetParentSpanId())]
		}
		mcpHTTP, mcpGRPC := mcpParentKind(mcpOutbound[0]) == "http", mcpParentKind(mcpOutbound[1]) == "grpc"
		if origin != nil && a2aHandler != nil && outbound != nil && mcpHTTP && mcpGRPC && gatewayLatency {
			id := string(origin.GetTraceId()) + string(origin.GetSpanId())
			if slices.Contains(logIDs, id) && slices.Contains(exemplarIDs, id) {
				break
			}
		}
		select {
		case request := <-s.spans:
			for _, res := range request.GetResourceSpans() {
				for _, scope := range res.GetScopeSpans() {
					for _, span := range scope.GetSpans() {
						switch {
						case span.GetName() == "execution.run.origin" && hasOTLPValue(span.GetAttributes(), "agent_board.run.id", runID):
							origin = span
						case span.GetName() == "gateway.a2a.upstream" && bytes.Equal(span.GetSpanId(), publisherSpan[:]):
							outbound = span
						case span.GetName() == "gateway.a2a.http" && fromCaller(span):
							a2aHandlers[string(span.GetSpanId())] = span
						case span.GetName() == "gateway.mcp.http" && fromCaller(span):
							mcpParents[spanKey(span.GetTraceId(), span.GetSpanId())] = "http"
						case strings.HasSuffix(span.GetName(), "GatewayService/CallTool") && fromCaller(span):
							mcpParents[spanKey(span.GetTraceId(), span.GetSpanId())] = "grpc"
						case span.GetName() == "gateway.mcp.upstream":
							for i, header := range mcpWire {
								tr, id := header.TraceID(), header.SpanID()
								if bytes.Equal(span.GetTraceId(), tr[:]) && bytes.Equal(span.GetSpanId(), id[:]) {
									mcpOutbound[i] = span
								}
							}
						}
					}
				}
			}
		case request := <-s.logs:
			for _, res := range request.GetResourceLogs() {
				for _, scope := range res.GetScopeLogs() {
					for _, record := range scope.GetLogRecords() {
						if record.GetEventName() == "execution.signal.accepted" && hasOTLPValue(record.GetAttributes(), "agent_board.run.id", runID) && hasOTLPValue(record.GetAttributes(), "agent_board.signal.outcome", "event") {
							logIDs = append(logIDs, string(record.GetTraceId())+string(record.GetSpanId()))
						}
					}
				}
			}
		case request := <-s.metrics:
			for _, res := range request.GetResourceMetrics() {
				for _, scope := range res.GetScopeMetrics() {
					for _, metric := range scope.GetMetrics() {
						switch metric.GetName() {
						case "agent_board.gateway.upstream.duration":
							for _, point := range metric.GetHistogram().GetDataPoints() {
								gatewayLatency = gatewayLatency || (point.GetCount() > 0 && hasOTLPValue(point.GetAttributes(), "agent_board.gateway.protocol", "a2a"))
							}
						case "agent_board.execution.signal.accepted":
							for _, point := range metric.GetSum().GetDataPoints() {
								if point.GetAsInt() != 1 || !hasOTLPValue(point.GetAttributes(), "agent_board.signal.outcome", "event") {
									continue
								}
								for _, ex := range point.GetExemplars() {
									exemplarIDs = append(exemplarIDs, string(ex.GetTraceId())+string(ex.GetSpanId()))
								}
							}
						}
					}
				}
			}
		case <-ctx.Done():
			t.Fatalf("OTLP join missing: origin=%t A2A server/client=%t/%t MCP HTTP/gRPC=%t/%t latency=%t logs=%d exemplars=%d",
				origin != nil, a2aHandler != nil, outbound != nil, mcpHTTP, mcpGRPC, gatewayLatency, len(logIDs), len(exemplarIDs))
		}
	}
	if !bytes.Equal(outbound.GetTraceId(), publisherTrace[:]) || !bytes.Equal(outbound.GetParentSpanId(), a2aHandler.GetSpanId()) {
		t.Fatal("A2A client span did not descend from Gateway ingress")
	}
	links := origin.GetLinks()
	if len(origin.GetParentSpanId()) != 0 || bytes.Equal(origin.GetTraceId(), publisherTrace[:]) || len(links) != 1 ||
		!bytes.Equal(links[0].GetTraceId(), publisherTrace[:]) || !bytes.Equal(links[0].GetSpanId(), publisherSpan[:]) || links[0].GetTraceState() != "" {
		t.Fatal("publisher was not an isolated link to the new Run origin")
	}
	if !slices.ContainsFunc(origin.GetEvents(), func(event *tracev1.Span_Event) bool {
		return event.GetName() == "execution.signal.accepted" && hasOTLPValue(event.GetAttributes(), "agent_board.signal.outcome", "event")
	}) {
		t.Fatal("Run origin omitted the committed signal event")
	}
}

func hasOTLPValue(attrs []*commonv1.KeyValue, key, value string) bool {
	return slices.ContainsFunc(attrs, func(a *commonv1.KeyValue) bool {
		return a.GetKey() == key && a.GetValue().GetStringValue() == value
	})
}
