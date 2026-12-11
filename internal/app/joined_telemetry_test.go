package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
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
	"go.uber.org/fx"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const joinedParent = "00-89abcdef0123456789abcdef01234567-0123456789abcdef-01"
const privateObservationValue = "private-value-must-not-be-exported"
const privateA2ABody = "private-a2a-description-sentinel"
const privateMCPHTTPBody = "private-mcp-http-argument-sentinel"
const privateMCPGRPCBody = "private-mcp-grpc-argument-sentinel"

func TestGatewayInboxOTLP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	user := identity.Actor{Namespace: "joined", Principal: identity.Principal{SubjectID: "user", Kind: identity.User}}
	worker := identity.Actor{Namespace: user.Namespace, Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	userToken, workerToken := strings.Repeat("u", 32), strings.Repeat("w", 32)
	exports := startSignalSink(t, userToken, workerToken, privateA2ABody, privateMCPHTTPBody, privateMCPGRPCBody)
	commands, release := make(chan workflowCommand, 2), make(chan struct{})
	provider := workflowProvider(t, commands, release, new(atomic.Int64))
	t.Cleanup(provider.Close)
	defer close(release)
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Inbox: &inboxSettings{},
		Gateway: &gatewaySettings{HTTPListen: "127.0.0.1:0",
			MCP: map[string]mcpRoute{"/mcp": {Namespace: user.Namespace, VirtualServerID: "mcp-tools"}},
			A2A: map[string]a2aRoute{"/a2a": {Namespace: user.Namespace, CapabilityID: "a2a-cap"}},
		},
		Workspace: &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Execution: &executionSettings{Workloads: map[string]map[string]workload{user.Namespace: {user.SubjectID: {SubjectID: worker.SubjectID, Token: workerToken}}}},
	}, []fixtureCredential{{Token: userToken, Principal: user}, {Token: workerToken, Principal: worker}}, user)
	var web *gatewayHTTP
	var workerProcess *executionProcess
	conn := testConnection(t, startRole(t, All, cfg, fx.Populate(&web, &workerProcess)))
	gateway, inbox := gatewayv1.NewGatewayServiceClient(conn), inboxv1.NewInboxServiceClient(conn)
	publisher := rpcauth.Outgoing(ctx, userToken)
	_, err := inbox.Subscribe(rpcauth.Outgoing(ctx, workerToken), &inboxv1.SubscribeRequest{Namespace: user.Namespace, Topic: "wake", SubscriptionId: "event-trigger"})
	mustWork(t, err)
	space, err := workspacev1.NewWorkspaceServiceClient(conn).CreateWorkspace(publisher, &workspacev1.CreateWorkspaceRequest{Namespace: user.Namespace, OperationId: "joined-space"})
	mustWork(t, err)
	_, err = executionv1.NewExecutionServiceClient(conn).CreateTask(publisher, &executionv1.CreateTaskRequest{Namespace: user.Namespace, OperationId: "joined-task", Spec: &executionv1.TaskSpec{
		WorkspaceId: space.GetWorkspace().GetId(), Argv: []string{"program"}, Schedule: &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_EVENT},
		SignalSubscriptionId: "event-trigger", SignalPublisher: &executionv1.Publisher{SubjectId: user.SubjectID, Kind: string(user.Kind)},
	}})
	mustWork(t, err)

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
	providerRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	t.Cleanup(providerRPC.Close)
	bindTelemetryRoutes(t, publisher, gateway, providerRPC.URL, user)
	base := "http://" + web.address.String()
	const send = `{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"joined","role":"ROLE_USER","parts":[{"text":"` + privateA2ABody + `"}]}}}`
	invoke := func(token string) (int, string) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/a2a", strings.NewReader(send))
		mustWork(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("A2A-Version", "1.0")
		addJoinedHeaders(r, token)
		resp, err := http.DefaultClient.Do(r)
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
		Endpoint: base + "/mcp", HTTPClient: &http.Client{Transport: joinedClientTransport{token: userToken}}, DisableStandaloneSSE: true,
	}, nil)
	mustWork(t, err)
	defer func() { _ = session.Close() }()
	toolResult, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"proof": privateMCPHTTPBody}})
	mustWork(t, err)
	if len(toolResult.Content) != 1 || toolResult.Content[0].(*mcp.TextContent).Text != "mcp executed" {
		t.Fatalf("unexpected MCP HTTP result: %v", toolResult)
	}
	grpcTrace := metadata.AppendToOutgoingContext(publisher, tracecontext.Header, joinedParent, "tracestate", "vendor=grpc-ingress", "baggage", "private="+privateObservationValue)
	tool, err := gateway.CallTool(grpcTrace, &gatewayv1.CallToolRequest{Namespace: user.Namespace,
		VirtualServerId: "mcp-tools", Alias: "echo", ArgumentsJson: []byte(`{"proof":"` + privateMCPGRPCBody + `"}`),
	})
	mustWork(t, err)
	if !bytes.Contains(tool.GetResultJson(), []byte("mcp executed")) || mcpCalls.Load() == 0 {
		t.Fatalf("MCP gRPC did not invoke upstream: %s", tool.GetResultJson())
	}
	command := awaitCommand(t, ctx, commands)
	runID := command.Env["AGENT_BOARD_RUN_ID"]
	if runID == "" || command.Env["TRACEPARENT"] == "" || command.Env["BAGGAGE"] != "" {
		t.Fatalf("unexpected program context for event Run %q", runID)
	}
	awaitSignalAck(t, ctx, cfg.DatabasePath("inbox"), user.Namespace, "event-trigger", "joined-event")
	exports.verify(t, ctx, runID, parent, [2]trace.SpanContext{readWireParent(mcpWire[0]), readWireParent(mcpWire[1])})
	if !exports.relayed {
		gate := &exportGate{entered: make(chan struct{}, 1), release: make(chan struct{})}
		exports.gate.Store(gate)
		defer close(gate.release)
		// Trigger an export and prove it is blocked before requiring another
		// message on the same binding to commit and settle.
		_, err = gateway.ListUpstreams(publisher, &gatewayv1.ListUpstreamsRequest{Namespace: user.Namespace})
		mustWork(t, err)
		select {
		case <-gate.entered:
		case <-ctx.Done():
			t.Fatal("the OTLP trace request never reached the blocked sink")
		}
		_, err = inbox.Publish(publisher, &inboxv1.PublishRequest{Namespace: user.Namespace, Topic: "wake", MessageId: "during-export", Payload: []byte(`{"payload":"next"}`)})
		mustWork(t, err)
		awaitSignalAck(t, ctx, cfg.DatabasePath("inbox"), user.Namespace, "event-trigger", "during-export")
		stop, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		mustWork(t, workerProcess.service.Stop(stop))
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

type joinedClientTransport struct{ token string }

func (c joinedClientTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	addJoinedHeaders(r, c.token)
	return http.DefaultTransport.RoundTrip(r)
}

type signalSink struct {
	spans   chan *traces.ExportTraceServiceRequest
	logs    chan *logs.ExportLogsServiceRequest
	metrics chan *metrics.ExportMetricsServiceRequest
	gate    *atomic.Pointer[exportGate]
	relayed bool
}

type exportGate struct {
	entered chan struct{}
	release chan struct{}
}

func startSignalSink(t *testing.T, secrets ...string) signalSink {
	t.Helper()
	endpoint := os.Getenv("AGENT_BOARD_TEST_OTLP_RELAY_ENDPOINT")
	sink := signalSink{
		spans: make(chan *traces.ExportTraceServiceRequest, 64), logs: make(chan *logs.ExportLogsServiceRequest, 16),
		metrics: make(chan *metrics.ExportMetricsServiceRequest, 64), gate: new(atomic.Pointer[exportGate]), relayed: endpoint != "",
	}
	secrets = append(secrets, privateObservationValue)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	if addr := os.Getenv("AGENT_BOARD_TEST_OTLP_SINK_LISTEN"); addr != "" {
		mustWork(t, server.Listener.Close())
		var err error
		server.Listener, err = (&net.ListenConfig{}).Listen(t.Context(), "tcp", addr)
		mustWork(t, err)
	}
	server.Start()
	t.Cleanup(server.Close)
	if endpoint == "" {
		endpoint = server.URL
	}
	for _, signal := range []string{"TRACES", "LOGS", "METRICS"} {
		t.Setenv("OTEL_EXPORTER_OTLP_"+signal+"_ENDPOINT", "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+signal+"_COMPRESSION", "none")
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	t.Setenv("OTEL_METRICS_EXEMPLAR_FILTER", "trace_based")
	t.Setenv("OTEL_BSP_SCHEDULE_DELAY", "50")
	t.Setenv("OTEL_BLRP_SCHEDULE_DELAY", "50")
	t.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "100")
	return sink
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
						case span.GetName() == "execution.run.origin" && hasSpanAttribute(span, "agent_board.run.id", runID):
							origin = span
						case span.GetName() == "gateway.a2a.upstream" && bytes.Equal(span.GetSpanId(), publisherSpan[:]):
							outbound = span
						case span.GetName() == "gateway.a2a.http" && bytes.Equal(span.GetParentSpanId(), clientSpan[:]):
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
