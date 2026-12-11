package app

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	workspaceexec "github.com/miinhho/agent-board/internal/transport/grpc/wire/workspaceexecutionv1"
	"go.opentelemetry.io/otel/trace"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

type installedExecutionTrace struct {
	mu    sync.Mutex
	spans []installedSpan
}

type installedSpan struct {
	*tracev1.Span
	roles []string
}

func TestInstalledOTLPConfiguredSampling(t *testing.T) {
	zero, quarter := 0.0, .25
	for _, tc := range []struct {
		name  string
		ratio *float64
		low   bool
		high  bool
	}{
		{name: "omitted", low: true, high: true},
		{name: "zero", ratio: &zero},
		{name: "one quarter", ratio: &quarter, low: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captured, settings := startInstalledExecutionTraceSink(t)
			settings.TraceSampleRatio = tc.ratio
			exports, err := newBootstrapOTLPExporters(t.Context(), settings)
			mustWork(t, err)
			defer exports.transport.CloseIdleConnections()
			tel := startInstalledTelemetry(exports, []Role{Execution}, settings)
			for name, parent := range map[string]string{
				"low":  "00-" + "0123456789abcdef" + "0000000000000001" + "-0123456789abcdef-00",
				"high": "00-" + "0123456789abcdef" + "ffffffffffffffff" + "-0123456789abcdef-01",
			} {
				parsed := tracecontext.Parse(parent)
				if !parsed.IsValid() {
					t.Fatalf("invalid fixture parent %q", parent)
				}
				ctx := trace.ContextWithRemoteSpanContext(t.Context(), parsed)
				_, span := tel.programTracer().Start(ctx, name)
				span.End()
			}
			mustWork(t, tel.stop(t.Context()))
			captured.mu.Lock()
			defer captured.mu.Unlock()
			for _, want := range []struct {
				name string
				seen bool
			}{{"low", tc.low}, {"high", tc.high}} {
				if got := slices.ContainsFunc(captured.spans, func(s installedSpan) bool { return s.GetName() == want.name }); got != want.seen {
					t.Fatalf("exported %s trace = %t, want %t", want.name, got, want.seen)
				}
			}
		})
	}
}

func startInstalledExecutionTraceSink(t *testing.T, private ...string) (*installedExecutionTrace, *config.OTLPReady) {
	t.Helper()
	captured := new(installedExecutionTrace)
	collector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		request := new(tracepb.ExportTraceServiceRequest)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/traces" || proto.Unmarshal(raw, request) != nil {
			http.Error(w, "invalid trace export", http.StatusBadRequest)
			return
		}
		for _, value := range private {
			if bytes.Contains(raw, []byte(value)) {
				t.Error("manifest trace export disclosed private context or credentials")
			}
		}
		captured.mu.Lock()
		defer captured.mu.Unlock()
		for _, resource := range request.GetResourceSpans() {
			var roles []string
			for _, attr := range resource.GetResource().GetAttributes() {
				if attr.GetKey() == "agent_board.roles" {
					for _, role := range attr.GetValue().GetArrayValue().GetValues() {
						roles = append(roles, role.GetStringValue())
					}
				}
			}
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					captured.spans = append(captured.spans, installedSpan{span, roles})
				}
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)
	roots := x509.NewCertPool()
	roots.AddCert(collector.Certificate())
	return captured, &config.OTLPReady{
		Signals: config.ParseOTLPSignals([]string{"traces"}), Endpoints: [3]string{collector.URL + "/v1/traces"},
		TLS: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12},
	}
}

func (c *installedExecutionTrace) verify(t *testing.T, split bool, oldID, freshID string, commandEnv map[string]string) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	execRoles, workspaceRoles := []string{string(Execution)}, []string{string(Workspace)}
	if !split {
		execRoles = []string{string(bootstrapAccessRole), string(Execution), string(Workspace)}
		workspaceRoles = execRoles
	}
	find := func(ok func(installedSpan) bool) installedSpan {
		for _, span := range c.spans {
			if ok(span) {
				return span
			}
		}
		return installedSpan{}
	}
	requireRunSpan := func(name, run, key, outcome string) installedSpan {
		t.Helper()
		span := find(func(s installedSpan) bool {
			return s.GetName() == name && hasSpanAttribute(s.Span, "agent_board.run.id", run) && hasSpanAttribute(s.Span, key, outcome)
		})
		if span.Span == nil || !slices.Equal(span.roles, execRoles) {
			t.Fatalf("run %q: no %s with %s=%q from %v (found roles %v)", run, name, key, outcome, execRoles, span.roles)
		}
		return span
	}
	childOf := func(child, parent installedSpan) bool {
		return bytes.Equal(child.GetTraceId(), parent.GetTraceId()) && bytes.Equal(child.GetParentSpanId(), parent.GetSpanId())
	}
	requirePeer := func(method string, parent installedSpan) {
		t.Helper()
		match := func(s installedSpan, kind tracev1.Span_SpanKind, roles []string, parent installedSpan) bool {
			return s.GetKind() == kind && strings.HasSuffix(s.GetName(), strings.TrimPrefix(method, "/")) &&
				slices.Equal(s.roles, roles) && childOf(s, parent)
		}
		client := find(func(s installedSpan) bool { return match(s, tracev1.Span_SPAN_KIND_CLIENT, execRoles, parent) })
		if client.Span == nil || find(func(s installedSpan) bool {
			return match(s, tracev1.Span_SPAN_KIND_SERVER, workspaceRoles, client)
		}).Span == nil {
			t.Fatalf("%s did not export distinct linked Execution client and Workspace server spans", method)
		}
	}
	origin := requireRunSpan("execution.run.origin", oldID, "agent_board.run.outcome", "committed")
	parent := tracecontext.Parse(joinedParent).TraceID()
	if !bytes.Equal(origin.GetTraceId(), parent[:]) || len(origin.GetParentSpanId()) == 0 {
		t.Fatal("Run origin did not continue the public StartRun trace")
	}
	launch := requireRunSpan("execution.program.run", oldID, "agent_board.attempt.outcome", "ambiguous")
	attemptID := commandEnv["AGENT_BOARD_ATTEMPT_ID"]
	wire := tracecontext.Parse(commandEnv["TRACEPARENT"])
	wireTrace, wireSpan := wire.TraceID(), wire.SpanID()
	if !childOf(launch, origin) || attemptID == "" || !hasSpanAttribute(launch.Span, "agent_board.attempt.id", attemptID) ||
		!bytes.Equal(launch.GetTraceId(), wireTrace[:]) || !bytes.Equal(launch.GetSpanId(), wireSpan[:]) {
		t.Fatal("the canceled launch and the actual provider command did not share the same attempt span")
	}
	for _, field := range []string{"TRACESTATE", "BAGGAGE", "AUTHORIZATION"} {
		if _, found := commandEnv[field]; found {
			t.Errorf("provider command received %s", field)
		}
	}
	requirePeer(workspaceexec.WorkspaceExecution_Run_FullMethodName, launch)
	for _, outcome := range []string{"pending", "confirmed"} {
		stop := requireRunSpan("execution.command.stop", oldID, "agent_board.command_stop.outcome", outcome)
		if !childOf(stop, origin) || !hasSpanAttribute(stop.Span, "agent_board.attempt.id", attemptID) {
			t.Fatalf("%s stop did not continue the original persisted Run and exact attempt", outcome)
		}
		requirePeer(workspaceexec.WorkspaceExecution_Stop_FullMethodName, stop)
	}
	fresh := requireRunSpan("execution.run.origin", freshID, "agent_board.run.outcome", "committed")
	completed := requireRunSpan("execution.program.run", freshID, "agent_board.attempt.outcome", "nonzero_exit")
	if !childOf(completed, fresh) {
		t.Fatal("the observed exit was not associated with the newly dispatched Run")
	}
	requirePeer(workspaceexec.WorkspaceExecution_Run_FullMethodName, completed)
}
