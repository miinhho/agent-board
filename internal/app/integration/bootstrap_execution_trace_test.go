package integration

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	workspaceexec "github.com/miinhho/agent-board/internal/transport/grpc/wire/workspaceexecutionv1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const (
	installedExecutionParent   = "00-89abcdef0123456789abcdef01234567-0123456789abcdef-01"
	installedPrivateTraceValue = "private-value-must-not-be-exported"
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
	if !config.OTLPIncluded {
		t.Skip("requires the full build")
	}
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
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			fixture := newInstalledFixture(t)
			store, admin := openAccessFixture(t, ctx, fixture.dir)
			authority := store.AuthorityID()
			mustWork(t, store.Close())
			captured, settings := startInstalledExecutionTraceSink(fixture)
			if tc.ratio != nil {
				settings["trace_sample_ratio"] = *tc.ratio
			}
			accessRPC, gatewayRPC := fixture.listener("access"), fixture.listener("gateway")
			gateway := installedFields{"database": installedDatabase("gateway"), "upstream_ca": installedRootFile}
			_, manifest, _ := fixture.gatewayManifests(false, authority, accessRPC, gatewayRPC, gateway, settings)
			stop := fixture.start(ctx, manifest)
			client := accessv1.NewAccessServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, fixture.clientTLS()))
			adminCtx := installedAdminContext(ctx, admin, authority)
			parents := []struct {
				name, header string
				seen         bool
			}{
				{"low", "00-" + "0123456789abcdef" + "0000000000000001" + "-0123456789abcdef-00", tc.low},
				{"high", "00-" + "0123456789abcdef" + "ffffffffffffffff" + "-0123456789abcdef-01", tc.high},
			}
			for _, parent := range parents {
				call := metadata.AppendToOutgoingContext(adminCtx, tracecontext.Header, parent.header)
				requireInstalledAdmin(t, call, client)
			}
			stop()
			captured.mu.Lock()
			defer captured.mu.Unlock()
			method := strings.TrimPrefix(accessv1.AccessService_GetCaller_FullMethodName, "/")
			isCall := func(s installedSpan) bool {
				return s.GetKind() == tracev1.Span_SPAN_KIND_SERVER && s.GetName() == method
			}
			wantCount := 0
			for _, parent := range parents {
				source := tracecontext.Parse(parent.header)
				if !source.IsValid() {
					t.Fatalf("invalid fixture parent %q", parent.header)
				}
				if parent.seen {
					wantCount++
				}
				traceID, spanID := source.TraceID(), source.SpanID()
				got := slices.ContainsFunc(captured.spans, func(s installedSpan) bool {
					return isCall(s) && bytes.Equal(s.GetTraceId(), traceID[:]) && bytes.Equal(s.GetParentSpanId(), spanID[:])
				})
				if got != parent.seen {
					t.Fatalf("exported %s trace = %t, want %t", parent.name, got, parent.seen)
				}
			}
			count := 0
			for _, span := range captured.spans {
				if isCall(span) {
					count++
				}
			}
			if count != wantCount {
				t.Fatalf("exported %d GetCaller spans, want %d", count, wantCount)
			}
		})
	}
}

func startInstalledExecutionTraceSink(fixture *installedFixture, private ...string) (*installedExecutionTrace, installedFields) {
	t := fixture.t
	t.Helper()
	captured := new(installedExecutionTrace)
	const collectorCA = "collector-ca.pem"
	collector := fixture.serveTrustedEndpoint(collectorCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	return captured, installedFields{"origin": collector.URL, "signals": []string{"traces"}, "ca": collectorCA}
}

func (c *installedExecutionTrace) verify(t *testing.T, split bool, oldID, freshID string, commandEnv map[string]string) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	execRoles, workspaceRoles := []string{string(config.Execution)}, []string{string(config.Workspace)}
	if !split {
		execRoles = []string{string(config.Access), string(config.Execution), string(config.Workspace)}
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
			return s.GetName() == name && hasInstalledSpanAttribute(s.Span, "agent_board.run.id", run) && hasInstalledSpanAttribute(s.Span, key, outcome)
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
	parent := tracecontext.Parse(installedExecutionParent).TraceID()
	if !bytes.Equal(origin.GetTraceId(), parent[:]) || len(origin.GetParentSpanId()) == 0 {
		t.Fatal("Run origin did not continue the public StartRun trace")
	}
	launch := requireRunSpan("execution.program.run", oldID, "agent_board.attempt.outcome", "ambiguous")
	attemptID := commandEnv["AGENT_BOARD_ATTEMPT_ID"]
	wire := tracecontext.Parse(commandEnv["TRACEPARENT"])
	wireTrace, wireSpan := wire.TraceID(), wire.SpanID()
	if !childOf(launch, origin) || attemptID == "" || !hasInstalledSpanAttribute(launch.Span, "agent_board.attempt.id", attemptID) ||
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
		if !childOf(stop, origin) || !hasInstalledSpanAttribute(stop.Span, "agent_board.attempt.id", attemptID) {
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

func hasInstalledSpanAttribute(span *tracev1.Span, key, value string) bool {
	for _, attribute := range span.GetAttributes() {
		if attribute.GetKey() == key && attribute.GetValue().GetStringValue() == value {
			return true
		}
	}
	return false
}
