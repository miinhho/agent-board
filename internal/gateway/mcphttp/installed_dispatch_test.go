package mcphttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const dispatchSchema = `{"type":"object"}`

var initializationLegs = []string{"server/discover", "initialize", "notifications/initialized"}

func TestInstalledMCPInvocationFencesEveryLeg(t *testing.T) {
	for _, tc := range []struct {
		name   string
		leg    int32
		want   error
		change func(*testing.T, *dispatchFixture)
	}{
		{name: "discovery outage", leg: 1, want: gateway.ErrAuthorityUnavailable},
		{name: "stale grant after Access", leg: 1, want: gateway.ErrNotFound, change: func(t *testing.T, f *dispatchFixture) {
			must(t, f.svc.SetGrant(t.Context(), f.actor, f.grant, false))
		}},
		{name: "replaced endpoint before initialize", leg: 2, want: gateway.ErrNotFound, change: func(t *testing.T, f *dispatchFixture) {
			must(t, f.svc.PutUpstream(t.Context(), f.actor, gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: f.endpoint + "/replacement"}))
		}},
		{name: "outage at initialized notification", leg: 3, want: gateway.ErrAuthorityUnavailable},
		{name: "denied tool call", leg: 4, want: gateway.ErrForbidden},
	} {
		for _, selected := range []string{"revision", "alias"} {
			t.Run(tc.name+"/"+selected, func(t *testing.T) {
				f := newDispatchFixture(t, false, "")
				var checks atomic.Int32
				ctx := f.withAdmission(t.Context(), func(context.Context) error {
					if checks.Add(1) != tc.leg {
						return nil
					}
					if tc.change != nil {
						tc.change(t, f)
						return nil
					}
					return tc.want
				})
				var err error
				if selected == "revision" {
					invoker := gateway.Invoker{Service: f.svc, Upstream: f.adapter.InvokeUpstream}
					_, err = invoker.InvokeCapability(ctx, f.actor, "versioned", "r1", nil)
				} else {
					_, err = f.adapter.CallTool(ctx, f.svc, f.actor, "catalog", "versioned", nil)
				}
				if !errors.Is(err, tc.want) || errors.Is(err, gateway.ErrUpstream) {
					t.Fatalf("error = %v, want %v independent of provider status", err, tc.want)
				}
				if got := checks.Load(); got != tc.leg {
					t.Fatalf("Access checks = %d, want %d (SDK reattempted the refused operation)", got, tc.leg)
				}
				f.assertLegs(initializationLegs[:tc.leg-1]...)
			})
		}
	}
}

func TestInstalledMCPSessionDeleteUsesOriginalAuthority(t *testing.T) {
	for _, name := range []string{"allowed", "authority denied", "authority unavailable", "grant revoked", "caller canceled"} {
		t.Run(name, func(t *testing.T) {
			f := newDispatchFixture(t, false, "")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var checks atomic.Int32
			ctx = f.withAdmission(ctx, func(context.Context) error {
				if checks.Add(1) == 5 {
					switch name {
					case "authority denied":
						return gateway.ErrForbidden
					case "authority unavailable":
						return gateway.ErrAuthorityUnavailable
					case "grant revoked":
						return f.svc.SetGrant(t.Context(), f.actor, f.grant, false)
					case "caller canceled":
						cancel()
					}
				}
				return nil
			})
			result, err := f.adapter.CallTool(ctx, f.svc, f.actor, "catalog", "versioned", nil)
			must(t, err)
			if got, _ := json.Marshal(result.StructuredContent); string(got) != `{"value":"omega"}` {
				t.Fatalf("provider result changed by session cleanup: %s", got)
			}
			if got := checks.Load(); got != 5 {
				t.Fatalf("Access checks = %d, want exactly five including DELETE", got)
			}
			want := append(slices.Clone(initializationLegs), "tools/call")
			if name == "allowed" {
				want = append(want, "DELETE")
			}
			f.assertLegs(want...)
		})
	}
}

func TestInstalledMCPListChecksEndpointCohortBetweenPages(t *testing.T) {
	for _, name := range []string{"allowed", "alias revoked", "Access unavailable"} {
		t.Run(name, func(t *testing.T) {
			f := newDispatchFixture(t, false, "")
			var checks atomic.Int32
			ctx := f.withAdmission(t.Context(), func(context.Context) error {
				if checks.Add(1) == 5 {
					switch name {
					case "alias revoked":
						// Two aliases select alpha. Losing one of them does not change
						// the set of upstream tool names, but invalidates the cohort.
						return f.svc.SetGrant(t.Context(), f.actor, f.secondaryGrant, false)
					case "Access unavailable":
						return gateway.ErrAuthorityUnavailable
					}
				}
				return nil
			})
			listed, err := f.adapter.ListTools(ctx, f.svc, f.actor, "catalog")
			want := append(slices.Clone(initializationLegs), "tools/list")
			if name == "allowed" {
				must(t, err)
				var aliases []string
				for _, tool := range listed {
					aliases = append(aliases, tool.Name)
				}
				if !slices.Equal(aliases, []string{"alpha", "omega", "second-alpha", "versioned"}) {
					t.Fatalf("listed aliases = %v", aliases)
				}
				want = append(want, "tools/list", "tools/list", "DELETE")
			} else {
				refusal := gateway.ErrNotFound
				if name == "Access unavailable" {
					refusal = gateway.ErrAuthorityUnavailable
				}
				if listed != nil || !errors.Is(err, refusal) || errors.Is(err, gateway.ErrUpstream) {
					t.Fatalf("listed = %v, err = %v, want no list and %v", listed, err, refusal)
				}
			}
			f.assertLegs(want...)
		})
	}
}

func TestInstalledMCPRetainsAccessOutageWhenHeaderRefreshFails(t *testing.T) {
	for _, outage := range []bool{false, true} {
		name := "allowed"
		if outage {
			name = "outage"
		}
		t.Run(name, func(t *testing.T) {
			f := newDispatchFixture(t, true, "")
			var checks atomic.Int32
			ctx := f.withAdmission(t.Context(), func(context.Context) error {
				if checks.Add(1) == 3 && outage {
					return gateway.ErrAuthorityUnavailable
				}
				return nil
			})
			result, err := f.adapter.CallTool(ctx, f.svc, f.actor, "catalog", "versioned", json.RawMessage(`{"value":"test"}`))
			if outage {
				if result != nil || !errors.Is(err, gateway.ErrAuthorityUnavailable) || errors.Is(err, gateway.ErrUpstream) {
					t.Fatalf("header refresh concealed refusal: result=%v err=%v", result, err)
				}
				f.assertLegs("server/discover", "tools/call")
			} else {
				must(t, err)
				if got, _ := json.Marshal(result.StructuredContent); string(got) != `{"value":"omega"}` {
					t.Fatalf("unexpected result after successful header refresh: %s", got)
				}
				f.assertLegs("server/discover", "tools/call", "tools/list", "tools/list", "tools/list", "tools/call")
			}
		})
	}
}

func TestInstalledMCPWireDistinguishesLateFailures(t *testing.T) {
	for _, tc := range []struct {
		name        string
		admission   error
		brokenLeg   string
		wantCode    int64
		wantMessage string
	}{
		{"authority outage", gateway.ErrAuthorityUnavailable, "", -32000, "access authority unavailable"},
		{"authority denial", gateway.ErrForbidden, "", jsonrpc.CodeInvalidParams, "unknown tool"},
		{"provider failure", nil, "tools/call", jsonrpc.CodeInternalError, "upstream tool unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDispatchFixture(t, false, tc.brokenLeg)
			var checks atomic.Int32
			handler, err := f.adapter.NewHandler(f.svc, "catalog", func(context.Context) (identity.Actor, bool) { return f.actor, true })
			must(t, err)
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx := f.withAdmission(r.Context(), func(context.Context) error {
					if checks.Add(1) == 4 {
						return tc.admission
					}
					return nil
				})
				handler.ServeHTTP(w, r.WithContext(ctx))
			}))
			t.Cleanup(httpServer.Close)
			session := connectMCPFixture(t, httpServer.URL, modernProtocol, clientTransport{})
			_, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "versioned"})
			var wire *jsonrpc.Error
			if !errors.As(err, &wire) || wire.Code != tc.wantCode || wire.Message != tc.wantMessage {
				t.Fatalf("got %v, want wire error %d %q", err, tc.wantCode, tc.wantMessage)
			}
			want := initializationLegs
			if tc.brokenLeg != "" {
				want = append(slices.Clone(want), tc.brokenLeg, "DELETE")
			}
			f.assertLegs(want...)
		})
	}
}

type dispatchFixture struct {
	t                     *testing.T
	svc                   *gateway.Service
	actor                 identity.Actor
	grant, secondaryGrant gateway.Grant
	endpoint              string
	adapter               mcphttp.Adapter
	mu                    sync.Mutex
	legs                  []string
}

func newDispatchFixture(t *testing.T, modern bool, brokenLeg string) *dispatchFixture {
	t.Helper()
	ctx := t.Context()
	actor := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "caller", Kind: identity.User}}
	store, err := storage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "registry.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == actor })
	f := &dispatchFixture{t: t, svc: svc, actor: actor,
		grant:          gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "read"},
		secondaryGrant: gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "secondary"},
	}
	version := legacyProtocol
	if modern {
		version = modernProtocol
	}
	provider := mcp.NewServer(&mcp.Implementation{Name: "peer"}, &mcp.ServerOptions{PageSize: 1, SupportedProtocolVersions: []string{version}})
	for _, name := range []string{"alpha", "middle", "omega"} {
		schema := dispatchSchema
		if modern && name == "omega" {
			schema = `{"type":"object","properties":{"value":{"type":"string","x-mcp-header":"Value"}}}`
		}
		provider.AddTool(&mcp.Tool{Name: name, InputSchema: json.RawMessage(schema)}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{StructuredContent: map[string]string{"value": name}}, nil
		})
	}
	upstream := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return provider }, &mcp.StreamableHTTPOptions{JSONResponse: true, Stateless: modern})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Proxy-Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Errorf("ingress credentials reached provider: %s", r.Method)
		}
		method := r.Method
		if method == http.MethodPost {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read upstream method: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var req struct{ Method string }
			if err := json.Unmarshal(data, &req); err != nil {
				t.Errorf("decode upstream method: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(data))
			method = req.Method
		} else if method == http.MethodDelete && r.Header.Get("Mcp-Session-Id") == "" {
			t.Error("session DELETE missing upstream session ID")
		}
		f.mu.Lock()
		f.legs = append(f.legs, method)
		f.mu.Unlock()
		if method == brokenLeg {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		upstream.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	f.endpoint = server.URL
	must(t, svc.PutUpstream(ctx, actor, gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: server.URL}))
	for _, c := range []gateway.Capability{
		{ID: "versioned", UpstreamTool: "omega", Revision: "r1", InputSchema: dispatchSchema, OutputSchema: dispatchSchema, Permission: f.grant.Permission},
		{ID: "alpha", UpstreamTool: "alpha", Permission: f.grant.Permission},
		{ID: "omega", UpstreamTool: "omega", Permission: f.grant.Permission},
		{ID: "second-alpha", UpstreamTool: "alpha", Permission: f.secondaryGrant.Permission},
	} {
		c.UpstreamID, c.Protocol = "peer", gateway.MCP
		must(t, svc.PutCapability(ctx, actor, c))
	}
	must(t, svc.SetGrant(ctx, actor, f.grant, true))
	must(t, svc.SetGrant(ctx, actor, f.secondaryGrant, true))
	must(t, svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "catalog", Tools: []gateway.ToolBinding{
		{Alias: "alpha", CapabilityID: "alpha"}, {Alias: "omega", CapabilityID: "omega"},
		{Alias: "second-alpha", CapabilityID: "second-alpha"}, {Alias: "versioned", CapabilityID: "versioned", Revision: "r1"},
	}}))
	f.adapter = mcphttp.NewAdapter(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if gateway.DispatchAdmissionFrom(req.Context()) != nil || req.Context().Value(principalKey{}) != nil {
			t.Errorf("ingress context reached the upstream transport: %s", req.Method)
		}
		return http.DefaultTransport.RoundTrip(req)
	}))
	return f
}

func (f *dispatchFixture) withAdmission(ctx context.Context, check func(context.Context) error) context.Context {
	return gateway.WithDispatchAdmission(context.WithValue(ctx, principalKey{}, f.actor), func(ctx context.Context, operator bool) error {
		if operator {
			f.t.Error("ordinary MCP dispatch required Operator")
		}
		return check(ctx)
	})
}

func (f *dispatchFixture) assertLegs(want ...string) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Equal(f.legs, want) {
		f.t.Fatalf("upstream requests = %v, want %v", f.legs, want)
	}
}
