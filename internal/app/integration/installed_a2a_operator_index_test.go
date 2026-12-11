package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
)

func TestBootstrapInstalledA2AOperatorIndex(t *testing.T) {
	const index, endpoint = "/ops/a2a", "https://fixture.invalid/probe"
	const ns, empty = "team", "empty"
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	fixture := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, fixture.dir)
	for _, namespace := range []string{ns, empty, "foreign"} {
		_, err := store.CreateNamespace(ctx, admin, namespace, namespace)
		mustWork(t, err)
	}
	op := addInstalledPrincipal(t, ctx, store, admin, "operator", identity.User, ns, access.Operator)
	guest := addInstalledPrincipal(t, ctx, store, admin, "guest", identity.User, ns, access.Member)
	_, err := store.SetAssignment(ctx, admin, "operator-empty", op, empty, access.Operator)
	mustWork(t, err)
	opToken := issueA2AFixtureCredential(t, ctx, store, admin, op)
	guestToken := issueA2AFixtureCredential(t, ctx, store, admin, guest)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	accessRPC, gatewayRPC, gatewayHTTP := fixture.listener("access"), fixture.listener("gateway"), fixture.listener("gateway-http")
	fields := installedFields{
		"database": installedDatabase("gateway"), "http": gatewayHTTP, "upstream_ca": installedRootFile,
		"a2a_paths": map[string]a2ahttp.Route{
			"/Agent":            {Namespace: ns, CapabilityID: "agent"},
			"/agent":            {Namespace: ns, CapabilityID: "agent"},
			"/agent/../literal": {Namespace: ns, CapabilityID: "agent"},
			"/unresolved":       {Namespace: ns, CapabilityID: "missing"},
		},
		"a2a_operator": a2ahttp.OperatorSettings{IndexPath: index, Fixtures: map[string]a2ahttp.FixtureSettings{
			"/Agent": {UpstreamID: "provider", Endpoint: endpoint},
		}},
	}
	_, path, _ := fixture.gatewayManifests(false, authority, accessRPC, gatewayRPC, fields, nil)
	stop := fixture.start(ctx, path)
	defer stop()
	gateway := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, fixture.clientTLS()))
	operator := rpcauth.Outgoing(ctx, opToken)
	_, err = gateway.PutUpstream(operator, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{
		Id: "provider", Protocol: gatewayv1.Protocol_PROTOCOL_A2A, Endpoint: endpoint,
	}}, grpc.WaitForReady(true))
	mustWork(t, err)
	for _, id := range []string{"agent", "catalog-only"} {
		_, err = gateway.PutCapability(operator, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{
			Id: id, Protocol: gatewayv1.Protocol_PROTOCOL_A2A, UpstreamId: "provider", Permission: "send",
		}})
		mustWork(t, err)
	}

	transport := &http.Transport{TLSClientConfig: fixture.clientTLS()}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}
	request := func(method, path, token string, want int) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, "https://"+gatewayHTTP.GRPC+path, nil)
		mustWork(t, err)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := client.Do(r)
		mustWork(t, err)
		defer func() { _ = res.Body.Close() }()
		body, err := io.ReadAll(res.Body)
		mustWork(t, err)
		if res.StatusCode != want {
			t.Fatalf("%s %s: got HTTP %d, want %d: %s", method, path, res.StatusCode, want, body)
		}
		return body
	}
	request(http.MethodPost, index, opToken, http.StatusMethodNotAllowed)
	request(http.MethodPost, "/agent/../literal", "", http.StatusUnauthorized)
	request(http.MethodGet, index+"?namespace=team", "", http.StatusUnauthorized)
	request(http.MethodGet, index+"?namespace=team", guestToken, http.StatusForbidden)
	request(http.MethodGet, index+"?namespace=foreign", opToken, http.StatusForbidden)
	request(http.MethodGet, "/ops/%612a?namespace=team", opToken, http.StatusNotFound)
	request(http.MethodGet, index+"/", opToken, http.StatusNotFound)
	request(http.MethodGet, "/inventory?namespace=team&view=upstreams", opToken, http.StatusNotFound)
	request(http.MethodPost, "/Agent", opToken, http.StatusNotFound) // Inspecting does not imply an invoke grant.

	var reply struct{ Routes []a2ahttp.OperatorRoute }
	body := request(http.MethodGet, index+"?namespace=team", opToken, http.StatusOK)
	mustWork(t, json.Unmarshal(body, &reply))
	if len(reply.Routes) != 4 || strings.Contains(string(body), endpoint) {
		t.Fatalf("expected exact mounts without upstream URLs: %s", body)
	}
	tags := map[string]bool{}
	for i, path := range []string{"/Agent", "/agent", "/agent/../literal", "/unresolved"} {
		row := reply.Routes[i]
		if row.Path != path || row.Version != "1.0" || row.Eligible != (i == 0) || row.Tag == "" || tags[row.Tag] {
			t.Fatalf("incorrect index row at %q: %+v", path, row)
		}
		if i == 3 && (row.UpstreamID != "" || row.CapabilityID != "missing") || i != 3 && (row.UpstreamID != "provider" || row.CapabilityID != "agent") {
			t.Fatalf("incorrect target for %q: %+v", path, row)
		}
		tags[row.Tag] = true
	}
	body = request(http.MethodGet, index+"?namespace=empty", opToken, http.StatusOK)
	mustWork(t, json.Unmarshal(body, &reply))
	if reply.Routes == nil || len(reply.Routes) != 0 {
		t.Fatalf("empty scope did not produce a complete empty index: %s", body)
	}
}

func TestBootstrapA2AOperatorMountPreflight(t *testing.T) {
	fixture := newInstalledFixture(t)
	accessRPC, gatewayRPC, gatewayHTTP := fixture.listener("access"), fixture.listener("gateway"), fixture.listener("gateway-http")
	fields := installedFields{
		"database": installedDatabase("gateway"), "http": gatewayHTTP, "upstream_ca": installedRootFile,
		"mcp_paths": map[string]mcphttp.Route{"/mcp": {Namespace: "team", VirtualServerID: "tools"}},
		"a2a_paths": map[string]a2ahttp.Route{
			"/agent":            {Namespace: "team", CapabilityID: "agent"},
			"/agent/../literal": {Namespace: "team", CapabilityID: "agent"},
		},
	}
	for _, tc := range []struct{ name, index, fixture, diagnostic string }{
		{"valid", "/index", "/agent", ""},
		{"MCP collision", "/mcp", "", "a2a_operator.index_path"},
		{"A2A collision", "/agent", "", "a2a_operator.index_path"},
		{"dot segment index", "/a/../index", "", "a2a_operator.index_path"},
		{"double slash index", "//other", "", "a2a_operator.index_path"},
		{"escaped index", "/percent%2F", "", "a2a_operator.index_path"},
		{"dot segment fixture", "/index", "/agent/../literal", "a2a_operator fixture"},
		{"unmounted fixture", "/index", "/missing", "a2a_operator fixture"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := a2ahttp.OperatorSettings{IndexPath: tc.index}
			if tc.fixture != "" {
				policy.Fixtures = map[string]a2ahttp.FixtureSettings{tc.fixture: {UpstreamID: "provider", Endpoint: "https://fixture.invalid/probe"}}
			}
			fields["a2a_operator"] = policy
			_, path, _ := fixture.gatewayManifests(false, configtest.TestAuthorityID, accessRPC, gatewayRPC, fields, nil)
			_, err := manifest.Prepare(path)
			if tc.diagnostic == "" {
				mustWork(t, err)
			} else if manifest.FailureCategory(err) != "manifest-invalid" || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("want manifest-invalid with %q, got %v", tc.diagnostic, err)
			}
		})
	}
	delete(fields, "a2a_operator")
	fields["a2a_cards"] = []any{}
	_, path, _ := fixture.gatewayManifests(false, configtest.TestAuthorityID, accessRPC, gatewayRPC, fields, nil)
	_, err := manifest.Prepare(path)
	if category := manifest.FailureCategory(err); category != "manifest-invalid" {
		t.Fatalf("removed a2a_cards field: got %q, want manifest-invalid", category)
	}
}

func TestBootstrapGatewayInventoryMountPreflight(t *testing.T) {
	fixture := newInstalledFixture(t)
	accessRPC, gatewayRPC, gatewayHTTP := fixture.listener("access"), fixture.listener("gateway"), fixture.listener("gateway-http")
	for _, tc := range []struct {
		name, path, diagnostic string
		withoutHTTP            bool
	}{
		{name: "MCP collision", path: "/mcp", diagnostic: "gateway.inventory_path"},
		{name: "escaped path", path: "/%69nventory", diagnostic: "gateway.inventory_path"},
		{name: "no TLS listener", path: "/inventory", diagnostic: "Gateway HTTP routes require a TLS listener", withoutHTTP: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := installedFields{
				"database": installedDatabase("gateway"), "upstream_ca": installedRootFile,
				"inventory_path": tc.path,
			}
			if !tc.withoutHTTP {
				fields["http"] = gatewayHTTP
				fields["mcp_paths"] = map[string]mcphttp.Route{"/mcp": {Namespace: "team", VirtualServerID: "tools"}}
			}
			_, path, _ := fixture.gatewayManifests(false, configtest.TestAuthorityID, accessRPC, gatewayRPC, fields, nil)
			_, err := manifest.Prepare(path)
			if manifest.FailureCategory(err) != "manifest-invalid" || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("want manifest-invalid with %q, got %v", tc.diagnostic, err)
			}
		})
	}
}
