package app

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
)

func TestGatewayA2AOperatorIndex(t *testing.T) {
	const index = "/ops/a2a"
	const endpoint = "https://fixture.invalid/probe"
	op := identity.Actor{Namespace: "team", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	guest := identity.Actor{Namespace: "team", Principal: identity.Principal{Kind: identity.User, SubjectID: "guest"}}
	empty := identity.Actor{Namespace: "empty", Principal: op.Principal}
	opToken, guestToken := strings.Repeat("u", 32), strings.Repeat("g", 32)
	tlsDir := t.TempDir()
	writeSplitTLSChain(t, tlsDir, "operator")
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(),
		TLS:     tlsFiles{Cert: filepath.Join(tlsDir, "operator-leaf.pem"), Key: filepath.Join(tlsDir, "operator-key.pem")},
		Gateway: &gatewaySettings{
			HTTPListen: "127.0.0.1:0",
			A2A: map[string]a2aRoute{
				"/Agent":            {Namespace: op.Namespace, CapabilityID: "agent"},
				"/agent":            {Namespace: op.Namespace, CapabilityID: "agent"},
				"/agent/../literal": {Namespace: op.Namespace, CapabilityID: "agent"},
				"/unresolved":       {Namespace: op.Namespace, CapabilityID: "missing"},
			},
			A2AOperator: &a2aOperatorSettings{IndexPath: index, Fixtures: map[string]a2aFixtureSettings{
				"/Agent": {UpstreamID: "provider", Endpoint: endpoint},
			}},
		},
	}, []fixtureCredential{{Token: opToken, Principal: op}, {Token: guestToken, Principal: guest}}, op, empty)
	var web *gatewayHTTP
	var svc *gateway.Service
	startRole(t, Gateway, cfg, fx.Populate(&web, &svc))
	ctx := t.Context()
	mustWork(t, svc.PutUpstream(ctx, op, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: endpoint}))
	for _, id := range []string{"agent", "catalog-only"} {
		mustWork(t, svc.PutCapability(ctx, op, gateway.Capability{ID: id, Protocol: gateway.A2A, UpstreamID: "provider", Permission: "send"}))
	}
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(filepath.Join(tlsDir, "operator-ca.pem"))
	mustWork(t, err)
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("missing isolated TLS CA")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	request := func(method, path, token string, status int) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, "https://"+web.address.String()+path, nil)
		mustWork(t, err)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := client.Do(r)
		mustWork(t, err)
		defer func() { _ = res.Body.Close() }()
		body, err := io.ReadAll(res.Body)
		mustWork(t, err)
		if res.StatusCode != status {
			t.Fatalf("%s: want %d, got %d: %s", path, status, res.StatusCode, body)
		}
		return body
	}
	request("POST", index, "", 401)
	request("POST", index, opToken, 405)
	request("GET", "/ops/%612a?namespace=team", "", 401)
	request("POST", "/agent/../literal", "", 401)
	request("GET", index+"?namespace=team", "", 401)
	request("GET", index+"?namespace=team", guestToken, 403)
	request("GET", index+"?namespace=foreign", opToken, 403)
	request("GET", "/ops/%612a?namespace=team", opToken, 404)
	request("GET", index+"/", opToken, 404)
	request("POST", "/Agent", opToken, 404) // Operator can inspect without an invoke grant.

	var reply struct{ Routes []a2ahttp.OperatorRoute }
	body := request("GET", index+"?namespace=team", opToken, 200)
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
	body = request("GET", index+"?namespace=empty", opToken, 200)
	mustWork(t, json.Unmarshal(body, &reply))
	if reply.Routes == nil || len(reply.Routes) != 0 {
		t.Fatalf("empty scope did not produce a complete empty index: %s", body)
	}
}

func TestGatewayA2AOperatorRejectsUnsafeMounts(t *testing.T) {
	op := identity.Actor{Namespace: "team", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	for _, tc := range []struct{ index, fixture string }{
		{"/mcp", ""}, {"/agent", ""}, {"/a/../index", ""}, {"//other", ""}, {"/percent%2F", ""},
		{"/index", "/agent/../literal"}, {"/index", "/missing"},
	} {
		t.Run(tc.index+tc.fixture, func(t *testing.T) {
			policy := &a2aOperatorSettings{IndexPath: tc.index}
			if tc.fixture != "" {
				policy.Fixtures = map[string]a2aFixtureSettings{tc.fixture: {UpstreamID: "provider", Endpoint: "https://fixture.invalid/probe"}}
			}
			cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{
				HTTPListen: "127.0.0.1:0", MCP: map[string]mcpRoute{"/mcp": {Namespace: op.Namespace, VirtualServerID: "tools"}},
				A2A: map[string]a2aRoute{
					"/agent":            {Namespace: op.Namespace, CapabilityID: "agent"},
					"/agent/../literal": {Namespace: op.Namespace, CapabilityID: "agent"},
				}, A2AOperator: policy,
			}}, []fixtureCredential{{Token: strings.Repeat("u", 32), Principal: op}}, op)
			_, err := configuredOptions(Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, cfg)})
			if err == nil || !strings.Contains(err.Error(), "a2a_operator") {
				t.Fatalf("startup accepted invalid operator route policy or gave wrong error: %v", err)
			}
		})
	}
}
