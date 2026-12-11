package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

func TestInstalledGatewayInventoryOAuth(t *testing.T) {
	for _, tc := range []struct {
		name  string
		split bool
	}{{"joined", false}, {"split", true}} {
		t.Run(tc.name, func(t *testing.T) { testInstalledGatewayInventoryOAuth(t, tc.split) })
	}
}

func testInstalledGatewayInventoryOAuth(t *testing.T, split bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fixture := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, fixture.dir)
	for _, ns := range []string{"red", "blue"} {
		_, err := store.CreateNamespace(ctx, admin, ns, ns)
		mustWork(t, err)
	}
	red := addInstalledPrincipal(t, ctx, store, admin, "red-user", identity.User, "red", access.Operator)
	blue := addInstalledPrincipal(t, ctx, store, admin, "blue-user", identity.User, "blue", access.Operator)
	redBearer := issueA2AFixtureCredential(t, ctx, store, admin, red)
	blueBearer := issueA2AFixtureCredential(t, ctx, store, admin, blue)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	signing, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	mustWork(t, err)
	jwks := map[string]any{"keys": []map[string]string{{
		"kty": "EC", "kid": "inventory", "crv": "P-256", "use": "sig", "alg": "ES256",
		"x": base64.RawURLEncoding.EncodeToString(signing.X.FillBytes(make([]byte, 32))),
		"y": base64.RawURLEncoding.EncodeToString(signing.Y.FillBytes(make([]byte, 32))),
	}}}
	const issuerCA, audience = "issuer-ca.pem", "agent-board-inventory"
	issuer := fixture.serveTrustedEndpoint(issuerCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/jwks" || r.Header.Get("Authorization") != "" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(jwks)
	}))
	const clientID = "grafana"
	mintForClient := func(subject, aud, tokenType, tokenIssuer, client string, expiry time.Time) string {
		t.Helper()
		claims := struct {
			jwt.RegisteredClaims
			ClientID string `json:"client_id"`
		}{jwt.RegisteredClaims{
			Issuer: tokenIssuer, Subject: subject, Audience: jwt.ClaimStrings{aud},
			IssuedAt: jwt.NewNumericDate(time.Now().Add(-time.Minute)), ExpiresAt: jwt.NewNumericDate(expiry),
		}, client}
		token := jwt.NewWithClaims(jwt.SigningMethodES256, claims)
		token.Header["kid"], token.Header["typ"] = "inventory", tokenType
		value, err := token.SignedString(signing)
		mustWork(t, err)
		return value
	}
	mint := func(subject, aud, tokenType, tokenIssuer string, expiry time.Time) string {
		return mintForClient(subject, aud, tokenType, tokenIssuer, clientID, expiry)
	}
	until := time.Now().Add(time.Minute)
	redToken := mint("idp-red", audience, "at+jwt", issuer.URL, until)
	blueToken := mint("idp-blue", audience, "at+jwt", issuer.URL, until)
	accessRPC, gatewayRPC, gatewayHTTP := fixture.listener("access"), fixture.listener("gateway"), fixture.listener("gateway-http")
	accessDoc := installedAccessDocument(authority, accessRPC)
	accessDoc.Access["gateway_inventory_oidc"] = installedFields{
		"issuer": issuer.URL, "audience": audience, "client_id": clientID, "jwks_url": issuer.URL + "/jwks", "ca": issuerCA,
		"subjects": map[string]string{"idp-red": red.SubjectID, "idp-blue": blue.SubjectID},
	}
	fields := installedFields{
		"database": installedDatabase("gateway"), "http": gatewayHTTP, "upstream_ca": installedRootFile,
		"inventory_path": "/inventory",
		"mcp_paths":      map[string]mcphttp.Route{"/mcp": {Namespace: "red", VirtualServerID: "tools"}},
	}
	var stopAccess func()
	if split {
		peer := fixture.peer("gateway-decision")
		accessDoc.Access["gateway_decision"] = peer.listenerFields()
		stopAccess = fixture.start(ctx, fixture.writeJSON("oidc-access.json", accessDoc))
		gatewayDoc := newInstalledDocument(gatewayRPC, peer.accessFields(authority, "gateway"), "gateway")
		gatewayDoc.Gateway = fields
		fixture.start(ctx, fixture.writeJSON("oidc-gateway.json", gatewayDoc))
	} else {
		accessDoc.Roles = append(accessDoc.Roles, "gateway")
		accessDoc.Listeners["gateway"] = gatewayRPC
		accessDoc.Gateway = fields
		fixture.start(ctx, fixture.writeJSON("oidc-joined.json", accessDoc))
	}
	gateway := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, fixture.clientTLS()))
	management := accessv1.NewAccessManagementServiceClient(dialInstalledRPC(t, accessRPC.GRPC, fixture.clientTLS()))
	for _, item := range []struct{ bearer, namespace string }{{redBearer, "red"}, {blueBearer, "blue"}} {
		_, err := gateway.PutUpstream(rpcauth.Outgoing(ctx, item.bearer), &gatewayv1.PutUpstreamRequest{
			Namespace: item.namespace, Upstream: &gatewayv1.Upstream{Id: item.namespace + "-only", Protocol: gatewayv1.Protocol_PROTOCOL_MCP, Endpoint: "https://fixture.invalid/mcp"},
		}, grpc.WaitForReady(true))
		mustWork(t, err)
	}
	transport := &http.Transport{TLSClientConfig: fixture.clientTLS()}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}
	get := func(path, bearer string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+gatewayHTTP.GRPC+path, nil)
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+bearer)
		resp, err := client.Do(req)
		mustWork(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		mustWork(t, err)
		if resp.StatusCode != want || strings.Contains(string(body), bearer) {
			t.Fatalf("%s: status %d, want %d; unexpected body=%t", path, resp.StatusCode, want, strings.Contains(string(body), bearer))
		}
		return strings.TrimSpace(string(body))
	}
	const redView, blueView = "/inventory?namespace=red&view=upstreams", "/inventory?namespace=blue&view=upstreams"
	if body := get(redView, redToken, http.StatusOK); body != `{"items":[{"id":"red-only","protocol":"mcp"}]}` {
		t.Fatalf("unexpected red inventory: %s", body)
	}
	if body := get(blueView, blueToken, http.StatusOK); body != `{"items":[{"id":"blue-only","protocol":"mcp"}]}` {
		t.Fatalf("unexpected blue inventory: %s", body)
	}
	get(blueView, redToken, http.StatusForbidden)
	get(redView, blueToken, http.StatusForbidden)
	get(redView, mint("idp-red", "grafana-login", "at+jwt", issuer.URL, until), http.StatusUnauthorized)
	get(redView, mintForClient("idp-red", audience, "at+jwt", issuer.URL, "other-client", until), http.StatusUnauthorized)
	get(redView, mint("idp-red", audience, "JWT", issuer.URL, until), http.StatusUnauthorized)
	get(redView, mint("idp-red", audience, "at+jwt", "https://other-issuer.invalid", until), http.StatusUnauthorized)
	get(redView, mint("idp-red", audience, "at+jwt", issuer.URL, time.Now().Add(-time.Second)), http.StatusUnauthorized)
	get(redView, mint("not-linked", audience, "at+jwt", issuer.URL, until), http.StatusForbidden)
	signature := strings.LastIndexByte(redToken, '.') + 1
	badSignature := []byte(redToken)
	if badSignature[signature] == 'A' {
		badSignature[signature] = 'B'
	} else {
		badSignature[signature] = 'A'
	}
	get(redView, string(badSignature), http.StatusUnauthorized)
	get("/mcp", redToken, http.StatusUnauthorized)
	_, err = gateway.ListUpstreams(rpcauth.Outgoing(ctx, redToken), &gatewayv1.ListUpstreamsRequest{Namespace: "red"})
	assertInstalledRPCCode(t, err, codes.Unauthenticated)
	_, err = management.SetAssignment(installedAdminContext(ctx, admin, authority), &accessv1.SetAssignmentRequest{
		RequestId: "downgrade-red", Principal: &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_USER, SubjectId: red.SubjectID},
		Namespace: "red", Role: accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER,
	})
	mustWork(t, err)
	get(redView, redToken, http.StatusForbidden)
	if split {
		stopAccess()
		get(blueView, blueToken, http.StatusServiceUnavailable)
	}
}
