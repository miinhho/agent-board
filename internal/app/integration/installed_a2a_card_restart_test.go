package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const installedCardManifestEnv = "AGENT_BOARD_TEST_INSTALLED_CARD_MANIFEST"

func TestBootstrapInstalledCardRestart(t *testing.T) {
	if path := os.Getenv(installedCardManifestEnv); path != "" {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			cancel()
		}()
		if failure := app.StartManifest(ctx, path, nil); failure != "" {
			t.Fatalf("start Gateway manifest: %s", failure)
		}
		return
	}

	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	t.Cleanup(cancel)
	const ns, other, upstreamID, capID, mount = "approval", "other", "provider", "agent", "/approved-agent"
	fixture := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, fixture.dir)
	for _, namespace := range []string{ns, other} {
		_, err := store.CreateNamespace(ctx, admin, namespace, namespace)
		mustWork(t, err)
	}
	operator := addInstalledPrincipal(t, ctx, store, admin, "operator", identity.User, ns, access.Operator)
	member := addInstalledPrincipal(t, ctx, store, admin, "member", identity.User, ns, access.Member)
	outsider := addInstalledPrincipal(t, ctx, store, admin, "outsider", identity.User, other, access.Operator)
	operatorToken := issueA2AFixtureCredential(t, ctx, store, admin, operator)
	memberToken := issueA2AFixtureCredential(t, ctx, store, admin, member)
	outsiderToken := issueA2AFixtureCredential(t, ctx, store, admin, outsider)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	var fetchedA, fetchedB, redirects, unexpected atomic.Int32
	var refresh, availableB atomic.Bool
	const upstreamCA = "card-upstream.pem"
	provider := fixture.serveTrustedEndpoint(upstreamCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.RawQuery != "" {
			t.Errorf("card discovery did not issue a direct GET: %s %s", r.Method, r.URL)
		}
		for _, header := range []string{"Authorization", "Proxy-Authorization", "Cookie", "X-Agent-Board-Caller"} {
			if r.Header.Get(header) != "" {
				t.Errorf("card discovery forwarded ingress header %s", header)
			}
		}
		var path string
		var flags a2a.AgentCapabilities
		switch r.URL.RequestURI() {
		case "/card/a":
			fetchedA.Add(1)
			path = "/agent/a"
			flags.Streaming, flags.PushNotifications = refresh.Load(), !refresh.Load()
		case "/card/b":
			fetchedB.Add(1)
			if !availableB.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			path = "/agent/b"
		case "/redirect":
			redirects.Add(1)
			http.Redirect(w, r, "/redirect-target", http.StatusTemporaryRedirect)
			return
		default:
			unexpected.Add(1)
			t.Errorf("card discovery or mount dispatched unexpectedly to %s", r.URL)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(a2a.AgentCard{
			Name: "Persistent approvals fixture", Version: "1", Capabilities: flags,
			SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface("https://"+r.Host+path, a2a.TransportProtocolJSONRPC)},
		}); err != nil {
			t.Errorf("write fixture Agent Card: %v", err)
		}
	}))
	untrusted := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		unexpected.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(untrusted.Close)
	endpointA, endpointB := provider.URL+"/agent/a", provider.URL+"/agent/b"
	targets := map[string]gateway.CardTarget{
		upstreamID:             {CardURL: provider.URL + "/card/a", ApprovedEndpoints: []string{endpointA}},
		"untrusted":            {CardURL: untrusted.URL + "/card", ApprovedEndpoints: []string{endpointA}},
		"redirect":             {CardURL: provider.URL + "/redirect", ApprovedEndpoints: []string{endpointA}},
		"unapproved-interface": {CardURL: provider.URL + "/card/a", ApprovedEndpoints: []string{endpointB}},
		"requires-streaming":   {CardURL: provider.URL + "/card/a", ApprovedEndpoints: []string{endpointA}, RequireStreaming: true},
	}
	accessRPC, gatewayRPC, gatewayHTTP := fixture.listener("access"), fixture.listener("gateway"), fixture.listener("gateway-http")
	fields := installedFields{
		"database": installedDatabase("gateway"), "http": gatewayHTTP, "upstream_ca": upstreamCA,
		"a2a_paths":        map[string]a2ahttp.Route{mount: {Namespace: ns, CapabilityID: capID}},
		"a2a_card_targets": gateway.CardTargets{ns: targets},
	}
	operatorCtx := rpcauth.Outgoing(ctx, operatorToken)
	start := func() (gatewayv1.GatewayServiceClient, []*gatewayv1.Upstream, func()) {
		t.Helper()
		_, path, _ := fixture.gatewayManifests(false, authority, accessRPC, gatewayRPC, fields, nil)
		stop := startInstalledCardManifestProcess(t, ctx, fixture, path)
		client := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, fixture.clientTLS()))
		list, err := client.ListUpstreams(operatorCtx, &gatewayv1.ListUpstreamsRequest{Namespace: ns}, grpc.WaitForReady(true))
		mustWork(t, err)
		return client, list.GetUpstreams(), stop
	}
	register := func(client gatewayv1.GatewayServiceClient, call context.Context, namespace, id string) (*gatewayv1.RegisterA2ACardResponse, error) {
		return client.RegisterA2ACard(call, &gatewayv1.RegisterA2ACardRequest{Namespace: namespace, UpstreamId: id})
	}
	checkReceipt := func(receipt *gatewayv1.RegisterA2ACardResponse, endpoint string, streaming, push bool) {
		t.Helper()
		want := &gatewayv1.RegisterA2ACardResponse{Upstream: &gatewayv1.Upstream{Id: upstreamID, Protocol: gatewayv1.Protocol_PROTOCOL_A2A, Endpoint: endpoint}, Streaming: streaming, Push: push}
		if !proto.Equal(receipt, want) {
			t.Fatalf("card receipt = %v, want %v", receipt, want)
		}
	}
	checkHits := func(a, b, redirect int32) {
		t.Helper()
		if fetchedA.Load() != a || fetchedB.Load() != b || redirects.Load() != redirect || unexpected.Load() != 0 {
			t.Fatalf("card GETs A=%d B=%d redirects=%d unexpected=%d; want %d/%d/%d/0", fetchedA.Load(), fetchedB.Load(), redirects.Load(), unexpected.Load(), a, b, redirect)
		}
	}
	client, initial, stop := start()
	if len(initial) != 0 {
		t.Fatalf("approval-only launch populated the registry: %v", initial)
	}
	for _, tc := range []struct {
		token, namespace, id string
		code                 codes.Code
	}{
		{"", ns, upstreamID, codes.Unauthenticated},
		{memberToken, ns, upstreamID, codes.PermissionDenied},
		{outsiderToken, ns, upstreamID, codes.PermissionDenied},
		{outsiderToken, other, upstreamID, codes.NotFound},
		{operatorToken, ns, "unknown", codes.NotFound},
	} {
		call := ctx
		if tc.token != "" {
			call = rpcauth.Outgoing(ctx, tc.token)
		}
		_, err := register(client, call, tc.namespace, tc.id)
		assertInstalledRPCCode(t, err, tc.code)
	}
	checkHits(0, 0, 0)
	for _, tc := range []struct {
		id   string
		code codes.Code
	}{
		{"untrusted", codes.Unavailable}, {"redirect", codes.Unavailable},
		{"unapproved-interface", codes.InvalidArgument}, {"requires-streaming", codes.InvalidArgument},
	} {
		_, err := register(client, operatorCtx, ns, tc.id)
		assertInstalledRPCCode(t, err, tc.code)
	}
	checkHits(2, 0, 1)
	withIngressHeaders := metadata.AppendToOutgoingContext(operatorCtx, "cookie", "ingress=secret", "x-agent-board-caller", "operator")
	receipt, err := register(client, withIngressHeaders, ns, upstreamID)
	mustWork(t, err)
	checkReceipt(receipt, endpointA, false, true)
	_, err = client.PutCapability(operatorCtx, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{
		Id: capID, Protocol: gatewayv1.Protocol_PROTOCOL_A2A, UpstreamId: upstreamID, Permission: "review",
	}})
	mustWork(t, err)
	_, err = client.SetGrant(operatorCtx, &gatewayv1.SetGrantRequest{Namespace: ns, Allowed: true, Grant: &gatewayv1.Grant{
		PrincipalKind: string(operator.Kind), SubjectId: operator.SubjectID, Permission: "review",
	}})
	mustWork(t, err)
	refresh.Store(true)
	receipt, err = register(client, operatorCtx, ns, upstreamID)
	mustWork(t, err)
	checkReceipt(receipt, endpointA, true, false)

	web := &http.Client{Transport: &http.Transport{TLSClientConfig: fixture.clientTLS(), DisableKeepAlives: true}}
	checkMount := func(path string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+gatewayHTTP.GRPC+path, strings.NewReader(`{"jsonrpc":"2.0","method":"GetTask","id":42,"params":{"id":"local-probe"}}`))
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+operatorToken)
		req.Header.Set("Content-Type", "application/json")
		// Reach the grant-checked handler but stop before upstream dispatch.
		req.Header.Set(a2a.SvcParamVersion, "0.3")
		res, err := web.Do(req)
		mustWork(t, err)
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != want {
			t.Fatalf("mount %s returned HTTP %d, want %d", path, res.StatusCode, want)
		}
		if want == http.StatusOK {
			var reply struct {
				JSONRPC string
				ID      int
				Error   struct{ Code int }
			}
			mustWork(t, json.NewDecoder(res.Body).Decode(&reply))
			if reply.JSONRPC != "2.0" || reply.ID != 42 || reply.Error.Code != -32009 {
				t.Fatalf("mounted route returned %+v; want VersionNotSupported for request 42", reply)
			}
		}
	}
	checkMount(mount, http.StatusOK)
	checkMount(mount+"/unmapped", http.StatusNotFound)
	checkHits(4, 0, 1)
	stop()

	checkFeatures := func(endpoint string, wantStreaming, wantPush bool) {
		t.Helper()
		registry, err := gatewaystorage.OpenSQLite(ctx, filepath.Join(fixture.dir, "gateway", "gateway.sqlite"))
		mustWork(t, err)
		defer func() { mustWork(t, registry.Close()) }()
		streaming, push, err := registry.A2AFeatures(ctx, identity.Actor{Namespace: ns, Principal: operator}, capID, endpoint)
		mustWork(t, err)
		if streaming != wantStreaming || push != wantPush {
			t.Fatalf("stored behavior for %s: streaming=%t push=%t, want %t/%t", endpoint, streaming, push, wantStreaming, wantPush)
		}
	}
	targets[upstreamID] = gateway.CardTarget{CardURL: provider.URL + "/card/b", ApprovedEndpoints: []string{endpointB}}
	client, persisted, stop := start()
	checkMount(mount, http.StatusOK)
	checkMount(mount+"/unmapped", http.StatusNotFound)
	if len(persisted) != 1 || !proto.Equal(persisted[0], receipt.GetUpstream()) {
		t.Fatalf("process restart changed persisted upstream: %v", persisted)
	}
	checkHits(4, 0, 1)
	_, err = register(client, operatorCtx, ns, upstreamID)
	assertInstalledRPCCode(t, err, codes.Unavailable)
	listed, err := client.ListUpstreams(operatorCtx, &gatewayv1.ListUpstreamsRequest{Namespace: ns})
	mustWork(t, err)
	if !proto.Equal(listed, &gatewayv1.ListUpstreamsResponse{Upstreams: persisted}) {
		t.Fatalf("failed replacement changed persisted upstream: %v", listed)
	}
	checkHits(4, 1, 1)
	stop()
	checkFeatures(endpointA, true, false)

	client, _, stop = start()
	checkHits(4, 1, 1)
	availableB.Store(true)
	receipt, err = register(client, operatorCtx, ns, upstreamID)
	mustWork(t, err)
	checkReceipt(receipt, endpointB, false, false)
	checkHits(4, 2, 1)
	stop()
	checkFeatures(endpointB, false, false)
}

func startInstalledCardManifestProcess(t *testing.T, ctx context.Context, fixture *installedFixture, path string) func() {
	t.Helper()
	for _, socket := range fixture.sockets {
		mustWork(t, socket.Close())
	}
	fixture.sockets = nil
	binary, err := os.Executable()
	mustWork(t, err)
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestBootstrapInstalledCardRestart$")
	cmd.Env = append(cmd.Environ(), installedCardManifestEnv+"="+path, "OTEL_SDK_DISABLED=true")
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	stdin, err := cmd.StdinPipe()
	mustWork(t, err)
	mustWork(t, cmd.Start())
	stop := sync.OnceFunc(func() {
		if err := errors.Join(stdin.Close(), cmd.Wait()); err != nil {
			t.Errorf("Gateway manifest process: %v\n%s", err, &output)
		}
	})
	t.Cleanup(stop)
	return stop
}

func issueA2AFixtureCredential(t *testing.T, ctx context.Context, store *access.Store, admin string, subject identity.Principal) string {
	t.Helper()
	name := "a2a-" + subject.SubjectID
	issue, err := store.IssueCredential(ctx, admin, name, subject, func() (access.CredentialSpec, error) {
		return access.CredentialSpec{Label: name}, nil
	})
	mustWork(t, err)
	return issue.Bearer
}
