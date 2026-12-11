package app

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
)

func TestBootstrapInstalledPush(t *testing.T) {
	for _, mode := range []string{"joined", "split"} {
		t.Run(mode, func(t *testing.T) { testInstalledPush(t, mode == "split") })
	}
}

func testInstalledPush(t *testing.T, split bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const ns, capID, remoteTask, remoteContext = "red", "agent", "provider-task", "provider-context"
	const notifyPath, destBearer, notifyToken = "/notify", "destination-secret", "caller-notification-token"
	dir := t.TempDir()
	accessPath := bootstrapStatePath(t, dir, "access")
	as, err := accessstorage.OpenSQLite(ctx, accessPath)
	mustWork(t, err)
	t.Cleanup(func() { _ = as.Close() })
	admin := bootstrapInboxAuthority(t, as)
	_, err = as.CreateNamespace(ctx, admin, ns, ns)
	mustWork(t, err)
	owner := addInboxAuthorityPrincipal(t, as, admin, "push-user", identity.User, ns, access.Operator)
	issue := func(label string) access.Issuance {
		out, err := as.IssueCredential(ctx, admin, label, owner, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: label}, nil })
		mustWork(t, err)
		return out
	}
	first, spare := issue("original"), issue("replacement")
	authority := as.AuthorityID()
	actor := identity.Actor{Namespace: ns, Principal: owner}
	addr := func() string {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		mustWork(t, err)
		defer func() { mustWork(t, l.Close()) }()
		return l.Addr().String()
	}
	accessAddr, gatewayAddr, webAddr := addr(), addr(), addr()
	relayURL := "https://" + webAddr + notifyPath
	ca, issuer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf := func(serial int64, usage x509.ExtKeyUsage) tls.Certificate {
		cert, _ := bootstrapTestCertificate(t, serial, ca.Leaf, issuer, usage)
		return cert
	}
	serverTLS := func(serial int64) *tls.Config {
		return &tls.Config{Certificates: []tls.Certificate{leaf(serial, x509.ExtKeyUsageServerAuth)}, MinVersion: tls.VersionTLS12}
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	trusted := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	servePeer := func(serial int64, handler http.HandlerFunc) *httptest.Server {
		s := httptest.NewUnstartedServer(handler)
		s.TLS = serverTLS(serial)
		s.StartTLS()
		t.Cleanup(s.Close)
		return s
	}
	var current atomic.Pointer[a2a.PushConfig]
	var uncertain atomic.Pointer[a2a.PushConfig]
	var loseReply atomic.Bool
	var creates, deletes, deliveries atomic.Int32
	provider := servePeer(2, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("A2A-Version") != "1.0" || r.URL.Path != "/agent" {
			t.Error("push provider received an unscoped request")
		}
		var request struct {
			ID, Method string
			Params     json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		var result any = struct{}{}
		switch request.Method {
		case "CreateTaskPushNotificationConfig":
			var c a2a.PushConfig
			if err := json.Unmarshal(request.Params, &c); err != nil || c.TaskID != remoteTask || c.URL != relayURL || c.Auth == nil || c.Auth.Credentials == "" || c.Auth.Credentials == destBearer || c.Auth.Credentials == first.Bearer || c.Auth.Credentials == spare.Bearer || c.Token != "" || c.ID == "public" {
				t.Error("provider did not receive its isolated callback registration")
				return
			}
			creates.Add(1)
			if loseReply.Swap(false) {
				uncertain.Store(&c)
				// Commit the remote change and close the connection without a reply.
				panic(http.ErrAbortHandler)
			}
			current.Store(&c)
			result = &c
		case "DeleteTaskPushNotificationConfig":
			var d a2a.DeleteTaskPushConfigRequest
			if err := json.Unmarshal(request.Params, &d); err != nil || d.TaskID != remoteTask || current.Load() == nil || d.ID != current.Load().ID {
				t.Error("provider deletion did not use the original ID")
				return
			}
			deletes.Add(1)
		default:
			t.Errorf("unexpected provider operation %q", request.Method)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
	})
	var taskID string
	destination := servePeer(3, func(w http.ResponseWriter, r *http.Request) {
		defer func() { _ = r.Body.Close() }()
		var got a2a.StreamResponse
		err := json.NewDecoder(r.Body).Decode(&got)
		event, ok := got.Event.(*a2a.TaskStatusUpdateEvent)
		if err != nil || !ok || event.TaskID != a2a.TaskID(taskID) || event.ContextID != remoteContext || event.Status.State != a2a.TaskStateWorking || r.URL.Path != "/destination" ||
			r.Header.Get("Authorization") != "Bearer "+destBearer || r.Header.Get("X-A2A-Notification-Token") != notifyToken {
			t.Error("destination did not receive the exact projected callback")
			return
		}
		deliveries.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	gatewayPath := bootstrapStatePath(t, dir, "gateway")
	gs, err := gatewaystorage.OpenSQLite(ctx, gatewayPath)
	mustWork(t, err)
	endpoint := provider.URL + "/agent"
	mustWork(t, gs.RegisterA2AInterface(ctx, ns, "provider", endpoint, true, true))
	mustWork(t, gs.PutCapability(ctx, ns, gateway.Capability{ID: capID, Protocol: gateway.A2A, UpstreamID: "provider", Permission: "invoke"}))
	mustWork(t, gs.SetGrant(ctx, ns, gateway.Grant{Kind: owner.Kind, SubjectID: owner.SubjectID, Permission: "invoke"}, true))
	taskID, err = gateway.NewService(gs, nil).BindA2ATask(ctx, actor, capID, gateway.A2ATaskRoute{Endpoint: endpoint, UpstreamID: remoteTask, ContextID: remoteContext})
	mustWork(t, err)
	mustWork(t, gs.Close())

	const file = "push-credential.json"
	scope := a2ahttp.PushScope{Namespace: ns, Capability: capID, Upstream: endpoint, URL: destination.URL + "/destination"}
	payload, err := json.Marshal(bootstrapPushSecret{Scope: scope, Bearer: destBearer})
	mustWork(t, err)
	writeBootstrapFiles(t, dir, map[string][]byte{file: payload})
	routes := map[string]a2aRoute{"/agent": {Namespace: ns, CapabilityID: capID}}
	manifest := bootstrapPushManifest{RelayURL: relayURL, Destinations: []bootstrapPushDestination{{Scope: scope, BearerFile: file,
		ProviderLeaf: fmt.Sprintf("%x", sha256.Sum256(provider.Certificate().Raw)), DestinationLeaf: fmt.Sprintf("%x", sha256.Sum256(destination.Certificate().Raw))}}}
	plan, err := manifest.plan(dir, routes, map[string]struct{}{"/agent": {}})
	mustWork(t, err)
	push, err := plan.preflight()
	mustWork(t, err)
	config := &bootstrapGatewayReady{http: bootstrapListenerReady{address: webAddr, tls: serverTLS(4)}, roots: roots, routes: gatewaySettings{A2A: routes}, push: push}
	accessReady := bootstrapReady{deploymentPlan: deploymentPlan{Roles: []Role{bootstrapAccessRole}, Listen: accessAddr, RPCTLS: serverTLS(5),
		Databases: map[Role]bootstrapDatabaseReady{bootstrapAccessRole: {SQLite: accessPath}}}, access: bootstrapAccessReady{authorityID: authority}}
	gatewayReady := bootstrapReady{deploymentPlan: deploymentPlan{Roles: []Role{Gateway}, Listen: gatewayAddr, RPCTLS: serverTLS(6),
		Databases: map[Role]bootstrapDatabaseReady{Gateway: {SQLite: gatewayPath}}}, gateway: config}
	start := func(ready bootstrapReady) func() {
		life, end := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() {
			result <- serveManifest(life, ready)
		}()
		stop := sync.OnceFunc(func() { end(); mustWork(t, <-result) })
		t.Cleanup(stop)
		return stop
	}
	var stopAccess func()
	if split {
		privateAddr, private, peer := addr(), serverTLS(7), leaf(8, x509.ExtKeyUsageClientAuth)
		private.ClientCAs = roots
		accessReady.access.gatewayDecision = &bootstrapDecisionReady{bootstrapListenerReady: bootstrapListenerReady{address: privateAddr, tls: private}, client: peer.Leaf}
		client := trusted.Clone()
		client.Certificates = []tls.Certificate{peer}
		client.VerifyConnection = bootstrapVerifyPeerLeaf(private.Certificates[0].Leaf)
		gatewayReady.access = bootstrapAccessReady{authorityID: authority, gatewayTarget: privateAddr, clients: map[Role]*tls.Config{Gateway: client}}
		stopAccess = start(accessReady)
	} else {
		gatewayReady.gatewayListener = bootstrapListenerReady{address: gatewayAddr, tls: gatewayReady.RPCTLS}
		gatewayReady.Listen, gatewayReady.RPCTLS, gatewayReady.access = accessAddr, accessReady.RPCTLS, accessReady.access
		gatewayReady.Roles = []Role{bootstrapAccessRole, Gateway}
		gatewayReady.Databases[bootstrapAccessRole] = accessReady.Databases[bootstrapAccessRole]
	}
	gconn, err := dialInstalledPeer(gatewayAddr, trusted)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, gconn.Close()) })
	launch := func(token string) func() {
		stop := start(gatewayReady)
		// Wait for the newly opened role to answer an authorized request.
		_, err := gatewayv1.NewGatewayServiceClient(gconn).ListCapabilities(rpcauth.Outgoing(ctx, token), &gatewayv1.ListCapabilitiesRequest{Namespace: ns}, grpc.WaitForReady(true))
		mustWork(t, err)
		return stop
	}
	stopGateway := launch(first.Bearer)
	transport := &http.Transport{TLSClientConfig: trusted.Clone(), ExpectContinueTimeout: 3 * time.Second}
	t.Cleanup(transport.CloseIdleConnections)
	web := &http.Client{Transport: transport}
	pushRPC := func(token, method string, params any) string {
		t.Helper()
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "request", "method": method, "params": params})
		mustWork(t, err)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+webAddr+"/agent", strings.NewReader(string(body)))
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("A2A-Version", "1.0")
		req.Header.Set("Content-Type", "application/json")
		resp, err := web.Do(req)
		mustWork(t, err)
		body, err = io.ReadAll(resp.Body)
		mustWork(t, err)
		mustWork(t, resp.Body.Close())
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("push RPC %s: HTTP %d", method, resp.StatusCode)
		}
		return string(body)
	}
	input := a2a.PushConfig{TaskID: a2a.TaskID(taskID), ID: "public", URL: scope.URL, Token: notifyToken}
	register := func(token string) string { return pushRPC(token, "CreateTaskPushNotificationConfig", &input) }
	if out := register(first.Bearer); !strings.Contains(out, `"id":"public"`) || strings.Contains(out, destBearer) || creates.Load() != 1 {
		t.Fatalf("registration did not preserve the requested public binding: %s", out)
	}
	original := current.Load()
	if original == nil {
		t.Fatal("no provider binding")
	}
	if out := register(first.Bearer); !strings.Contains(out, `"id":"public"`) || creates.Load() != 1 {
		t.Fatalf("exact replay dispatched: %s", out)
	}
	callbackBody := fmt.Sprintf(`{"statusUpdate":{"taskId":%q,"contextId":%q,"status":{"state":"TASK_STATE_WORKING"}}}`, remoteTask, remoteContext)
	callbackRequest := func(token string, body io.Reader) *http.Request {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, relayURL, body)
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		return req
	}
	notify := func(token string, want int, count int32) {
		t.Helper()
		resp, err := web.Do(callbackRequest(token, strings.NewReader(callbackBody)))
		mustWork(t, err)
		mustWork(t, resp.Body.Close())
		if resp.StatusCode != want || deliveries.Load() != count {
			t.Fatalf("callback HTTP %d, deliveries %d; want %d and %d", resp.StatusCode, deliveries.Load(), want, count)
		}
	}
	notify("unknown-callback", http.StatusUnauthorized, 0)
	notify(original.Auth.Credentials, http.StatusNoContent, 1)
	stopGateway()
	transport.CloseIdleConnections()
	stopGateway = launch(first.Bearer)
	notify(original.Auth.Credentials, http.StatusNoContent, 2)
	ambiguous := input
	ambiguous.ID = "uncertain"
	loseReply.Store(true)
	if out := pushRPC(first.Bearer, "CreateTaskPushNotificationConfig", &ambiguous); !strings.Contains(out, `"error":`) || uncertain.Load() == nil {
		t.Fatalf("lost provider reply did not leave a remote configuration: %s", out)
	}

	// The interim response proves the relay entered body reading after its first decision.
	r, w := io.Pipe()
	defer func() { _ = w.Close() }()
	paused := callbackRequest(original.Auth.Credentials, r)
	reading, result := make(chan struct{}), make(chan int, 1)
	paused.Header.Set("Expect", "100-continue")
	paused = paused.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got100Continue: func() { close(reading) }}))
	go func() {
		resp, err := web.Do(paused)
		if err != nil {
			t.Error(err)
			result <- 0
			return
		}
		_ = resp.Body.Close()
		result <- resp.StatusCode
	}()
	select {
	case <-reading:
	case <-ctx.Done():
		t.Fatal("relay did not begin reading the authorized callback")
	}
	_, err = as.RevokeCredential(ctx, admin, "revoke-original", owner, first.Receipt.Event.Result.Credential.ID)
	mustWork(t, err)
	_, err = io.WriteString(w, callbackBody)
	mustWork(t, err)
	mustWork(t, w.Close())
	if code := <-result; code != http.StatusUnauthorized || deliveries.Load() != 2 {
		t.Fatalf("revocation between fences reached destination: HTTP %d, deliveries %d", code, deliveries.Load())
	}
	notify(original.Auth.Credentials, http.StatusUnauthorized, 2)
	if out := register(spare.Bearer); !strings.Contains(out, "conflicts with an existing binding") || creates.Load() != 2 {
		t.Fatalf("another live bearer rebound the registration: %s", out)
	}
	if out := pushRPC(spare.Bearer, "ListTaskPushNotificationConfigs", map[string]string{"taskId": taskID}); !strings.Contains(out, `"id":"public"`) || strings.Contains(out, `"id":"uncertain"`) {
		t.Fatalf("list exposed an unconfirmed configuration: %s", out)
	}
	lookup := map[string]string{"taskId": taskID, "id": "public"}
	if out := pushRPC(spare.Bearer, "DeleteTaskPushNotificationConfig", lookup); !strings.Contains(out, `"result"`) || deletes.Load() != 1 {
		t.Fatalf("same owner could not delete the exact old config: %s", out)
	}
	if out := register(spare.Bearer); !strings.Contains(out, `"id":"public"`) || creates.Load() != 3 || current.Load().ID == original.ID {
		t.Fatalf("explicit recreation did not create a new provider config: %s", out)
	}
	notify(current.Load().Auth.Credentials, http.StatusNoContent, 3)
	if out := pushRPC(spare.Bearer, "CreateTaskPushNotificationConfig", &ambiguous); !strings.Contains(out, "conflicts with an existing binding") || creates.Load() != 3 {
		t.Fatalf("revoked pending registration dispatched through a replacement bearer: %s", out)
	}
	stopGateway()
	var pending gateway.OfflinePushRecord
	mustWork(t, gatewaystorage.InventoryColdSQLitePush(ctx, gatewayPath, func(r gateway.OfflinePushRecord) error {
		if pending.ID != "" {
			t.Errorf("inventory exposed unrelated configuration: %+v", r)
		}
		pending = r
		return nil
	}))
	lost := uncertain.Load()
	if pending.ID != ambiguous.ID || pending.RemoteID != string(lost.ID) || pending.Task != taskID ||
		pending.UpstreamTask != remoteTask || pending.Endpoint != endpoint || pending.AuthorityID != authority ||
		pending.CredentialID != first.Receipt.Event.Result.Credential.ID {
		t.Fatalf("inventory did not identify the exact lost registration: %+v", pending)
	}
	// The provider fixture is synchronous except for the lost response; it
	// has now quiesced and the operator removes exactly the ambiguous config.
	if !uncertain.CompareAndSwap(lost, nil) {
		t.Fatal("could not remove the exact remote registration")
	}
	stale := pending
	stale.CredentialID = spare.Receipt.Event.Result.Credential.ID
	if err := gatewaystorage.RetireColdSQLitePush(ctx, gatewayPath, stale); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("stale retirement got %v", err)
	}
	mustWork(t, gatewaystorage.RetireColdSQLitePush(ctx, gatewayPath, pending))
	transport.CloseIdleConnections()
	stopGateway = launch(spare.Bearer)
	if out := pushRPC(spare.Bearer, "CreateTaskPushNotificationConfig", &ambiguous); !strings.Contains(out, `"id":"uncertain"`) || creates.Load() != 4 || current.Load().ID == lost.ID {
		t.Fatalf("retired binding did not permit one fresh registration: %s", out)
	}
	notify(current.Load().Auth.Credentials, http.StatusNoContent, 4)
	if split {
		stopAccess()
		notify(current.Load().Auth.Credentials, http.StatusServiceUnavailable, 4)
	}
	stopGateway()
}

func TestBootstrapPushEnrollmentRejectsUnscopedInputs(t *testing.T) {
	dir := t.TempDir()
	const provider = "https://provider.example/agent"
	const destination = "https://receiver.example/webhook"
	good := a2ahttp.PushScope{Namespace: "red", Capability: "agent", Upstream: provider, URL: destination}
	const file = "push-credential.json"
	routes := map[string]a2aRoute{"/agent": {Namespace: "red", CapabilityID: "agent"}}
	dest := bootstrapPushDestination{Scope: good, BearerFile: file, ProviderLeaf: strings.Repeat("a", 64), DestinationLeaf: strings.Repeat("b", 64)}
	for _, tc := range []struct {
		name, relay string
		d           bootstrapPushDestination
	}{
		{"http", "http://127.0.0.1/notify", dest},
		{"route collision", "https://relay.example/agent", dest},
		{"encoded route", "https://relay.example/%61gent", dest},
		{"invalid pin", "https://relay.example/notify", bootstrapPushDestination{Scope: good, BearerFile: file}},
		{"one origin two pins", "https://relay.example/notify", bootstrapPushDestination{Scope: a2ahttp.PushScope{Namespace: "red", Capability: "agent", Upstream: provider, URL: "https://PROVIDER.example.:443/notify"}, BearerFile: file, ProviderLeaf: dest.ProviderLeaf, DestinationLeaf: dest.DestinationLeaf}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := bootstrapPushManifest{RelayURL: tc.relay, Destinations: []bootstrapPushDestination{tc.d}}
			if _, err := manifest.plan(dir, routes, map[string]struct{}{"/agent": {}}); err == nil {
				t.Fatal("accepted an invalid push policy")
			}
		})
	}
	manifest := bootstrapPushManifest{RelayURL: "https://relay.example/notify", Destinations: []bootstrapPushDestination{dest}}
	plan, err := manifest.plan(dir, routes, map[string]struct{}{"/agent": {}})
	mustWork(t, err)
	wrong := good
	wrong.Upstream += "/different"
	for _, tc := range []struct {
		name string
		data *bootstrapPushSecret
	}{
		{"missing", nil},
		{"wrong tuple", &bootstrapPushSecret{Scope: wrong, Bearer: "fixture"}},
		{"header bytes", &bootstrapPushSecret{Scope: good, Bearer: "fixture\r\nInjected: value"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.data != nil {
				content, err := json.Marshal(tc.data)
				mustWork(t, err)
				writeBootstrapFiles(t, dir, map[string][]byte{file: content})
			} else {
				_ = os.Remove(filepath.Join(dir, file))
			}
			if _, err := plan.preflight(); err == nil {
				t.Fatal("accepted an unscoped push credential")
			}
		})
	}
}
