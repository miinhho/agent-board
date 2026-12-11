package app

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"
)

func TestGatewayCardProcessRestart(t *testing.T) {
	const mount = "/approved-agent"
	const configEnv = "AGENT_BOARD_TEST_CARD_RESTART_CONFIG"
	if file := os.Getenv(configEnv); file != "" {
		options, err := configuredOptions(Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: file})
		mustWork(t, err)
		var endpoint *transport
		var web *gatewayHTTP
		app := fx.New(options, fx.Populate(&endpoint, &web), fx.NopLogger)
		mustWork(t, app.Start(t.Context()))
		fmt.Println(endpoint.listener.Addr(), web.address)
		_, err = io.Copy(io.Discard, os.Stdin)
		mustWork(t, err)
		mustWork(t, app.Stop(t.Context()))
		return
	}

	var fetchedA, fetchedB, interfaceHits atomic.Int32
	mux := http.NewServeMux()
	fixture := httptest.NewUnstartedServer(mux)
	origin := "http://" + fixture.Listener.Addr().String()
	endpointA := origin + "/agent/a"
	mux.HandleFunc("/card/a", func(w http.ResponseWriter, _ *http.Request) {
		fetchedA.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(a2a.AgentCard{
			Name: "Persistent A2A fixture", Version: "1", Capabilities: a2a.AgentCapabilities{PushNotifications: true},
			SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(endpointA, a2a.TransportProtocolJSONRPC)},
		}); err != nil {
			t.Errorf("writing Agent Card: %v", err)
		}
	})
	mux.HandleFunc("/card/b", func(w http.ResponseWriter, _ *http.Request) {
		fetchedB.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/agent/", func(w http.ResponseWriter, _ *http.Request) {
		interfaceHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	})
	fixture.Start()
	t.Cleanup(fixture.Close)
	op := identity.Actor{Namespace: "approval", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	token := strings.Repeat("s", 32)
	targets := map[string]gateway.CardTarget{"provider": {CardURL: origin + "/card/a", ApprovedEndpoints: []string{endpointA}}}
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{
		HTTPListen:     "127.0.0.1:0",
		A2A:            map[string]a2aRoute{mount: {Namespace: op.Namespace, CapabilityID: "agent"}},
		A2ACardTargets: gateway.CardTargets{op.Namespace: targets},
	}}, []fixtureCredential{{Token: token, Principal: op}}, op)
	binary, err := os.Executable()
	mustWork(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	start := func() (gatewayv1.GatewayServiceClient, string, func() error) {
		t.Helper()
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestGatewayCardProcessRestart$")
		cmd.Env = append(cmd.Environ(), configEnv+"="+writeTestSettings(t, cfg), "OTEL_SDK_DISABLED=true")
		cmd.Stderr = os.Stderr
		input, err := cmd.StdinPipe()
		mustWork(t, err)
		output, err := cmd.StdoutPipe()
		mustWork(t, err)
		mustWork(t, cmd.Start())
		stop := sync.OnceValue(func() error { return errors.Join(input.Close(), cmd.Wait()) })
		t.Cleanup(func() { _ = stop() })
		lines := bufio.NewScanner(output)
		if !lines.Scan() {
			t.Fatalf("Gateway process did not announce its listeners: %v %v", lines.Err(), stop())
		}
		addresses := strings.Fields(lines.Text())
		if len(addresses) != 2 {
			t.Fatalf("Gateway process did not announce both listeners: %q", lines.Text())
		}
		for _, address := range addresses {
			host, port, err := net.SplitHostPort(address)
			if err != nil || host != "127.0.0.1" || port == "0" {
				t.Fatalf("Gateway listener is not bound to literal loopback: %q", address)
			}
		}
		connection, err := dialService(addresses[0])
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, connection.Close()) })
		return gatewayv1.NewGatewayServiceClient(connection), "http://" + addresses[1], stop
	}
	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	checkMount := func(origin string) {
		t.Helper()
		probe := func(path string) *http.Response {
			t.Helper()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, strings.NewReader(`{"jsonrpc":"2.0","method":"GetTask","id":42,"params":{"id":"local-probe"}}`))
			mustWork(t, err)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+token)
			// This must reach the mounted, grant-checked handler but stop before upstream dispatch.
			req.Header.Set(a2a.SvcParamVersion, "0.3")
			resp, err := httpClient.Do(req)
			mustWork(t, err)
			return resp
		}
		absent := probe(mount + "/unmapped")
		defer func() { _ = absent.Body.Close() }()
		if absent.StatusCode != http.StatusNotFound {
			t.Fatalf("unmapped path returned HTTP %d, want 404", absent.StatusCode)
		}
		mounted := probe(mount)
		defer func() { _ = mounted.Body.Close() }()
		var reply struct {
			JSONRPC string
			ID      int
			Error   struct{ Code int }
		}
		mustWork(t, json.NewDecoder(mounted.Body).Decode(&reply))
		if mounted.StatusCode != http.StatusOK || reply.JSONRPC != "2.0" || reply.ID != 42 || reply.Error.Code != -32009 {
			t.Fatalf("mounted route returned HTTP %d, %+v; want VersionNotSupported for request 42", mounted.StatusCode, reply)
		}
	}

	authorized := rpcauth.Outgoing(ctx, token)
	client, webOrigin, stop := start()
	if fetchedA.Load() != 0 || fetchedB.Load() != 0 {
		t.Fatalf("initial HTTP startup fetched a card: A=%d B=%d", fetchedA.Load(), fetchedB.Load())
	}
	receipt, err := client.RegisterA2ACard(authorized, &gatewayv1.RegisterA2ACardRequest{Namespace: op.Namespace, UpstreamId: "provider"})
	mustWork(t, err)
	if u := receipt.GetUpstream(); u.GetId() != "provider" || u.GetProtocol() != gatewayv1.Protocol_PROTOCOL_A2A || u.GetEndpoint() != endpointA || receipt.GetStreaming() || !receipt.GetPush() {
		t.Fatalf("unexpected persistent card receipt: %v", receipt)
	}
	_, err = client.PutCapability(authorized, &gatewayv1.PutCapabilityRequest{Namespace: op.Namespace, Capability: &gatewayv1.Capability{
		Id: "agent", Protocol: gatewayv1.Protocol_PROTOCOL_A2A, UpstreamId: "provider", Permission: "review",
	}})
	mustWork(t, err)
	_, err = client.SetGrant(authorized, &gatewayv1.SetGrantRequest{Namespace: op.Namespace, Allowed: true, Grant: &gatewayv1.Grant{
		PrincipalKind: string(op.Kind), SubjectId: op.SubjectID, Permission: "review",
	}})
	mustWork(t, err)
	checkMount(webOrigin)
	mustWork(t, stop())

	targets["provider"] = gateway.CardTarget{CardURL: origin + "/card/b", ApprovedEndpoints: []string{origin + "/agent/b"}}
	client, webOrigin, stop = start()
	checkMount(webOrigin)
	listed, err := client.ListUpstreams(authorized, &gatewayv1.ListUpstreamsRequest{Namespace: op.Namespace})
	mustWork(t, err)
	if list := listed.GetUpstreams(); len(list) != 1 || !proto.Equal(list[0], receipt.GetUpstream()) {
		t.Fatalf("restart changed persisted upstream: %v", list)
	}
	mustWork(t, stop())
	store, err := gatewaystorage.OpenSQLite(ctx, cfg.DatabasePath("gateway"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	streaming, push, err := store.A2AFeatures(ctx, op, "agent", endpointA)
	mustWork(t, err)
	if streaming || !push || fetchedA.Load() != 1 || fetchedB.Load() != 0 || interfaceHits.Load() != 0 {
		t.Fatalf("restarted process flags streaming=%t push=%t, fetches A=%d B=%d, interface hits=%d", streaming, push, fetchedA.Load(), fetchedB.Load(), interfaceHits.Load())
	}
}
