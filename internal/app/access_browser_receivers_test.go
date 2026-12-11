package app

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
)

func TestAccessBrowserReceivers(t *testing.T) {
	dir := os.Getenv("AGENT_BOARD_ACCESS_BROWSER_FIXTURE_DIR")
	if dir == "" {
		t.Skip("started by the split Access browser fixture")
	}
	input := bufio.NewScanner(os.Stdin)
	role := os.Getenv("AGENT_BOARD_ACCESS_BROWSER_FIXTURE_ROLE")
	switch role {
	case "access":
		startBrowserAccess(t, dir)
		if input.Scan() {
			t.Fatal("Access accepts no fixture commands")
		}
	case "gateway", "inbox":
		if !input.Scan() {
			t.Fatal("missing browser receiver setup")
		}
		var setup browserReceiverSetup
		if err := json.Unmarshal(input.Bytes(), &setup); err != nil {
			t.Fatal("invalid browser receiver setup")
		}
		startBrowserDomainReceiver(t, role, dir, setup, input)
	case "provider":
		provider, counters := browserMCPProvider(t)
		browserReceiverReady(t, dir, map[string]any{"address": provider.URL})
		for input.Scan() {
			if input.Text() != "provider" {
				t.Fatal("unrecognized provider fixture command")
			}
			mustWork(t, json.NewEncoder(os.Stdout).Encode(map[string]int64{
				"contacts": counters.contacts.Load(), "calls": counters.calls.Load(),
			}))
		}
	default:
		t.Fatal("unrecognized browser fixture role")
	}
	mustWork(t, input.Err())
}

func startBrowserAccess(t *testing.T, dir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store, err := accessstorage.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	admin := bootstrapInboxAuthority(t, store)
	alice := identity.Principal{Kind: identity.User, SubjectID: "alice"}
	viewer := identity.Principal{Kind: identity.User, SubjectID: "viewer"}
	worker := identity.Principal{Kind: identity.Workload, SubjectID: "observer-worker"}
	for _, p := range []identity.Principal{alice, viewer, worker} {
		_, err := store.CreatePrincipal(ctx, admin, "principal-"+p.SubjectID, p)
		mustWork(t, err)
	}
	for _, ns := range []string{"red", "blue"} {
		_, err := store.CreateNamespace(ctx, admin, "namespace-"+ns, ns)
		mustWork(t, err)
		for _, p := range []identity.Principal{alice, viewer} {
			_, err := store.SetAssignment(ctx, admin, p.SubjectID+"-"+ns, p, ns, access.Operator)
			mustWork(t, err)
		}
		_, err = store.SetAssignment(ctx, admin, worker.SubjectID+"-"+ns, worker, ns, access.Member)
		mustWork(t, err)
	}
	issue := func(p identity.Principal, label string) access.Issuance {
		result, err := store.IssueCredential(ctx, admin, "issue-"+label, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: label}, nil
		})
		mustWork(t, err)
		return result
	}
	original := issue(alice, "incident-cli")
	witness := issue(viewer, "independent-viewer").Bearer

	ca, signer := writeTestTLSIssuer(t, dir, "browser")
	caPath := filepath.Join(dir, "browser-ca.pem")
	roots := browserRoots(t, caPath)
	serverTLS := func(name string) *tls.Config {
		writeSplitTLSLeaf(t, dir, name, "localhost", ca, signer)
		return &tls.Config{
			Certificates: []tls.Certificate{browserCertificate(t, dir, name)},
			ClientCAs:    roots, MinVersion: tls.VersionTLS12,
		}
	}
	management, err := grpctransport.NewAccessServer(store, serverTLS("public"))
	mustWork(t, err)
	managementAddr, _ := serveInboxGRPC(t, management)

	gatewayDir := filepath.Join(filepath.Dir(dir), "gateway")
	inboxDir := filepath.Join(filepath.Dir(dir), "inbox")
	writeSplitTLSLeaf(t, gatewayDir, "receiver", "localhost", ca, signer)
	writeSplitTLSLeaf(t, inboxDir, "receiver", "localhost", ca, signer)
	gatewayPeer := writeBrowserClientCertificate(t, gatewayDir, ca, signer)
	inboxPeer := writeBrowserClientCertificate(t, inboxDir, ca, signer)
	gatewayDecisionServer, err := grpctransport.NewSelectedGatewayAdmissionServer(store, serverTLS("gateway-decision"), gatewayPeer)
	mustWork(t, err)
	gatewayDecisionAddr, _ := serveInboxGRPC(t, gatewayDecisionServer)
	inboxDecisionServer, err := grpctransport.NewInboxAdmissionServer(store, serverTLS("inbox-decision"), inboxPeer)
	mustWork(t, err)
	inboxDecisionAddr, _ := serveInboxGRPC(t, inboxDecisionServer)

	browserReceiverReady(t, dir, map[string]any{
		"ca": caPath, "address": browserAddress(t, managementAddr), "authorityId": store.AuthorityID(),
		"adminToken": admin, "affectedToken": original.Bearer, "affectedId": original.Receipt.Event.Result.Credential.ID,
		"witnessToken": witness, "gatewayDecisionAddress": gatewayDecisionAddr, "inboxDecisionAddress": inboxDecisionAddr,
	})
}

type browserReceiverSetup struct {
	CA              string `json:"ca"`
	AuthorityID     string `json:"authorityId"`
	DecisionAddress string `json:"decisionAddress"`
	Witness         string `json:"witness"`
	ProviderURL     string `json:"providerURL"`
}

func startBrowserDomainReceiver(t *testing.T, role, dir string, setup browserReceiverSetup, input *bufio.Scanner) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	roots := browserRoots(t, setup.CA)
	privateTLS := &tls.Config{
		Certificates: []tls.Certificate{browserCertificate(t, dir, "admission")},
		RootCAs:      roots, ServerName: "localhost", MinVersion: tls.VersionTLS12,
	}
	dial := func(addr string) *grpc.ClientConn {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12,
		})))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return conn
	}
	var addr string
	var conn *grpc.ClientConn
	caller := rpcauth.Outgoing(ctx, setup.Witness)
	switch role {
	case "gateway":
		decision := dialGatewayAdmission(t, setup.DecisionAddress, setup.AuthorityID, privateTLS)
		addr = startBrowserGateway(t, ctx, dir, &gatewayAdmission{
			authority: setup.AuthorityID, source: decision, caller: decision.GetCaller,
		})
		conn = dial(addr)
		client := gatewayv1.NewGatewayServiceClient(conn)
		alice := identity.Principal{Kind: identity.User, SubjectID: "alice"}
		for _, ns := range []string{"red", "blue"} {
			seedBrowserGateway(t, caller, client, alice, ns, setup.ProviderURL+"/"+ns)
		}
	case "inbox":
		decision, err := grpctransport.NewInboxAdmissionClient(setup.DecisionAddress, setup.AuthorityID, privateTLS)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, decision.Close()) })
		broker, err := inboxstorage.OpenSQLite(ctx, filepath.Join(dir, "inbox.sqlite"))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, broker.Close()) })
		config := &tls.Config{
			Certificates: []tls.Certificate{browserCertificate(t, dir, "receiver")},
			MinVersion:   tls.VersionTLS12,
		}
		server, _, err := grpctransport.NewInboxServer(config, broker, time.Minute, setup.AuthorityID, decision)
		mustWork(t, err)
		addr, _ = serveInboxGRPC(t, server)
		conn = dial(addr)
		client := inboxv1.NewInboxServiceClient(conn)
		for _, ns := range []string{"red", "blue"} {
			_, err := client.RegisterSubscription(caller, &inboxv1.RegisterSubscriptionRequest{
				Namespace: ns, Topic: "events", SubscriptionId: "observe-" + ns, WorkloadId: "observer-worker",
			})
			mustWork(t, err)
		}
	}
	cancel()
	browserReceiverReady(t, dir, map[string]any{"address": browserAddress(t, addr)})
	health := healthv1.NewHealthClient(conn)
	for input.Scan() {
		if input.Text() != "health" {
			t.Fatal("unrecognized receiver fixture command")
		}
		probe, done := context.WithTimeout(t.Context(), 3*time.Second)
		reply, err := health.Check(probe, &healthv1.HealthCheckRequest{})
		done()
		mustWork(t, err)
		if reply.GetStatus() != healthv1.HealthCheckResponse_SERVING {
			t.Fatal("receiver is not serving")
		}
		fmt.Println("healthy")
	}
}

func browserReceiverReady(t *testing.T, dir string, fields map[string]any) {
	t.Helper()
	// The launcher reads and removes this file. Never write readiness credentials to stdout.
	fields["pid"] = os.Getpid()
	body, err := json.Marshal(fields)
	mustWork(t, err)
	mustWork(t, os.WriteFile(filepath.Join(dir, "ready.json"), body, 0o600))
	fmt.Println("ready")
}

func browserAddress(t *testing.T, address string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(address)
	mustWork(t, err)
	return net.JoinHostPort("localhost", port)
}

func browserRoots(t *testing.T, caPath string) *x509.CertPool {
	t.Helper()
	cert, err := os.ReadFile(caPath)
	mustWork(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		t.Fatal("could not load browser fixture root")
	}
	return roots
}

func browserTLSFiles(dir, name string) tlsFiles {
	return tlsFiles{Cert: filepath.Join(dir, name+"-leaf.pem"), Key: filepath.Join(dir, name+"-key.pem")}
}

func browserCertificate(t *testing.T, dir, name string) tls.Certificate {
	t.Helper()
	files := browserTLSFiles(dir, name)
	cert, err := tls.LoadX509KeyPair(files.Cert, files.Key)
	mustWork(t, err)
	return cert
}

func writeBrowserClientCertificate(t *testing.T, dir string, ca *x509.Certificate, signer ed25519.PrivateKey) *x509.Certificate {
	t.Helper()
	cert := admissionClientCertificate(t, ca, signer)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	mustWork(t, err)
	files := browserTLSFiles(dir, "admission")
	mustWork(t, os.WriteFile(files.Cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Leaf.Raw}), 0o600))
	mustWork(t, os.WriteFile(files.Key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600))
	return cert.Leaf
}

func startBrowserGateway(t *testing.T, ctx context.Context, dir string, decision *gatewayAdmission) string {
	t.Helper()
	legacy := identity.Actor{Namespace: "legacy", Principal: identity.Principal{Kind: identity.User, SubjectID: "legacy"}}
	settings := fixtureAdmission(serviceSettings{
		DataDir: filepath.Join(dir, "registry"), TLS: browserTLSFiles(dir, "receiver"),
		Gateway: &gatewaySettings{HTTPListen: "127.0.0.1:0"},
	}, []fixtureCredential{{Token: access.GenerateBearer(), Principal: legacy}}, legacy)
	data, err := json.Marshal(settings)
	mustWork(t, err)
	file := filepath.Join(dir, "service.json")
	mustWork(t, os.WriteFile(file, data, 0o600))
	cfg := Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: file}
	resolved, err := resolveSettings(cfg)
	mustWork(t, err)
	resolved.gatewayAdmission = decision
	options, err := resolvedOptions(cfg, resolved, nil)
	mustWork(t, err)
	var rpc *transport
	app := fx.New(options, fx.Populate(&rpc), fx.NopLogger)
	mustWork(t, app.Start(ctx))
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		mustWork(t, app.Stop(stop))
	})
	return rpc.listener.Addr().String()
}

func seedBrowserGateway(t *testing.T, ctx context.Context, client gatewayv1.GatewayServiceClient, alice identity.Principal, ns, endpoint string) {
	t.Helper()
	_, err := client.PutUpstream(ctx, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{
		Id: "mcp-" + ns, Protocol: gatewayv1.Protocol_PROTOCOL_MCP, Endpoint: endpoint,
	}})
	mustWork(t, err)
	_, err = client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{
		Id: "echo", Protocol: gatewayv1.Protocol_PROTOCOL_MCP, UpstreamId: "mcp-" + ns, UpstreamTool: "echo", Permission: "echo.invoke",
	}})
	mustWork(t, err)
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: ns, Grant: &gatewayv1.Grant{
		PrincipalKind: string(alice.Kind), SubjectId: alice.SubjectID, Permission: "echo.invoke",
	}, Allowed: true})
	mustWork(t, err)
	_, err = client.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{Namespace: ns, VirtualServer: &gatewayv1.VirtualServer{
		Id: "tools", Tools: []*gatewayv1.ToolBinding{{Alias: "echo", CapabilityId: "echo"}},
	}})
	mustWork(t, err)
}

type browserProviderCounters struct{ contacts, calls atomic.Int64 }

func browserMCPProvider(t *testing.T) (*httptest.Server, *browserProviderCounters) {
	t.Helper()
	counters := new(browserProviderCounters)
	handler := func(namespace string) http.Handler {
		mcpServer := mcp.NewServer(&mcp.Implementation{Name: "provider-" + namespace}, nil)
		mcpServer.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var args struct{ Marker string }
			if err := json.Unmarshal(req.Params.Arguments, &args); err != nil || args.Marker == "" {
				return nil, fmt.Errorf("expected a fixture marker")
			}
			counters.calls.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: namespace + ":" + args.Marker}}}, nil
		})
		return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	}
	mux := http.NewServeMux()
	mux.Handle("/red", handler("red"))
	mux.Handle("/blue", handler("blue"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		counters.contacts.Add(1)
		if r.Header.Get("Authorization") != "" {
			t.Error("caller credential reached MCP provider")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server, counters
}
