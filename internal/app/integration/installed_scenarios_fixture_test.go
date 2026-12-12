package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const installedRootFile = "root.pem"

type installedFields map[string]any

type installedDocument struct {
	Version       int             `json:"version"`
	Roles         []string        `json:"roles"`
	Listeners     installedFields `json:"listeners"`
	Access        installedFields `json:"access"`
	Inbox         installedFields `json:"inbox,omitempty"`
	Workspace     installedFields `json:"workspace,omitempty"`
	Execution     installedFields `json:"execution,omitempty"`
	Gateway       installedFields `json:"gateway,omitempty"`
	TrackedGrants installedFields `json:"tracked_grants,omitempty"`
	Telemetry     installedFields `json:"telemetry,omitempty"`
}

type installedKeyPair struct {
	Cert    string `json:"cert"`
	KeyFile string `json:"key_file"`
}

type installedListener struct {
	GRPC string           `json:"grpc"`
	TLS  installedKeyPair `json:"tls"`
}

type installedPeer struct {
	server installedListener
	client installedKeyPair
}

func (p installedPeer) listenerFields() installedFields {
	return installedFields{"grpc": p.server.GRPC, "tls": p.server.TLS, "client_ca": installedRootFile, "client_cert": p.client.Cert}
}

func (p installedPeer) targetFields() installedFields {
	return installedFields{"address": "tls://" + p.server.GRPC, "ca": installedRootFile, "server_cert": p.server.TLS.Cert}
}

func (p installedPeer) accessFields(authority, role string) installedFields {
	return installedFields{"authority_id": authority, role + "_peer": p.targetFields(), "clients": map[string]installedKeyPair{role: p.client}}
}

type installedFixture struct {
	t       *testing.T
	dir     string
	ca      tls.Certificate
	issuer  *ecdsa.PrivateKey
	serial  int64
	sockets []net.Listener
}

func newInstalledFixture(t *testing.T) *installedFixture {
	t.Helper()
	ca, issuer := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	f := &installedFixture{t: t, dir: t.TempDir(), ca: ca, issuer: issuer, serial: 1}
	f.writeCA(installedRootFile, ca)
	return f
}

func (f *installedFixture) writeCA(name string, ca tls.Certificate) {
	f.t.Helper()
	configtest.WriteBootstrapFiles(f.t, f.dir, map[string][]byte{name: []byte(configtest.BootstrapTestCertificatePEM(ca))})
}

func (f *installedFixture) writeJSON(name string, value any) string {
	f.t.Helper()
	data, err := json.Marshal(value)
	mustWork(f.t, err)
	configtest.WriteBootstrapFiles(f.t, f.dir, map[string][]byte{name: data})
	return filepath.Join(f.dir, name)
}

func (f *installedFixture) keyPair(name string, usage x509.ExtKeyUsage, names ...string) installedKeyPair {
	f.t.Helper()
	f.serial++
	cert, private := configtest.BootstrapTestCertificate(f.t, f.serial, f.ca.Leaf, f.issuer, usage, names...)
	pair := installedKeyPair{Cert: name + ".pem", KeyFile: name + "-key.pem"}
	configtest.WriteBootstrapFiles(f.t, f.dir, map[string][]byte{
		pair.Cert:    []byte(configtest.BootstrapTestCertificatePEM(cert)),
		pair.KeyFile: configtest.BootstrapTestKey(f.t, private),
	})
	return pair
}

func (f *installedFixture) listener(name string, names ...string) installedListener {
	f.t.Helper()
	socket, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(f.t, err)
	f.sockets = append(f.sockets, socket)
	f.t.Cleanup(func() { _ = socket.Close() })
	return installedListener{GRPC: socket.Addr().String(), TLS: f.keyPair(name, x509.ExtKeyUsageServerAuth, names...)}
}

func (f *installedFixture) peer(name string) installedPeer {
	return installedPeer{server: f.listener(name), client: f.keyPair(name+"-client", x509.ExtKeyUsageClientAuth)}
}

func (f *installedFixture) clientTLS() *tls.Config {
	roots := x509.NewCertPool()
	roots.AddCert(f.ca.Leaf)
	return &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
}

func (f *installedFixture) peerClientTLS(peer installedPeer) *tls.Config {
	f.t.Helper()
	load := func(pair installedKeyPair) tls.Certificate {
		cert, err := tls.LoadX509KeyPair(filepath.Join(f.dir, pair.Cert), filepath.Join(f.dir, pair.KeyFile))
		mustWork(f.t, err)
		return cert
	}
	serverLeaf, err := x509.ParseCertificate(load(peer.server.TLS).Certificate[0])
	mustWork(f.t, err)
	client := f.clientTLS()
	client.Certificates = []tls.Certificate{load(peer.client)}
	client.VerifyConnection = config.VerifyPeerLeaf(serverLeaf)
	return client
}

func (f *installedFixture) start(ctx context.Context, path string) func() {
	f.t.Helper()
	// Reserve distinct loopback ports while assembling all documents and release
	// them immediately before the first deployment binds its configured listeners.
	for _, socket := range f.sockets {
		mustWork(f.t, socket.Close())
	}
	f.sockets = nil
	life, cancel := context.WithCancel(ctx)
	done := make(chan string, 1)
	go func() { done <- app.StartManifest(life, path, nil) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if got := <-done; got != "" {
			f.t.Errorf("start %s: %s", filepath.Base(path), got)
		}
	})
	f.t.Cleanup(stop)
	return stop
}

func (f *installedFixture) gatewayManifests(split bool, authority string, accessRPC, gatewayRPC installedListener, gateway, telemetry installedFields) (accessPath, gatewayPath string, decision installedPeer) {
	f.t.Helper()
	access := installedAccessDocument(authority, accessRPC)
	if !split {
		access.Roles = append(access.Roles, "gateway")
		access.Listeners["gateway"] = gatewayRPC
		access.Gateway, access.Telemetry = gateway, telemetry
		return "", f.writeJSON("joined.json", access), installedPeer{}
	}
	decision = f.peer("gateway-decision")
	access.Access["gateway_decision"] = decision.listenerFields()
	remote := newInstalledDocument(gatewayRPC, decision.accessFields(authority, "gateway"), "gateway")
	remote.Gateway, remote.Telemetry = gateway, telemetry
	return f.writeJSON("access.json", access), f.writeJSON("gateway.json", remote), decision
}

func newInstalledDocument(primary installedListener, access installedFields, roles ...string) installedDocument {
	return installedDocument{Version: 1, Roles: roles, Listeners: installedFields{"grpc": primary.GRPC, "tls": primary.TLS}, Access: access}
}

func installedAccessDocument(authority string, primary installedListener) installedDocument {
	return newInstalledDocument(primary, installedFields{"authority_id": authority, "database": installedDatabase("access")}, "access")
}

func installedDatabase(role string) installedFields {
	return installedFields{"driver": "sqlite", "data_dir": role}
}

func serveInstalledTLS(t *testing.T, cert tls.Certificate, handler http.Handler) *httptest.Server {
	t.Helper()
	s := httptest.NewUnstartedServer(handler)
	s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}

func (f *installedFixture) serveTrustedEndpoint(caFile string, handler http.Handler) *httptest.Server {
	f.t.Helper()
	ca, issuer := configtest.BootstrapTestCertificate(f.t, 1, nil, nil, 0)
	cert, _ := configtest.BootstrapTestCertificate(f.t, 2, ca.Leaf, issuer, x509.ExtKeyUsageServerAuth)
	f.writeCA(caFile, ca)
	return serveInstalledTLS(f.t, cert, handler)
}

func addInstalledPrincipal(t *testing.T, ctx context.Context, store *access.Store, admin, id string, kind identity.Kind, namespace string, role access.Role) identity.Principal {
	t.Helper()
	p := identity.Principal{Kind: kind, SubjectID: id}
	_, err := store.CreatePrincipal(ctx, admin, "principal-"+id, p)
	mustWork(t, err)
	_, err = store.SetAssignment(ctx, admin, "assignment-"+id, p, namespace, role)
	mustWork(t, err)
	return p
}

func installedAdminContext(ctx context.Context, bearer, authority string) context.Context {
	return metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, bearer), grpctransport.AuthorityIDHeader, authority)
}

func requireInstalledAdmin(t *testing.T, ctx context.Context, client accessv1.AccessServiceClient) {
	t.Helper()
	caller, err := client.GetCaller(ctx, &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
	mustWork(t, err)
	if caller.GetSubjectId() != "admin" {
		t.Fatalf("unexpected caller: %v", caller)
	}
}

func dialInstalledRPC(t *testing.T, addr string, cfg *tls.Config) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	return conn
}

func assertInstalledRPCCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("got %v, want %v: %v", got, want, err)
	}
}
