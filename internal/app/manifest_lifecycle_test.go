package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"google.golang.org/grpc"
)

func TestBootstrapLastListenerConflictDoesNotActivateTelemetryOrStores(t *testing.T) {
	var accepts atomic.Int32
	collector := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("collector should not receive a request") }))
	collector.Listener = manifestAcceptWitness{Listener: collector.Listener, accepts: &accepts}
	collector.StartTLS()
	t.Cleanup(collector.Close)
	roots := x509.NewCertPool()
	roots.AddCert(collector.Certificate())
	httpSocket, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	t.Cleanup(func() { _ = httpSocket.Close() })
	root, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	address := root.Addr().String()
	mustWork(t, root.Close())
	ready := manifest.Ready{Deployment: config.Deployment{Roles: []Role{config.Access, Gateway}, Listen: address,
		GatewayRoutes: &config.GatewayRoutes{},
		Databases: map[Role]config.Database{config.Access: {SQLite: filepath.Join(t.TempDir(), "state", "access.sqlite")},
			Gateway: {SQLite: filepath.Join(t.TempDir(), "state", "gateway.sqlite")}}},
		GatewayListener: config.ListenerReady{Address: "127.0.0.1:0"},
		ManagedServices: config.ManagedServices{Gateway: &config.GatewayReady{
			HTTP: config.ListenerReady{Address: httpSocket.Addr().String()}}},
		Telemetry: &config.OTLPReady{Signals: config.ParseOTLPSignals([]string{"traces"}),
			Endpoints: [3]string{collector.URL + "/v1/traces"}, TLS: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}}}
	err = serveManifest(t.Context(), ready, nil)
	for _, path := range []string{ready.Databases[config.Access].SQLite, ready.Databases[Gateway].SQLite} {
		if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
			t.Fatalf("reserved storage before all binds succeeded: %v", err)
		}
	}
	if err == nil || accepts.Load() != 0 {
		t.Fatalf("failed reservation: %v, collector TCP accepts: %d", err, accepts.Load())
	}
	bound, err := net.Listen("tcp4", address)
	mustWork(t, err)
	mustWork(t, bound.Close())
}

type manifestAcceptWitness struct {
	net.Listener
	accepts *atomic.Int32
}

func (l manifestAcceptWitness) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepts.Add(1)
	}
	return c, err
}

func TestInstalledGatewayHTTPForcesPartialBodyAndJoinsHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ca, key := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, _ := configtest.BootstrapTestCertificate(t, 2, ca.Leaf, key, x509.ExtKeyUsageServerAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	reading, closed, release := make(chan struct{}), make(chan error, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	server := newManifestHTTP(&tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12}, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(reading)
		_, err := io.Copy(io.Discard, r.Body)
		closed <- err
		<-release
	}))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	client, err := (&tls.Dialer{Config: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}}).DialContext(ctx, "tcp", listener.Addr().String())
	mustWork(t, err)
	defer func() { _ = client.Close() }()
	_, err = fmt.Fprint(client, "POST /tool HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\npartial")
	mustWork(t, err)
	select {
	case <-reading:
	case <-ctx.Done():
		t.Fatal("handler never began reading the incomplete body")
	}
	stopped := make(chan struct{})
	go func() { server.Stop(); close(stopped) }()
	select {
	case err := <-closed:
		if err == nil {
			t.Error("partial body looked complete")
		}
	case <-ctx.Done():
		t.Fatal("forced close did not unblock client read")
	}
	select {
	case <-stopped:
		t.Fatal("shutdown returned before handler joined")
	case <-time.After(40 * time.Millisecond):
	}
	unblock()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("handler exited but shutdown did not finish")
	}
	if err := <-done; err != grpc.ErrServerStopped {
		t.Fatalf("Serve returned %v", err)
	}
}
