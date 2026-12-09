package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

func TestPublishedAddressRejectsUnexpectedBinding(t *testing.T) {
	mysql := network.MustParsePort("3306/tcp")
	mysqlx := network.MustParsePort("33060/tcp")
	valid := network.PortBinding{HostIP: loopback, HostPort: "49173"}
	cases := []struct {
		name  string
		ports network.PortMap
		want  string
	}{
		{"IPv4 loopback only", network.PortMap{mysql: {valid}, mysqlx: nil}, "127.0.0.1:49173"},
		{"unspecified address", network.PortMap{mysql: {{HostIP: netip.IPv4Unspecified(), HostPort: "49173"}}}, ""},
		{"extra binding", network.PortMap{mysql: {valid, valid}}, ""},
		{"image's other port published", network.PortMap{mysql: {valid}, mysqlx: {valid}}, ""},
		{"port not yet assigned", network.PortMap{mysql: {{HostIP: loopback, HostPort: "0"}}}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			address, err := publishedAddress(&container.NetworkSettings{Ports: tc.ports}, mysql)
			if address != tc.want || (err == nil) != (tc.want != "") {
				t.Fatalf("publishedAddress = %q, %v; want %q", address, err, tc.want)
			}
		})
	}
}

func TestSQLReadinessRejectsOpenSocket(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	accepted := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		close(accepted)
		<-ctx.Done()
	}()
	dsn := "postgres://postgres:local-test@" + listener.Addr().String() + "/postgres?sslmode=disable"
	if err := awaitSQL(ctx, "pgx", dsn); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SQL readiness returned %v for open TCP socket with no SQL server", err)
	}
	select {
	case <-accepted:
	default:
		t.Fatal("readiness never reached the test socket")
	}
}

func TestCleanupReconcilesLostCreateWithoutSkippingOtherFixture(t *testing.T) {
	var inspections atomic.Int32
	var postgresAttempted atomic.Bool
	var mysqlRemoved atomic.Bool
	const invocation = "invocation"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1.45/containers/postgres-name/json":
			if inspections.Add(1) == 1 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(container.InspectResponse{
				ID: "postgres-id", Name: "/postgres-name",
				Config: &container.Config{Labels: map[string]string{fixtureLabel: invocation}},
			}); err != nil {
				t.Error(err)
			}
		case "DELETE /v1.45/containers/postgres-id":
			assertRemoveVolumes(t, r)
			postgresAttempted.Store(true)
			http.Error(w, "cannot remove postgres", http.StatusInternalServerError)
		case "DELETE /v1.45/containers/mysql-id":
			if !postgresAttempted.Load() {
				t.Error("removed MySQL before attempting PostgreSQL teardown")
			}
			assertRemoveVolumes(t, r)
			mysqlRemoved.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected Docker request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	docker := testDocker(t, server.URL)
	err := cleanFixtures(docker, invocation, []fixture{
		{name: "mysql-name", id: "mysql-id"},
		{name: "postgres-name", createAttempted: true},
	})
	if err == nil || !strings.Contains(err.Error(), "remove postgres-name fixture") || !mysqlRemoved.Load() {
		t.Fatalf("cleanup error = %v; removed MySQL = %v", err, mysqlRemoved.Load())
	}
}

func TestCleanupRefusesUnexpectedOwnership(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1.45/containers/postgres-name/json" {
			t.Errorf("unexpected Docker request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(container.InspectResponse{
			ID: "other-scope-id", Name: "/postgres-name",
			Config: &container.Config{Labels: map[string]string{fixtureLabel: "other-scope"}},
		}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	err := cleanFixtures(testDocker(t, server.URL), "invocation", []fixture{{name: "postgres-name", createAttempted: true}})
	if err == nil || !strings.Contains(err.Error(), "unexpected ownership") {
		t.Fatalf("cleanup error = %v; want ownership mismatch", err)
	}
}

func testDocker(t *testing.T, endpoint string) *client.Client {
	t.Helper()
	docker, err := client.New(client.WithHost("tcp"+strings.TrimPrefix(endpoint, "http")), client.WithAPIVersion("1.45"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	return docker
}

func assertRemoveVolumes(t *testing.T, r *http.Request) {
	t.Helper()
	if q := r.URL.Query(); q.Get("v") != "1" || q.Get("force") != "1" {
		t.Errorf("fixture was not force removed with its anonymous volumes: %s", r.URL)
	}
}
