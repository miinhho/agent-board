package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestLockedPostgresDatabaseFailsRoleStartupAndAllowsRetry(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("USERPROFILE", "")
	t.Setenv("APPDATA", "")
	for _, tc := range []struct {
		role    config.Role
		lockSQL string
	}{
		{config.Gateway, `SELECT pg_advisory_xact_lock(1150154945, 1)`},
		{config.Workspace, `SELECT name FROM workspace_provider WHERE slot = 1 FOR UPDATE`},
	} {
		t.Run(string(tc.role), func(t *testing.T) {
			dsn := dbtest.DSN(t, "postgres")
			f := newStartupFailureManifest(t, tc.role)
			f.section["database"] = startupPostgresDatabase(t, f.dir, tc.role, dsn)
			store, bearer := openAccessFixture(t, t.Context(), f.dir)
			f.authority = store.AuthorityID()
			const namespace = "startup-retry"
			_, err := store.CreateNamespace(t.Context(), bearer, namespace, namespace)
			mustWork(t, err)
			_, err = store.SetAssignment(t.Context(), bearer, "assign-startup-retry", identity.Principal{Kind: identity.User, SubjectID: "admin"}, namespace, access.Operator)
			mustWork(t, err)
			mustWork(t, store.Close())
			f.write(t)
			if got := app.CheckManifest(f.path, nil); got != "" {
				t.Fatalf("valid installed manifest: %q", got)
			}
			if tc.role == config.Workspace {
				// Prepare the installed schema but leave its provider unpinned,
				// so the row lock blocks pinning, not schema creation.
				store, err := workspacestorage.OpenServerStoreWithCreatePolicy(t.Context(), "postgres", dsn)
				mustWork(t, err)
				mustWork(t, store.Close())
			}
			db, err := serverdb.Open(t.Context(), "postgres", dsn)
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, db.Close()) })

			guard, release := context.WithTimeout(t.Context(), 6*time.Second)
			defer release()
			lock, err := db.BeginTx(guard, nil)
			mustWork(t, err)
			defer func() { _ = lock.Rollback() }()
			var blocker int
			mustWork(t, lock.QueryRowContext(guard, `SELECT pg_backend_pid()`).Scan(&blocker))
			_, err = lock.ExecContext(guard, tc.lockSQL)
			mustWork(t, err)

			startup, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			failed := make(chan string, 1)
			go func() { failed <- app.StartManifest(startup, f.path, nil) }()
			// The public outcome is sanitized. Identify the failing startup
			// stage independently, at the database lock we actually hold.
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				var waiting bool
				mustWork(t, db.QueryRowContext(startup, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
					WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)) AND strpos(query, $2) > 0)`, blocker, tc.lockSQL).Scan(&waiting))
				if waiting {
					break
				}
				select {
				case got := <-failed:
					t.Fatalf("startup returned %q without waiting at the %s lock", got, tc.role)
				case <-startup.Done():
					t.Fatalf("startup did not wait at the %s lock", tc.role)
				case <-tick.C:
				}
			}
			tick.Stop()
			for _, addr := range []string{f.accessAddress, f.roleAddress} {
				probe, cancel := context.WithTimeout(startup, 100*time.Millisecond)
				conn, err := (&tls.Dialer{Config: f.clientTLS}).DialContext(probe, "tcp4", addr)
				cancel()
				if err == nil {
					_ = conn.Close()
					t.Fatalf("locked deployment served TLS on %s", addr)
				}
			}
			select {
			case got := <-failed:
				if got != "startup-resource" || startup.Err() != context.DeadlineExceeded {
					t.Fatalf("locked startup: got %q (%v), want startup-resource after the deadline", got, startup.Err())
				}
			case <-guard.Done():
				t.Fatal("startup did not fail while the lock was held")
			}
			for _, addr := range []string{f.accessAddress, f.roleAddress} {
				listener, err := (&net.ListenConfig{}).Listen(guard, "tcp4", addr)
				mustWork(t, err)
				mustWork(t, listener.Close())
			}
			if tc.role == config.Gateway {
				var tables int
				mustWork(t, lock.QueryRowContext(guard, `SELECT count(*) FROM pg_tables WHERE schemaname = 'public'`).Scan(&tables))
				if tables != 0 {
					t.Fatalf("locked startup left %d Gateway tables", tables)
				}
			} else {
				var provider string
				mustWork(t, lock.QueryRowContext(guard, `SELECT name FROM workspace_provider WHERE slot = 1`).Scan(&provider))
				if provider != "" {
					t.Fatalf("locked startup pinned Workspace provider %q", provider)
				}
			}
			mustWork(t, lock.Rollback())

			serving, shutdown := context.WithCancel(t.Context())
			done := make(chan string, 1)
			go func() { done <- app.StartManifest(serving, f.path, nil) }()
			t.Cleanup(func() {
				shutdown()
				select {
				case got := <-done:
					if got != "" {
						t.Errorf("retry returned %q", got)
					}
				case <-time.After(3 * time.Second):
					t.Error("retry did not shut down")
				}
			})
			conn, err := grpc.NewClient("passthrough:///"+f.roleAddress, grpc.WithNoProxy(), grpc.WithDisableRetry(),
				grpc.WithTransportCredentials(credentials.NewTLS(f.clientTLS)))
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, conn.Close()) })
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			user := rpcauth.Outgoing(ctx, bearer)
			if tc.role == config.Gateway {
				_, err := gatewayv1.NewGatewayServiceClient(conn).ListCapabilities(user, &gatewayv1.ListCapabilitiesRequest{Namespace: namespace}, grpc.WaitForReady(true))
				mustWork(t, err)
			} else {
				_, err := workspacev1.NewWorkspaceServiceClient(conn).ListWorkspaces(user, &workspacev1.ListWorkspacesRequest{Namespace: namespace}, grpc.WaitForReady(true))
				mustWork(t, err)
				store, err := workspacestorage.OpenServerStoreWithCreatePolicy(ctx, "postgres", dsn)
				mustWork(t, err)
				defer func() { mustWork(t, store.Close()) }()
				if err := store.PinProviderOrigin(ctx, config.WorkspaceProviderName, "https://127.0.0.1:2"); !errors.Is(err, workspace.ErrProviderMismatch) {
					t.Fatalf("retry did not durably pin its Workspace origin: %v", err)
				}
			}
		})
	}
}

func TestInstalledWorkspaceRejectsInvalidPolicyAndProvider(t *testing.T) {
	for _, name := range []string{"30-second TTL", "removed provider", "plaintext loopback", "plaintext private IP", "legacy plaintext opt-in"} {
		t.Run(name, func(t *testing.T) {
			f := newStartupFailureManifest(t, config.Workspace)
			f.write(t)
			if got := app.CheckManifest(f.path, nil); got != "" {
				t.Fatalf("valid Workspace manifest: %q", got)
			}
			provider := f.section["provider"].(map[string]string)
			switch name {
			case "30-second TTL":
				f.section["create_limits"].(map[string]any)["max_ttl"] = "30s"
			case "removed provider":
				provider["name"] = "cubesandbox"
			case "plaintext loopback":
				provider["origin"] = "http://127.0.0.1:1"
			case "plaintext private IP":
				provider["origin"] = "http://10.0.0.2:1"
			case "legacy plaintext opt-in":
				f.section["allow_loopback_http"] = true
			}
			f.write(t)
			if got := app.StartManifest(t.Context(), f.path, nil); got != "manifest-invalid" {
				t.Fatalf("invalid Workspace manifest startup: %q", got)
			}
			for _, dir := range []string{"access", "workspace"} {
				if _, err := os.Stat(filepath.Join(f.dir, dir)); !os.IsNotExist(err) {
					t.Fatalf("invalid Workspace config touched %s state: %v", dir, err)
				}
			}
			if name == "30-second TTL" {
				dir := filepath.Join(f.dir, "workspace")
				mustWork(t, os.Mkdir(dir, 0o700))
				store, err := workspacestorage.OpenSQLiteWithCreatePolicy(t.Context(), filepath.Join(dir, "workspace.sqlite"))
				mustWork(t, err)
				t.Cleanup(func() { mustWork(t, store.Close()) })
				mustWork(t, store.SetProvider(t.Context(), "cubesandbox"))
			}
		})
	}
}

type startupFailureManifest struct {
	role                                             config.Role
	dir, path, authority, accessAddress, roleAddress string
	listeners, section                               map[string]any
	clientTLS                                        *tls.Config
}

func newStartupFailureManifest(t *testing.T, role config.Role) startupFailureManifest {
	t.Helper()
	f := startupFailureManifest{role: role, dir: t.TempDir(), authority: configtest.TestAuthorityID}
	f.path = filepath.Join(f.dir, "manifest.json")
	ca, issuer := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	files := map[string][]byte{"ca.pem": []byte(configtest.BootstrapTestCertificatePEM(ca))}
	listener := func(serial int64, name string) map[string]string {
		leaf, key := configtest.BootstrapTestCertificate(t, serial, ca.Leaf, issuer, x509.ExtKeyUsageServerAuth)
		certFile, keyFile := name+".pem", name+"-key.pem"
		files[certFile] = []byte(configtest.BootstrapTestCertificatePEM(leaf))
		files[keyFile] = configtest.BootstrapTestKey(t, key)
		return map[string]string{"cert": certFile, "key_file": keyFile}
	}
	primary, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	defer func() { _ = primary.Close() }()
	secondary, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	defer func() { _ = secondary.Close() }()
	f.accessAddress, f.roleAddress = primary.Addr().String(), secondary.Addr().String()
	f.listeners = map[string]any{
		"grpc": f.accessAddress, "tls": listener(2, "access"),
		string(role): map[string]any{"grpc": f.roleAddress, "tls": listener(3, string(role))},
	}
	f.section = map[string]any{"database": map[string]string{"driver": "sqlite", "data_dir": string(role)}}
	if role == config.Gateway {
		f.section["upstream_ca"] = "ca.pem"
	} else {
		const origin = "https://127.0.0.1:1"
		f.section["create_limits"] = map[string]any{"approved_images": []string{"test:image"}, "max_ttl": "1m"}
		f.section["provider"] = map[string]string{"name": config.WorkspaceProviderName, "origin": origin, "ca": "ca.pem", "execd_ca": "ca.pem", "api_key_file": "provider.json"}
		files["provider.json"] = []byte(`{"origin":"` + origin + `","api_key":"synthetic-startup-key"}`)
	}
	configtest.WriteBootstrapFiles(t, f.dir, files)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	f.clientTLS = &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	return f
}

func (f startupFailureManifest) write(t *testing.T) {
	t.Helper()
	manifest := map[string]any{
		"version": 1, "roles": []config.Role{config.Access, f.role}, "listeners": f.listeners,
		"access":       map[string]any{"authority_id": f.authority, "database": map[string]string{"driver": "sqlite", "data_dir": "access"}},
		string(f.role): f.section,
	}
	data, err := json.Marshal(manifest)
	mustWork(t, err)
	mustWork(t, os.WriteFile(f.path, data, 0o600))
}

func startupPostgresDatabase(t *testing.T, dir string, role config.Role, dsn string) map[string]any {
	t.Helper()
	caPath := os.Getenv("AGENT_BOARD_TEST_POSTGRES_CA_FILE")
	if caPath == "" {
		t.Fatal("PostgreSQL fixture requires AGENT_BOARD_TEST_POSTGRES_CA_FILE for the installed manifest")
	}
	ca, err := os.ReadFile(caPath)
	mustWork(t, err)
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.User == nil {
		t.Fatal("invalid PostgreSQL fixture URL")
	}
	password, hasPassword := endpoint.User.Password()
	if !hasPassword || password == "" {
		t.Fatal("PostgreSQL fixture URL must include a password")
	}
	port := uint64(5432)
	if endpoint.Port() != "" {
		port, err = strconv.ParseUint(endpoint.Port(), 10, 16)
		mustWork(t, err)
	}
	target := map[string]any{"host": endpoint.Hostname(), "port": port, "user": endpoint.User.Username(), "database": strings.TrimPrefix(endpoint.Path, "/"), "tls_name": "127.0.0.1"}
	payload, err := json.Marshal(map[string]any{
		"version": 1, "destination": map[string]any{"driver": "postgres", "role": role, "target": target}, "password": password,
	})
	mustWork(t, err)
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{"postgres-ca.pem": ca, "postgres-password.json": payload})
	return map[string]any{
		"driver": "postgres", "server": map[string]any{"target": target, "ca": "postgres-ca.pem", "password_file": "postgres-password.json"},
	}
}
