package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func TestBootstrapDeploymentCheckAndStart(t *testing.T) {
	dir := t.TempDir()
	ca, signer := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, key := configtest.BootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	keyPath := filepath.Join(dir, "private", "key.pem")
	manifest := filepath.Join(dir, "deployment.json")
	document := func(address, authority string) []byte {
		// JSON's escaping for a native absolute Windows key path is significant.
		keyJSON, err := json.Marshal(keyPath)
		configtest.MustWork(t, err)
		return []byte(fmt.Sprintf(`{"version":1,"roles":["access"],"listeners":{"grpc":%q,"tls":{"cert":"public/server.pem","key_file":%s}},"access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"access"}}}`, address, keyJSON, authority))
	}
	bind, err := net.Listen("tcp4", "127.0.0.1:0")
	configtest.MustWork(t, err)
	address := bind.Addr().String()
	t.Cleanup(func() { _ = bind.Close() })
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{"deployment.json": document(address, configtest.TestAuthorityID), "public/server.pem": []byte(configtest.BootstrapTestCertificatePEM(leaf))})
	if check, start := app.CheckManifest(manifest, nil), app.StartManifest(t.Context(), manifest, nil); check != "preflight-input" || start != check {
		t.Fatalf("missing selected key: check=%q start=%q", check, start)
	}
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{keyPath: configtest.BootstrapTestKey(t, key)})
	if got := app.CheckManifest(manifest, nil); got != "" {
		t.Fatalf("offline check with occupied address: %s", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "access")); !os.IsNotExist(err) {
		t.Fatalf("check touched state: %v", err)
	}
	configtest.MustWork(t, bind.Close())
	store, token := openAccessFixture(t, t.Context(), dir)
	authority := store.AuthorityID()
	configtest.MustWork(t, store.Close())
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{"deployment.json": document(address, authority), "second.json": document("127.0.0.1:0", authority)})
	wrong := filepath.Join(dir, "wrong-authority.json")
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{"wrong-authority.json": document("127.0.0.1:0", configtest.TestAuthorityID)})
	if category := app.CheckManifest(wrong, nil); category != "" {
		t.Fatalf("offline check read state or rejected a well-formed pin: %s", category)
	}
	if category := app.StartManifest(t.Context(), wrong, nil); category != "authority-mismatch" {
		t.Fatalf("wrong Access authority: %s", category)
	}
	for range 2 {
		func() {
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			done := make(chan string, 1)
			go func() { done <- app.StartManifest(ctx, manifest, nil) }()
			defer func() {
				stop()
				if got := <-done; got != "" {
					t.Errorf("start: %s", got)
				}
			}()
			conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithDisableRetry(),
				grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12})))
			configtest.MustWork(t, err)
			defer func() { _ = conn.Close() }()
			authCtx := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, token), grpctransport.AuthorityIDHeader, authority)
			caller, err := accessv1.NewAccessServiceClient(conn).GetCaller(authCtx, &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
			configtest.MustWork(t, err)
			if caller.GetSubjectId() != "admin" {
				t.Fatal("administrator credential lost at restart")
			}
			second := filepath.Join(dir, "second.json")
			if got := app.CheckManifest(second, nil); got != "" {
				t.Fatalf("check attempted writer exclusion: %s", got)
			}
			if got := app.StartManifest(ctx, second, nil); got != "state-unavailable" {
				t.Fatalf("second writer: %q", got)
			}
		}()
	}
}
