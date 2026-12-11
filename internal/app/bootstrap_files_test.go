package app

import (
	"bytes"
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
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestBootstrapDeploymentCheckAndStart(t *testing.T) {
	dir := t.TempDir()
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, key := bootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	keyPath := filepath.Join(dir, "private", "key.pem")
	manifest := filepath.Join(dir, "deployment.json")
	document := func(address, authority string) []byte {
		// JSON's escaping for a native absolute Windows key path is significant.
		keyJSON, err := json.Marshal(keyPath)
		mustWork(t, err)
		return []byte(fmt.Sprintf(`{"version":1,"roles":["access"],"listeners":{"grpc":%q,"tls":{"cert":"public/server.pem","key_file":%s}},"access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"access"}}}`, address, keyJSON, authority))
	}
	bind, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	address := bind.Addr().String()
	t.Cleanup(func() { _ = bind.Close() })
	writeBootstrapFiles(t, dir, map[string][]byte{"deployment.json": document(address, testAuthorityID), "public/server.pem": []byte(bootstrapTestCertificatePEM(leaf))})
	if check, start := CheckManifest(manifest), StartManifest(t.Context(), manifest); check != "preflight-input" || start != check {
		t.Fatalf("missing selected key: check=%q start=%q", check, start)
	}
	writeBootstrapFiles(t, dir, map[string][]byte{keyPath: bootstrapTestKey(t, key)})
	if got := CheckManifest(manifest); got != "" {
		t.Fatalf("offline check with occupied address: %s", got)
	}
	if got := TransferAccess(t.Context(), filepath.Join(dir, "no-source.sqlite"), manifest); got != "access-server-database-required" {
		t.Fatalf("transfer accepted a SQLite target: %s", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "access")); !os.IsNotExist(err) {
		t.Fatalf("check touched state: %v", err)
	}
	mustWork(t, bind.Close())
	db := bootstrapStatePath(t, dir, "access")
	store, err := accessstorage.OpenSQLite(t.Context(), db)
	mustWork(t, err)
	authority := store.AuthorityID()
	token := bootstrapInboxAuthority(t, store)
	mustWork(t, store.Close())
	writeBootstrapFiles(t, dir, map[string][]byte{"deployment.json": document(address, authority), "second.json": document("127.0.0.1:0", authority)})
	for range 2 {
		func() {
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			done := make(chan string, 1)
			go func() { done <- StartManifest(ctx, manifest) }()
			defer func() {
				stop()
				if got := <-done; got != "" {
					t.Errorf("start: %s", got)
				}
			}()
			conn, err := dialInstalledPeer(address, &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12})
			mustWork(t, err)
			defer func() { _ = conn.Close() }()
			authCtx := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, token), grpctransport.AuthorityIDHeader, authority)
			caller, err := accessv1.NewAccessServiceClient(conn).GetCaller(authCtx, &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
			mustWork(t, err)
			if caller.GetSubjectId() != "admin" {
				t.Fatal("administrator credential lost at restart")
			}
			second := filepath.Join(dir, "second.json")
			if got := CheckManifest(second); got != "" {
				t.Fatalf("check attempted writer exclusion: %s", got)
			}
			if got := StartManifest(ctx, second); got != "state-unavailable" {
				t.Fatalf("second writer: %q", got)
			}
		}()
	}
}

func TestBootstrapTrackedGrantFileBindsPurposeAndAuthority(t *testing.T) {
	dir := t.TempDir()
	g := bootstrapGrants{Run: "run.json", Stop: "stop.json"}
	if !g.plan(dir) {
		t.Fatal("invalid fixture")
	}
	payload := func(purpose, authority string, b byte) []byte {
		raw, err := json.Marshal(bootstrapGrantKey{AuthorityID: authority, Purpose: purpose, Key: bytes.Repeat([]byte{b}, 32)})
		mustWork(t, err)
		return raw
	}
	run, stop := payload("run", testAuthorityID, 1), payload("stop", testAuthorityID, 2)
	for _, tc := range []struct {
		name      string
		run, stop []byte
		want      bool
	}{
		{"matching", run, stop, true}, {"swapped files", stop, run, false}, {"different authority", payload("run", "different", 1), stop, false}, {"identical key material", run, payload("stop", testAuthorityID, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeBootstrapFiles(t, dir, map[string][]byte{g.Run: tc.run, g.Stop: tc.stop})
			_, err := g.preflight(testAuthorityID)
			if (err == nil) != tc.want {
				t.Fatalf("grant file binding: %v", err)
			}
		})
	}
}
