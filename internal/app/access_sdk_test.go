package app

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
)

func TestPackagedTypeScriptAccess(t *testing.T) {
	node, consumer := os.Getenv("AGENT_BOARD_ACCESS_SDK_NODE"), os.Getenv("AGENT_BOARD_ACCESS_SDK_CONSUMER")
	if node == "" && consumer == "" {
		t.Skip("run with npm run test:access")
	}
	if node == "" || consumer == "" {
		t.Fatal("installed SDK fixture requires both executable and consumer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	ca, caKey := writeTestTLSIssuer(t, dir, "access-sdk")
	writeSplitTLSLeaf(t, dir, "access-sdk", "localhost", ca, caKey)
	certPath := filepath.Join(dir, "access-sdk-leaf.pem")
	keyPath := filepath.Join(dir, "access-sdk-key.pem")
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	mustWork(t, err)

	store, err := accessstorage.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	principal := identity.Principal{Kind: identity.User, SubjectID: "access-sdk-admin"}
	bearer := access.GenerateBearer()
	intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "sdk-fixture", Principal: principal, CredentialID: "sdk-fixture-admin"}
	stage := access.BootstrapStageReceipt{Intent: intent, BearerDigest: sha256.Sum256([]byte(bearer))}
	out, err := store.Bootstrap(ctx, intent, stage, bearer)
	mustWork(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("fixture rejected the staged credential")
	}
	receiver, err := grpctransport.NewAccessServer(store, &tls.Config{Certificates: []tls.Certificate{cert}})
	mustWork(t, err)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	served := make(chan error, 1)
	go func() { served <- receiver.Serve(listener) }()
	t.Cleanup(func() {
		receiver.Stop()
		mustWork(t, <-served)
	})

	// The same credential and principal deliberately work at the legacy domain
	// endpoint, which has no authority identity or Access management privilege.
	member := identity.Actor{Namespace: "legacy", Principal: principal}
	legacyConfig := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Inbox: &inboxSettings{}, TLS: tlsFiles{Cert: certPath, Key: keyPath},
	}, []fixtureCredential{{Token: bearer, Principal: member}})
	legacy := startRole(t, Inbox, legacyConfig)

	cmd := exec.CommandContext(ctx, node, consumer)
	cmd.Env = append(os.Environ(),
		"AB_ACCESS_ADDRESS="+net.JoinHostPort("localhost", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)),
		"AB_LEGACY_ADDRESS="+net.JoinHostPort("localhost", strconv.Itoa(legacy.listener.Addr().(*net.TCPAddr).Port)),
		"AB_ACCESS_CA="+filepath.Join(dir, "access-sdk-ca.pem"),
		"AB_ACCESS_TOKEN="+bearer,
		"AB_ACCESS_AUTHORITY="+store.AuthorityID(),
		"AB_ACCESS_SUBJECT="+principal.SubjectID,
	)
	if output, err := cmd.CombinedOutput(); err != nil {
		redact := strings.NewReplacer(bearer, "[redacted]", store.AuthorityID(), "[redacted]")
		t.Fatalf("installed Access SDK consumer: %v\n%s", err, redact.Replace(string(output)))
	}
}
