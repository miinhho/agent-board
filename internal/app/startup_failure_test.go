package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
)

func TestGraphFailureClosesAcquiredGatewayStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	dir := t.TempDir()
	accessPath := filepath.Join(dir, "access.sqlite")
	store, err := accessstorage.OpenSQLite(ctx, accessPath)
	mustWork(t, err)
	defer func() { _ = store.Close() }()
	authority := store.AuthorityID()
	enrolled, err := store.Bootstrap(ctx, access.BootstrapIntent{
		AuthorityID: authority, RequestID: "bootstrap", CredentialID: "bootstrap",
		Principal: identity.Principal{Kind: identity.User, SubjectID: "admin"},
	}, access.GenerateBearer())
	mustWork(t, err)
	if enrolled.State != access.BootstrapCommitted {
		t.Fatalf("fixture enrollment: %v", enrolled.State)
	}
	mustWork(t, store.Close())

	ca, issuer := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	listener := func(serial int64) *tls.Config {
		leaf, _ := configtest.BootstrapTestCertificate(t, serial, ca.Leaf, issuer, x509.ExtKeyUsageServerAuth)
		return &tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12}
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	ready := manifest.Ready{
		Deployment: config.Deployment{
			Roles: []config.Role{config.Access, config.Gateway}, Listen: "127.0.0.1:0", RPCTLS: listener(2),
			Databases: map[config.Role]config.Database{
				config.Access:  {SQLite: accessPath},
				config.Gateway: {SQLite: filepath.Join(dir, "gateway.sqlite")},
			},
			GatewayRoutes: &config.GatewayRoutes{},
		},
		GatewayListener: config.ListenerReady{Address: "127.0.0.1:0", TLS: listener(3)},
		ManagedServices: config.ManagedServices{
			Access:  config.AccessReady{AuthorityID: authority},
			Gateway: &config.GatewayReady{Roots: roots},
		},
	}
	sockets := manifestSocketPlan(ready)
	defer sockets.close()
	mustWork(t, sockets.reserve(ctx))
	graph := assembly{plan: ready.Deployment, managed: &ready.ManagedServices, sockets: &sockets, open: ctx}
	actor := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}
	var acquired *gateway.Service
	failure := errors.New("later graph initialization failed")
	application := fx.New(graph.installedOptions(ready.Telemetry, make(chan error, 1)), fx.Invoke(func(svc *gateway.Service) error {
		if _, err := svc.ListCapabilities(ctx, actor); err != nil {
			return err
		}
		acquired = svc
		return failure
	}))
	if err := application.Start(ctx); !errors.Is(err, failure) || acquired == nil {
		t.Fatalf("expected graph failure after opening Gateway store, got %v", err)
	}
	if _, err := acquired.ListCapabilities(t.Context(), actor); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("Gateway store remained usable after graph failure: %v", err)
	}
}
