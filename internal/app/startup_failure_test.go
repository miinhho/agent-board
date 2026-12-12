package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/apptest"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
)

func startupGatewayReady(t *testing.T, ctx context.Context) manifest.Ready {
	t.Helper()
	dir := t.TempDir()
	accessPath := filepath.Join(dir, "access", "access.sqlite")
	guard, err := sqlitestate.Hold(accessPath)
	mustWork(t, err)
	defer func() { mustWork(t, guard.Close()) }()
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
	return manifest.Ready{
		Deployment: config.Deployment{
			Roles: []config.Role{config.Access, config.Gateway}, Listen: "127.0.0.1:0", RPCTLS: listener(2),
			Databases: map[config.Role]config.Database{
				config.Access:  {SQLite: accessPath},
				config.Gateway: {SQLite: filepath.Join(dir, "gateway", "gateway.sqlite")},
			},
			GatewayRoutes: &config.GatewayRoutes{},
		},
		GatewayListener: config.ListenerReady{Address: "127.0.0.1:0", TLS: listener(3)},
		ManagedServices: config.ManagedServices{
			Access:  config.AccessReady{AuthorityID: authority},
			Gateway: &config.GatewayReady{Roots: roots},
		},
	}
}

func TestManifestClosesAcquiredResourcesAfterGraphConstruction(t *testing.T) {
	buildFailure := errors.New("last graph constructor failed")
	for name, want := range map[string]error{"constructor error": buildFailure, "startup canceled": context.Canceled} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ready := startupGatewayReady(t, ctx)
			started := false
			worker := &executionProcess{start: func(context.Context) error {
				started = true
				return nil
			}}
			cleanupFailure := errors.New("release witness")
			var acquired *gateway.Service
			closes := 0
			err := serveManifest(ctx, ready, nil, fx.Supply(worker), fx.Invoke(func(svc *gateway.Service, resources *buildResources) error {
				acquired = svc
				if _, err := svc.ListCapabilities(ctx, startupTestActor()); err != nil {
					return err
				}
				resources.own(func() error {
					closes++
					return cleanupFailure
				})
				if want == buildFailure {
					return buildFailure
				}
				cancel()
				return nil
			}))
			if !errors.Is(err, want) || !errors.Is(err, cleanupFailure) || !errors.Is(err, errManifestCleanup) || closes != 1 || started {
				t.Fatalf("startup = %v, resource closes = %d, workers started = %t", err, closes, started)
			}
			assertManifestResourcesReleased(t, ready, acquired)
		})
	}
}

func TestManifestJoinsServingBeforeReleasingResources(t *testing.T) {
	startFailure := errors.New("worker could not start")
	for mode, want := range map[string]error{
		"startup error": startFailure, "startup canceled": context.Canceled, "ordinary shutdown": nil,
	} {
		t.Run(mode, func(t *testing.T) {
			ctx, timeout := context.WithTimeout(t.Context(), 5*time.Second)
			defer timeout()
			life, cancel := context.WithCancel(ctx)
			defer cancel()
			ready := startupGatewayReady(t, ctx)
			path := ready.Databases[Gateway].SQLite
			health := &startupHealthCall{entered: make(chan struct{}), canceled: make(chan struct{}), release: make(chan struct{})}
			finishCall := sync.OnceFunc(func() { close(health.release) })
			defer finishCall()
			address := make(chan string, 1)
			starting := make(chan context.Context, 1)
			draining, released := make(chan struct{}), make(chan struct{})
			finishDrain := sync.OnceFunc(func() { close(released) })
			defer finishDrain()
			worker := &executionProcess{
				start: func(open context.Context) error {
					starting <- open
					if mode != "ordinary shutdown" {
						<-open.Done()
						if mode == "startup error" {
							return startFailure
						}
					}
					return nil
				},
				stop: func(stop context.Context) error {
					handlerExited := health.exited.Load()
					close(draining)
					<-released
					if !handlerExited {
						return errors.New("workers stopped before the Gateway handler exited")
					}
					return stop.Err()
				},
			}
			var acquired *gateway.Service
			closes := 0
			done := make(chan error, 1)
			go func() {
				done <- serveManifest(life, ready, nil, fx.Supply(worker), fx.Invoke(func(svc *gateway.Service, resources *buildResources, servers *manifestServers) {
					acquired = svc
					resources.own(func() error {
						closes++
						return assertWriterStillHeld(path)
					})
					socket := servers.sockets[manifestGatewayPublic]
					healthv1.RegisterHealthServer(socket.receiver.(*grpc.Server), health)
					address <- socket.listener.Addr().String()
				}))
			}()
			open := apptest.Await(t, ctx, starting)
			if mode == "ordinary shutdown" {
				// The startup context is released when the service accepts startup.
				apptest.Await(t, ctx, open.Done())
			}
			tlsConfig := &tls.Config{RootCAs: ready.Gateway.Roots, MinVersion: tls.VersionTLS12}
			conn, err := grpc.NewClient("passthrough:///"+apptest.Await(t, ctx, address), grpc.WithNoProxy(),
				grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, conn.Close()) })
			rpc := make(chan error, 1)
			go func() {
				_, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{}, grpc.WaitForReady(true))
				rpc <- err
			}()
			apptest.Await(t, ctx, health.entered)
			cancel()
			apptest.Await(t, ctx, health.canceled)
			_, err = acquired.ListCapabilities(ctx, startupTestActor())
			mustWork(t, err)
			mustWork(t, assertWriterStillHeld(path))
			finishCall()
			apptest.Await(t, ctx, draining)
			_, err = acquired.ListCapabilities(ctx, startupTestActor())
			mustWork(t, err)
			finishDrain()
			err = apptest.Await(t, ctx, done)
			if apptest.Await(t, ctx, rpc) == nil {
				t.Fatal("drained Gateway RPC reported success")
			}
			if !errors.Is(err, want) || errors.Is(err, errManifestCleanup) {
				t.Fatalf("startup/shutdown error = %v, want %v with no cleanup failure", err, want)
			}
			if closes != 1 {
				t.Fatalf("resource closed %d times", closes)
			}
			assertManifestResourcesReleased(t, ready, acquired)
		})
	}
}

type startupHealthCall struct {
	healthv1.UnimplementedHealthServer
	entered, canceled, release chan struct{}
	exited                     atomic.Bool
}

func (c *startupHealthCall) Check(ctx context.Context, _ *healthv1.HealthCheckRequest) (*healthv1.HealthCheckResponse, error) {
	defer c.exited.Store(true)
	close(c.entered)
	<-ctx.Done()
	close(c.canceled)
	<-c.release
	return nil, ctx.Err()
}

func assertWriterStillHeld(path string) error {
	if guard, err := sqlitestate.Hold(path); err == nil {
		return errors.Join(errors.New("SQLite writer ownership released before resources closed"), guard.Close())
	}
	return nil
}

func startupTestActor() identity.Actor {
	return identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}
}

func assertManifestResourcesReleased(t *testing.T, ready manifest.Ready, acquired *gateway.Service) {
	t.Helper()
	if acquired == nil {
		t.Fatal("Gateway store was not acquired")
	}
	if _, err := acquired.ListCapabilities(t.Context(), startupTestActor()); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("Gateway store remained usable after shutdown: %v", err)
	}
	for _, role := range ready.Roles {
		guard, err := sqlitestate.Hold(ready.Databases[role].SQLite)
		mustWork(t, err)
		mustWork(t, guard.Close())
	}
}
