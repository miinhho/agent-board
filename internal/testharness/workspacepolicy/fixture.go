// Package workspacepolicy explicitly composes the managed API for tests. The
// local authority substitute does not exercise production Access integration.
package workspacepolicy

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"github.com/miinhho/agent-board/internal/workspace/policyrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const Namespace = "west"
const OldImage = "policy:old"
const NewImage = "policy:new"

var operator = identity.Principal{Kind: identity.User, SubjectID: "operator"}

type Fixture struct {
	RootPEM                                  []byte
	OperatorToken, GuestToken, WorkloadToken string
	AuthorityUnavailable                     atomic.Bool
	path                                     string
	certificate                              tls.Certificate
	credentials                              *auth.Credentials
	provider                                 *httptest.Server
	providerKey                              string
	mu                                       sync.Mutex
	creates                                  []Creation
}

type Creation struct {
	ID, Image string
	TTL       time.Duration
	Expiry    time.Time
}

func New(path string) (*Fixture, error) {
	cert, pemRoot, err := serverCertificate()
	if err != nil {
		return nil, err
	}
	f := &Fixture{path: path, certificate: cert, RootPEM: pemRoot, providerKey: rand.Text() + rand.Text(),
		OperatorToken: rand.Text() + rand.Text(), GuestToken: rand.Text() + rand.Text(), WorkloadToken: rand.Text() + rand.Text()}
	f.credentials, err = auth.NewCredentials([]auth.Credential{
		{Token: f.OperatorToken, Principal: operator},
		{Token: f.GuestToken, Principal: identity.Principal{Kind: identity.User, SubjectID: "guest"}},
		{Token: f.WorkloadToken, Principal: identity.Principal{Kind: identity.Workload, SubjectID: operator.SubjectID}},
	})
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", f.create)
	mux.HandleFunc("GET /v1/sandboxes/{id}", f.get)
	f.provider = httptest.NewServer(mux)
	return f, nil
}

func (f *Fixture) Close() { f.provider.Close() }

func (f *Fixture) Creations() []Creation {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Creation(nil), f.creates...)
}

func (f *Fixture) create(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("OPEN-SANDBOX-API-KEY") != f.providerKey {
		http.Error(w, "invalid fixture provider credential", http.StatusUnauthorized)
		return
	}
	var data struct {
		Image    struct{ URI string }
		Timeout  int
		Metadata map[string]string
	}
	if err := json.NewDecoder(r.Body).Decode(&data); err != nil || data.Image.URI == "" || data.Timeout < 1 || data.Metadata["agent-board-workspace"] == "" {
		http.Error(w, "invalid fixture provider request", http.StatusBadRequest)
		return
	}
	ttl := time.Duration(data.Timeout) * time.Second
	entry := Creation{ID: "provider-" + data.Metadata["agent-board-workspace"], Image: data.Image.URI, TTL: ttl, Expiry: time.Now().UTC().Add(ttl)}
	f.mu.Lock()
	f.creates = append(f.creates, entry)
	f.mu.Unlock()
	writeSandbox(w, http.StatusCreated, entry)
}

func (f *Fixture) get(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	for _, entry := range f.creates {
		if entry.ID == r.PathValue("id") {
			f.mu.Unlock()
			writeSandbox(w, http.StatusOK, entry)
			return
		}
	}
	f.mu.Unlock()
	http.NotFound(w, r)
}

func writeSandbox(w http.ResponseWriter, code int, entry Creation) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"id": entry.ID, "status": map[string]string{"state": "Running"}, "expiresAt": entry.Expiry})
}

type Server struct {
	Address string
	server  *grpc.Server
	store   *workspace.PolicySQLiteStore
	service *workspace.PolicyService
}

func (s *Server) Close() error {
	s.server.Stop()
	s.service.StopObservers()
	return s.store.Close()
}

func (f *Fixture) Listen(ctx context.Context) (_ *Server, err error) {
	provider, err := opensandbox.New(opensandbox.Config{URL: f.provider.URL, APIKey: f.providerKey, AllowLoopbackHTTP: true})
	if err != nil {
		return nil, err
	}
	store, err := workspace.OpenSQLiteWithCreatePolicy(ctx, f.path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, store.Close())
		}
	}()
	if err := store.SetProvider(ctx, "opensandbox"); err != nil {
		return nil, err
	}
	svc, err := workspace.NewPolicyService(store, provider, workspace.CreatePolicyLimits{
		ApprovedImages: []string{OldImage, NewImage}, MaxTTL: 5 * time.Minute, ApprovedCommandMaxTTL: 5 * time.Minute,
	}, func(ctx context.Context, actor identity.Actor) (bool, error) {
		if f.AuthorityUnavailable.Load() {
			return false, status.Error(codes.Unavailable, "fixture authority unavailable")
		}
		caller, ok := auth.Principal(ctx)
		return ok && caller == operator && actor.Principal == caller && actor.Namespace == Namespace, nil
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			svc.StopObservers()
		}
	}()
	rpc, err := policyrpc.New(svc, subject)
	if err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{f.certificate},
	})), grpc.UnaryInterceptor(f.credentials.Unary()))
	wire.RegisterWorkspaceCreatePolicyServiceServer(server, rpc)
	wire.RegisterWorkspaceServiceServer(server, &workspaceFixture{service: svc.Service})
	go func() { _ = server.Serve(listener) }()
	return &Server{Address: listener.Addr().String(), server: server, store: store, service: svc}, nil
}

func subject(ctx context.Context) (identity.Principal, error) {
	actor, ok := auth.Principal(ctx)
	if !ok {
		return identity.Principal{}, status.Error(codes.Unauthenticated, "missing verified identity")
	}
	return actor, nil
}

type workspaceFixture struct {
	wire.UnimplementedWorkspaceServiceServer
	service *workspace.Service
}

func (s *workspaceFixture) CreateWorkspace(ctx context.Context, req *wire.CreateWorkspaceRequest) (*wire.CreateWorkspaceResponse, error) {
	actor, err := subject(ctx)
	if err != nil {
		return nil, err
	}
	space, err := s.service.Create(ctx, identity.Actor{Namespace: req.GetNamespace(), Principal: actor}, workspace.CreateRequest{
		OperationID: req.GetOperationId(), Image: req.GetImage(), TTL: req.GetTtl().AsDuration(),
	})
	if errors.Is(err, workspace.ErrCreatePolicyUnavailable) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if errors.Is(err, workspace.ErrInvalidArgument) {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err != nil {
		return nil, err
	}
	return &wire.CreateWorkspaceResponse{Workspace: &wire.Workspace{Id: space.ID, Image: space.Image, State: space.State, ExpiresAt: timestamppb.New(space.ExpiresAt)}}, nil
}

func (s *workspaceFixture) ListWorkspaces(ctx context.Context, req *wire.ListWorkspacesRequest) (*wire.ListWorkspacesResponse, error) {
	actor, err := subject(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := s.service.List(ctx, identity.Actor{Namespace: req.GetNamespace(), Principal: actor}, req.GetAfterWorkspaceId(), int(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	reply := &wire.ListWorkspacesResponse{NextAfterWorkspaceId: next, Workspaces: make([]*wire.WorkspaceSummary, len(items))}
	for i, item := range items {
		reply.Workspaces[i] = &wire.WorkspaceSummary{Id: item.ID, Image: item.Image, RecordedExpiresAt: timestamppb.New(item.RecordedExpiresAt)}
	}
	return reply, nil
}

func serverCertificate() (tls.Certificate, []byte, error) {
	issuerKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	now := time.Now()
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		Subject:               pkix.Name{CommonName: "Workspace policy fixture CA"},
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, root, root, &issuerKey.PublicKey, issuerKey)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), NotBefore: root.NotBefore, NotAfter: root.NotAfter,
		Subject:  pkix.Name{CommonName: "Workspace policy fixture"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		DNSNames:    []string{"localhost"},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, &key.PublicKey, issuerKey)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	return tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: key}, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}), nil
}
