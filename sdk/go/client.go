// Package agentboard exposes the four Agent Board services through one configuration.
package agentboard

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TLS uses the system roots when RootCAPEM is empty and verifies the target's name
// unless ServerName is set. Insecure sends credentials in plaintext; use it
// only with a trusted local endpoint.
type TLS struct {
	RootCAPEM  []byte
	ServerName string
	Insecure   bool
}

// Endpoint supplies defaults for each service. A zero Timeout adds no deadline.
// An unused service may be left without a target or credential.
type Endpoint struct {
	Target string
	Token  string
	TLS
	Timeout time.Duration
}

// EndpointOverride inherits defaults for empty Target and Token and for nil
// TLS and Timeout. A non-nil TLS replaces the default transport policy.
type EndpointOverride struct {
	Target  string
	Token   string
	TLS     *TLS
	Timeout *time.Duration
}

type Config struct {
	// Namespace is required and applies to all resource requests.
	Namespace                             string
	Endpoint                              Endpoint
	Gateway, Inbox, Workspaces, Execution EndpointOverride
}

// AgentBoard owns the transports used by its service facets. Do not copy it.
type AgentBoard struct {
	Gateway    *Gateway
	Inbox      *Inbox
	Workspaces *Workspaces
	Execution  *Execution
	pool       channelPool
}

// New configures the services without connecting to any of them.
func New(config Config) (*AgentBoard, error) {
	if config.Namespace == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace is required")
	}
	defaults := config.Endpoint
	defaultTLS, err := parseTLS(defaults.TLS)
	if err != nil {
		return nil, err
	}
	app := &AgentBoard{Gateway: &Gateway{}, Inbox: &Inbox{}, Workspaces: &Workspaces{}, Execution: &Execution{}}
	for _, service := range []struct {
		role   *role
		config EndpointOverride
	}{
		{&app.Gateway.role, config.Gateway}, {&app.Inbox.role, config.Inbox},
		{&app.Workspaces.role, config.Workspaces}, {&app.Execution.role, config.Execution},
	} {
		override := service.config
		e := endpoint{Target: defaults.Target, Token: defaults.Token, Timeout: defaults.Timeout, tlsPolicy: defaultTLS}
		if override.Target != "" {
			e.Target = override.Target
		}
		if override.Token != "" {
			e.Token = override.Token
		}
		if override.TLS != nil {
			e.tlsPolicy, err = parseTLS(*override.TLS)
			if err != nil {
				return nil, err
			}
		}
		if override.Timeout != nil {
			e.Timeout = *override.Timeout
		}
		if e.Timeout < 0 {
			return nil, status.Error(codes.InvalidArgument, "negative service timeout")
		}
		*service.role = role{pool: &app.pool, endpoint: e, namespace: config.Namespace}
	}
	app.Gateway.initFacets()
	app.Execution.Tasks = Tasks{&app.Execution.role}
	app.Execution.Runs = Runs{&app.Execution.role}
	return app, nil
}

// Close is idempotent. It releases local transports but does not settle Inbox
// deliveries, delete Workspaces, or cancel remote Runs.
func (app *AgentBoard) Close() error {
	p := &app.pool
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	channels := p.channels
	p.channels = nil
	p.mu.Unlock()
	var err error
	for _, channel := range channels {
		err = errors.Join(err, channel.conn.Close())
	}
	return err
}

type role struct {
	pool      *channelPool
	endpoint  endpoint
	namespace string
}

type endpoint struct {
	Target, Token string
	Timeout       time.Duration
	tlsPolicy
}

type tlsPolicy struct {
	ServerName string
	Insecure   bool
	roots      *x509.CertPool
}

func parseTLS(config TLS) (tlsPolicy, error) {
	if config.Insecure {
		return tlsPolicy{Insecure: true}, nil
	}
	policy := tlsPolicy{ServerName: config.ServerName}
	if len(config.RootCAPEM) != 0 {
		policy.roots = x509.NewCertPool()
		if !policy.roots.AppendCertsFromPEM(config.RootCAPEM) {
			return tlsPolicy{}, status.Error(codes.InvalidArgument, "service CA PEM contains no certificates")
		}
	}
	return policy, nil
}

func (p tlsPolicy) equal(other tlsPolicy) bool {
	return p.Insecure == other.Insecure && p.ServerName == other.ServerName &&
		(p.roots == other.roots || p.roots.Equal(other.roots))
}

func (r role) scope(ctx context.Context) (context.Context, context.CancelFunc) {
	if r.endpoint.Timeout > 0 {
		return context.WithTimeout(ctx, r.endpoint.Timeout)
	}
	return context.WithCancel(ctx)
}

type channelPool struct {
	mu       sync.Mutex
	closed   bool
	channels []channel
}

type channel struct {
	endpoint endpoint
	conn     *grpc.ClientConn
}

func (r role) connection(ctx context.Context) (*grpc.ClientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	p, e := r.pool, r.endpoint
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, status.Error(codes.FailedPrecondition, "Agent Board is closed")
	}
	if e.Target == "" || e.Token == "" {
		return nil, status.Error(codes.InvalidArgument, "service target and token are required")
	}
	for _, ch := range p.channels {
		existing := ch.endpoint
		if existing.Target == e.Target && existing.Token == e.Token && existing.equal(e.tlsPolicy) {
			return ch.conn, nil
		}
	}
	var transport credentials.TransportCredentials
	if e.Insecure {
		transport = insecure.NewCredentials()
	} else {
		transport = credentials.NewTLS(&tls.Config{RootCAs: e.roots, ServerName: e.ServerName, MinVersion: tls.VersionTLS12})
	}
	conn, err := grpc.NewClient(e.Target, grpc.WithTransportCredentials(transport), grpc.WithPerRPCCredentials(bearer{
		headers: map[string]string{"authorization": "Bearer " + e.Token}, secure: !e.Insecure,
	}))
	if err != nil {
		return nil, err
	}
	p.channels = append(p.channels, channel{e, conn})
	return conn, nil
}

type bearer struct {
	headers map[string]string
	secure  bool
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return b.headers, nil
}
func (b bearer) RequireTransportSecurity() bool { return b.secure }

func unary[C, Q, R any](ctx context.Context, r role, makeClient func(grpc.ClientConnInterface) C,
	method func(C, context.Context, *Q, ...grpc.CallOption) (*R, error), request *Q) (*R, error) {
	ctx, cancel := r.scope(ctx)
	defer cancel()
	conn, err := r.connection(ctx)
	if err != nil {
		return nil, err
	}
	return method(makeClient(conn), ctx, request)
}
