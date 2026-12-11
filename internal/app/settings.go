package app

import (
	"crypto/tls"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func configuredGRPC(tlsConfig *tls.Config, secured *auth.Credentials, policy identity.Namespaces, telemetryOptions ...grpc.ServerOption) *grpc.Server {
	unary, stream := grpctransport.ConfiguredNamespace(policy)
	return roleGRPC(tlsConfig, append(telemetryOptions,
		grpc.ChainUnaryInterceptor(secured.Unary(), unary),
		grpc.ChainStreamInterceptor(secured.Stream(), stream),
	)...)
}

func roleGRPC(tlsConfig *tls.Config, options ...grpc.ServerOption) *grpc.Server {
	if tlsConfig != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	return grpc.NewServer(options...)
}

// dialService permits plaintext only with an explicit loopback address. A TLS
// target uses system trust and hostname validation, not a supplied bearer token.
func dialService(address string, options ...grpc.DialOption) (*grpc.ClientConn, error) {
	target, secure, err := config.PeerTarget(address)
	if err != nil {
		return nil, err
	}
	transport := insecure.NewCredentials()
	if secure {
		transport = credentials.NewTLS(nil)
	}
	return grpc.NewClient(target, append(options, grpc.WithNoProxy(), grpc.WithTransportCredentials(transport))...)
}
