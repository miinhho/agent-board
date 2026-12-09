package app

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type serviceSettings struct {
	DataDir             string                       `json:"data_dir"`
	Credentials         []credentialSettings         `json:"credentials"`
	Namespaces          map[string]namespaceSettings `json:"namespaces"`
	TLS                 tlsFiles                     `json:"tls"`
	WorkspaceDelegation string                       `json:"workspace_delegation_secret"`
	CommandDelegation   string                       `json:"command_delegation_secret"`
	Gateway             *gatewaySettings             `json:"gateway"`
	Workspace           *workspaceSettings           `json:"workspace"`
	Inbox               *inboxSettings               `json:"inbox"`
	Execution           *executionSettings           `json:"execution"`
}

type principalSettings struct {
	Kind      identity.Kind `json:"kind"`
	SubjectID string        `json:"subject_id"`
}

func (p principalSettings) principal() identity.Principal {
	return identity.Principal{Kind: p.Kind, SubjectID: p.SubjectID}
}

type credentialSettings struct {
	Token     string            `json:"token"`
	Principal principalSettings `json:"principal"`
}

type namespaceSettings struct {
	Members   []principalSettings `json:"members"`
	Operators []principalSettings `json:"operators,omitempty"`
}

type mcpRoute struct {
	Namespace       string `json:"namespace"`
	VirtualServerID string `json:"virtual_server_id"`
}

type a2aRoute struct {
	Namespace    string `json:"namespace"`
	CapabilityID string `json:"capability_id"`
}

type a2aCardSettings struct {
	Namespace         string            `json:"namespace"`
	Operator          principalSettings `json:"operator"`
	UpstreamID        string            `json:"upstream_id"`
	CardURL           string            `json:"card_url"`
	ApprovedEndpoints []string          `json:"approved_endpoints"`
	RequireStreaming  bool              `json:"require_streaming"`
	RequirePush       bool              `json:"require_push"`
}

type tlsFiles struct {
	Cert string `json:"cert"`
	Key  string `json:"key"`
}

type gatewaySettings struct {
	Database           *databaseSettings            `json:"database,omitempty"`
	HTTPListen         string                       `json:"http_listen"`
	MCP                map[string]mcpRoute          `json:"mcp_paths"`
	A2A                map[string]a2aRoute          `json:"a2a_paths"`
	A2ACards           []a2aCardSettings            `json:"a2a_cards"`
	A2APush            *a2ahttp.PushPolicy          `json:"a2a_push"`
	Commands           []remoteCommandSettings      `json:"commands"`
	CommandWorkloads   map[string]workload          `json:"command_workloads"`
	RegisteredRuntimes []registeredRuntimeSettings  `json:"registered_runtimes"`
	RuntimeCredentials map[string]toolruntime.Grant `json:"runtime_credentials"`
}

type workspaceSettings struct {
	Database          *databaseSettings          `json:"database,omitempty"`
	Provider          string                     `json:"provider"`
	URL               string                     `json:"url"`
	APIKey            string                     `json:"api_key"`
	AllowLoopbackHTTP bool                       `json:"allow_loopback_http"`
	DefaultImage      string                     `json:"default_image"`
	AllowedImages     []string                   `json:"allowed_images"`
	DefaultTTL        string                     `json:"default_ttl"`
	MaxTTL            string                     `json:"max_ttl"`
	Commands          []workspaceCommandSettings `json:"commands"`
}

type inboxSettings struct {
	Database      *databaseSettings `json:"database,omitempty"`
	LeaseDuration string            `json:"lease_duration"`
}

type executionSettings struct {
	Database         *databaseSettings              `json:"database,omitempty"`
	MaxConcurrent    int                            `json:"max_concurrent"`
	InboxAddress     string                         `json:"inbox_address"`
	WorkspaceAddress string                         `json:"workspace_address"`
	ControlAddress   string                         `json:"control_address"`
	Workloads        map[string]map[string]workload `json:"workloads"`
}

type workload struct {
	SubjectID string `json:"subject_id"`
	Token     string `json:"token"`
}

func (cfg *executionSettings) workloadFor(actor identity.Actor) (workload, bool) {
	worker, ok := cfg.Workloads[actor.Namespace][actor.SubjectID]
	return worker, ok
}

func (cfg *executionSettings) validateWorkloads(policy identity.Namespaces, split bool) error {
	for namespace, owners := range cfg.Workloads {
		used := make(map[string]bool, len(owners))
		for subject, worker := range owners {
			owner := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: subject}}
			if _, err := admittedWorker(policy, owner, worker); err != nil || used[worker.SubjectID] {
				return errors.New("Execution requires an admitted owner and a distinct admitted workload per owner in each namespace")
			}
			if split {
				if err := auth.ValidateBearerToken(worker.Token); err != nil {
					return fmt.Errorf("split Execution workload token: %w", err)
				}
			}
			used[worker.SubjectID] = true
		}
	}
	return nil
}

func (s serviceSettings) database(name string) string {
	return filepath.Join(s.DataDir, name+".sqlite")
}

func parseConfiguredDuration(value string, defaultValue time.Duration) (time.Duration, error) {
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, errors.New("expected a positive duration")
	}
	return parsed, nil
}

func loopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func configuredGRPC(tlsConfig *tls.Config, secured *auth.Credentials, policy identity.Namespaces, telemetryOptions ...grpc.ServerOption) *grpc.Server {
	options := append(telemetryOptions,
		grpc.ChainUnaryInterceptor(secured.Unary(), namespaceUnary(policy)),
		grpc.ChainStreamInterceptor(secured.Stream(), namespaceStream(policy)),
	)
	if tlsConfig != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	return grpc.NewServer(options...)
}

// dialService permits plaintext only with an explicit loopback address. A TLS
// target uses system trust and hostname validation, not a supplied bearer token.
func dialService(address string, options ...grpc.DialOption) (*grpc.ClientConn, error) {
	target, secure, err := peerTarget(address)
	if err != nil {
		return nil, err
	}
	var transport credentials.TransportCredentials = insecure.NewCredentials()
	if secure {
		transport = credentials.NewTLS(nil)
	}
	return grpc.NewClient(target, append(options, grpc.WithTransportCredentials(transport))...)
}
