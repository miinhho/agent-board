package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type serviceSettings struct {
	DataDir             string             `json:"data_dir"`
	Credentials         []auth.Credential  `json:"credentials"`
	TLS                 tlsFiles           `json:"tls"`
	WorkspaceDelegation string             `json:"workspace_delegation_secret"`
	CommandDelegation   string             `json:"command_delegation_secret"`
	Gateway             *gatewaySettings   `json:"gateway"`
	Workspace           *workspaceSettings `json:"workspace"`
	Inbox               *inboxSettings     `json:"inbox"`
	Execution           *executionSettings `json:"execution"`
}

type tlsFiles struct {
	Cert string `json:"cert"`
	Key  string `json:"key"`
}

type gatewaySettings struct {
	Database           *databaseSettings            `json:"database,omitempty"`
	Operators          []identity.Principal         `json:"operators"`
	HTTPListen         string                       `json:"http_listen"`
	MCP                map[string]string            `json:"mcp_paths"`
	A2A                map[string]string            `json:"a2a_paths"`
	A2ACards           []gateway.CardRegistration   `json:"a2a_cards"`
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

func (cfg *executionSettings) workloadFor(actor identity.Principal) (workload, bool) {
	worker, ok := cfg.Workloads[actor.TenantID][actor.SubjectID]
	return worker, ok
}

func (cfg *executionSettings) validateWorkloads(split bool) error {
	for tenant, owners := range cfg.Workloads {
		used := make(map[string]bool, len(owners))
		for owner, worker := range owners {
			if tenant == "" || owner == "" || worker.SubjectID == "" || used[worker.SubjectID] {
				return errors.New("each Execution user needs a distinct workload subject within its tenant")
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

func readSettings(path string) (serviceSettings, error) {
	var config serviceSettings
	file, err := os.Open(path)
	if err != nil {
		return config, err
	}
	defer func() { _ = file.Close() }()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return config, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return config, errors.New("configuration must contain exactly one JSON object")
	}
	return config, nil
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
		return 0, fmt.Errorf("expected a positive duration, got %q", value)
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

func configuredGRPC(address string, files tlsFiles, secured *auth.Credentials, telemetryOptions ...grpc.ServerOption) (*grpc.Server, error) {
	options := append(telemetryOptions, grpc.UnaryInterceptor(secured.Unary()), grpc.StreamInterceptor(secured.Stream()))
	if files.Cert != "" || files.Key != "" {
		creds, err := credentials.NewServerTLSFromFile(files.Cert, files.Key)
		if err != nil {
			return nil, err
		}
		options = append(options, grpc.Creds(creds))
	} else if !loopback(address) {
		return nil, errors.New("gRPC requires TLS on a non-loopback listener")
	}
	return grpc.NewServer(options...), nil
}

// dialService permits plaintext only with an explicit loopback address. A TLS
// target uses system trust and hostname validation, not a supplied bearer token.
func dialService(address string, options ...grpc.DialOption) (*grpc.ClientConn, error) {
	if loopback(address) {
		return grpc.NewClient(address, append(options, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	}
	if target, ok := strings.CutPrefix(address, "tls://"); ok && target != "" {
		if _, port, err := net.SplitHostPort(target); err != nil || port == "" {
			return nil, errors.New("TLS service address must use tls://host:port")
		}
		return grpc.NewClient(target, append(options, grpc.WithTransportCredentials(credentials.NewTLS(nil)))...)
	}
	return nil, errors.New("service address requires loopback host:port or tls://host:port")
}
