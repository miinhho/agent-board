package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

type ServiceSettings struct {
	DataDir             string                       `json:"data_dir"`
	Credentials         []CredentialSettings         `json:"credentials"`
	Namespaces          map[string]NamespaceSettings `json:"namespaces"`
	TLS                 TLSFiles                     `json:"tls"`
	WorkspaceDelegation string                       `json:"workspace_delegation_secret"`
	CommandDelegation   string                       `json:"command_delegation_secret"`
	Gateway             *GatewaySettings             `json:"gateway"`
	Workspace           *WorkspaceSettings           `json:"workspace"`
	Inbox               *InboxSettings               `json:"inbox"`
	Execution           *ExecutionSettings           `json:"execution"`
}

type PrincipalSettings struct {
	Kind      identity.Kind `json:"kind"`
	SubjectID string        `json:"subject_id"`
}

func (p PrincipalSettings) principal() identity.Principal {
	return identity.Principal{Kind: p.Kind, SubjectID: p.SubjectID}
}

type CredentialSettings struct {
	Token     string            `json:"token"`
	Principal PrincipalSettings `json:"principal"`
}

type NamespaceSettings struct {
	Members   []PrincipalSettings `json:"members"`
	Operators []PrincipalSettings `json:"operators,omitempty"`
}

type MCPRoute struct {
	Namespace       string `json:"namespace"`
	VirtualServerID string `json:"virtual_server_id"`
}

type A2ARoute struct {
	Namespace    string `json:"namespace"`
	CapabilityID string `json:"capability_id"`
}

type TLSFiles struct {
	Cert string `json:"cert"`
	Key  string `json:"key"`
}

type GatewaySettings struct {
	Database           *DatabaseSettings            `json:"database,omitempty"`
	HTTPListen         string                       `json:"http_listen"`
	MCP                map[string]MCPRoute          `json:"mcp_paths"`
	A2A                map[string]A2ARoute          `json:"a2a_paths"`
	A2ACardTargets     gateway.CardTargets          `json:"a2a_card_targets"`
	A2AOperator        *A2AOperatorSettings         `json:"a2a_operator,omitempty"`
	A2APush            *a2ahttp.PushPolicy          `json:"a2a_push"`
	Commands           []RemoteCommandSettings      `json:"commands"`
	CommandWorkloads   map[string]Workload          `json:"command_workloads"`
	RegisteredRuntimes []RegisteredRuntimeSettings  `json:"registered_runtimes"`
	RuntimeCredentials map[string]toolruntime.Grant `json:"runtime_credentials"`
}

// GatewayRoutes holds the listener and policies selected for Gateway wiring.
type GatewayRoutes struct {
	HTTPListen       string
	MCP              map[string]MCPRoute
	A2A              map[string]A2ARoute
	A2ACardTargets   gateway.CardTargets
	A2AOperator      *A2AOperatorSettings
	A2APush          *a2ahttp.PushPolicy
	CommandWorkloads map[string]Workload
}

func (s *GatewaySettings) routes() *GatewayRoutes {
	return &GatewayRoutes{
		HTTPListen: s.HTTPListen, MCP: s.MCP, A2A: s.A2A, A2ACardTargets: s.A2ACardTargets,
		A2AOperator: s.A2AOperator, A2APush: s.A2APush, CommandWorkloads: s.CommandWorkloads,
	}
}

type WorkspaceSettings struct {
	Database          *DatabaseSettings          `json:"database,omitempty"`
	Provider          string                     `json:"provider"`
	URL               string                     `json:"url"`
	APIKey            string                     `json:"api_key"`
	AllowLoopbackHTTP bool                       `json:"allow_loopback_http"`
	DefaultImage      string                     `json:"default_image"`
	AllowedImages     []string                   `json:"allowed_images"`
	DefaultTTL        string                     `json:"default_ttl"`
	MaxTTL            string                     `json:"max_ttl"`
	Commands          []WorkspaceCommandSettings `json:"commands"`
}

type InboxSettings struct {
	Database      *DatabaseSettings `json:"database,omitempty"`
	LeaseDuration string            `json:"lease_duration"`
}

type ExecutionSettings struct {
	Database         *DatabaseSettings              `json:"database,omitempty"`
	MaxConcurrent    int                            `json:"max_concurrent"`
	InboxAddress     string                         `json:"inbox_address"`
	WorkspaceAddress string                         `json:"workspace_address"`
	ControlAddress   string                         `json:"control_address"`
	Workloads        map[string]map[string]Workload `json:"workloads"`
}

type Workload struct {
	SubjectID string `json:"subject_id"`
	Token     string `json:"token"`
}

// ExecutionPlan holds the runtime settings for a configured Execution role.
type ExecutionPlan struct {
	MaxConcurrent    int
	InboxAddress     string
	WorkspaceAddress string
	ControlAddress   string
	workloads        map[string]map[string]Workload
}

func (cfg *ExecutionPlan) WorkloadFor(actor identity.Actor) (Workload, bool) {
	worker, ok := cfg.workloads[actor.Namespace][actor.SubjectID]
	return worker, ok
}

func (cfg *ExecutionSettings) validateWorkloads(policy identity.Namespaces, split bool) error {
	for namespace, owners := range cfg.Workloads {
		used := make(map[string]bool, len(owners))
		for subject, worker := range owners {
			owner := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: subject}}
			if _, err := policy.AdmitWorkload(owner, worker.SubjectID); err != nil || used[worker.SubjectID] {
				return errors.New("execution requires an admitted owner and a distinct admitted workload per owner in each namespace")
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

func (s ServiceSettings) DatabasePath(name string) string {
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

type DatabaseSettings struct {
	Driver string `json:"driver"`
	DSN    string `json:"dsn,omitempty"`
}

// Resolve only selected roles without touching database files.
func (s ServiceSettings) storage(role Role, input *DatabaseSettings) (Database, error) {
	driver, dsn := "sqlite", ""
	if input != nil {
		driver, dsn = input.Driver, input.DSN
	}
	var path string
	if s.DataDir != "" {
		path = s.DatabasePath(string(role))
	}
	target, err := ConfiguredDatabase(driver, dsn, path)
	if err != nil {
		return Database{}, fmt.Errorf("%s.database: %w", role, err)
	}
	return target, nil
}

const WorkspaceProviderName = "opensandbox"

func (cfg *WorkspaceSettings) providerConfig() (opensandbox.Config, error) {
	if cfg.Provider != "" && cfg.Provider != WorkspaceProviderName {
		return opensandbox.Config{}, fmt.Errorf("%w: unsupported workspace provider; use opensandbox", workspace.ErrInvalidArgument)
	}
	provider := opensandbox.Config{URL: cfg.URL, APIKey: cfg.APIKey, AllowLoopbackHTTP: cfg.AllowLoopbackHTTP}
	return provider, provider.Validate()
}

type A2AOperatorSettings struct {
	IndexPath string                        `json:"index_path"`
	Fixtures  map[string]A2AFixtureSettings `json:"fixtures,omitempty"`
}

type A2AFixtureSettings struct {
	UpstreamID string `json:"upstream_id"`
	Endpoint   string `json:"endpoint"`
}

func (cfg GatewayRoutes) validateA2AOperator(occupied map[string]struct{}) error {
	policy := cfg.A2AOperator
	if policy == nil {
		return nil
	}
	if _, collision := occupied[policy.IndexPath]; collision || !a2ahttp.ExactVerificationPath(policy.IndexPath) {
		return errors.New("invalid or duplicate gateway.a2a_operator.index_path")
	}
	for path, fixture := range policy.Fixtures {
		_, mounted := cfg.A2A[path]
		endpoint, err := gateway.ParseA2AEndpoint(fixture.Endpoint)
		if !mounted || !a2ahttp.ExactVerificationPath(path) || gateway.ValidateID(fixture.UpstreamID) != nil ||
			err != nil || endpoint.Scheme != "https" {
			return fmt.Errorf("invalid gateway.a2a_operator fixture for path %q", path)
		}
	}
	return nil
}
