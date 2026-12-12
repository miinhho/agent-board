package manifest

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

type bootstrapWorkspaceManifest struct {
	Database     bootstrapDatabase `json:"database"`
	CreateLimits *struct {
		ApprovedImages []string `json:"approved_images"`
		MaxTTL         string   `json:"max_ttl"`
	} `json:"create_limits"`
	Provider struct {
		Name                                string `json:"name"`
		Origin                              string `json:"origin"`
		CA                                  string `json:"ca"`
		ExecdCA                             string `json:"execd_ca"`
		APIKeyFile                          string `json:"api_key_file"`
		ApprovedCommandOutputCompleteOnExit bool   `json:"approved_command_output_complete_on_exit"`
	} `json:"provider"`
	Commands           []config.WorkspaceCommandSettings   `json:"commands"`
	RegisteredListener *bootstrapRegisteredRuntimeListener `json:"registered_listener"`

	providerHost string
}

func (m *bootstrapWorkspaceManifest) validate(dir string, plan *config.Deployment) error {
	provider := &m.Provider
	host, ok := bootstrapHTTPSOrigin(provider.Origin)
	if provider.Name != config.WorkspaceProviderName || !ok || !validBootstrapFilePath(provider.CA) || !resolveBootstrapFile(dir, &provider.APIKeyFile) {
		return fmt.Errorf("%w: workspace.provider requires OpenSandbox, an HTTPS origin, CA and API key file", errBootstrapManifest)
	}
	if m.CreateLimits == nil {
		return fmt.Errorf("%w: workspace.create_limits is required", errBootstrapManifest)
	}
	ttl, err := time.ParseDuration(m.CreateLimits.MaxTTL)
	if err != nil {
		return fmt.Errorf("%w: workspace.create_limits.max_ttl", errBootstrapManifest)
	}
	limits := workspace.CreatePolicyLimits{
		ApprovedImages: m.CreateLimits.ApprovedImages, MaxTTL: ttl, ApprovedCommandMaxTTL: ttl,
	}
	if err := limits.Validate(); err != nil {
		return fmt.Errorf("%w: %w", errBootstrapManifest, err)
	}
	if !validBootstrapFilePath(provider.ExecdCA) {
		return fmt.Errorf("%w: workspace.provider.execd_ca is required", errBootstrapManifest)
	}
	commands, err := config.CompileWorkspaceCommands(m.Commands)
	if err != nil {
		return fmt.Errorf("%w: workspace.commands: %w", errBootstrapManifest, err)
	}
	m.providerHost = host
	provider.CA = input.ResolvePath(dir, provider.CA)
	provider.ExecdCA = input.ResolvePath(dir, provider.ExecdCA)
	plan.WorkspaceLimits, plan.WorkspaceCommands = &limits, commands
	return nil
}

func validateWorkspaceCommandBindings(hasWorkspace bool, commands map[gateway.CommandTarget]config.WorkspaceCommand, approvals map[gateway.CommandApprovalKey]struct{}) error {
	if len(approvals) != 0 && !hasWorkspace {
		return fmt.Errorf("%w: gateway.workspace_command_bindings requires a joined Workspace", errBootstrapManifest)
	}
	for key := range approvals {
		command, ok := commands[key.Binding.Target]
		if !ok {
			return fmt.Errorf("%w: gateway.workspace_command_bindings requires a configured Workspace command revision", errBootstrapManifest)
		}
		if _, allowed := command.Allowed[key.Namespace]; !allowed {
			return fmt.Errorf("%w: gateway.workspace_command_bindings namespace is not allowed by the Workspace command", errBootstrapManifest)
		}
	}
	return nil
}

type workspaceProviderCredential struct {
	Origin string `json:"origin"`
	APIKey string `json:"api_key"`
}

func (m *bootstrapWorkspaceManifest) prepareProvider() (opensandbox.Config, error) {
	provider := &m.Provider
	payload, err := readFile(provider.APIKeyFile, maxCredentialBytes)
	if err != nil {
		return opensandbox.Config{}, err
	}
	defer clear(payload)
	var credential workspaceProviderCredential
	if !decodeJSON(payload, &credential) || credential.APIKey == "" || strings.IndexFunc(credential.APIKey, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return opensandbox.Config{}, errors.New("invalid API key payload")
	}
	if credential.Origin != provider.Origin {
		return opensandbox.Config{}, errors.New("API key origin does not match the configured provider")
	}
	roots, err := bootstrapRoots(provider.CA)
	if err != nil {
		return opensandbox.Config{}, fmt.Errorf("CA: %w", err)
	}
	execdRoots, err := bootstrapRoots(provider.ExecdCA)
	if err != nil {
		return opensandbox.Config{}, fmt.Errorf("execd CA: %w", err)
	}
	return opensandbox.Config{
		URL: provider.Origin, APIKey: credential.APIKey,
		TLS:                                 &opensandbox.TLSConfig{LifecycleRootCAs: roots, LifecycleServerName: m.providerHost, ExecdRootCAs: execdRoots},
		ApprovedCommandOutputCompleteOnExit: provider.ApprovedCommandOutputCompleteOnExit,
	}, nil
}
