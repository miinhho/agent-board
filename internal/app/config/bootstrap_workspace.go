package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/workspace"
)

type bootstrapWorkspaceManifest struct {
	Database     bootstrapDatabase `json:"database"`
	CreateLimits *struct {
		ApprovedImages []string `json:"approved_images"`
		MaxTTL         string   `json:"max_ttl"`
	} `json:"create_limits"`
	Provider struct {
		Name       string `json:"name"`
		Origin     string `json:"origin"`
		CA         string `json:"ca"`
		ExecdCA    string `json:"execd_ca"`
		APIKeyFile string `json:"api_key_file"`
	} `json:"provider"`
	Commands []WorkspaceCommandSettings `json:"commands"`
}

type bootstrapWorkspacePlan struct {
	limits     *workspace.CreatePolicyLimits
	origin     string
	serverName string
	ca         string
	execdCA    string
	apiKeyFile string
	commands   map[gateway.CommandTarget]WorkspaceCommand
}

type WorkspaceReady struct {
	Limits     *workspace.CreatePolicyLimits
	Origin     string
	APIKey     string
	TLS        *tls.Config
	ExecdRoots *x509.CertPool
	Commands   map[gateway.CommandTarget]WorkspaceCommand
}

func (WorkspaceReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Workspace settings]")
}

func (m *bootstrapWorkspaceManifest) plan(dir string) (*bootstrapWorkspacePlan, error) {
	provider := m.Provider
	host, ok := bootstrapHTTPSOrigin(provider.Origin)
	if provider.Name != WorkspaceProviderName || !ok || !validBootstrapFilePath(provider.CA) || !resolveBootstrapFile(dir, &provider.APIKeyFile) {
		return nil, fmt.Errorf("%w: workspace.provider requires OpenSandbox, an HTTPS origin, CA and API key file", errBootstrapManifest)
	}
	plan := &bootstrapWorkspacePlan{
		origin: provider.Origin, serverName: host,
		ca: resolvePath(dir, provider.CA), apiKeyFile: provider.APIKeyFile,
	}
	if m.CreateLimits == nil {
		return nil, fmt.Errorf("%w: workspace.create_limits is required", errBootstrapManifest)
	}
	ttl, err := time.ParseDuration(m.CreateLimits.MaxTTL)
	if err != nil {
		return nil, fmt.Errorf("%w: workspace.create_limits.max_ttl", errBootstrapManifest)
	}
	limits := workspace.CreatePolicyLimits{
		ApprovedImages: m.CreateLimits.ApprovedImages, MaxTTL: ttl, ApprovedCommandMaxTTL: ttl,
	}
	if err := limits.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", errBootstrapManifest, err)
	}
	if !validBootstrapFilePath(provider.ExecdCA) {
		return nil, fmt.Errorf("%w: workspace.provider.execd_ca is required", errBootstrapManifest)
	}
	plan.limits = &limits
	plan.execdCA = resolvePath(dir, provider.ExecdCA)
	plan.commands, err = compileWorkspaceCommands(m.Commands, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: workspace.commands: %w", errBootstrapManifest, err)
	}
	return plan, nil
}

func validateWorkspaceCommandBindings(plan *bootstrapWorkspacePlan, approvals map[CommandApprovalKey]struct{}) error {
	if len(approvals) != 0 && plan == nil {
		return fmt.Errorf("%w: gateway.workspace_command_bindings requires a joined Workspace", errBootstrapManifest)
	}
	for key := range approvals {
		command, ok := plan.commands[key.Binding.Target]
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

func (p *bootstrapWorkspacePlan) preflight() (*WorkspaceReady, error) {
	payload, err := ReadFile(p.apiKeyFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(payload)
	var credential workspaceProviderCredential
	if !DecodeDeploymentJSON(payload, &credential) || credential.APIKey == "" || strings.IndexFunc(credential.APIKey, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return nil, errors.New("invalid API key payload")
	}
	if credential.Origin != p.origin {
		return nil, errors.New("API key origin does not match the configured provider")
	}
	roots, err := bootstrapRoots(p.ca)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	execdRoots, err := bootstrapRoots(p.execdCA)
	if err != nil {
		return nil, fmt.Errorf("execd CA: %w", err)
	}
	return &WorkspaceReady{
		Limits: p.limits, Origin: p.origin, APIKey: credential.APIKey, ExecdRoots: execdRoots,
		TLS:      &tls.Config{RootCAs: roots, ServerName: p.serverName, MinVersion: tls.VersionTLS12},
		Commands: p.commands,
	}, nil
}
