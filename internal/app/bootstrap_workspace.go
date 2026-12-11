package app

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/miinhho/agent-board/internal/app/config"
	"io"
	"strings"
	"time"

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
}

type bootstrapWorkspacePlan struct {
	limits     *workspace.CreatePolicyLimits
	origin     string
	serverName string
	ca         string
	execdCA    string
	apiKeyFile string
}

type bootstrapWorkspaceReady struct {
	limits     *workspace.CreatePolicyLimits
	origin     string
	apiKey     string
	tls        *tls.Config
	execdRoots *x509.CertPool
}

func (bootstrapWorkspaceReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Workspace settings]")
}

func (m *bootstrapWorkspaceManifest) plan(dir string) (*bootstrapWorkspacePlan, error) {
	provider := m.Provider
	host, ok := bootstrapHTTPSOrigin(provider.Origin)
	if provider.Name != workspaceProviderName || !ok || !validBootstrapFilePath(provider.CA) || !resolveBootstrapFile(dir, &provider.APIKeyFile) {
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
	return plan, nil
}

type workspaceProviderCredential struct {
	Origin string `json:"origin"`
	APIKey string `json:"api_key"`
}

func (p *bootstrapWorkspacePlan) preflight() (*bootstrapWorkspaceReady, error) {
	payload, err := config.ReadFile(p.apiKeyFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(payload)
	var credential workspaceProviderCredential
	if !config.DecodeDeploymentJSON(payload, &credential) || credential.APIKey == "" || strings.IndexFunc(credential.APIKey, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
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
	return &bootstrapWorkspaceReady{
		limits: p.limits, origin: p.origin, apiKey: credential.APIKey, execdRoots: execdRoots,
		tls: &tls.Config{RootCAs: roots, ServerName: p.serverName, MinVersion: tls.VersionTLS12},
	}, nil
}
