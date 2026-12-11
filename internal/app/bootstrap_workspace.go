package app

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"github.com/miinhho/agent-board/internal/workspace"
)

type bootstrapWorkspaceManifest struct {
	Database      bootstrapSQLite `json:"database"`
	DefaultImage  string          `json:"default_image"`
	AllowedImages []string        `json:"allowed_images"`
	DefaultTTL    string          `json:"default_ttl"`
	MaxTTL        string          `json:"max_ttl"`
	Provider      struct {
		Name      string    `json:"name"`
		Origin    string    `json:"origin"`
		CA        string    `json:"ca"`
		APIKeyRef vault.Ref `json:"api_key_ref"`
	} `json:"provider"`
}

type bootstrapWorkspacePlan struct {
	database   string
	config     workspace.Config
	origin     string
	serverName string
	ca         string
	apiKeyRef  vault.Ref
}

type bootstrapWorkspaceReady struct {
	database string
	config   workspace.Config
	origin   string
	apiKey   string
	tls      *tls.Config
}

func (bootstrapWorkspaceReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Workspace settings]")
}

func (m *bootstrapWorkspaceManifest) plan(dir string) (*bootstrapWorkspacePlan, error) {
	database, err := m.Database.plan(dir, Workspace)
	if err != nil {
		return nil, err
	}
	provider := m.Provider
	host, ok := bootstrapHTTPSOrigin(provider.Origin)
	if provider.Name != workspaceProviderName || !ok || !validBootstrapFilePath(provider.CA) || !validBootstrapRef(provider.APIKeyRef, vault.WorkspaceAPIKey) {
		return nil, fmt.Errorf("%w: workspace.provider requires OpenSandbox, an HTTPS origin, CA and API key reference", errBootstrapManifest)
	}
	defaultTTL, err := parseConfiguredDuration(m.DefaultTTL, 15*time.Minute)
	if err != nil {
		return nil, fmt.Errorf("%w: workspace.default_ttl", errBootstrapManifest)
	}
	maxTTL, err := parseConfiguredDuration(m.MaxTTL, time.Hour)
	if err != nil {
		return nil, fmt.Errorf("%w: workspace.max_ttl", errBootstrapManifest)
	}
	config := workspace.Config{DefaultImage: m.DefaultImage, AllowedImages: m.AllowedImages, DefaultTTL: defaultTTL, MaxTTL: maxTTL}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("%w: workspace image or lifetime policy", errBootstrapManifest)
	}
	return &bootstrapWorkspacePlan{
		database: database, config: config, origin: provider.Origin, serverName: host,
		ca: resolvePath(dir, provider.CA), apiKeyRef: provider.APIKeyRef,
	}, nil
}

// The snapshot supplies the value and its destination together. A typed entry
// alone does not authorize sending the key to a changed manifest origin.
type workspaceProviderCredential struct {
	Origin string `json:"origin"`
	APIKey string `json:"api_key"`
}

func (p *bootstrapWorkspacePlan) preflight(snapshot *vault.Snapshot, ca io.Reader) (*bootstrapWorkspaceReady, error) {
	payload, err := snapshot.Resolve(p.apiKeyRef)
	if err != nil {
		return nil, err
	}
	defer clear(payload)
	var credential workspaceProviderCredential
	if !decodeBootstrapJSON(payload, &credential) || credential.APIKey == "" || strings.IndexFunc(credential.APIKey, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return nil, errors.New("invalid API key payload")
	}
	if credential.Origin != p.origin {
		return nil, errors.New("API key origin does not match the configured provider")
	}
	roots, err := bootstrapRoots(ca)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	return &bootstrapWorkspaceReady{
		database: p.database, config: p.config, origin: p.origin, apiKey: credential.APIKey,
		tls: &tls.Config{RootCAs: roots, ServerName: p.serverName, MinVersion: tls.VersionTLS12},
	}, nil
}
