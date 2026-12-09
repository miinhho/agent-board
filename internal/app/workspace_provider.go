package app

import (
	"fmt"

	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

const workspaceProviderName = "opensandbox"

func (cfg *workspaceSettings) providerConfig() (opensandbox.Config, error) {
	if cfg.Provider != "" && cfg.Provider != workspaceProviderName {
		return opensandbox.Config{}, fmt.Errorf("%w: unsupported workspace provider; use opensandbox", workspace.ErrInvalidArgument)
	}
	provider := opensandbox.Config{URL: cfg.URL, APIKey: cfg.APIKey, AllowLoopbackHTTP: cfg.AllowLoopbackHTTP}
	return provider, provider.Validate()
}
