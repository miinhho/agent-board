package app

import (
	"fmt"

	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

func (cfg *workspaceSettings) provider() (string, workspace.Provider, error) {
	if cfg.Provider != "" && cfg.Provider != "opensandbox" {
		return "", nil, fmt.Errorf("%w: unsupported workspace provider %q; use opensandbox", workspace.ErrInvalidArgument, cfg.Provider)
	}
	p, err := opensandbox.New(opensandbox.Config{URL: cfg.URL, APIKey: cfg.APIKey, AllowLoopbackHTTP: cfg.AllowLoopbackHTTP})
	return "opensandbox", p, err
}
