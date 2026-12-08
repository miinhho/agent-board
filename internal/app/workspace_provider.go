package app

import (
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/cubesandbox"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

type cubeSettings struct {
	Domain    string            `json:"domain"`
	ProxyURL  string            `json:"proxy_url"`
	Templates map[string]string `json:"templates"`
}

func (cfg *workspaceSettings) provider() (string, workspace.Provider, error) {
	switch cfg.Provider {
	case "", "opensandbox":
		if cfg.Cube != nil {
			return "", nil, errors.New("workspace.cube requires the cubesandbox provider")
		}
		p, err := opensandbox.New(opensandbox.Config{URL: cfg.URL, APIKey: cfg.APIKey})
		return "opensandbox", p, err
	case "cubesandbox":
		var cube cubeSettings
		if cfg.Cube != nil {
			cube = *cfg.Cube
		}
		for _, command := range cfg.Commands {
			if cube.Templates[command.Image] == "" {
				return "", nil, fmt.Errorf("approved command %s requires a CubeSandbox template ID mapped to its pinned image", command.Policy.ID)
			}
		}
		p, err := cubesandbox.New(cubesandbox.Config{URL: cfg.URL, APIKey: cfg.APIKey, Domain: cube.Domain, ProxyURL: cube.ProxyURL, Templates: cube.Templates})
		return "cubesandbox", p, err
	default:
		return "", nil, fmt.Errorf("unknown workspace provider %q", cfg.Provider)
	}
}
