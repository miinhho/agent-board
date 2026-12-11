package app

import (
	"github.com/miinhho/agent-board/internal/app/config"
	"go.uber.org/fx"
)

type Role = config.Role

const (
	Gateway   = config.Gateway
	Workspace = config.Workspace
	Inbox     = config.Inbox
	Execution = config.Execution
)

func assembleRoles(roles []Role, components map[Role]fx.Option, base []fx.Option) []fx.Option {
	for _, role := range roles {
		if module := components[role]; module != nil {
			base = append(base, fx.Module(string(role), module))
		}
	}
	return base
}
