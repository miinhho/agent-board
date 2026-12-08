// Package app composes the process and manages infrastructure lifecycles.
package app

import (
	"fmt"
	"slices"

	"go.uber.org/fx"
)

type Role string

const (
	All       Role = "all"
	Gateway   Role = "gateway"
	Workspace Role = "workspace"
	Inbox     Role = "inbox"
	Execution Role = "execution"
)

var componentRoles = [...]Role{Gateway, Workspace, Inbox, Execution}

type Config struct {
	Role       Role
	Listen     string
	ConfigFile string
}

func options(cfg Config, components map[Role]fx.Option) (fx.Option, error) {
	if cfg.Role != All && !slices.Contains(componentRoles[:], cfg.Role) {
		return nil, fmt.Errorf("unknown role %q", cfg.Role)
	}
	for role := range components {
		if !slices.Contains(componentRoles[:], role) {
			return nil, fmt.Errorf("invalid component registration %q", role)
		}
	}
	if cfg.Listen == "" {
		return nil, fmt.Errorf("gRPC listen address must not be empty")
	}

	options := []fx.Option{fx.Supply(cfg), transportModule}
	if cfg.Role == All {
		for _, role := range componentRoles {
			if module, ok := components[role]; ok {
				options = append(options, module)
			}
		}
	} else {
		module, ok := components[cfg.Role]
		if !ok {
			return nil, fmt.Errorf("role %q has no component registered", cfg.Role)
		}
		options = append(options, module)
	}
	// Register resource cleanup before fallible binds, then start consumers before serving gRPC.
	return fx.Options(append(options, fx.Invoke(reserveTransport, startComponents, registerTransport))...), nil
}

func Run(cfg Config) error {
	configured, err := options(cfg, nil)
	if cfg.ConfigFile != "" {
		configured, err = configuredOptions(cfg)
	}
	if err != nil {
		return err
	}
	fx.New(configured).Run()
	return nil
}
