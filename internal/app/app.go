package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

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
	Check      bool
	Shard      *ShardConfig
}

type ShardConfig struct {
	Mode string
	ID   string
}

func selectedRoles(selection Role) ([]Role, error) {
	if selection == All {
		return componentRoles[:], nil
	}
	var roles []Role
	for name := range strings.SplitSeq(string(selection), ",") {
		role := Role(name)
		if !slices.Contains(componentRoles[:], role) {
			return nil, fmt.Errorf("unknown role %q", role)
		}
		if slices.Contains(roles, role) {
			return nil, fmt.Errorf("duplicate role %q", role)
		}
		roles = append(roles, role)
	}
	return roles, nil
}

func options(cfg Config, components map[Role]fx.Option) (fx.Option, error) {
	roles, err := selectedRoles(cfg.Role)
	if err != nil {
		return nil, err
	}
	for role := range components {
		if !slices.Contains(componentRoles[:], role) {
			return nil, fmt.Errorf("invalid component registration %q", role)
		}
	}
	if cfg.Listen == "" {
		return nil, fmt.Errorf("gRPC listen address must not be empty")
	}

	base := []fx.Option{fx.Supply(cfg), transportModule}
	for _, role := range roles {
		if _, ok := components[role]; !ok {
			if cfg.Role == All {
				continue
			}
			return nil, fmt.Errorf("role %q has no component registered", role)
		}
	}
	// Register resource cleanup before fallible binds, then start consumers before serving gRPC.
	base = assembleRoles(roles, components, base)
	return fx.Options(append(base, fx.Invoke(reserveTransport, startComponents, registerTransport))...), nil
}

func assembleRoles(roles []Role, components map[Role]fx.Option, base []fx.Option) []fx.Option {
	for _, role := range roles {
		if module := components[role]; module != nil {
			base = append(base, fx.Module(string(role), module))
		}
	}
	return base
}

func Run(cfg Config) error {
	var configured fx.Option
	var err error
	if cfg.ConfigFile == "" {
		if cfg.Check || cfg.Shard != nil {
			return errors.New("configuration file required for config check or shard startup")
		}
		configured, err = options(cfg, nil)
	} else {
		settings, err := resolveSettings(cfg)
		if err != nil {
			return err
		}
		var guard shardGuard
		if cfg.Shard != nil {
			guard, err = resolveShard(*cfg.Shard, settings)
			if err != nil {
				return err
			}
		}
		ctx := context.Background()
		programs, err := compileRuntimePrograms(ctx, settings.runtimes)
		if err != nil {
			return err
		}
		if cfg.Check {
			return programs.close(ctx)
		}
		if cfg.Shard != nil {
			lock, err := guard.lockWriter()
			if err != nil {
				return errors.Join(err, programs.close(ctx))
			}
			defer func() { _ = lock.Close() }()
		}
		configured, err := resolvedOptions(cfg, settings, programs)
		if err != nil {
			return err
		}
		fx.New(configured).Run()
		return nil
	}
	if err != nil {
		return err
	}
	fx.New(configured).Run()
	return nil
}
