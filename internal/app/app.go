package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/app/config"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"

	"go.uber.org/fx"
	"google.golang.org/grpc"
)

type (
	Role        = config.Role
	Config      = config.Config
	ShardConfig = config.ShardConfig
)

const (
	All       = config.All
	Gateway   = config.Gateway
	Workspace = config.Workspace
	Inbox     = config.Inbox
	Execution = config.Execution
)

func options(cfg Config, components map[Role]fx.Option) (fx.Option, error) {
	return configuredGraph(cfg, components, nil)
}

func configuredGraph(cfg Config, components map[Role]fx.Option, programs runtimePrograms) (fx.Option, error) {
	roles, err := config.SelectedRoles(cfg.Role)
	if err != nil {
		return nil, err
	}
	for role := range components {
		switch role {
		case Gateway, Workspace, Inbox, Execution:
		default:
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
	return fx.Options(roleGraph(roles, components, programs, base...),
		fx.Invoke(reserveTransport, startComponents, registerTransport)), nil
}

func assembleRoles(roles []Role, components map[Role]fx.Option, base []fx.Option) []fx.Option {
	for _, role := range roles {
		if module := components[role]; module != nil {
			base = append(base, fx.Module(string(role), module))
		}
	}
	return base
}

func configuredOptions(cfg Config) (fx.Option, error) {
	settings, err := config.Resolve(cfg)
	if err != nil {
		return nil, err
	}
	programs, err := compileRuntimePrograms(context.Background(), settings.Runtimes)
	if err != nil {
		return nil, err
	}
	return resolvedOptions(cfg, settings, programs)
}

func resolvedOptions(cfg Config, settings config.Settings, programs runtimePrograms) (fx.Option, error) {
	graph := assembly{plan: settings.Deployment, createDirs: true, configured: settings, programs: programs}
	base, err := configuredGraph(cfg, graph.modules(), programs)
	if err != nil {
		return nil, errors.Join(err, programs.close(context.Background()))
	}
	return fx.Options(
		base,
		fx.Provide(newAppTelemetry),
		fx.Decorate(func(tel *telemetry) *grpc.Server {
			return configuredGRPC(settings.RPCTLS, settings.Credentials, settings.Identity, tel.serverOptions()...)
		}),
		fx.Invoke(registerReadiness, func(server *grpc.Server) {
			grpctransport.RegisterConfiguredAccessCaller(server, settings.Identity)
		}),
	), nil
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
		settings, err := config.Resolve(cfg)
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
		programs, err := compileRuntimePrograms(ctx, settings.Runtimes)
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
