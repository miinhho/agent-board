package app

import "github.com/miinhho/agent-board/internal/app/config"

type resolvedSettings struct {
	config.Settings
	gatewayAdmission *gatewayAdmission
}

func resolveSettings(cfg Config) (resolvedSettings, error) {
	settings, err := config.Resolve(cfg)
	return resolvedSettings{Settings: settings}, err
}

const workspaceProviderName = config.WorkspaceProviderName
