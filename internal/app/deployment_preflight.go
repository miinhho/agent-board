package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/app/config"
)

type bootstrapReady = config.BootstrapReady
type bootstrapAccessReady = config.AccessReady
type bootstrapDecisionReady = config.DecisionReady
type bootstrapExecutionReady = config.ExecutionReady
type bootstrapListenerReady = config.ListenerReady
type bootstrapGatewayReady = config.GatewayReady
type bootstrapWorkspaceReady = config.WorkspaceReady
type bootstrapDatabaseReady = config.Database

const (
	bootstrapAccessRole    = config.Access
	executionLaunchPurpose = config.ExecutionLaunchPurpose
	executionInboxPurpose  = config.ExecutionInboxPurpose
)

// CheckManifest verifies only the files selected by the manifest. It neither
// opens state nor activates any listener, provider, peer, or exporter.
func CheckManifest(path string) string {
	ready, err := prepareDeployment(path)
	if err != nil {
		return bootstrapFailureCategory(err)
	}
	ctx := context.Background()
	programs, err := compileRuntimePrograms(ctx, ready.RuntimeSpecs())
	if err != nil {
		return bootstrapFailureCategory(err)
	}
	return bootstrapFailureCategory(programs.close(ctx))
}

func prepareDeployment(path string) (bootstrapReady, error) {
	return config.PrepareDeployment(path)
}

func bootstrapFailureCategory(err error) string {
	return config.FailureCategory(err)
}
