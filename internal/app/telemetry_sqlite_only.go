//go:build sqlite_only

package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/app/config"
)

func newExplicitTelemetry(_ context.Context, _ *buildResources, _ []Role, settings *config.OTLPReady) (*telemetry, error) {
	if settings != nil {
		return nil, config.ErrOTLPNotInBuild
	}
	return nil, nil
}
