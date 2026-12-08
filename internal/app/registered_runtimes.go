package app

import (
	"context"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

type registeredRuntimeSettings struct {
	Policy             approvedCommandPolicy `json:"policy"`
	CapabilityID       string                `json:"capability_id"`
	CapabilityRevision string                `json:"capability_revision"`
	Artifact           toolruntime.Artifact  `json:"artifact"`
	Timeout            string                `json:"timeout"`
}

func runtimeBinding(b gateway.CommandBinding) toolruntime.Binding {
	return toolruntime.Binding{CapabilityID: b.CapabilityID, CapabilityRevision: b.CapabilityRevision, CommandID: b.Target.ID, CommandRevision: b.Target.Revision}
}

func (r *commandRouter) registerRuntimes(in commandRouterInputs, cfg *gatewaySettings) error {
	for _, item := range cfg.RegisteredRuntimes {
		policy, err := compileCommandPolicy(item.Policy)
		if err != nil {
			return err
		}
		if _, exists := r.find(policy.target); exists {
			return fmt.Errorf("duplicate approved command target %q", policy.target.ID)
		}
		if gateway.ValidateID(item.CapabilityID) != nil || gateway.ValidateID(item.CapabilityRevision) != nil {
			return fmt.Errorf("invalid registered runtime capability for %q", policy.target.ID)
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 30*time.Second)
		if err != nil {
			return err
		}
		binding := runtimeBinding(gateway.CommandBinding{CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision, Target: policy.target})
		program, err := toolruntime.Register(context.Background(), binding, item.Artifact, cfg.RuntimeCredentials, timeout, maxCommandInput, maxCommandOutput)
		if err != nil {
			return fmt.Errorf("register approved runtime %q: %w", policy.target.ID, err)
		}
		in.Resources.own(in.Lifecycle, program.Close)
		r.backends[policy.target] = commandBackend{commandPolicy: policy, program: program}
	}
	return nil
}

func (c commandBackend) permitsBinding(actor identity.Principal, b gateway.CommandBinding) bool {
	return c.permits(actor) && (c.program == nil || c.program.Permits(runtimeBinding(b), actor))
}
