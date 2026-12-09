package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

type registeredRuntimeSettings struct {
	Namespace          string                `json:"namespace"`
	Policy             approvedCommandPolicy `json:"policy"`
	CapabilityID       string                `json:"capability_id"`
	CapabilityRevision string                `json:"capability_revision"`
	Artifact           toolruntime.Artifact  `json:"artifact"`
	Timeout            string                `json:"timeout"`
}

func runtimeBinding(namespace string, b gateway.CommandBinding) toolruntime.Binding {
	return toolruntime.Binding{Namespace: namespace, CapabilityID: b.CapabilityID, CapabilityRevision: b.CapabilityRevision, CommandID: b.Target.ID, CommandRevision: b.Target.Revision}
}

type resolvedRuntime struct {
	*commandPolicy
	prepared *toolruntime.Registration
}

func (r *commandRouter) registerRuntimes(in commandRouterInputs, runtimes []resolvedRuntime) error {
	for _, item := range runtimes {
		program, err := item.prepared.Activate(context.Background())
		if err != nil {
			return err
		}
		in.Resources.own(in.Lifecycle, program.Close)
		r.backends[item.target] = commandBackend{commandPolicy: item.commandPolicy, program: program}
	}
	return nil
}
