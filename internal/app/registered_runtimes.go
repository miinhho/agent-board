package app

import (
	"context"
	"time"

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
	binding  toolruntime.Binding
	artifact toolruntime.Artifact
	timeout  time.Duration
}

func (r *commandRouter) registerRuntimes(in commandRouterInputs, runtimes []resolvedRuntime, grants map[string]toolruntime.Grant) error {
	for _, item := range runtimes {
		program, err := toolruntime.Register(context.Background(), item.binding, item.artifact, grants, item.timeout, maxCommandInput, maxCommandOutput)
		if err != nil {
			return err
		}
		in.Resources.own(in.Lifecycle, program.Close)
		r.backends[item.target] = commandBackend{commandPolicy: item.commandPolicy, program: program}
	}
	return nil
}
