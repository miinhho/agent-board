package app

import (
	"context"
	"errors"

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

type runtimePrograms map[gateway.CommandTarget]commandBackend

func compileRuntimePrograms(ctx context.Context, runtimes []resolvedRuntime, remoteCount int) (runtimePrograms, error) {
	size := len(runtimes) + remoteCount
	if size == 0 {
		return nil, nil
	}
	programs := make(runtimePrograms, size)
	for _, item := range runtimes {
		program, err := item.prepared.Activate(ctx)
		if err != nil {
			return nil, errors.Join(err, programs.close(ctx))
		}
		programs[item.target] = commandBackend{commandPolicy: item.commandPolicy, program: program}
	}
	return programs, nil
}

func (p runtimePrograms) close(ctx context.Context) error {
	var err error
	for _, item := range p {
		if item.program != nil {
			err = errors.Join(err, item.program.Close(ctx))
		}
	}
	return err
}
