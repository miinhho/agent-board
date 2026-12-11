package app

import (
	"context"
	"errors"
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
	prepared *toolruntime.Registration
}

func (item registeredRuntimeSettings) resolve(namespaces map[string]namespaceSettings, grants map[string]toolruntime.Grant) (resolvedRuntime, error) {
	policy, err := compileCommandPolicy(item.Policy, namespaces)
	if err != nil {
		return resolvedRuntime{}, err
	}
	if _, ok := policy.allowed[item.Namespace]; !ok || len(policy.allowed) != 1 ||
		gateway.ValidateID(item.CapabilityID) != nil || gateway.ValidateID(item.CapabilityRevision) != nil {
		return resolvedRuntime{}, errors.New("registered runtime requires one allowed namespace and a valid capability revision")
	}
	timeout, err := parseConfiguredDuration(item.Timeout, 30*time.Second)
	if err != nil || timeout > 5*time.Minute {
		return resolvedRuntime{}, errors.New("registered runtime timeout must be positive and at most 5m")
	}
	binding := runtimeBinding(item.Namespace, gateway.CommandBinding{CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision, Target: policy.target})
	prepared, err := toolruntime.PrepareRegistration(binding, item.Artifact, grants, timeout, maxCommandInput, maxCommandOutput)
	if err != nil {
		return resolvedRuntime{}, err
	}
	return resolvedRuntime{commandPolicy: policy, prepared: prepared}, nil
}

type runtimePrograms map[gateway.CommandTarget]commandBackend

func compileRuntimePrograms(ctx context.Context, runtimes []resolvedRuntime) (runtimePrograms, error) {
	size := len(runtimes)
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
