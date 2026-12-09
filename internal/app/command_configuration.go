package app

import (
	"errors"
	"os"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

func (r *resolvedSettings) resolveCommandRoutes() error {
	cfg := r.Gateway
	if len(cfg.Commands) != 0 && r.commandDelegation == nil {
		return errors.New("remote approved commands require command_delegation_secret")
	}
	for namespace, worker := range cfg.CommandWorkloads {
		if _, err := r.identity.Admit(namespace, identity.Principal{Kind: identity.Workload, SubjectID: worker.SubjectID}); err != nil {
			return errors.New("approved command workload must be admitted in its configured namespace")
		}
	}
	targets := make(map[gateway.CommandTarget]struct{}, len(r.workspaceCommands)+len(cfg.Commands)+len(cfg.RegisteredRuntimes))
	for target, command := range r.workspaceCommands {
		for namespace := range command.allowed {
			if cfg.CommandWorkloads[namespace].SubjectID == "" {
				return errors.New("local approved command lacks a workload in an allowed namespace")
			}
		}
		targets[target] = struct{}{}
	}
	add := func(target gateway.CommandTarget) error {
		if _, duplicate := targets[target]; duplicate {
			return errors.New("duplicate approved command target")
		}
		targets[target] = struct{}{}
		return nil
	}
	for _, item := range cfg.Commands {
		policy, err := compileCommandPolicy(item.Policy, r.Namespaces)
		if err != nil {
			return err
		}
		for ns := range policy.allowed {
			if worker := cfg.CommandWorkloads[ns]; worker.SubjectID == "" || auth.ValidateBearerToken(worker.Token) != nil {
				return errors.New("remote approved command requires a workload token in each allowed namespace")
			}
		}
		if err := add(policy.target); err != nil {
			return err
		}
		if _, _, err := peerTarget(item.Address); err != nil {
			return err
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 35*time.Second)
		if err != nil || timeout > 5*time.Minute+5*time.Second {
			return errors.New("remote command timeout must be positive and at most 5m5s")
		}
		r.remoteCommands = append(r.remoteCommands, resolvedRemoteCommand{commandPolicy: policy, address: item.Address, timeout: timeout})
	}
	for _, item := range cfg.RegisteredRuntimes {
		policy, err := compileCommandPolicy(item.Policy, r.Namespaces)
		if err != nil {
			return err
		}
		if _, ok := policy.allowed[item.Namespace]; !ok || len(policy.allowed) != 1 || gateway.ValidateID(item.CapabilityID) != nil || gateway.ValidateID(item.CapabilityRevision) != nil {
			return errors.New("registered runtime requires one allowed namespace and a valid capability revision")
		}
		if err := add(policy.target); err != nil {
			return err
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 30*time.Second)
		if err != nil {
			return errors.New("registered runtime timeout must be positive")
		}
		binding := runtimeBinding(item.Namespace, gateway.CommandBinding{CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision, Target: policy.target})
		if err := toolruntime.ValidateRegistration(binding, item.Artifact, cfg.RuntimeCredentials, timeout, maxCommandInput, maxCommandOutput); err != nil {
			return err
		}
		info, err := os.Stat(item.Artifact.Path)
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("registered runtime requires a regular artifact file")
		}
		if item.Artifact.Credential != "" {
			for _, subject := range cfg.RuntimeCredentials[item.Artifact.Credential].Subjects {
				if _, err := r.identity.Admit(item.Namespace, identity.Principal{Kind: identity.User, SubjectID: subject.User}); err != nil {
					return errors.New("runtime grant subject is not admitted in its binding namespace")
				}
			}
		}
		r.runtimes = append(r.runtimes, resolvedRuntime{commandPolicy: policy, binding: binding, artifact: item.Artifact, timeout: timeout})
	}
	return nil
}
