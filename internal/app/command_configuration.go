package app

import (
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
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
		if _, _, err := config.PeerTarget(item.Address); err != nil {
			return err
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 35*time.Second)
		if err != nil || timeout > 5*time.Minute+5*time.Second {
			return errors.New("remote command timeout must be positive and at most 5m5s")
		}
		r.remoteCommands = append(r.remoteCommands, resolvedRemoteCommand{commandPolicy: policy, address: item.Address, timeout: timeout})
	}
	for _, item := range cfg.RegisteredRuntimes {
		runtime, err := item.resolve(r.Namespaces, cfg.RuntimeCredentials)
		if err != nil {
			return err
		}
		if err := add(runtime.target); err != nil {
			return err
		}
		if item.Artifact.Credential != "" {
			for _, subject := range cfg.RuntimeCredentials[item.Artifact.Credential].Subjects {
				if _, err := r.identity.Admit(item.Namespace, identity.Principal{Kind: identity.User, SubjectID: subject.User}); err != nil {
					return errors.New("runtime grant subject is not admitted in its binding namespace")
				}
			}
		}
		r.runtimes = append(r.runtimes, runtime)
	}
	return nil
}
