package config

import (
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/app/config/internal/input"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (r *settingsResolver) resolveCommandRoutes() error {
	cfg := r.input.Gateway
	if len(cfg.Commands) != 0 && r.CommandDelegation == nil {
		return errors.New("remote approved commands require command_delegation_secret")
	}
	for namespace, worker := range cfg.CommandWorkloads {
		if _, err := r.Identity.Admit(namespace, identity.Principal{Kind: identity.Workload, SubjectID: worker.SubjectID}); err != nil {
			return errors.New("approved command workload must be admitted in its configured namespace")
		}
	}
	targets := make(map[gateway.CommandTarget]struct{}, len(r.WorkspaceCommands)+len(cfg.Commands)+len(cfg.RegisteredRuntimes))
	for target, command := range r.WorkspaceCommands {
		for namespace := range command.Allowed {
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
		policy, err := compileCommandPolicy(item.Policy, r.input.Namespaces)
		if err != nil {
			return err
		}
		for ns := range policy.Allowed {
			if worker := cfg.CommandWorkloads[ns]; worker.SubjectID == "" || auth.ValidateBearerToken(worker.Token) != nil {
				return errors.New("remote approved command requires a workload token in each allowed namespace")
			}
		}
		if err := add(policy.Target); err != nil {
			return err
		}
		if _, _, err := PeerTarget(item.Address); err != nil {
			return err
		}
		timeout, err := input.PositiveDuration(item.Timeout, 35*time.Second)
		if err != nil || timeout > 5*time.Minute+5*time.Second {
			return errors.New("remote command timeout must be positive and at most 5m5s")
		}
		r.RemoteCommands = append(r.RemoteCommands, RemoteCommand{CommandPolicy: policy, Address: item.Address, Timeout: timeout})
	}
	for _, item := range cfg.RegisteredRuntimes {
		runtime, err := item.Prepare(r.input.Namespaces, cfg.RuntimeCredentials)
		if err != nil {
			return err
		}
		if err := add(runtime.Target); err != nil {
			return err
		}
		if item.Artifact.Credential != "" {
			for _, subject := range cfg.RuntimeCredentials[item.Artifact.Credential].Subjects {
				if _, err := r.Identity.Admit(item.Namespace, identity.Principal{Kind: identity.User, SubjectID: subject.User}); err != nil {
					return errors.New("runtime grant subject is not admitted in its binding namespace")
				}
			}
		}
		r.Runtimes = append(r.Runtimes, runtime)
	}
	return nil
}
