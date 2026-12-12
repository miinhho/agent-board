package manifest

import (
	"bytes"
	"fmt"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
)

func planBootstrapCommandBindings(items []catalog.Binding) (map[gateway.CommandApprovalKey]struct{}, error) {
	if len(items) == 0 {
		return nil, nil
	}
	bindings := make(map[gateway.CommandApprovalKey]struct{}, len(items))
	for _, item := range items {
		if !identity.ValidNamespace(item.Namespace) || gateway.ValidateID(item.CapabilityID) != nil ||
			gateway.ValidateID(item.CapabilityRevision) != nil || gateway.ValidateID(item.CommandID) != nil || gateway.ValidateID(item.CommandRevision) != nil {
			return nil, fmt.Errorf("%w: invalid gateway.workspace_command_bindings entry", errBootstrapManifest)
		}
		key := gateway.CommandApprovalKey{Namespace: item.Namespace, Binding: gateway.CommandBinding{
			CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
			Target: gateway.CommandTarget{ID: item.CommandID, Revision: item.CommandRevision},
		}}
		if _, exists := bindings[key]; exists {
			return nil, fmt.Errorf("%w: duplicate gateway.workspace_command_bindings entry", errBootstrapManifest)
		}
		bindings[key] = struct{}{}
	}
	return bindings, nil
}

func planBootstrapRuntimeFiles(dir, section string, items []config.RegisteredRuntimeSettings, grants map[string]catalog.Grant, occupied map[gateway.CommandTarget]struct{}) error {
	var used map[string]struct{}
	if len(grants) != 0 {
		used = make(map[string]struct{}, len(grants))
	}
	for i := range items {
		if name := items[i].Artifact.Credential; name != "" && used != nil {
			used[name] = struct{}{}
		}
		if !resolveBootstrapFile(dir, &items[i].Artifact.Path) {
			return fmt.Errorf("%w: %s.registered_runtimes requires a local artifact path", errBootstrapManifest, section)
		}
		policy := items[i].Policy
		if err := addRegisteredTarget(occupied, gateway.CommandTarget{ID: policy.ID, Revision: policy.Revision}); err != nil {
			return err
		}
	}
	for name, grant := range grants {
		if _, referenced := used[name]; !referenced {
			return fmt.Errorf("%w: unused %s.runtime_credentials grant", errBootstrapManifest, section)
		}
		if gateway.ValidateID(name) != nil || !resolveBootstrapFile(dir, &grant.TokenFile) {
			return fmt.Errorf("%w: %s.runtime_credentials requires a named local token file", errBootstrapManifest, section)
		}
		for _, subject := range grant.Subjects {
			if gateway.ValidatePrincipal(identity.Actor{Namespace: grant.Binding.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: subject.User}}) != nil {
				return fmt.Errorf("%w: invalid %s.runtime_credentials user", errBootstrapManifest, section)
			}
		}
		grants[name] = grant
	}
	return nil
}

func addRegisteredTarget(occupied map[gateway.CommandTarget]struct{}, target gateway.CommandTarget) error {
	if _, exists := occupied[target]; exists {
		return fmt.Errorf("%w: duplicate registered command target", errBootstrapManifest)
	}
	occupied[target] = struct{}{}
	return nil
}

func preflightBootstrapRuntimes(section string, items []config.RegisteredRuntimeSettings, grants map[string]catalog.Grant) ([]config.RuntimeSpec, error) {
	if len(items) == 0 && len(grants) == 0 {
		return nil, nil
	}
	runtimes := make([]config.RuntimeSpec, 0, len(items))
	for i, item := range items {
		runtime, err := item.Prepare(grants)
		if err != nil {
			return nil, fmt.Errorf("%s.registered_runtimes entry %d: %w", section, i+1, err)
		}
		if name := item.Artifact.Credential; name != "" {
			if err := checkRuntimeTokenFile(grants[name].TokenFile); err != nil {
				return nil, fmt.Errorf("%s.runtime_credentials for runtime entry %d: %w", section, i+1, err)
			}
		}
		runtimes = append(runtimes, runtime)
	}
	return runtimes, nil
}

func checkRuntimeTokenFile(path string) error {
	// Match the broker's file size bound and its optional final line ending.
	raw, err := readFile(path, 8192)
	if err != nil {
		return err
	}
	defer clear(raw)
	token := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	return auth.ValidateBearerToken(string(token))
}
