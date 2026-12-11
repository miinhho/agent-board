package manifest

import (
	"bytes"
	"fmt"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

func planBootstrapCommandBindings(items []toolruntime.Binding) (map[gateway.CommandApprovalKey]struct{}, error) {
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

func planBootstrapRuntimeFiles(dir string, items []config.RegisteredRuntimeSettings, grants map[string]toolruntime.Grant) error {
	for i := range items {
		if !resolveBootstrapFile(dir, &items[i].Artifact.Path) {
			return fmt.Errorf("%w: gateway.registered_runtimes requires a local artifact path", errBootstrapManifest)
		}
	}
	for name, grant := range grants {
		if gateway.ValidateID(name) != nil || !resolveBootstrapFile(dir, &grant.TokenFile) {
			return fmt.Errorf("%w: gateway.runtime_credentials requires a named local token file", errBootstrapManifest)
		}
		for _, subject := range grant.Subjects {
			if gateway.ValidatePrincipal(identity.Actor{Namespace: grant.Binding.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: subject.User}}) != nil {
				return fmt.Errorf("%w: invalid gateway.runtime_credentials user", errBootstrapManifest)
			}
		}
		grants[name] = grant
	}
	return nil
}

func preflightBootstrapRuntimes(items []config.RegisteredRuntimeSettings, grants map[string]toolruntime.Grant, workspaceBindings map[gateway.CommandApprovalKey]struct{}) ([]config.RuntimeSpec, error) {
	if len(items) == 0 && len(grants) == 0 {
		return nil, nil
	}
	targets := make(map[gateway.CommandTarget]struct{}, len(items)+len(workspaceBindings))
	for key := range workspaceBindings {
		targets[key.Binding.Target] = struct{}{}
	}
	var usedGrants int
	runtimes := make([]config.RuntimeSpec, 0, len(items))
	for i, item := range items {
		target := gateway.CommandTarget{ID: item.Policy.ID, Revision: item.Policy.Revision}
		if _, exists := targets[target]; exists {
			return nil, fmt.Errorf("%w: duplicate Gateway command target", errBootstrapManifest)
		}
		targets[target] = struct{}{}
		runtime, err := item.Prepare(nil, grants)
		if err != nil {
			return nil, fmt.Errorf("gateway.registered_runtimes entry %d: %w", i+1, err)
		}
		if name := item.Artifact.Credential; name != "" {
			// A grant can only validate for its one pinned target and binding.
			usedGrants++
			if err := checkRuntimeTokenFile(grants[name].TokenFile); err != nil {
				return nil, fmt.Errorf("gateway.runtime_credentials for runtime entry %d: %w", i+1, err)
			}
		}
		runtimes = append(runtimes, runtime)
	}
	if usedGrants != len(grants) {
		return nil, fmt.Errorf("%w: unused gateway.runtime_credentials grant", errBootstrapManifest)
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
