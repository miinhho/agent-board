package manifest

import (
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

type bootstrapGatewayManifest struct {
	Database                 bootstrapDatabase                  `json:"database"`
	HTTP                     *bootstrapTLSListener              `json:"http"`
	UpstreamCA               string                             `json:"upstream_ca"`
	MCP                      map[string]mcphttp.Route           `json:"mcp_paths"`
	A2A                      map[string]a2ahttp.Route           `json:"a2a_paths"`
	Cards                    gateway.CardTargets                `json:"a2a_card_targets"`
	A2AOperator              *a2ahttp.OperatorSettings          `json:"a2a_operator"`
	InventoryPath            string                             `json:"inventory_path"`
	Push                     *bootstrapPushManifest             `json:"a2a_push"`
	WorkspaceCommandBindings []toolruntime.Binding              `json:"workspace_command_bindings"`
	RegisteredRuntimes       []config.RegisteredRuntimeSettings `json:"registered_runtimes"`
	RuntimeCredentials       map[string]toolruntime.Grant       `json:"runtime_credentials"`

	push *bootstrapPushPlan
}

func (m *bootstrapGatewayManifest) validate(dir string, plan *Ready) error {
	if !validBootstrapFilePath(m.UpstreamCA) {
		return fmt.Errorf("%w: gateway.upstream_ca", errBootstrapManifest)
	}
	if m.HTTP == nil && (len(m.MCP)+len(m.A2A) > 0 || m.A2AOperator != nil || m.Push != nil || m.InventoryPath != "") || m.HTTP != nil && !m.HTTP.plan(dir) {
		return fmt.Errorf("%w: Gateway HTTP routes require a TLS listener", errBootstrapManifest)
	}
	occupied := make(map[string]struct{}, len(m.MCP)+len(m.A2A))
	add := func(path, namespace, id string) bool {
		_, duplicate := occupied[path]
		if duplicate || !input.ValidRoute(path) || !identity.ValidNamespace(namespace) || gateway.ValidateID(id) != nil {
			return false
		}
		occupied[path] = struct{}{}
		return true
	}
	for path, r := range m.MCP {
		if !add(path, r.Namespace, r.VirtualServerID) {
			return fmt.Errorf("%w: invalid Gateway MCP route", errBootstrapManifest)
		}
	}
	for path, r := range m.A2A {
		if !add(path, r.Namespace, r.CapabilityID) {
			return fmt.Errorf("%w: invalid Gateway A2A route", errBootstrapManifest)
		}
	}
	if path := m.InventoryPath; path != "" {
		if _, duplicate := occupied[path]; duplicate || !a2ahttp.ExactVerificationPath(path) {
			return fmt.Errorf("%w: invalid or duplicate gateway.inventory_path", errBootstrapManifest)
		}
		occupied[path] = struct{}{}
	}
	for namespace, targets := range m.Cards {
		if !identity.ValidNamespace(namespace) {
			return fmt.Errorf("%w: invalid Gateway Card namespace", errBootstrapManifest)
		}
		for id, target := range targets {
			if gateway.ValidateID(id) != nil || target.Validate() != nil || !strings.HasPrefix(target.CardURL, "https://") {
				return fmt.Errorf("%w: invalid Gateway Card target", errBootstrapManifest)
			}
			for _, endpoint := range target.ApprovedEndpoints {
				if !strings.HasPrefix(endpoint, "https://") {
					return fmt.Errorf("%w: Gateway Card endpoint requires HTTPS", errBootstrapManifest)
				}
			}
		}
	}
	if m.Push != nil {
		var err error
		m.push, err = m.Push.plan(dir, m.A2A, occupied)
		if err != nil {
			return err
		}
	}
	routes := &config.GatewayRoutes{MCP: m.MCP, A2A: m.A2A, A2ACardTargets: m.Cards, A2AOperator: m.A2AOperator, InventoryPath: m.InventoryPath}
	if err := routes.ValidateA2AOperator(occupied); err != nil {
		return fmt.Errorf("%w: %s", errBootstrapManifest, err)
	}
	bindings, err := planBootstrapCommandBindings(m.WorkspaceCommandBindings)
	if err != nil {
		return err
	}
	if err := planBootstrapRuntimeFiles(dir, m.RegisteredRuntimes, m.RuntimeCredentials); err != nil {
		return err
	}
	m.UpstreamCA = input.ResolvePath(dir, m.UpstreamCA)
	plan.GatewayRoutes = routes
	plan.Gateway = &config.GatewayReady{WorkspaceBindings: bindings}
	return nil
}

func (m *bootstrapGatewayManifest) preflight(plan *Ready, keys *bootstrapTLSKeys) error {
	ready := plan.Gateway
	var err error
	ready.Roots, err = bootstrapRoots(m.UpstreamCA)
	if err != nil {
		return fmt.Errorf("gateway.upstream_ca: %w", err)
	}
	if m.HTTP != nil {
		ready.HTTP, err = m.HTTP.preflight(keys)
		if err != nil {
			return fmt.Errorf("gateway.http: %w", err)
		}
	}
	if m.push != nil {
		ready.Push, err = m.push.preflight()
		if err != nil {
			return fmt.Errorf("gateway.a2a_push: %w", err)
		}
	}
	plan.Runtimes, err = preflightBootstrapRuntimes(m.RegisteredRuntimes, m.RuntimeCredentials, ready.WorkspaceBindings)
	return err
}
