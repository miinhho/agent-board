package app

import (
	"crypto/x509"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

type bootstrapGatewayManifest struct {
	Database                 bootstrapDatabase            `json:"database"`
	HTTP                     *bootstrapTLSListener        `json:"http"`
	UpstreamCA               string                       `json:"upstream_ca"`
	MCP                      map[string]mcpRoute          `json:"mcp_paths"`
	A2A                      map[string]a2aRoute          `json:"a2a_paths"`
	Cards                    gateway.CardTargets          `json:"a2a_card_targets"`
	A2AOperator              *a2aOperatorSettings         `json:"a2a_operator"`
	Push                     *bootstrapPushManifest       `json:"a2a_push"`
	WorkspaceCommandBindings []toolruntime.Binding        `json:"workspace_command_bindings"`
	RegisteredRuntimes       []registeredRuntimeSettings  `json:"registered_runtimes"`
	RuntimeCredentials       map[string]toolruntime.Grant `json:"runtime_credentials"`
}

type bootstrapGatewayPlan struct {
	upstreamCA         string
	http               *bootstrapTLSListener
	routes             gatewaySettings
	push               *bootstrapPushPlan
	workspaceBindings  map[commandApprovalKey]struct{}
	registeredRuntimes []registeredRuntimeSettings
	runtimeCredentials map[string]toolruntime.Grant
}

type bootstrapGatewayReady struct {
	http              bootstrapListenerReady
	roots             *x509.CertPool
	routes            gatewaySettings
	push              *bootstrapPushReady
	workspaceBindings map[commandApprovalKey]struct{}
	runtimes          []resolvedRuntime
}

func (m *bootstrapGatewayManifest) plan(dir string) (*bootstrapGatewayPlan, error) {
	if !validBootstrapFilePath(m.UpstreamCA) {
		return nil, fmt.Errorf("%w: gateway.upstream_ca", errBootstrapManifest)
	}
	if m.HTTP == nil && (len(m.MCP)+len(m.A2A) > 0 || m.A2AOperator != nil || m.Push != nil) || m.HTTP != nil && !m.HTTP.plan(dir) {
		return nil, fmt.Errorf("%w: Gateway HTTP routes require a TLS listener", errBootstrapManifest)
	}
	occupied := make(map[string]struct{}, len(m.MCP)+len(m.A2A))
	add := func(path, namespace, id string) bool {
		_, duplicate := occupied[path]
		if duplicate || !validRoute(path) || !identity.ValidNamespace(namespace) || gateway.ValidateID(id) != nil {
			return false
		}
		occupied[path] = struct{}{}
		return true
	}
	for path, r := range m.MCP {
		if !add(path, r.Namespace, r.VirtualServerID) {
			return nil, fmt.Errorf("%w: invalid Gateway MCP route", errBootstrapManifest)
		}
	}
	for path, r := range m.A2A {
		if !add(path, r.Namespace, r.CapabilityID) {
			return nil, fmt.Errorf("%w: invalid Gateway A2A route", errBootstrapManifest)
		}
	}
	for namespace, targets := range m.Cards {
		if !identity.ValidNamespace(namespace) {
			return nil, fmt.Errorf("%w: invalid Gateway Card namespace", errBootstrapManifest)
		}
		for id, target := range targets {
			if gateway.ValidateID(id) != nil || target.Validate() != nil || !strings.HasPrefix(target.CardURL, "https://") {
				return nil, fmt.Errorf("%w: invalid Gateway Card target", errBootstrapManifest)
			}
			for _, endpoint := range target.ApprovedEndpoints {
				if !strings.HasPrefix(endpoint, "https://") {
					return nil, fmt.Errorf("%w: Gateway Card endpoint requires HTTPS", errBootstrapManifest)
				}
			}
		}
	}
	var push *bootstrapPushPlan
	if m.Push != nil {
		var err error
		push, err = m.Push.plan(dir, m.A2A, occupied)
		if err != nil {
			return nil, err
		}
	}
	routes := gatewaySettings{MCP: m.MCP, A2A: m.A2A, A2ACardTargets: m.Cards, A2AOperator: m.A2AOperator}
	if err := routes.validateA2AOperator(occupied); err != nil {
		return nil, fmt.Errorf("%w: %s", errBootstrapManifest, err)
	}
	bindings, err := planBootstrapCommandBindings(m.WorkspaceCommandBindings)
	if err != nil {
		return nil, err
	}
	if err := planBootstrapRuntimeFiles(dir, m.RegisteredRuntimes, m.RuntimeCredentials); err != nil {
		return nil, err
	}
	return &bootstrapGatewayPlan{
		upstreamCA: resolvePath(dir, m.UpstreamCA), http: m.HTTP, routes: routes, push: push,
		workspaceBindings: bindings, registeredRuntimes: m.RegisteredRuntimes, runtimeCredentials: m.RuntimeCredentials,
	}, nil
}

func (p *bootstrapGatewayPlan) preflight(keys *bootstrapTLSKeys) (*bootstrapGatewayReady, error) {
	roots, err := bootstrapRoots(p.upstreamCA)
	if err != nil {
		return nil, fmt.Errorf("gateway.upstream_ca: %w", err)
	}
	ready := &bootstrapGatewayReady{roots: roots, routes: p.routes, workspaceBindings: p.workspaceBindings}
	if p.http != nil {
		ready.http, err = p.http.preflight(keys)
		if err != nil {
			return nil, fmt.Errorf("gateway.http: %w", err)
		}
	}
	if p.push != nil {
		ready.push, err = p.push.preflight()
		if err != nil {
			return nil, fmt.Errorf("gateway.a2a_push: %w", err)
		}
	}
	ready.runtimes, err = preflightBootstrapRuntimes(p.registeredRuntimes, p.runtimeCredentials, p.workspaceBindings)
	if err != nil {
		return nil, err
	}
	return ready, nil
}
