package manifest

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
)

const registeredGrantPurpose = "registered_runtime"

type bootstrapRegisteredWorkspacePeer struct {
	Peer         *bootstrapPeerManifest           `json:"peer"`
	TLS          bootstrapKeyPair                 `json:"tls"`
	WorkloadID   string                           `json:"workload_id"`
	BearerFile   string                           `json:"bearer_file"`
	GrantKeyFile string                           `json:"grant_key_file"`
	Routes       []config.RegisteredRouteSettings `json:"routes"`

	peer   *bootstrapAccessPeer
	routes []config.RegisteredRoute
}

type bootstrapRegisteredRuntimeListener struct {
	Receiver           *bootstrapDecisionManifest         `json:"receiver"`
	WorkloadID         string                             `json:"workload_id"`
	GrantKeyFile       string                             `json:"grant_key_file"`
	RegisteredRuntimes []config.RegisteredRuntimeSettings `json:"registered_runtimes"`
	RuntimeCredentials map[string]catalog.Grant           `json:"runtime_credentials"`
}

func (p *manifestPreparation) planRegisteredRuntimes(dir string, listeners []*bootstrapTLSListener) error {
	m := p.input
	var targetCount int
	if m.Gateway != nil {
		split := m.Gateway.RegisteredWorkspace
		legacy := m.Gateway.RegisteredRuntimes != nil || m.Gateway.RuntimeCredentials != nil
		if legacy && (m.Workspace == nil || split != nil) || split != nil && m.Workspace != nil {
			return fmt.Errorf("%w: Gateway registered runtimes require exactly one joined or split Workspace topology", errBootstrapManifest)
		}
		if legacy && len(m.Gateway.RegisteredRuntimes) == 0 && len(m.Gateway.RuntimeCredentials) != 0 {
			return fmt.Errorf("%w: orphan gateway.runtime_credentials", errBootstrapManifest)
		}
		if split != nil {
			return split.plan(dir, p, listeners)
		}
		targetCount = len(m.Gateway.RegisteredRuntimes)
	}
	if m.Workspace != nil && m.Workspace.RegisteredListener != nil {
		listener := m.Workspace.RegisteredListener
		if m.Gateway != nil || listener.Receiver == nil || len(listener.RegisteredRuntimes) == 0 ||
			!validRegisteredWorkload(listener.WorkloadID) || !resolveBootstrapFile(dir, &listener.GrantKeyFile) {
			return fmt.Errorf("%w: workspace.registered_listener requires a split Gateway, receiver, workload, grant key and runtimes", errBootstrapManifest)
		}
		receiver, err := listener.Receiver.plan(dir, config.Gateway)
		if err != nil {
			return fmt.Errorf("workspace.registered_listener.receiver: %w", err)
		}
		if m.Execution != nil && config.ListenConflict(receiver.listener.GRPC, m.Execution.ControlAddress) {
			return fmt.Errorf("%w: workspace.registered_listener.receiver requires a dedicated address", errBootstrapManifest)
		}
		p.registeredListener = receiver
		return planBootstrapRuntimeFiles(dir, "workspace.registered_listener", listener.RegisteredRuntimes, listener.RuntimeCredentials,
			p.registeredTargets(len(listener.RegisteredRuntimes)))
	}
	if targetCount > 0 {
		return planBootstrapRuntimeFiles(dir, "gateway", m.Gateway.RegisteredRuntimes, m.Gateway.RuntimeCredentials, p.registeredTargets(targetCount))
	}
	return nil
}

func (p *manifestPreparation) registeredTargets(extra int) map[gateway.CommandTarget]struct{} {
	targets := make(map[gateway.CommandTarget]struct{}, len(p.ready.WorkspaceCommands)+extra)
	for target := range p.ready.WorkspaceCommands {
		targets[target] = struct{}{}
	}
	return targets
}

func (m *bootstrapRegisteredWorkspacePeer) plan(dir string, p *manifestPreparation, listeners []*bootstrapTLSListener) error {
	if m.Peer == nil || !m.TLS.plan(dir) || !validRegisteredWorkload(m.WorkloadID) ||
		!resolveBootstrapFile(dir, &m.BearerFile) || !resolveBootstrapFile(dir, &m.GrantKeyFile) ||
		m.BearerFile == m.GrantKeyFile || len(m.Routes) == 0 {
		return fmt.Errorf("%w: gateway.registered_workspace requires a peer, dedicated TLS client, workload, bearer, grant key and routes", errBootstrapManifest)
	}
	peer, err := m.Peer.plan(dir)
	if err != nil {
		return fmt.Errorf("gateway.registered_workspace.peer: %w", err)
	}
	for _, listener := range listeners {
		if listener != nil && (listener.TLS.KeyFile == m.TLS.KeyFile || config.ListenConflict(listener.GRPC, peer.target)) {
			return fmt.Errorf("%w: gateway.registered_workspace requires a dedicated address and TLS client key", errBootstrapManifest)
		}
	}
	if remote := p.access.remote; remote != nil {
		for _, client := range remote.clients {
			if client.KeyFile == m.TLS.KeyFile {
				return fmt.Errorf("%w: gateway.registered_workspace requires a dedicated TLS client key", errBootstrapManifest)
			}
		}
		if config.ListenConflict(remote.target, peer.target) || registeredPeerConflict(peer.target, remote.workspacePeer, remote.executionPeer, remote.gatewayPeer) {
			return fmt.Errorf("%w: gateway.registered_workspace.peer requires a dedicated address", errBootstrapManifest)
		}
	}
	if e := p.input.Execution; e != nil && (registeredPeerConflict(peer.target, e.workspace, e.inbox) ||
		config.ListenConflict(e.ControlAddress, peer.target) || e.WorkspaceClient != nil && e.WorkspaceClient.KeyFile == m.TLS.KeyFile) {
		return fmt.Errorf("%w: gateway.registered_workspace requires a dedicated address and TLS client key", errBootstrapManifest)
	}
	targets := p.registeredTargets(len(m.Routes))
	m.peer = peer
	m.routes = make([]config.RegisteredRoute, 0, len(m.Routes))
	for i, item := range m.Routes {
		route, err := item.Compile()
		if err != nil {
			return fmt.Errorf("%w: gateway.registered_workspace.routes entry %d: %w", errBootstrapManifest, i+1, err)
		}
		if err := addRegisteredTarget(targets, route.Policy.Target); err != nil {
			return err
		}
		m.routes = append(m.routes, route)
	}
	return nil
}

func registeredPeerConflict(target string, peers ...*bootstrapAccessPeer) bool {
	for _, peer := range peers {
		if peer != nil && config.ListenConflict(target, peer.target) {
			return true
		}
	}
	return false
}

func validRegisteredWorkload(workload string) bool {
	return (identity.Principal{Kind: identity.Workload, SubjectID: workload}).Valid()
}

func (p *manifestPreparation) preflightRegisteredRuntimes(keys *bootstrapTLSKeys) error {
	m, ready := p.input, &p.ready
	if m.Gateway != nil {
		if split := m.Gateway.RegisteredWorkspace; split != nil {
			gateway, err := split.preflight(p.access.authorityID, keys)
			if err != nil {
				return fmt.Errorf("gateway.registered_workspace: %w", err)
			}
			ready.RegisteredGateway = gateway
			return nil
		}
		var err error
		ready.Runtimes, err = preflightBootstrapRuntimes("gateway", m.Gateway.RegisteredRuntimes, m.Gateway.RuntimeCredentials)
		return err
	}
	if p.registeredListener == nil {
		return nil
	}
	listener := m.Workspace.RegisteredListener
	receiver, err := p.registeredListener.preflight(keys)
	if err != nil {
		return fmt.Errorf("workspace.registered_listener.receiver: %w", err)
	}
	grant, err := loadRegisteredGrant(listener.GrantKeyFile, p.access.authorityID)
	if err != nil {
		return fmt.Errorf("workspace.registered_listener.grant_key_file: %w", err)
	}
	ready.Runtimes, err = preflightBootstrapRuntimes("workspace.registered_listener", listener.RegisteredRuntimes, listener.RuntimeCredentials)
	if err != nil {
		return err
	}
	ready.RegisteredWorkspace = &config.RegisteredWorkspaceReady{Receiver: receiver, WorkloadID: listener.WorkloadID, Grant: grant}
	return nil
}

func (m *bootstrapRegisteredWorkspacePeer) preflight(authority string, keys *bootstrapTLSKeys) (*config.RegisteredGatewayReady, error) {
	var bearer struct {
		AuthorityID string `json:"authority_id"`
		WorkloadID  string `json:"workload_id"`
		Bearer      string `json:"bearer"`
	}
	if err := decodeBootstrapSecret(m.BearerFile, &bearer); err != nil {
		return nil, fmt.Errorf("bearer_file: %w", err)
	}
	if bearer.AuthorityID != authority || bearer.WorkloadID != m.WorkloadID || len(bearer.Bearer) > 256 || auth.ValidateBearerToken(bearer.Bearer) != nil {
		return nil, errors.New("registered workload credential does not match its enrollment")
	}
	grant, err := loadRegisteredGrant(m.GrantKeyFile, authority)
	if err != nil {
		return nil, fmt.Errorf("grant_key_file: %w", err)
	}
	peerTLS, err := m.peer.preflight(keys)
	if err != nil {
		return nil, fmt.Errorf("peer: %w", err)
	}
	client, err := bootstrapCertificate(m.TLS, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	if err := keys.add(client.Leaf); err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	peerTLS.Certificates = []tls.Certificate{client}
	return &config.RegisteredGatewayReady{Target: m.peer.target, TLS: peerTLS, WorkloadID: m.WorkloadID,
		Bearer: bearer.Bearer, Grant: grant, Routes: m.routes}, nil
}

func loadRegisteredGrant(path, authority string) (*auth.RegisteredRuntimeGrant, error) {
	key, err := loadBootstrapGrantKey(path, authority, registeredGrantPurpose)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return auth.NewRegisteredRuntimeGrant(authority, key)
}
