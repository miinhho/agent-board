package manifest

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"slices"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
)

type bootstrapAccessManifest struct {
	AuthorityID          string                           `json:"authority_id"`
	Database             *bootstrapDatabase               `json:"database"`
	Address              *string                          `json:"address"`
	CA                   *string                          `json:"ca"`
	Clients              map[config.Role]bootstrapKeyPair `json:"clients"`
	InboxDecision        *bootstrapDecisionManifest       `json:"inbox_decision"`
	InboxServerCert      *string                          `json:"inbox_server_cert"`
	WorkspaceDecision    *bootstrapDecisionManifest       `json:"workspace_decision"`
	WorkspacePeer        *bootstrapPeerManifest           `json:"workspace_peer"`
	ExecutionDecision    *bootstrapDecisionManifest       `json:"execution_decision"`
	ExecutionPeer        *bootstrapPeerManifest           `json:"execution_peer"`
	GatewayDecision      *bootstrapDecisionManifest       `json:"gateway_decision"`
	GatewayPeer          *bootstrapPeerManifest           `json:"gateway_peer"`
	GatewayInventoryOIDC *bootstrapInventoryOIDC          `json:"gateway_inventory_oidc"`
}

type bootstrapInventoryOIDC struct {
	Issuer   string            `json:"issuer"`
	Audience string            `json:"audience"`
	ClientID string            `json:"client_id"`
	JWKSURL  string            `json:"jwks_url"`
	Subjects map[string]string `json:"subjects"`
	CA       string            `json:"ca"`
}

func (m *bootstrapInventoryOIDC) prepare(dir string) (*access.InventoryVerifier, error) {
	if m == nil {
		return nil, nil
	}
	var roots *x509.CertPool
	if m.CA != "" {
		var err error
		roots, err = bootstrapRoots(input.ResolvePath(dir, m.CA))
		if err != nil {
			return nil, fmt.Errorf("%w: access.gateway_inventory_oidc.ca: %w", errBootstrapManifest, err)
		}
	}
	out, err := access.NewInventoryVerifier(m.Issuer, m.Audience, m.ClientID, m.JWKSURL, m.Subjects, roots)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid access.gateway_inventory_oidc", errBootstrapManifest)
	}
	return out, nil
}

type bootstrapAccessPlan struct {
	authorityID                                                          string
	remote                                                               *bootstrapAccessRemotePlan
	inboxDecision, workspaceDecision, executionDecision, gatewayDecision *bootstrapDecisionPlan
	gatewayInventoryOIDC                                                 *access.InventoryVerifier
}

type bootstrapAccessRemotePlan struct {
	target, serverName, ca                    string
	inboxServerCert                           string
	clients                                   map[config.Role]bootstrapKeyPair
	workspacePeer, executionPeer, gatewayPeer *bootstrapAccessPeer
}

func (m bootstrapAccessManifest) plan(dir string, roles []string, listenerKey string, hasWorkspace bool) (bootstrapAccessPlan, error) {
	if !validBootstrapHexID(m.AuthorityID) {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: access.authority_id", errBootstrapManifest)
	}
	if slices.Contains(roles, string(config.Access)) {
		if m.Database == nil || m.Address != nil || m.CA != nil || m.Clients != nil || m.InboxServerCert != nil ||
			m.WorkspacePeer != nil || m.ExecutionPeer != nil || m.GatewayPeer != nil {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: selected Access requires a database and no split-client settings", errBootstrapManifest)
		}
		inboxDecision, err := m.InboxDecision.plan(dir, config.Inbox)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		workspaceDecision, err := m.WorkspaceDecision.plan(dir, config.Workspace)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		executionDecision, err := m.ExecutionDecision.plan(dir, config.Execution)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		gatewayDecision, err := m.GatewayDecision.plan(dir, config.Gateway)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		if m.GatewayInventoryOIDC != nil && !slices.Contains(roles, string(config.Gateway)) && gatewayDecision == nil {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.gateway_inventory_oidc requires a joined Gateway or Gateway decision listener", errBootstrapManifest)
		}
		inventory, err := m.GatewayInventoryOIDC.prepare(dir)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		return bootstrapAccessPlan{authorityID: m.AuthorityID, inboxDecision: inboxDecision,
			workspaceDecision: workspaceDecision, executionDecision: executionDecision, gatewayDecision: gatewayDecision, gatewayInventoryOIDC: inventory}, nil
	}
	needsShared := slices.Contains(roles, string(config.Inbox))
	execution := slices.Contains(roles, string(config.Execution))
	gateway := slices.Contains(roles, string(config.Gateway))
	if needsShared != (m.Address != nil) || needsShared != (m.CA != nil) ||
		hasWorkspace != (m.WorkspacePeer != nil) || execution != (m.ExecutionPeer != nil) ||
		gateway != (m.GatewayPeer != nil) || m.Database != nil ||
		m.InboxDecision != nil || m.WorkspaceDecision != nil || m.ExecutionDecision != nil || m.GatewayDecision != nil ||
		m.GatewayInventoryOIDC != nil || len(m.Clients) != len(roles) {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: split Access requires only the selected role peers and one client key pair per role", errBootstrapManifest)
	}
	remote := bootstrapAccessRemotePlan{clients: m.Clients}
	if needsShared {
		target, secure, err := config.PeerTarget(*m.Address)
		if err != nil || !secure || !validBootstrapFilePath(*m.CA) {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: split Access requires a TLS address and CA", errBootstrapManifest)
		}
		remote.target = target
		remote.serverName, _, _ = net.SplitHostPort(target)
		remote.ca = input.ResolvePath(dir, *m.CA)
	}
	peers := [...]struct {
		role     config.Role
		manifest *bootstrapPeerManifest
		plan     **bootstrapAccessPeer
	}{
		{config.Workspace, m.WorkspacePeer, &remote.workspacePeer},
		{config.Execution, m.ExecutionPeer, &remote.executionPeer},
		{config.Gateway, m.GatewayPeer, &remote.gatewayPeer},
	}
	for i, peer := range peers {
		if peer.manifest == nil {
			continue
		}
		plan, err := peer.manifest.plan(dir)
		if err != nil {
			return bootstrapAccessPlan{}, fmt.Errorf("access.%s_peer: %w", peer.role, err)
		}
		clash := remote.target != "" && config.ListenConflict(remote.target, plan.target)
		for _, prior := range peers[:i] {
			if other := *prior.plan; other != nil && config.ListenConflict(other.target, plan.target) {
				clash = true
			}
		}
		if clash {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.%s_peer requires a distinct TLS address", errBootstrapManifest, peer.role)
		}
		*peer.plan = plan
	}
	if (m.InboxServerCert != nil) != needsShared {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: split Inbox requires access.inbox_server_cert", errBootstrapManifest)
	}
	if m.InboxServerCert != nil {
		if !validBootstrapFilePath(*m.InboxServerCert) {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.inbox_server_cert requires a split Inbox role and exact certificate path", errBootstrapManifest)
		}
		remote.inboxServerCert = input.ResolvePath(dir, *m.InboxServerCert)
	}
	seen := make(map[string]bool, len(roles)+1)
	seen[listenerKey] = true
	for _, name := range roles {
		role := config.Role(name)
		client := m.Clients[role]
		if !client.plan(dir) || seen[client.KeyFile] {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.clients.%s requires a distinct client key pair", errBootstrapManifest, role)
		}
		seen[client.KeyFile] = true
		m.Clients[role] = client
	}
	return bootstrapAccessPlan{authorityID: m.AuthorityID, remote: &remote}, nil
}

func (p bootstrapAccessPlan) preflight(roles []string, keys *bootstrapTLSKeys) (config.AccessReady, error) {
	ready := config.AccessReady{AuthorityID: p.authorityID, GatewayInventoryOIDC: p.gatewayInventoryOIDC}
	if p.remote == nil {
		decision, err := p.inboxDecision.preflight(keys)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access.inbox_decision: %w", err)
		}
		ready.InboxDecision = decision
		workspaceDecision, err := p.workspaceDecision.preflight(keys)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access.workspace_decision: %w", err)
		}
		ready.WorkspaceDecision = workspaceDecision
		ready.ExecutionDecision, err = p.executionDecision.preflight(keys)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access.execution_decision: %w", err)
		}
		ready.GatewayDecision, err = p.gatewayDecision.preflight(keys)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access.gateway_decision: %w", err)
		}
		return ready, nil
	}
	var sharedRoots *x509.CertPool
	if p.remote.target != "" {
		var err error
		sharedRoots, err = bootstrapRoots(p.remote.ca)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access CA: %w", err)
		}
	}
	ready.Target = p.remote.target
	ready.Clients = make(map[config.Role]*tls.Config, len(roles))
	var verifyInboxServer func(tls.ConnectionState) error
	if p.remote.inboxServerCert != "" {
		leaf, err := bootstrapPeerLeaf(p.remote.inboxServerCert, sharedRoots, p.remote.serverName, x509.ExtKeyUsageServerAuth)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access.inbox_server_cert: %w", err)
		}
		if err := keys.add(leaf); err != nil {
			return config.AccessReady{}, fmt.Errorf("access.inbox_server_cert: %w", err)
		}
		verifyInboxServer = config.VerifyPeerLeaf(leaf)
	}
	for _, name := range roles {
		role := config.Role(name)
		cert, err := bootstrapCertificate(p.remote.clients[role], x509.ExtKeyUsageClientAuth)
		if err != nil {
			return config.AccessReady{}, fmt.Errorf("access client TLS for %s: %w", role, err)
		}
		if err := keys.add(cert.Leaf); err != nil {
			return config.AccessReady{}, fmt.Errorf("access client TLS for %s: %w", role, err)
		}
		clientTLS := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: sharedRoots, ServerName: p.remote.serverName, MinVersion: tls.VersionTLS12}
		switch {
		case role == config.Inbox:
			clientTLS.VerifyConnection = verifyInboxServer
		case role == config.Workspace && p.remote.workspacePeer != nil:
			clientTLS, err = p.remote.workspacePeer.preflight(keys)
			if err != nil {
				return config.AccessReady{}, fmt.Errorf("access.workspace_peer: %w", err)
			}
			clientTLS.Certificates = []tls.Certificate{cert}
			ready.WorkspaceTarget = p.remote.workspacePeer.target
		case role == config.Execution:
			clientTLS, err = p.remote.executionPeer.preflight(keys)
			if err != nil {
				return config.AccessReady{}, fmt.Errorf("access.execution_peer: %w", err)
			}
			clientTLS.Certificates = []tls.Certificate{cert}
			ready.ExecutionTarget = p.remote.executionPeer.target
		case role == config.Gateway:
			clientTLS, err = p.remote.gatewayPeer.preflight(keys)
			if err != nil {
				return config.AccessReady{}, fmt.Errorf("access.gateway_peer: %w", err)
			}
			clientTLS.Certificates = []tls.Certificate{cert}
			ready.GatewayTarget = p.remote.gatewayPeer.target
		}
		ready.Clients[role] = clientTLS
	}
	return ready, nil
}
