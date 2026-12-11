package app

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"slices"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

// This role belongs to the versioned bootstrap contract, not the legacy CLI.
const bootstrapAccessRole Role = "access"

type bootstrapAccessManifest struct {
	AuthorityID       string                     `json:"authority_id"`
	Database          *bootstrapSQLite           `json:"database"`
	Address           *string                    `json:"address"`
	CA                *string                    `json:"ca"`
	Clients           map[Role]bootstrapKeyPair  `json:"clients"`
	InboxDecision     *bootstrapDecisionManifest `json:"inbox_decision"`
	InboxServerCert   *string                    `json:"inbox_server_cert"`
	WorkspaceDecision *bootstrapDecisionManifest `json:"workspace_decision"`
	WorkspacePeer     *bootstrapPeerManifest     `json:"workspace_peer"`
	ExecutionDecision *bootstrapDecisionManifest `json:"execution_decision"`
	ExecutionPeer     *bootstrapPeerManifest     `json:"execution_peer"`
	GatewayDecision   *bootstrapDecisionManifest `json:"gateway_decision"`
	GatewayPeer       *bootstrapPeerManifest     `json:"gateway_peer"`
}

type bootstrapAccessPlan struct {
	authorityID                                                          string
	database                                                             string
	remote                                                               *bootstrapAccessRemotePlan
	inboxDecision, workspaceDecision, executionDecision, gatewayDecision *bootstrapDecisionPlan
}

type bootstrapAccessRemotePlan struct {
	target, serverName, ca                    string
	inboxServerCert                           string
	clients                                   map[Role]bootstrapKeyPair
	workspacePeer, executionPeer, gatewayPeer *bootstrapAccessPeer
}

type bootstrapAccessPeer struct {
	target, serverName, ca, serverCert string
}

type bootstrapAccessReady struct {
	authorityID                                                          string
	database                                                             string
	target                                                               string
	clients                                                              map[Role]*tls.Config
	inboxDecision, workspaceDecision, executionDecision, gatewayDecision *bootstrapDecisionReady
	workspaceTarget, executionTarget, gatewayTarget                      string
}

func (m bootstrapAccessManifest) plan(dir string, roles []string, listener *bootstrapKeyPair, managedWorkspace bool) (bootstrapAccessPlan, error) {
	if !validBootstrapHexID(m.AuthorityID) {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: access.authority_id", errBootstrapManifest)
	}
	if slices.Contains(roles, string(bootstrapAccessRole)) {
		if m.Database == nil || m.Address != nil || m.CA != nil || m.Clients != nil || m.InboxServerCert != nil ||
			m.WorkspacePeer != nil || m.ExecutionPeer != nil || m.GatewayPeer != nil {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: selected Access requires a SQLite database and no split-client settings", errBootstrapManifest)
		}
		database, err := m.Database.plan(dir, bootstrapAccessRole)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		inboxDecision, err := m.InboxDecision.plan(dir, Inbox)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		workspaceDecision, err := m.WorkspaceDecision.plan(dir, Workspace)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		executionDecision, err := m.ExecutionDecision.plan(dir, Execution)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		gatewayDecision, err := m.GatewayDecision.plan(dir, Gateway)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		return bootstrapAccessPlan{authorityID: m.AuthorityID, database: database, inboxDecision: inboxDecision,
			workspaceDecision: workspaceDecision, executionDecision: executionDecision, gatewayDecision: gatewayDecision}, nil
	}
	needsShared := slices.Contains(roles, string(Inbox)) || slices.Contains(roles, string(Workspace)) && !managedWorkspace
	execution := slices.Contains(roles, string(Execution))
	gateway := slices.Contains(roles, string(Gateway))
	if needsShared != (m.Address != nil) || needsShared != (m.CA != nil) ||
		managedWorkspace != (m.WorkspacePeer != nil) || execution != (m.ExecutionPeer != nil) ||
		gateway != (m.GatewayPeer != nil) || m.Database != nil ||
		m.InboxDecision != nil || m.WorkspaceDecision != nil || m.ExecutionDecision != nil || m.GatewayDecision != nil || len(m.Clients) != len(roles) {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: split Access requires only the selected role peers and one client key pair per role", errBootstrapManifest)
	}
	remote := bootstrapAccessRemotePlan{clients: m.Clients}
	if needsShared {
		target, secure, err := peerTarget(*m.Address)
		if err != nil || !secure || !validBootstrapFilePath(*m.CA) {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: split Access requires a TLS address and CA", errBootstrapManifest)
		}
		remote.target = target
		remote.serverName, _, _ = net.SplitHostPort(target)
		remote.ca = resolvePath(dir, *m.CA)
	}
	peers := [...]struct {
		role     Role
		manifest *bootstrapPeerManifest
		plan     **bootstrapAccessPeer
	}{
		{Workspace, m.WorkspacePeer, &remote.workspacePeer},
		{Execution, m.ExecutionPeer, &remote.executionPeer},
		{Gateway, m.GatewayPeer, &remote.gatewayPeer},
	}
	for i, peer := range peers {
		if peer.manifest == nil {
			continue
		}
		plan, err := peer.manifest.plan(dir)
		if err != nil {
			return bootstrapAccessPlan{}, fmt.Errorf("access.%s_peer: %w", peer.role, err)
		}
		clash := remote.target != "" && listenConflict(remote.target, plan.target)
		for _, prior := range peers[:i] {
			if other := *prior.plan; other != nil && listenConflict(other.target, plan.target) {
				clash = true
			}
		}
		if clash {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.%s_peer requires a distinct TLS address", errBootstrapManifest, peer.role)
		}
		*peer.plan = plan
	}
	if m.InboxServerCert != nil {
		if !slices.Contains(roles, string(Inbox)) || !validBootstrapFilePath(*m.InboxServerCert) {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.inbox_server_cert requires a split Inbox role and exact certificate path", errBootstrapManifest)
		}
		remote.inboxServerCert = resolvePath(dir, *m.InboxServerCert)
	}
	seen := make(map[vault.EntryID]bool, len(roles)+1)
	if listener != nil {
		seen[listener.KeyRef.ID] = true
	}
	for _, name := range roles {
		role := Role(name)
		client := m.Clients[role]
		if !client.plan(dir, vault.TLSPrivateKey) || seen[client.KeyRef.ID] {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.clients.%s requires a distinct client key pair", errBootstrapManifest, role)
		}
		seen[client.KeyRef.ID] = true
		m.Clients[role] = client
	}
	return bootstrapAccessPlan{authorityID: m.AuthorityID, remote: &remote}, nil
}

func (p bootstrapAccessPlan) preflight(snapshot bootstrapSecretResolver, roles []string, in bootstrapInputs, keys *bootstrapTLSKeys) (bootstrapAccessReady, error) {
	ready := bootstrapAccessReady{authorityID: p.authorityID, database: p.database}
	if p.remote == nil {
		decision, err := p.inboxDecision.preflight(snapshot, in.inboxDecisionCert, in.inboxClientCA, in.inboxClientLeaf, keys)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access.inbox_decision: %w", err)
		}
		ready.inboxDecision = decision
		workspaceDecision, err := p.workspaceDecision.preflight(snapshot, in.workspaceDecisionCert, in.workspaceClientCA, in.workspaceClientLeaf, keys)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access.workspace_decision: %w", err)
		}
		ready.workspaceDecision = workspaceDecision
		ready.executionDecision, err = p.executionDecision.preflight(snapshot, in.executionDecisionCert, in.executionAccessClientCA, in.executionAccessClientLeaf, keys)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access.execution_decision: %w", err)
		}
		ready.gatewayDecision, err = p.gatewayDecision.preflight(snapshot, in.gatewayDecisionCert, in.gatewayAccessClientCA, in.gatewayAccessClientLeaf, keys)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access.gateway_decision: %w", err)
		}
		return ready, nil
	}
	var sharedRoots *x509.CertPool
	if p.remote.target != "" {
		var err error
		sharedRoots, err = bootstrapRoots(in.accessCA)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access CA: %w", err)
		}
	}
	ready.target = p.remote.target
	ready.clients = make(map[Role]*tls.Config, len(roles))
	var verifyInboxServer func(tls.ConnectionState) error
	if p.remote.inboxServerCert != "" {
		leaf, err := bootstrapPeerLeaf(in.inboxServerLeaf, sharedRoots, p.remote.serverName, x509.ExtKeyUsageServerAuth)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access.inbox_server_cert: %w", err)
		}
		if err := keys.add(leaf); err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access.inbox_server_cert: %w", err)
		}
		verifyInboxServer = bootstrapVerifyPeerLeaf(leaf)
	}
	for _, name := range roles {
		role := Role(name)
		cert, err := bootstrapCertificate(snapshot, p.remote.clients[role], in.accessCerts[role], x509.ExtKeyUsageClientAuth)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access client TLS for %s: %w", role, err)
		}
		if err := keys.add(cert.Leaf); err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access client TLS for %s: %w", role, err)
		}
		config := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: sharedRoots, ServerName: p.remote.serverName, MinVersion: tls.VersionTLS12}
		switch {
		case role == Inbox:
			config.VerifyConnection = verifyInboxServer
		case role == Workspace && p.remote.workspacePeer != nil:
			config, err = p.remote.workspacePeer.preflight(in.workspaceServerCA, in.workspaceServerLeaf, keys)
			if err != nil {
				return bootstrapAccessReady{}, fmt.Errorf("access.workspace_peer: %w", err)
			}
			config.Certificates = []tls.Certificate{cert}
			ready.workspaceTarget = p.remote.workspacePeer.target
		case role == Execution:
			config, err = p.remote.executionPeer.preflight(in.executionAccessCA, in.executionAccessLeaf, keys)
			if err != nil {
				return bootstrapAccessReady{}, fmt.Errorf("access.execution_peer: %w", err)
			}
			config.Certificates = []tls.Certificate{cert}
			ready.executionTarget = p.remote.executionPeer.target
		case role == Gateway:
			config, err = p.remote.gatewayPeer.preflight(in.gatewayAccessCA, in.gatewayAccessLeaf, keys)
			if err != nil {
				return bootstrapAccessReady{}, fmt.Errorf("access.gateway_peer: %w", err)
			}
			config.Certificates = []tls.Certificate{cert}
			ready.gatewayTarget = p.remote.gatewayPeer.target
		}
		ready.clients[role] = config
	}
	return ready, nil
}
