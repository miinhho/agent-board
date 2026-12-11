package app

import (
	"bytes"
	"io"
)

const (
	bootstrapPublicListener                  = "listener.cert"
	bootstrapPublicAccessCA                  = "access.ca"
	bootstrapPublicInbox                     = "access.client.inbox.cert"
	bootstrapPublicWork                      = "access.client.workspace.cert"
	bootstrapPublicProvider                  = "workspace.ca"
	bootstrapPublicOTLPCA                    = "telemetry.ca"
	bootstrapPublicOTLPCert                  = "telemetry.client.cert"
	bootstrapPublicInboxListener             = "listener.inbox.cert"
	bootstrapPublicInboxDecision             = "access.inbox-decision.cert"
	bootstrapPublicInboxClientCA             = "access.inbox-client.ca"
	bootstrapPublicInboxClientLeaf           = "access.inbox-client.cert"
	bootstrapPublicInboxServerLeaf           = "access.inbox-server.cert"
	bootstrapPublicWorkspaceListener         = "listener.workspace.cert"
	bootstrapPublicWorkspaceDecision         = "access.workspace-decision.cert"
	bootstrapPublicWorkspaceClientCA         = "access.workspace-client.ca"
	bootstrapPublicWorkspaceClientLeaf       = "access.workspace-client.cert"
	bootstrapPublicWorkspaceServerCA         = "access.workspace-server.ca"
	bootstrapPublicWorkspaceServerLeaf       = "access.workspace-server.cert"
	bootstrapPublicExecd                     = "workspace.execd.ca"
	bootstrapPublicExecutionListener         = "listener.execution.cert"
	bootstrapPublicExecutionDecision         = "access.execution-decision.cert"
	bootstrapPublicExecutionAccessClient     = "access.client.execution.cert"
	bootstrapPublicExecutionAccessClientCA   = "access.execution-client.ca"
	bootstrapPublicExecutionAccessClientLeaf = "access.execution-client.cert"
	bootstrapPublicExecutionAccessCA         = "access.execution-server.ca"
	bootstrapPublicExecutionAccessLeaf       = "access.execution-server.cert"
	bootstrapPublicWorkspaceExecution        = "workspace.execution-listener.cert"
	bootstrapPublicWorkspaceExecutionCA      = "workspace.execution-client.ca"
	bootstrapPublicWorkspaceExecutionLeaf    = "workspace.execution-client.cert"
	bootstrapPublicExecutionWorkspaceCA      = "execution.workspace-server.ca"
	bootstrapPublicExecutionWorkspaceLeaf    = "execution.workspace-server.cert"
	bootstrapPublicExecutionWorkspaceClient  = "execution.workspace-client.cert"
	bootstrapPublicExecutionInboxCA          = "execution.inbox-server.ca"
	bootstrapPublicExecutionInboxLeaf        = "execution.inbox-server.cert"
	bootstrapPublicGatewayListener           = "listener.gateway.cert"
	bootstrapPublicGatewayHTTP               = "gateway.http.cert"
	bootstrapPublicGatewayUpstreamCA         = "gateway.upstream.ca"
	bootstrapPublicGatewayDecision           = "access.gateway-decision.cert"
	bootstrapPublicGatewayAccessClient       = "access.client.gateway.cert"
	bootstrapPublicGatewayAccessClientCA     = "access.gateway-client.ca"
	bootstrapPublicGatewayAccessClientLeaf   = "access.gateway-client.cert"
	bootstrapPublicGatewayAccessCA           = "access.gateway-server.ca"
	bootstrapPublicGatewayAccessLeaf         = "access.gateway-server.cert"
	maxBootstrapPublicFiles                  = 40
)

type bootstrapPublicFile struct{ slot, path string }

func (p bootstrapPlan) publicFiles(files []bootstrapPublicFile) []bootstrapPublicFile {
	if p.listenerTLS != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicListener, p.listenerTLS.Cert})
	}
	if p.inboxListener != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicInboxListener, p.inboxListener.TLS.Cert})
	}
	if p.workspaceListener != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicWorkspaceListener, p.workspaceListener.TLS.Cert})
	}
	if p.executionListener != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicExecutionListener, p.executionListener.TLS.Cert})
	}
	if p.gatewayListener != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicGatewayListener, p.gatewayListener.TLS.Cert})
	}
	if p.gateway != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicGatewayUpstreamCA, p.gateway.upstreamCA})
		if p.gateway.http != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicGatewayHTTP, p.gateway.http.TLS.Cert})
		}
	}
	if decision := p.workspaceExecution; decision != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicWorkspaceExecution, decision.listener.TLS.Cert},
			bootstrapPublicFile{bootstrapPublicWorkspaceExecutionCA, decision.clientCA},
			bootstrapPublicFile{bootstrapPublicWorkspaceExecutionLeaf, decision.clientCert})
	}
	if decision := p.access.executionDecision; decision != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicExecutionDecision, decision.listener.TLS.Cert},
			bootstrapPublicFile{bootstrapPublicExecutionAccessClientCA, decision.clientCA},
			bootstrapPublicFile{bootstrapPublicExecutionAccessClientLeaf, decision.clientCert})
	}
	if decision := p.access.gatewayDecision; decision != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicGatewayDecision, decision.listener.TLS.Cert},
			bootstrapPublicFile{bootstrapPublicGatewayAccessClientCA, decision.clientCA},
			bootstrapPublicFile{bootstrapPublicGatewayAccessClientLeaf, decision.clientCert})
	}
	if decision := p.access.inboxDecision; decision != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicInboxDecision, decision.listener.TLS.Cert},
			bootstrapPublicFile{bootstrapPublicInboxClientCA, decision.clientCA},
			bootstrapPublicFile{bootstrapPublicInboxClientLeaf, decision.clientCert})
	}
	if decision := p.access.workspaceDecision; decision != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicWorkspaceDecision, decision.listener.TLS.Cert},
			bootstrapPublicFile{bootstrapPublicWorkspaceClientCA, decision.clientCA},
			bootstrapPublicFile{bootstrapPublicWorkspaceClientLeaf, decision.clientCert})
	}
	if access := p.access.remote; access != nil {
		if access.ca != "" {
			files = append(files, bootstrapPublicFile{bootstrapPublicAccessCA, access.ca})
		}
		if peer := access.workspacePeer; peer != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicWorkspaceServerCA, peer.ca},
				bootstrapPublicFile{bootstrapPublicWorkspaceServerLeaf, peer.serverCert})
		}
		if access.inboxServerCert != "" {
			files = append(files, bootstrapPublicFile{bootstrapPublicInboxServerLeaf, access.inboxServerCert})
		}
		if client, ok := access.clients[Inbox]; ok {
			files = append(files, bootstrapPublicFile{bootstrapPublicInbox, client.Cert})
		}
		if client, ok := access.clients[Workspace]; ok {
			files = append(files, bootstrapPublicFile{bootstrapPublicWork, client.Cert})
		}
		if peer := access.executionPeer; peer != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicExecutionAccessCA, peer.ca},
				bootstrapPublicFile{bootstrapPublicExecutionAccessLeaf, peer.serverCert},
				bootstrapPublicFile{bootstrapPublicExecutionAccessClient, access.clients[Execution].Cert})
		}
		if peer := access.gatewayPeer; peer != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicGatewayAccessCA, peer.ca},
				bootstrapPublicFile{bootstrapPublicGatewayAccessLeaf, peer.serverCert},
				bootstrapPublicFile{bootstrapPublicGatewayAccessClient, access.clients[Gateway].Cert})
		}
	}
	if p.workspace != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicProvider, p.workspace.ca})
		if p.workspace.execdCA != "" {
			files = append(files, bootstrapPublicFile{bootstrapPublicExecd, p.workspace.execdCA})
		}
	}
	if p.execution != nil {
		if peer := p.execution.workspace; peer != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicExecutionWorkspaceCA, peer.ca},
				bootstrapPublicFile{bootstrapPublicExecutionWorkspaceLeaf, peer.serverCert},
				bootstrapPublicFile{bootstrapPublicExecutionWorkspaceClient, p.execution.workspaceClient.Cert})
		}
		if peer := p.execution.inbox; peer != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicExecutionInboxCA, peer.ca}, bootstrapPublicFile{bootstrapPublicExecutionInboxLeaf, peer.serverCert})
		}
	}
	if p.telemetry != nil {
		files = append(files, bootstrapPublicFile{bootstrapPublicOTLPCA, p.telemetry.ca})
		if client := p.telemetry.clientTLS; client != nil {
			files = append(files, bootstrapPublicFile{bootstrapPublicOTLPCert, client.Cert})
		}
	}
	for _, role := range bootstrapDatabaseRoles {
		files = p.databases[role].publicFiles(files)
	}
	return files
}

func validBootstrapPublicSlot(name string) bool {
	switch name {
	case bootstrapPublicListener, bootstrapPublicAccessCA, bootstrapPublicInbox, bootstrapPublicWork,
		bootstrapPublicProvider, bootstrapPublicOTLPCA, bootstrapPublicOTLPCert,
		bootstrapPublicInboxListener, bootstrapPublicInboxDecision, bootstrapPublicInboxClientCA,
		bootstrapPublicInboxClientLeaf, bootstrapPublicInboxServerLeaf,
		bootstrapPublicWorkspaceListener, bootstrapPublicWorkspaceDecision, bootstrapPublicWorkspaceClientCA,
		bootstrapPublicWorkspaceClientLeaf, bootstrapPublicWorkspaceServerCA, bootstrapPublicWorkspaceServerLeaf, bootstrapPublicExecd,
		bootstrapPublicExecutionListener, bootstrapPublicExecutionDecision, bootstrapPublicExecutionAccessClient,
		bootstrapPublicExecutionAccessClientCA, bootstrapPublicExecutionAccessClientLeaf, bootstrapPublicExecutionAccessCA, bootstrapPublicExecutionAccessLeaf,
		bootstrapPublicWorkspaceExecution, bootstrapPublicWorkspaceExecutionCA, bootstrapPublicWorkspaceExecutionLeaf,
		bootstrapPublicExecutionWorkspaceCA, bootstrapPublicExecutionWorkspaceLeaf, bootstrapPublicExecutionWorkspaceClient,
		bootstrapPublicExecutionInboxCA, bootstrapPublicExecutionInboxLeaf,
		bootstrapPublicGatewayListener, bootstrapPublicGatewayHTTP, bootstrapPublicGatewayUpstreamCA,
		bootstrapPublicGatewayDecision, bootstrapPublicGatewayAccessClient, bootstrapPublicGatewayAccessClientCA,
		bootstrapPublicGatewayAccessClientLeaf, bootstrapPublicGatewayAccessCA, bootstrapPublicGatewayAccessLeaf:
		return true
	default:
		_, _, valid := bootstrapDatabasePublicSlot(name)
		return valid
	}
}

// open reads the public inputs already selected by the manifest. It must verify
// the independently installed custody and digest for each requested file.
func readBootstrapPublic(files []bootstrapPublicFile, open func(bootstrapPublicFile) ([]byte, error)) (bootstrapInputs, error) {
	var in bootstrapInputs
	for _, file := range files {
		data, err := open(file)
		if err != nil {
			return bootstrapInputs{}, err
		}
		r := bytes.NewReader(data)
		switch file.slot {
		case bootstrapPublicListener:
			in.listenerCert = r
		case bootstrapPublicInboxListener:
			in.inboxListenerCert = r
		case bootstrapPublicInboxDecision:
			in.inboxDecisionCert = r
		case bootstrapPublicInboxClientCA:
			in.inboxClientCA = r
		case bootstrapPublicInboxClientLeaf:
			in.inboxClientLeaf = r
		case bootstrapPublicInboxServerLeaf:
			in.inboxServerLeaf = r
		case bootstrapPublicWorkspaceListener:
			in.workspaceListenerCert = r
		case bootstrapPublicWorkspaceDecision:
			in.workspaceDecisionCert = r
		case bootstrapPublicWorkspaceClientCA:
			in.workspaceClientCA = r
		case bootstrapPublicWorkspaceClientLeaf:
			in.workspaceClientLeaf = r
		case bootstrapPublicWorkspaceServerCA:
			in.workspaceServerCA = r
		case bootstrapPublicWorkspaceServerLeaf:
			in.workspaceServerLeaf = r
		case bootstrapPublicExecd:
			in.execdCA = r
		case bootstrapPublicAccessCA:
			in.accessCA = r
		case bootstrapPublicInbox, bootstrapPublicWork, bootstrapPublicExecutionAccessClient, bootstrapPublicGatewayAccessClient:
			if in.accessCerts == nil {
				in.accessCerts = make(map[Role]io.Reader, 4)
			}
			switch file.slot {
			case bootstrapPublicInbox:
				in.accessCerts[Inbox] = r
			case bootstrapPublicWork:
				in.accessCerts[Workspace] = r
			case bootstrapPublicExecutionAccessClient:
				in.accessCerts[Execution] = r
			case bootstrapPublicGatewayAccessClient:
				in.accessCerts[Gateway] = r
			}
		case bootstrapPublicExecutionListener:
			in.executionListenerCert = r
		case bootstrapPublicExecutionDecision:
			in.executionDecisionCert = r
		case bootstrapPublicExecutionAccessClientCA:
			in.executionAccessClientCA = r
		case bootstrapPublicExecutionAccessClientLeaf:
			in.executionAccessClientLeaf = r
		case bootstrapPublicExecutionAccessCA:
			in.executionAccessCA = r
		case bootstrapPublicExecutionAccessLeaf:
			in.executionAccessLeaf = r
		case bootstrapPublicWorkspaceExecution:
			in.workspaceExecutionCert = r
		case bootstrapPublicWorkspaceExecutionCA:
			in.workspaceExecutionCA = r
		case bootstrapPublicWorkspaceExecutionLeaf:
			in.workspaceExecutionLeaf = r
		case bootstrapPublicExecutionWorkspaceCA:
			in.executionWorkspaceCA = r
		case bootstrapPublicExecutionWorkspaceLeaf:
			in.executionWorkspaceLeaf = r
		case bootstrapPublicExecutionWorkspaceClient:
			in.executionWorkspaceClient = r
		case bootstrapPublicExecutionInboxCA:
			in.executionInboxCA = r
		case bootstrapPublicExecutionInboxLeaf:
			in.executionInboxLeaf = r
		case bootstrapPublicGatewayListener:
			in.gatewayListenerCert = r
		case bootstrapPublicGatewayHTTP:
			in.gatewayHTTP = r
		case bootstrapPublicGatewayUpstreamCA:
			in.gatewayUpstreamCA = r
		case bootstrapPublicGatewayDecision:
			in.gatewayDecisionCert = r
		case bootstrapPublicGatewayAccessClientCA:
			in.gatewayAccessClientCA = r
		case bootstrapPublicGatewayAccessClientLeaf:
			in.gatewayAccessClientLeaf = r
		case bootstrapPublicGatewayAccessCA:
			in.gatewayAccessCA = r
		case bootstrapPublicGatewayAccessLeaf:
			in.gatewayAccessLeaf = r
		case bootstrapPublicProvider:
			in.providerCA = r
		case bootstrapPublicOTLPCA:
			in.otlpCA = r
		case bootstrapPublicOTLPCert:
			in.otlpClientCert = r
		default:
			role, client, ok := bootstrapDatabasePublicSlot(file.slot)
			if !ok {
				return bootstrapInputs{}, errBootstrapCustody
			}
			if in.databases == nil {
				in.databases = make(map[Role]bootstrapDatabaseInputs)
			}
			selected := in.databases[role]
			if client {
				selected.cert = r
			} else {
				selected.ca = r
			}
			in.databases[role] = selected
		}
	}
	return in, nil
}
