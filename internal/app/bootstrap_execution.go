package app

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

type bootstrapPeerManifest struct {
	Address    string `json:"address"`
	CA         string `json:"ca"`
	ServerCert string `json:"server_cert"`
}

func (p *bootstrapPeerManifest) plan(dir string) (*bootstrapAccessPeer, error) {
	if p == nil {
		return nil, nil
	}
	target, secure, err := peerTarget(p.Address)
	if err != nil || !secure || !validBootstrapFilePath(p.CA) || !validBootstrapFilePath(p.ServerCert) {
		return nil, fmt.Errorf("%w: peer requires TLS address, CA and enrolled server certificate", errBootstrapManifest)
	}
	host, _, _ := net.SplitHostPort(target)
	return &bootstrapAccessPeer{target: target, serverName: host, ca: resolvePath(dir, p.CA), serverCert: resolvePath(dir, p.ServerCert)}, nil
}

func (p *bootstrapAccessPeer) preflight(ca, server io.Reader, keys *bootstrapTLSKeys) (*tls.Config, error) {
	roots, err := bootstrapRoots(ca)
	if err != nil {
		return nil, err
	}
	leaf, err := bootstrapPeerLeaf(server, roots, p.serverName, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(leaf); err != nil {
		return nil, err
	}
	return &tls.Config{ServerName: p.serverName, RootCAs: roots, VerifyConnection: bootstrapVerifyPeerLeaf(leaf), MinVersion: tls.VersionTLS12}, nil
}

type bootstrapGrants struct {
	Run  vault.Ref `json:"run_key_ref"`
	Stop vault.Ref `json:"stop_key_ref"`
}

type bootstrapGrantKey struct {
	AuthorityID string `json:"authority_id"`
	Key         []byte `json:"key"`
}

func (g *bootstrapGrants) valid() bool {
	return g != nil && validBootstrapRef(g.Run, vault.TrackedRunGrantKey) && validBootstrapRef(g.Stop, vault.TrackedStopGrantKey) && g.Run.ID != g.Stop.ID
}

func (g *bootstrapGrants) preflight(snapshot bootstrapSecretResolver, authority string) (*auth.TrackedGrant, error) {
	var keys [2]bootstrapGrantKey
	defer func() {
		for i := range keys {
			clear(keys[i].Key)
		}
	}()
	for i, ref := range [...]vault.Ref{g.Run, g.Stop} {
		if err := decodeExecutionSecret(snapshot, ref, &keys[i]); err != nil {
			return nil, fmt.Errorf("tracked grants: %w", err)
		}
		if keys[i].AuthorityID != authority {
			return nil, errors.New("tracked grant key does not match the Access authority")
		}
	}
	return auth.NewTrackedGrant(authority, keys[0].Key, keys[1].Key)
}

func decodeExecutionSecret[T any](snapshot bootstrapSecretResolver, ref vault.Ref, dst *T) error {
	value, err := snapshot.Resolve(ref)
	if err != nil {
		return err
	}
	defer clear(value)
	if !decodeBootstrapJSON(value, dst) {
		return errors.New("invalid Execution secret payload")
	}
	return nil
}

const executionLaunchPurpose = "launch"
const executionInboxPurpose = "inbox"

type bootstrapWorkloadScope struct {
	Namespace  string `json:"namespace"`
	WorkloadID string `json:"workload_id"`
	Purpose    string `json:"purpose"`
}

type bootstrapWorkloadCredential struct {
	Scope bootstrapWorkloadScope `json:"scope"`
	Ref   vault.Ref              `json:"bearer_ref"`
}

type bootstrapWorkloadBearer struct {
	Scope       bootstrapWorkloadScope `json:"scope"`
	AuthorityID string                 `json:"authority_id"`
	Bearer      string                 `json:"bearer"`
}

type bootstrapExecutionManifest struct {
	Database        bootstrapDatabase             `json:"database"`
	ControlAddress  string                        `json:"control_address"`
	MaxConcurrent   int                           `json:"max_concurrent"`
	WorkspacePeer   *bootstrapPeerManifest        `json:"workspace_peer"`
	WorkspaceClient *bootstrapKeyPair             `json:"workspace_client"`
	InboxPeer       *bootstrapPeerManifest        `json:"inbox_peer"`
	Credentials     []bootstrapWorkloadCredential `json:"credentials"`
}

type bootstrapExecutionPlan struct {
	controlAddress   string
	maxConcurrent    int
	workspace, inbox *bootstrapAccessPeer
	workspaceClient  *bootstrapKeyPair
	credentials      []bootstrapWorkloadCredential
}

type bootstrapExecutionReady struct {
	controlAddress                 string
	workspaceAddress, inboxAddress string
	workspaceTLS, inboxTLS         *tls.Config
	maxConcurrent                  int
	bearers                        map[bootstrapWorkloadScope]string
}

func (r bootstrapExecutionReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Execution settings]")
}

func (m *bootstrapExecutionManifest) plan(dir string, joinedWorkspace, joinedInbox bool) (*bootstrapExecutionPlan, error) {
	if (m.WorkspacePeer == nil) != joinedWorkspace || (m.WorkspaceClient == nil) != joinedWorkspace ||
		joinedInbox && m.InboxPeer != nil || m.MaxConcurrent < 0 ||
		m.ControlAddress != "" && !validTCPAddress(m.ControlAddress, false) {
		return nil, fmt.Errorf("%w: invalid Execution topology or runtime limits", errBootstrapManifest)
	}
	if m.WorkspaceClient != nil && !m.WorkspaceClient.plan(dir, vault.TLSPrivateKey) {
		return nil, fmt.Errorf("%w: execution.workspace_client", errBootstrapManifest)
	}
	work, err := m.WorkspacePeer.plan(dir)
	if err != nil {
		return nil, fmt.Errorf("execution.workspace_peer: %w", err)
	}
	in, err := m.InboxPeer.plan(dir)
	if err != nil {
		return nil, fmt.Errorf("execution.inbox_peer: %w", err)
	}
	scopes := make(map[bootstrapWorkloadScope]struct{}, len(m.Credentials))
	refs := make(map[vault.EntryID]struct{}, len(m.Credentials))
	for _, c := range m.Credentials {
		worker := identity.Principal{Kind: identity.Workload, SubjectID: c.Scope.WorkloadID}
		_, repeatedScope := scopes[c.Scope]
		_, repeatedRef := refs[c.Ref.ID]
		if !identity.ValidNamespace(c.Scope.Namespace) || !worker.Valid() || !validBootstrapRef(c.Ref, vault.WorkloadBearer) ||
			repeatedScope || repeatedRef || (c.Scope.Purpose != executionLaunchPurpose && (c.Scope.Purpose != executionInboxPurpose || !joinedInbox && in == nil)) {
			return nil, fmt.Errorf("%w: invalid Execution workload credential enrollment", errBootstrapManifest)
		}
		scopes[c.Scope] = struct{}{}
		refs[c.Ref.ID] = struct{}{}
	}
	return &bootstrapExecutionPlan{controlAddress: m.ControlAddress, maxConcurrent: m.MaxConcurrent,
		workspace: work, inbox: in, workspaceClient: m.WorkspaceClient, credentials: m.Credentials}, nil
}

func (p *bootstrapExecutionPlan) preflight(snapshot bootstrapSecretResolver, authority string, in bootstrapInputs, keys *bootstrapTLSKeys) (*bootstrapExecutionReady, error) {
	r := &bootstrapExecutionReady{controlAddress: p.controlAddress, maxConcurrent: p.maxConcurrent,
		bearers: make(map[bootstrapWorkloadScope]string, len(p.credentials))}
	for _, c := range p.credentials {
		var bearer bootstrapWorkloadBearer
		if err := decodeExecutionSecret(snapshot, c.Ref, &bearer); err != nil {
			return nil, fmt.Errorf("execution workload credential: %w", err)
		}
		if bearer.AuthorityID != authority || bearer.Scope != c.Scope ||
			auth.ValidateBearerToken(bearer.Bearer) != nil || len(bearer.Bearer) > 256 {
			return nil, errors.New("execution workload credential does not match its enrollment")
		}
		r.bearers[c.Scope] = bearer.Bearer
	}
	if p.workspace != nil {
		config, err := p.workspace.preflight(in.executionWorkspaceCA, in.executionWorkspaceLeaf, keys)
		if err != nil {
			return nil, fmt.Errorf("execution.workspace_peer: %w", err)
		}
		client, err := bootstrapCertificate(snapshot, *p.workspaceClient, in.executionWorkspaceClient, x509.ExtKeyUsageClientAuth)
		if err != nil {
			return nil, fmt.Errorf("execution.workspace_client: %w", err)
		}
		if err := keys.add(client.Leaf); err != nil {
			return nil, err
		}
		config.Certificates = []tls.Certificate{client}
		r.workspaceAddress, r.workspaceTLS = p.workspace.target, config
	}
	if p.inbox != nil {
		config, err := p.inbox.preflight(in.executionInboxCA, in.executionInboxLeaf, keys)
		if err != nil {
			return nil, fmt.Errorf("execution.inbox_peer: %w", err)
		}
		r.inboxAddress, r.inboxTLS = p.inbox.target, config
	}
	return r, nil
}

func (r *bootstrapExecutionReady) bearer(actor identity.Actor, purpose string) string {
	return r.bearers[bootstrapWorkloadScope{Namespace: actor.Namespace, WorkloadID: actor.SubjectID, Purpose: purpose}]
}
