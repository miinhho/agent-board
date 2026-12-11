package app

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/miinhho/agent-board/internal/app/config"
	"io"
	"net"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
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
	target, secure, err := config.PeerTarget(p.Address)
	if err != nil || !secure || !validBootstrapFilePath(p.CA) || !validBootstrapFilePath(p.ServerCert) {
		return nil, fmt.Errorf("%w: peer requires TLS address, CA and enrolled server certificate", errBootstrapManifest)
	}
	host, _, _ := net.SplitHostPort(target)
	return &bootstrapAccessPeer{target: target, serverName: host, ca: resolvePath(dir, p.CA), serverCert: resolvePath(dir, p.ServerCert)}, nil
}

func (p *bootstrapAccessPeer) preflight(keys *bootstrapTLSKeys) (*tls.Config, error) {
	roots, err := bootstrapRoots(p.ca)
	if err != nil {
		return nil, err
	}
	leaf, err := bootstrapPeerLeaf(p.serverCert, roots, p.serverName, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(leaf); err != nil {
		return nil, err
	}
	return &tls.Config{ServerName: p.serverName, RootCAs: roots, VerifyConnection: bootstrapVerifyPeerLeaf(leaf), MinVersion: tls.VersionTLS12}, nil
}

type bootstrapGrants struct {
	Run  string `json:"run_key_file"`
	Stop string `json:"stop_key_file"`
}

type bootstrapGrantKey struct {
	Purpose     string `json:"purpose"`
	AuthorityID string `json:"authority_id"`
	Key         []byte `json:"key"`
}

func (g *bootstrapGrants) plan(dir string) bool {
	return resolveBootstrapFile(dir, &g.Run) && resolveBootstrapFile(dir, &g.Stop) && g.Run != g.Stop
}

func (g *bootstrapGrants) preflight(authority string) (*auth.TrackedGrant, error) {
	var keys [2]bootstrapGrantKey
	defer func() {
		for i := range keys {
			clear(keys[i].Key)
		}
	}()
	for i, selected := range [...]struct{ file, purpose string }{{g.Run, "run"}, {g.Stop, "stop"}} {
		if err := decodeExecutionSecret(selected.file, &keys[i]); err != nil {
			return nil, fmt.Errorf("tracked grants: %w", err)
		}
		if keys[i].AuthorityID != authority || keys[i].Purpose != selected.purpose {
			return nil, errors.New("tracked grant key does not match the authority or purpose")
		}
	}
	return auth.NewTrackedGrant(authority, keys[0].Key, keys[1].Key)
}

func decodeExecutionSecret[T any](path string, dst *T) error {
	value, err := config.ReadFile(path, maxCredentialBytes)
	if err != nil {
		return err
	}
	defer clear(value)
	if !config.DecodeDeploymentJSON(value, dst) {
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
	Scope      bootstrapWorkloadScope `json:"scope"`
	BearerFile string                 `json:"bearer_file"`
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
		m.ControlAddress != "" && !config.ValidTCPAddress(m.ControlAddress, false) {
		return nil, fmt.Errorf("%w: invalid Execution topology or runtime limits", errBootstrapManifest)
	}
	if m.WorkspaceClient != nil && !m.WorkspaceClient.plan(dir) {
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
	refs := make(map[string]struct{}, len(m.Credentials))
	for i := range m.Credentials {
		c := &m.Credentials[i]
		if !resolveBootstrapFile(dir, &c.BearerFile) {
			return nil, fmt.Errorf("%w: invalid Execution bearer file", errBootstrapManifest)
		}
		worker := identity.Principal{Kind: identity.Workload, SubjectID: c.Scope.WorkloadID}
		_, repeatedScope := scopes[c.Scope]
		_, repeatedRef := refs[c.BearerFile]
		if !identity.ValidNamespace(c.Scope.Namespace) || !worker.Valid() ||
			repeatedScope || repeatedRef || (c.Scope.Purpose != executionLaunchPurpose && (c.Scope.Purpose != executionInboxPurpose || !joinedInbox && in == nil)) {
			return nil, fmt.Errorf("%w: invalid Execution workload credential enrollment", errBootstrapManifest)
		}
		scopes[c.Scope] = struct{}{}
		refs[c.BearerFile] = struct{}{}
	}
	return &bootstrapExecutionPlan{controlAddress: m.ControlAddress, maxConcurrent: m.MaxConcurrent,
		workspace: work, inbox: in, workspaceClient: m.WorkspaceClient, credentials: m.Credentials}, nil
}

func (p *bootstrapExecutionPlan) preflight(authority string, keys *bootstrapTLSKeys) (*bootstrapExecutionReady, error) {
	r := &bootstrapExecutionReady{controlAddress: p.controlAddress, maxConcurrent: p.maxConcurrent,
		bearers: make(map[bootstrapWorkloadScope]string, len(p.credentials))}
	for _, c := range p.credentials {
		var bearer bootstrapWorkloadBearer
		if err := decodeExecutionSecret(c.BearerFile, &bearer); err != nil {
			return nil, fmt.Errorf("execution workload credential: %w", err)
		}
		if bearer.AuthorityID != authority || bearer.Scope != c.Scope ||
			auth.ValidateBearerToken(bearer.Bearer) != nil || len(bearer.Bearer) > 256 {
			return nil, errors.New("execution workload credential does not match its enrollment")
		}
		r.bearers[c.Scope] = bearer.Bearer
	}
	if p.workspace != nil {
		config, err := p.workspace.preflight(keys)
		if err != nil {
			return nil, fmt.Errorf("execution.workspace_peer: %w", err)
		}
		client, err := bootstrapCertificate(*p.workspaceClient, x509.ExtKeyUsageClientAuth)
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
		config, err := p.inbox.preflight(keys)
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
