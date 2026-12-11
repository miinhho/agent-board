package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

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
	value, err := ReadFile(path, maxCredentialBytes)
	if err != nil {
		return err
	}
	defer clear(value)
	if !DecodeDeploymentJSON(value, dst) {
		return errors.New("invalid Execution secret payload")
	}
	return nil
}

const ExecutionLaunchPurpose = "launch"
const ExecutionInboxPurpose = "inbox"

type WorkloadScope struct {
	Namespace  string `json:"namespace"`
	WorkloadID string `json:"workload_id"`
	Purpose    string `json:"purpose"`
}

type bootstrapWorkloadCredential struct {
	Scope      WorkloadScope `json:"scope"`
	BearerFile string        `json:"bearer_file"`
}

type bootstrapWorkloadBearer struct {
	Scope       WorkloadScope `json:"scope"`
	AuthorityID string        `json:"authority_id"`
	Bearer      string        `json:"bearer"`
}

type bootstrapExecutionManifest struct {
	Database        bootstrapDatabase             `json:"database"`
	ControlAddress  string                        `json:"control_address"`
	MaxConcurrent   int                           `json:"max_concurrent"`
	WorkspacePeer   *bootstrapPeerManifest        `json:"workspace_peer"`
	WorkspaceClient *bootstrapKeyPair             `json:"workspace_client"`
	InboxPeer       *bootstrapPeerManifest        `json:"inbox_peer"`
	Credentials     []bootstrapWorkloadCredential `json:"credentials"`

	workspace, inbox *bootstrapAccessPeer
}

type ExecutionReady struct {
	WorkspaceAddress, InboxAddress string
	WorkspaceTLS, InboxTLS         *tls.Config
	Bearers                        map[WorkloadScope]string
}

func (r ExecutionReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Execution settings]")
}

func (m *bootstrapExecutionManifest) validate(dir string, joinedWorkspace, joinedInbox bool) error {
	if (m.WorkspacePeer == nil) != joinedWorkspace || (m.WorkspaceClient == nil) != joinedWorkspace ||
		joinedInbox && m.InboxPeer != nil || m.MaxConcurrent < 0 ||
		m.ControlAddress != "" && !ValidTCPAddress(m.ControlAddress, false) {
		return fmt.Errorf("%w: invalid Execution topology or runtime limits", errBootstrapManifest)
	}
	if m.WorkspaceClient != nil && !m.WorkspaceClient.plan(dir) {
		return fmt.Errorf("%w: execution.workspace_client", errBootstrapManifest)
	}
	work, err := m.WorkspacePeer.plan(dir)
	if err != nil {
		return fmt.Errorf("execution.workspace_peer: %w", err)
	}
	in, err := m.InboxPeer.plan(dir)
	if err != nil {
		return fmt.Errorf("execution.inbox_peer: %w", err)
	}
	scopes := make(map[WorkloadScope]struct{}, len(m.Credentials))
	refs := make(map[string]struct{}, len(m.Credentials))
	for i := range m.Credentials {
		c := &m.Credentials[i]
		if !resolveBootstrapFile(dir, &c.BearerFile) {
			return fmt.Errorf("%w: invalid Execution bearer file", errBootstrapManifest)
		}
		worker := identity.Principal{Kind: identity.Workload, SubjectID: c.Scope.WorkloadID}
		_, repeatedScope := scopes[c.Scope]
		_, repeatedRef := refs[c.BearerFile]
		if !identity.ValidNamespace(c.Scope.Namespace) || !worker.Valid() ||
			repeatedScope || repeatedRef || (c.Scope.Purpose != ExecutionLaunchPurpose && (c.Scope.Purpose != ExecutionInboxPurpose || !joinedInbox && in == nil)) {
			return fmt.Errorf("%w: invalid Execution workload credential enrollment", errBootstrapManifest)
		}
		scopes[c.Scope] = struct{}{}
		refs[c.BearerFile] = struct{}{}
	}
	m.workspace, m.inbox = work, in
	return nil
}

func (m *bootstrapExecutionManifest) preflight(authority string, keys *bootstrapTLSKeys) (*ExecutionReady, error) {
	r := &ExecutionReady{Bearers: make(map[WorkloadScope]string, len(m.Credentials))}
	for _, c := range m.Credentials {
		var bearer bootstrapWorkloadBearer
		if err := decodeExecutionSecret(c.BearerFile, &bearer); err != nil {
			return nil, fmt.Errorf("execution workload credential: %w", err)
		}
		if bearer.AuthorityID != authority || bearer.Scope != c.Scope ||
			auth.ValidateBearerToken(bearer.Bearer) != nil || len(bearer.Bearer) > 256 {
			return nil, errors.New("execution workload credential does not match its enrollment")
		}
		r.Bearers[c.Scope] = bearer.Bearer
	}
	if m.workspace != nil {
		config, err := m.workspace.preflight(keys)
		if err != nil {
			return nil, fmt.Errorf("execution.workspace_peer: %w", err)
		}
		client, err := bootstrapCertificate(*m.WorkspaceClient, x509.ExtKeyUsageClientAuth)
		if err != nil {
			return nil, fmt.Errorf("execution.workspace_client: %w", err)
		}
		if err := keys.add(client.Leaf); err != nil {
			return nil, err
		}
		config.Certificates = []tls.Certificate{client}
		r.WorkspaceAddress, r.WorkspaceTLS = m.workspace.target, config
	}
	if m.inbox != nil {
		config, err := m.inbox.preflight(keys)
		if err != nil {
			return nil, fmt.Errorf("execution.inbox_peer: %w", err)
		}
		r.InboxAddress, r.InboxTLS = m.inbox.target, config
	}
	return r, nil
}

func (r *ExecutionReady) Bearer(actor identity.Actor, purpose string) string {
	return r.Bearers[WorkloadScope{Namespace: actor.Namespace, WorkloadID: actor.SubjectID, Purpose: purpose}]
}
