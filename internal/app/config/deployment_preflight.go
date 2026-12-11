package config

import (
	"crypto"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
)

const maxCredentialBytes = 64 << 10

// PrepareDeployment resolves a manifest and verifies its selected local inputs.
func PrepareDeployment(path string) (BootstrapReady, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return BootstrapReady{}, errBootstrapManifest
	}
	raw, err := ReadFile(abs, maxManifestBytes)
	if err != nil {
		return BootstrapReady{}, err
	}
	defer clear(raw)
	p, err := parseBootstrapManifest(raw, filepath.Dir(abs))
	if err != nil {
		return BootstrapReady{}, err
	}
	dirs := map[string]bool{}
	for _, db := range p.databases {
		if db.sqlite == "" {
			continue
		}
		dir := filepath.Dir(db.sqlite)
		if dirs[dir] {
			return BootstrapReady{}, errBootstrapManifest
		}
		dirs[dir] = true
	}
	return p.preflight()
}

type BootstrapReady struct {
	Deployment
	InboxLease         time.Duration
	InboxListener      ListenerReady
	WorkspaceListener  ListenerReady
	ExecutionListener  ListenerReady
	GatewayListener    ListenerReady
	Gateway            *GatewayReady
	WorkspaceExecution *DecisionReady
	TrackedGrants      *auth.TrackedGrant
	Execution          *ExecutionReady
	Access             AccessReady
	Workspace          *WorkspaceReady
	Telemetry          *OTLPReady
}

// Format keeps the compiled private keys out of diagnostics.
func (BootstrapReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted bootstrap settings]")
}

func (p bootstrapPlan) preflight() (BootstrapReady, error) {
	if p.telemetry != nil {
		if err := p.telemetry.signals.RejectAmbient(); err != nil {
			return BootstrapReady{}, fmt.Errorf("%w: %w", errBootstrapAmbient, err)
		}
	}
	var storage [22]crypto.PublicKey
	keys := bootstrapTLSKeys(storage[:0])
	databases, err := p.prepareDatabases(&keys)
	if err != nil {
		return BootstrapReady{}, err
	}
	root, err := p.listener.preflight(&keys)
	if err != nil {
		return BootstrapReady{}, fmt.Errorf("listeners.tls: %w", err)
	}
	var inboxListener ListenerReady
	if p.inboxListener != nil {
		var err error
		inboxListener, err = p.inboxListener.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("listeners.inbox: %w", err)
		}
	}
	var workspaceListener ListenerReady
	if p.workspaceListener != nil {
		var err error
		workspaceListener, err = p.workspaceListener.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("listeners.workspace: %w", err)
		}
	}
	var executionListener ListenerReady
	if p.executionListener != nil {
		var err error
		executionListener, err = p.executionListener.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("listeners.execution: %w", err)
		}
	}
	workspaceExecution, err := p.workspaceExecution.preflight(&keys)
	if err != nil {
		return BootstrapReady{}, fmt.Errorf("listeners.workspace_execution: %w", err)
	}
	var trackedGrants *auth.TrackedGrant
	if p.trackedGrants != nil {
		trackedGrants, err = p.trackedGrants.preflight(p.access.authorityID)
		if err != nil {
			return BootstrapReady{}, err
		}
	}
	var execution *ExecutionReady
	var peers ExecutionPeers
	if p.execution != nil {
		execution, err = p.execution.preflight(p.access.authorityID, &keys)
		if err != nil {
			return BootstrapReady{}, err
		}
		peers = ExecutionPeers{
			Workspace: peerMode(databases[Workspace].Selected(), execution.WorkspaceAddress),
			Inbox:     peerMode(databases[Inbox].Selected(), execution.InboxAddress),
		}
	}
	var gatewayListener ListenerReady
	if p.gatewayListener != nil {
		gatewayListener, err = p.gatewayListener.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("listeners.gateway: %w", err)
		}
	}
	var gateway *GatewayReady
	if p.gateway != nil {
		gateway, err = p.gateway.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, err
		}
	}
	access, err := p.access.preflight(p.roles, &keys)
	if err != nil {
		return BootstrapReady{}, err
	}
	var workspace *WorkspaceReady
	if p.workspace != nil {
		workspace, err = p.workspace.preflight()
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("workspace provider: %w", err)
		}
	}
	var telemetry *OTLPReady
	if p.telemetry != nil {
		telemetry, err = p.telemetry.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("telemetry: %w", err)
		}
	}
	roles := make([]Role, 0, len(databases))
	for _, role := range bootstrapDatabaseRoles {
		if databases[role].Selected() {
			roles = append(roles, role)
		}
	}
	return BootstrapReady{
		Deployment: Deployment{
			Roles: roles, Listen: root.Address, RPCTLS: root.TLS, Databases: databases,
			ExecutionPeers: peers,
		},
		InboxLease:         p.inboxLease,
		Access:             access,
		InboxListener:      inboxListener,
		WorkspaceListener:  workspaceListener,
		ExecutionListener:  executionListener,
		GatewayListener:    gatewayListener,
		Gateway:            gateway,
		WorkspaceExecution: workspaceExecution,
		TrackedGrants:      trackedGrants,
		Execution:          execution,
		Workspace:          workspace,
		Telemetry:          telemetry,
	}, nil
}

// RuntimeSpecs returns digest-checked registrations for local compilation.
func (r BootstrapReady) RuntimeSpecs() []RuntimeSpec {
	if r.Gateway == nil {
		return nil
	}
	return r.Gateway.Runtimes
}

// PublicListener supplies the dedicated role listener, or the primary listener
// for the first role of the topology.
func (r BootstrapReady) PublicListener(role Role) ListenerReady {
	if len(r.Roles) != 0 && r.Roles[0] == role {
		return ListenerReady{Address: r.Listen, TLS: r.RPCTLS}
	}
	switch role {
	case Inbox:
		return r.InboxListener
	case Workspace:
		return r.WorkspaceListener
	case Execution:
		return r.ExecutionListener
	case Gateway:
		return r.GatewayListener
	default:
		return ListenerReady{}
	}
}
