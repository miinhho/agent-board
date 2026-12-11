package config

import (
	"crypto"
	"fmt"
	"io"
	"path/filepath"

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
	ManagedServices
	InboxListener     ListenerReady
	WorkspaceListener ListenerReady
	ExecutionListener ListenerReady
	GatewayListener   ListenerReady
	Telemetry         *OTLPReady
}

// ManagedServices carries the live Access and pinned peer inputs used by role
// assembly, independently of listener reservation and exporter startup.
type ManagedServices struct {
	Access             AccessReady
	Gateway            *GatewayReady
	Execution          *ExecutionReady
	TrackedGrants      *auth.TrackedGrant
	WorkspaceExecution *DecisionReady
}

func (ManagedServices) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted managed services]")
}

// Format keeps the compiled private keys out of diagnostics.
func (BootstrapReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted bootstrap settings]")
}

type manifestPreparation struct {
	input              *bootstrapManifest
	access             bootstrapAccessPlan
	databases          map[Role]bootstrapDatabasePlan
	workspaceExecution *bootstrapDecisionPlan
	ready              BootstrapReady
}

func (p *manifestPreparation) preflight() (BootstrapReady, error) {
	m, ready := p.input, &p.ready
	if m.Telemetry != nil {
		if err := m.Telemetry.signals.RejectAmbient(); err != nil {
			return BootstrapReady{}, fmt.Errorf("%w: %w", errBootstrapAmbient, err)
		}
	}
	var storage [22]crypto.PublicKey
	keys := bootstrapTLSKeys(storage[:0])
	if err := prepareManifestDatabases(p.databases, &ready.Deployment, &keys); err != nil {
		return BootstrapReady{}, err
	}
	root := bootstrapTLSListener{GRPC: m.Listeners.GRPC, TLS: m.Listeners.TLS}
	primary, err := root.preflight(&keys)
	if err != nil {
		return BootstrapReady{}, fmt.Errorf("listeners.tls: %w", err)
	}
	ready.Listen, ready.RPCTLS = primary.Address, primary.TLS
	if err := prepareRoleListener(m.Listeners.Inbox, Inbox, &ready.InboxListener, &keys); err != nil {
		return BootstrapReady{}, err
	}
	if err := prepareRoleListener(m.Listeners.Workspace, Workspace, &ready.WorkspaceListener, &keys); err != nil {
		return BootstrapReady{}, err
	}
	if err := prepareRoleListener(m.Listeners.Execution, Execution, &ready.ExecutionListener, &keys); err != nil {
		return BootstrapReady{}, err
	}
	ready.WorkspaceExecution, err = p.workspaceExecution.preflight(&keys)
	if err != nil {
		return BootstrapReady{}, fmt.Errorf("listeners.workspace_execution: %w", err)
	}
	if m.TrackedGrants != nil {
		ready.TrackedGrants, err = m.TrackedGrants.preflight(p.access.authorityID)
		if err != nil {
			return BootstrapReady{}, err
		}
	}
	if m.Execution != nil {
		ready.Execution, err = m.Execution.preflight(p.access.authorityID, &keys)
		if err != nil {
			return BootstrapReady{}, err
		}
		ready.ExecutionPeers = ExecutionPeers{
			Workspace: peerMode(ready.Databases[Workspace].Selected(), ready.Execution.WorkspaceAddress),
			Inbox:     peerMode(ready.Databases[Inbox].Selected(), ready.Execution.InboxAddress),
		}
	}
	if err := prepareRoleListener(m.Listeners.Gateway, Gateway, &ready.GatewayListener, &keys); err != nil {
		return BootstrapReady{}, err
	}
	if m.Gateway != nil {
		if err := m.Gateway.preflight(ready, &keys); err != nil {
			return BootstrapReady{}, err
		}
	}
	ready.Access, err = p.access.preflight(m.Roles, &keys)
	if err != nil {
		return BootstrapReady{}, err
	}
	if m.Workspace != nil {
		ready.WorkspaceProvider, err = m.Workspace.prepareProvider()
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("workspace provider: %w", err)
		}
	}
	if m.Telemetry != nil {
		ready.Telemetry, err = m.Telemetry.preflight(&keys)
		if err != nil {
			return BootstrapReady{}, fmt.Errorf("telemetry: %w", err)
		}
	}
	return *ready, nil
}

func prepareRoleListener(input *bootstrapTLSListener, role Role, dst *ListenerReady, keys *bootstrapTLSKeys) error {
	if input == nil {
		return nil
	}
	var err error
	*dst, err = input.preflight(keys)
	if err != nil {
		return fmt.Errorf("listeners.%s: %w", role, err)
	}
	return nil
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
