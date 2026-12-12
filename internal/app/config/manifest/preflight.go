package manifest

import (
	"crypto"
	"fmt"
	"io"
	"path/filepath"

	"github.com/miinhho/agent-board/internal/app/config"
)

const maxCredentialBytes = 64 << 10

// Prepare resolves a manifest and verifies its selected local inputs.
func Prepare(path string) (Ready, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return Ready{}, errBootstrapManifest
	}
	raw, err := readFile(abs, maxManifestBytes)
	if err != nil {
		return Ready{}, err
	}
	defer clear(raw)
	p, err := parseBootstrapManifest(raw, filepath.Dir(abs))
	if err != nil {
		return Ready{}, err
	}
	dirs := map[string]bool{}
	for _, db := range p.databases {
		if db.sqlite == "" {
			continue
		}
		dir := filepath.Dir(db.sqlite)
		if dirs[dir] {
			return Ready{}, errBootstrapManifest
		}
		dirs[dir] = true
	}
	return p.preflight()
}

// Ready contains the validated inputs for an installed deployment.
type Ready struct {
	config.Deployment
	config.ManagedServices
	InboxListener     config.ListenerReady
	WorkspaceListener config.ListenerReady
	ExecutionListener config.ListenerReady
	GatewayListener   config.ListenerReady
	Telemetry         *config.OTLPReady
}

// Format keeps the compiled private keys out of diagnostics.
func (Ready) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted bootstrap settings]")
}

type manifestPreparation struct {
	input              *bootstrapManifest
	access             bootstrapAccessPlan
	databases          map[config.Role]bootstrapDatabasePlan
	workspaceExecution *bootstrapDecisionPlan
	registeredListener *bootstrapDecisionPlan
	ready              Ready
}

func (p *manifestPreparation) preflight() (Ready, error) {
	m, ready := p.input, &p.ready
	if m.Telemetry != nil {
		if err := m.Telemetry.signals.RejectAmbient(); err != nil {
			return Ready{}, fmt.Errorf("%w: %w", errBootstrapAmbient, err)
		}
	}
	var storage [24]crypto.PublicKey
	keys := bootstrapTLSKeys(storage[:0])
	if err := prepareManifestDatabases(p.databases, &ready.Deployment, &keys); err != nil {
		return Ready{}, err
	}
	root := bootstrapTLSListener{GRPC: m.Listeners.GRPC, TLS: m.Listeners.TLS}
	primary, err := root.preflight(&keys)
	if err != nil {
		return Ready{}, fmt.Errorf("listeners.tls: %w", err)
	}
	ready.Listen, ready.RPCTLS = primary.Address, primary.TLS
	if err := prepareRoleListener(m.Listeners.Inbox, config.Inbox, &ready.InboxListener, &keys); err != nil {
		return Ready{}, err
	}
	if err := prepareRoleListener(m.Listeners.Workspace, config.Workspace, &ready.WorkspaceListener, &keys); err != nil {
		return Ready{}, err
	}
	if err := prepareRoleListener(m.Listeners.Execution, config.Execution, &ready.ExecutionListener, &keys); err != nil {
		return Ready{}, err
	}
	ready.WorkspaceExecution, err = p.workspaceExecution.preflight(&keys)
	if err != nil {
		return Ready{}, fmt.Errorf("listeners.workspace_execution: %w", err)
	}
	if m.TrackedGrants != nil {
		ready.TrackedGrants, err = m.TrackedGrants.preflight(p.access.authorityID)
		if err != nil {
			return Ready{}, err
		}
	}
	if m.Execution != nil {
		ready.Execution, err = m.Execution.preflight(p.access.authorityID, &keys)
		if err != nil {
			return Ready{}, err
		}
		ready.ExecutionPeers = config.ExecutionPeers{
			Workspace: config.ResolvePeerMode(ready.Databases[config.Workspace].Selected(), ready.Execution.WorkspaceAddress),
			Inbox:     config.ResolvePeerMode(ready.Databases[config.Inbox].Selected(), ready.Execution.InboxAddress),
		}
	}
	if err := prepareRoleListener(m.Listeners.Gateway, config.Gateway, &ready.GatewayListener, &keys); err != nil {
		return Ready{}, err
	}
	if m.Gateway != nil {
		if err := m.Gateway.preflight(ready, &keys); err != nil {
			return Ready{}, err
		}
	}
	if err := p.preflightRegisteredRuntimes(&keys); err != nil {
		return Ready{}, err
	}
	ready.Access, err = p.access.preflight(m.Roles, &keys)
	if err != nil {
		return Ready{}, err
	}
	if m.Workspace != nil {
		ready.WorkspaceProvider, err = m.Workspace.prepareProvider()
		if err != nil {
			return Ready{}, fmt.Errorf("workspace provider: %w", err)
		}
	}
	if m.Telemetry != nil {
		ready.Telemetry, err = m.Telemetry.preflight(&keys)
		if err != nil {
			return Ready{}, fmt.Errorf("telemetry: %w", err)
		}
	}
	return *ready, nil
}

func prepareRoleListener(input *bootstrapTLSListener, role config.Role, dst *config.ListenerReady, keys *bootstrapTLSKeys) error {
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
func (r Ready) PublicListener(role config.Role) config.ListenerReady {
	if len(r.Roles) != 0 && r.Roles[0] == role {
		return config.ListenerReady{Address: r.Listen, TLS: r.RPCTLS}
	}
	switch role {
	case config.Inbox:
		return r.InboxListener
	case config.Workspace:
		return r.WorkspaceListener
	case config.Execution:
		return r.ExecutionListener
	case config.Gateway:
		return r.GatewayListener
	default:
		return config.ListenerReady{}
	}
}
