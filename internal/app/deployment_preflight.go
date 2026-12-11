package app

import (
	"context"
	"crypto"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/auth"
)

const maxCredentialBytes = 64 << 10

// CheckManifest verifies only the files selected by the manifest. It neither
// opens state nor activates any listener, provider, peer, or exporter.
func CheckManifest(path string) string {
	ready, err := prepareDeployment(path)
	if err != nil {
		return bootstrapFailureCategory(err)
	}
	ctx := context.Background()
	programs, err := ready.compilePrograms(ctx)
	if err != nil {
		return bootstrapFailureCategory(err)
	}
	return bootstrapFailureCategory(programs.close(ctx))
}

func prepareDeployment(path string) (bootstrapReady, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return bootstrapReady{}, errBootstrapManifest
	}
	raw, err := config.ReadFile(abs, maxManifestBytes)
	if err != nil {
		return bootstrapReady{}, err
	}
	defer clear(raw)
	p, err := parseBootstrapManifest(raw, filepath.Dir(abs))
	if err != nil {
		return bootstrapReady{}, err
	}
	dirs := map[string]bool{}
	for _, db := range p.databases {
		if db.sqlite == "" {
			continue
		}
		dir := filepath.Dir(db.sqlite)
		if dirs[dir] {
			return bootstrapReady{}, errBootstrapManifest
		}
		dirs[dir] = true
	}
	return p.preflight()
}

type bootstrapReady struct {
	deploymentPlan
	inboxLease         time.Duration
	inboxListener      bootstrapListenerReady
	workspaceListener  bootstrapListenerReady
	executionListener  bootstrapListenerReady
	gatewayListener    bootstrapListenerReady
	gateway            *bootstrapGatewayReady
	workspaceExecution *bootstrapDecisionReady
	trackedGrants      *auth.TrackedGrant
	execution          *bootstrapExecutionReady
	access             bootstrapAccessReady
	workspace          *bootstrapWorkspaceReady
	telemetry          *bootstrapOTLPReady
}

func (r bootstrapReady) compilePrograms(ctx context.Context) (runtimePrograms, error) {
	if r.gateway == nil {
		return nil, nil
	}
	return compileRuntimePrograms(ctx, r.gateway.runtimes)
}

// Format keeps the compiled private keys out of diagnostics.
func (bootstrapReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted bootstrap settings]")
}

func (p bootstrapPlan) preflight() (bootstrapReady, error) {
	if p.telemetry != nil {
		if err := p.telemetry.signals.rejectAmbient(); err != nil {
			return bootstrapReady{}, fmt.Errorf("%w: %w", errBootstrapAmbient, err)
		}
	}
	var storage [22]crypto.PublicKey
	keys := bootstrapTLSKeys(storage[:0])
	databases, err := p.prepareDatabases(&keys)
	if err != nil {
		return bootstrapReady{}, err
	}
	root, err := p.listener.preflight(&keys)
	if err != nil {
		return bootstrapReady{}, fmt.Errorf("listeners.tls: %w", err)
	}
	var inboxListener bootstrapListenerReady
	if p.inboxListener != nil {
		var err error
		inboxListener, err = p.inboxListener.preflight(&keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.inbox: %w", err)
		}
	}
	var workspaceListener bootstrapListenerReady
	if p.workspaceListener != nil {
		var err error
		workspaceListener, err = p.workspaceListener.preflight(&keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.workspace: %w", err)
		}
	}
	var executionListener bootstrapListenerReady
	if p.executionListener != nil {
		var err error
		executionListener, err = p.executionListener.preflight(&keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.execution: %w", err)
		}
	}
	workspaceExecution, err := p.workspaceExecution.preflight(&keys)
	if err != nil {
		return bootstrapReady{}, fmt.Errorf("listeners.workspace_execution: %w", err)
	}
	var trackedGrants *auth.TrackedGrant
	if p.trackedGrants != nil {
		trackedGrants, err = p.trackedGrants.preflight(p.access.authorityID)
		if err != nil {
			return bootstrapReady{}, err
		}
	}
	var execution *bootstrapExecutionReady
	if p.execution != nil {
		execution, err = p.execution.preflight(p.access.authorityID, &keys)
		if err != nil {
			return bootstrapReady{}, err
		}
	}
	var gatewayListener bootstrapListenerReady
	if p.gatewayListener != nil {
		gatewayListener, err = p.gatewayListener.preflight(&keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.gateway: %w", err)
		}
	}
	var gateway *bootstrapGatewayReady
	if p.gateway != nil {
		gateway, err = p.gateway.preflight(&keys)
		if err != nil {
			return bootstrapReady{}, err
		}
	}
	access, err := p.access.preflight(p.roles, &keys)
	if err != nil {
		return bootstrapReady{}, err
	}
	var workspace *bootstrapWorkspaceReady
	if p.workspace != nil {
		workspace, err = p.workspace.preflight()
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("workspace provider: %w", err)
		}
	}
	var telemetry *bootstrapOTLPReady
	if p.telemetry != nil {
		telemetry, err = p.telemetry.preflight(&keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("telemetry: %w", err)
		}
	}
	roles := make([]Role, 0, len(databases))
	for _, role := range bootstrapDatabaseRoles {
		if databases[role].Selected() {
			roles = append(roles, role)
		}
	}
	return bootstrapReady{
		deploymentPlan:     deploymentPlan{Roles: roles, Listen: root.address, RPCTLS: root.tls, Databases: databases},
		inboxLease:         p.inboxLease,
		access:             access,
		inboxListener:      inboxListener,
		workspaceListener:  workspaceListener,
		executionListener:  executionListener,
		gatewayListener:    gatewayListener,
		gateway:            gateway,
		workspaceExecution: workspaceExecution,
		trackedGrants:      trackedGrants,
		execution:          execution,
		workspace:          workspace,
		telemetry:          telemetry,
	}, nil
}
