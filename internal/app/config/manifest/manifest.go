package manifest

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
)

const (
	bootstrapVersion    = 1
	maxManifestBytes    = 64 << 10
	maxCertificateBytes = 64 << 10
)

var errBootstrapManifest = errors.New("invalid deployment manifest")

type bootstrapManifest struct {
	Version   uint     `json:"version"`
	Roles     []string `json:"roles"`
	Listeners struct {
		GRPC               string                     `json:"grpc"`
		TLS                bootstrapKeyPair           `json:"tls"`
		Inbox              *bootstrapTLSListener      `json:"inbox"`
		Workspace          *bootstrapTLSListener      `json:"workspace"`
		Execution          *bootstrapTLSListener      `json:"execution"`
		Gateway            *bootstrapTLSListener      `json:"gateway"`
		WorkspaceExecution *bootstrapDecisionManifest `json:"workspace_execution"`
	} `json:"listeners"`
	Access        bootstrapAccessManifest     `json:"access"`
	Inbox         *bootstrapInboxManifest     `json:"inbox"`
	Workspace     *bootstrapWorkspaceManifest `json:"workspace"`
	Execution     *bootstrapExecutionManifest `json:"execution"`
	Gateway       *bootstrapGatewayManifest   `json:"gateway"`
	TrackedGrants *bootstrapGrants            `json:"tracked_grants"`
	Telemetry     *bootstrapOTLPManifest      `json:"telemetry"`
}

type bootstrapKeyPair struct {
	Cert    string `json:"cert"`
	KeyFile string `json:"key_file"`
}

type bootstrapInboxManifest struct {
	Database      bootstrapDatabase `json:"database"`
	LeaseDuration string            `json:"lease_duration"`
}

func (m *bootstrapInboxManifest) lease() (time.Duration, error) {
	lease, err := input.PositiveDuration(m.LeaseDuration, 30*time.Second)
	if err != nil {
		return 0, fmt.Errorf("%w: inbox.lease_duration", errBootstrapManifest)
	}
	return lease, nil
}

// Parsing checks the input shape and resolves locators before preflight
// reads credentials, certificates, or artifact files.
func parseBootstrapManifest(data []byte, dir string) (*manifestPreparation, error) {
	if len(data) > maxManifestBytes || !filepath.IsAbs(dir) {
		return nil, errBootstrapManifest
	}
	var m bootstrapManifest
	if !decodeJSON(data, &m) {
		return nil, errBootstrapManifest
	}
	if m.Version != bootstrapVersion {
		return nil, fmt.Errorf("%w: version", errBootstrapManifest)
	}
	if !m.selectedRoleSections() {
		return nil, fmt.Errorf("%w: select Access, Inbox, Workspace, Execution and/or Gateway without duplicates and supply only their role sections", errBootstrapManifest)
	}
	listener := bootstrapTLSListener{GRPC: m.Listeners.GRPC, TLS: m.Listeners.TLS}
	if !listener.plan(dir) {
		return nil, fmt.Errorf("%w: listeners.grpc requires a valid address and TLS key pair", errBootstrapManifest)
	}
	m.Listeners.TLS = listener.TLS
	hasWorkspace := m.Workspace != nil
	access, err := m.Access.plan(dir, m.Roles, listener.TLS.KeyFile, hasWorkspace)
	if err != nil {
		return nil, err
	}
	databases, err := m.databasePlans(dir)
	if err != nil {
		return nil, err
	}
	p := &manifestPreparation{input: &m, access: access, databases: databases}
	if m.Inbox != nil {
		p.ready.InboxLease, err = m.Inbox.lease()
		if err != nil {
			return nil, err
		}
	}
	_, localAccess := databases[config.Access]
	inboxExtra := m.Inbox != nil && localAccess
	if extra := m.Listeners.Inbox; (extra != nil) != inboxExtra || extra != nil && !extra.plan(dir) {
		return nil, fmt.Errorf("%w: joined Access and Inbox require listeners.inbox", errBootstrapManifest)
	}
	workspaceExtra := hasWorkspace && (localAccess || m.Inbox != nil)
	if extra := m.Listeners.Workspace; (extra != nil) != workspaceExtra || extra != nil && !extra.plan(dir) {
		return nil, fmt.Errorf("%w: joined managed Workspace requires listeners.workspace; standalone Workspace owns listeners.grpc", errBootstrapManifest)
	}
	executionExtra := m.Execution != nil && (localAccess || m.Inbox != nil || hasWorkspace)
	if extra := m.Listeners.Execution; (extra != nil) != executionExtra || extra != nil && !extra.plan(dir) {
		return nil, fmt.Errorf("%w: joined Execution requires listeners.execution; standalone Execution owns listeners.grpc", errBootstrapManifest)
	}
	p.workspaceExecution, err = m.Listeners.WorkspaceExecution.plan(dir, config.Execution)
	if err != nil {
		return nil, err
	}
	if p.workspaceExecution != nil && (!hasWorkspace || m.Execution != nil) {
		return nil, fmt.Errorf("%w: tracked Workspace requires managed policy and exactly one local or split Execution path", errBootstrapManifest)
	}
	needsGrants := m.Execution != nil || p.workspaceExecution != nil
	if needsGrants != (m.TrackedGrants != nil) || needsGrants && !m.TrackedGrants.plan(dir) {
		return nil, fmt.Errorf("%w: tracked_grants require distinct run and stop key files", errBootstrapManifest)
	}
	if m.Execution != nil {
		if err := m.Execution.validate(dir, hasWorkspace, m.Inbox != nil); err != nil {
			return nil, err
		}
		p.ready.ExecutionRuntime = config.ExecutionRuntime{MaxConcurrent: m.Execution.MaxConcurrent, ControlAddress: m.Execution.ControlAddress}
	}
	gatewayExtra := m.Gateway != nil && (localAccess || m.Inbox != nil || hasWorkspace || m.Execution != nil)
	if extra := m.Listeners.Gateway; (extra != nil) != gatewayExtra || extra != nil && !extra.plan(dir) {
		return nil, fmt.Errorf("%w: joined Gateway requires listeners.gateway; standalone Gateway owns listeners.grpc", errBootstrapManifest)
	}
	var gatewayHTTP *bootstrapTLSListener
	if m.Gateway != nil {
		if err := m.Gateway.validate(dir, &p.ready); err != nil {
			return nil, err
		}
		gatewayHTTP = m.Gateway.HTTP
	}
	if m.Workspace != nil {
		if err := m.Workspace.validate(dir, &p.ready.Deployment); err != nil {
			return nil, err
		}
	}
	if p.ready.Gateway != nil {
		if err := validateWorkspaceCommandBindings(hasWorkspace, p.ready.WorkspaceCommands, p.ready.Gateway.WorkspaceBindings); err != nil {
			return nil, err
		}
	}
	listeners := []*bootstrapTLSListener{&listener, m.Listeners.Inbox, m.Listeners.Workspace, m.Listeners.Execution, m.Listeners.Gateway, gatewayHTTP,
		access.inboxDecision.tlsListener(), access.workspaceDecision.tlsListener(), access.executionDecision.tlsListener(),
		access.gatewayDecision.tlsListener(), p.workspaceExecution.tlsListener()}
	if err := p.planRegisteredRuntimes(dir, listeners); err != nil {
		return nil, err
	}
	listeners = append(listeners, p.registeredListener.tlsListener())
	if err := validateBootstrapListenerSet(listeners[0], listeners[1:]...); err != nil {
		return nil, err
	}
	if m.Telemetry != nil {
		if err := m.Telemetry.validate(dir); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (m *bootstrapManifest) selectedRoleSections() bool {
	var access, inbox, workspace, execution, gateway bool
	for _, role := range m.Roles {
		switch config.Role(role) {
		case config.Access:
			if access {
				return false
			}
			access = true
		case config.Inbox:
			if inbox {
				return false
			}
			inbox = true
		case config.Workspace:
			if workspace {
				return false
			}
			workspace = true
		case config.Execution:
			if execution {
				return false
			}
			execution = true
		case config.Gateway:
			if gateway {
				return false
			}
			gateway = true
		default:
			return false
		}
	}
	return (access || inbox || workspace || execution || gateway) && inbox == (m.Inbox != nil) &&
		workspace == (m.Workspace != nil) && execution == (m.Execution != nil) && gateway == (m.Gateway != nil)
}

func validBootstrapName(name string) bool {
	return len(name) > 0 && len(name) <= 128 && strings.IndexFunc(name, func(r rune) bool {
		return !bootstrapASCIIAlphanumeric(r) && r != '.' && r != '_' && r != '-'
	}) < 0
}

func bootstrapASCIIAlphanumeric(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'
}

func validBootstrapPath(name string) bool {
	return !strings.ContainsAny(name, "\x00\r\n") && !strings.HasPrefix(name, "//") && !strings.HasPrefix(name, `\\`) &&
		(filepath.IsAbs(name) || filepath.IsLocal(name))
}

func bootstrapHTTPSOrigin(origin string) (string, bool) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.String() != origin {
		return "", false
	}
	host, port := u.Hostname(), u.Port()
	if port == "" {
		if strings.HasSuffix(u.Host, ":") {
			return "", false
		}
		port = "443"
	}
	if strings.HasPrefix(u.Host, "[") {
		addr, err := netip.ParseAddr(host)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return "", false
		}
	} else if !validBootstrapName(host) {
		return "", false
	}
	return host, config.ValidTCPAddress(net.JoinHostPort(host, port), false)
}

func (pair *bootstrapKeyPair) plan(dir string) bool {
	if !validBootstrapFilePath(pair.Cert) || !resolveBootstrapFile(dir, &pair.KeyFile) {
		return false
	}
	pair.Cert = input.ResolvePath(dir, pair.Cert)
	return true
}

func validBootstrapHexID(id string) bool {
	return len(id) == 32 && strings.IndexFunc(id, func(r rune) bool {
		return (r < '0' || r > '9') && (r < 'a' || r > 'f')
	}) < 0
}

func resolveBootstrapFile(dir string, path *string) bool {
	if !validBootstrapFilePath(*path) {
		return false
	}
	*path = input.ResolvePath(dir, *path)
	return true
}

func validBootstrapFilePath(path string) bool {
	if !validBootstrapPath(path) {
		return false
	}
	start := 0
	for i := range len(path) {
		if path[i] != '\\' && path[i] != '/' {
			continue
		}
		part := path[start:i]
		if (i != 0 && part == "") || part == "." || part == ".." {
			return false
		}
		start = i + 1
	}
	part := path[start:]
	return part != "" && part != "." && part != ".."
}
