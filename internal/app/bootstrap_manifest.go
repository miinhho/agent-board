package app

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

type bootstrapSQLite struct {
	Driver  string `json:"driver"`
	DataDir string `json:"data_dir"`
}

func (s bootstrapSQLite) plan(dir string, role Role) (string, error) {
	if s.Driver != "sqlite" || !validBootstrapFilePath(s.DataDir) {
		return "", fmt.Errorf("%w: %s.database requires SQLite and data_dir", errBootstrapManifest, role)
	}
	return filepath.Join(resolvePath(dir, s.DataDir), string(role)+".sqlite"), nil
}

type bootstrapInboxManifest struct {
	Database      bootstrapDatabase `json:"database"`
	LeaseDuration string            `json:"lease_duration"`
}

func (m *bootstrapInboxManifest) lease() (time.Duration, error) {
	lease, err := parseConfiguredDuration(m.LeaseDuration, 30*time.Second)
	if err != nil {
		return 0, fmt.Errorf("%w: inbox.lease_duration", errBootstrapManifest)
	}
	return lease, nil
}

type bootstrapPlan struct {
	roles              []string
	listener           bootstrapTLSListener
	inboxListener      *bootstrapTLSListener
	workspaceListener  *bootstrapTLSListener
	executionListener  *bootstrapTLSListener
	gatewayListener    *bootstrapTLSListener
	workspaceExecution *bootstrapDecisionPlan
	trackedGrants      *bootstrapGrants
	execution          *bootstrapExecutionPlan
	gateway            *bootstrapGatewayPlan
	access             bootstrapAccessPlan
	databases          map[Role]bootstrapDatabasePlan
	inboxLease         time.Duration
	workspace          *bootstrapWorkspacePlan
	telemetry          *bootstrapOTLPPlan
}

func parseBootstrapManifest(data []byte, dir string) (bootstrapPlan, error) {
	if len(data) > maxManifestBytes || !filepath.IsAbs(dir) {
		return bootstrapPlan{}, errBootstrapManifest
	}
	var m bootstrapManifest
	if !config.DecodeDeploymentJSON(data, &m) {
		return bootstrapPlan{}, errBootstrapManifest
	}
	if m.Version != bootstrapVersion {
		return bootstrapPlan{}, fmt.Errorf("%w: version", errBootstrapManifest)
	}
	if !m.selectedRoleSections() {
		return bootstrapPlan{}, fmt.Errorf("%w: select Access, Inbox, Workspace, Execution and/or Gateway without duplicates and supply only their role sections", errBootstrapManifest)
	}
	listener := bootstrapTLSListener{GRPC: m.Listeners.GRPC, TLS: m.Listeners.TLS}
	if !listener.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: listeners.grpc requires a valid address and TLS key pair", errBootstrapManifest)
	}
	hasWorkspace := m.Workspace != nil
	access, err := m.Access.plan(dir, m.Roles, listener.TLS.KeyFile, hasWorkspace)
	if err != nil {
		return bootstrapPlan{}, err
	}
	databases, err := m.databasePlans(dir)
	if err != nil {
		return bootstrapPlan{}, err
	}
	var lease time.Duration
	if m.Inbox != nil {
		lease, err = m.Inbox.lease()
		if err != nil {
			return bootstrapPlan{}, err
		}
	}
	localAccess := databases[bootstrapAccessRole].selected()
	inboxExtra := m.Inbox != nil && localAccess
	if extra := m.Listeners.Inbox; (extra != nil) != inboxExtra || extra != nil && !extra.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: joined Access and Inbox require listeners.inbox", errBootstrapManifest)
	}
	workspaceExtra := hasWorkspace && (localAccess || m.Inbox != nil)
	if extra := m.Listeners.Workspace; (extra != nil) != workspaceExtra || extra != nil && !extra.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: joined managed Workspace requires listeners.workspace; standalone Workspace owns listeners.grpc", errBootstrapManifest)
	}
	executionExtra := m.Execution != nil && (localAccess || m.Inbox != nil || hasWorkspace)
	if extra := m.Listeners.Execution; (extra != nil) != executionExtra || extra != nil && !extra.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: joined Execution requires listeners.execution; standalone Execution owns listeners.grpc", errBootstrapManifest)
	}
	workspaceExecution, err := m.Listeners.WorkspaceExecution.plan(dir, Execution)
	if err != nil {
		return bootstrapPlan{}, err
	}
	if workspaceExecution != nil && (!hasWorkspace || m.Execution != nil) {
		return bootstrapPlan{}, fmt.Errorf("%w: tracked Workspace requires managed policy and exactly one local or split Execution path", errBootstrapManifest)
	}
	needsGrants := m.Execution != nil || workspaceExecution != nil
	if needsGrants != (m.TrackedGrants != nil) || needsGrants && !m.TrackedGrants.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: tracked_grants require distinct run and stop key files", errBootstrapManifest)
	}
	var execution *bootstrapExecutionPlan
	if m.Execution != nil {
		execution, err = m.Execution.plan(dir, hasWorkspace, m.Inbox != nil)
		if err != nil {
			return bootstrapPlan{}, err
		}
	}
	gatewayExtra := m.Gateway != nil && (localAccess || m.Inbox != nil || hasWorkspace || m.Execution != nil)
	if extra := m.Listeners.Gateway; (extra != nil) != gatewayExtra || extra != nil && !extra.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: joined Gateway requires listeners.gateway; standalone Gateway owns listeners.grpc", errBootstrapManifest)
	}
	var gateway *bootstrapGatewayPlan
	var gatewayHTTP *bootstrapTLSListener
	if m.Gateway != nil {
		gateway, err = m.Gateway.plan(dir)
		if err != nil {
			return bootstrapPlan{}, err
		}
		gatewayHTTP = gateway.http
	}
	if err := validateBootstrapListenerSet(&listener, m.Listeners.Inbox, m.Listeners.Workspace, m.Listeners.Execution, m.Listeners.Gateway, gatewayHTTP,
		access.inboxDecision.tlsListener(), access.workspaceDecision.tlsListener(), access.executionDecision.tlsListener(),
		access.gatewayDecision.tlsListener(), workspaceExecution.tlsListener()); err != nil {
		return bootstrapPlan{}, err
	}
	var workspace *bootstrapWorkspacePlan
	if m.Workspace != nil {
		workspace, err = m.Workspace.plan(dir)
		if err != nil {
			return bootstrapPlan{}, err
		}
	}
	if gateway != nil {
		if err := validateWorkspaceCommandBindings(workspace, gateway.workspaceBindings); err != nil {
			return bootstrapPlan{}, err
		}
	}
	var telemetry *bootstrapOTLPPlan
	if m.Telemetry != nil {
		telemetry, err = m.Telemetry.plan(dir)
		if err != nil {
			return bootstrapPlan{}, err
		}
	}
	return bootstrapPlan{
		roles:              m.Roles,
		listener:           listener,
		inboxListener:      m.Listeners.Inbox,
		workspaceListener:  m.Listeners.Workspace,
		executionListener:  m.Listeners.Execution,
		gatewayListener:    m.Listeners.Gateway,
		gateway:            gateway,
		workspaceExecution: workspaceExecution,
		trackedGrants:      m.TrackedGrants,
		execution:          execution,
		access:             access,
		databases:          databases,
		inboxLease:         lease,
		workspace:          workspace,
		telemetry:          telemetry,
	}, nil
}

func (m *bootstrapManifest) selectedRoleSections() bool {
	var access, inbox, workspace, execution, gateway bool
	for _, role := range m.Roles {
		switch Role(role) {
		case bootstrapAccessRole:
			if access {
				return false
			}
			access = true
		case Inbox:
			if inbox {
				return false
			}
			inbox = true
		case Workspace:
			if workspace {
				return false
			}
			workspace = true
		case Execution:
			if execution {
				return false
			}
			execution = true
		case Gateway:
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
	pair.Cert = resolvePath(dir, pair.Cert)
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
	*path = resolvePath(dir, *path)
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
