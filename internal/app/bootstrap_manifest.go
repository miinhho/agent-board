package app

import (
	"bytes"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

const (
	bootstrapVersion    = 1
	maxManifestBytes    = 64 << 10
	maxCertificateBytes = 64 << 10
)

var errBootstrapManifest = errors.New("invalid deployment manifest")

type bootstrapManifest struct {
	Version   uint     `json:"version"`
	ScopeID   string   `json:"scope_id"`
	Roles     []string `json:"roles"`
	Listeners struct {
		GRPC               string                     `json:"grpc"`
		TLS                *bootstrapKeyPair          `json:"tls"`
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
	Secrets       bootstrapSecretSource       `json:"secrets"`
}

type bootstrapKeyPair struct {
	Cert   string    `json:"cert"`
	KeyRef vault.Ref `json:"key_ref"`
}

type bootstrapSQLite struct {
	Driver  string `json:"driver"`
	DataDir string `json:"data_dir"`
}

func (s bootstrapSQLite) plan(dir string, role Role) (string, error) {
	if s.Driver != "sqlite" || !validBootstrapPath(s.DataDir) {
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

type bootstrapSecretSource struct {
	Source                           string `json:"source"`
	Path                             string `json:"path"`
	Unlock                           string `json:"unlock"`
	IdentityPath                     string `json:"identity_path"`
	literalPath, literalIdentityPath string
}

type bootstrapPlan struct {
	binding            vault.Binding
	listen             string
	listenerTLS        *bootstrapKeyPair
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
	secrets            bootstrapSecretSource
}

// parseBootstrapManifest uses the already resolved directory of the opened
// manifest. The resulting paths are locators, not proof of trusted custody.
func parseBootstrapManifest(data []byte, dir string) (bootstrapPlan, error) {
	if len(data) > maxManifestBytes || !filepath.IsAbs(dir) {
		return bootstrapPlan{}, errBootstrapManifest
	}
	var m bootstrapManifest
	if !decodeBootstrapJSON(data, &m) {
		return bootstrapPlan{}, errBootstrapManifest
	}
	if m.Version != bootstrapVersion || !validBootstrapName(m.ScopeID) {
		return bootstrapPlan{}, fmt.Errorf("%w: version or scope_id", errBootstrapManifest)
	}
	if !m.selectedRoleSections() {
		return bootstrapPlan{}, fmt.Errorf("%w: select Access, Inbox, Workspace, Execution and/or Gateway without duplicates and supply only their role sections", errBootstrapManifest)
	}
	if err := validateListen(m.Listeners.GRPC, m.Listeners.TLS != nil); err != nil {
		return bootstrapPlan{}, fmt.Errorf("%w: listeners.grpc: %s", errBootstrapManifest, err)
	}
	if m.Listeners.TLS != nil && !m.Listeners.TLS.plan(dir, vault.TLSPrivateKey) {
		return bootstrapPlan{}, fmt.Errorf("%w: listeners.tls", errBootstrapManifest)
	}
	managedWorkspace := m.Workspace != nil && m.Workspace.CreateLimits != nil
	if (managedWorkspace || m.Execution != nil || m.Gateway != nil) && m.Listeners.TLS == nil {
		return bootstrapPlan{}, fmt.Errorf("%w: managed Workspace, Execution and Gateway require listener TLS", errBootstrapManifest)
	}
	access, err := m.Access.plan(dir, m.Roles, m.Listeners.TLS, managedWorkspace)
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
	if extra := m.Listeners.Inbox; extra != nil && (m.Inbox == nil || access.database == "" || !extra.plan(dir)) {
		return bootstrapPlan{}, fmt.Errorf("%w: listeners.inbox requires joined Access and Inbox", errBootstrapManifest)
	}
	workspaceExtra := managedWorkspace && (access.database != "" || m.Inbox != nil)
	if extra := m.Listeners.Workspace; (extra != nil) != workspaceExtra || extra != nil && !extra.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: joined managed Workspace requires listeners.workspace; standalone Workspace owns listeners.grpc", errBootstrapManifest)
	}
	executionExtra := m.Execution != nil && (access.database != "" || m.Inbox != nil || managedWorkspace)
	if extra := m.Listeners.Execution; (extra != nil) != executionExtra || extra != nil && !extra.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: joined Execution requires listeners.execution; standalone Execution owns listeners.grpc", errBootstrapManifest)
	}
	workspaceExecution, err := m.Listeners.WorkspaceExecution.plan(dir, Execution)
	if err != nil {
		return bootstrapPlan{}, err
	}
	if workspaceExecution != nil && (!managedWorkspace || m.Execution != nil) ||
		m.Execution != nil && m.Workspace != nil && !managedWorkspace {
		return bootstrapPlan{}, fmt.Errorf("%w: tracked Workspace requires managed policy and exactly one local or split Execution path", errBootstrapManifest)
	}
	needsGrants := m.Execution != nil || workspaceExecution != nil
	if needsGrants != (m.TrackedGrants != nil) || needsGrants && !m.TrackedGrants.valid() {
		return bootstrapPlan{}, fmt.Errorf("%w: tracked_grants require distinct typed run and stop keys", errBootstrapManifest)
	}
	var execution *bootstrapExecutionPlan
	if m.Execution != nil {
		execution, err = m.Execution.plan(dir, managedWorkspace, m.Inbox != nil)
		if err != nil {
			return bootstrapPlan{}, err
		}
	}
	gatewayExtra := m.Gateway != nil && (access.database != "" || m.Inbox != nil || managedWorkspace || m.Execution != nil)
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
	root := bootstrapTLSListener{GRPC: m.Listeners.GRPC}
	if m.Listeners.TLS != nil {
		root.TLS = *m.Listeners.TLS
	}
	if err := validateBootstrapListenerSet(&root, m.Listeners.Inbox, m.Listeners.Workspace, m.Listeners.Execution, m.Listeners.Gateway, gatewayHTTP,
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
	var telemetry *bootstrapOTLPPlan
	if m.Telemetry != nil {
		telemetry, err = m.Telemetry.plan(dir)
		if err != nil {
			return bootstrapPlan{}, err
		}
	}
	if !m.Secrets.plan(dir) {
		return bootstrapPlan{}, fmt.Errorf("%w: secrets requires one explicit source and valid unlock inputs", errBootstrapManifest)
	}
	return bootstrapPlan{
		binding:            vault.Binding{ScopeID: m.ScopeID, Roles: m.Roles},
		listen:             m.Listeners.GRPC,
		listenerTLS:        m.Listeners.TLS,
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
		secrets:            m.Secrets,
	}, nil
}

func decodeBootstrapJSON[T any](data []byte, dst *T) bool {
	if !utf8.Valid(data) || !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
		return false
	}
	keys := json.NewDecoder(bytes.NewReader(data))
	keys.UseNumber()
	return checkConfigKeys(keys, reflect.TypeFor[T](), true) == nil && json.Unmarshal(data, dst) == nil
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
	return host, validTCPAddress(net.JoinHostPort(host, port), false)
}

func (pair *bootstrapKeyPair) plan(dir string, typ vault.EntryType) bool {
	if !validBootstrapFilePath(pair.Cert) || !validBootstrapRef(pair.KeyRef, typ) {
		return false
	}
	pair.Cert = resolvePath(dir, pair.Cert)
	return true
}

func validBootstrapRef(ref vault.Ref, typ vault.EntryType) bool {
	return ref.Type == typ && validBootstrapHexID(string(ref.ID))
}

func validBootstrapHexID(id string) bool {
	return len(id) == 32 && strings.IndexFunc(id, func(r rune) bool {
		return (r < '0' || r > '9') && (r < 'a' || r > 'f')
	}) < 0
}

func (source *bootstrapSecretSource) plan(dir string) bool {
	if !validBootstrapFilePath(source.Path) {
		return false
	}
	source.literalPath = source.Path
	source.Path = resolvePath(dir, source.Path)
	switch source.Source {
	case "mounted":
		return source.Unlock == "" && source.IdentityPath == ""
	case "age":
		switch source.Unlock {
		case "passphrase":
			return source.IdentityPath == ""
		case "identity":
			if validBootstrapFilePath(source.IdentityPath) {
				source.literalIdentityPath = source.IdentityPath
				source.IdentityPath = resolvePath(dir, source.IdentityPath)
				return filepath.Clean(source.IdentityPath) != filepath.Clean(source.Path)
			}
		}
	}
	return false
}

func validBootstrapFilePath(path string) bool {
	if !validBootstrapPath(path) {
		return false
	}
	// Check before resolving relative locators so a custody reader never
	// receives a cleaned substitute for the selected file's raw path.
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

// The caller owns path custody, pins the selected handles and closes them.
// Preflight reads only these inputs; it has no resource activation hooks.
type bootstrapInputs struct {
	source, identity                                                                           io.Reader
	mounted                                                                                    *bootstrapMountedSource
	listenerCert, accessCA                                                                     io.Reader
	inboxListenerCert, inboxDecisionCert                                                       io.Reader
	inboxClientCA, inboxClientLeaf, inboxServerLeaf                                            io.Reader
	workspaceListenerCert, workspaceDecisionCert                                               io.Reader
	workspaceClientCA, workspaceClientLeaf                                                     io.Reader
	workspaceServerCA, workspaceServerLeaf                                                     io.Reader
	executionListenerCert, executionDecisionCert                                               io.Reader
	executionAccessClientCA, executionAccessClientLeaf, executionAccessCA, executionAccessLeaf io.Reader
	workspaceExecutionCert, workspaceExecutionCA, workspaceExecutionLeaf                       io.Reader
	executionWorkspaceCA, executionWorkspaceLeaf, executionWorkspaceClient                     io.Reader
	executionInboxCA, executionInboxLeaf                                                       io.Reader
	gatewayListenerCert, gatewayHTTP, gatewayUpstreamCA, gatewayDecisionCert                   io.Reader
	gatewayAccessClientCA, gatewayAccessClientLeaf, gatewayAccessCA, gatewayAccessLeaf         io.Reader
	accessCerts                                                                                map[Role]io.Reader
	providerCA, execdCA                                                                        io.Reader
	otlpCA, otlpClientCert                                                                     io.Reader
	databases                                                                                  map[Role]bootstrapDatabaseInputs
}

type bootstrapReady struct {
	listen             string
	databases          map[Role]bootstrapDatabaseReady
	inboxLease         time.Duration
	listenerTLS        *tls.Config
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

// Format keeps the compiled private keys out of diagnostics.
func (bootstrapReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted bootstrap settings]")
}

func (p bootstrapPlan) preflight(in bootstrapInputs, passphrase []byte) (bootstrapReady, error) {
	if err := p.preflightAmbient(); err != nil {
		return bootstrapReady{}, err
	}
	snapshot, err := p.readSnapshot(in, passphrase)
	if err != nil {
		return bootstrapReady{}, fmt.Errorf("secrets: %w", err)
	}
	return p.preflightSnapshot(in, snapshot)
}

func (p bootstrapPlan) preflightAmbient() error {
	if p.telemetry != nil {
		if err := p.telemetry.signals.rejectAmbient(); err != nil {
			return fmt.Errorf("%w: %w", errBootstrapAmbient, err)
		}
	}
	return nil
}

// Resolve returns a caller-owned value that preflight may clear.
type bootstrapSecretResolver interface {
	Resolve(vault.Ref) ([]byte, error)
}

func (p bootstrapPlan) preflightSnapshot(in bootstrapInputs, snapshot bootstrapSecretResolver) (bootstrapReady, error) {
	var storage [22]crypto.PublicKey
	keys := bootstrapTLSKeys(storage[:0])
	databases, err := p.prepareDatabases(snapshot, in.databases, &keys)
	if err != nil {
		return bootstrapReady{}, err
	}
	var serverTLS *tls.Config
	if p.listenerTLS != nil {
		l := bootstrapTLSListener{GRPC: p.listen, TLS: *p.listenerTLS}
		ready, err := l.preflight(snapshot, in.listenerCert, &keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.tls: %w", err)
		}
		serverTLS = ready.tls
	}
	var inboxListener bootstrapListenerReady
	if p.inboxListener != nil {
		var err error
		inboxListener, err = p.inboxListener.preflight(snapshot, in.inboxListenerCert, &keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.inbox: %w", err)
		}
	}
	var workspaceListener bootstrapListenerReady
	if p.workspaceListener != nil {
		var err error
		workspaceListener, err = p.workspaceListener.preflight(snapshot, in.workspaceListenerCert, &keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.workspace: %w", err)
		}
	}
	var executionListener bootstrapListenerReady
	if p.executionListener != nil {
		var err error
		executionListener, err = p.executionListener.preflight(snapshot, in.executionListenerCert, &keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.execution: %w", err)
		}
	}
	workspaceExecution, err := p.workspaceExecution.preflight(snapshot, in.workspaceExecutionCert, in.workspaceExecutionCA, in.workspaceExecutionLeaf, &keys)
	if err != nil {
		return bootstrapReady{}, fmt.Errorf("listeners.workspace_execution: %w", err)
	}
	var trackedGrants *auth.TrackedGrant
	if p.trackedGrants != nil {
		trackedGrants, err = p.trackedGrants.preflight(snapshot, p.access.authorityID)
		if err != nil {
			return bootstrapReady{}, err
		}
	}
	var execution *bootstrapExecutionReady
	if p.execution != nil {
		execution, err = p.execution.preflight(snapshot, p.access.authorityID, in, &keys)
		if err != nil {
			return bootstrapReady{}, err
		}
	}
	var gatewayListener bootstrapListenerReady
	if p.gatewayListener != nil {
		gatewayListener, err = p.gatewayListener.preflight(snapshot, in.gatewayListenerCert, &keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.gateway: %w", err)
		}
	}
	var gateway *bootstrapGatewayReady
	if p.gateway != nil {
		gateway, err = p.gateway.preflight(snapshot, in.gatewayUpstreamCA, in.gatewayHTTP, &keys)
		if err != nil {
			return bootstrapReady{}, err
		}
	}
	access, err := p.access.preflight(snapshot, p.binding.Roles, in, &keys)
	if err != nil {
		return bootstrapReady{}, err
	}
	var workspace *bootstrapWorkspaceReady
	if p.workspace != nil {
		workspace, err = p.workspace.preflight(snapshot, in.providerCA, in.execdCA)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("workspace provider: %w", err)
		}
	}
	var telemetry *bootstrapOTLPReady
	if p.telemetry != nil {
		telemetry, err = p.telemetry.preflight(snapshot, in.otlpCA, in.otlpClientCert, &keys)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("telemetry: %w", err)
		}
	}
	return bootstrapReady{
		listen: p.listen, databases: databases, inboxLease: p.inboxLease,
		listenerTLS: serverTLS, access: access,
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

func (p bootstrapPlan) readSnapshot(in bootstrapInputs, passphrase []byte) (*vault.Snapshot, error) {
	if in.source != nil {
		switch p.secrets.Source {
		case "mounted":
			if in.identity == nil && len(passphrase) == 0 {
				if in.mounted != nil {
					return vault.ReadMountedPinned(in.source, p.binding, in.mounted.bundlePin)
				}
				return vault.ReadMounted(in.source, p.binding)
			}
		case "age":
			switch p.secrets.Unlock {
			case "passphrase":
				if in.identity == nil && in.mounted == nil {
					return vault.ReadPassphrase(in.source, passphrase, p.binding)
				}
			case "identity":
				if in.identity != nil && len(passphrase) == 0 {
					if in.mounted != nil {
						return vault.ReadX25519Pinned(in.source, in.identity, p.binding, in.mounted.bundlePin, in.mounted.identityPin)
					}
					return vault.ReadX25519(in.source, in.identity, p.binding)
				}
			}
		}
	}
	return nil, vault.ErrRead
}

func readBootstrapCertificate(in io.Reader) ([]byte, error) {
	if in != nil {
		data, err := io.ReadAll(io.LimitReader(in, maxCertificateBytes+1))
		if err == nil && len(data) > 0 && len(data) <= maxCertificateBytes {
			return data, nil
		}
	}
	return nil, errors.New("cannot read certificate input")
}

func bootstrapCertificate(snapshot bootstrapSecretResolver, pair bootstrapKeyPair, in io.Reader, usage x509.ExtKeyUsage) (tls.Certificate, error) {
	key, err := snapshot.Resolve(pair.KeyRef)
	if err != nil {
		return tls.Certificate{}, err
	}
	defer clear(key)
	return bootstrapCertificateWithKey(in, key, usage)
}

func bootstrapCertificateWithKey(in io.Reader, key []byte, usage x509.ExtKeyUsage) (tls.Certificate, error) {
	certPEM, err := readBootstrapCertificate(in)
	if err != nil {
		return tls.Certificate{}, err
	}
	cert, err := tls.X509KeyPair(certPEM, key)
	// GODEBUG=x509keypairleaf=0 leaves Leaf unset even for a valid pair.
	if err == nil && cert.Leaf == nil {
		cert.Leaf, err = x509.ParseCertificate(cert.Certificate[0])
	}
	if err != nil {
		return tls.Certificate{}, errors.New("invalid certificate and private key pair")
	}
	for _, der := range cert.Certificate[1:] {
		if _, err := x509.ParseCertificate(der); err != nil {
			return tls.Certificate{}, errors.New("invalid certificate chain")
		}
	}
	if len(cert.Leaf.ExtKeyUsage) == 0 && len(cert.Leaf.UnknownExtKeyUsage) == 0 {
		return cert, nil
	}
	for _, permitted := range cert.Leaf.ExtKeyUsage {
		if permitted == usage || permitted == x509.ExtKeyUsageAny {
			return cert, nil
		}
	}
	return tls.Certificate{}, errors.New("certificate does not permit its configured TLS use")
}

func bootstrapRoots(in io.Reader) (*x509.CertPool, error) {
	roots := x509.NewCertPool()
	if err := readBootstrapCertificateBlocks(in, func(der []byte) error {
		cert, err := x509.ParseCertificate(der)
		if err != nil || !cert.IsCA {
			return errors.New("invalid CA certificate")
		}
		roots.AddCert(cert)
		return nil
	}); err != nil {
		return nil, err
	}
	return roots, nil
}

func readBootstrapCertificateBlocks(in io.Reader, visit func([]byte) error) error {
	data, err := readBootstrapCertificate(in)
	if err != nil {
		return err
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return errors.New("invalid certificate bundle")
	}
	for rest := data; len(rest) != 0; rest = bytes.TrimSpace(rest) {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN CERTIFICATE-----")) {
			return errors.New("invalid certificate bundle")
		}
		// Decode searches past malformed blocks. Isolate each block so a
		// later valid certificate cannot hide a damaged one.
		current, next := rest, []byte(nil)
		if i := bytes.Index(rest, []byte("\n-----BEGIN ")); i >= 0 {
			current, next = rest[:i+1], rest[i+1:]
		}
		block, trailing := pem.Decode(current)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 || len(bytes.TrimSpace(trailing)) != 0 {
			return errors.New("invalid certificate bundle")
		}
		if err := visit(block.Bytes); err != nil {
			return err
		}
		rest = next
	}
	return nil
}
