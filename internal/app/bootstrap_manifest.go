package app

import (
	"bytes"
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

	"github.com/miinhho/agent-board/internal/platform/vault"
)

const (
	bootstrapVersion    = 1
	maxManifestBytes    = 64 << 10
	maxCertificateBytes = 64 << 10
)

const (
	bootstrapPublicListener = "listener.cert"
	bootstrapPublicAccessCA = "access.ca"
	bootstrapPublicInbox    = "access.client.inbox.cert"
	bootstrapPublicWork     = "access.client.workspace.cert"
	bootstrapPublicProvider = "workspace.ca"
	bootstrapPublicOTLPCA   = "telemetry.ca"
	bootstrapPublicOTLPCert = "telemetry.client.cert"
)

func validBootstrapPublicSlot(name string) bool {
	switch name {
	case bootstrapPublicListener, bootstrapPublicAccessCA, bootstrapPublicInbox, bootstrapPublicWork,
		bootstrapPublicProvider, bootstrapPublicOTLPCA, bootstrapPublicOTLPCert:
		return true
	default:
		return false
	}
}

var errBootstrapManifest = errors.New("invalid deployment manifest")

type bootstrapManifest struct {
	Version   uint     `json:"version"`
	ScopeID   string   `json:"scope_id"`
	Roles     []string `json:"roles"`
	Listeners struct {
		GRPC string            `json:"grpc"`
		TLS  *bootstrapKeyPair `json:"tls"`
	} `json:"listeners"`
	Access    bootstrapAccessManifest     `json:"access"`
	Inbox     *bootstrapInboxManifest     `json:"inbox"`
	Workspace *bootstrapWorkspaceManifest `json:"workspace"`
	Telemetry *bootstrapOTLPManifest      `json:"telemetry"`
	Secrets   bootstrapSecretSource       `json:"secrets"`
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
	Database      bootstrapSQLite `json:"database"`
	LeaseDuration string          `json:"lease_duration"`
}

func (m *bootstrapInboxManifest) plan(dir string) (string, time.Duration, error) {
	database, err := m.Database.plan(dir, Inbox)
	if err != nil {
		return "", 0, err
	}
	lease, err := parseConfiguredDuration(m.LeaseDuration, 30*time.Second)
	if err != nil {
		return "", 0, fmt.Errorf("%w: inbox.lease_duration", errBootstrapManifest)
	}
	return database, lease, nil
}

type bootstrapSecretSource struct {
	Source       string `json:"source"`
	Path         string `json:"path"`
	Unlock       string `json:"unlock"`
	IdentityPath string `json:"identity_path"`
}

type bootstrapPlan struct {
	binding       vault.Binding
	listen        string
	listenerTLS   *bootstrapKeyPair
	access        bootstrapAccessPlan
	inboxDatabase string
	inboxLease    time.Duration
	workspace     *bootstrapWorkspacePlan
	telemetry     *bootstrapOTLPPlan
	secrets       bootstrapSecretSource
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
		return bootstrapPlan{}, fmt.Errorf("%w: select Access, Inbox and/or Workspace without duplicates and supply only their role sections", errBootstrapManifest)
	}
	if err := validateListen(m.Listeners.GRPC, m.Listeners.TLS != nil); err != nil {
		return bootstrapPlan{}, fmt.Errorf("%w: listeners.grpc: %s", errBootstrapManifest, err)
	}
	if m.Listeners.TLS != nil && !m.Listeners.TLS.plan(dir, vault.TLSPrivateKey) {
		return bootstrapPlan{}, fmt.Errorf("%w: listeners.tls", errBootstrapManifest)
	}
	access, err := m.Access.plan(dir, m.Roles, m.Listeners.TLS)
	if err != nil {
		return bootstrapPlan{}, err
	}
	var inboxDatabase string
	var lease time.Duration
	if m.Inbox != nil {
		inboxDatabase, lease, err = m.Inbox.plan(dir)
		if err != nil {
			return bootstrapPlan{}, err
		}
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
		binding:       vault.Binding{ScopeID: m.ScopeID, Roles: m.Roles},
		listen:        m.Listeners.GRPC,
		listenerTLS:   m.Listeners.TLS,
		access:        access,
		inboxDatabase: inboxDatabase,
		inboxLease:    lease,
		workspace:     workspace,
		telemetry:     telemetry,
		secrets:       m.Secrets,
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
	var access, inbox, workspace bool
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
		default:
			return false
		}
	}
	return (access || inbox || workspace) && inbox == (m.Inbox != nil) && workspace == (m.Workspace != nil)
}

func validBootstrapName(name string) bool {
	return len(name) > 0 && len(name) <= 128 && strings.IndexFunc(name, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-')
	}) < 0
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
		return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f')
	}) < 0
}

func (source *bootstrapSecretSource) plan(dir string) bool {
	if !validBootstrapFilePath(source.Path) {
		return false
	}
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
	source, identity       io.Reader
	listenerCert, accessCA io.Reader
	accessCerts            map[Role]io.Reader
	providerCA             io.Reader
	otlpCA, otlpClientCert io.Reader
}

type bootstrapReady struct {
	listen, inboxDatabase string
	inboxLease            time.Duration
	listenerTLS           *tls.Config
	access                bootstrapAccessReady
	workspace             *bootstrapWorkspaceReady
	telemetry             *bootstrapOTLPReady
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

func (p bootstrapPlan) preflightSnapshot(in bootstrapInputs, snapshot *vault.Snapshot) (bootstrapReady, error) {
	var serverTLS *tls.Config
	if p.listenerTLS != nil {
		cert, err := bootstrapCertificate(snapshot, *p.listenerTLS, in.listenerCert, x509.ExtKeyUsageServerAuth)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("listeners.tls: %w", err)
		}
		serverTLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	access, err := p.access.preflight(snapshot, p.binding.Roles, in, serverTLS)
	if err != nil {
		return bootstrapReady{}, err
	}
	var workspace *bootstrapWorkspaceReady
	if p.workspace != nil {
		workspace, err = p.workspace.preflight(snapshot, in.providerCA)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("workspace provider: %w", err)
		}
	}
	var telemetry *bootstrapOTLPReady
	if p.telemetry != nil {
		telemetry, err = p.telemetry.preflight(snapshot, in.otlpCA, in.otlpClientCert)
		if err != nil {
			return bootstrapReady{}, fmt.Errorf("telemetry: %w", err)
		}
	}
	return bootstrapReady{
		listen: p.listen, inboxDatabase: p.inboxDatabase, inboxLease: p.inboxLease,
		listenerTLS: serverTLS, access: access,
		workspace: workspace,
		telemetry: telemetry,
	}, nil
}

func (p bootstrapPlan) readSnapshot(in bootstrapInputs, passphrase []byte) (*vault.Snapshot, error) {
	if in.source != nil {
		switch p.secrets.Source {
		case "mounted":
			if in.identity == nil && len(passphrase) == 0 {
				return vault.ReadMounted(in.source, p.binding)
			}
		case "age":
			switch p.secrets.Unlock {
			case "passphrase":
				if in.identity == nil {
					return vault.ReadPassphrase(in.source, passphrase, p.binding)
				}
			case "identity":
				if in.identity != nil && len(passphrase) == 0 {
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

func bootstrapCertificate(snapshot *vault.Snapshot, pair bootstrapKeyPair, in io.Reader, usage x509.ExtKeyUsage) (tls.Certificate, error) {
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
	data, err := readBootstrapCertificate(in)
	if err != nil {
		return nil, err
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errors.New("invalid certificate bundle")
	}
	roots := x509.NewCertPool()
	for rest := data; len(rest) != 0; rest = bytes.TrimSpace(rest) {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, errors.New("invalid certificate bundle")
		}
		// Decode searches past malformed blocks. Limit it to this block so
		// a later valid CA cannot hide a damaged one.
		current, next := rest, []byte(nil)
		if i := bytes.Index(rest, []byte("\n-----BEGIN ")); i >= 0 {
			current, next = rest[:i+1], rest[i+1:]
		}
		block, trailing := pem.Decode(current)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 || len(bytes.TrimSpace(trailing)) != 0 {
			return nil, errors.New("invalid certificate bundle")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !cert.IsCA {
			return nil, errors.New("invalid CA certificate")
		}
		roots.AddCert(cert)
		rest = next
	}
	return roots, nil
}
