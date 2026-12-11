package config

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

type Settings struct {
	Deployment
	Gateway             *GatewayRoutes
	Execution           *ExecutionPlan
	DataDir             string
	Identity            identity.Namespaces
	Credentials         *auth.Credentials
	WorkspaceDelegation *auth.Delegation
	CommandDelegation   *auth.Delegation
	WorkspaceProvider   opensandbox.Config
	WorkspaceConfig     workspace.Config
	InboxLease          time.Duration
	WorkspaceCommands   map[gateway.CommandTarget]WorkspaceCommand
	RemoteCommands      []RemoteCommand
	Runtimes            []RuntimeSpec
}

// Format excludes service credentials and enrollment data from diagnostics.
func (Settings) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted configured settings]")
}

func (s Settings) Serves(role Role) bool { return slices.Contains(s.Roles, role) }

type settingsResolver struct {
	input ServiceSettings
	Settings
}

// Resolve validates only the selected legacy services and does not start them.
func Resolve(cfg Config) (Settings, error) {
	roles, err := SelectedRoles(cfg.Role)
	if err != nil {
		return Settings{}, err
	}
	path, err := filepath.Abs(cfg.ConfigFile)
	if err == nil {
		path, err = filepath.EvalSymlinks(path)
	}
	if err != nil {
		return Settings{}, errors.New("cannot resolve configuration file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Settings{}, errors.New("cannot read configuration file")
	}
	defer clear(data)
	r := settingsResolver{Settings: Settings{Deployment: Deployment{Roles: roles, Listen: cfg.Listen, Databases: make(map[Role]Database, len(roles))}}}
	if err := DecodeConfiguredJSON(data, &r.input); err != nil {
		return Settings{}, err
	}
	if err := r.resolve(cfg.Listen, filepath.Dir(path)); err != nil {
		return Settings{}, err
	}
	return r.Settings, nil
}

func (r *settingsResolver) resolve(listen, dir string) error {
	r.DataDir = r.input.DataDir
	if len(r.input.Credentials) == 0 || len(r.input.Namespaces) == 0 {
		return errors.New("configured services require credentials and a namespace admission policy")
	}
	entries := make([]auth.Credential, 0, len(r.input.Credentials))
	for _, entry := range r.input.Credentials {
		entries = append(entries, auth.Credential{Token: entry.Token, Principal: entry.Principal.principal()})
	}
	var err error
	r.Credentials, err = auth.NewCredentials(entries)
	if err != nil {
		return err
	}
	memberships := make(map[string]identity.Membership, len(r.input.Namespaces))
	for name, entry := range r.input.Namespaces {
		membership := identity.Membership{
			Members:   make([]identity.Principal, 0, len(entry.Members)),
			Operators: make([]identity.Principal, 0, len(entry.Operators)),
		}
		for _, member := range entry.Members {
			membership.Members = append(membership.Members, member.principal())
		}
		for _, operator := range entry.Operators {
			membership.Operators = append(membership.Operators, operator.principal())
		}
		memberships[name] = membership
	}
	r.Identity, err = identity.NewNamespaces(memberships)
	if err != nil {
		return err
	}
	if r.input.TLS.Cert != "" || r.input.TLS.Key != "" {
		if r.input.TLS.Cert == "" || r.input.TLS.Key == "" {
			return errors.New("TLS requires both tls.cert and tls.key")
		}
		cert, err := tls.LoadX509KeyPair(resolvePath(dir, r.input.TLS.Cert), resolvePath(dir, r.input.TLS.Key))
		if err != nil {
			return errors.New("cannot load configured TLS certificate and key")
		}
		r.RPCTLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	if err := ValidateListen(listen, r.RPCTLS != nil); err != nil {
		return fmt.Errorf("gRPC listen: %w", err)
	}
	if (r.Serves(Workspace) || r.Serves(Execution)) && r.input.WorkspaceDelegation != "" {
		r.WorkspaceDelegation, err = auth.NewDelegation(r.input.WorkspaceDelegation)
		if err != nil {
			return fmt.Errorf("workspace delegation: %w", err)
		}
	}
	if (r.Serves(Gateway) || r.Serves(Workspace)) && r.input.CommandDelegation != "" {
		if r.input.CommandDelegation == r.input.WorkspaceDelegation {
			return errors.New("approved command and Workspace delegation secrets must differ")
		}
		r.CommandDelegation, err = auth.NewDelegation(r.input.CommandDelegation)
		if err != nil {
			return fmt.Errorf("approved command delegation: %w", err)
		}
	}
	r.input.WorkspaceDelegation, r.input.CommandDelegation = "", ""
	if r.DataDir != "" {
		r.DataDir = resolvePath(dir, r.DataDir)
		r.input.DataDir = r.DataDir
	}
	for _, role := range r.Roles {
		db, present := r.roleDatabase(role)
		if !present {
			return fmt.Errorf("configured role %q requires its service section", role)
		}
		target, err := r.input.storage(role, db)
		if err != nil {
			return err
		}
		if target.SQLite != "" {
			r.DataDir, err = canonicalPath(r.DataDir)
			if err == nil {
				r.input.DataDir = r.DataDir
				target.SQLite, err = canonicalPath(r.input.DatabasePath(string(role)))
			}
			if err != nil {
				return fmt.Errorf("cannot resolve %s SQLite path", role)
			}
			for _, other := range r.Databases {
				if other.SQLite == target.SQLite {
					return errors.New("selected roles must use separate SQLite files")
				}
			}
		}
		r.Databases[role] = target
	}
	if r.Serves(Workspace) {
		if err := r.resolveWorkspace(); err != nil {
			return err
		}
	}
	if r.Serves(Gateway) {
		if err := r.resolveGateway(listen, dir); err != nil {
			return err
		}
	}
	if r.Serves(Inbox) {
		r.InboxLease, err = parseConfiguredDuration(r.input.Inbox.LeaseDuration, 30*time.Second)
		if err != nil {
			return errors.New("inbox.lease_duration must be a positive duration")
		}
	}
	if r.Serves(Execution) {
		return r.resolveExecution()
	}
	return nil
}

func (r settingsResolver) roleDatabase(role Role) (*DatabaseSettings, bool) {
	switch role {
	case Gateway:
		if r.input.Gateway != nil {
			return r.input.Gateway.Database, true
		}
	case Workspace:
		if r.input.Workspace != nil {
			return r.input.Workspace.Database, true
		}
	case Inbox:
		if r.input.Inbox != nil {
			return r.input.Inbox.Database, true
		}
	case Execution:
		if r.input.Execution != nil {
			return r.input.Execution.Database, true
		}
	}
	return nil, false
}

func (r *settingsResolver) resolveWorkspace() error {
	cfg := r.input.Workspace
	var err error
	r.WorkspaceProvider, err = cfg.providerConfig()
	if err != nil {
		return err
	}
	ttl, err := parseConfiguredDuration(cfg.DefaultTTL, 15*time.Minute)
	if err != nil {
		return errors.New("workspace.default_ttl must be a positive duration")
	}
	maxTTL, err := parseConfiguredDuration(cfg.MaxTTL, time.Hour)
	if err != nil {
		return errors.New("workspace.max_ttl must be a positive duration")
	}
	r.WorkspaceConfig = workspace.Config{DefaultImage: cfg.DefaultImage, AllowedImages: cfg.AllowedImages, DefaultTTL: ttl, MaxTTL: maxTTL}
	if err := r.WorkspaceConfig.Validate(); err != nil {
		return err
	}
	r.WorkspaceCommands, err = compileWorkspaceCommands(cfg.Commands, r.input.Namespaces)
	return err
}

func (r *settingsResolver) resolveExecution() error {
	cfg := r.input.Execution
	if cfg.MaxConcurrent < 0 {
		return errors.New("execution.max_concurrent cannot be negative")
	}
	remoteInbox, remoteWorkspace := !r.Serves(Inbox), !r.Serves(Workspace)
	for _, peer := range []struct {
		name, address string
		remote        bool
	}{{"inbox_address", cfg.InboxAddress, remoteInbox}, {"workspace_address", cfg.WorkspaceAddress, remoteWorkspace}} {
		if !peer.remote && peer.address != "" {
			return fmt.Errorf("execution.%s conflicts with the selected local role", peer.name)
		}
		if peer.remote {
			if _, _, err := PeerTarget(peer.address); err != nil {
				return fmt.Errorf("invalid execution.%s: %w", peer.name, err)
			}
		}
	}
	if remoteWorkspace && r.WorkspaceDelegation == nil {
		return errors.New("remote Workspace requires Execution delegation")
	}
	if cfg.ControlAddress != "" && !ValidTCPAddress(cfg.ControlAddress, false) {
		return errors.New("execution.control_address must be the guest-visible host:port")
	}
	if err := cfg.validateWorkloads(r.Identity, remoteInbox || remoteWorkspace); err != nil {
		return err
	}
	r.Execution = &ExecutionPlan{
		MaxConcurrent: cfg.MaxConcurrent, InboxAddress: cfg.InboxAddress,
		WorkspaceAddress: cfg.WorkspaceAddress, ControlAddress: cfg.ControlAddress, workloads: cfg.Workloads,
	}
	r.ExecutionPeers = ExecutionPeers{
		Workspace: peerMode(!remoteWorkspace, cfg.WorkspaceAddress),
		Inbox:     peerMode(!remoteInbox, cfg.InboxAddress),
	}
	return nil
}

func (r *settingsResolver) resolveGateway(grpcListen, dir string) error {
	cfg := r.input.Gateway
	if cfg.HTTPListen == "" {
		if len(cfg.MCP)+len(cfg.A2A) != 0 || cfg.A2APush != nil || cfg.A2AOperator != nil {
			return errors.New("protocol paths require gateway.http_listen")
		}
	} else if err := ValidateListen(cfg.HTTPListen, r.RPCTLS != nil); err != nil {
		return fmt.Errorf("gateway.http_listen: %w", err)
	}
	if cfg.HTTPListen != "" && ListenConflict(grpcListen, cfg.HTTPListen) {
		return errors.New("gateway.http_listen conflicts with the gRPC listener")
	}
	routes := make(map[string]struct{}, len(cfg.MCP)+len(cfg.A2A)+1)
	checkRoute := func(path, ns, id string) error {
		_, known := r.input.Namespaces[ns]
		_, duplicate := routes[path]
		if !validRoute(path) || duplicate || !known || gateway.ValidateID(id) != nil {
			return errors.New("invalid or duplicate Gateway route or unknown route namespace")
		}
		routes[path] = struct{}{}
		return nil
	}
	for path, route := range cfg.MCP {
		if err := checkRoute(path, route.Namespace, route.VirtualServerID); err != nil {
			return err
		}
	}
	for path, route := range cfg.A2A {
		if err := checkRoute(path, route.Namespace, route.CapabilityID); err != nil {
			return err
		}
	}
	if cfg.A2APush != nil {
		if err := cfg.A2APush.Validate(); err != nil {
			return errors.New("invalid A2A push relay policy")
		}
		relay, _ := url.Parse(cfg.A2APush.RelayURL)
		if _, duplicate := routes[relay.Path]; duplicate || !validRoute(relay.Path) {
			return errors.New("invalid or duplicate A2A relay path")
		}
		routes[relay.Path] = struct{}{}
		for _, destination := range cfg.A2APush.Destinations {
			if _, ok := r.input.Namespaces[destination.Namespace]; !ok {
				return errors.New("A2A push destination references an unknown namespace")
			}
		}
	}
	gatewayRoutes := cfg.routes()
	if err := gatewayRoutes.validateA2AOperator(routes); err != nil {
		return err
	}
	for namespace, targets := range cfg.A2ACardTargets {
		if _, known := r.input.Namespaces[namespace]; !known {
			return errors.New("A2A card target references an unknown namespace")
		}
		for id, target := range targets {
			if err := gateway.ValidateID(id); err != nil {
				return fmt.Errorf("gateway.a2a_card_targets: %w", err)
			}
			if err := target.Validate(); err != nil {
				return fmt.Errorf("gateway.a2a_card_targets: %w", err)
			}
		}
	}
	for i := range cfg.RegisteredRuntimes {
		artifact := &cfg.RegisteredRuntimes[i].Artifact
		artifact.Path = resolvePath(dir, artifact.Path)
	}
	for key, grant := range cfg.RuntimeCredentials {
		grant.TokenFile = resolvePath(dir, grant.TokenFile)
		cfg.RuntimeCredentials[key] = grant
	}
	if err := r.resolveCommandRoutes(); err != nil {
		return err
	}
	r.Gateway = gatewayRoutes
	return nil
}

func validRoute(path string) bool {
	return strings.HasPrefix(path, "/") && !strings.ContainsAny(path, "?#%\\\x00\r\n\t ")
}

func resolvePath(dir, name string) string {
	if name == "" || filepath.IsAbs(name) {
		return name
	}
	return filepath.Join(dir, name)
}

// Resolve existing ancestors too, so a nonexistent database and its later open
// agree even when the configured data directory is under a symlinked mount.
func canonicalPath(path string) (string, error) {
	canonical, err := filepath.EvalSymlinks(path)
	if err == nil || !os.IsNotExist(err) {
		return canonical, err
	}
	if _, err := os.Lstat(path); err == nil {
		return "", errors.New("dangling symlink in database path")
	} else if !os.IsNotExist(err) {
		return "", err
	}
	parent := filepath.Dir(path)
	if parent == path {
		return "", err
	}
	base, err := canonicalPath(parent)
	if err != nil {
		return "", err
	}
	return filepath.Join(base, filepath.Base(path)), nil
}
