package app

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

type storageTarget struct{ driver, address string }

type resolvedSettings struct {
	serviceSettings
	roles               []Role
	storage             map[Role]storageTarget
	identity            identity.Namespaces
	credentials         *auth.Credentials
	tlsConfig           *tls.Config
	workspaceDelegation *auth.Delegation
	commandDelegation   *auth.Delegation
	workspaceProvider   opensandbox.Config
	workspaceConfig     workspace.Config
	inboxLease          time.Duration
	workspaceCommands   map[gateway.CommandTarget]workspaceCommand
	remoteCommands      []resolvedRemoteCommand
	runtimes            []resolvedRuntime
	cards               []gateway.CardRegistration
}

// Struct field names are exact. Map keys and embedded schemas retain their
// case-sensitive meanings rather than being folded like Go struct fields.
func checkConfigKeys(dec *json.Decoder, shape reflect.Type) error {
	if shape != nil && shape.Kind() == reflect.Pointer {
		shape = shape.Elem()
	}
	if shape == reflect.TypeFor[json.RawMessage]() {
		shape = nil
	}
	token, err := dec.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		var fields map[string]reflect.Type
		var member reflect.Type
		if shape != nil {
			switch shape.Kind() {
			case reflect.Struct:
				fields = make(map[string]reflect.Type, shape.NumField())
				for i := range shape.NumField() {
					field := shape.Field(i)
					name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
					if !field.IsExported() || name == "-" {
						continue
					}
					if name == "" {
						name = field.Name
					}
					fields[name] = field.Type
				}
			case reflect.Map:
				member = shape.Elem()
			}
		}
		seen := map[string]struct{}{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			name := key.(string)
			if _, ok := seen[name]; ok {
				return errors.New("duplicate configuration object key")
			}
			seen[name] = struct{}{}
			if fields != nil {
				var known bool
				member, known = fields[name]
				if !known {
					return errors.New("unknown configuration field")
				}
			}
			if err := checkConfigKeys(dec, member); err != nil {
				return err
			}
		}
		_, err = dec.Token()
	case json.Delim('['):
		var member reflect.Type
		if shape != nil && (shape.Kind() == reflect.Slice || shape.Kind() == reflect.Array) {
			member = shape.Elem()
		}
		for dec.More() {
			if err := checkConfigKeys(dec, member); err != nil {
				return err
			}
		}
		_, err = dec.Token()
	}
	return err
}

func resolveSettings(cfg Config) (resolvedSettings, error) {
	roles, err := selectedRoles(cfg.Role)
	if err != nil {
		return resolvedSettings{}, err
	}
	path, err := filepath.Abs(cfg.ConfigFile)
	if err == nil {
		path, err = filepath.EvalSymlinks(path)
	}
	if err != nil {
		return resolvedSettings{}, errors.New("cannot resolve configuration file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return resolvedSettings{}, errors.New("cannot read configuration file")
	}
	defer clear(data)
	r := resolvedSettings{roles: roles, storage: make(map[Role]storageTarget, len(roles))}
	tokens := json.NewDecoder(bytes.NewReader(data))
	tokens.UseNumber()
	if err := checkConfigKeys(tokens, reflect.TypeFor[serviceSettings]()); err != nil {
		return resolvedSettings{}, errors.New("invalid or ambiguous configuration JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r.serviceSettings); err != nil {
		return resolvedSettings{}, errors.New("configuration has an unknown field, invalid type, or malformed value")
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return resolvedSettings{}, errors.New("configuration must contain exactly one JSON object")
	}
	if err := r.resolve(cfg.Listen, filepath.Dir(path)); err != nil {
		return resolvedSettings{}, err
	}
	return r, nil
}

func (r *resolvedSettings) resolve(listen, dir string) error {
	if len(r.Credentials) == 0 || len(r.Namespaces) == 0 {
		return errors.New("configured services require credentials and a namespace admission policy")
	}
	entries := make([]auth.Credential, 0, len(r.Credentials))
	for _, entry := range r.Credentials {
		entries = append(entries, auth.Credential{Token: entry.Token, Principal: entry.Principal.principal()})
	}
	var err error
	r.credentials, err = auth.NewCredentials(entries)
	if err != nil {
		return err
	}
	r.Credentials = nil
	memberships := make(map[string]identity.Membership, len(r.Namespaces))
	for name, entry := range r.Namespaces {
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
	r.identity, err = identity.NewNamespaces(memberships)
	if err != nil {
		return err
	}
	if r.TLS.Cert != "" || r.TLS.Key != "" {
		if r.TLS.Cert == "" || r.TLS.Key == "" {
			return errors.New("TLS requires both tls.cert and tls.key")
		}
		cert, err := tls.LoadX509KeyPair(resolvePath(dir, r.TLS.Cert), resolvePath(dir, r.TLS.Key))
		if err != nil {
			return errors.New("cannot load configured TLS certificate and key")
		}
		r.tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	if err := validateListen(listen, r.tlsConfig != nil); err != nil {
		return fmt.Errorf("gRPC listen: %w", err)
	}
	if (r.serves(Workspace) || r.serves(Execution)) && r.WorkspaceDelegation != "" {
		r.workspaceDelegation, err = auth.NewDelegation(r.WorkspaceDelegation)
		if err != nil {
			return fmt.Errorf("Workspace delegation: %w", err)
		}
	}
	if (r.serves(Gateway) || r.serves(Workspace)) && r.CommandDelegation != "" {
		if r.CommandDelegation == r.WorkspaceDelegation {
			return errors.New("approved command and Workspace delegation secrets must differ")
		}
		r.commandDelegation, err = auth.NewDelegation(r.CommandDelegation)
		if err != nil {
			return fmt.Errorf("approved command delegation: %w", err)
		}
	}
	r.WorkspaceDelegation, r.CommandDelegation = "", ""
	if r.DataDir != "" {
		r.DataDir = resolvePath(dir, r.DataDir)
	}
	for _, role := range r.roles {
		db, present := r.roleDatabase(role)
		if !present {
			return fmt.Errorf("configured role %q requires its service section", role)
		}
		driver, address, err := r.serviceSettings.storage(role, db)
		if err != nil {
			return err
		}
		if driver == "sqlite" {
			r.DataDir, err = canonicalPath(r.DataDir)
			if err == nil {
				address, err = canonicalPath(r.database(string(role)))
			}
			if err != nil {
				return fmt.Errorf("cannot resolve %s SQLite path", role)
			}
			for _, target := range r.storage {
				if target.driver == "sqlite" && target.address == address {
					return errors.New("selected roles must use separate SQLite files")
				}
			}
		}
		r.storage[role] = storageTarget{driver: driver, address: address}
	}
	if r.serves(Workspace) {
		if err := r.resolveWorkspace(); err != nil {
			return err
		}
	}
	if r.serves(Gateway) {
		if err := r.resolveGateway(listen, dir); err != nil {
			return err
		}
	}
	if r.serves(Inbox) {
		r.inboxLease, err = parseConfiguredDuration(r.Inbox.LeaseDuration, 30*time.Second)
		if err != nil {
			return errors.New("inbox.lease_duration must be a positive duration")
		}
	}
	if r.serves(Execution) {
		return r.resolveExecution()
	}
	return nil
}

func (r resolvedSettings) serves(role Role) bool { return slices.Contains(r.roles, role) }

func (r resolvedSettings) roleDatabase(role Role) (*databaseSettings, bool) {
	switch role {
	case Gateway:
		if r.Gateway != nil {
			return r.Gateway.Database, true
		}
	case Workspace:
		if r.Workspace != nil {
			return r.Workspace.Database, true
		}
	case Inbox:
		if r.Inbox != nil {
			return r.Inbox.Database, true
		}
	case Execution:
		if r.Execution != nil {
			return r.Execution.Database, true
		}
	}
	return nil, false
}

func (r *resolvedSettings) resolveWorkspace() error {
	cfg := r.Workspace
	var err error
	r.workspaceProvider, err = cfg.providerConfig()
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
	r.workspaceConfig = workspace.Config{DefaultImage: cfg.DefaultImage, AllowedImages: cfg.AllowedImages, DefaultTTL: ttl, MaxTTL: maxTTL}
	if err := r.workspaceConfig.Validate(); err != nil {
		return err
	}
	r.workspaceCommands, err = compileWorkspaceCommands(cfg.Commands, r.Namespaces)
	return err
}

func (r resolvedSettings) resolveExecution() error {
	cfg := r.Execution
	if cfg.MaxConcurrent < 0 {
		return errors.New("execution.max_concurrent cannot be negative")
	}
	remoteInbox, remoteWorkspace := !r.serves(Inbox), !r.serves(Workspace)
	for _, peer := range []struct {
		name, address string
		remote        bool
	}{{"inbox_address", cfg.InboxAddress, remoteInbox}, {"workspace_address", cfg.WorkspaceAddress, remoteWorkspace}} {
		if !peer.remote && peer.address != "" {
			return fmt.Errorf("execution.%s conflicts with the selected local role", peer.name)
		}
		if peer.remote {
			if _, _, err := peerTarget(peer.address); err != nil {
				return fmt.Errorf("invalid execution.%s: %w", peer.name, err)
			}
		}
	}
	if remoteWorkspace && r.workspaceDelegation == nil {
		return errors.New("remote Workspace requires Execution delegation")
	}
	if cfg.ControlAddress != "" && !validTCPAddress(cfg.ControlAddress, false) {
		return errors.New("execution.control_address must be the guest-visible host:port")
	}
	return cfg.validateWorkloads(r.identity, remoteInbox || remoteWorkspace)
}

func (r *resolvedSettings) resolveGateway(grpcListen, dir string) error {
	cfg := r.Gateway
	if cfg.HTTPListen == "" {
		if len(cfg.MCP)+len(cfg.A2A)+len(cfg.A2ACards) != 0 || cfg.A2APush != nil {
			return errors.New("protocol paths require gateway.http_listen")
		}
	} else if err := validateListen(cfg.HTTPListen, r.tlsConfig != nil); err != nil {
		return fmt.Errorf("gateway.http_listen: %w", err)
	}
	if cfg.HTTPListen != "" && listenConflict(grpcListen, cfg.HTTPListen) {
		return errors.New("gateway.http_listen conflicts with the gRPC listener")
	}
	routes := make(map[string]struct{}, len(cfg.MCP)+len(cfg.A2A)+1)
	checkRoute := func(path, ns, id string) error {
		_, known := r.Namespaces[ns]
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
		for _, destination := range cfg.A2APush.Destinations {
			if _, ok := r.Namespaces[destination.Namespace]; !ok {
				return errors.New("A2A push destination references an unknown namespace")
			}
		}
	}
	for _, card := range cfg.A2ACards {
		actor, err := r.identity.Admit(card.Namespace, card.Operator.principal())
		if err != nil || !r.identity.IsOperator(actor) || gateway.ValidateID(card.UpstreamID) != nil || gateway.ValidateA2AHTTPS(card.CardURL) != nil || len(card.ApprovedEndpoints) == 0 {
			return errors.New("invalid A2A card registration or operator is not admitted")
		}
		for _, endpoint := range card.ApprovedEndpoints {
			if gateway.ValidateA2AHTTPS(endpoint) != nil {
				return errors.New("invalid approved A2A endpoint")
			}
		}
		r.cards = append(r.cards, gateway.CardRegistration{Operator: actor, UpstreamID: card.UpstreamID, CardURL: card.CardURL,
			ApprovedEndpoints: card.ApprovedEndpoints, RequireStreaming: card.RequireStreaming, RequirePush: card.RequirePush})
	}
	for i := range cfg.RegisteredRuntimes {
		artifact := &cfg.RegisteredRuntimes[i].Artifact
		artifact.Path = resolvePath(dir, artifact.Path)
	}
	for key, grant := range cfg.RuntimeCredentials {
		grant.TokenFile = resolvePath(dir, grant.TokenFile)
		cfg.RuntimeCredentials[key] = grant
	}
	return r.resolveCommandRoutes()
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

func validateListen(address string, secure bool) error {
	if !validTCPAddress(address, true) {
		return errors.New("expected host:port")
	}
	if !secure && !loopback(address) {
		return errors.New("non-loopback listener requires TLS")
	}
	return nil
}

func listenConflict(first, second string) bool {
	firstHost, firstPort, _ := net.SplitHostPort(first)
	secondHost, secondPort, _ := net.SplitHostPort(second)
	p, _ := strconv.ParseUint(firstPort, 10, 16)
	q, _ := strconv.ParseUint(secondPort, 10, 16)
	if p == 0 || p != q {
		return false
	}
	a, b := net.ParseIP(firstHost), net.ParseIP(secondHost)
	return firstHost == "" || secondHost == "" || a.IsUnspecified() || b.IsUnspecified() ||
		strings.EqualFold(firstHost, secondHost) || (a != nil && a.Equal(b))
}

func validTCPAddress(address string, listen bool) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || (!listen && host == "") || strings.ContainsAny(host, "/?#@\\\x00\r\n\t ") {
		return false
	}
	value, err := strconv.ParseUint(port, 10, 16)
	return err == nil && (value != 0 || listen)
}

func peerTarget(address string) (target string, secure bool, err error) {
	if loopback(address) && validTCPAddress(address, false) {
		return address, false, nil
	}
	if target, ok := strings.CutPrefix(address, "tls://"); ok && validTCPAddress(target, false) {
		return target, true, nil
	}
	return "", false, errors.New("service address requires loopback host:port or tls://host:port")
}
