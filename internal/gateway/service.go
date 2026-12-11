// Package gateway owns the namespace-scoped capability registry and routing policy.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrInvalid          = errors.New("invalid gateway input")
	ErrUnauthenticated  = errors.New("gateway principal required")
	ErrForbidden        = errors.New("gateway operation forbidden")
	ErrNotFound         = errors.New("gateway resource not found")
	ErrConflict         = errors.New("gateway resource conflicts with existing registration")
	ErrStalePublication = errors.New("virtual server publication changed")
	ErrUpstream         = errors.New("gateway upstream failed")
)

type Protocol string

const (
	MCP Protocol = "mcp"
	A2A Protocol = "a2a"
)

type Upstream struct {
	ID       string
	Protocol Protocol
	Endpoint string
}

// CommandTarget identifies an immutable deployment-approved command revision.
type CommandTarget struct {
	ID       string
	Revision string
}

type Capability struct {
	ID           string
	Revision     string
	InputSchema  string
	OutputSchema string
	UpstreamID   string
	Protocol     Protocol
	UpstreamTool string // Required for MCP; empty for A2A.
	Permission   string
	Description  string
	Command      *CommandTarget // Exclusive with the upstream fields.
}

type Grant struct {
	Kind       identity.Kind
	SubjectID  string
	Permission string
}

type ToolBinding struct {
	Alias        string
	CapabilityID string
	Revision     string
}

type VirtualServer struct {
	ID    string
	Tools []ToolBinding
}

// ToolRoute is for trusted adapters. Endpoint is not public discovery metadata.
type ToolRoute struct {
	Alias        string
	CapabilityID string
	Revision     string
	Description  string
	InputSchema  string
	OutputSchema string
	UpstreamTool string
	Endpoint     string
	Command      *CommandTarget
}

// OperatorPolicy identifies trusted registry administrators. Operators can
// only administer their own namespace, and still need grants to invoke tools.
type OperatorPolicy func(context.Context, identity.Actor) bool

// PrincipalResolver returns a verified actor admitted to the namespace bound
// to the route. It must never establish identity or scope from request input.
type PrincipalResolver func(context.Context) (identity.Actor, bool)

// Store owns the namespace registry. Replacing a virtual server is atomic.
// Discovery and route resolution with a principal must use its current grants;
// a route hidden from that principal is indistinguishable from a missing route.
type Store interface {
	A2ATransportStore
	PutUpstream(ctx context.Context, namespace string, upstream Upstream) error
	PutCapability(ctx context.Context, namespace string, capability Capability) error
	SetGrant(ctx context.Context, namespace string, grant Grant, allowed bool) error
	// A nil condition writes unconditionally; an empty tag requires absence.
	// Otherwise the complete publication must match the tag before replacement.
	WriteVirtualServer(ctx context.Context, namespace string, server VirtualServer, expectedTag *string) error
	ListGrants(ctx context.Context, namespace string) ([]Grant, error)
	ReadConfiguredGrantContext(ctx context.Context, namespace string, source ConfiguredGrantSource, pageSize int, pageToken string) (ConfiguredGrantPage, error)
	ListManagedVirtualServers(ctx context.Context, namespace string) ([]string, error)
	GetManagedVirtualServer(ctx context.Context, namespace, id string) (Publication, error)
	ListManagedMcpTargets(ctx context.Context, namespace string) ([]ManagedMcpTarget, error)
	GetManagedCommandTarget(ctx context.Context, namespace, capabilityID, revision string) (CommandTarget, error)
	ListManagedMcpUpstreamUses(ctx context.Context, namespace, upstreamID string, pageSize int, pageToken string) (ManagedMcpUpstreamUsesPage, error)
	ListUpstreams(ctx context.Context, namespace string) ([]Upstream, error)
	ListCapabilities(ctx context.Context, actor identity.Actor) ([]Capability, error)
	ListVirtualServers(ctx context.Context, actor identity.Actor) ([]string, error)
	DiscoverVirtualServers(ctx context.Context, actor identity.Actor, eligible func(CommandBinding) bool) ([]string, error)
	CheckVirtualServer(ctx context.Context, namespace, serverID string) error
	ListTools(ctx context.Context, actor identity.Actor, serverID string) ([]ToolRoute, error)
	ResolveTool(ctx context.Context, actor identity.Actor, serverID, alias string) (ToolRoute, error)
	ResolveRevision(ctx context.Context, actor identity.Actor, capabilityID, revision string) (ToolRoute, error)
	ResolveA2A(ctx context.Context, actor identity.Actor, capabilityID string) (A2ATarget, error)
	InspectA2A(ctx context.Context, namespace, capabilityID string) (A2ATarget, error)
	// Bind only while the grant and original endpoint still match. Replays of
	// the same binding return the original handle without transferring ownership.
	BindA2ATask(ctx context.Context, actor identity.Actor, capabilityID, endpointKey string, route A2ATaskRoute) (string, error)
	ResolveA2ATask(ctx context.Context, actor identity.Actor, capabilityID, id string) (A2ATaskRoute, error)
}

// DirectStore supports atomic publication of upstream tools and approved commands.
type DirectStore interface {
	Store
	WriteDirectPublication(context.Context, string, VirtualServer, *string, CommandApproval) error
}

type Service struct {
	store          Store
	isOperator     OperatorPolicy
	directStore    DirectStore
	approveCommand CommandApproval
	schemas        sync.Map // immutable registered schema text -> compiled schema
}

func NewService(store Store, isOperator OperatorPolicy) *Service {
	return &Service{store: store, isOperator: isOperator}
}

// NewDirectService selects the installed, HTTPS-upstream-only Gateway profile.
// Existing command registry rows remain durable but cannot be republished here.
func NewDirectService(store DirectStore, isOperator OperatorPolicy) *Service {
	return NewDirectServiceWithCommands(store, isOperator, nil)
}

// CommandApproval checks the exact namespace, public revision, and deployment
// target revision. It must use only in-memory state: publication calls it
// inside the registry transaction. A nil policy denies all commands.
type CommandApproval func(namespace string, binding CommandBinding) bool

// NewDirectServiceWithCommands adds deployment-approved commands to the
// installed profile without changing its HTTPS requirements for upstreams.
func NewDirectServiceWithCommands(store DirectStore, isOperator OperatorPolicy, approve CommandApproval) *Service {
	return &Service{store: store, isOperator: isOperator, directStore: store, approveCommand: approve}
}

func (s *Service) commandAllowed(namespace string, binding CommandBinding) bool {
	return s.directStore == nil || (binding.CapabilityRevision != "" &&
		s.approveCommand != nil && s.approveCommand(namespace, binding))
}

// ValidateID checks canonical, case-sensitive registry IDs (not subjects).
func ValidateID(id string) error {
	if !registryID.MatchString(id) {
		return fmt.Errorf("%w: malformed registry ID", ErrInvalid)
	}
	return nil
}

// ValidatePrincipal verifies the shape of a trusted ingress identity. It does
// not authenticate it or grant any permission.
func ValidatePrincipal(p identity.Actor) error {
	if !validKind(p.Kind) || !validIdentityID(p.SubjectID) {
		return ErrUnauthenticated
	}
	if !identity.ValidNamespace(p.Namespace) {
		return ErrInvalid
	}
	return nil
}

func validKind(kind identity.Kind) bool {
	return kind == identity.User || kind == identity.Workload
}

func validIdentityID(id string) bool {
	return id != "" && len(id) <= 256 && strings.TrimSpace(id) == id && strings.IndexFunc(id, unicode.IsControl) < 0
}

func (s *Service) authorizeOperator(ctx context.Context, p identity.Actor) error {
	if err := ValidatePrincipal(p); err != nil {
		return err
	}
	if s.isOperator == nil || !s.isOperator(ctx, p) {
		return ErrForbidden
	}
	return nil
}

func (s *Service) PutUpstream(ctx context.Context, p identity.Actor, upstream Upstream) error {
	if err := s.authorizeOperator(ctx, p); err != nil {
		return err
	}
	if err := ValidateID(upstream.ID); err != nil {
		return err
	}
	if upstream.Protocol != MCP && upstream.Protocol != A2A {
		return fmt.Errorf("%w: unsupported upstream protocol", ErrInvalid)
	}
	if _, err := parseEndpoint(upstream.Endpoint); err != nil {
		return err
	}
	if s.directStore != nil && !strings.HasPrefix(upstream.Endpoint, "https://") {
		return fmt.Errorf("%w: direct Gateway requires an HTTPS upstream", ErrInvalid)
	}
	return s.store.PutUpstream(ctx, p.Namespace, upstream)
}

func (s *Service) PutCapability(ctx context.Context, p identity.Actor, capability Capability) error {
	if err := s.authorizeOperator(ctx, p); err != nil {
		return err
	}
	if !registryID.MatchString(capability.ID) || !registryID.MatchString(capability.Permission) {
		return fmt.Errorf("%w: malformed capability or permission ID", ErrInvalid)
	}
	if capability.Revision == "" {
		if capability.InputSchema != "" || capability.OutputSchema != "" {
			return fmt.Errorf("%w: a public schema requires a revision", ErrInvalid)
		}
	} else {
		if ValidateID(capability.Revision) != nil || capability.Protocol == A2A {
			return fmt.Errorf("%w: invalid tool revision", ErrInvalid)
		}
		for _, schema := range []string{capability.InputSchema, capability.OutputSchema} {
			if _, err := CompileObjectSchema([]byte(schema)); err != nil {
				return fmt.Errorf("%w: invalid capability schema: %v", ErrInvalid, err)
			}
		}
	}
	if target := capability.Command; target != nil {
		if capability.UpstreamID != "" || capability.Protocol != "" || capability.UpstreamTool != "" {
			return fmt.Errorf("%w: a command cannot specify an upstream", ErrInvalid)
		}
		if !registryID.MatchString(target.ID) || !registryID.MatchString(target.Revision) {
			return fmt.Errorf("%w: malformed command ID or revision", ErrInvalid)
		}
		if !s.commandAllowed(p.Namespace, CommandBinding{CapabilityID: capability.ID, CapabilityRevision: capability.Revision, Target: *target}) {
			return fmt.Errorf("%w: command capability is not approved", ErrInvalid)
		}
		return s.store.PutCapability(ctx, p.Namespace, capability)
	}
	if err := ValidateID(capability.UpstreamID); err != nil {
		return err
	}
	switch capability.Protocol {
	case MCP:
		if !toolName.MatchString(capability.UpstreamTool) {
			return fmt.Errorf("%w: malformed MCP tool name", ErrInvalid)
		}
	case A2A:
		if capability.UpstreamTool != "" {
			return fmt.Errorf("%w: an A2A capability cannot specify an MCP tool", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: unsupported capability protocol", ErrInvalid)
	}
	return s.store.PutCapability(ctx, p.Namespace, capability)
}

func (s *Service) SetGrant(ctx context.Context, p identity.Actor, grant Grant, allowed bool) error {
	if err := s.authorizeOperator(ctx, p); err != nil {
		return err
	}
	if !validKind(grant.Kind) || !validIdentityID(grant.SubjectID) || !registryID.MatchString(grant.Permission) {
		return fmt.Errorf("%w: malformed grant", ErrInvalid)
	}
	return s.store.SetGrant(ctx, p.Namespace, grant, allowed)
}

// PutVirtualServer atomically replaces the complete explicit alias allowlist.
func (s *Service) PutVirtualServer(ctx context.Context, p identity.Actor, server VirtualServer) error {
	return s.writeVirtualServer(ctx, p, server, nil)
}

func (s *Service) CreateVirtualServer(ctx context.Context, p identity.Actor, server VirtualServer) error {
	return s.writeVirtualServer(ctx, p, server, new(string))
}

func (s *Service) ReplaceVirtualServer(ctx context.Context, p identity.Actor, server VirtualServer, expectedTag string) error {
	if !validContentTag(expectedTag) {
		if err := s.authorizeOperator(ctx, p); err != nil {
			return err
		}
		return ErrInvalid
	}
	return s.writeVirtualServer(ctx, p, server, &expectedTag)
}

func (s *Service) writeVirtualServer(ctx context.Context, p identity.Actor, server VirtualServer, expectedTag *string) error {
	if err := s.authorizeOperator(ctx, p); err != nil {
		return err
	}
	if err := ValidateID(server.ID); err != nil {
		return err
	}
	aliases := make(map[string]struct{}, len(server.Tools))
	for _, binding := range server.Tools {
		if !toolName.MatchString(binding.Alias) || !registryID.MatchString(binding.CapabilityID) || (binding.Revision != "" && ValidateID(binding.Revision) != nil) {
			return fmt.Errorf("%w: malformed virtual tool alias or capability ID", ErrInvalid)
		}
		if _, duplicate := aliases[binding.Alias]; duplicate {
			return fmt.Errorf("%w: duplicate virtual tool alias %q", ErrInvalid, binding.Alias)
		}
		aliases[binding.Alias] = struct{}{}
	}
	if s.directStore != nil {
		return s.directStore.WriteDirectPublication(ctx, p.Namespace, server, expectedTag, s.approveCommand)
	}
	return s.store.WriteVirtualServer(ctx, p.Namespace, server, expectedTag)
}

func (s *Service) ListUpstreams(ctx context.Context, p identity.Actor) ([]Upstream, error) {
	if err := s.authorizeOperator(ctx, p); err != nil {
		return nil, err
	}
	return s.store.ListUpstreams(ctx, p.Namespace)
}

func (s *Service) ListCapabilities(ctx context.Context, p identity.Actor) ([]Capability, error) {
	if err := ValidatePrincipal(p); err != nil {
		return nil, err
	}
	return s.store.ListCapabilities(ctx, p)
}

// ListVirtualServers discovers only servers with tools visible to the caller.
func (s *Service) ListVirtualServers(ctx context.Context, p identity.Actor) ([]string, error) {
	if s.directStore != nil {
		return s.DiscoverVirtualServers(ctx, p, nil)
	}
	if err := ValidatePrincipal(p); err != nil {
		return nil, err
	}
	return s.store.ListVirtualServers(ctx, p)
}

// DiscoverVirtualServers also applies the deployment's in-memory command
// eligibility policy. eligible must not perform I/O while the store is read.
func (s *Service) DiscoverVirtualServers(ctx context.Context, p identity.Actor, eligible func(CommandBinding) bool) ([]string, error) {
	if err := ValidatePrincipal(p); err != nil {
		return nil, err
	}
	return s.store.DiscoverVirtualServers(ctx, p, func(binding CommandBinding) bool {
		return s.commandAllowed(p.Namespace, binding) && (eligible == nil || eligible(binding))
	})
}

func (s *Service) CheckVirtualServer(ctx context.Context, p identity.Actor, serverID string) error {
	if err := ValidatePrincipal(p); err != nil {
		return err
	}
	if err := ValidateID(serverID); err != nil {
		return err
	}
	return s.store.CheckVirtualServer(ctx, p.Namespace, serverID)
}

func (s *Service) ListTools(ctx context.Context, p identity.Actor, serverID string) ([]ToolRoute, error) {
	if err := s.CheckVirtualServer(ctx, p, serverID); err != nil {
		return nil, err
	}
	routes, err := s.store.ListTools(ctx, p, serverID)
	if err != nil || s.directStore == nil {
		return routes, err
	}
	visible := routes[:0]
	for _, route := range routes {
		if route.Command == nil || s.commandAllowed(p.Namespace, route.CommandBinding()) {
			visible = append(visible, route)
		}
	}
	return visible, nil
}

// ResolveTool makes unauthorized aliases indistinguishable from unknown aliases.
func (s *Service) ResolveTool(ctx context.Context, p identity.Actor, serverID, alias string) (ToolRoute, error) {
	if err := ValidatePrincipal(p); err != nil {
		return ToolRoute{}, err
	}
	if err := ValidateID(serverID); err != nil {
		return ToolRoute{}, err
	}
	if !toolName.MatchString(alias) {
		return ToolRoute{}, fmt.Errorf("%w: malformed virtual tool alias", ErrInvalid)
	}
	route, err := s.store.ResolveTool(ctx, p, serverID, alias)
	if err == nil && route.Command != nil && !s.commandAllowed(p.Namespace, route.CommandBinding()) {
		return ToolRoute{}, ErrNotFound
	}
	return route, err
}

// ResolveA2A returns the configured destination after a namespace and grant
// check. Only trusted protocol adapters should use the returned endpoint.
func (s *Service) ResolveA2A(ctx context.Context, p identity.Actor, capabilityID string) (A2ATarget, error) {
	if err := ValidatePrincipal(p); err != nil {
		return A2ATarget{}, err
	}
	if err := ValidateID(capabilityID); err != nil {
		return A2ATarget{}, err
	}
	return s.store.ResolveA2A(ctx, p, capabilityID)
}
