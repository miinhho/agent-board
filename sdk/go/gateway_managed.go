package agentboard

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GatewayAdmin groups configured registry operations but does not confer authority.
// Capability and virtual-server List calls still perform caller-scoped discovery.
type GatewayAdmin struct {
	Upstreams      Upstreams
	Capabilities   CapabilityRegistry
	VirtualServers VirtualServers
	Grants         Grants
}

type Upstreams struct{ role *role }
type CapabilityRegistry struct{ role *role }
type VirtualServers struct{ role *role }
type Grants struct{ role *role }

type Upstream struct {
	ID, Endpoint string
	Protocol     Protocol
}

// A2ACardReceipt describes the endpoint and flags committed by registration.
type A2ACardReceipt struct {
	Upstream        Upstream
	Streaming, Push bool
}

type McpUpstreamTarget struct{ UpstreamID, Tool string }

// ManagedMcpTarget describes exactly one configured target, not its live eligibility.
type ManagedMcpTarget struct {
	CapabilityID string
	// Revision is empty for the exact unversioned capability.
	Revision    string
	McpUpstream *McpUpstreamTarget
	Command     *CommandTarget
}

// ManagedMcpUpstreamUse is one configured relationship, not evidence of live exposure.
type ManagedMcpUpstreamUse struct {
	CapabilityID, Revision, UpstreamTool, PublicationID, Alias string
}

type ManagedMcpUpstreamUsesPage struct {
	Uses          []ManagedMcpUpstreamUse
	NextPageToken string
	Unused        bool
}

type VirtualServer struct {
	ID    string
	Tools []ToolBinding
}

// ManagedVirtualServer contains the complete publication and its content tag.
type ManagedVirtualServer struct {
	VirtualServer VirtualServer
	ContentTag    string
}

type Grant struct{ PrincipalKind, SubjectID, Permission string }

type ConfiguredGrantPrincipal struct{ PrincipalKind, SubjectID string }

type ConfiguredGrantPage struct {
	Permission    string
	Principals    []ConfiguredGrantPrincipal
	NextPageToken string
}

func (g *Upstreams) Put(ctx context.Context, upstream Upstream) error {
	_, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.PutUpstream, &wire.PutUpstreamRequest{Namespace: g.role.namespace, Upstream: &wire.Upstream{Id: upstream.ID, Endpoint: upstream.Endpoint, Protocol: wire.Protocol(upstream.Protocol)}})
	return err
}

// RegisterA2ACard retrieves an approved card and registers its selected interface.
func (g *Upstreams) RegisterA2ACard(ctx context.Context, id string) (A2ACardReceipt, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.RegisterA2ACard, &wire.RegisterA2ACardRequest{Namespace: g.role.namespace, UpstreamId: id})
	if err != nil {
		return A2ACardReceipt{}, err
	}
	u := res.GetUpstream()
	if u == nil {
		return A2ACardReceipt{}, status.Error(codes.DataLoss, "A2A card receipt is missing its upstream")
	}
	return A2ACardReceipt{
		Upstream:  upstreamValue(u),
		Streaming: res.GetStreaming(),
		Push:      res.GetPush(),
	}, nil
}

// List lists upstreams in the bound namespace and requires operator authority.
func (g *Upstreams) List(ctx context.Context) ([]Upstream, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListUpstreams, &wire.ListUpstreamsRequest{Namespace: g.role.namespace})
	if err != nil {
		return nil, err
	}
	items := res.GetUpstreams()
	upstreams := make([]Upstream, len(items))
	for i, u := range items {
		upstreams[i] = upstreamValue(u)
	}
	return upstreams, nil
}

func upstreamValue(u *wire.Upstream) Upstream {
	return Upstream{ID: u.GetId(), Endpoint: u.GetEndpoint(), Protocol: Protocol(u.GetProtocol())}
}

// ListUses reads a page of saved MCP relationships in the bound namespace.
// It requires operator authority, not invocation grants, and does not contact the upstream.
func (g *Upstreams) ListUses(ctx context.Context, upstreamID, pageToken string, pageSize int32) (ManagedMcpUpstreamUsesPage, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListManagedMcpUpstreamUses, &wire.ListManagedMcpUpstreamUsesRequest{
		Namespace: g.role.namespace, UpstreamId: upstreamID, PageToken: pageToken, PageSize: pageSize,
	})
	if err != nil {
		return ManagedMcpUpstreamUsesPage{}, err
	}
	items := res.GetUses()
	uses := make([]ManagedMcpUpstreamUse, len(items))
	for i, use := range items {
		uses[i] = ManagedMcpUpstreamUse{CapabilityID: use.GetCapabilityId(), Revision: use.GetRevision(), UpstreamTool: use.GetUpstreamTool(),
			PublicationID: use.GetPublicationId(), Alias: use.GetAlias()}
	}
	return ManagedMcpUpstreamUsesPage{Uses: uses, NextPageToken: res.GetNextPageToken(), Unused: res.GetUnused()}, nil
}

func (g *CapabilityRegistry) Put(ctx context.Context, capability Capability) error {
	c := &wire.Capability{Id: capability.ID, Revision: capability.Revision, UpstreamId: capability.UpstreamID, UpstreamTool: capability.UpstreamTool,
		Permission: capability.Permission, Description: capability.Description, Protocol: wire.Protocol(capability.Protocol)}
	if capability.Command != nil {
		c.Command = &wire.CommandTarget{Id: capability.Command.ID, Revision: capability.Command.Revision}
	}
	var err error
	if capability.InputSchema != nil {
		c.InputSchemaJson, err = encodeJSON(capability.InputSchema)
		if err != nil {
			return err
		}
	}
	if capability.OutputSchema != nil {
		c.OutputSchemaJson, err = encodeJSON(capability.OutputSchema)
		if err != nil {
			return err
		}
	}
	_, err = unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.PutCapability, &wire.PutCapabilityRequest{Namespace: g.role.namespace, Capability: c})
	return err
}

// ListManagedMcpTargets lists configured MCP publication targets in the bound
// namespace. It requires operator authority, not invocation grants.
func (g *CapabilityRegistry) ListManagedMcpTargets(ctx context.Context) ([]ManagedMcpTarget, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListManagedMcpTargets, &wire.ListManagedMcpTargetsRequest{Namespace: g.role.namespace})
	if err != nil {
		return nil, err
	}
	items := res.GetTargets()
	targets := make([]ManagedMcpTarget, len(items))
	for i, item := range items {
		target := ManagedMcpTarget{CapabilityID: item.GetCapabilityId(), Revision: item.GetRevision()}
		if upstream := item.GetMcpUpstream(); upstream != nil {
			target.McpUpstream = &McpUpstreamTarget{UpstreamID: upstream.GetUpstreamId(), Tool: upstream.GetTool()}
		} else if command := item.GetCommand(); command != nil {
			target.Command = &CommandTarget{ID: command.GetId(), Revision: command.GetRevision()}
		} else {
			return nil, status.Error(codes.DataLoss, "managed MCP target is missing its target")
		}
		targets[i] = target
	}
	return targets, nil
}

func (g *VirtualServers) Put(ctx context.Context, server VirtualServer) error {
	_, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.PutVirtualServer, &wire.PutVirtualServerRequest{Namespace: g.role.namespace, VirtualServer: virtualServerToWire(server)})
	return err
}

// ListManaged returns the operator inventory in the bound namespace.
func (g *VirtualServers) ListManaged(ctx context.Context) ([]string, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListManagedVirtualServers, &wire.ListManagedVirtualServersRequest{Namespace: g.role.namespace})
	return res.GetIds(), err
}

// GetManaged returns the complete publication, including bindings hidden from discovery.
func (g *VirtualServers) GetManaged(ctx context.Context, id string) (ManagedVirtualServer, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.GetManagedVirtualServer, &wire.GetManagedVirtualServerRequest{Namespace: g.role.namespace, VirtualServerId: id})
	if err != nil {
		return ManagedVirtualServer{}, err
	}
	server := res.GetVirtualServer()
	if server == nil || res.GetContentTag() == "" {
		return ManagedVirtualServer{}, status.Error(codes.DataLoss, "incomplete managed virtual server")
	}
	return ManagedVirtualServer{
		VirtualServer: VirtualServer{ID: server.GetId(), Tools: toolBindings(server.GetTools())},
		ContentTag:    res.GetContentTag(),
	}, nil
}

// Create fails with AlreadyExists if the ID is already registered.
func (g *VirtualServers) Create(ctx context.Context, server VirtualServer) error {
	_, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.CreateVirtualServer, &wire.CreateVirtualServerRequest{Namespace: g.role.namespace, VirtualServer: virtualServerToWire(server)})
	return err
}

// Replace publishes the complete server only if its current content matches the tag.
func (g *VirtualServers) Replace(ctx context.Context, server VirtualServer, expectedContentTag string) error {
	_, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ReplaceVirtualServer, &wire.ReplaceVirtualServerRequest{Namespace: g.role.namespace, VirtualServer: virtualServerToWire(server), ExpectedContentTag: expectedContentTag})
	return err
}

func virtualServerToWire(server VirtualServer) *wire.VirtualServer {
	tools := make([]*wire.ToolBinding, len(server.Tools))
	for i, tool := range server.Tools {
		tools[i] = &wire.ToolBinding{Alias: tool.Alias, CapabilityId: tool.CapabilityID, Revision: tool.Revision}
	}
	return &wire.VirtualServer{Id: server.ID, Tools: tools}
}

// List returns the grants in the bound namespace and requires operator authority.
func (g *Grants) List(ctx context.Context) ([]Grant, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListGrants, &wire.ListGrantsRequest{Namespace: g.role.namespace})
	if err != nil {
		return nil, err
	}
	items := res.GetGrants()
	grants := make([]Grant, len(items))
	for i, grant := range items {
		grants[i] = Grant{PrincipalKind: grant.GetPrincipalKind(), SubjectID: grant.GetSubjectId(), Permission: grant.GetPermission()}
	}
	return grants, nil
}

// ForSavedBinding reads grants for the exact saved alias. An empty binding revision is unversioned.
func (g *Grants) ForSavedBinding(ctx context.Context, publicationID string, binding ToolBinding, pageToken string, pageSize int32) (ConfiguredGrantPage, error) {
	return g.readConfigured(ctx, &wire.ConfiguredGrantSource{Selector: &wire.ConfiguredGrantSource_Binding{
		Binding: &wire.ConfiguredGrantBinding{
			PublicationId: publicationID, Alias: binding.Alias, CapabilityId: binding.CapabilityID, PublicRevision: &binding.Revision,
		},
	}}, pageToken, pageSize)
}

// ForCommandRevision reads grants for the public capability revision, not the provider revision.
func (g *Grants) ForCommandRevision(ctx context.Context, capabilityID, revision, pageToken string, pageSize int32) (ConfiguredGrantPage, error) {
	return g.readConfigured(ctx, &wire.ConfiguredGrantSource{Selector: &wire.ConfiguredGrantSource_Command{
		Command: &wire.ConfiguredGrantCommand{CapabilityId: capabilityID, PublicRevision: &revision},
	}}, pageToken, pageSize)
}

func (g *Grants) readConfigured(ctx context.Context, source *wire.ConfiguredGrantSource, pageToken string, pageSize int32) (ConfiguredGrantPage, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ReadConfiguredGrantContext, &wire.ReadConfiguredGrantContextRequest{
		Namespace: g.role.namespace, Source: source, PageToken: pageToken, PageSize: pageSize,
	})
	if err != nil {
		return ConfiguredGrantPage{}, err
	}
	items := res.GetPrincipals()
	principals := make([]ConfiguredGrantPrincipal, len(items))
	for i, p := range items {
		principals[i] = ConfiguredGrantPrincipal{PrincipalKind: p.GetPrincipalKind(), SubjectID: p.GetSubjectId()}
	}
	return ConfiguredGrantPage{Permission: res.GetPermission(), Principals: principals, NextPageToken: res.GetNextPageToken()}, nil
}

func (g *Grants) Allow(ctx context.Context, grant Grant) error {
	return g.set(ctx, grant, true)
}

func (g *Grants) Revoke(ctx context.Context, grant Grant) error {
	return g.set(ctx, grant, false)
}

func (g *Grants) set(ctx context.Context, grant Grant, allowed bool) error {
	_, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.SetGrant, &wire.SetGrantRequest{Namespace: g.role.namespace, Grant: &wire.Grant{PrincipalKind: grant.PrincipalKind, SubjectId: grant.SubjectID, Permission: grant.Permission}, Allowed: allowed})
	return err
}
