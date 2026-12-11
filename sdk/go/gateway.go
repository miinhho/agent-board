package agentboard

import (
	"bytes"
	"context"
	"encoding/json"
	"io"

	wire "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Gateway exposes tool discovery, invocation and registry operations. The
// server applies grants to discovery and checks operator authority for writes.
type Gateway struct {
	Tools        GatewayTools
	Capabilities GatewayCapabilities
	Admin        GatewayAdmin
	role         role
}

// GatewayTools discovers and invokes aliases on virtual servers.
type GatewayTools struct{ role *role }

// GatewayCapabilities invokes capabilities directly by ID and revision.
type GatewayCapabilities struct{ role *role }

// GatewayAdmin groups registry operations but does not confer authority.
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

func (g *Gateway) initFacets() {
	r := &g.role
	g.Tools = GatewayTools{r}
	g.Capabilities = GatewayCapabilities{r}
	g.Admin = GatewayAdmin{
		Upstreams: Upstreams{r}, Capabilities: CapabilityRegistry{r},
		VirtualServers: VirtualServers{r}, Grants: Grants{r},
	}
}

// JSON is a JSON object. Decoded numbers use json.Number so integer values need
// not round through float64. Use json.Number for exact numeric literals in inputs.
type JSON = map[string]any

type Protocol int32

const (
	ProtocolMCP Protocol = 1
	ProtocolA2A Protocol = 2
)

type Upstream struct {
	ID, Endpoint string
	Protocol     Protocol
}

// A2ACardReceipt describes the endpoint and flags committed by registration.
type A2ACardReceipt struct {
	Upstream        Upstream
	Streaming, Push bool
}

type CommandTarget struct{ ID, Revision string }

type Capability struct {
	ID, Revision, UpstreamID, UpstreamTool, Permission, Description string
	Protocol                                                        Protocol
	Command                                                         *CommandTarget
	InputSchema, OutputSchema                                       JSON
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

type ToolBinding struct{ Alias, CapabilityID, Revision string }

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

type ToolResult struct {
	Content           []JSON `json:"content"`
	StructuredContent any    `json:"structuredContent"`
	IsError           bool   `json:"isError"`
}

type CapabilityResult struct {
	Output any
	Failed bool
}

func encodeObject(value JSON) ([]byte, error) {
	if value == nil {
		return []byte("{}"), nil
	}
	return encodeJSON(value)
}

func encodeJSON(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid JSON input: %v", err)
	}
	return data, nil
}

func decodeJSON(data []byte, dest any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(dest); err != nil {
		return status.Errorf(codes.Internal, "invalid JSON response: %v", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return status.Error(codes.Internal, "invalid JSON response: trailing data")
	}
	return nil
}

func (g *GatewayTools) List(ctx context.Context, virtualServerID string) ([]ToolBinding, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListTools, &wire.ListToolsRequest{Namespace: g.role.namespace, VirtualServerId: virtualServerID})
	if err != nil {
		return nil, err
	}
	return mapSlice(res.GetTools(), func(tool *wire.ToolBinding) ToolBinding {
		return ToolBinding{Alias: tool.GetAlias(), CapabilityID: tool.GetCapabilityId(), Revision: tool.GetRevision()}
	}), nil
}

// Call preserves a tool's MCP isError independently of RPC errors.
func (g *GatewayTools) Call(ctx context.Context, virtualServerID, alias string, arguments JSON) (*ToolResult, error) {
	data, err := encodeObject(arguments)
	if err != nil {
		return nil, err
	}
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.CallTool, &wire.CallToolRequest{Namespace: g.role.namespace, VirtualServerId: virtualServerID, Alias: alias, ArgumentsJson: data})
	if err != nil {
		return nil, err
	}
	var value *ToolResult
	if err := decodeJSON(res.GetResultJson(), &value); err != nil {
		return nil, err
	}
	if value == nil {
		return nil, status.Error(codes.Internal, "missing MCP tool result")
	}
	return value, nil
}

// Invoke preserves a tool-reported failure independently of RPC errors.
func (g *GatewayCapabilities) Invoke(ctx context.Context, id, revision string, input JSON) (*CapabilityResult, error) {
	data, err := encodeObject(input)
	if err != nil {
		return nil, err
	}
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.InvokeCapability, &wire.InvokeCapabilityRequest{Namespace: g.role.namespace, CapabilityId: id, Revision: revision, InputJson: data})
	if err != nil {
		return nil, err
	}
	value := &CapabilityResult{Failed: res.GetFailed()}
	if err := decodeJSON(res.GetOutputJson(), &value.Output); err != nil {
		return nil, err
	}
	return value, nil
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
		Upstream:  Upstream{ID: u.GetId(), Endpoint: u.GetEndpoint(), Protocol: Protocol(u.GetProtocol())},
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
	return mapSlice(res.GetUpstreams(), func(u *wire.Upstream) Upstream {
		return Upstream{ID: u.GetId(), Endpoint: u.GetEndpoint(), Protocol: Protocol(u.GetProtocol())}
	}), nil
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
	return ManagedMcpUpstreamUsesPage{
		Uses: mapSlice(res.GetUses(), func(use *wire.ManagedMcpUpstreamUse) ManagedMcpUpstreamUse {
			return ManagedMcpUpstreamUse{CapabilityID: use.GetCapabilityId(), Revision: use.GetRevision(), UpstreamTool: use.GetUpstreamTool(),
				PublicationID: use.GetPublicationId(), Alias: use.GetAlias()}
		}),
		NextPageToken: res.GetNextPageToken(), Unused: res.GetUnused(),
	}, nil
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

// List lists the capabilities visible to the configured principal.
func (g *CapabilityRegistry) List(ctx context.Context) ([]Capability, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListCapabilities, &wire.ListCapabilitiesRequest{Namespace: g.role.namespace})
	if err != nil {
		return nil, err
	}
	items := res.GetCapabilities()
	out := make([]Capability, len(items))
	for i, item := range items {
		c := Capability{ID: item.GetId(), Revision: item.GetRevision(), UpstreamID: item.GetUpstreamId(), UpstreamTool: item.GetUpstreamTool(),
			Permission: item.GetPermission(), Description: item.GetDescription(), Protocol: Protocol(item.GetProtocol())}
		if cmd := item.GetCommand(); cmd != nil {
			c.Command = &CommandTarget{ID: cmd.GetId(), Revision: cmd.GetRevision()}
		}
		if data := item.GetInputSchemaJson(); len(data) != 0 {
			if err := decodeJSON(data, &c.InputSchema); err != nil {
				return nil, err
			}
		}
		if data := item.GetOutputSchemaJson(); len(data) != 0 {
			if err := decodeJSON(data, &c.OutputSchema); err != nil {
				return nil, err
			}
		}
		out[i] = c
	}
	return out, nil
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

// List returns discoverable IDs, not an administrative inventory.
func (g *VirtualServers) List(ctx context.Context) ([]string, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListVirtualServers, &wire.ListVirtualServersRequest{Namespace: g.role.namespace})
	return res.GetIds(), err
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
		VirtualServer: VirtualServer{ID: server.GetId(), Tools: mapSlice(server.GetTools(), func(tool *wire.ToolBinding) ToolBinding {
			return ToolBinding{Alias: tool.GetAlias(), CapabilityID: tool.GetCapabilityId(), Revision: tool.GetRevision()}
		})},
		ContentTag: res.GetContentTag(),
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
	return &wire.VirtualServer{Id: server.ID, Tools: mapSlice(server.Tools, func(tool ToolBinding) *wire.ToolBinding {
		return &wire.ToolBinding{Alias: tool.Alias, CapabilityId: tool.CapabilityID, Revision: tool.Revision}
	})}
}

// List returns the grants in the bound namespace and requires operator authority.
func (g *Grants) List(ctx context.Context) ([]Grant, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListGrants, &wire.ListGrantsRequest{Namespace: g.role.namespace})
	if err != nil {
		return nil, err
	}
	return mapSlice(res.GetGrants(), func(grant *wire.Grant) Grant {
		return Grant{PrincipalKind: grant.GetPrincipalKind(), SubjectID: grant.GetSubjectId(), Permission: grant.GetPermission()}
	}), nil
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
	return ConfiguredGrantPage{
		Permission: res.GetPermission(), NextPageToken: res.GetNextPageToken(),
		Principals: mapSlice(res.GetPrincipals(), func(p *wire.ConfiguredGrantPrincipal) ConfiguredGrantPrincipal {
			return ConfiguredGrantPrincipal{PrincipalKind: p.GetPrincipalKind(), SubjectID: p.GetSubjectId()}
		}),
	}, nil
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

func mapSlice[T, U any](values []T, f func(T) U) []U {
	out := make([]U, len(values))
	for i, v := range values {
		out[i] = f(v)
	}
	return out
}
