package grpctransport

import (
	"context"
	"encoding/json"
	"errors"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GatewayCommands supplies the deployment's command backends and their live eligibility.
type GatewayCommands interface {
	gateway.CommandProvider
	gateway.CommandInspector
	Permits(identity.Actor, gateway.CommandBinding) bool
}

type GatewayServer struct {
	gatewayv1.UnimplementedGatewayServiceServer
	svc      *gateway.Service
	commands GatewayCommands
	mcp      mcphttp.Adapter
	cards    *gateway.CardRegistrar
}

func NewGatewayServer(svc *gateway.Service, commands GatewayCommands, mcp mcphttp.Adapter, cards *gateway.CardRegistrar) *GatewayServer {
	return &GatewayServer{svc: svc, commands: commands, mcp: mcp, cards: cards}
}

func (r *GatewayServer) permits(actor identity.Actor, binding gateway.CommandBinding) bool {
	return r.commands != nil && r.commands.Permits(actor, binding)
}

func (r *GatewayServer) PutUpstream(ctx context.Context, request *gatewayv1.PutUpstreamRequest) (*gatewayv1.PutUpstreamResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	upstream := request.GetUpstream()
	err = r.svc.PutUpstream(ctx, actor, gateway.Upstream{
		ID: upstream.GetId(), Endpoint: upstream.GetEndpoint(), Protocol: gatewayProtocol(upstream.GetProtocol()),
	})
	return &gatewayv1.PutUpstreamResponse{}, gatewayStatus(err)
}

func (r *GatewayServer) RegisterA2ACard(ctx context.Context, request *gatewayv1.RegisterA2ACardRequest) (*gatewayv1.RegisterA2ACardResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	receipt, err := r.cards.RegisterA2ACard(ctx, actor, request.GetUpstreamId())
	if errors.Is(err, gateway.ErrUpstream) {
		return nil, status.Error(codes.Unavailable, "Agent Card unavailable")
	}
	if err != nil {
		return nil, gatewayStatus(err)
	}
	return &gatewayv1.RegisterA2ACardResponse{
		Upstream:  &gatewayv1.Upstream{Id: receipt.Upstream.ID, Endpoint: receipt.Upstream.Endpoint, Protocol: gatewayProtoProtocol(receipt.Upstream.Protocol)},
		Streaming: receipt.Streaming,
		Push:      receipt.Push,
	}, nil
}
func (r *GatewayServer) PutCapability(ctx context.Context, request *gatewayv1.PutCapabilityRequest) (*gatewayv1.PutCapabilityResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	capability := request.GetCapability()
	input := gateway.Capability{
		ID: capability.GetId(), UpstreamID: capability.GetUpstreamId(), UpstreamTool: capability.GetUpstreamTool(),
		Revision: capability.GetRevision(), InputSchema: string(capability.GetInputSchemaJson()), OutputSchema: string(capability.GetOutputSchemaJson()),
		Permission: capability.GetPermission(), Description: capability.GetDescription(), Protocol: gatewayProtocol(capability.GetProtocol()),
	}
	if command := capability.GetCommand(); command != nil {
		if capability.GetProtocol() != gatewayv1.Protocol_PROTOCOL_UNSPECIFIED {
			return nil, gatewayStatus(gateway.ErrInvalid)
		}
		input.Command = &gateway.CommandTarget{ID: command.GetId(), Revision: command.GetRevision()}
	}
	err = r.svc.PutCapability(ctx, actor, input)
	return &gatewayv1.PutCapabilityResponse{}, gatewayStatus(err)
}
func (r *GatewayServer) SetGrant(ctx context.Context, request *gatewayv1.SetGrantRequest) (*gatewayv1.SetGrantResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	grant := request.GetGrant()
	err = r.svc.SetGrant(ctx, actor, gateway.Grant{Kind: identity.Kind(grant.GetPrincipalKind()), SubjectID: grant.GetSubjectId(), Permission: grant.GetPermission()}, request.GetAllowed())
	return &gatewayv1.SetGrantResponse{}, gatewayStatus(err)
}
func (r *GatewayServer) PutVirtualServer(ctx context.Context, request *gatewayv1.PutVirtualServerRequest) (*gatewayv1.PutVirtualServerResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	err = r.svc.PutVirtualServer(ctx, actor, gatewayVirtualServer(request.GetVirtualServer()))
	return &gatewayv1.PutVirtualServerResponse{}, gatewayStatus(err)
}

func gatewayVirtualServer(server *gatewayv1.VirtualServer) gateway.VirtualServer {
	bindings := make([]gateway.ToolBinding, len(server.GetTools()))
	for i, binding := range server.GetTools() {
		bindings[i] = gateway.ToolBinding{Alias: binding.GetAlias(), CapabilityID: binding.GetCapabilityId(), Revision: binding.GetRevision()}
	}
	return gateway.VirtualServer{ID: server.GetId(), Tools: bindings}
}

func (r *GatewayServer) ListGrants(ctx context.Context, _ *gatewayv1.ListGrantsRequest) (*gatewayv1.ListGrantsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	grants, err := r.svc.ListGrants(ctx, actor)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	values := make([]*gatewayv1.Grant, len(grants))
	for i, grant := range grants {
		values[i] = &gatewayv1.Grant{PrincipalKind: string(grant.Kind), SubjectId: grant.SubjectID, Permission: grant.Permission}
	}
	return &gatewayv1.ListGrantsResponse{Grants: values}, nil
}

func (r *GatewayServer) ListManagedVirtualServers(ctx context.Context, _ *gatewayv1.ListManagedVirtualServersRequest) (*gatewayv1.ListManagedVirtualServersResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	ids, err := r.svc.ListManagedVirtualServers(ctx, actor)
	return &gatewayv1.ListManagedVirtualServersResponse{Ids: ids}, gatewayStatus(err)
}

func (r *GatewayServer) GetManagedVirtualServer(ctx context.Context, request *gatewayv1.GetManagedVirtualServerRequest) (*gatewayv1.GetManagedVirtualServerResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	publication, err := r.svc.GetManagedVirtualServer(ctx, actor, request.GetVirtualServerId())
	if err != nil {
		return nil, gatewayStatus(err)
	}
	tools := make([]*gatewayv1.ToolBinding, len(publication.Server.Tools))
	for i, binding := range publication.Server.Tools {
		tools[i] = &gatewayv1.ToolBinding{Alias: binding.Alias, CapabilityId: binding.CapabilityID, Revision: binding.Revision}
	}
	return &gatewayv1.GetManagedVirtualServerResponse{
		VirtualServer: &gatewayv1.VirtualServer{Id: publication.Server.ID, Tools: tools}, ContentTag: publication.ContentTag,
	}, nil
}

func (r *GatewayServer) ListManagedMcpTargets(ctx context.Context, _ *gatewayv1.ListManagedMcpTargetsRequest) (*gatewayv1.ListManagedMcpTargetsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	targets, err := r.svc.ListManagedMcpTargets(ctx, actor)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	values := make([]*gatewayv1.ManagedMcpTarget, len(targets))
	for i, target := range targets {
		value := &gatewayv1.ManagedMcpTarget{CapabilityId: target.CapabilityID, Revision: target.Revision}
		if target.Command != nil {
			value.Target = &gatewayv1.ManagedMcpTarget_Command{Command: &gatewayv1.CommandTarget{
				Id: target.Command.ID, Revision: target.Command.Revision,
			}}
		} else {
			value.Target = &gatewayv1.ManagedMcpTarget_McpUpstream{McpUpstream: &gatewayv1.McpUpstreamTarget{
				UpstreamId: target.UpstreamID, Tool: target.UpstreamTool,
			}}
		}
		values[i] = value
	}
	return &gatewayv1.ListManagedMcpTargetsResponse{Targets: values}, nil
}

func (r *GatewayServer) ListManagedMcpUpstreamUses(ctx context.Context, request *gatewayv1.ListManagedMcpUpstreamUsesRequest) (*gatewayv1.ListManagedMcpUpstreamUsesResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	page, err := r.svc.ListManagedMcpUpstreamUses(ctx, actor, request.GetUpstreamId(), int(request.GetPageSize()), request.GetPageToken())
	if err != nil {
		return nil, gatewayStatus(err)
	}
	uses := make([]*gatewayv1.ManagedMcpUpstreamUse, len(page.Uses))
	for i, use := range page.Uses {
		uses[i] = &gatewayv1.ManagedMcpUpstreamUse{
			CapabilityId: use.CapabilityID, Revision: use.Revision, UpstreamTool: use.UpstreamTool,
			PublicationId: use.PublicationID, Alias: use.Alias,
		}
	}
	return &gatewayv1.ListManagedMcpUpstreamUsesResponse{
		Uses: uses, NextPageToken: page.NextPageToken, Unused: page.Unused,
	}, nil
}

func (r *GatewayServer) InspectCommandRevision(ctx context.Context, request *gatewayv1.InspectCommandRevisionRequest) (*gatewayv1.InspectCommandRevisionResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	detail, err := r.svc.InspectCommandRevision(ctx, actor, request.GetCapabilityId(), request.GetRevision(), r.commands)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	response := &gatewayv1.InspectCommandRevisionResponse{
		Command:           &gatewayv1.CommandTarget{Id: detail.Target.ID, Revision: detail.Target.Revision},
		InvocationAllowed: detail.InvocationAllowed,
	}
	switch deployment := detail.Deployment; deployment.Kind {
	case gateway.NoCommandDeployment:
		response.DeploymentMatch = gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_NONE
	case gateway.WASMCommandDeployment:
		response.DeploymentMatch = gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_WASM
		response.WasmRuntime = deployment.Runtime
		response.WasmArtifactSha256 = deployment.ArtifactSHA256
	case gateway.LocalWorkspaceCommandDeployment:
		response.DeploymentMatch = gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_LOCAL_WORKSPACE
		response.WorkspaceImageDigest = deployment.WorkspaceImageDigest
	case gateway.RemoteWorkspaceCommandRoute:
		response.DeploymentMatch = gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_REMOTE_WORKSPACE_ROUTE
	}
	return response, nil
}

func (r *GatewayServer) CreateVirtualServer(ctx context.Context, request *gatewayv1.CreateVirtualServerRequest) (*gatewayv1.CreateVirtualServerResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	err = r.svc.CreateVirtualServer(ctx, actor, gatewayVirtualServer(request.GetVirtualServer()))
	return &gatewayv1.CreateVirtualServerResponse{}, gatewayStatus(err)
}

func (r *GatewayServer) ReplaceVirtualServer(ctx context.Context, request *gatewayv1.ReplaceVirtualServerRequest) (*gatewayv1.ReplaceVirtualServerResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	err = r.svc.ReplaceVirtualServer(ctx, actor, gatewayVirtualServer(request.GetVirtualServer()), request.GetExpectedContentTag())
	return &gatewayv1.ReplaceVirtualServerResponse{}, gatewayStatus(err)
}

func (r *GatewayServer) ListUpstreams(ctx context.Context, _ *gatewayv1.ListUpstreamsRequest) (*gatewayv1.ListUpstreamsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	items, err := r.svc.ListUpstreams(ctx, actor)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	values := make([]*gatewayv1.Upstream, len(items))
	for i, item := range items {
		values[i] = &gatewayv1.Upstream{Id: item.ID, Endpoint: item.Endpoint, Protocol: gatewayProtoProtocol(item.Protocol)}
	}
	return &gatewayv1.ListUpstreamsResponse{Upstreams: values}, nil
}
func (r *GatewayServer) ListCapabilities(ctx context.Context, _ *gatewayv1.ListCapabilitiesRequest) (*gatewayv1.ListCapabilitiesResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	items, err := r.svc.ListCapabilities(ctx, actor)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	values := make([]*gatewayv1.Capability, 0, len(items))
	for _, item := range items {
		if item.Command != nil && !r.permits(actor, gateway.CommandBinding{CapabilityID: item.ID, CapabilityRevision: item.Revision, Target: *item.Command}) {
			continue
		}
		value := &gatewayv1.Capability{
			Id: item.ID, UpstreamId: item.UpstreamID, UpstreamTool: item.UpstreamTool,
			Revision: item.Revision, InputSchemaJson: []byte(item.InputSchema), OutputSchemaJson: []byte(item.OutputSchema),
			Permission: item.Permission, Description: item.Description, Protocol: gatewayProtoProtocol(item.Protocol),
		}
		if item.Command != nil {
			value.Command = &gatewayv1.CommandTarget{Id: item.Command.ID, Revision: item.Command.Revision}
		}
		values = append(values, value)
	}
	return &gatewayv1.ListCapabilitiesResponse{Capabilities: values}, nil
}
func (r *GatewayServer) ListVirtualServers(ctx context.Context, _ *gatewayv1.ListVirtualServersRequest) (*gatewayv1.ListVirtualServersResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	ids, err := r.svc.DiscoverVirtualServers(ctx, actor, func(binding gateway.CommandBinding) bool {
		return r.permits(actor, binding)
	})
	return &gatewayv1.ListVirtualServersResponse{Ids: ids}, gatewayStatus(err)
}
func (r *GatewayServer) ListTools(ctx context.Context, request *gatewayv1.ListToolsRequest) (*gatewayv1.ListToolsResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	items, err := r.svc.ListTools(ctx, actor, request.GetVirtualServerId())
	if err != nil {
		return nil, gatewayStatus(err)
	}
	values := make([]*gatewayv1.ToolBinding, 0, len(items))
	for _, item := range items {
		if item.Command == nil || r.permits(actor, item.CommandBinding()) {
			values = append(values, &gatewayv1.ToolBinding{Alias: item.Alias, CapabilityId: item.CapabilityID, Revision: item.Revision})
		}
	}
	return &gatewayv1.ListToolsResponse{Tools: values}, nil
}
func (r *GatewayServer) CallTool(ctx context.Context, request *gatewayv1.CallToolRequest) (*gatewayv1.CallToolResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	result, err := r.mcp.CallTool(ctx, r.svc, actor, request.GetVirtualServerId(), request.GetAlias(), json.RawMessage(request.GetArgumentsJson()), r.commands)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, gatewayStatus(err)
	}
	return &gatewayv1.CallToolResponse{ResultJson: raw}, nil
}

func (r *GatewayServer) InvokeCapability(ctx context.Context, request *gatewayv1.InvokeCapabilityRequest) (*gatewayv1.InvokeCapabilityResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	invoker := gateway.Invoker{Service: r.svc, Commands: r.commands, Upstream: r.mcp.InvokeUpstream}
	result, err := invoker.InvokeCapability(ctx, actor, request.GetCapabilityId(), request.GetRevision(), request.GetInputJson())
	if err != nil {
		return nil, gatewayStatus(err)
	}
	return &gatewayv1.InvokeCapabilityResponse{OutputJson: result.Output, Failed: result.Failed}, nil
}

func gatewayProtocol(protocol gatewayv1.Protocol) gateway.Protocol {
	switch protocol {
	case gatewayv1.Protocol_PROTOCOL_MCP:
		return "mcp"
	case gatewayv1.Protocol_PROTOCOL_A2A:
		return "a2a"
	default:
		return ""
	}
}
func gatewayProtoProtocol(protocol gateway.Protocol) gatewayv1.Protocol {
	switch protocol {
	case "mcp":
		return gatewayv1.Protocol_PROTOCOL_MCP
	case "a2a":
		return gatewayv1.Protocol_PROTOCOL_A2A
	default:
		return gatewayv1.Protocol_PROTOCOL_UNSPECIFIED
	}
}
func gatewayStatus(err error) error {
	return rpcwire.PublicError(err,
		rpcwire.ErrorCode{Err: gateway.ErrInvalid, Code: codes.InvalidArgument}, rpcwire.ErrorCode{Err: gateway.ErrUnauthenticated, Code: codes.Unauthenticated},
		rpcwire.ErrorCode{Err: gateway.ErrForbidden, Code: codes.PermissionDenied}, rpcwire.ErrorCode{Err: gateway.ErrNotFound, Code: codes.NotFound},
		rpcwire.ErrorCode{Err: gateway.ErrConflict, Code: codes.AlreadyExists}, rpcwire.ErrorCode{Err: gateway.ErrStalePublication, Code: codes.Aborted},
		rpcwire.ErrorCode{Err: gateway.ErrAuthorityUnavailable, Code: codes.Unavailable})
}

func (r *GatewayServer) ReadConfiguredGrantContext(ctx context.Context, req *gatewayv1.ReadConfiguredGrantContextRequest) (*gatewayv1.ReadConfiguredGrantContextResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	source := req.GetSource()
	var selection gateway.ConfiguredGrantSource
	if binding := source.GetBinding(); binding != nil && binding.PublicRevision != nil {
		selection = gateway.BindingGrantSource(binding.GetPublicationId(), binding.GetAlias(), binding.GetCapabilityId(), binding.GetPublicRevision())
	} else if command := source.GetCommand(); command != nil && command.PublicRevision != nil {
		selection = gateway.CommandGrantSource(command.GetCapabilityId(), command.GetPublicRevision())
	}
	page, err := r.svc.ReadConfiguredGrantContext(ctx, actor, selection, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, gatewayConfiguredGrantStatus(err)
	}
	confirmed := &gatewayv1.ConfiguredGrantSource{}
	if binding := source.GetBinding(); binding != nil {
		confirmed.Selector = &gatewayv1.ConfiguredGrantSource_Binding{Binding: &gatewayv1.ConfiguredGrantBinding{
			PublicationId: binding.GetPublicationId(), Alias: binding.GetAlias(), CapabilityId: binding.GetCapabilityId(), PublicRevision: binding.PublicRevision,
		}}
	} else {
		command := source.GetCommand()
		confirmed.Selector = &gatewayv1.ConfiguredGrantSource_Command{Command: &gatewayv1.ConfiguredGrantCommand{
			CapabilityId: command.GetCapabilityId(), PublicRevision: command.PublicRevision,
		}}
	}
	principals := make([]*gatewayv1.ConfiguredGrantPrincipal, len(page.Principals))
	for i, principal := range page.Principals {
		principals[i] = &gatewayv1.ConfiguredGrantPrincipal{PrincipalKind: string(principal.Kind), SubjectId: principal.SubjectID}
	}
	return &gatewayv1.ReadConfiguredGrantContextResponse{
		Source: confirmed, Permission: page.Permission, Principals: principals, NextPageToken: page.NextPageToken,
	}, nil
}

func gatewayConfiguredGrantStatus(err error) error {
	switch {
	case errors.Is(err, gateway.ErrStaleGrantSource):
		return status.Error(codes.FailedPrecondition, "configured grant source changed")
	case errors.Is(err, gateway.ErrStaleGrantPage):
		return status.Error(codes.Aborted, "configured grant page changed")
	default:
		mapped := gatewayStatus(err)
		if status.Code(mapped) == codes.Internal {
			return status.Error(codes.Unavailable, "configured grant context unavailable")
		}
		return mapped
	}
}
