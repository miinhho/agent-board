package app

import (
	"context"
	"encoding/json"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
)

type gatewayRPC struct {
	gatewayv1.UnimplementedGatewayServiceServer
	svc *gateway.Service
}

func (r *gatewayRPC) PutUpstream(ctx context.Context, request *gatewayv1.PutUpstreamRequest) (*gatewayv1.PutUpstreamResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	upstream := request.GetUpstream()
	err = r.svc.PutUpstream(ctx, actor, gateway.Upstream{
		ID: upstream.GetId(), Endpoint: upstream.GetEndpoint(), Protocol: gatewayProtocol(upstream.GetProtocol()),
	})
	return &gatewayv1.PutUpstreamResponse{}, gatewayError(err)
}
func (r *gatewayRPC) PutCapability(ctx context.Context, request *gatewayv1.PutCapabilityRequest) (*gatewayv1.PutCapabilityResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	capability := request.GetCapability()
	err = r.svc.PutCapability(ctx, actor, gateway.Capability{
		ID: capability.GetId(), UpstreamID: capability.GetUpstreamId(), UpstreamTool: capability.GetUpstreamTool(),
		Permission: capability.GetPermission(), Description: capability.GetDescription(), Protocol: gatewayProtocol(capability.GetProtocol()),
	})
	return &gatewayv1.PutCapabilityResponse{}, gatewayError(err)
}
func (r *gatewayRPC) SetGrant(ctx context.Context, request *gatewayv1.SetGrantRequest) (*gatewayv1.SetGrantResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	grant := request.GetGrant()
	err = r.svc.SetGrant(ctx, actor, gateway.Grant{Kind: identity.Kind(grant.GetPrincipalKind()), SubjectID: grant.GetSubjectId(), Permission: grant.GetPermission()}, request.GetAllowed())
	return &gatewayv1.SetGrantResponse{}, gatewayError(err)
}
func (r *gatewayRPC) PutVirtualServer(ctx context.Context, request *gatewayv1.PutVirtualServerRequest) (*gatewayv1.PutVirtualServerResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	server := request.GetVirtualServer()
	bindings := make([]gateway.ToolBinding, len(server.GetTools()))
	for i, binding := range server.GetTools() {
		bindings[i] = gateway.ToolBinding{Alias: binding.GetAlias(), CapabilityID: binding.GetCapabilityId()}
	}
	err = r.svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: server.GetId(), Tools: bindings})
	return &gatewayv1.PutVirtualServerResponse{}, gatewayError(err)
}
func (r *gatewayRPC) ListUpstreams(ctx context.Context, _ *gatewayv1.ListUpstreamsRequest) (*gatewayv1.ListUpstreamsResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	items, err := r.svc.ListUpstreams(ctx, actor)
	if err != nil {
		return nil, gatewayError(err)
	}
	values := make([]*gatewayv1.Upstream, len(items))
	for i, item := range items {
		values[i] = &gatewayv1.Upstream{Id: item.ID, Endpoint: item.Endpoint, Protocol: protoProtocol(item.Protocol)}
	}
	return &gatewayv1.ListUpstreamsResponse{Upstreams: values}, nil
}
func (r *gatewayRPC) ListCapabilities(ctx context.Context, _ *gatewayv1.ListCapabilitiesRequest) (*gatewayv1.ListCapabilitiesResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	items, err := r.svc.ListCapabilities(ctx, actor)
	if err != nil {
		return nil, gatewayError(err)
	}
	values := make([]*gatewayv1.Capability, len(items))
	for i, item := range items {
		values[i] = &gatewayv1.Capability{
			Id: item.ID, UpstreamId: item.UpstreamID, UpstreamTool: item.UpstreamTool,
			Permission: item.Permission, Description: item.Description, Protocol: protoProtocol(item.Protocol),
		}
	}
	return &gatewayv1.ListCapabilitiesResponse{Capabilities: values}, nil
}
func (r *gatewayRPC) ListVirtualServers(ctx context.Context, _ *gatewayv1.ListVirtualServersRequest) (*gatewayv1.ListVirtualServersResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	ids, err := r.svc.ListVirtualServers(ctx, actor)
	return &gatewayv1.ListVirtualServersResponse{Ids: ids}, gatewayError(err)
}
func (r *gatewayRPC) ListTools(ctx context.Context, request *gatewayv1.ListToolsRequest) (*gatewayv1.ListToolsResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	items, err := r.svc.ListTools(ctx, actor, request.GetVirtualServerId())
	if err != nil {
		return nil, gatewayError(err)
	}
	values := make([]*gatewayv1.ToolBinding, len(items))
	for i, item := range items {
		values[i] = &gatewayv1.ToolBinding{Alias: item.Alias, CapabilityId: item.CapabilityID}
	}
	return &gatewayv1.ListToolsResponse{Tools: values}, nil
}
func (r *gatewayRPC) CallTool(ctx context.Context, request *gatewayv1.CallToolRequest) (*gatewayv1.CallToolResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	result, err := mcphttp.CallTool(ctx, r.svc, actor, request.GetVirtualServerId(), request.GetAlias(), json.RawMessage(request.GetArgumentsJson()))
	if err != nil {
		return nil, gatewayError(err)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, gatewayError(err)
	}
	return &gatewayv1.CallToolResponse{ResultJson: raw}, nil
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
func protoProtocol(protocol gateway.Protocol) gatewayv1.Protocol {
	switch protocol {
	case "mcp":
		return gatewayv1.Protocol_PROTOCOL_MCP
	case "a2a":
		return gatewayv1.Protocol_PROTOCOL_A2A
	default:
		return gatewayv1.Protocol_PROTOCOL_UNSPECIFIED
	}
}
func gatewayError(err error) error {
	return publicError(err,
		errorCode{gateway.ErrInvalid, codes.InvalidArgument}, errorCode{gateway.ErrUnauthenticated, codes.Unauthenticated},
		errorCode{gateway.ErrForbidden, codes.PermissionDenied}, errorCode{gateway.ErrNotFound, codes.NotFound},
		errorCode{gateway.ErrConflict, codes.AlreadyExists})
}
