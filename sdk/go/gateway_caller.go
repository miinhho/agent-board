package agentboard

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GatewayTools discovers and invokes aliases on virtual servers.
type GatewayTools struct{ role *role }

// GatewayCapabilities invokes capabilities directly by ID and revision.
type GatewayCapabilities struct{ role *role }

type CommandTarget struct{ ID, Revision string }

type Capability struct {
	ID, Revision, UpstreamID, UpstreamTool, Permission, Description string
	Protocol                                                        Protocol
	Command                                                         *CommandTarget
	InputSchema, OutputSchema                                       JSON
}

type ToolBinding struct{ Alias, CapabilityID, Revision string }

type ToolResult struct {
	Content           []JSON `json:"content"`
	StructuredContent any    `json:"structuredContent"`
	IsError           bool   `json:"isError"`
}

type CapabilityResult struct {
	Output any
	Failed bool
}

func (g *GatewayTools) List(ctx context.Context, virtualServerID string) ([]ToolBinding, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListTools, &wire.ListToolsRequest{Namespace: g.role.namespace, VirtualServerId: virtualServerID})
	if err != nil {
		return nil, err
	}
	return toolBindings(res.GetTools()), nil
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

// List returns discoverable IDs, not an administrative inventory.
func (g *VirtualServers) List(ctx context.Context) ([]string, error) {
	res, err := unary(ctx, *g.role, wire.NewGatewayServiceClient, wire.GatewayServiceClient.ListVirtualServers, &wire.ListVirtualServersRequest{Namespace: g.role.namespace})
	return res.GetIds(), err
}

func toolBindings(items []*wire.ToolBinding) []ToolBinding {
	tools := make([]ToolBinding, len(items))
	for i, tool := range items {
		tools[i] = ToolBinding{Alias: tool.GetAlias(), CapabilityID: tool.GetCapabilityId(), Revision: tool.GetRevision()}
	}
	return tools
}
