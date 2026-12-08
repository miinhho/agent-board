// Package mcphttp exposes a virtual Gateway server over MCP Streamable HTTP.
package mcphttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var upstreamClient = sync.OnceValue(func() *mcp.Client {
	return mcp.NewClient(&mcp.Implementation{Name: "agent-board-gateway", Version: "1"}, nil)
})

// NewHandler binds a virtual server ID; its tenant and permissions come from
// the verified principal on each request. It exposes tools only, without
// persistent MCP sessions or a user-supplied destination.
func NewHandler(svc *gateway.Service, virtualServerID string, resolve gateway.PrincipalResolver) (http.Handler, error) {
	if err := gateway.ValidateID(virtualServerID); err != nil {
		return nil, err
	}
	if resolve == nil {
		return nil, fmt.Errorf("%w: MCP ingress requires a principal resolver", gateway.ErrInvalid)
	}
	server := mcp.NewServer(&mcp.Implementation{Name: virtualServerID, Version: "1"}, &mcp.ServerOptions{
		Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
		// SDK parameter-header validation only sees statically registered tools.
		SupportedProtocolVersions: []string{"2025-11-25"},
	})
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "tools/list":
				params := req.(*mcp.ListToolsRequest).Params
				if params != nil && params.Cursor != "" {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid tool cursor"}
				}
				tools, err := ListTools(ctx, svc, ingress.Principal(ctx), virtualServerID)
				if err != nil {
					return nil, wireError(err)
				}
				return &mcp.ListToolsResult{Tools: tools}, nil
			case "tools/call":
				params := req.(*mcp.CallToolRequest).Params
				if params == nil || params.RequestState != "" || len(params.InputResponses) != 0 {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "expected a single-round tool call"}
				}
				result, err := CallTool(ctx, svc, ingress.Principal(ctx), virtualServerID, params.Name, params.Arguments)
				if err != nil {
					return nil, wireError(err)
				}
				return result, nil
			default:
				return next(ctx, method, req)
			}
		}
	})
	transport := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true,
	})
	return ingress.Authenticate(resolve, func(ctx context.Context, p identity.Principal) error {
		return svc.CheckVirtualServer(ctx, p, virtualServerID)
	}, transport), nil
}

// ListTools fetches definitions only for the configured and authorized alias
// routes. The upstream inventory itself is never exposed to the caller.
func ListTools(ctx context.Context, svc *gateway.Service, p identity.Principal, virtualServerID string) ([]*mcp.Tool, error) {
	routes, err := svc.ListTools(ctx, p, virtualServerID)
	if err != nil {
		return nil, err
	}
	tools := make([]*mcp.Tool, len(routes))
	if len(routes) == 0 {
		return tools, nil
	}
	byEndpoint := make(map[string]map[string]*mcp.Tool)
	for _, route := range routes {
		definitions := byEndpoint[route.Endpoint]
		if definitions == nil {
			definitions = make(map[string]*mcp.Tool)
			byEndpoint[route.Endpoint] = definitions
		}
		definitions[route.UpstreamTool] = nil
	}
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	for endpoint, definitions := range byEndpoint {
		if err := fetchDefinitions(ctx, endpoint, definitions); err != nil {
			return nil, err
		}
	}
	for i, route := range routes {
		definition := byEndpoint[route.Endpoint][route.UpstreamTool]
		stripParameterHeaders(definition.InputSchema)
		tools[i] = &mcp.Tool{
			Name: route.Alias, Title: definition.Title, Description: definition.Description,
			Annotations: definition.Annotations, InputSchema: definition.InputSchema, OutputSchema: definition.OutputSchema,
		}
	}
	return tools, nil
}

func stripParameterHeaders(schema any) {
	node, ok := schema.(map[string]any)
	if !ok {
		return
	}
	delete(node, "x-mcp-header")
	// MCP parameter-header annotations are only meaningful under properties.
	properties, _ := node["properties"].(map[string]any)
	for _, property := range properties {
		stripParameterHeaders(property)
	}
}

func fetchDefinitions(ctx context.Context, endpoint string, wanted map[string]*mcp.Tool) error {
	session, err := connect(ctx, endpoint)
	if err != nil {
		return err
	}
	defer func() { _ = session.Close() }()
	remaining := len(wanted)
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return fmt.Errorf("%w: list MCP upstream tools: %w", gateway.ErrUpstream, err)
		}
		if existing, ok := wanted[tool.Name]; ok && existing == nil {
			wanted[tool.Name] = tool
			remaining--
			if remaining == 0 {
				return nil
			}
		}
	}
	return fmt.Errorf("%w: configured MCP tool missing from upstream list", gateway.ErrUpstream)
}

// CallTool does not require prior discovery.
func CallTool(ctx context.Context, svc *gateway.Service, p identity.Principal, virtualServerID, alias string, args json.RawMessage) (*mcp.CallToolResult, error) {
	route, err := svc.ResolveTool(ctx, p, virtualServerID, alias)
	if err != nil {
		return nil, err
	}
	params := &mcp.CallToolParams{Name: route.UpstreamTool}
	if len(args) != 0 {
		trimmed := bytes.TrimSpace(args)
		if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
			return nil, fmt.Errorf("%w: MCP arguments must be a JSON object", gateway.ErrInvalid)
		}
		params.Arguments = args
	}
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	session, err := connect(ctx, route.Endpoint)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.Close() }()
	result, err := session.CallTool(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("%w: call MCP upstream tool: %w", gateway.ErrUpstream, err)
	}
	if result.NeedsInput() {
		return nil, fmt.Errorf("%w: MCP multi-round tool calls are not supported", gateway.ErrUpstream)
	}
	result.Meta = nil
	return result, nil
}

func connect(ctx context.Context, endpoint string) (*mcp.ClientSession, error) {
	session, err := upstreamClient().Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint, HTTPClient: upstreamhttp.Client, DisableStandaloneSSE: true, MaxRetries: -1,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: connect to MCP upstream: %w", gateway.ErrUpstream, err)
	}
	return session, nil
}

func wireError(err error) error {
	switch {
	case errors.Is(err, gateway.ErrNotFound), errors.Is(err, gateway.ErrForbidden):
		return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "unknown tool"}
	case errors.Is(err, gateway.ErrInvalid):
		return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid tool request"}
	case errors.Is(err, gateway.ErrUpstream):
		return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "upstream tool unavailable"}
	default:
		return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "gateway unavailable"}
	}
}
