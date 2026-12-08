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

// CommandProvider resolves deployment-approved command revisions for the
// verified caller. Describe checks eligibility without executing the command;
// Invoke must also check eligibility and validate the input before execution.
type CommandProvider interface {
	Describe(context.Context, identity.Principal, gateway.CommandTarget) (*mcp.Tool, error)
	Invoke(context.Context, identity.Principal, gateway.CommandTarget, json.RawMessage) (*mcp.CallToolResult, error)
}

// Adapter uses the Gateway HTTP policy for outbound MCP. The zero value uses
// the default transport.
type Adapter struct {
	upstream *http.Client
}

// NewAdapter applies the Gateway HTTP policy to transport.
func NewAdapter(transport http.RoundTripper) Adapter {
	return Adapter{upstream: upstreamhttp.NewClient(transport)}
}

// NewHandler binds a virtual server ID; its tenant and permissions come from
// the verified principal on each request. It exposes tools only, without
// persistent MCP sessions or a user-supplied destination.
func NewHandler(svc *gateway.Service, virtualServerID string, resolve gateway.PrincipalResolver, providers ...CommandProvider) (http.Handler, error) {
	return Adapter{}.NewHandler(svc, virtualServerID, resolve, providers...)
}

// NewHandler is NewHandler with the adapter's upstream transport.
func (a Adapter) NewHandler(svc *gateway.Service, virtualServerID string, resolve gateway.PrincipalResolver, providers ...CommandProvider) (http.Handler, error) {
	if err := gateway.ValidateID(virtualServerID); err != nil {
		return nil, err
	}
	if resolve == nil {
		return nil, fmt.Errorf("%w: MCP ingress requires a principal resolver", gateway.ErrInvalid)
	}
	if len(providers) > 1 {
		return nil, fmt.Errorf("%w: MCP ingress accepts one command provider", gateway.ErrInvalid)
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
				tools, err := a.ListTools(ctx, svc, ingress.Principal(ctx), virtualServerID, providers...)
				if err != nil {
					return nil, wireError(err)
				}
				return &mcp.ListToolsResult{Tools: tools}, nil
			case "tools/call":
				params := req.(*mcp.CallToolRequest).Params
				if params == nil || params.RequestState != "" || len(params.InputResponses) != 0 {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "expected a single-round tool call"}
				}
				result, err := a.CallTool(ctx, svc, ingress.Principal(ctx), virtualServerID, params.Name, params.Arguments, providers...)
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
func ListTools(ctx context.Context, svc *gateway.Service, p identity.Principal, virtualServerID string, providers ...CommandProvider) ([]*mcp.Tool, error) {
	return Adapter{}.ListTools(ctx, svc, p, virtualServerID, providers...)
}

// ListTools lists authorized aliases using the adapter's upstream transport.
func (a Adapter) ListTools(ctx context.Context, svc *gateway.Service, p identity.Principal, virtualServerID string, providers ...CommandProvider) ([]*mcp.Tool, error) {
	routes, err := svc.ListTools(ctx, p, virtualServerID)
	if err != nil {
		return nil, err
	}
	tools := make([]*mcp.Tool, 0, len(routes))
	var byEndpoint map[string]map[string]*mcp.Tool
	for _, route := range routes {
		if route.Command != nil {
			continue
		}
		if byEndpoint == nil {
			byEndpoint = make(map[string]map[string]*mcp.Tool)
		}
		definitions := byEndpoint[route.Endpoint]
		if definitions == nil {
			definitions = make(map[string]*mcp.Tool)
			byEndpoint[route.Endpoint] = definitions
		}
		definitions[route.UpstreamTool] = nil
	}
	if err := a.fetchUpstreamDefinitions(ctx, byEndpoint); err != nil {
		return nil, err
	}
	for _, route := range routes {
		var definition *mcp.Tool
		if route.Command == nil {
			definition = byEndpoint[route.Endpoint][route.UpstreamTool]
			stripParameterHeaders(definition.InputSchema)
		} else {
			definition, err = describeCommand(ctx, providers, p, *route.Command)
			if errors.Is(err, gateway.ErrNotFound) || errors.Is(err, gateway.ErrForbidden) {
				continue
			}
			if err != nil {
				return nil, err
			}
		}
		tools = append(tools, &mcp.Tool{
			Name: route.Alias, Title: definition.Title, Description: definition.Description,
			Annotations: definition.Annotations, InputSchema: definition.InputSchema, OutputSchema: definition.OutputSchema,
		})
	}
	return tools, nil
}

func describeCommand(ctx context.Context, providers []CommandProvider, p identity.Principal, target gateway.CommandTarget) (*mcp.Tool, error) {
	if len(providers) != 1 || providers[0] == nil {
		return nil, gateway.ErrNotFound
	}
	definition, err := providers[0].Describe(ctx, p, target)
	if err == nil && (definition == nil || definition.InputSchema == nil) {
		return nil, fmt.Errorf("%w: command has no input schema", gateway.ErrUpstream)
	}
	return definition, err
}

func (a Adapter) fetchUpstreamDefinitions(ctx context.Context, byEndpoint map[string]map[string]*mcp.Tool) error {
	if len(byEndpoint) == 0 {
		return nil
	}
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	for endpoint, definitions := range byEndpoint {
		if err := a.fetchDefinitions(ctx, endpoint, definitions); err != nil {
			return err
		}
	}
	return nil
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

func (a Adapter) fetchDefinitions(ctx context.Context, endpoint string, wanted map[string]*mcp.Tool) error {
	session, err := a.connect(ctx, endpoint)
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
func CallTool(ctx context.Context, svc *gateway.Service, p identity.Principal, virtualServerID, alias string, args json.RawMessage, providers ...CommandProvider) (*mcp.CallToolResult, error) {
	return Adapter{}.CallTool(ctx, svc, p, virtualServerID, alias, args, providers...)
}

// CallTool invokes an authorized alias using the adapter's upstream transport.
func (a Adapter) CallTool(ctx context.Context, svc *gateway.Service, p identity.Principal, virtualServerID, alias string, args json.RawMessage, providers ...CommandProvider) (*mcp.CallToolResult, error) {
	route, err := svc.ResolveTool(ctx, p, virtualServerID, alias)
	if err != nil {
		return nil, err
	}
	if len(args) != 0 {
		trimmed := bytes.TrimSpace(args)
		if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
			return nil, fmt.Errorf("%w: MCP arguments must be a JSON object", gateway.ErrInvalid)
		}
	}
	if route.Command != nil {
		if _, err := describeCommand(ctx, providers, p, *route.Command); err != nil {
			return nil, err
		}
		// Description may involve an external provider; recheck the alias
		// and grant before allowing execution.
		current, err := svc.ResolveTool(ctx, p, virtualServerID, alias)
		if err != nil {
			return nil, err
		}
		if current.CapabilityID != route.CapabilityID || current.Command == nil || *current.Command != *route.Command {
			return nil, gateway.ErrNotFound
		}
		result, err := providers[0].Invoke(ctx, p, *route.Command, args)
		if err != nil {
			return nil, err
		}
		return singleRoundResult(result)
	}
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	session, err := a.connect(ctx, route.Endpoint)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.Close() }()
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: route.UpstreamTool, Arguments: args})
	if err != nil {
		return nil, fmt.Errorf("%w: call MCP upstream tool: %w", gateway.ErrUpstream, err)
	}
	return singleRoundResult(result)
}

func singleRoundResult(result *mcp.CallToolResult) (*mcp.CallToolResult, error) {
	if result == nil {
		return nil, fmt.Errorf("%w: missing MCP tool result", gateway.ErrUpstream)
	}
	if result.NeedsInput() {
		return nil, fmt.Errorf("%w: MCP multi-round tool calls are not supported", gateway.ErrUpstream)
	}
	result.Meta = nil
	return result, nil
}

func (a Adapter) connect(ctx context.Context, endpoint string) (*mcp.ClientSession, error) {
	client := a.upstream
	if client == nil {
		client = upstreamhttp.NewClient(nil)
	}
	session, err := upstreamClient().Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint, HTTPClient: client, DisableStandaloneSSE: true, MaxRetries: -1,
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
