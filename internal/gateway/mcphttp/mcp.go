// Package mcphttp exposes a virtual Gateway server over MCP Streamable HTTP.
package mcphttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	legacyProtocolVersion          = "2025-11-25"
	structuredValueProtocolVersion = "2026-07-28" // SEP-2106
)

type dispatchFenceKey struct{}

var upstreamClient = sync.OnceValue(func() *mcp.Client {
	client := mcp.NewClient(&mcp.Implementation{Name: "agent-board-gateway", Version: "1"}, &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	})
	client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			// CallTool can refresh parameter-header definitions and send again.
			// Recheck authorization after any such upstream round trip.
			if method == "tools/call" {
				if err := ctx.Value(dispatchFenceKey{}).(func() error)(); err != nil {
					return nil, err
				}
			}
			return next(ctx, method, req)
		}
	})
	return client
})

// Adapter uses the Gateway HTTP policy for outbound MCP. The zero value uses
// the default transport.
type Adapter struct {
	upstream *http.Client
}

// NewAdapter applies the Gateway HTTP policy to transport.
func NewAdapter(transport http.RoundTripper) Adapter {
	return Adapter{upstream: upstreamhttp.NewClient(transport)}
}

// NewHandler binds a virtual server ID; its namespace and permissions come from
// the verified principal on each request. It exposes tools only, without
// persistent MCP sessions or a user-supplied destination.
func NewHandler(svc *gateway.Service, virtualServerID string, resolve gateway.PrincipalResolver, providers ...gateway.CommandProvider) (http.Handler, error) {
	return Adapter{}.NewHandler(svc, virtualServerID, resolve, providers...)
}

// NewHandler is NewHandler with the adapter's upstream transport.
func (a Adapter) NewHandler(svc *gateway.Service, virtualServerID string, resolve gateway.PrincipalResolver, providers ...gateway.CommandProvider) (http.Handler, error) {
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
		Capabilities:              &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
		SupportedProtocolVersions: []string{structuredValueProtocolVersion, legacyProtocolVersion},
	})
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "tools/list":
				request := req.(*mcp.ListToolsRequest)
				params := request.Params
				if params != nil && params.Cursor != "" {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid tool cursor"}
				}
				tools, err := a.ListTools(ctx, svc, ingress.Principal(ctx), virtualServerID, providers...)
				if err != nil {
					return nil, wireError(err)
				}
				if request.ProtocolVersion() < structuredValueProtocolVersion {
					for _, tool := range tools {
						// Old clients cannot consume a non-object output schema.
						if !hasObjectOutputSchema(tool.OutputSchema) {
							tool.OutputSchema = nil
						}
					}
				}
				return &mcp.ListToolsResult{Tools: tools}, nil
			case "tools/call":
				request := req.(*mcp.CallToolRequest)
				params := request.Params
				if params == nil || params.RequestState != "" || len(params.InputResponses) != 0 {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "expected a single-round tool call"}
				}
				legacy := request.ProtocolVersion() < structuredValueProtocolVersion
				result, err := a.callTool(ctx, svc, ingress.Principal(ctx), virtualServerID, params.Name, params.Arguments, legacy, providers...)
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
	return ingress.Authenticate(resolve, func(ctx context.Context, p identity.Actor) error {
		return svc.CheckVirtualServer(ctx, p, virtualServerID)
	}, transport), nil
}

func hasObjectOutputSchema(schema any) bool {
	switch schema := schema.(type) {
	case map[string]any:
		return schema["type"] == "object"
	case json.RawMessage:
		var root struct{ Type string }
		return json.Unmarshal(schema, &root) == nil && root.Type == "object"
	default:
		return false
	}
}

// ListTools fetches definitions only for the configured and authorized alias
// routes. The upstream inventory itself is never exposed to the caller.
func ListTools(ctx context.Context, svc *gateway.Service, p identity.Actor, virtualServerID string, providers ...gateway.CommandProvider) ([]*mcp.Tool, error) {
	return Adapter{}.ListTools(ctx, svc, p, virtualServerID, providers...)
}

// ListTools lists authorized aliases using the adapter's upstream transport.
func (a Adapter) ListTools(ctx context.Context, svc *gateway.Service, p identity.Actor, virtualServerID string, providers ...gateway.CommandProvider) ([]*mcp.Tool, error) {
	routes, err := svc.ListTools(ctx, p, virtualServerID)
	if err != nil {
		return nil, err
	}
	tools := make([]*mcp.Tool, 0, len(routes))
	var byEndpoint map[string]map[string]*mcp.Tool
	for _, route := range routes {
		if route.Command != nil || route.Revision != "" {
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
		if route.Command != nil {
			definition, err = describeCommand(ctx, providers, p, route.CommandBinding())
			if errors.Is(err, gateway.ErrNotFound) || errors.Is(err, gateway.ErrForbidden) {
				continue
			}
			if err != nil {
				return nil, err
			}
		} else if route.Revision == "" {
			definition = byEndpoint[route.Endpoint][route.UpstreamTool]
		}
		if route.Revision != "" {
			definition = &mcp.Tool{Description: route.Description, InputSchema: json.RawMessage(route.InputSchema), OutputSchema: json.RawMessage(route.OutputSchema)}
		}
		tools = append(tools, &mcp.Tool{
			Name: route.Alias, Title: definition.Title, Description: definition.Description,
			Annotations: definition.Annotations, InputSchema: projectInputSchema(definition.InputSchema), OutputSchema: definition.OutputSchema,
		})
	}
	return tools, nil
}

func describeCommand(ctx context.Context, providers []gateway.CommandProvider, p identity.Actor, binding gateway.CommandBinding) (*mcp.Tool, error) {
	if len(providers) != 1 || providers[0] == nil {
		return nil, gateway.ErrNotFound
	}
	definition, err := providers[0].Describe(ctx, p, binding)
	if err != nil {
		return nil, err
	}
	if definition == nil || len(definition.InputSchema) == 0 {
		return nil, fmt.Errorf("%w: command has no input schema", gateway.ErrUpstream)
	}
	tool := &mcp.Tool{Description: definition.Description, InputSchema: definition.InputSchema}
	if len(definition.OutputSchema) > 0 {
		tool.OutputSchema = definition.OutputSchema
	}
	return tool, nil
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

func projectInputSchema(schema any) any {
	node, _ := schema.(map[string]any)
	if raw, ok := schema.(json.RawMessage); ok {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&node); err != nil {
			return schema
		}
	}
	if projected := withoutParameterHeaders(node); projected != nil {
		return projected
	}
	return schema
}

// Dynamic aliases do not participate in SDK parameter-header validation. Copy
// only the schema nodes we change so these annotations stay on their sources.
func withoutParameterHeaders(schema any) map[string]any {
	node, _ := schema.(map[string]any)
	var projected map[string]any
	if _, ok := node["x-mcp-header"]; ok {
		projected = maps.Clone(node)
		delete(projected, "x-mcp-header")
	}
	for keyword, value := range node {
		if clean := projectSubschemas(keyword, value); clean != nil {
			if projected == nil {
				projected = maps.Clone(node)
			}
			projected[keyword] = clean
		}
	}
	return projected
}

func projectSubschemas(keyword string, value any) any {
	// Match the MCP SDK's schema placements, including earlier JSON Schema
	// drafts. Do not descend into instance values such as default or examples.
	switch keyword {
	case "properties", "$defs", "definitions", "dependencies", "dependentSchemas", "patternProperties":
		schemas, _ := value.(map[string]any)
		var projected map[string]any
		for name, schema := range schemas {
			if clean := withoutParameterHeaders(schema); clean != nil {
				if projected == nil {
					projected = maps.Clone(schemas)
				}
				projected[name] = clean
			}
		}
		if projected != nil {
			return projected
		}
	case "additionalItems", "additionalProperties", "allOf", "anyOf", "contains",
		"contentSchema", "else", "if", "items", "not", "oneOf", "prefixItems",
		"propertyNames", "then", "unevaluatedItems", "unevaluatedProperties":
		if schemas, ok := value.([]any); ok {
			var projected []any
			for i, schema := range schemas {
				if clean := withoutParameterHeaders(schema); clean != nil {
					if projected == nil {
						projected = slices.Clone(schemas)
					}
					projected[i] = clean
				}
			}
			if projected != nil {
				return projected
			}
		} else if clean := withoutParameterHeaders(value); clean != nil {
			return clean
		}
	}
	return nil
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
func CallTool(ctx context.Context, svc *gateway.Service, p identity.Actor, virtualServerID, alias string, args json.RawMessage, providers ...gateway.CommandProvider) (*mcp.CallToolResult, error) {
	return Adapter{}.CallTool(ctx, svc, p, virtualServerID, alias, args, providers...)
}

// CallTool invokes an authorized alias using the adapter's upstream transport.
func (a Adapter) CallTool(ctx context.Context, svc *gateway.Service, p identity.Actor, virtualServerID, alias string, args json.RawMessage, providers ...gateway.CommandProvider) (*mcp.CallToolResult, error) {
	return a.callTool(ctx, svc, p, virtualServerID, alias, args, false, providers...)
}

func (a Adapter) callTool(ctx context.Context, svc *gateway.Service, p identity.Actor, virtualServerID, alias string, args json.RawMessage, legacy bool, providers ...gateway.CommandProvider) (*mcp.CallToolResult, error) {
	var provider gateway.CommandProvider
	if len(providers) == 1 {
		provider = providers[0]
	}
	// Retain the native representation for an MCP caller: structured output
	// alone cannot reconstruct image, audio, or resource content blocks.
	var native *mcp.CallToolResult
	i := gateway.Invoker{Service: svc, Commands: provider, Upstream: a.upstreamInvoker(&native)}
	result, err := i.InvokeAlias(ctx, p, virtualServerID, alias, args)
	if err != nil {
		return nil, err
	}
	if native != nil {
		if legacy {
			return legacyToolResult(native, result.Output), nil
		}
		return native, nil
	}
	raw := bytes.TrimSpace(result.Output)
	text := string(raw)
	wire := &mcp.CallToolResult{IsError: result.Failed}
	if raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return nil, err
		}
	} else if !result.Failed && raw[0] == '{' {
		wire.StructuredContent = result.Output
	}
	wire.Content = []mcp.Content{&mcp.TextContent{Text: text}}
	return wire, nil
}

func legacyToolResult(native *mcp.CallToolResult, output json.RawMessage) *mcp.CallToolResult {
	// Do not forward the upstream protocol's result discriminator. The
	// structured value is already validated by the protocol-neutral invoker.
	result := &mcp.CallToolResult{
		Content: native.Content, StructuredContent: native.StructuredContent, IsError: native.IsError,
	}
	if result.StructuredContent != nil && output[0] != '{' {
		result.StructuredContent = nil
		text := string(output)
		for _, block := range result.Content {
			if existing, ok := block.(*mcp.TextContent); ok && existing.Text == text {
				return result
			}
		}
		result.Content = append(result.Content, &mcp.TextContent{Text: text})
	}
	return result
}

// InvokeUpstream implements the protocol-neutral Gateway upstream backend.
func (a Adapter) InvokeUpstream(ctx context.Context, route gateway.ToolRoute, input json.RawMessage, beforeDispatch func() error) (*gateway.InvocationResult, error) {
	return a.upstreamInvoker(nil)(ctx, route, input, beforeDispatch)
}

func (a Adapter) upstreamInvoker(native **mcp.CallToolResult) gateway.UpstreamInvoker {
	return func(ctx context.Context, route gateway.ToolRoute, args json.RawMessage, beforeDispatch func() error) (*gateway.InvocationResult, error) {
		ctx, cancel := upstreamhttp.Context(ctx)
		defer cancel()
		session, err := a.connect(ctx, route.Endpoint)
		if err != nil {
			return nil, err
		}
		defer func() { _ = session.Close() }()
		var fenceErr error
		ctx = context.WithValue(ctx, dispatchFenceKey{}, func() error {
			fenceErr = beforeDispatch()
			return fenceErr
		})
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: route.UpstreamTool, Arguments: args})
		if fenceErr != nil {
			return nil, fenceErr
		}
		if err != nil {
			return nil, fmt.Errorf("%w: call MCP upstream tool: %w", gateway.ErrUpstream, err)
		}
		result, err = singleRoundResult(result)
		if err != nil {
			return nil, err
		}
		value := result.StructuredContent
		if value == nil {
			value = struct {
				Content []mcp.Content `json:"content"`
			}{result.Content}
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid upstream content: %v", gateway.ErrUpstream, err)
		}
		if native != nil {
			// A versioned tool advertises an output schema. Supply its canonical
			// fallback alongside (not instead of) the original content blocks.
			// The invoker validates raw before returning the native result.
			if route.Revision != "" && result.StructuredContent == nil && !result.IsError {
				result.StructuredContent = json.RawMessage(raw)
			}
			*native = result
		}
		return &gateway.InvocationResult{Output: raw, Failed: result.IsError}, nil
	}
}

func singleRoundResult(result *mcp.CallToolResult) (*mcp.CallToolResult, error) {
	if result == nil {
		return nil, fmt.Errorf("%w: missing MCP tool result", gateway.ErrUpstream)
	}
	if result.NeedsInput() || result.RequestState != "" || result.InputRequests != nil {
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
