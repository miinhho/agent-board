package mcphttp

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type dispatchFenceKey struct{}

var upstreamClient = sync.OnceValue(func() *mcp.Client {
	client := mcp.NewClient(&mcp.Implementation{Name: "agent-board-gateway", Version: "1"}, &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	})
	client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			// Legacy calls retain their call-only fence, including SDK retries.
			// Installed sessions check authorization at the HTTP transport instead.
			if method == "tools/call" {
				if fence, ok := ctx.Value(dispatchFenceKey{}).(func() error); ok {
					if err := fence(); err != nil {
						return nil, err
					}
				}
			}
			return next(ctx, method, req)
		}
	})
	return client
})

func (a Adapter) connect(ctx context.Context, endpoint string, admit gateway.DispatchAdmission, checkRoute func() error) (*mcp.ClientSession, *sessionDispatch, error) {
	client := a.upstream
	if client == nil {
		client = upstreamhttp.NewClient(nil)
	}
	var dispatch *sessionDispatch
	if admit != nil {
		dispatch = &sessionDispatch{next: client.Transport, operation: ctx, admit: admit, checkRoute: checkRoute}
		guarded := *client
		guarded.Transport = dispatch
		client = &guarded
	}
	session, err := upstreamClient().Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint, HTTPClient: client, DisableStandaloneSSE: true, MaxRetries: -1,
	}, nil)
	if refusal := dispatch.failure(); refusal != nil {
		if session != nil {
			_ = session.Close()
		}
		return nil, nil, refusal
	}
	if err != nil {
		return nil, nil, fmt.Errorf("%w: connect to MCP upstream: %w", gateway.ErrUpstream, err)
	}
	return session, dispatch, nil
}

// sessionDispatch is scoped to one upstream session and its initiating
// operation. The SDK may conceal a refusal by falling back to initialize or
// swallowing a failed tool-definition refresh. Retain the first error and
// prevent subsequent sends; a failed deferred DELETE cannot change the result.
type sessionDispatch struct {
	next       http.RoundTripper
	operation  context.Context
	admit      gateway.DispatchAdmission
	checkRoute func() error

	mu      sync.Mutex
	refusal error
}

func (d *sessionDispatch) RoundTrip(req *http.Request) (*http.Response, error) {
	cleanup := req.Method == http.MethodDelete
	if cleanup {
		// The SDK detaches DELETE from the caller. Rejoin the operation's
		// cancellation without dropping the SDK's own request timeout.
		ctx, cancel := context.WithCancel(req.Context())
		defer cancel()
		stop := context.AfterFunc(d.operation, cancel)
		defer stop()
		req = req.WithContext(ctx)
	}
	if err := d.authorize(req.Context(), cleanup); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	return d.next.RoundTrip(req)
}

func (d *sessionDispatch) authorize(ctx context.Context, cleanup bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.refusal != nil {
		return d.refusal
	}
	err := d.check(ctx)
	if err != nil && !cleanup {
		d.refusal = err
	}
	return err
}

func (d *sessionDispatch) check(ctx context.Context) error {
	if err := d.operation.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := d.admit(ctx, false); err != nil {
		return err
	}
	if err := d.checkRoute(); err != nil {
		return err
	}
	if err := d.operation.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func (d *sessionDispatch) failure() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.refusal
}
