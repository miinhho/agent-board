// Package upstreamhttp defines the outbound policy shared by Gateway adapters.
package upstreamhttp

import (
	"context"
	"net/http"
	"time"
)

const Timeout = 30 * time.Second

// Client has no cookie jar or ingress middleware and never follows a redirect
// to a destination other than the exact operator-registered endpoint.
var Client = &http.Client{
	Timeout: Timeout,
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// Context keeps the deadline and cancellation, but does not allow SDKs to
// translate ingress context values into service parameters, credentials, or
// URL overrides. SDKs can still attach their own outbound context values.
func Context(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(noValues{parent}, Timeout)
}

type noValues struct{ context.Context }

func (noValues) Value(any) any { return nil }
