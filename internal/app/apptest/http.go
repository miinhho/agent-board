// Package apptest contains fixtures shared by the app's white-box and black-box tests.
package apptest

import (
	"net/http"
	"sync/atomic"
)

// BearerTransport authenticates requests and records the last response status.
type BearerTransport struct {
	Base   http.RoundTripper
	Bearer string
	Status atomic.Int32
}

func (c *BearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+c.Bearer)
	resp, err := c.Base.RoundTrip(req)
	if err == nil {
		c.Status.Store(int32(resp.StatusCode))
	}
	return resp, err
}
