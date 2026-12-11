package directhttp

import (
	"net"
	"net/http"
	"time"
)

// NewTransport builds a direct transport without inheriting a global transport or proxy policy.
// TLS uses Go's normal certificate and hostname verification.
func NewTransport() *http.Transport {
	return &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}
