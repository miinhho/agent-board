// Package toolruntime runs operator-pinned WebAssembly capabilities without ambient host access.
package toolruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	"github.com/miinhho/agent-board/internal/toolruntime/internal/regularfile"
	"github.com/tetratelabs/wazero/api"
)

type credentialGrant struct {
	*catalog.Grant
	readSlot chan struct{} // Bounds outstanding file reads if the mounted volume stalls.
}

func (g *credentialGrant) permits(actor identity.Actor) bool {
	for _, s := range g.Subjects {
		if s.User == actor.SubjectID {
			return true
		}
	}
	return false
}

type invocationKey struct{}
type invocation struct {
	destination string
	secret      []byte
	called      bool
	failure     error
	maxResponse uint32
}

// No proxy, cookie jar, request tracing, redirects, client cert or platform login.
var downstream = &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 16 << 10}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// A regular file on a stalled mount need not support read deadlines. Allow one
// read per grant at a time; a canceled caller neither waits for the mount nor
// receives the token if the I/O subsequently completes.
func (g *credentialGrant) readToken(ctx context.Context) ([]byte, error) {
	select {
	case g.readSlot <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	ready := make(chan []byte)
	go func() {
		defer func() { <-g.readSlot }()
		token, err := regularfile.Read(g.TokenFile, 8192)
		if err != nil {
			clear(token)
			token = nil
		}
		select {
		case ready <- token:
		case <-ctx.Done():
			clear(token)
		}
	}()
	select {
	case token := <-ready:
		if ctx.Err() != nil {
			clear(token)
			return nil, ctx.Err()
		}
		return token, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (g *credentialGrant) session(ctx context.Context, maxResponse int) (*invocation, error) {
	s := &invocation{maxResponse: uint32(maxResponse)}
	if g == nil {
		return s, nil
	}
	token, err := g.readToken(ctx)
	if err != nil {
		return nil, err
	}
	token = bytes.TrimSuffix(bytes.TrimSuffix(token, []byte("\n")), []byte("\r"))
	if auth.ValidateBearerToken(string(token)) != nil {
		clear(token)
		return nil, command.ErrRegisteredDenied
	}
	s.secret = token
	s.destination = g.Destination
	return s, nil
}

// A module can ask for at most one exact approved GET. Any denial fails the whole
// invocation, even if the program ignores the host function's return value.
func authenticatedGet(ctx context.Context, m api.Module, urlPtr, urlLen, outPtr, outCap uint32) uint32 {
	s := ctx.Value(invocationKey{}).(*invocation)
	s.failure = command.ErrRegisteredDenied
	if s.called {
		return ^uint32(0)
	}
	s.called = true
	if len(s.secret) == 0 || urlLen != uint32(len(s.destination)) {
		return ^uint32(0)
	}
	memory := m.Memory()
	if memory == nil {
		return ^uint32(0)
	}
	raw, ok := memory.Read(urlPtr, urlLen)
	if !ok || string(raw) != s.destination {
		return ^uint32(0)
	}
	maxBytes := min(outCap, s.maxResponse)
	if _, ok = memory.Read(outPtr, maxBytes); !ok {
		return ^uint32(0)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.destination, nil)
	if err != nil {
		return ^uint32(0)
	}
	req.Header.Set("Authorization", "Bearer "+string(s.secret))
	resp, err := downstream.Do(req)
	if err != nil {
		return ^uint32(0)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ^uint32(0)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil || len(body) > int(maxBytes) || !json.Valid(body) || s.reflectsCredential(body) || !memory.Write(outPtr, body) {
		return ^uint32(0)
	}
	s.failure = nil
	return uint32(len(body))
}

// Check serialized bytes and decoded JSON keys/values, including duplicate
// keys. This blocks literal reflection, not deliberate encoding by a service.
func (s *invocation) reflectsCredential(validJSON []byte) bool {
	if len(s.secret) == 0 {
		return false
	}
	if bytes.Contains(validJSON, s.secret) {
		return true
	}
	if bytes.IndexByte(validJSON, '\\') == -1 {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(validJSON))
	d.UseNumber()
	for {
		value, err := d.Token()
		if err != nil {
			return err != io.EOF
		}
		if text, ok := value.(string); ok && strings.Contains(text, string(s.secret)) {
			return true
		}
	}
}
