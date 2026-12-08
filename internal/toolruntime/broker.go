// Package toolruntime runs operator-pinned WebAssembly capabilities without ambient host access.
package toolruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/tetratelabs/wazero/api"
)

var ErrDenied = errors.New("registered runtime authorization denied")

// Binding is the verified Gateway capability and backend revision, not request JSON.
type Binding struct {
	CapabilityID       string `json:"capability_id"`
	CapabilityRevision string `json:"capability_revision"`
	CommandID          string `json:"command_id"`
	CommandRevision    string `json:"command_revision"`
}

type Subject struct {
	Tenant string `json:"tenant"`
	User   string `json:"user"`
}

// Grant authorizes one operation with an automation identity provisioned at TokenFile.
// Only the broker attaches the token; guests receive approved JSON responses.
type Grant struct {
	Binding     Binding       `json:"binding"`
	Subjects    []Subject     `json:"subjects"`
	Destination string        `json:"destination"`
	TokenFile   string        `json:"token_file"`
	readSlot    chan struct{} // Bounds outstanding file reads if the mounted volume stalls.
}

func (g *Grant) validate(binding Binding) error {
	if g.Binding != binding || len(g.Subjects) == 0 || !filepath.IsAbs(g.TokenFile) {
		return ErrDenied
	}
	for _, subject := range g.Subjects {
		if subject.Tenant == "" || subject.User == "" {
			return ErrDenied
		}
	}
	u, err := url.Parse(g.Destination)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return ErrDenied
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	if u.Scheme == "https" || (u.Scheme == "http" && ip.IsLoopback()) {
		return nil
	}
	return ErrDenied
}

func (g *Grant) permits(actor identity.Principal) bool {
	for _, s := range g.Subjects {
		if s.Tenant == actor.TenantID && s.User == actor.SubjectID {
			return true
		}
	}
	return false
}

func readLimitedFile(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("invalid file")
	}
	f, err := os.OpenFile(path, os.O_RDONLY|regularOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > limit {
		return nil, errors.New("invalid file")
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if int64(len(b)) > limit {
		return nil, errors.New("file exceeds limit")
	}
	return b, err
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
func (g *Grant) readToken(ctx context.Context) ([]byte, error) {
	select {
	case g.readSlot <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	ready := make(chan []byte)
	go func() {
		defer func() { <-g.readSlot }()
		token, err := readLimitedFile(g.TokenFile, 8192)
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

func (g *Grant) session(ctx context.Context, maxResponse int) (*invocation, error) {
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
		return nil, ErrDenied
	}
	s.secret = token
	s.destination = g.Destination
	return s, nil
}

// A module can ask for at most one exact approved GET. Any denial fails the whole
// invocation, even if the program ignores the host function's return value.
func authenticatedGet(ctx context.Context, m api.Module, urlPtr, urlLen, outPtr, outCap uint32) uint32 {
	s := ctx.Value(invocationKey{}).(*invocation)
	s.failure = ErrDenied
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

func validName(s string) bool { return s != "" && !strings.ContainsRune(s, '\x00') }
