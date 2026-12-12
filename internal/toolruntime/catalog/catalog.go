// Package catalog validates runtime registrations without starting a WebAssembly engine.
package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/internal/regularfile"
)

const (
	HandlerRuntime = "wasm-handler-v1"
	CLIRuntime     = "wasi-cli-v1"
)

// Artifact is deployment configuration. Path is a locator, never its identity.
type Artifact struct {
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Runtime    string `json:"runtime"`
	Handler    string `json:"handler"`
	Credential string `json:"credential"`
}

// Revision binds execution semantics even across a restart or a replacement file.
func (a Artifact) Revision() string {
	h := sha256.Sum256([]byte(a.Runtime + "\x00" + a.Handler + "\x00" + a.SHA256 + "\x00" + a.Credential))
	return hex.EncodeToString(h[:])
}

// Binding is the verified Gateway capability and backend revision, not request JSON.
type Binding struct {
	Namespace          string `json:"namespace"`
	CapabilityID       string `json:"capability_id"`
	CapabilityRevision string `json:"capability_revision"`
	CommandID          string `json:"command_id"`
	CommandRevision    string `json:"command_revision"`
}

type Subject struct {
	User string `json:"user"`
}

// Grant authorizes one operation with an automation identity provisioned at TokenFile.
// Only the broker attaches the token; guests receive approved JSON responses.
type Grant struct {
	Binding     Binding   `json:"binding"`
	Subjects    []Subject `json:"subjects"`
	Destination string    `json:"destination"`
	TokenFile   string    `json:"token_file"`
}

func (g *Grant) valid(binding Binding) bool {
	if g.Binding != binding || len(g.Subjects) == 0 || !filepath.IsAbs(g.TokenFile) {
		return false
	}
	for _, subject := range g.Subjects {
		if subject.User == "" {
			return false
		}
	}
	u, err := url.Parse(g.Destination)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return false
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	return u.Scheme == "https" || (u.Scheme == "http" && ip.IsLoopback())
}

// Program is the activated runtime available to command dispatch.
type Program interface {
	Binding() Binding
	Permits(Binding, identity.Actor) bool
	Invoke(context.Context, Binding, identity.Actor, json.RawMessage) (json.RawMessage, error)
	Close(context.Context) error
}

type Activator func(context.Context, *Registration, func(Binding)) (Program, error)

// Registration retains digest-verified bytes until activation. Do not copy it.
type Registration struct {
	prepared atomic.Pointer[Prepared]
}

// Prepared is the validated input transferred to the engine by Take.
type Prepared struct {
	Binding             Binding
	Runtime, Handler    string
	Grant               *Grant
	Timeout             time.Duration
	MaxInput, MaxOutput int
	Source              []byte
}

func PrepareRegistration(binding Binding, a Artifact, grants map[string]Grant, timeout time.Duration, maxInput, maxOutput int) (*Registration, error) {
	var expected [sha256.Size]byte
	if a.Path == "" || len(a.SHA256) != sha256.Size*2 || a.SHA256 != strings.ToLower(a.SHA256) {
		return nil, errors.New("registered runtime requires a path and a lowercase SHA-256 digest")
	}
	if _, err := hex.Decode(expected[:], []byte(a.SHA256)); err != nil {
		return nil, errors.New("registered runtime requires a valid SHA-256 digest")
	}
	if !identity.ValidNamespace(binding.Namespace) || binding.CommandRevision != a.Revision() || !validName(binding.CommandID) || !validName(binding.CapabilityID) || !validName(binding.CapabilityRevision) || !validName(a.Handler) || (a.Credential != "" && !validName(a.Credential)) {
		return nil, errors.New("invalid registered runtime binding or revision")
	}
	if a.Runtime != HandlerRuntime && a.Runtime != CLIRuntime || a.Runtime == CLIRuntime && a.Handler != "_start" {
		return nil, errors.New("unsupported registered runtime or handler")
	}
	if timeout <= 0 || timeout > 5*time.Minute || maxInput <= 0 || maxInput > 64<<10 || maxOutput <= 0 || maxOutput > 256<<10 {
		return nil, errors.New("invalid registered runtime limits")
	}
	var grant *Grant
	if a.Credential != "" {
		g, exists := grants[a.Credential]
		if !exists || !g.valid(binding) {
			return nil, command.ErrRegisteredDenied
		}
		grant = &g
	}
	source, err := regularfile.Read(a.Path, 16<<20)
	if err != nil || len(source) == 0 {
		return nil, errors.New("registered runtime requires a readable nonempty regular artifact file")
	}
	if sha256.Sum256(source) != expected {
		return nil, errors.New("registered artifact digest mismatch")
	}
	registration := &Registration{}
	registration.prepared.Store(&Prepared{
		Binding: binding, Runtime: a.Runtime, Handler: a.Handler, Grant: grant,
		Timeout: timeout, MaxInput: maxInput, MaxOutput: maxOutput, Source: source,
	})
	return registration, nil
}

// Take consumes the registration even if activation later fails.
func (r *Registration) Take() (*Prepared, error) {
	prepared := r.prepared.Swap(nil)
	if prepared == nil {
		return nil, errors.New("registered runtime was already activated")
	}
	return prepared, nil
}

func validName(s string) bool { return s != "" && !strings.ContainsRune(s, '\x00') }
