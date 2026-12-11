package toolruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"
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

type Program struct {
	engine              wazero.Runtime
	code                wazero.CompiledModule
	binding             Binding
	runtime, handler    string
	artifactSHA256      string
	grant               *Grant
	timeout             time.Duration
	maxInput, maxOutput int
	observeInvocation   func(Binding)
}

// Registration retains digest-verified bytes until startup compiles them.
type Registration struct {
	program Program
	source  []byte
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
		if !exists || g.validate(binding) != nil {
			return nil, ErrDenied
		}
		grant = &g
	}
	source, err := readLimitedFile(a.Path, 16<<20)
	if err != nil || len(source) == 0 {
		return nil, errors.New("registered runtime requires a readable nonempty regular artifact file")
	}
	if sha256.Sum256(source) != expected {
		return nil, errors.New("registered artifact digest mismatch")
	}
	return &Registration{program: Program{
		binding: binding, runtime: a.Runtime, handler: a.Handler, grant: grant, artifactSHA256: a.SHA256,
		timeout: timeout, maxInput: maxInput, maxOutput: maxOutput,
	}, source: source}, nil
}

func (r *Registration) Activate(ctx context.Context) (*Program, error) {
	source := r.source
	if source == nil {
		return nil, errors.New("registered runtime was already activated")
	}
	r.source = nil
	p := &r.program
	if p.grant != nil {
		p.grant.readSlot = make(chan struct{}, 1)
	}
	var err error
	p.engine = wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfigInterpreter().WithMemoryLimitPages(512).WithCloseOnContextDone(true))
	ready := false
	defer func() {
		if !ready {
			_ = p.Close(context.Background())
		}
	}()
	if p.runtime == CLIRuntime {
		if _, err = wasi_snapshot_preview1.Instantiate(ctx, p.engine); err != nil {
			return nil, err
		}
	}
	if _, err = p.engine.NewHostModuleBuilder("agent_board").NewFunctionBuilder().WithFunc(authenticatedGet).Export("authenticated_get").Instantiate(ctx); err != nil {
		return nil, err
	}
	p.code, err = p.engine.CompileModule(ctx, source)
	if err != nil {
		return nil, errors.New("invalid registered WebAssembly module")
	}
	funcs := p.code.ExportedFunctions()
	if _, ok := p.code.ExportedMemories()["memory"]; !ok {
		return nil, errors.New("registered artifact must export memory")
	}
	if p.runtime == HandlerRuntime {
		if !signature(funcs[p.handler], []byte{api.ValueTypeI32, api.ValueTypeI32}, []byte{api.ValueTypeI64}) || !signature(funcs["alloc"], []byte{api.ValueTypeI32}, []byte{api.ValueTypeI32}) {
			return nil, errors.New("invalid registered handler or allocator signature")
		}
	} else if !signature(funcs[p.handler], nil, nil) {
		return nil, errors.New("invalid registered WASI command entry point")
	}
	for _, f := range p.code.ImportedFunctions() {
		mod, name, _ := f.Import()
		host := p.engine.Module(mod)
		if host == nil {
			return nil, errors.New("unapproved WebAssembly import")
		}
		def := host.ExportedFunctionDefinitions()[name]
		if !signature(def, f.ParamTypes(), f.ResultTypes()) {
			return nil, errors.New("unsupported WebAssembly host function")
		}
	}
	if len(p.code.ImportedMemories()) != 0 {
		return nil, errors.New("imported WebAssembly memory not supported")
	}
	ready = true
	return p, nil
}

func signature(f api.FunctionDefinition, params, results []byte) bool {
	return f != nil && bytes.Equal(f.ParamTypes(), params) && bytes.Equal(f.ResultTypes(), results)
}
func (p *Program) Close(ctx context.Context) error { return p.engine.Close(ctx) }

func (p *Program) RuntimePin() (mode, sha256 string) { return p.runtime, p.artifactSHA256 }

func (p *Program) Binding() Binding { return p.binding }

// SetInvocationObserver installs a handoff observer before the program is served.
func (p *Program) SetInvocationObserver(observe func(Binding)) {
	p.observeInvocation = observe
}

func (p *Program) Permits(b Binding, actor identity.Actor) bool {
	return b == p.binding && actor.Kind == identity.User && actor.SubjectID != "" && actor.Namespace == b.Namespace && (p.grant == nil || p.grant.permits(actor))
}

type boundedOutput struct {
	bytes.Buffer
	limit    int
	overflow bool
}

func (w *boundedOutput) Write(b []byte) (int, error) {
	if len(b) > w.limit-w.Len() {
		w.overflow = true
		return 0, workspace.ErrCommandOutputOverflow
	}
	return w.Buffer.Write(b)
}

func (p *Program) Invoke(ctx context.Context, binding Binding, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
	if p.observeInvocation != nil {
		p.observeInvocation(binding)
	}
	if !p.Permits(binding, actor) {
		return nil, ErrDenied
	}
	if err := workspace.ValidateApprovedCommandInput(input, p.maxInput); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scoped, err := p.grant.session(ctx, p.maxOutput)
	if err != nil {
		return nil, err
	}
	defer clear(scoped.secret)
	ctx = context.WithValue(ctx, invocationKey{}, scoped)
	out := boundedOutput{limit: p.maxOutput}
	cfg := wazero.NewModuleConfig().WithName("").WithStartFunctions()
	if p.runtime == CLIRuntime {
		cfg = cfg.WithArgs("command").WithStdin(bytes.NewReader(input)).WithStdout(&out)
	}
	// An anonymous instance gets fresh globals, linear memory, and a fresh WASI
	// descriptor table. Nothing from a request is installed on the shared engine.
	instance, err := p.engine.InstantiateModule(ctx, p.code, cfg)
	if err != nil {
		return nil, runError(ctx, err)
	}
	defer func() { _ = instance.Close(context.Background()) }()
	var result []byte
	if p.runtime == CLIRuntime {
		_, err = instance.ExportedFunction(p.handler).Call(ctx)
		var exit *sys.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 0 {
			err = nil
		}
		result = out.Bytes()
	} else {
		result, err = p.callHandler(ctx, instance, input)
	}
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case scoped.failure != nil:
		return nil, scoped.failure
	case out.overflow:
		return nil, workspace.ErrCommandOutputOverflow
	case err != nil:
		return nil, runError(ctx, err)
	}
	if workspace.ValidateApprovedCommandInput(result, p.maxOutput) != nil {
		return nil, workspace.ErrInvalidCommandOutput
	}
	if scoped.reflectsCredential(result) {
		return nil, ErrDenied
	}
	return result, nil
}

func (p *Program) callHandler(ctx context.Context, m api.Module, input []byte) ([]byte, error) {
	ptr, err := m.ExportedFunction("alloc").Call(ctx, uint64(len(input)))
	if err != nil {
		return nil, err
	}
	if !m.Memory().Write(uint32(ptr[0]), input) {
		return nil, workspace.ErrInvalidCommandOutput
	}
	result, err := m.ExportedFunction(p.handler).Call(ctx, ptr[0], uint64(len(input)))
	if err != nil {
		return nil, err
	}
	value := result[0]
	size := uint32(value)
	if size > uint32(p.maxOutput) {
		return nil, workspace.ErrCommandOutputOverflow
	}
	b, ok := m.Memory().Read(uint32(value>>32), size)
	if !ok {
		return nil, workspace.ErrInvalidCommandOutput
	}
	return bytes.Clone(b), nil
}
func runError(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, workspace.ErrCommandOutputOverflow), errors.Is(err, workspace.ErrInvalidCommandOutput):
		return err
	default:
		return fmt.Errorf("%w: WebAssembly execution failed", workspace.ErrCommandNonzeroExit)
	}
}
