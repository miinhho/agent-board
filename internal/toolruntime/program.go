package toolruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"
)

type Program struct {
	engine              wazero.Runtime
	code                wazero.CompiledModule
	binding             catalog.Binding
	runtime, handler    string
	grant               *credentialGrant
	timeout             time.Duration
	maxInput, maxOutput int
	observeInvocation   func(catalog.Binding)
}

// Activate compiles a registration's verified bytes and fixes its observer before serving.
func Activate(ctx context.Context, registration *catalog.Registration, observer func(catalog.Binding)) (catalog.Program, error) {
	spec, err := registration.Take()
	if err != nil {
		return nil, err
	}
	p := &Program{
		binding: spec.Binding, runtime: spec.Runtime, handler: spec.Handler,
		timeout: spec.Timeout, maxInput: spec.MaxInput, maxOutput: spec.MaxOutput,
		observeInvocation: observer,
	}
	if spec.Grant != nil {
		p.grant = &credentialGrant{Grant: spec.Grant, readSlot: make(chan struct{}, 1)}
	}
	p.engine = wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfigInterpreter().WithMemoryLimitPages(512).WithCloseOnContextDone(true))
	ready := false
	defer func() {
		if !ready {
			_ = p.Close(context.Background())
		}
	}()
	if p.runtime == catalog.CLIRuntime {
		if _, err = wasi_snapshot_preview1.Instantiate(ctx, p.engine); err != nil {
			return nil, err
		}
	}
	if _, err = p.engine.NewHostModuleBuilder("agent_board").NewFunctionBuilder().WithFunc(authenticatedGet).Export("authenticated_get").Instantiate(ctx); err != nil {
		return nil, err
	}
	p.code, err = p.engine.CompileModule(ctx, spec.Source)
	if err != nil {
		return nil, errors.New("invalid registered WebAssembly module")
	}
	funcs := p.code.ExportedFunctions()
	if _, ok := p.code.ExportedMemories()["memory"]; !ok {
		return nil, errors.New("registered artifact must export memory")
	}
	if p.runtime == catalog.HandlerRuntime {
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

func (p *Program) Binding() catalog.Binding { return p.binding }

func (p *Program) Permits(b catalog.Binding, actor identity.Actor) bool {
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
		return 0, command.ErrCommandOutputOverflow
	}
	return w.Buffer.Write(b)
}

func (p *Program) Invoke(ctx context.Context, binding catalog.Binding, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
	if p.observeInvocation != nil {
		p.observeInvocation(binding)
	}
	if !p.Permits(binding, actor) {
		return nil, command.ErrRegisteredDenied
	}
	if err := command.ValidateObject(input, p.maxInput); err != nil {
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
	if p.runtime == catalog.CLIRuntime {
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
	if p.runtime == catalog.CLIRuntime {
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
		return nil, command.ErrCommandOutputOverflow
	case err != nil:
		return nil, runError(ctx, err)
	}
	if command.ValidateObject(result, p.maxOutput) != nil {
		return nil, command.ErrInvalidCommandOutput
	}
	if scoped.reflectsCredential(result) {
		return nil, command.ErrRegisteredDenied
	}
	return result, nil
}

func (p *Program) callHandler(ctx context.Context, m api.Module, input []byte) ([]byte, error) {
	ptr, err := m.ExportedFunction("alloc").Call(ctx, uint64(len(input)))
	if err != nil {
		return nil, err
	}
	if !m.Memory().Write(uint32(ptr[0]), input) {
		return nil, command.ErrInvalidCommandOutput
	}
	result, err := m.ExportedFunction(p.handler).Call(ctx, ptr[0], uint64(len(input)))
	if err != nil {
		return nil, err
	}
	value := result[0]
	size := uint32(value)
	if size > uint32(p.maxOutput) {
		return nil, command.ErrCommandOutputOverflow
	}
	b, ok := m.Memory().Read(uint32(value>>32), size)
	if !ok {
		return nil, command.ErrInvalidCommandOutput
	}
	return bytes.Clone(b), nil
}
func runError(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, command.ErrCommandOutputOverflow), errors.Is(err, command.ErrInvalidCommandOutput):
		return err
	default:
		return fmt.Errorf("%w: WebAssembly execution failed", command.ErrCommandNonzeroExit)
	}
}
