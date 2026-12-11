package app

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
)

type runtimePrograms map[gateway.CommandTarget]commandBackend

func compileRuntimePrograms(ctx context.Context, runtimes []config.RuntimeSpec) (runtimePrograms, error) {
	size := len(runtimes)
	if size == 0 {
		return nil, nil
	}
	programs := make(runtimePrograms, size)
	for _, item := range runtimes {
		program, err := item.Prepared.Activate(ctx)
		if err != nil {
			return nil, errors.Join(err, programs.close(ctx))
		}
		programs[item.Target] = commandBackend{CommandPolicy: item.CommandPolicy, program: program}
	}
	return programs, nil
}

func (p runtimePrograms) close(ctx context.Context) error {
	var err error
	for _, item := range p {
		if item.program != nil {
			err = errors.Join(err, item.program.Close(ctx))
		}
	}
	return err
}
