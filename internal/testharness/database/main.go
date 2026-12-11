// Command database runs a child command with disposable MySQL and PostgreSQL fixtures.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"time"
)

func main() {
	os.Exit(exit())
}

func exit() int {
	flags := flag.NewFlagSet("database", flag.ContinueOnError)
	timeout := flags.Duration("timeout", 0, "limit for the child command (0 leaves it unbounded)")
	mysqlTLS := flags.Bool("mysql-explicit-tls", false, "provision the MySQL TLS qualification fixtures")
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: database [-timeout duration] [-mysql-explicit-tls] -- <command> [args...]")
		flags.PrintDefaults()
	}
	if err := flags.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() == 0 || *timeout < 0 {
		flags.Usage()
		return 2
	}

	// Reserve stdout for the child even if a dependency prints a diagnostic
	// directly rather than using its logger.
	stdout := os.Stdout
	os.Stdout = os.Stderr

	ctx, stop := signal.NotifyContext(context.Background(), shutdownSignals...)
	defer stop()
	err := withDatabases(ctx, *mysqlTLS, func(env []string) error {
		childCtx := ctx
		if *timeout > 0 {
			var cancel context.CancelFunc
			childCtx, cancel = context.WithTimeout(ctx, *timeout)
			defer cancel()
		}
		return runCommand(childCtx, flags.Args(), env, stdout)
	})
	if err == nil {
		err = context.Cause(ctx)
	}
	if err == nil {
		return 0
	}
	fmt.Fprintln(os.Stderr, "database fixtures:", err)
	var child *exec.ExitError
	if errors.As(err, &child) && child.ExitCode() > 0 {
		return child.ExitCode()
	}
	return 1
}

func runCommand(ctx context.Context, arguments, env []string, stdout *os.File) error {
	cmd := exec.Command(arguments[0], arguments[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, os.Stderr
	cmd.Env = append(os.Environ(), env...)
	if err := prepareChild(cmd); err != nil {
		return fmt.Errorf("configure child command: %w", err)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start child command: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return errors.Join(err, stopChild(cmd.Process, nil))
	case <-ctx.Done():
		return errors.Join(context.Cause(ctx), stopChild(cmd.Process, done))
	}
}

const childStopTimeout = 2 * time.Second

func unexpectedWaitError(err error) error {
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		// A nonzero exit is expected once shutdown has interrupted the child.
		return nil
	}
	return err
}
