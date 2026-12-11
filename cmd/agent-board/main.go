package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	if len(os.Args) > 1 {
		var run func(context.Context, []string, io.Writer, io.Writer) int
		switch os.Args[1] {
		case "config":
			os.Exit(runConfigCommand(os.Args[2:], os.Stdout, os.Stderr))
		case "access":
			run = func(ctx context.Context, args []string, stdout, stderr io.Writer) int {
				return runAccessCommand(ctx, args, os.Stdin, stdout, stderr)
			}
		case "gateway":
			run = func(ctx context.Context, args []string, stdout, stderr io.Writer) int {
				return runGatewayCommand(ctx, args, os.Stdin, stdout, stderr)
			}
		case "start":
			run = runStartCommand
		}
		if run != nil {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			code := run(ctx, os.Args[2:], os.Stdout, os.Stderr)
			stop()
			os.Exit(code)
		}
	}

	out, code := os.Stderr, 2
	if len(os.Args) == 2 && (os.Args[1] == "--help" || os.Args[1] == "-h") {
		out, code = os.Stdout, 0
	}
	_, _ = fmt.Fprintln(out, "Usage: agent-board <start|config|access|gateway> [options]")
	os.Exit(code)
}
