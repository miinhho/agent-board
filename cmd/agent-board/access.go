package main

import (
	"context"
	"fmt"
	"io"

	"github.com/miinhho/agent-board/internal/app"
)

func runAccessCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "--help" {
		_, _ = fmt.Fprintln(stdout, "Usage: agent-board access {initialize-store|stage|commit}")
		return 0
	}
	if category := app.RunAccessEnrollment(ctx, args, stdout); category != "" {
		_, _ = fmt.Fprintf(stderr, "access: %s\n", category)
		return 2
	}
	return 0
}
