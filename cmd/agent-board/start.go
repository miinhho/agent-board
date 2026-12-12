package main

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

func runStartCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: agent-board start --manifest PATH"
	if len(args) == 1 && args[0] == "--help" {
		_, _ = fmt.Fprintln(stdout, usage)
		return 0
	}
	if len(args) != 2 || args[0] != "--manifest" || args[1] == "" || strings.HasPrefix(args[1], "-") {
		_, _ = fmt.Fprintln(stderr, "start: arguments-invalid")
		return 2
	}
	if category := app.StartManifest(ctx, args[1], toolruntime.Activate); category != "" {
		_, _ = fmt.Fprintf(stderr, "start: %s\n", category)
		return 2
	}
	return 0
}
