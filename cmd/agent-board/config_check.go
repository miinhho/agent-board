package main

import (
	"fmt"
	"io"

	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

func runConfigCommand(args []string, stdout, stderr io.Writer) int {
	const usage = "Usage: agent-board config check --manifest PATH"
	if len(args) == 2 && args[0] == "check" && args[1] == "--help" {
		_, _ = fmt.Fprintln(stdout, usage)
		return 0
	}
	if len(args) != 3 || args[0] != "check" || args[1] != "--manifest" || args[2] == "" || args[2][0] == '-' {
		_, _ = fmt.Fprintln(stderr, "config check: arguments-invalid")
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	if category := app.CheckManifest(args[2], toolruntime.Activate); category != "" {
		_, _ = fmt.Fprintf(stderr, "config check: %s\n", category)
		return 2
	}
	return 0
}
