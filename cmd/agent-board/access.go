package main

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/miinhho/agent-board/internal/access/bootstrapartifact"
	"github.com/miinhho/agent-board/internal/app"
)

func runAccessCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "--help" {
		_, _ = fmt.Fprintln(stdout, `Usage:
  agent-board access {initialize-store|stage|commit}
  agent-board access transfer --source PATH --manifest PATH

Enrollment runs the Linux phase authorized by /etc/agent-board/access-enrollment.json.
Transfer requires a stopped SQLite authority and a fresh MySQL or PostgreSQL database.
Never supply a bearer, password or private key on the command line.`)
		return 0
	}
	if len(args) == 5 && args[0] == "transfer" && args[1] == "--source" && args[3] == "--manifest" &&
		args[2] != "" && args[4] != "" && !strings.HasPrefix(args[2], "-") && !strings.HasPrefix(args[4], "-") {
		if category := app.TransferAccess(ctx, args[2], args[4]); category != "" {
			_, _ = fmt.Fprintf(stderr, "access: %s\n", category)
			return 2
		}
		return 0
	}
	if len(args) != 1 {
		_, _ = fmt.Fprintln(stderr, "access: arguments-invalid")
		return 2
	}
	if err := bootstrapartifact.Enroll(ctx, args[0], stdout); err != nil {
		_, _ = fmt.Fprintf(stderr, "access: %s\n", err)
		return 2
	}
	return 0
}
