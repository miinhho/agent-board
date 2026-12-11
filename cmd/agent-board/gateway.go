package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/gateway"
)

func runGatewayCommand(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	const usage = `Usage:
  agent-board gateway push-inventory --offline-sqlite PATH
  agent-board gateway push-retire --offline-sqlite PATH --provider-quiesced-and-absent --cold-backup-preserved < exact-inventory-record.json`
	if len(args) == 1 && args[0] == "--help" {
		_, _ = fmt.Fprintln(stdout, usage)
		return 0
	}
	fail := func(category string) int {
		_, _ = fmt.Fprintf(stderr, "gateway: %s\n", category)
		return 2
	}
	if len(args) < 3 || args[1] != "--offline-sqlite" || args[2] == "" {
		return fail("arguments-invalid")
	}
	var expected *gateway.OfflinePushRecord
	switch args[0] {
	case "push-inventory":
		if len(args) != 3 {
			return fail("arguments-invalid")
		}
	case "push-retire":
		if len(args) != 5 || args[3] != "--provider-quiesced-and-absent" || args[4] != "--cold-backup-preserved" {
			return fail("arguments-invalid")
		}
		// A provider task ID may occupy a full 4 MiB A2A reply. JSON can
		// escape each byte into six; reserve space for the record metadata.
		const maxRecordBytes = 6*(4<<20) + (64 << 10)
		input := &io.LimitedReader{R: stdin, N: maxRecordBytes + 1}
		d := json.NewDecoder(input)
		d.DisallowUnknownFields()
		if d.Decode(&expected) != nil || expected == nil || d.Decode(new(any)) != io.EOF || input.N == 0 {
			return fail("record-invalid")
		}
	default:
		return fail("arguments-invalid")
	}
	if category := app.MaintainGatewayPushSQLite(ctx, args[2], stdout, expected); category != "" {
		return fail(category)
	}
	return 0
}
