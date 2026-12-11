package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"errors"
	"github.com/miinhho/agent-board/internal/gateway"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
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
	lock, err := sqlitestate.Hold(args[2])
	if err != nil {
		return fail("state-custody")
	}
	defer func() { _ = lock.Close() }()
	if expected == nil {
		encoder := json.NewEncoder(stdout)
		err = gatewaystorage.InventoryColdSQLitePush(ctx, args[2], func(record gateway.OfflinePushRecord) error {
			return encoder.Encode(record)
		})
	} else {
		err = gatewaystorage.RetireColdSQLitePush(ctx, args[2], *expected)
	}
	switch {
	case err == nil:
		return 0
	case errors.Is(err, gateway.ErrConflict):
		return fail("record-changed")
	case errors.Is(err, gateway.ErrInvalid):
		return fail("record-invalid")
	default:
		return fail("state-unavailable")
	}
}
