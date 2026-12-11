package main

import (
	"context"
	"fmt"
	"io"

	"github.com/miinhho/agent-board/internal/app"
)

const vaultUsage = `Usage: agent-board vault <operation>
  install-authority
  new-location
  enroll LOCATION
  init LOCATION {passphrase|RECIPIENT_ID}
  list RECEIPT
  set RECEIPT ENTRY_ID ENTRY_TYPE
  rekey RECEIPT {passphrase|RECIPIENT_ID}
  backup RECEIPT
  restore RECEIPT BACKUP_RECEIPT
  publish {pristine|PREVIOUS_RECEIPT} PROPOSED_RECEIPT
  reconcile PROPOSED_RECEIPT
  resume PROPOSED_RECEIPT
  cancel PROPOSED_RECEIPT
  custody-new-key
  custody-listen

init, set, rekey and restore prepare a revision. Publish selects it.
Secrets are read from the controlling terminal, never from arguments or stdin.
`

func runVaultCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "--help" {
		_, _ = io.WriteString(stdout, vaultUsage)
		return 0
	}
	if category := app.RunVaultMaintenance(ctx, args, stdout); category != "" {
		_, _ = fmt.Fprintf(stderr, "vault: %s\n", category)
		return 2
	}
	return 0
}
