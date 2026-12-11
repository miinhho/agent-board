package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mattn/go-isatty"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

type accessAuthorityID struct {
	AuthorityID string `json:"authority_id"`
}

func runAccessCommand(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "--help" {
		_, _ = fmt.Fprintln(stdout, `Usage:
  agent-board access initialize-store --database PATH
  agent-board access inspect-authority --database PATH
  agent-board access enroll --database PATH --authority-id ID --administrator SUBJECT --credential-id ID --request-id ID
  agent-board access transfer --source PATH --manifest PATH

Use an absolute SQLite path in the dedicated, protected directory of the stopped deployment.
Enrollment reads the operator-held Access key from non-interactive stdin only.
Transfer requires a stopped SQLite authority and a fresh MySQL or PostgreSQL database.`)
		return 0
	}
	fail := func(category string) int {
		_, _ = fmt.Fprintf(stderr, "access: %s\n", category)
		return 2
	}
	if len(args) == 5 && args[0] == "transfer" && args[1] == "--source" && args[3] == "--manifest" &&
		accessFlagValue(args[2]) && accessFlagValue(args[4]) {
		if category := transferAccess(ctx, args[2], args[4]); category != "" {
			return fail(category)
		}
		return 0
	}
	if len(args) < 3 || args[1] != "--database" || !accessFlagValue(args[2]) {
		return fail("arguments-invalid")
	}
	database := args[2]
	var intent access.BootstrapIntent
	var bearer string
	switch args[0] {
	case "initialize-store", "inspect-authority":
		if len(args) != 3 {
			return fail("arguments-invalid")
		}
	case "enroll":
		if len(args) != 11 || args[3] != "--authority-id" || args[5] != "--administrator" ||
			args[7] != "--credential-id" || args[9] != "--request-id" ||
			args[4] == "" || args[6] == "" || args[8] == "" || args[10] == "" {
			return fail("arguments-invalid")
		}
		intent = access.BootstrapIntent{
			AuthorityID: args[4], Principal: identity.Principal{Kind: identity.User, SubjectID: args[6]},
			CredentialID: args[8], RequestID: args[10],
		}
		bearer = readAccessKey(stdin)
		if bearer == "" {
			return fail("key-invalid")
		}
		for _, value := range [...]string{database, intent.AuthorityID, intent.Principal.SubjectID, intent.CredentialID, intent.RequestID} {
			if strings.Contains(value, bearer) {
				return fail("arguments-invalid")
			}
		}
	default:
		return fail("arguments-invalid")
	}

	guard, err := sqlitestate.Hold(database)
	if err != nil {
		return fail("state-unavailable")
	}
	defer func() { _ = guard.Close() }()

	if args[0] == "enroll" {
		receipt, category := enrollAccess(ctx, database, intent, bearer)
		if category != "" {
			return fail(category)
		}
		if json.NewEncoder(stdout).Encode(receipt) != nil {
			return fail("receipt-output")
		}
		return 0
	}

	var id string
	if args[0] == "initialize-store" {
		id, err = accessstorage.InitializeSQLite(ctx, database)
	} else {
		id, err = accessstorage.InspectSQLiteAuthority(ctx, database)
	}
	if errors.Is(err, os.ErrExist) {
		return fail("store-exists")
	}
	if err != nil {
		return fail("store-unavailable")
	}
	if json.NewEncoder(stdout).Encode(accessAuthorityID{AuthorityID: id}) != nil {
		return fail("receipt-output")
	}
	return 0
}

func transferAccess(ctx context.Context, source, path string) string {
	ready, err := manifest.Prepare(path)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	target := ready.Databases[config.Access].Server
	if target == nil {
		return "access-server-database-required"
	}
	if err := accessstorage.TransferSQLite(ctx, source, ready.Access.AuthorityID, *target); err != nil {
		return "authority-transfer-failed"
	}
	return ""
}

func accessFlagValue(v string) bool {
	return v != "" && !strings.HasPrefix(v, "-")
}

func readAccessKey(stdin io.Reader) string {
	if file, ok := stdin.(*os.File); ok && (isatty.IsTerminal(file.Fd()) || isatty.IsCygwinTerminal(file.Fd())) {
		return ""
	}
	// At most one CRLF can follow the key; the final byte detects overflow.
	var data [access.BearerLength + 3]byte
	defer clear(data[:])
	n, err := io.ReadFull(stdin, data[:])
	if err != io.ErrUnexpectedEOF {
		return ""
	}
	key := data[:n]
	if bytes.HasSuffix(key, []byte("\r\n")) {
		key = key[:len(key)-2]
	} else if bytes.HasSuffix(key, []byte("\n")) {
		key = key[:len(key)-1]
	}
	bearer := string(key)
	if !access.ValidBearer(bearer) {
		return ""
	}
	return bearer
}

func enrollAccess(ctx context.Context, database string, intent access.BootstrapIntent, bearer string) (access.Receipt, string) {
	store, err := accessstorage.OpenInstalledSQLite(ctx, database, intent.AuthorityID)
	if errors.Is(err, access.ErrAuthorityMismatch) {
		return access.Receipt{}, "authority-mismatch"
	}
	if err != nil {
		return access.Receipt{}, "store-unavailable"
	}
	result, err := store.Bootstrap(ctx, intent, bearer)
	closeErr := store.Close()
	switch {
	case errors.Is(err, access.ErrInvalidArgument):
		return access.Receipt{}, "arguments-invalid"
	case errors.Is(err, access.ErrBootstrapHistory):
		return access.Receipt{}, "enrollment-history"
	case err != nil || closeErr != nil:
		return access.Receipt{}, "enrollment-failed"
	case result.State != access.BootstrapCommitted:
		return access.Receipt{}, "enrollment-superseded"
	default:
		return result.Receipt, ""
	}
}
