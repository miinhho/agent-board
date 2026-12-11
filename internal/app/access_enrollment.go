package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/bootstrapartifact"
)

var (
	errAccessEnrollmentArgument = errors.New("invalid Access enrollment argument")
	errAccessEnrollmentExists   = errors.New("existing Access store must not be installed again")
	errAccessEnrollmentLost     = errors.New("another Access enrollment has already committed")
)

// The platform admits the exact namespace and custody material. The enrollment
// policy and the transaction against that namespace are independent of the OS.
type accessEnrollmentInputs struct {
	database string
	intent   access.BootstrapIntent
	syncDB   func() error
	stage    func() error
	load     func() (access.BootstrapStageReceipt, string, error)
	close    func()
}

// RunAccessEnrollment executes an offline supervisor-selected enrollment phase.
// The normal server never loads the staged bearer or its key.
func RunAccessEnrollment(ctx context.Context, args []string, out io.Writer) string {
	if len(args) != 1 {
		return "arguments-invalid"
	}
	err := runAccessEnrollment(ctx, args[0], out)
	switch {
	case errors.Is(err, errAccessEnrollmentArgument), errors.Is(err, bootstrapartifact.ErrInvalidIntent):
		return "arguments-invalid"
	case errors.Is(err, access.ErrAuthorityMismatch):
		return "authority-mismatch"
	case errors.Is(err, errAccessEnrollmentExists):
		return "store-exists"
	case errors.Is(err, errAccessEnrollmentLost):
		return "enrollment-superseded"
	case errors.Is(err, access.ErrBootstrapHistory):
		return "enrollment-history"
	case errors.Is(err, bootstrapartifact.ErrMissing):
		return "artifact-missing"
	case errors.Is(err, bootstrapartifact.ErrInvalidKey), errors.Is(err, bootstrapartifact.ErrConflict):
		return "artifact-conflict"
	case errors.Is(err, bootstrapartifact.ErrStorage):
		return "artifact-storage"
	default:
		return bootstrapFailureCategory(err)
	}
}

func runAccessEnrollment(ctx context.Context, phase string, out io.Writer) error {
	if phase != "initialize-store" && phase != "stage" && phase != "commit" {
		return errAccessEnrollmentArgument
	}
	inputs, err := prepareAccessEnrollment(phase)
	if err != nil {
		return err
	}
	defer inputs.close()
	if phase == "initialize-store" {
		return initializeAccessStore(ctx, inputs, out)
	}
	store, err := access.OpenInstalledSQLite(ctx, inputs.database, inputs.intent.AuthorityID)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	if phase == "stage" {
		if err := store.CheckEnrolled(ctx); err == nil {
			return errAccessEnrollmentLost
		} else if !errors.Is(err, access.ErrBootstrapRequired) {
			return err
		}
		return inputs.stage()
	}
	stage, bearer, err := inputs.load()
	if err != nil {
		return err
	}
	result, err := store.Bootstrap(ctx, inputs.intent, stage, bearer)
	if err != nil {
		return err
	}
	if result.State != access.BootstrapCommitted {
		return errAccessEnrollmentLost
	}
	return json.NewEncoder(out).Encode(result.Receipt)
}

func initializeAccessStore(ctx context.Context, inputs accessEnrollmentInputs, out io.Writer) error {
	if _, err := os.Lstat(inputs.database); !errors.Is(err, os.ErrNotExist) {
		return errAccessEnrollmentExists
	}
	store, err := access.OpenSQLite(ctx, inputs.database)
	if err != nil {
		return err
	}
	id := store.AuthorityID()
	if err := store.Close(); err != nil {
		return err
	}
	if err := inputs.syncDB(); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		AuthorityID string `json:"authority_id"`
	}{id})
}
