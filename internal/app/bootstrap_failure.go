package app

import (
	"errors"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

var (
	errBootstrapSource  = errors.New("unsupported bootstrap secret source for this custody profile")
	errBootstrapCustody = errors.New("cannot establish bootstrap secret custody")
	errBootstrapAmbient = errors.New("invalid ambient bootstrap configuration")
)

// bootstrapFailureCategory gives the command boundary a stable machine field
// without including manifest data, paths, or dependency diagnostics.
func bootstrapFailureCategory(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errBootstrapManifest):
		return "manifest-invalid"
	case errors.Is(err, errBootstrapSource):
		return "source-unsupported"
	case errors.Is(err, errBootstrapCustody), errors.Is(err, vault.ErrContentMismatch):
		return "secret-custody"
	case errors.Is(err, vault.ErrCredential), errors.Is(err, vault.ErrUnlock):
		return "secret-unlock"
	case errors.Is(err, vault.ErrBindingMismatch):
		return "secret-binding"
	case errors.Is(err, vault.ErrEntryNotFound), errors.Is(err, vault.ErrEntryType):
		return "secret-reference"
	case errors.Is(err, vault.ErrInvalidSnapshot), errors.Is(err, vault.ErrRead), errors.Is(err, vault.ErrTooLarge):
		return "secret-source"
	case errors.Is(err, errBootstrapAmbient):
		return "ambient-configuration"
	default:
		return "preflight-input"
	}
}
