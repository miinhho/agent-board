package app

import (
	"errors"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

var errBootstrapAmbient = errors.New("invalid ambient bootstrap configuration")

// bootstrapFailureCategory gives the command boundary a stable machine field
// without including manifest data, paths, or dependency diagnostics.
func bootstrapFailureCategory(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errBootstrapManifest):
		return "manifest-invalid"
	case errors.Is(err, errBootstrapAmbient), errors.Is(err, serverdb.ErrAmbient):
		return "ambient-configuration"
	default:
		return "preflight-input"
	}
}
