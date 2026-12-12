package command

import (
	"errors"
	"regexp"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	RegisteredHandlerMode = "wasm-handler-v1"
	RegisteredCLIMode     = "wasi-cli-v1"
)

var (
	ErrInvalidRegisteredPin  = errors.New("invalid registered command pin")
	ErrRegisteredDenied      = errors.New("registered command denied")
	ErrRegisteredUnavailable = errors.New("registered command unavailable")
	ErrRegisteredOverload    = errors.New("registered command capacity exhausted")
)

var (
	registeredID     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
	registeredDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

// RegisteredPin identifies the exact installed command, not an artifact locator.
// Digest is the lowercase hexadecimal SHA-256 of the approved artifact bytes.
type RegisteredPin struct {
	Namespace, CapabilityID, CapabilityRevision, CommandID, CommandRevision, Mode, Digest string
}

func (p RegisteredPin) Validate() error {
	if !identity.ValidNamespace(p.Namespace) || !registeredID.MatchString(p.CapabilityID) ||
		!registeredID.MatchString(p.CapabilityRevision) || !registeredID.MatchString(p.CommandID) ||
		!registeredID.MatchString(p.CommandRevision) || !registeredDigest.MatchString(p.Digest) ||
		(p.Mode != RegisteredHandlerMode && p.Mode != RegisteredCLIMode) {
		return ErrInvalidRegisteredPin
	}
	return nil
}
