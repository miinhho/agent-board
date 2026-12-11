// Package secretinput reads credentials from the controlling terminal, never stdin.
package secretinput

import "errors"

var (
	ErrUnavailable = errors.New("protected input requires a foreground controlling terminal on Linux/amd64")
	ErrAborted     = errors.New("protected input aborted")
	ErrTooLong     = errors.New("protected input exceeds the byte limit")
)
