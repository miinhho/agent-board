//go:build !linux || !amd64

package secretinput

import "context"

// Read is unavailable outside Linux/amd64 and never falls back to stdin.
func Read(context.Context, string, int) ([]byte, error) {
	return nil, ErrUnavailable
}
