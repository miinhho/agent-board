//go:build !linux || !amd64

package app

import (
	"context"
	"io"
)

func openVaultMaintenance(context.Context, string) (*vaultMaintenance, error) {
	return nil, errBootstrapSource
}

func runVaultCustodian(context.Context, string, io.Writer) error { return errBootstrapSource }
