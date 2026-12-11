package app

import (
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

func (p bootstrapPlan) readWindowsNativeSnapshot(custody vault.WindowsCustody, pins vault.WindowsVaultPins) (*vault.Snapshot, error) {
	if p.secrets.Source != "age" || p.secrets.Unlock != "identity" {
		return nil, errBootstrapSource
	}
	if err := p.preflightAmbient(); err != nil {
		return nil, err
	}
	snapshot, err := vault.ReadWindowsLocalX25519(p.secrets.Path, p.secrets.IdentityPath, custody, pins, p.binding)
	if errors.Is(err, vault.ErrWindowsCustody) {
		return nil, errBootstrapCustody
	}
	if err != nil {
		return nil, fmt.Errorf("secrets: %w", err)
	}
	return snapshot, nil
}
