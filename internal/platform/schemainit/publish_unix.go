//go:build !windows

package schemainit

import (
	"errors"
	"os"
	"path/filepath"
)

func publishSQLiteFile(stage, path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if err := os.Link(stage, path); err != nil {
		return err
	}
	return errors.Join(os.Remove(stage), dir.Sync())
}
