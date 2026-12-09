//go:build !linux

package app

import (
	"errors"
	"os"
)

func lockShard(string) (*os.File, error) {
	return nil, errors.New("SQLite shard writer locking requires Linux")
}
