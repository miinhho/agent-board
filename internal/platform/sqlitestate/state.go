// Package sqlitestate excludes concurrent service and offline writers for one
// deployment-owned SQLite directory. The deployment must protect its parent
// path against replacement for as long as SQLite can create sidecars by name.
package sqlitestate

import (
	"errors"
	"io"
	"path/filepath"
	"strings"
)

var errState = errors.New("SQLite state directory is unsafe, unavailable, or already in use")

// Hold acquires the directory without waiting and never creates the database.
// Close the guard only after closing every database handle in that directory.
func Hold(databasePath string) (io.Closer, error) {
	dir := filepath.Dir(databasePath)
	if !filepath.IsAbs(databasePath) || databasePath != filepath.Clean(databasePath) || dir == filepath.Dir(dir) ||
		!filepath.IsLocal(filepath.Base(databasePath)) || strings.ContainsRune(databasePath, 0) {
		return nil, errState
	}
	return hold(dir)
}
