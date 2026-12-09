package schemainit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const (
	sqliteCatalog    = `SELECT name, type = 'table' FROM main.sqlite_schema WHERE type IN ('table', 'view')`
	sqliteInitSuffix = ".schema-init.lock"
)

// OpenSQLite checks the role format and opens a WAL pool for the given file.
// Incompatible existing files never reach a writable connection.
func OpenSQLite(ctx context.Context, path, role, schema string) (*sql.DB, error) {
	return openSQLite(ctx, path, role, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, schema)
		return err
	})
}

func openSQLite(ctx context.Context, path, role string, init func(*sql.Tx) error) (*sql.DB, error) {
	f, err := namespaceFormat(role)
	if err != nil {
		return nil, err
	}
	path, err = sqlitePhysicalPath(path)
	if err != nil {
		return nil, err
	}

	lockPath := path + sqliteInitSuffix
	if err := preflightBeforeSQLiteLock(lockPath, func() error {
		_, err := f.preflightSQLite(ctx, path)
		return err
	}); err != nil {
		return nil, fmt.Errorf("inspect %s SQLite schema: %w", role, err)
	}
	lockDB, err := openSQLitePool(sqliteURI(lockPath, "_pragma=busy_timeout(5000)"))
	if err != nil {
		return nil, err
	}
	defer func() { _ = lockDB.Close() }()
	lock, err := lockDB.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("open %s SQLite initialization lock: %w", role, err)
	}
	defer func() { _ = lock.Close() }()
	// Keep the stable inode for all openers, and keep the lock past context
	// cancellation until this opener can no longer publish. BeginTx would
	// roll back asynchronously when the context is canceled.
	if _, err := lock.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return nil, fmt.Errorf("lock %s SQLite initialization: %w", role, err)
	}
	defer func() {
		if _, err := lock.ExecContext(context.WithoutCancel(ctx), `ROLLBACK`); err != nil {
			discard(lock)
		}
	}()

	target, err := f.preflightSQLite(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("inspect %s SQLite schema: %w", role, err)
	}
	busyTimeout := "busy_timeout(5000)"
	if role == "execution" {
		busyTimeout = "busy_timeout(1000)"
	}
	pragmas := url.Values{
		"mode":    {"rw"},
		"_pragma": {busyTimeout, "foreign_keys(1)", "synchronous(FULL)"},
		"_txlock": {"immediate"},
	}.Encode()
	if !target.current {
		if err := f.installSQLite(ctx, path, target.file, pragmas, init); err != nil {
			return nil, fmt.Errorf("initialize %s SQLite schema: %w", role, err)
		}
	}
	return f.openSQLiteWAL(ctx, sqliteURI(path, pragmas))
}

func preflightBeforeSQLiteLock(lockPath string, inspect func() error) error {
	present, err := sqliteInitLockExists(lockPath)
	if err != nil || present {
		return err
	}
	// Avoid leaving a lock next to a legacy database. If a concurrent
	// initializer published while we probed, let the locked inspection decide.
	err = inspect()
	if !errors.Is(err, ErrIncompatible) {
		return err
	}
	if present, lockErr := sqliteInitLockExists(lockPath); present || lockErr != nil {
		return lockErr
	}
	return err
}

func sqliteInitLockExists(path string) (bool, error) {
	file, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !file.Mode().IsRegular() || file.Size() != 0 {
		return false, errors.New("SQLite initialization lock is not an empty regular file")
	}
	return true, nil
}

func sqlitePhysicalPath(path string) (string, error) {
	if path == "" || path == ":memory:" {
		return "", errors.New("SQLite schema requires a database file")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(abs)
	if !errors.Is(err, os.ErrNotExist) {
		return real, err
	}
	// A broken symlink isn't a fresh file; do not replace it or guess its
	// intended target. Resolve the parent for a genuinely absent file.
	if _, statErr := os.Lstat(abs); !errors.Is(statErr, os.ErrNotExist) {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(abs)), nil
}

func sqliteURI(path, query string) string {
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: query}
	return uri.String()
}

func openSQLitePool(dsn string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

type sqliteTarget struct {
	file    os.FileInfo
	current bool
}

func (f format) preflightSQLite(ctx context.Context, path string) (sqliteTarget, error) {
	file, err := os.Stat(path)
	if err == nil {
		if !file.Mode().IsRegular() {
			return sqliteTarget{}, fmt.Errorf("SQLite target is not a regular file: %w", ErrIncompatible)
		}
		if file.Size() != 0 {
			current, err := f.inspectSQLiteMain(ctx, path)
			if err != nil || current {
				return sqliteTarget{file: file, current: current}, err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return sqliteTarget{}, err
	}
	return sqliteTarget{file: file}, f.preflightSQLiteJournals(path)
}

func (f format) preflightSQLiteJournals(path string) error {
	// Without a marker in the baseline, outstanding journal content could
	// hide legacy tables from immutable inspection. Do not recover it.
	for _, suffix := range []string{"-wal", "-journal"} {
		info, err := os.Stat(path + suffix)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil && info.Size() > 0 {
			return fmt.Errorf("SQLite %s without a baseline %s schema marker: %w", suffix, f.role, ErrIncompatible)
		}
	}
	return nil
}

func (f format) inspectSQLiteMain(ctx context.Context, path string) (bool, error) {
	// A conventional read-only WAL connection can touch or create SHM.
	// The main file is sufficient when the marker precedes WAL mode.
	db, err := openSQLitePool(sqliteURI(path, "mode=ro&immutable=1"))
	if err != nil {
		return false, err
	}
	defer func() { _ = db.Close() }()
	current, err := f.inspect(ctx, db, sqliteCatalog)
	if err != nil {
		var sqliteErr *sqlite.Error
		if errors.As(err, &sqliteErr) {
			switch sqliteErr.Code() & 0xff {
			case sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB:
				return false, fmt.Errorf("%w: %w", ErrIncompatible, err)
			}
		}
		return false, err
	}
	if current {
		return true, nil
	}
	var occupied bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM main.sqlite_schema)
		OR (SELECT user_version FROM pragma_user_version) != 0
		OR (SELECT application_id FROM pragma_application_id) != 0`).Scan(&occupied); err != nil {
		return false, err
	}
	if occupied {
		return false, fmt.Errorf("SQLite target contains unrelated schema or database metadata: %w", ErrIncompatible)
	}
	return false, nil
}

func (f format) installSQLite(ctx context.Context, path string, existing os.FileInfo, pragmas string, init func(*sql.Tx) error) error {
	// A crash before publication can leave a scratch file, never a journal
	// on the real target. Fully commit and close the staged database first.
	stage, err := os.CreateTemp(filepath.Dir(path), ".agent-board-schema-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(stage.Name()) }()
	if err := stage.Close(); err != nil {
		return err
	}
	if err := f.stageSQLite(ctx, sqliteURI(stage.Name(), pragmas), init); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if existing == nil {
		// Do not clobber a file created outside our initialization lock.
		return os.Link(stage.Name(), path)
	}
	if err := os.Chmod(stage.Name(), existing.Mode().Perm()); err != nil {
		return err
	}
	return f.replaceEmptySQLite(ctx, stage.Name(), path, existing)
}

func (f format) replaceEmptySQLite(ctx context.Context, stage, path string, existing os.FileInfo) error {
	// On Windows, an immutable preflight that started before the lock file
	// existed can briefly hold the empty target without FILE_SHARE_DELETE.
	const sharingViolation syscall.Errno = 32
	deadline := time.Now().Add(time.Second)
	for {
		target, err := f.preflightSQLite(ctx, path)
		if err != nil {
			return err
		}
		if target.current || target.file == nil || !os.SameFile(existing, target.file) {
			return errors.New("SQLite target changed during schema initialization")
		}
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		info, err := file.Stat()
		if err = errors.Join(err, file.Close()); err != nil {
			return err
		}
		if !os.SameFile(existing, info) {
			return errors.New("SQLite target changed during schema initialization")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		err = os.Rename(stage, path)
		if runtime.GOOS != "windows" || !errors.Is(err, sharingViolation) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (f format) stageSQLite(ctx context.Context, dsn string, init func(*sql.Tx) error) (err error) {
	db, err := openSQLitePool(dsn)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := f.createMarker(ctx, tx); err != nil {
		return err
	}
	if err := init(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (f format) openSQLiteWAL(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := openSQLitePool(dsn)
	if err != nil {
		return nil, err
	}
	current, err := f.inspect(ctx, db, sqliteCatalog)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if !current {
		return nil, errors.Join(ErrIncompatible, db.Close())
	}
	if err := sqliteJournalMode(ctx, db, "wal"); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func sqliteJournalMode(ctx context.Context, db *sql.DB, mode string) error {
	var actual string
	if err := db.QueryRowContext(ctx, `PRAGMA journal_mode = `+mode).Scan(&actual); err != nil {
		return err
	}
	if actual != mode {
		return fmt.Errorf("set SQLite journal mode %s: database remained in %s mode", mode, actual)
	}
	return nil
}
