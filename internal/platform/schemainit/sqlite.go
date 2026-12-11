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
	return OpenValidatedSQLite(ctx, path, role, schema, nil)
}

// OpenValidatedSQLite installs schema on a fresh target. On reopen, validate
// must check the existing role layout without writing to it.
func OpenValidatedSQLite(ctx context.Context, path, role, schema string, validate func(context.Context, Conn) error) (*sql.DB, error) {
	return openSQLite(ctx, path, role, validate, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, schema)
		return err
	})
}

// CreateSQLite durably publishes a new role database at an absent path.
// The caller must control the filesystem namespace, including all sidecars.
func CreateSQLite(ctx context.Context, path, role, schema string) error {
	if err := requireAbsentSQLite(path); err != nil {
		return err
	}
	f, err := namespaceFormat(role)
	if err != nil {
		return err
	}
	path, err = sqlitePhysicalPath(path)
	if err != nil {
		return err
	}
	return withSQLiteInitLock(ctx, path+sqliteInitSuffix, role, func() error {
		if err := requireAbsentSQLite(path); err != nil {
			return err
		}
		return f.installSQLite(ctx, path, sqliteWritablePragmas(role), func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, schema)
			return err
		}, publishNewSQLite)
	})
}

func requireAbsentSQLite(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return os.ErrExist
		}
		return err
	}
	for _, suffix := range [...]string{"-journal", "-wal", "-shm"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			if err == nil {
				return ErrIncompatible
			}
			return err
		}
	}
	return nil
}

// OpenExistingSQLite opens an installed role database without running schema
// initialization. The caller must already control the filesystem namespace of
// path (including its parent, the main file and SQLite sidecars) for the pool's
// lifetime. Checking SQLite contents does not establish that custody.
//
// validate must be a read-only check. It runs against both the main file and the
// live database before any writable connection, since a WAL can change the view.
func OpenExistingSQLite(ctx context.Context, path, role string, validate func(context.Context, Conn) error) (*sql.DB, error) {
	f, err := namespaceFormat(role)
	if err != nil {
		return nil, err
	}
	path, err = sqlitePhysicalPath(path)
	if err != nil {
		return nil, err
	}
	file, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !file.Mode().IsRegular() || file.Size() == 0 {
		return nil, fmt.Errorf("installed SQLite target must be a nonempty regular file: %w", ErrIncompatible)
	}

	// Reject a wrong baseline without letting even a read-only WAL connection
	// touch shared memory. The role marker and authority predate WAL mode.
	if err := f.inspectExistingSQLite(ctx, sqliteURI(path, "mode=ro&immutable=1"), validate); err != nil {
		return nil, err
	}
	if err := f.inspectExistingSQLite(ctx, sqliteURI(path, "mode=ro&_pragma="+sqliteBusyTimeout(role)), func(ctx context.Context, conn Conn) error {
		if err := validate(ctx, conn); err != nil {
			return err
		}
		var result string
		if err := conn.QueryRowContext(ctx, `PRAGMA main.quick_check(1)`).Scan(&result); err != nil {
			return err
		}
		if result != "ok" {
			return fmt.Errorf("installed SQLite integrity check failed: %w", ErrIncompatible)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return f.openSQLiteWAL(ctx, sqliteURI(path, sqliteWritablePragmas(role)))
}

// InspectColdSQLite inspects a checkpointed, existing role database without
// creating a pool that can write files. The caller must exclude all writers
// and control the namespace until inspect returns.
func InspectColdSQLite(ctx context.Context, path, role string, inspect func(context.Context, Conn) error) error {
	f, err := namespaceFormat(role)
	if err != nil {
		return err
	}
	path, err = sqlitePhysicalPath(path)
	if err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return ErrIncompatible
	}
	// An immutable connection ignores journals, so refuse even an apparently
	// empty sidecar rather than guessing whether the main file is authoritative.
	for _, suffix := range [...]string{"-journal", "-wal", "-shm"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return ErrIncompatible
		}
	}
	return f.inspectExistingSQLite(ctx, sqliteURI(path, "mode=ro&immutable=1"), inspect)
}

func (f format) inspectExistingSQLite(ctx context.Context, dsn string, validate func(context.Context, Conn) error) (err error) {
	db, err := openSQLitePool(dsn)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if err := f.requireSQLiteFormat(ctx, db); err != nil {
		return err
	}
	return sqliteInspectionError(validate(ctx, db))
}

func openSQLite(ctx context.Context, path, role string, validate func(context.Context, Conn) error, init func(*sql.Tx) error) (*sql.DB, error) {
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
		_, err := f.preflightSQLite(ctx, path, validate)
		return err
	}); err != nil {
		return nil, fmt.Errorf("inspect %s SQLite schema: %w", role, err)
	}
	var db *sql.DB
	err = withSQLiteInitLock(ctx, lockPath, role, func() error {
		target, err := f.preflightSQLite(ctx, path, validate)
		if err != nil {
			return fmt.Errorf("inspect %s SQLite schema: %w", role, err)
		}
		pragmas := sqliteWritablePragmas(role)
		if !target.current {
			publish := os.Link // Do not clobber a file created outside our initialization lock.
			if target.file != nil {
				publish = func(stage, path string) error {
					if err := os.Chmod(stage, target.file.Mode().Perm()); err != nil {
						return err
					}
					return f.replaceEmptySQLite(ctx, stage, path, target.file)
				}
			}
			if err := f.installSQLite(ctx, path, pragmas, init, publish); err != nil {
				return fmt.Errorf("initialize %s SQLite schema: %w", role, err)
			}
		} else if validate != nil {
			// Check the live view too: the main-file baseline ignores WAL changes.
			if err := f.inspectExistingSQLite(ctx, sqliteURI(path, "mode=ro&_pragma="+sqliteBusyTimeout(role)), validate); err != nil {
				return err
			}
		}
		db, err = f.openSQLiteWAL(ctx, sqliteURI(path, pragmas))
		return err
	})
	return db, err
}

func withSQLiteInitLock(ctx context.Context, lockPath, role string, use func() error) error {
	lockDB, err := openSQLitePool(sqliteURI(lockPath, "_pragma=busy_timeout(5000)"))
	if err != nil {
		return err
	}
	defer func() { _ = lockDB.Close() }()
	lock, err := lockDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("open %s SQLite initialization lock: %w", role, err)
	}
	defer func() { _ = lock.Close() }()
	// Keep the stable inode for all openers, and keep the lock past context
	// cancellation until this opener can no longer publish. BeginTx would
	// roll back asynchronously when the context is canceled.
	if _, err := lock.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("lock %s SQLite initialization: %w", role, err)
	}
	defer func() {
		if _, err := lock.ExecContext(context.WithoutCancel(ctx), `ROLLBACK`); err != nil {
			discard(lock)
		}
	}()

	return use()
}

func sqliteBusyTimeout(role string) string {
	if role == "execution" {
		return "busy_timeout(1000)"
	}
	return "busy_timeout(5000)"
}

func sqliteWritablePragmas(role string) string {
	return url.Values{
		"mode":    {"rw"},
		"_pragma": {sqliteBusyTimeout(role), "foreign_keys(1)", "synchronous(FULL)"},
		"_txlock": {"immediate"},
	}.Encode()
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

func (f format) preflightSQLite(ctx context.Context, path string, validate func(context.Context, Conn) error) (sqliteTarget, error) {
	file, err := os.Stat(path)
	if err == nil {
		if !file.Mode().IsRegular() {
			return sqliteTarget{}, fmt.Errorf("SQLite target is not a regular file: %w", ErrIncompatible)
		}
		if file.Size() != 0 {
			current, err := f.inspectSQLiteMain(ctx, path, validate)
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

func (f format) inspectSQLiteMain(ctx context.Context, path string, validate func(context.Context, Conn) error) (bool, error) {
	// A conventional read-only WAL connection can touch or create SHM.
	// The main file is sufficient when the marker precedes WAL mode.
	db, err := openSQLitePool(sqliteURI(path, "mode=ro&immutable=1"))
	if err != nil {
		return false, err
	}
	defer func() { _ = db.Close() }()
	current, err := f.inspect(ctx, db, sqliteCatalog)
	if err != nil {
		return false, sqliteInspectionError(err)
	}
	if current {
		if validate != nil {
			return true, sqliteInspectionError(validate(ctx, db))
		}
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

func sqliteInspectionError(err error) error {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() & 0xff {
		case sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB:
			return fmt.Errorf("%w: %w", ErrIncompatible, err)
		}
	}
	return err
}

func (f format) requireSQLiteFormat(ctx context.Context, conn Conn) error {
	current, err := f.inspect(ctx, conn, sqliteCatalog)
	if err != nil {
		return sqliteInspectionError(err)
	}
	if !current {
		return fmt.Errorf("missing %s SQLite format marker: %w", f.role, ErrIncompatible)
	}
	return nil
}

func (f format) installSQLite(ctx context.Context, path, pragmas string, init func(*sql.Tx) error, publish func(stage, path string) error) error {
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
	return publish(stage.Name(), path)
}

func publishNewSQLite(stage, path string) error {
	file, err := os.OpenFile(stage, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	return publishSQLiteFile(stage, path)
}

func (f format) replaceEmptySQLite(ctx context.Context, stage, path string, existing os.FileInfo) error {
	// On Windows, an immutable preflight that started before the lock file
	// existed can briefly hold the empty target without FILE_SHARE_DELETE.
	const sharingViolation syscall.Errno = 32
	deadline := time.Now().Add(time.Second)
	for {
		target, err := f.preflightSQLite(ctx, path, nil)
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
	if err := f.requireSQLiteFormat(ctx, db); err != nil {
		return nil, errors.Join(err, db.Close())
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
