package schemainit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const sqliteCatalog = `SELECT name, type = 'table' FROM main.sqlite_schema WHERE type IN ('table', 'view')`

// OpenSQLite checks the role format and opens a WAL pool for the given file.
// Incompatible existing files never reach a writable connection.
func OpenSQLite(ctx context.Context, path, role, schema string) (*sql.DB, error) {
	f, err := namespaceFormat(role)
	if err != nil {
		return nil, err
	}
	if path == "" || path == ":memory:" {
		return nil, errors.New("SQLite schema requires a database file")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	uriPath := filepath.ToSlash(abs)
	if !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	uri := url.URL{Scheme: "file", Path: uriPath}
	if err := f.preflightSQLite(ctx, abs, uri); err != nil {
		return nil, fmt.Errorf("inspect %s SQLite schema: %w", role, err)
	}

	busyTimeout := "busy_timeout(5000)"
	if role == "execution" {
		busyTimeout = "busy_timeout(1000)"
	}
	uri.RawQuery = url.Values{
		"_pragma": {busyTimeout, "foreign_keys(1)", "synchronous(FULL)"},
		"_txlock": {"immediate"},
	}.Encode()
	if err := f.installSQLite(ctx, uri.String(), schema); err != nil {
		return nil, fmt.Errorf("initialize %s SQLite schema: %w", role, err)
	}

	db, err := openSQLitePool(uri.String())
	if err != nil {
		return nil, err
	}
	if err := sqliteJournalMode(ctx, db, "wal"); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func openSQLitePool(dsn string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func (f format) preflightSQLite(ctx context.Context, path string, uri url.URL) error {
	if _, err := os.Stat(path); err == nil {
		// A conventional read-only WAL connection can touch or create the SHM
		// file. The main file is sufficient when the marker precedes WAL mode.
		uri.RawQuery = "mode=ro&immutable=1"
		db, err := openSQLitePool(uri.String())
		if err != nil {
			return err
		}
		current, err := f.inspect(ctx, db, sqliteCatalog)
		if err = errors.Join(err, db.Close()); err != nil {
			var sqliteErr *sqlite.Error
			if errors.As(err, &sqliteErr) {
				switch sqliteErr.Code() & 0xff {
				case sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB:
					return fmt.Errorf("%w: %w", ErrIncompatible, err)
				}
			}
			return err
		}
		if current {
			return nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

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

func (f format) installSQLite(ctx context.Context, dsn, schema string) (err error) {
	db, err := openSQLitePool(dsn)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if err := f.installSQLiteTx(ctx, db, schema); !errors.Is(err, errSQLiteWAL) {
		return err
	}
	// An otherwise empty, preexisting database may have WAL mode persisted
	// in its header. Switch to a rollback journal before retrying the locked
	// initialization so the marker will be committed in the main file.
	if err := sqliteJournalMode(ctx, db, "delete"); err != nil {
		return err
	}
	return f.installSQLiteTx(ctx, db, schema)
}

var errSQLiteWAL = errors.New("cannot install initial SQLite schema in WAL mode")

func (f format) installSQLiteTx(ctx context.Context, db *sql.DB, schema string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	current, err := f.inspect(ctx, tx, sqliteCatalog)
	if err != nil || current {
		return err
	}
	var mode string
	if err := tx.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&mode); err != nil {
		return err
	}
	if mode == "wal" {
		return errSQLiteWAL
	}
	if err := f.createMarker(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	return tx.Commit()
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
