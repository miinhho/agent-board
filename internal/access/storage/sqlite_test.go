package storage

import (
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestInstalledSQLitePreservesAccessChangesAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access #1.sqlite")
	provisioned := openStore(t, path)
	pin := provisioned.AuthorityID()
	mustOK(t, provisioned.Close())

	open := func() *testStore {
		t.Helper()
		b, err := openSQLite(ctx, path, pin, true)
		mustOK(t, err)
		s := useBackend(b)
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open()
	wantError(t, s.CheckEnrolled(ctx), access.ErrBootstrapRequired)
	admin := user("admin")
	adminBearer, _ := enrollAdmin(t, s, admin)
	alice := user("alice")
	_, err := s.CreatePrincipal(ctx, adminBearer, "create-alice", alice)
	mustOK(t, err)
	active := issue(t, s, adminBearer, "issue-active", alice, access.CredentialSpec{Label: "active"})
	revoked := issue(t, s, adminBearer, "issue-revoked", alice, access.CredentialSpec{Label: "revoked"})
	_, err = s.CreateNamespace(ctx, adminBearer, "create-red", "red")
	mustOK(t, err)
	_, err = s.SetAssignment(ctx, adminBearer, "assign-red", alice, "red", access.Operator)
	mustOK(t, err)
	_, err = s.RevokeCredential(ctx, adminBearer, "revoke", alice, revoked.Receipt.Event.Result.Credential.ID)
	mustOK(t, err)
	mustOK(t, s.Close())

	s = open()
	mustOK(t, s.CheckEnrolled(ctx))
	_, err = s.GetCaller(ctx, revoked.Bearer)
	wantError(t, err, access.ErrUnauthenticated)
	admission, err := s.Admit(ctx, active.Bearer, "red")
	mustOK(t, err)
	if admission.Role != access.Operator || admission.Principal != alice || admission.AuthorityID != pin {
		t.Fatalf("wrong admission after restart: %+v", admission)
	}
	_, err = s.SetAssignment(ctx, adminBearer, "downgrade-red", alice, "red", access.Member)
	mustOK(t, err)
	mustOK(t, s.Close())

	s = open()
	admission, err = s.Admit(ctx, active.Bearer, "red")
	mustOK(t, err)
	if admission.Role != access.Member {
		t.Fatalf("assignment change did not survive restart: %+v", admission)
	}
}

func TestInstalledSQLiteRefusesWithoutInitialization(t *testing.T) {
	t.Parallel()
	const wrongPin = "00000000000000000000000000000000"
	provision := func(t *testing.T, path, mutation string) string {
		t.Helper()
		s := openStore(t, path)
		pin := s.AuthorityID()
		if mutation != "" {
			_, err := s.db.ExecContext(t.Context(), mutation)
			mustOK(t, err)
		}
		// A premature writable open would switch even an existing store to WAL.
		var mode string
		mustOK(t, s.db.QueryRowContext(t.Context(), `PRAGMA journal_mode = delete`).Scan(&mode))
		if mode != "delete" {
			t.Fatalf("fixture journal mode = %q, want delete", mode)
		}
		mustOK(t, s.Close())
		return pin
	}
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, string) string
		want  error
	}{
		{name: "missing", want: os.ErrNotExist},
		{name: "empty file", want: schemainit.ErrIncompatible, setup: func(t *testing.T, path string) string {
			mustOK(t, os.WriteFile(path, nil, 0o600))
			return wrongPin
		}},
		{name: "empty SQLite catalog", want: schemainit.ErrIncompatible, setup: func(t *testing.T, path string) string {
			db, err := sql.Open("sqlite", path)
			mustOK(t, err)
			_, err = db.ExecContext(t.Context(), `VACUUM`)
			mustOK(t, err)
			mustOK(t, db.Close())
			return wrongPin
		}},
		{name: "corrupt file", want: schemainit.ErrIncompatible, setup: func(t *testing.T, path string) string {
			mustOK(t, os.WriteFile(path, []byte("not a SQLite database"), 0o600))
			return wrongPin
		}},
		{name: "corrupt table page", want: schemainit.ErrIncompatible, setup: func(t *testing.T, path string) string {
			pin := provision(t, path, "")
			db, err := sql.Open("sqlite", path)
			mustOK(t, err)
			var root, pageSize int64
			mustOK(t, db.QueryRowContext(t.Context(), `SELECT rootpage, (SELECT page_size FROM pragma_page_size)
FROM sqlite_schema WHERE name = 'access_audit'`).Scan(&root, &pageSize))
			mustOK(t, db.Close())
			file, err := os.OpenFile(path, os.O_WRONLY, 0)
			mustOK(t, err)
			// Damage the audit table without damaging the catalog or authority.
			_, err = file.WriteAt([]byte{0}, (root-1)*pageSize)
			mustOK(t, err)
			mustOK(t, file.Close())
			return pin
		}},
		{name: "wrong role", want: schemainit.ErrIncompatible, setup: func(t *testing.T, path string) string {
			db, err := schemainit.OpenSQLite(t.Context(), path, "inbox", `
CREATE TABLE inbox_messages (payload TEXT NOT NULL);
CREATE TABLE access_authority (singleton INTEGER PRIMARY KEY, id TEXT NOT NULL);`)
			mustOK(t, err)
			_, err = db.ExecContext(t.Context(), `INSERT INTO inbox_messages VALUES ('keep me')`)
			mustOK(t, err)
			_, err = db.ExecContext(t.Context(), `INSERT INTO access_authority VALUES (1, ?)`, wrongPin)
			mustOK(t, err)
			mustOK(t, db.Close())
			return wrongPin
		}},
		{name: "missing pin", want: access.ErrInvalidArgument, setup: func(t *testing.T, path string) string {
			provision(t, path, "")
			return ""
		}},
		{name: "wrong pin", want: access.ErrAuthorityMismatch, setup: func(t *testing.T, path string) string {
			pin := provision(t, path, "")
			if pin == wrongPin {
				return "10000000000000000000000000000000"
			}
			return wrongPin
		}},
		{name: "missing authority", want: sql.ErrNoRows, setup: func(t *testing.T, path string) string {
			return provision(t, path, `DELETE FROM access_authority`)
		}},
		{name: "empty authority", want: access.ErrAuthorityMismatch, setup: func(t *testing.T, path string) string {
			return provision(t, path, `UPDATE access_authority SET id = ''`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "access.sqlite")
			pin := wrongPin
			if tc.setup != nil {
				pin = tc.setup(t, path)
			}
			before := snapshotSQLiteDirectory(t, dir)
			s, err := OpenInstalledSQLite(t.Context(), path, pin)
			if s != nil {
				_ = s.Close()
				t.Fatal("refused open returned a usable store")
			}
			wantError(t, err, tc.want)
			if after := snapshotSQLiteDirectory(t, dir); !reflect.DeepEqual(after, before) {
				t.Fatal("refused open changed the database directory")
			}
		})
	}
}

func TestInstalledSQLiteChecksLiveWALAuthority(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	s := openStore(t, path)
	pin := s.AuthorityID()
	_, err := s.db.ExecContext(ctx, `UPDATE access_authority SET id = 'changed-in-wal'`)
	mustOK(t, err)
	before := snapshotSQLiteDirectory(t, filepath.Dir(path))
	if len(before["access.sqlite-wal"]) == 0 {
		t.Fatal("fixture has no WAL frames")
	}

	opened, err := OpenInstalledSQLite(ctx, path, pin)
	if opened != nil {
		_ = opened.Close()
		t.Fatal("opener admitted the baseline authority instead of the live one")
	}
	wantError(t, err, access.ErrAuthorityMismatch)
	after := snapshotSQLiteDirectory(t, filepath.Dir(path))
	for _, name := range []string{"access.sqlite", "access.sqlite-wal"} {
		if !reflect.DeepEqual(after[name], before[name]) {
			t.Fatalf("refused open changed %s", name)
		}
	}
}

func TestInstalledSQLiteReplacementConnectionDoesNotCreateFile(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	provisioned := openStore(t, path)
	pin := provisioned.AuthorityID()
	mustOK(t, provisioned.Close())
	b, err := openSQLite(ctx, path, pin, true)
	mustOK(t, err)
	s := useBackend(b)
	t.Cleanup(func() { _ = s.Close() })

	// Force a new physical connection after breaking the custody assumption.
	s.db.SetMaxIdleConns(0)
	mustOK(t, os.Rename(path, path+".offline"))
	if _, err := s.GetCaller(ctx, access.GenerateBearer()); err == nil {
		t.Fatal("operation succeeded on a missing database")
	}
	_, err = os.Stat(path)
	wantError(t, err, os.ErrNotExist)
}

func snapshotSQLiteDirectory(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	mustOK(t, err)
	files := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		mustOK(t, err)
		files[entry.Name()] = data
	}
	return files
}
