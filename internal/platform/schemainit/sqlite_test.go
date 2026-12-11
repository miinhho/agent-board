package schemainit

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestSQLiteReopensWithNonemptyWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox #.db")
	// An empty file may already have WAL mode recorded in its header.
	empty := sqliteFixture(t, path)
	if err := sqliteJournalMode(t.Context(), empty, "wal"); err != nil {
		t.Fatal(err)
	}
	if err := empty.Close(); err != nil {
		t.Fatal(err)
	}

	const schema = `CREATE TABLE inbox_messages (payload TEXT NOT NULL)`
	first := openTestSQLite(t, path, "inbox", schema)
	execTestSQL(t, first, `INSERT INTO inbox_messages VALUES ('uncheckpointed')`)
	if len(sqliteSnapshot(t, path)["-wal"]) == 0 {
		t.Fatal("fixture did not leave uncheckpointed WAL content")
	}
	second := openTestSQLite(t, path, "inbox", schema)
	assertPayload(t, second, `SELECT payload FROM inbox_messages`, "uncheckpointed")
}

func TestSQLiteFailedInstallCanRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	const schema = `CREATE TABLE inbox_messages (payload TEXT NOT NULL);`
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	before := sqliteSnapshot(t, path)
	db, err := OpenSQLite(t.Context(), path, "inbox", schema+`INVALID SQL;`)
	if err == nil {
		_ = db.Close()
		t.Fatal("invalid schema was accepted")
	}
	if after := sqliteSnapshot(t, path); !reflect.DeepEqual(after, before) {
		t.Fatal("marker or core DDL survived the failed initialization")
	}
	if stages, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".agent-board-schema-*")); err != nil || len(stages) != 0 {
		t.Fatalf("failed initialization left scratch files: %v, %v", stages, err)
	}
	db = openTestSQLite(t, path, "inbox", schema)
	execTestSQL(t, db, `INSERT INTO inbox_messages VALUES ('installed')`)
	assertPayload(t, db, `SELECT payload FROM inbox_messages`, "installed")
}

const testInboxSchema = `CREATE TABLE inbox_messages (payload TEXT NOT NULL)`

func TestCreateSQLitePublishesOnlyOneAuthority(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	start := make(chan struct{})
	type outcome struct {
		payload string
		err     error
	}
	results := make(chan outcome, 2)
	for _, payload := range []string{"first candidate", "second candidate"} {
		go func() {
			<-start
			err := CreateSQLite(t.Context(), path, "inbox", testInboxSchema+
				fmt.Sprintf(`; INSERT INTO inbox_messages VALUES ('%s')`, payload))
			results <- outcome{payload, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if second.err == nil {
		first, second = second, first
	}
	if first.err != nil || !errors.Is(second.err, os.ErrExist) {
		t.Fatalf("create-only outcomes: %v and %v", first.err, second.err)
	}
	if err := InspectColdSQLite(t.Context(), path, "inbox", func(ctx context.Context, conn Conn) error {
		var payload string
		if err := conn.QueryRowContext(ctx, `SELECT payload FROM inbox_messages`).Scan(&payload); err != nil {
			return err
		}
		if payload != first.payload {
			return fmt.Errorf("unexpected published payload %q", payload)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteConcurrentInitializer(t *testing.T) {
	testSQLiteConcurrentInitializer(t, false)
}

func TestSQLiteCanceledInitializerHoldsLock(t *testing.T) {
	testSQLiteConcurrentInitializer(t, true)
}

func testSQLiteConcurrentInitializer(t *testing.T, cancelWhilePaused bool) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "inbox.db")
	if cancelWhilePaused {
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	before := sqliteSnapshot(t, path)
	ready := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan struct{})
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
		<-done
	}()
	first := make(chan error, 1)
	go func() {
		defer close(done)
		db, err := openSQLite(firstCtx, path, "inbox", nil, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(firstCtx, testInboxSchema+`; INSERT INTO inbox_messages VALUES ('first initializer')`); err != nil {
				return err
			}
			close(ready)
			select {
			case <-resume:
				return firstCtx.Err()
			case <-t.Context().Done():
				return t.Context().Err()
			}
		})
		if db != nil {
			err = errors.Join(err, db.Close())
		}
		first <- err
	}()
	select {
	case <-ready:
	case err := <-first:
		t.Fatalf("first initializer did not reach staged DDL: %v", err)
	}
	if after := sqliteSnapshot(t, path); !reflect.DeepEqual(after, before) {
		t.Fatal("paused staging wrote to the target or its SQLite sidecars")
	}
	if cancelWhilePaused {
		cancelFirst()
	}

	// Observe contention while the first install is definitely paused. A
	// premature legacy refusal or a second successful publish is not contention.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	db, err := OpenSQLite(ctx, path, "inbox", testInboxSchema)
	if db != nil {
		_ = db.Close()
	}
	if err == nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, ErrIncompatible) {
		t.Fatalf("second opener returned %v while the first held the lock (context: %v)", err, ctx.Err())
	}
	if after := sqliteSnapshot(t, path); !reflect.DeepEqual(after, before) {
		t.Fatal("contender published before the first initializer stopped")
	}

	close(resume)
	err = <-first
	if cancelWhilePaused {
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled initializer returned %v", err)
		}
		second := openTestSQLite(t, path, "inbox", testInboxSchema)
		execTestSQL(t, second, `INSERT INTO inbox_messages VALUES ('retry initializer')`)
		assertPayload(t, second, `SELECT payload FROM inbox_messages`, "retry initializer")
	} else {
		if err != nil {
			t.Fatal(err)
		}
		second := openTestSQLite(t, path, "inbox", testInboxSchema)
		assertPayload(t, second, `SELECT payload FROM inbox_messages`, "first initializer")
	}
}

func TestSQLitePreflightRechecksLockAfterPublish(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	f, err := namespaceFormat("inbox")
	if err != nil {
		t.Fatal(err)
	}
	err = preflightBeforeSQLiteLock(path+sqliteInitSuffix, func() error {
		// A preflight has seen no lock and no baseline. Publish another
		// opener's complete database before the first checks the journals.
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected an absent baseline: %v", err)
		}
		first := openTestSQLite(t, path, "inbox", testInboxSchema)
		execTestSQL(t, first, `INSERT INTO inbox_messages VALUES ('published')`)
		err := f.preflightSQLiteJournals(path)
		if !errors.Is(err, ErrIncompatible) {
			t.Fatalf("stale unlocked journal check returned %v", err)
		}
		return err
	})
	if err != nil {
		t.Fatalf("stale preflight prevented locked inspection: %v", err)
	}
	second := openTestSQLite(t, path, "inbox", testInboxSchema)
	assertPayload(t, second, `SELECT payload FROM inbox_messages`, "published")
}

func TestSQLiteInterruptedInitializer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	before := sqliteSnapshot(t, path)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, exe, "-test.run=^TestSQLiteInitializerProcess$")
	child.Env = append(os.Environ(), "AGENT_BOARD_SQLITE_INIT_CHILD="+path)
	child.Stderr = os.Stderr
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close() }()
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	if ready, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || ready != "paused\n" {
		t.Fatalf("initializer did not pause after its DDL: %q: %v", ready, err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil {
		t.Fatal("initializer unexpectedly exited without interruption")
	}
	if after := sqliteSnapshot(t, path); !reflect.DeepEqual(after, before) {
		t.Fatal("interrupted initializer left core schema or a journal at the target")
	}
	db := openTestSQLite(t, path, "inbox", testInboxSchema)
	execTestSQL(t, db, `INSERT INTO inbox_messages VALUES ('recovered')`)
	assertPayload(t, db, `SELECT payload FROM inbox_messages`, "recovered")
}

func TestSQLiteInitializerProcess(t *testing.T) {
	path := os.Getenv("AGENT_BOARD_SQLITE_INIT_CHILD")
	if path == "" {
		t.Skip("subprocess fixture")
	}
	db, err := openSQLite(t.Context(), path, "inbox", nil, func(tx *sql.Tx) error {
		// Force dirty pages out of SQLite's cache before killing the process.
		if _, err := tx.ExecContext(t.Context(), `PRAGMA cache_size=1; `+testInboxSchema+
			`; INSERT INTO inbox_messages VALUES (hex(randomblob(65536)))`); err != nil {
			return err
		}
		var stage string
		if err := tx.QueryRowContext(t.Context(), `SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&stage); err != nil {
			return err
		}
		journal, err := os.Stat(stage + "-journal")
		if err != nil {
			return err
		}
		if journal.Size() == 0 {
			return errors.New("staged SQLite transaction did not write a rollback journal")
		}
		if _, err := fmt.Fprintln(os.Stdout, "paused"); err != nil {
			return err
		}
		_, err = io.Copy(io.Discard, os.Stdin)
		return err
	})
	if db != nil {
		_ = db.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteRefusalPreservesFiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		role  string
		table string
		wal   bool
		hot   bool
		alias bool
	}{
		{name: "role-prefix", role: "execution", table: "execution_runs"},
		{name: "workspace-legacy", role: "workspace", table: "workspaces", wal: true},
		{name: "legacy-only-in-wal", role: "inbox", table: "inbox_messages", wal: true, hot: true},
		{name: "aliased-legacy-only-in-wal", role: "inbox", table: "inbox_messages", wal: true, hot: true, alias: true},
		{name: "unrelated-schema", role: "inbox", table: "unrelated"},
		{name: "wrong-version", role: "gateway", table: "gateway_schema_namespace_v2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.db")
			db := sqliteFixture(t, path)
			enableWAL := func() {
				if err := sqliteJournalMode(t.Context(), db, "wal"); err != nil {
					t.Fatal(err)
				}
			}
			if tc.hot {
				enableWAL()
			}
			execTestSQL(t, db, `CREATE TABLE `+tc.table+` (payload TEXT NOT NULL)`)
			if tc.wal && !tc.hot {
				enableWAL()
			}
			execTestSQL(t, db, `INSERT INTO `+tc.table+` VALUES ('preserve me')`)
			target := path
			if tc.alias {
				target = filepath.Join(filepath.Dir(path), "alias.db")
				if err := os.Symlink(path, target); err != nil {
					t.Skipf("cannot create a file symlink on this filesystem: %v", err)
				}
			}
			before := sqliteSnapshot(t, path)
			if tc.wal && (len(before["-wal"]) == 0 || len(before["-shm"]) == 0) {
				t.Fatal("fixture did not create WAL and SHM sidecars")
			}
			opened, err := OpenSQLite(t.Context(), target, tc.role, `CREATE TABLE unexpected (payload TEXT NOT NULL)`)
			if opened != nil {
				_ = opened.Close()
			}
			if !errors.Is(err, ErrIncompatible) {
				t.Fatalf("legacy open got %v, want ErrIncompatible", err)
			}
			if after := sqliteSnapshot(t, path); !reflect.DeepEqual(after, before) {
				t.Fatal("refused open changed the database or a sidecar")
			}
			for _, name := range []string{path, target} {
				if _, err := os.Stat(name + sqliteInitSuffix); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("refused open left an initialization lock at %q: %v", name, err)
				}
			}
		})
	}
}

func openTestSQLite(t *testing.T, path, role, schema string) *sql.DB {
	t.Helper()
	db, err := OpenSQLite(t.Context(), path, role, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func sqliteFixture(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func sqliteSnapshot(t *testing.T, path string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		data, err := os.ReadFile(path + suffix)
		if err == nil {
			files[suffix] = data
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	return files
}

func execTestSQL(t *testing.T, conn Conn, query string) {
	t.Helper()
	if _, err := conn.ExecContext(t.Context(), query); err != nil {
		t.Fatal(err)
	}
}

func assertPayload(t *testing.T, conn Conn, query, want string) {
	t.Helper()
	var got string
	if err := conn.QueryRowContext(t.Context(), query).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("payload = %q, want %q", got, want)
	}
}
