package scripts_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const admission = `"credentials":[{"token":"0123456789abcdef0123456789abcdef","principal":{"kind":"workload","subject_id":"reader"}}],
"namespaces":{"demo":{"members":[{"kind":"workload","subject_id":"reader"}]}}`

func TestSQLiteShardGuard(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "agent-board")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../cmd/agent-board")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build agent-board: %v\n%s", err, out)
	}
	wrapper, err := filepath.Abs("start-shard.sh")
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	wrapped := func(mode, config, id string) *exec.Cmd {
		cmd := exec.Command("sh", wrapper, mode, "inbox", config, id, "127.0.0.1:0")
		cmd.Dir = cwd
		cmd.Env = append(cmd.Environ(), "AGENT_BOARD_BINARY="+bin, "OTEL_SDK_DISABLED=true")
		return cmd
	}
	for _, tc := range []struct {
		name, roles, reject string
	}{
		{"default", `"inbox":{}`, ""},
		{"explicit-sqlite", `"inbox":{"database":{"driver":"sqlite"}}`, ""},
		{"mixed", `"inbox":{},"gateway":{"database":{"driver":"mysql"}}`, ""},
		{"server", `"inbox":{"database":{"driver":"postgres","dsn":"postgres://unused@127.0.0.1:1/unused"}}`, "SQLite shard guard cannot start a server-backed role"},
		{"duplicate", `"inbox":{"database":{"driver":"mysql"}},"inbox":{}`, "invalid or ambiguous configuration JSON"},
		{"folded-json-keys", `"InBoX":{"Databaſe":{"Driver":"postgres","DSN":"postgres://unused@127.0.0.1:1/unused"}}`, "invalid or ambiguous configuration JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, db := shardFixture(t, "test", tc.roles)
			cmd := wrapped("new", cfg, "test")
			if tc.reject != "" {
				shardReject(t, cmd, tc.reject)
				assertShardFiles(t, filepath.Dir(db), ".agent-board-shard")
				return
			}
			startShard(t, cmd, nil)
			assertShardDatabase(t, db)
		})
	}

	t.Run("empty-shard-flags", func(t *testing.T) {
		cfg, db := shardFixture(t, "test", `"inbox":{}`)
		for _, mode := range []string{"", "new", "resume"} {
			shardReject(t, wrapped(mode, cfg, ""), "shard")
		}
		assertShardFiles(t, filepath.Dir(db), ".agent-board-shard")
	})

	t.Run("non-regular-marker", func(t *testing.T) {
		cfg, db := shardFixture(t, "test", `"inbox":{}`)
		marker := filepath.Join(filepath.Dir(db), ".agent-board-shard")
		if err := os.Remove(marker); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Mkfifo(marker, 0o600); err != nil {
			t.Fatal(err)
		}
		// With no FIFO writer, reading a marker instead of rejecting it would block.
		shardReject(t, wrapped("new", cfg, "test"), "shard marker")
		assertShardFiles(t, filepath.Dir(db), ".agent-board-shard")
	})

	t.Run("rotate-config-during-startup", func(t *testing.T) {
		oldCfg, oldDB := shardFixture(t, "old", `"inbox":{}`)
		newCfg, newDB := shardFixture(t, "new", `"inbox":{}`)
		payload, err := os.ReadFile(oldCfg)
		if err != nil {
			t.Fatal(err)
		}
		fifo := filepath.Join(filepath.Dir(oldCfg), "pending.json")
		if err := syscall.Mkfifo(fifo, 0o600); err != nil {
			t.Fatal(err)
		}
		links := t.TempDir()
		alias := filepath.Join(links, "active.json")
		if err := os.Symlink(fifo, alias); err != nil {
			t.Fatal(err)
		}
		direct := func(mode, cfg, id string, extra ...string) *exec.Cmd {
			cmd := exec.Command(bin, append([]string{"-role", "inbox", "-config", cfg, "-listen", "127.0.0.1:0", "-shard-mode", mode, "-shard-id", id}, extra...)...)
			cmd.Dir = links // The wrapper runs from a different working directory.
			cmd.Env = append(cmd.Environ(), "OTEL_SDK_DISABLED=true")
			return cmd
		}
		shardReject(t, direct("resume", oldCfg, "old"), "expected shard database is missing")
		if out, err := runShardCommand(t, direct("new", oldCfg, "old", "-check-config")); err != nil {
			t.Fatalf("new shard config check: %v\n%s", err, out)
		}
		assertShardFiles(t, filepath.Dir(oldDB), ".agent-board-shard")

		pending := filepath.Join(links, "pending.json")
		if err := os.Symlink(newCfg, pending); err != nil {
			t.Fatal(err)
		}
		stop := startShard(t, wrapped("new", alias, "old"), func(ctx context.Context) {
			// The writer can open only after the binary opens the original config.
			// Keep it open until after rotation so the config read cannot reach EOF.
			fd := openConfigWriter(t, ctx, fifo)
			defer func() {
				if err := syscall.Close(fd); err != nil {
					t.Errorf("close config FIFO: %v", err)
				}
			}()
			n, err := syscall.Write(fd, payload)
			if err != nil || n != len(payload) {
				t.Fatalf("write config to FIFO: wrote %d of %d bytes: %v", n, len(payload), err)
			}
			if err := os.Rename(pending, alias); err != nil {
				t.Fatalf("rotate config before EOF: %v", err)
			}
		})
		assertShardDatabase(t, oldDB)
		assertShardFiles(t, filepath.Dir(newDB), ".agent-board-shard")
		shardReject(t, direct("new", alias, "old", "-check-config"), "shard marker")
		startShard(t, wrapped("new", alias, "new"), nil)
		assertShardDatabase(t, newDB)
		oldUnopened := watchShardOpens(t, oldDB)
		newUnopened := watchShardOpens(t, newDB)
		shardReject(t, direct("new", oldCfg, "old"), "shard database already exists")
		shardReject(t, direct("resume", oldCfg, "old"), "shard already has a writer")
		shardReject(t, direct("resume", alias, "new"), "shard already has a writer")
		oldUnopened()
		newUnopened()
		if out, err := runShardCommand(t, direct("resume", oldCfg, "old", "-check-config")); err != nil {
			t.Fatalf("config check took the writer lock: %v\n%s", err, out)
		}
		oldUnopened()
		stop()
		startShard(t, direct("resume", oldCfg, "old"), nil)
	})

	t.Run("check-is-offline", func(t *testing.T) {
		grpcListen, httpListen, remote := loopbackListener(t), loopbackListener(t), loopbackListener(t)
		address, peer := grpcListen.Addr().String(), remote.Addr().String()
		dir := t.TempDir()
		cfg := filepath.Join(dir, "service.json")
		writeShardFile(t, cfg, fmt.Sprintf(`{%s,"data_dir":".",
		"gateway":{"http_listen":%q,"database":{"driver":"postgres","dsn":%q}},
		"workspace":{"url":%q,"default_image":"sandbox:test","allow_loopback_http":true},
		"execution":{"inbox_address":%q}}`, admission, httpListen.Addr().String(),
			"postgres://unused@"+peer+"/unused?sslmode=disable", "http://"+peer, peer))
		db := filepath.Join(dir, "execution.sqlite")
		writeShardFile(t, db, "not a database")
		unopened := watchShardOpens(t, db)

		cmd := exec.Command(bin, "-check-config", "-config", cfg, "-role", "gateway,workspace,execution", "-listen", address)
		cmd.Dir = cwd
		cmd.Env = append(cmd.Environ(), "OTEL_SDK_DISABLED=true", "NO_PROXY=*", "no_proxy=*")
		if out, err := runShardCommand(t, cmd); err != nil {
			t.Fatalf("config check required resources: %v\n%s", err, out)
		}
		unopened()
		assertShardFiles(t, dir, "execution.sqlite", "service.json")
		if err := remote.SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		conn, err := remote.Accept()
		if err == nil {
			_ = conn.Close()
			t.Fatal("config check connected to a configured endpoint")
		}
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

func shardFixture(t *testing.T, id, roles string) (config, database string) {
	t.Helper()
	dir := t.TempDir()
	data := filepath.Join(dir, "data-"+id)
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	writeShardFile(t, filepath.Join(data, ".agent-board-shard"), id+"\n")
	config = filepath.Join(dir, "service.json")
	writeShardFile(t, config, fmt.Sprintf(`{"data_dir":%q,%s,%s}`, filepath.Base(data), admission, roles))
	return config, filepath.Join(data, "inbox.sqlite")
}

func writeShardFile(t *testing.T, path, value string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertShardDatabase(t *testing.T, path string) {
	t.Helper()
	if info, err := os.Stat(path); err != nil || info.Size() == 0 {
		t.Fatalf("expected initialized database at %s: %v", path, err)
	}
}

func assertShardFiles(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if !slices.Equal(names, want) {
		t.Fatalf("files in %s: got %v, want %v", dir, names, want)
	}
}

func loopbackListener(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func openConfigWriter(t *testing.T, ctx context.Context, path string) int {
	t.Helper()
	retry := time.NewTicker(10 * time.Millisecond)
	defer retry.Stop()
	for {
		fd, err := syscall.Open(path, syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
		if err == nil {
			return fd
		}
		if !errors.Is(err, syscall.ENXIO) {
			t.Fatalf("open config FIFO: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("agent-board did not open the config FIFO: %v", ctx.Err())
		case <-retry.C:
		}
	}
}

func watchShardOpens(t *testing.T, path string) func() {
	t.Helper()
	watch, err := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(watch) })
	if _, err := syscall.InotifyAddWatch(watch, path, syscall.IN_OPEN); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		var event [256]byte
		if n, err := syscall.Read(watch, event[:]); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("unexpected database open for %s: read %d bytes, err %v", path, n, err)
		}
	}
}

func runShardCommand(t *testing.T, cmd *exec.Cmd) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bounded := exec.CommandContext(ctx, cmd.Path, cmd.Args[1:]...)
	bounded.Dir, bounded.Env = cmd.Dir, cmd.Env
	return bounded.CombinedOutput()
}

func shardReject(t *testing.T, cmd *exec.Cmd, reason string) {
	t.Helper()
	out, err := runShardCommand(t, cmd)
	var status *exec.ExitError
	if !errors.As(err, &status) || status.ExitCode() != 2 || !strings.Contains(string(out), reason) {
		t.Fatalf("wanted rejection %q: %v\n%s", reason, err, out)
	}
}

type shardLog struct {
	buffer bytes.Buffer
	ready  chan struct{}
}

func (l *shardLog) Write(p []byte) (int, error) {
	n, err := l.buffer.Write(p)
	if l.ready != nil && bytes.Contains(l.buffer.Bytes(), []byte("gRPC listening")) {
		close(l.ready)
		l.ready = nil
	}
	return n, err
}

func startShard(t *testing.T, cmd *exec.Cmd, duringStartup func(context.Context)) func() {
	t.Helper()
	ready := make(chan struct{})
	log := &shardLog{ready: ready}
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var exit error
	go func() {
		exit = cmd.Wait()
		close(done)
	}()
	// Model losing the writer without waiting for its application shutdown.
	stop := sync.OnceFunc(func() {
		select {
		case <-done:
			return
		default:
		}
		_ = cmd.Process.Kill()
		<-done
	})
	t.Cleanup(stop)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if duringStartup != nil {
		duringStartup(ctx)
	}
	select {
	case <-ready:
		return stop
	case <-done:
		t.Fatalf("agent-board exited before listening: %v\n%s", exit, log.buffer.String())
	case <-ctx.Done():
		stop()
		t.Fatalf("agent-board did not become ready\n%s", log.buffer.String())
	}
	return nil
}
