package app

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/miinhho/agent-board/internal/app/config"
)

type shardGuard struct {
	mode, id, database, lock string
}

func resolveShard(cfg ShardConfig, settings config.Settings) (shardGuard, error) {
	if len(settings.Roles) != 1 || (cfg.Mode != "new" && cfg.Mode != "resume") || strings.TrimSpace(cfg.ID) == "" || strings.ContainsAny(cfg.ID, "\x00\n\r") {
		return shardGuard{}, errors.New("shard guard requires one role, new or resume, and a shard ID")
	}
	role := settings.Roles[0]
	target := settings.Databases[role]
	if target.SQLite == "" {
		return shardGuard{}, errors.New("SQLite shard guard cannot start a server-backed role; use agent-board directly")
	}
	if target.SQLite != filepath.Join(settings.DataDir, string(role)+".sqlite") {
		return shardGuard{}, errors.New("shard database does not match the selected role")
	}
	guard := shardGuard{mode: cfg.Mode, id: cfg.ID, database: target.SQLite,
		lock: filepath.Join(filepath.Dir(target.SQLite), "."+string(role)+".writer.lock")}
	return guard, guard.check()
}

func (g shardGuard) check() error {
	markerPath := filepath.Join(filepath.Dir(g.database), ".agent-board-shard")
	info, err := os.Lstat(markerPath)
	if err != nil || !info.Mode().IsRegular() || info.Size() > int64(len(g.id))+2 {
		return errors.New("expected shard marker must be a regular file containing the shard ID")
	}
	marker, err := os.ReadFile(markerPath)
	if err != nil || strings.TrimRight(string(marker), "\r\n") != g.id {
		return errors.New("expected shard marker is missing or wrong")
	}
	file, err := os.Lstat(g.database)
	if g.mode == "new" {
		if !os.IsNotExist(err) {
			return errors.New("shard database already exists or is inaccessible; use resume for an existing shard")
		}
	} else if err != nil || !file.Mode().IsRegular() || file.Size() == 0 {
		return errors.New("expected shard database is missing, empty or not a regular file")
	}
	return nil
}

func (g shardGuard) lockWriter() (*os.File, error) {
	lock, err := lockShard(g.lock)
	if err != nil {
		return nil, err
	}
	if err := g.check(); err != nil {
		_ = lock.Close()
		return nil, err
	}
	return lock, nil
}
