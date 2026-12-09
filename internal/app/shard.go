package app

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

type shardGuard struct {
	mode, id, database, lock string
}

func resolveShard(cfg Config, settings resolvedSettings) (shardGuard, error) {
	if len(settings.roles) != 1 || (cfg.ShardMode != "new" && cfg.ShardMode != "resume") || strings.TrimSpace(cfg.ShardID) == "" || strings.ContainsAny(cfg.ShardID, "\x00\n\r") {
		return shardGuard{}, errors.New("shard guard requires one role, new or resume, and a shard ID")
	}
	role := settings.roles[0]
	target := settings.storage[role]
	if target.driver != "sqlite" {
		return shardGuard{}, errors.New("SQLite shard guard cannot start a server-backed role; use agent-board directly")
	}
	if target.address != settings.database(string(role)) {
		return shardGuard{}, errors.New("shard database does not match the selected role")
	}
	guard := shardGuard{mode: cfg.ShardMode, id: cfg.ShardID, database: target.address,
		lock: filepath.Join(filepath.Dir(target.address), "."+string(role)+".writer.lock")}
	return guard, guard.check()
}

func (g shardGuard) check() error {
	marker, err := os.ReadFile(filepath.Join(filepath.Dir(g.database), ".agent-board-shard"))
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
