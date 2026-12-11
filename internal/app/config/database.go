package config

import (
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

// Database is a validated role target. Server credentials are prepared offline.
type Database struct {
	SQLite string
	Server *serverdb.Connector
}

func (d Database) Selected() bool { return d.SQLite != "" || d.Server != nil }

// Format prevents address strings containing credentials from escaping in diagnostics.
func (Database) Format(out fmt.State, _ rune) {
	_, _ = out.Write([]byte("[redacted database target]"))
}
