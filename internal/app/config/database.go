package config

import (
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

// Database is a validated role target. Explicit server credentials are prepared
// without connecting. Configured DSNs remain supported by the older CLI.
type Database struct {
	SQLite string
	Driver string
	DSN    string
	Server *serverdb.Connector
}

func (d Database) Selected() bool { return d.SQLite != "" || d.Driver != "" || d.Server != nil }

// Format prevents address strings containing credentials from escaping in diagnostics.
func (Database) Format(out fmt.State, _ rune) {
	_, _ = out.Write([]byte("[redacted database target]"))
}

func ConfiguredDatabase(driver, dsn, sqlite string) (Database, error) {
	switch driver {
	case "mysql", "postgres":
		if err := serverdb.ValidateDSN(driver, dsn); err != nil {
			return Database{}, err
		}
		return Database{Driver: driver, DSN: dsn}, nil
	case "sqlite":
		if dsn != "" {
			return Database{}, errors.New("SQLite uses data_dir, not a DSN")
		}
		if sqlite == "" {
			return Database{}, errors.New("requires data_dir for SQLite")
		}
		return Database{SQLite: sqlite}, nil
	default:
		return Database{}, errors.New("driver must be sqlite, mysql or postgres")
	}
}
