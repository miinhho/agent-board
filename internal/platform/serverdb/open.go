// Package serverdb opens the connection pools used by server-backed stores.
package serverdb

import (
	"context"
	"database/sql"
	"errors"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// Open returns a reachable pool owned by the caller. Driver errors can include
// DSN values, so do not surface them in startup errors or logs.
func Open(ctx context.Context, driver, dsn string) (*sql.DB, error) {
	switch driver {
	case "postgres":
		driver = "pgx"
	case "mysql":
	default:
		return nil, errors.New("unsupported server database driver: expected mysql or postgres")
	}
	if dsn == "" {
		return nil, errors.New("server database requires a DSN")
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, errors.New("invalid server database configuration")
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(3 * time.Minute)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("cannot connect to server database; check DSN, credentials and connectivity")
	}
	return db, nil
}
