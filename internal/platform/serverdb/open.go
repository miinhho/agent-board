//go:build !sqlite_only

package serverdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

// ValidateDSN checks driver configuration without opening a database pool.
func ValidateDSN(driver, dsn string) error {
	if err := CheckDriver(driver); err != nil {
		return err
	}
	if dsn == "" {
		return errors.New("server database requires a DSN")
	}
	var err error
	switch driver {
	case "postgres":
		_, err = pgx.ParseConfig(dsn)
	case "mysql":
		_, err = mysql.ParseDSN(dsn)
	}
	if err != nil {
		return errors.New("invalid server database configuration")
	}
	return nil
}

// Open returns a reachable pool owned by the caller. PostgreSQL databases must
// use UTF8. Driver errors can include DSN values, so do not surface them in
// startup errors or logs.
func Open(ctx context.Context, driver, dsn string) (*sql.DB, error) {
	if err := CheckDriver(driver); err != nil {
		return nil, err
	}
	if dsn == "" {
		return nil, errors.New("server database requires a DSN")
	}
	var db *sql.DB
	var err error
	if driver == "postgres" {
		db, err = openPostgres(dsn)
	} else {
		db, err = sql.Open(driver, dsn)
	}
	if err != nil {
		return nil, errors.New("invalid server database configuration")
	}
	return readyPool(ctx, db, driver == "postgres", "cannot connect to server database; check DSN, credentials and connectivity")
}

func readyPool(ctx context.Context, db *sql.DB, postgres bool, connectionError string) (*sql.DB, error) {
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(3 * time.Minute)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var encoding string
	var err error
	if postgres {
		err = db.QueryRowContext(ctx, "SHOW server_encoding").Scan(&encoding)
	} else {
		err = db.PingContext(ctx)
	}
	if err != nil {
		_ = db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New(connectionError)
	}
	if postgres && encoding != "UTF8" {
		_ = db.Close()
		return nil, fmt.Errorf("PostgreSQL database encoding is %s; configure a database with UTF8 encoding", encoding)
	}
	return db, nil
}

func openPostgres(dsn string) (*sql.DB, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	// pgx sends Go text as UTF-8. Set the encoding before each physical
	// connection can carry application queries, even if its defaults differ.
	config.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		if conn.ParameterStatus("client_encoding") == "UTF8" {
			return nil
		}
		return conn.Exec(ctx, "SET client_encoding = 'UTF8'").Close()
	}
	return stdlib.OpenDB(*config), nil
}

func IsMySQLDuplicate(err error) bool {
	var my *mysql.MySQLError
	return errors.As(err, &my) && my.Number == 1062
}

func IsUniqueViolation(err error) bool {
	var pg *pgconn.PgError
	return IsMySQLDuplicate(err) || errors.As(err, &pg) && pg.Code == "23505"
}

func IsForeignKeyViolation(err error) bool {
	var my *mysql.MySQLError
	var pg *pgconn.PgError
	return errors.As(err, &my) && my.Number == 1452 || errors.As(err, &pg) && pg.Code == "23503"
}
