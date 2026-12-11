package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/go-sql-driver/mysql"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/execution/storage/internal/sqlitegen"
)

type sqlExecutor = sqlitegen.DBTX

type queries struct {
	conn   sqlExecutor
	driver string // empty for SQLite
}

func (q queries) serverClock(ctx context.Context) (int64, error) {
	if q.driver == "mysql" {
		return mysqlgen.New(q.conn).ServerClock(ctx)
	}
	return postgresgen.New(q.conn).ServerClock(ctx)
}

func (q queries) exec(ctx context.Context, statement engineStatement, args ...any) (sql.Result, error) {
	return q.conn.ExecContext(ctx, q.statement(statement), args...)
}

func (q queries) one(ctx context.Context, statement engineStatement, args ...any) *sql.Row {
	return q.conn.QueryRowContext(ctx, q.statement(statement), args...)
}

func (q queries) many(ctx context.Context, statement engineStatement, args ...any) (*sql.Rows, error) {
	return q.conn.QueryContext(ctx, q.statement(statement), args...)
}

// Server identity and wait values are binary: no collation, padding or NUL semantics.
func (q queries) value(s string) any {
	if q.driver == "" {
		return s
	}
	return []byte(s)
}

// Private replay and correlation keys need fixed-width server indexes, but have no domain readback.
func (q queries) key(s string) any {
	if q.driver == "" {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	return sum[:]
}

func (q queries) insertUnique(ctx context.Context, statement engineStatement, args ...any) (bool, error) {
	res, err := q.exec(ctx, statement, args...)
	if err != nil {
		var duplicate *mysql.MySQLError
		if q.driver == "mysql" && errors.As(err, &duplicate) && duplicate.Number == 1062 {
			return false, nil
		}
		return false, err
	}
	n, err := res.RowsAffected()
	return n != 0, err
}
