package execution

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
)

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type queries struct {
	conn   sqlExecutor
	driver string // empty for SQLite
}

// Only component-owned statements and allowlisted identifiers reach bind.
var serverStatements sync.Map

func (q queries) bind(statement string) string {
	if q.driver == "" {
		return statement
	}
	key := struct{ driver, sql string }{q.driver, statement}
	if bound, ok := serverStatements.Load(key); ok {
		return bound.(string)
	}
	var bound string
	if q.driver == "mysql" {
		bound = strings.ReplaceAll(statement, "\"", "`")
	} else {
		var b strings.Builder
		b.Grow(len(statement))
		i := 0
		for part := range strings.SplitSeq(statement, "?") {
			if i > 0 {
				b.WriteByte('$')
				b.WriteString(strconv.Itoa(i))
			}
			b.WriteString(part)
			i++
		}
		bound = b.String()
	}
	serverStatements.Store(key, bound)
	return bound
}
func (q queries) ExecContext(ctx context.Context, stmt string, args ...any) (sql.Result, error) {
	return q.conn.ExecContext(ctx, q.bind(stmt), args...)
}
func (q queries) QueryRowContext(ctx context.Context, stmt string, args ...any) *sql.Row {
	return q.conn.QueryRowContext(ctx, q.bind(stmt), args...)
}
func (q queries) QueryContext(ctx context.Context, stmt string, args ...any) (*sql.Rows, error) {
	return q.conn.QueryContext(ctx, q.bind(stmt), args...)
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

// SQLite's immediate transaction already reserves the writer. Server mutations lock
// only the relevant aggregate; background batches leave busy aggregates to their owners.
func (q queries) lock(alias string, skip bool) string {
	if q.driver == "" {
		return ""
	}
	clause := " FOR UPDATE"
	if alias != "" {
		clause += " OF " + alias
	}
	if skip {
		clause += " SKIP LOCKED"
	}
	return clause
}

func (q queries) insertUnique(ctx context.Context, stmt string, args ...any) (bool, error) {
	if q.driver != "mysql" {
		stmt += " ON CONFLICT DO NOTHING"
	}
	res, err := q.ExecContext(ctx, stmt, args...)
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
