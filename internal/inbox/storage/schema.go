package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

//go:embed sql/sqlite/schema.sql
var sqliteSchema string

//go:embed sql/mysql/schema.sql
var mysqlSchema string

//go:embed sql/postgres/schema.sql
var postgresSchema string

const postgresInitLock = `SELECT pg_advisory_xact_lock(1933787456, 1)`

func initializeServerSchema(ctx context.Context, driver string, db *sql.DB) error {
	schema, validate := mysqlSchema, validateMySQL
	if driver == "postgres" {
		schema, validate = postgresSchema, validatePostgres
	}
	var reopening bool
	return schemainit.InitInstalledServer(ctx, db, driver, "inbox", "inbox", postgresInitLock,
		func(conn schemainit.Conn, current bool) error {
			reopening = current
			if !current {
				return nil
			}
			if err := validate(ctx, conn); err != nil {
				return err
			}
			return ensureServerClaimIndexes(ctx, conn, driver)
		}, func(conn schemainit.Conn) error {
			if reopening {
				return nil
			}
			for statement := range strings.SplitSeq(schema, ";") {
				if statement = strings.TrimSpace(statement); statement != "" {
					if _, err := conn.ExecContext(ctx, statement); err != nil {
						return err
					}
				}
			}
			return ensureServerClaimIndexes(ctx, conn, driver)
		})
}

func ensureServerClaimIndexes(ctx context.Context, conn schemainit.Conn, driver string) error {
	const postgresCatalog = `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_indexes
		WHERE schemaname = pg_catalog.current_schema() AND tablename = 'inbox_deliveries' AND indexname = $1)`
	indexes := [...]struct {
		name, mysql, postgres string
	}{
		{
			name:     "inbox_claim_unleased",
			mysql:    `(subscription_id, state, expires_seconds, message_seq)`,
			postgres: `(subscription_id, message_seq) WHERE state = 'pending' AND expires_seconds IS NULL`,
		},
		{
			name:     "inbox_claim_expired",
			mysql:    `(subscription_id, state, expires_seconds, expires_nanos, message_seq)`,
			postgres: `(subscription_id, expires_seconds, expires_nanos, message_seq) WHERE state = 'pending' AND expires_seconds IS NOT NULL`,
		},
	}
	for _, index := range indexes {
		keys := index.mysql
		var exists bool
		if driver == "postgres" {
			keys = index.postgres
			if err := conn.QueryRowContext(ctx, postgresCatalog, index.name).Scan(&exists); err != nil {
				return err
			}
		} else {
			var err error
			exists, err = mysqlClaimIndexExists(ctx, conn, index.name, strings.Split(keys[1:len(keys)-1], ", "))
			if err != nil {
				return err
			}
		}
		if !exists {
			if _, err := conn.ExecContext(ctx, "CREATE INDEX "+index.name+" ON inbox_deliveries "+keys); err != nil {
				return err
			}
		}
	}
	return nil
}

func mysqlClaimIndexExists(ctx context.Context, conn schemainit.Conn, name string, keys []string) (bool, error) {
	const catalog = `SELECT COALESCE(COLUMN_NAME, ''), COALESCE(
		IS_VISIBLE = 'YES' AND INDEX_TYPE = 'BTREE' AND COLLATION = 'A' AND NON_UNIQUE = 1 AND SUB_PART IS NULL, FALSE)
		FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = 'inbox_deliveries'
		AND index_name = ? ORDER BY SEQ_IN_INDEX`
	rows, err := conn.QueryContext(ctx, catalog, name)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var count int
	for rows.Next() {
		var column string
		var usable bool
		if err := rows.Scan(&column, &usable); err != nil {
			return false, err
		}
		if !usable || count >= len(keys) || column != keys[count] {
			return false, incompatibleMySQLClaimIndex(name)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if count != 0 && count != len(keys) {
		return false, incompatibleMySQLClaimIndex(name)
	}
	return count != 0, nil
}

func incompatibleMySQLClaimIndex(name string) error {
	return fmt.Errorf("inbox MySQL index %s does not match the current schema: %w", name, schemainit.ErrIncompatible)
}

func validateSQLite(ctx context.Context, conn schemainit.Conn) error {
	const fields = `SELECT m.sequence, m.namespace, m.message_id, m.topic, m.publisher_id, m.publisher_kind, m.payload,
		s.id, s.namespace, s.name, s.topic, s.workload_id,
		d.id, d.subscription, d.message, d.state, d.token, d.expires_seconds, d.expires_nanos, d.reason, p.message, p.traceparent
		FROM inbox_messages m CROSS JOIN inbox_subscriptions s CROSS JOIN inbox_deliveries d CROSS JOIN inbox_publisher_traces p
		WHERE FALSE`
	if err := validateColumns(ctx, conn, fields); err != nil {
		return err
	}
	const index = `SELECT COUNT(*) FROM pragma_index_info('inbox_publication_deliveries')
		WHERE (seqno = 0 AND name = 'message') OR (seqno = 1 AND name = 'id')`
	return requireSchemaCount(ctx, conn, index, 2, "publication delivery index")
}

const serverFields = `SELECT n.id, n.namespace_key, n.namespace_id,
	m.seq, m.namespace, m.message_key, m.message_id, m.topic, m.publisher_id, m.publisher_kind, m.payload, m.traceparent,
	s.id, s.namespace, s.name_key, s.name, s.topic_key, s.topic, s.workload_id,
	d.id, d.subscription_id, d.message_seq, d.state, d.token, d.expires_seconds, d.expires_nanos, d.reason
	FROM inbox_namespaces n CROSS JOIN inbox_messages m CROSS JOIN inbox_subscriptions s CROSS JOIN inbox_deliveries d
	WHERE FALSE`

func validateMySQL(ctx context.Context, conn schemainit.Conn) error {
	if err := validateColumns(ctx, conn, serverFields); err != nil {
		return err
	}
	const engines = `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()
		AND table_name IN ('inbox_namespaces', 'inbox_messages', 'inbox_subscriptions', 'inbox_deliveries') AND engine = 'InnoDB'`
	return requireSchemaCount(ctx, conn, engines, 4, "InnoDB tables")
}

func validatePostgres(ctx context.Context, conn schemainit.Conn) error {
	if err := validateColumns(ctx, conn, serverFields); err != nil {
		return err
	}
	const index = `SELECT COUNT(*) FROM pg_catalog.pg_indexes WHERE schemaname = pg_catalog.current_schema()
		AND tablename = 'inbox_deliveries' AND indexname = 'inbox_publication_deliveries'
		AND indexdef LIKE '% USING btree (message_seq, id)'`
	return requireSchemaCount(ctx, conn, index, 1, "publication delivery index")
}

func validateColumns(ctx context.Context, conn schemainit.Conn, query string) error {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("inbox tables or columns unavailable: %w: %w", err, schemainit.ErrIncompatible)
	}
	return rows.Close()
}

func requireSchemaCount(ctx context.Context, conn schemainit.Conn, query string, want int, description string) error {
	var count int
	if err := conn.QueryRowContext(ctx, query).Scan(&count); err != nil {
		return err
	}
	if count != want {
		return fmt.Errorf("inbox %s does not match the current schema: %w", description, schemainit.ErrIncompatible)
	}
	return nil
}
