package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

// TransferSQLite copies a checkpointed, enrolled SQLite authority into a fresh
// dedicated server database. The source is inspected without a writable pool.
// Operators must retire the SQLite authority before serving the destination;
// issuing the same credentials against two writable authorities is unsafe.
func TransferSQLite(ctx context.Context, sourcePath, pin string, connector serverdb.Connector) error {
	return transferSQLite(ctx, sourcePath, pin, connector.Driver(), connector.Open)
}

func transferSQLite(ctx context.Context, sourcePath, pin, engine string, open func(context.Context) (*sql.DB, error)) error {
	q, schema, err := serverDialect(engine)
	if err != nil || pin == "" {
		return access.ErrInvalidArgument
	}
	guard, err := sqlitestate.Hold(sourcePath)
	if err != nil {
		return err
	}
	defer func() { _ = guard.Close() }()
	return schemainit.InspectColdSQLite(ctx, sourcePath, "access", func(ctx context.Context, src schemainit.Conn) error {
		if err := validateSQLite(ctx, src, pin); err != nil {
			return err
		}
		if err := validateTransferSource(ctx, src); err != nil {
			return err
		}
		db, err := open(ctx)
		if err != nil {
			return err
		}
		b, err := openServer(ctx, db, engine, schema, q, pin, true, func(dst queryConn) error {
			return copyAuthority(ctx, sqlitegen.New(src), records{db: dst, q: q}, pin)
		})
		if err != nil {
			return err
		}
		return b.Close()
	})
}

func validateTransferSource(ctx context.Context, src queryConn) error {
	var integrity string
	if err := src.QueryRowContext(ctx, `PRAGMA main.quick_check(1)`).Scan(&integrity); err != nil {
		return err
	}
	if integrity != "ok" {
		return schemainit.ErrIncompatible
	}
	rows, err := src.QueryContext(ctx, `PRAGMA main.foreign_key_check`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return schemainit.ErrIncompatible
	}
	if err := rows.Err(); err != nil {
		return err
	}
	r := records{db: src, q: &sqliteQueries}
	if err := access.CheckEnrollment(ctx, r); err != nil {
		return err
	}
	usable, err := r.HasUsableAdmin(ctx)
	if err != nil {
		return err
	}
	if !usable {
		return access.ErrLastAdmin
	}
	return nil
}

func copyAuthority(ctx context.Context, src *sqlitegen.Queries, dst records, pin string) error {
	if err := copyRows(ctx, src.TransferPrincipals, func(p sqlitegen.AccessPrincipal) error {
		return dst.q.InsertPrincipal(ctx, dst.db, sqlitegen.InsertPrincipalParams(p))
	}); err != nil {
		return fmt.Errorf("transfer Access principals: %w", err)
	}
	if err := copyRows(ctx, src.TransferNamespaces, func(n string) error { return dst.InsertNamespace(ctx, n) }); err != nil {
		return fmt.Errorf("transfer Access namespaces: %w", err)
	}
	if err := copyRows(ctx, src.TransferAssignments, func(a sqlitegen.AccessAssignment) error {
		return dst.q.InsertAssignment(ctx, dst.db, sqlitegen.InsertAssignmentParams(a))
	}); err != nil {
		return fmt.Errorf("transfer Access assignments: %w", err)
	}
	credentials, err := src.TransferCredentials(ctx)
	if err != nil {
		return fmt.Errorf("read Access credential verifiers: %w", err)
	}
	defer func() {
		for _, c := range credentials {
			clear(c.Digest)
		}
	}()
	for _, c := range credentials {
		if err := dst.q.InsertCredential(ctx, dst.db, sqlitegen.InsertCredentialParams(c)); err != nil {
			return fmt.Errorf("transfer Access credential verifiers: %w", err)
		}
	}
	if err := copyRows(ctx, src.TransferAudit, func(a sqlitegen.AccessAudit) error {
		if _, err := auditRecord(a, nil); err != nil {
			return err
		}
		return dst.q.InsertAudit(ctx, dst.db, sqlitegen.InsertAuditParams(a))
	}); err != nil {
		return fmt.Errorf("transfer Access audit and replay receipts: %w", err)
	}
	request, err := src.BootstrapRequest(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return access.ErrBootstrapRequired
	}
	if err != nil {
		return err
	}
	if err = dst.RecordBootstrap(ctx, request); err != nil {
		return err
	}
	if err := access.CheckEnrollment(ctx, dst); err != nil {
		return err
	}
	return dst.q.InsertAuthority(ctx, dst.db, pin)
}

func copyRows[T any](ctx context.Context, read func(context.Context) ([]T, error), insert func(T) error) error {
	rows, err := read(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := insert(row); err != nil {
			return err
		}
	}
	return nil
}
