// Package schemainit installs the initial namespace schema for a database role.
package schemainit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// ErrIncompatible indicates that the target cannot be initialized without a migration.
var ErrIncompatible = errors.New("incompatible schema; select a fresh database target")

// Conn is the transaction or pinned session holding the initialization lock.
type Conn interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	PrepareContext(context.Context, string) (*sql.Stmt, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type format struct {
	role               string
	prefix             string
	marker             string
	incompatiblePrefix string
}

func namespaceFormat(role string) (format, error) {
	switch role {
	case "inbox", "execution", "execution_installed", "workspace", "gateway", "access":
		prefix := role + "_schema_namespace_v"
		return format{role: role, prefix: prefix, marker: prefix + "1"}, nil
	default:
		return format{}, fmt.Errorf("unknown schema role %q", role)
	}
}

func (f format) inspect(ctx context.Context, conn Conn, catalog string) (bool, error) {
	return f.inspectLayout(ctx, conn, catalog, "")
}

func (f format) inspectLayout(ctx context.Context, conn Conn, catalog, ownedRole string) (bool, error) {
	rolePrefix := f.role + "_"
	oldMarker := rolePrefix + "schema"
	rows, err := conn.QueryContext(ctx, catalog)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var current, legacy bool
	for rows.Next() {
		var name string
		var table bool
		if err := rows.Scan(&name, &table); err != nil {
			return false, err
		}
		lower := strings.ToLower(name)
		if ownedRole != "" {
			// The original Workspaces table predates the namespaced names.
			owned := strings.HasPrefix(name, ownedRole+"_") || ownedRole == "workspace" && name == "workspaces" && table
			if !owned {
				return false, fmt.Errorf("unrelated table or view %q: %w", name, ErrIncompatible)
			}
			if ownedRole != f.role && (strings.HasPrefix(lower, ownedRole+"_schema_namespace_v") || lower == ownedRole+"_schema") {
				return false, fmt.Errorf("incompatible %s schema marker %q: %w", ownedRole, name, ErrIncompatible)
			}
			legacy = true // Without the selected marker, even role-prefixed objects are not ours.
		}
		switch {
		case name == f.marker && table:
			current = true
		case strings.HasPrefix(lower, f.prefix), lower == oldMarker,
			f.incompatiblePrefix != "" && strings.HasPrefix(lower, f.incompatiblePrefix):
			return false, fmt.Errorf("%s schema marker %q: %w", f.role, name, ErrIncompatible)
		case strings.HasPrefix(lower, rolePrefix), f.role == "workspace" && lower == "workspaces":
			legacy = true
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if !current && legacy {
		return false, fmt.Errorf("legacy %s tables without a namespace marker: %w", f.role, ErrIncompatible)
	}
	return current, nil
}

func (f format) createMarker(ctx context.Context, conn Conn) error {
	// The table name is the format marker. In MySQL this must be one DDL
	// statement, with no gap between creating the table and marking the format.
	_, err := conn.ExecContext(ctx, `CREATE TABLE `+f.marker+` (version INTEGER NOT NULL)`)
	return err
}
