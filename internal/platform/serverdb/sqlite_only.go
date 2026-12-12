//go:build sqlite_only

package serverdb

import (
	"context"
	"database/sql"
)

const serverDriversIncluded = false

// Connector cannot be prepared by a build without server database drivers.
type Connector struct{}

func (Connector) Driver() string { return "" }

func ValidateDSN(driver, _ string) error { return CheckDriver(driver) }

func Open(_ context.Context, driver, _ string) (*sql.DB, error) {
	return nil, CheckDriver(driver)
}

func (Connector) Open(context.Context) (*sql.DB, error) { return nil, ErrNotInBuild }

func (*Prepared) Connector() (Connector, error) { return Connector{}, ErrNotInBuild }

func IsMySQLDuplicate(error) bool { return false }

func IsUniqueViolation(error) bool { return false }

func IsForeignKeyViolation(error) bool { return false }
