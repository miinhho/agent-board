// Package serverdb opens the connection pools used by server-backed stores.
package serverdb

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"strings"
	"unicode"
)

// ExplicitConfig contains resolved connection material, never a DSN or file paths.
// TLSName is the expected certificate identity and may differ from Host.
type ExplicitConfig struct {
	Driver, Host, User, Password, Database, TLSName string
	Port                                            uint16
	Roots                                           *x509.CertPool
	ClientIdentity                                  *tls.Certificate
}

func (ExplicitConfig) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "[redacted database configuration]")
}

// Prepared holds validated settings without consulting driver defaults or
// constructing a pool. The supplied roots and client identity become immutable.
type Prepared struct {
	config ExplicitConfig
}

func (Prepared) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "[redacted database configuration]")
}

var ErrAmbient = errors.New("ambient PostgreSQL settings are not allowed with explicit server database configuration")

var ErrNotInBuild = errors.New("server database drivers are not included in the sqlite_only build; use the full build")

// CheckDriver validates a server database driver without consulting credentials.
func CheckDriver(driver string) error {
	switch driver {
	case "mysql", "postgres":
		if !serverDriversIncluded {
			return fmt.Errorf("%s: %w", driver, ErrNotInBuild)
		}
		return nil
	default:
		return errors.New("unsupported server database driver: expected mysql or postgres")
	}
}

func Prepare(config ExplicitConfig) (*Prepared, error) {
	if err := CheckDriver(config.Driver); err != nil {
		return nil, err
	}
	if !tcpName(config.Host) || config.Port == 0 || !tcpName(config.TLSName) ||
		!databaseIdentifier(config.User) || !databaseIdentifier(config.Database) ||
		config.Password == "" || strings.ContainsRune(config.Password, 0) {
		return nil, errors.New("explicit database requires an endpoint, user, password, database and TLS name")
	}
	if config.Roots == nil {
		return nil, errors.New("explicit database requires trust roots")
	}
	if identity := config.ClientIdentity; identity != nil && (len(identity.Certificate) == 0 || identity.PrivateKey == nil) {
		return nil, errors.New("invalid database client identity")
	}
	return &Prepared{config: config}, nil
}

func databaseIdentifier(value string) bool {
	return value != "" && strings.IndexFunc(value, unicode.IsControl) == -1
}

func tcpName(value string) bool {
	if address, err := netip.ParseAddr(value); err == nil {
		return address.Zone() == ""
	}
	if value == "" || len(value) > 253 {
		return false
	}
	for _, r := range value {
		switch {
		case 'a' <= r && r <= 'z', 'A' <= r && r <= 'Z', '0' <= r && r <= '9', r == '-', r == '.':
		default:
			return false
		}
	}
	return true
}

func (Connector) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "[redacted database connector]")
}
