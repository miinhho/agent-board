package serverdb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log"
	"net"
	"strconv"

	"github.com/go-sql-driver/mysql"
)

// MySQLConfig contains resolved connection material, not a DSN or file paths.
// TLSName is the expected certificate identity and may differ from Host.
type MySQLConfig struct {
	Host, User, Password, Database, TLSName string
	Port                                    uint16
	CAPEM, ClientCertPEM, ClientKeyPEM      []byte
}

const mysqlConnectionError = "cannot connect to server database; check credentials and connectivity"

// OpenMySQL returns a reachable pool. Its no-ambient-registration contract
// requires a build that audits the driver's process-wide registries.
func OpenMySQL(ctx context.Context, config MySQLConfig) (*sql.DB, error) {
	connector, err := mysqlConnector(config)
	if err != nil {
		return nil, err
	}
	return readyPool(ctx, sql.OpenDB(connector), false, mysqlConnectionError)
}

func mysqlConnector(config MySQLConfig) (driver.Connector, error) {
	if config.Host == "" || config.Port == 0 || config.User == "" || config.Password == "" || config.Database == "" || config.TLSName == "" {
		return nil, errors.New("MySQL requires an endpoint, user, password, database and TLS name")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(config.CAPEM) {
		return nil, errors.New("invalid MySQL trust roots")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: config.TLSName}
	if len(config.ClientCertPEM) != 0 || len(config.ClientKeyPEM) != 0 {
		pair, err := tls.X509KeyPair(config.ClientCertPEM, config.ClientKeyPEM)
		if err != nil {
			return nil, errors.New("invalid MySQL client identity")
		}
		tlsConfig.Certificates = []tls.Certificate{pair}
	}
	cfg := mysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(config.Host, strconv.FormatUint(uint64(config.Port), 10))
	cfg.User, cfg.Passwd, cfg.DBName = config.User, config.Password, config.Database
	cfg.TLS = tlsConfig
	// The driver can log server-supplied strings outside the returned error.
	cfg.Logger = log.New(io.Discard, "", 0)
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, errors.New("invalid MySQL configuration")
	}
	return connector, nil
}
