//go:build !sqlite_only

package serverdb

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"runtime"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

const serverDriversIncluded = true

// Connector owns a prepared driver connector. Only a storage adapter opens
// the pool; building the connector does not dial or open a database.
type Connector struct {
	driver    string
	connector driver.Connector
}

func (c Connector) Driver() string { return c.driver }

func (c Connector) Open(ctx context.Context) (*sql.DB, error) {
	return readyPool(ctx, sql.OpenDB(c.connector), false, "cannot connect to explicit server database; check credentials and connectivity")
}

func (p *Prepared) Connector() (Connector, error) {
	config := p.config
	transport := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: config.Roots, ServerName: config.TLSName}
	if config.ClientIdentity != nil {
		transport.Certificates = []tls.Certificate{*config.ClientIdentity}
	}
	var c driver.Connector
	var err error
	if config.Driver == "mysql" {
		c, err = mysqlConnector(config, transport)
	} else {
		c, err = postgresConnector(config, transport)
	}
	if err != nil {
		return Connector{}, err
	}
	return Connector{driver: config.Driver, connector: c}, nil
}

func mysqlConnector(config ExplicitConfig, transport *tls.Config) (driver.Connector, error) {
	cfg := mysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(config.Host, strconv.FormatUint(uint64(config.Port), 10))
	cfg.DialFunc = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
	cfg.User, cfg.Passwd, cfg.DBName = config.User, config.Password, config.Database
	cfg.TLS = transport
	// The driver can log server-supplied strings outside the returned error.
	cfg.Logger = log.New(io.Discard, "", 0)
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, errors.New("invalid explicit MySQL configuration")
	}
	return connector, nil
}

func postgresConnector(config ExplicitConfig, transport *tls.Config) (driver.Connector, error) {
	if err := rejectPostgresDefaults(); err != nil {
		return nil, err
	}
	// pgx requires parser provenance to construct a connector. The fixed seed
	// disables every file locator and is never used as a connection target.
	const seed = "host=127.0.0.1 user=unused password=unused database=unused " +
		"sslmode=disable sslcertmode=disable sslrootcert='' sslcert='' sslkey='' passfile='' " +
		"connect_timeout=10 require_auth=scram-sha-256"
	cfg, err := pgx.ParseConfig(seed)
	if err != nil {
		return nil, errors.New("invalid internal PostgreSQL connector configuration")
	}
	cfg.Host, cfg.Port = config.Host, config.Port
	cfg.User, cfg.Password, cfg.Database = config.User, config.Password, config.Database
	cfg.TLSConfig, cfg.Fallbacks = transport, nil
	if config.ClientIdentity != nil {
		cfg.SSLCertMode = "require"
	}
	cfg.RuntimeParams = map[string]string{"client_encoding": "UTF8", "search_path": "public"}
	cfg.ValidateConnect = requireUTF8
	return stdlib.GetConnector(*cfg), nil
}

func requireUTF8(_ context.Context, conn *pgconn.PgConn) error {
	if conn.ParameterStatus("server_encoding") != "UTF8" || conn.ParameterStatus("client_encoding") != "UTF8" {
		return errors.New("explicit PostgreSQL requires UTF8 server and client encodings")
	}
	return nil
}

func rejectPostgresDefaults() error {
	// pgx v5.13 probes default credential locators before merging the seed.
	// The installed launcher must omit the home locator; never mutate it here.
	if home, _ := os.UserHomeDir(); home != "" || (runtime.GOOS == "windows" && os.Getenv("APPDATA") != "") {
		return ErrAmbient
	}
	// Keep in sync with pgconn.parseEnvSettings. In particular, PGSERVICE
	// would enable a file read before explicit settings displace its values.
	for _, name := range [...]string{
		"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGPASSFILE",
		"PGAPPNAME", "PGCONNECT_TIMEOUT", "PGSSLMODE", "PGSSLKEY", "PGSSLCERT",
		"PGSSLCERTMODE", "PGSSLSNI", "PGSSLROOTCERT", "PGSSLPASSWORD", "PGSSLNEGOTIATION",
		"PGTARGETSESSIONATTRS", "PGSERVICE", "PGSERVICEFILE", "PGTZ", "PGOPTIONS",
		"PGMINPROTOCOLVERSION", "PGMAXPROTOCOLVERSION", "PGCHANNELBINDING", "PGREQUIREAUTH",
	} {
		if _, present := os.LookupEnv(name); present {
			return ErrAmbient
		}
	}
	return nil
}
