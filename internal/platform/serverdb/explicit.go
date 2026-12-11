package serverdb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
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

func Prepare(config ExplicitConfig) (*Prepared, error) {
	if config.Driver != "mysql" && config.Driver != "postgres" {
		return nil, errors.New("unsupported explicit server database driver")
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

// Connector owns a prepared driver connector. Only a storage adapter opens
// the pool; building the connector does not dial or open a database.
type Connector struct {
	driver    string
	connector driver.Connector
}

func (Connector) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "[redacted database connector]")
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
