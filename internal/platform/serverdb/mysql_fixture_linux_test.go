package serverdb

import (
	"bytes"
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

type mysqlTLSFixture struct {
	Password, MutualTLS, Plaintext           MySQLConfig
	WrongCA, WrongClientCert, WrongClientKey []byte
	WrongName                                string
}

const (
	mysqlTLSFixtureFile = "AGENT_BOARD_TEST_MYSQL_TLS_FIXTURE"
	mysqlClientCase     = "AGENT_BOARD_TEST_MYSQL_TLS_CLIENT_CASE"
)

func TestMySQLExplicitTLSFixture(t *testing.T) {
	path := os.Getenv(mysqlTLSFixtureFile)
	if path == "" {
		t.Skip("requires the hosted MySQL 8.4 TLS fixture")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal("read MySQL TLS fixture configuration")
	}
	var fixture mysqlTLSFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal("decode MySQL TLS fixture configuration")
	}
	if fixture.Password.User != fixture.Plaintext.User || fixture.Password.Password != fixture.Plaintext.Password || fixture.Password.Database != fixture.Plaintext.Database ||
		fixture.Password.Port == fixture.Plaintext.Port || fixture.MutualTLS.User == fixture.Password.User {
		t.Fatal("TLS and plaintext fixtures must use distinct listeners with matching password roles, plus a separate mTLS role")
	}
	for _, config := range []MySQLConfig{fixture.Password, fixture.MutualTLS, fixture.Plaintext} {
		if config.Host != "127.0.0.1" {
			t.Fatal("fixture host must be the isolated published loopback address")
		}
	}
	tracer, err := exec.LookPath("strace")
	if err != nil {
		t.Fatal("MySQL fixture requires strace")
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	optionFile := []byte("[client]\npassword=" + fixture.Password.Password + "\nssl-ca=decoy-ca.pem\nssl-cert=decoy-client-cert.pem\nssl-key=decoy-client-key.pem\n")
	decoys := map[string][]byte{
		".my.cnf": optionFile, ".mylogin.cnf": optionFile, "my.cnf": optionFile,
		"decoy-ca.pem": fixture.Password.CAPEM, "decoy-client-cert.pem": fixture.MutualTLS.ClientCertPEM,
		"decoy-client-key.pem": fixture.MutualTLS.ClientKeyPEM,
	}
	for name, content := range decoys {
		if err := os.WriteFile(filepath.Join(home, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"trace_control", "password", "mutual_tls", "wrong_password", "wrong_ca", "wrong_name", "missing_client_cert", "wrong_client_cert", "plaintext_control", "plaintext_rejected"} {
		t.Run(name, func(t *testing.T) {
			tracePath := filepath.Join(t.TempDir(), "files.trace")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, tracer, "-f", "-qq", "-e", "trace=%file", "-s", "4096", "-o", tracePath, "--", executable, "-test.v", "-test.run=^TestMySQLExplicitTLSClient$")
			cmd.Dir = home
			cmd.Env = append(cmd.Environ(), mysqlTLSFixtureFile+"=", mysqlClientCase+"="+name, "HOME="+home, "MYSQL_HOME="+home,
				"MYSQL_TEST_LOGIN_FILE="+filepath.Join(home, ".mylogin.cnf"), "MYSQL_PWD="+fixture.Password.Password,
				"SSL_CERT_FILE="+filepath.Join(home, "decoy-ca.pem"), "SSL_CERT_DIR="+home)
			cmd.Stdin = bytes.NewReader(data)
			if output, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(output, []byte("--- PASS: TestMySQLExplicitTLSClient ")) {
				t.Fatalf("fixture client did not pass: %v\n%s", err, output)
			}
			trace, err := os.ReadFile(tracePath)
			if err != nil || len(trace) == 0 {
				t.Fatal("no fixture client file trace")
			}
			if name == "trace_control" {
				if !bytes.Contains(trace, []byte(`".my.cnf"`)) {
					t.Fatal("tracer did not record the deliberate decoy read")
				}
				return
			}
			for decoy := range decoys {
				if bytes.Contains(trace, []byte(decoy+`"`)) {
					t.Fatalf("fixture client accessed credential decoy %s", decoy)
				}
			}
		})
	}
}

func TestMySQLExplicitTLSClient(t *testing.T) {
	name := os.Getenv(mysqlClientCase)
	if name == "" {
		t.Skip("invoked by traced fixture test")
	}
	if name == "trace_control" {
		if _, err := os.ReadFile(".my.cnf"); err != nil {
			t.Fatal("positive decoy read failed")
		}
		return
	}
	var fixture mysqlTLSFixture
	if err := json.NewDecoder(os.Stdin).Decode(&fixture); err != nil {
		t.Fatal("decode selected MySQL fixture material")
	}
	input := fixture.Password
	switch name {
	case "password":
	case "mutual_tls", "missing_client_cert", "wrong_client_cert":
		input = fixture.MutualTLS
		switch name {
		case "missing_client_cert":
			input.ClientCertPEM, input.ClientKeyPEM = nil, nil
		case "wrong_client_cert":
			input.ClientCertPEM, input.ClientKeyPEM = fixture.WrongClientCert, fixture.WrongClientKey
		}
	case "wrong_password":
		input.Password += "-wrong"
	case "wrong_ca":
		input.CAPEM = fixture.WrongCA
	case "wrong_name":
		input.TLSName = fixture.WrongName
	case "plaintext_control", "plaintext_rejected":
		input = fixture.Plaintext
	default:
		t.Fatal("unknown fixture case")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	switch name {
	case "password", "mutual_tls":
		db, err := OpenMySQL(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		first, err := db.Conn(ctx)
		if err != nil {
			t.Fatal("get first MySQL physical session")
		}
		defer func() { _ = first.Close() }()
		second, err := db.Conn(ctx)
		if err != nil {
			t.Fatal("get second MySQL physical session")
		}
		defer func() { _ = second.Close() }()
		firstID := inspectMySQLSession(t, ctx, first, input, true)
		secondID := inspectMySQLSession(t, ctx, second, input, true)
		if firstID == secondID {
			t.Fatal("both pool acquisitions used the same physical session")
		}
		db.SetMaxIdleConns(0)
		if err := errors.Join(first.Close(), second.Close()); err != nil {
			t.Fatal("retire both fixture sessions")
		}
		replacement, err := db.Conn(ctx)
		if err != nil {
			t.Fatal("replace retired MySQL physical sessions")
		}
		defer func() { _ = replacement.Close() }()
		if id := inspectMySQLSession(t, ctx, replacement, input, true); id == firstID || id == secondID {
			t.Fatal("pool retained a retired physical session")
		}
	case "plaintext_control":
		cfg := mysql.NewConfig()
		cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(input.Host, strconv.Itoa(int(input.Port)))
		cfg.User, cfg.Passwd, cfg.DBName = input.User, input.Password, input.Database
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			t.Fatal("invalid independent plaintext control")
		}
		db := sql.OpenDB(connector)
		defer func() { _ = db.Close() }()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal("matched plaintext account must authenticate on the TLS-off endpoint")
		}
		defer func() { _ = conn.Close() }()
		inspectMySQLSession(t, ctx, conn, input, false)
	default:
		connector, err := mysqlConnector(input)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := connector.Connect(ctx)
		if err == nil {
			_ = conn.Close()
			t.Fatal("invalid material unexpectedly authenticated")
		}
		switch name {
		case "wrong_ca":
			var want x509.UnknownAuthorityError
			if !errors.As(err, &want) {
				t.Fatal("connection was not rejected by CA verification")
			}
		case "wrong_name":
			var want x509.HostnameError
			if !errors.As(err, &want) {
				t.Fatal("connection was not rejected by peer-name verification")
			}
		case "wrong_password", "missing_client_cert", "wrong_client_cert":
			var want *mysql.MySQLError
			if !errors.As(err, &want) || want.Number != 1045 {
				t.Fatal("real MySQL must reject the expected authentication material")
			}
		case "plaintext_rejected":
			if !errors.Is(err, mysql.ErrNoTLS) {
				t.Fatal("TLS-off peer was not specifically refused")
			}
			db, err := OpenMySQL(ctx, input)
			if db != nil {
				_ = db.Close()
			}
			if db != nil || err == nil || err.Error() != mysqlConnectionError {
				t.Fatal("opener did not preserve the redacted readiness error")
			}
		}
	}
}

func inspectMySQLSession(t *testing.T, ctx context.Context, conn *sql.Conn, input MySQLConfig, wantTLS bool) int64 {
	t.Helper()
	const body = "literal '@:;' café 名"
	var id int64
	var account, db, echoed, version string
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID(), CURRENT_USER(), DATABASE(), ?, VERSION()", body).Scan(&id, &account, &db, &echoed, &version); err != nil {
		t.Fatal("query MySQL fixture session identity and payload")
	}
	if id == 0 || account != input.User+"@%" || db != input.Database || echoed != body || !strings.HasPrefix(version, "8.4.") {
		t.Fatal("unexpected MySQL fixture account, database, version or payload")
	}
	var name, cipher string
	if err := conn.QueryRowContext(ctx, "SHOW SESSION STATUS LIKE 'Ssl_cipher'").Scan(&name, &cipher); err != nil || (cipher != "") != wantTLS {
		t.Fatal("unexpected MySQL fixture TLS session status")
	}
	return id
}
