package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/testcontainers/testcontainers-go"
)

const (
	fixtureDatabase       = "explicit_tls"
	fixturePasswordUser   = "explicit_password"
	fixtureMutualTLSUser  = "explicit_client"
	fixtureTLSName        = "mysql.fixture.agent-board.invalid"
	fixtureIssuer         = "agent-board fixture CA"
	fixtureServerCAPath   = "/tmp/agent-board-tls-ca.pem"
	fixtureServerCertPath = "/tmp/agent-board-tls-server.pem"
	fixtureServerKeyPath  = "/tmp/agent-board-tls-server-key.pem"
)

type certPEM struct {
	cert, key []byte
}

type mysqlTLSFixture struct {
	ca, wrongCA                 []byte
	server, client, wrongClient certPEM
	password, mutualPassword    string
}

func newMySQLTLSFixture(invocation string) (*mysqlTLSFixture, error) {
	now := time.Now()
	cert := func(serial int64, commonName string) *x509.Certificate {
		return &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: commonName},
			NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature,
		}
	}
	ca := cert(1, fixtureIssuer)
	ca.IsCA, ca.BasicConstraintsValid = true, true
	ca.KeyUsage |= x509.KeyUsageCertSign
	caPEM, signer, err := issueCert(ca, ca, nil)
	if err != nil {
		return nil, fmt.Errorf("generate MySQL fixture CA: %w", err)
	}
	wrongCA := cert(2, "unrelated fixture CA")
	wrongCA.IsCA, wrongCA.BasicConstraintsValid = true, true
	wrongCA.KeyUsage |= x509.KeyUsageCertSign
	wrongCAPEM, _, err := issueCert(wrongCA, wrongCA, nil)
	if err != nil {
		return nil, fmt.Errorf("generate unrelated fixture CA: %w", err)
	}
	server := cert(3, fixtureTLSName)
	server.DNSNames = []string{fixtureTLSName}
	server.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	serverPEM, _, err := issueCert(server, ca, signer)
	if err != nil {
		return nil, fmt.Errorf("generate MySQL fixture server cert: %w", err)
	}
	client, wrongClient := cert(4, fixtureMutualTLSUser), cert(5, "wrong_fixture_client")
	client.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	wrongClient.ExtKeyUsage = client.ExtKeyUsage
	clientPEM, _, err := issueCert(client, ca, signer)
	if err != nil {
		return nil, fmt.Errorf("generate MySQL fixture client cert: %w", err)
	}
	wrongClientPEM, _, err := issueCert(wrongClient, ca, signer)
	if err != nil {
		return nil, fmt.Errorf("generate mismatched MySQL fixture client cert: %w", err)
	}
	return &mysqlTLSFixture{
		ca: caPEM.cert, wrongCA: wrongCAPEM.cert, server: serverPEM, client: clientPEM, wrongClient: wrongClientPEM,
		password: "pw-" + invocation + "!:@", mutualPassword: "mtls-" + invocation + "!:@",
	}, nil
}

func issueCert(template, parent *x509.Certificate, signer *ecdsa.PrivateKey) (certPEM, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return certPEM{}, nil, err
	}
	if signer == nil {
		signer = key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	if err != nil {
		return certPEM{}, nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return certPEM{}, nil, err
	}
	return certPEM{pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})}, key, nil
}

func (f *mysqlTLSFixture) serverArgs() []string {
	return []string{"--ssl-ca=" + fixtureServerCAPath, "--ssl-cert=" + fixtureServerCertPath, "--ssl-key=" + fixtureServerKeyPath}
}

func (f *mysqlTLSFixture) serverFiles() []testcontainers.ContainerFile {
	certRequirement := fmt.Sprintf("REQUIRE SUBJECT '/CN=%s' AND ISSUER '/CN=%s'", fixtureMutualTLSUser, fixtureIssuer)
	return []testcontainers.ContainerFile{
		fixtureFile(fixtureServerCAPath, f.ca), fixtureFile(fixtureServerCertPath, f.server.cert), fixtureFile(fixtureServerKeyPath, f.server.key),
		mysqlInitFile(mysqlFixtureRole(fixturePasswordUser, f.password, "REQUIRE SSL") +
			mysqlFixtureRole(fixtureMutualTLSUser, f.mutualPassword, certRequirement)),
	}
}

func (f *mysqlTLSFixture) plaintextFiles() []testcontainers.ContainerFile {
	return []testcontainers.ContainerFile{mysqlInitFile(mysqlFixtureRole(fixturePasswordUser, f.password, ""))}
}

func mysqlInitFile(roles string) testcontainers.ContainerFile {
	return fixtureFile("/docker-entrypoint-initdb.d/99-agent-board-explicit-tls.sql", []byte("CREATE DATABASE "+fixtureDatabase+";\n"+roles))
}

func mysqlFixtureRole(user, password, requirement string) string {
	return fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED WITH caching_sha2_password BY '%s' %s;\nGRANT SELECT ON %s.* TO '%s'@'%%';\n",
		user, password, requirement, fixtureDatabase, user)
}

func fixtureFile(path string, body []byte) testcontainers.ContainerFile {
	// Only disposable credentials on the isolated fixture; mysqld runs as its image user.
	return testcontainers.ContainerFile{Reader: bytes.NewReader(body), ContainerFilePath: path, FileMode: 0o444}
}

func (f *mysqlTLSFixture) writeConfig(tlsDSN, plaintextDSN string) (string, error) {
	role := func(dsn, user, password string) (serverdb.MySQLConfig, error) {
		c, err := mysql.ParseDSN(dsn)
		if err != nil {
			return serverdb.MySQLConfig{}, errors.New("invalid disposable MySQL fixture DSN")
		}
		host, portText, err := net.SplitHostPort(c.Addr)
		if err != nil {
			return serverdb.MySQLConfig{}, errors.New("missing disposable MySQL fixture address")
		}
		port, err := strconv.ParseUint(portText, 10, 16)
		if err != nil {
			return serverdb.MySQLConfig{}, errors.New("invalid disposable MySQL fixture port")
		}
		return serverdb.MySQLConfig{Host: host, Port: uint16(port), User: user, Password: password, Database: fixtureDatabase, TLSName: fixtureTLSName, CAPEM: f.ca}, nil
	}
	password, err := role(tlsDSN, fixturePasswordUser, f.password)
	if err != nil {
		return "", err
	}
	mutual := password
	mutual.User, mutual.Password = fixtureMutualTLSUser, f.mutualPassword
	mutual.ClientCertPEM, mutual.ClientKeyPEM = f.client.cert, f.client.key
	plaintext, err := role(plaintextDSN, fixturePasswordUser, f.password)
	if err != nil {
		return "", err
	}
	data := map[string]any{
		"Password": password, "MutualTLS": mutual, "Plaintext": plaintext, "WrongCA": f.wrongCA,
		"WrongClientCert": f.wrongClient.cert, "WrongClientKey": f.wrongClient.key, "WrongName": "wrong." + fixtureTLSName,
	}
	file, err := os.CreateTemp("", "agent-board-mysql-tls-*.json")
	if err != nil {
		return "", err
	}
	if err := errors.Join(json.NewEncoder(file).Encode(data), file.Close()); err != nil {
		return "", errors.Join(err, os.Remove(file.Name()))
	}
	return file.Name(), nil
}
