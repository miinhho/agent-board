//go:build !sqlite_only

package serverdb

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"
)

func TestInvalidDSNDoesNotLeak(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		_, err := Open(t.Context(), driver, "private-password%zz")
		if err == nil || strings.Contains(err.Error(), "private-password") {
			t.Fatal("expected a redacted startup error for", driver)
		}
	}
}

func TestOpenHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Open(ctx, "postgres", "postgres://localhost/test")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
}

func explicitConfig(t *testing.T, driver string) ExplicitConfig {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert})) {
		t.Fatal("invalid fixture root")
	}
	return ExplicitConfig{
		Driver: driver, Host: "127.0.0.1", Port: 1, User: "user", Password: "private-password",
		Database: "test", TLSName: "database.example", Roots: roots,
	}
}

func TestPrepareRejectsInvalidExplicitDatabase(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*ExplicitConfig)
	}{
		{"missing password", func(c *ExplicitConfig) { c.Password = "" }},
		{"NUL in password", func(c *ExplicitConfig) { c.Password += "\x00tail" }},
		{"NUL in username", func(c *ExplicitConfig) { c.User += "\x00tail" }},
		{"socket path", func(c *ExplicitConfig) { c.Host = "/tmp" }},
		{"multiple hosts", func(c *ExplicitConfig) { c.Host = "localhost,other" }},
		{"missing peer name", func(c *ExplicitConfig) { c.TLSName = "" }},
		{"missing trust", func(c *ExplicitConfig) { c.Roots = nil }},
		{"missing client key", func(c *ExplicitConfig) { c.ClientIdentity = &tls.Certificate{Certificate: [][]byte{{1}}} }},
		{"missing client certificate", func(c *ExplicitConfig) { c.ClientIdentity = &tls.Certificate{PrivateKey: "private-key"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"mysql", "postgres"} {
				config := explicitConfig(t, name)
				tc.edit(&config)
				plan, err := Prepare(config)
				if plan != nil || err == nil || strings.Contains(err.Error(), "private-") {
					t.Fatalf("%s accepted invalid configuration or exposed private material", name)
				}
			}
		})
	}
}

func TestExplicitPostgreSQLOfflineDoesNotConsultAmbientDefaults(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("USERPROFILE", "")
	t.Setenv("APPDATA", "")
	t.Setenv("PGSERVICE", "private-global-service")
	t.Setenv("PGSERVICEFILE", "private-global-file")
	config := explicitConfig(t, "postgres")
	prepared, err := Prepare(config)
	if err != nil {
		t.Fatal("offline validation read ambient PostgreSQL settings:", err)
	}
	if _, err := prepared.Connector(); !errors.Is(err, ErrAmbient) || strings.Contains(err.Error(), "private-") {
		t.Fatal("activation did not refuse ambient settings with a safe diagnostic")
	}
	if strings.Contains(fmt.Sprintf("%+v / %#v", config, prepared), config.Password) {
		t.Fatal("formatting exposed a database password")
	}
	mysql, err := Prepare(explicitConfig(t, "mysql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mysql.Connector(); err != nil {
		t.Fatal("PostgreSQL variables must not disable an explicit MySQL connector:", err)
	}
}
