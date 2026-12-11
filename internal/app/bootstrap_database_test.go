package app

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

func TestBootstrapDatabaseCredentialsRequireExactDestination(t *testing.T) {
	const passwordID = vault.EntryID("a123456789abcdef0123456789abcdef")
	const keyID = vault.EntryID("b123456789abcdef0123456789abcdef")
	const canary = "fixture-password-must-not-appear"
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	client, clientKey := bootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	binding := vault.Binding{ScopeID: "db-test", Roles: []string{"inbox"}}
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			target := bootstrapDatabaseTarget{Host: "127.0.0.1", Port: 1, User: "user", Database: "broker", TLSName: "database.test"}
			database := bootstrapDatabase{Driver: driver, Server: &bootstrapServerDatabase{
				Target: target, CA: "inbox.database.ca", PasswordRef: vault.Ref{ID: passwordID, Type: vault.DatabasePassword},
				ClientTLS: &bootstrapKeyPair{Cert: "inbox.database.client.cert", KeyRef: vault.Ref{ID: keyID, Type: vault.DatabaseClientKey}},
			}}
			plan, err := database.plan(t.TempDir(), Inbox)
			mustWork(t, err)
			for _, name := range []string{"exact", "wrong role", "wrong account", "wrong key destination", "missing password", "wrong password type"} {
				t.Run(name, func(t *testing.T) {
					destination := bootstrapDatabaseDestination{Driver: driver, Role: Inbox, Target: target}
					password := bootstrapDatabasePassword{Version: 1, Destination: destination, Password: canary}
					key := bootstrapDatabaseClientKey{Version: 1, Destination: destination, KeyPEM: bootstrapTestKey(t, clientKey)}
					passwordType := vault.DatabasePassword
					var want error
					switch name {
					case "wrong role":
						password.Destination.Role = Execution
					case "wrong account":
						password.Destination.Target.User = "other"
					case "wrong key destination":
						key.Destination.Target.TLSName = "other.test"
					case "missing password":
						want = vault.ErrEntryNotFound
					case "wrong password type":
						passwordType, want = vault.DatabaseClientKey, vault.ErrEntryType
					}
					encodedKey, err := json.Marshal(key)
					mustWork(t, err)
					entries := map[vault.EntryID]vault.Entry{keyID: {Type: vault.DatabaseClientKey, Value: encodedKey}}
					if want != vault.ErrEntryNotFound {
						value, err := json.Marshal(password)
						mustWork(t, err)
						entries[passwordID] = vault.Entry{Type: passwordType, Value: value}
					}
					snapshot, err := vault.NewSnapshot(binding, 1, entries)
					mustWork(t, err)
					input := bootstrapDatabaseInputs{
						ca: strings.NewReader(bootstrapTestCertificatePEM(ca)), cert: strings.NewReader(bootstrapTestCertificatePEM(client)),
					}
					var keys bootstrapTLSKeys
					ready, err := plan.preflight(snapshot, input, &keys)
					if name == "exact" {
						mustWork(t, err)
						if ready.server == nil || strings.Contains(fmt.Sprintf("%#v", ready), canary) {
							t.Fatal("database preflight did not return a redacted server plan")
						}
					} else if err == nil || ready.selected() || want != nil && !errors.Is(err, want) || strings.Contains(err.Error(), canary) {
						t.Fatalf("invalid secret accepted, not classified, or leaked: %v", err)
					}
				})
			}
		})
	}
}
