//go:build !sqlite_only

package manifest

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config"
)

func TestBootstrapDatabaseCredentialsRequireExactDestination(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("USERPROFILE", "")
	t.Setenv("APPDATA", "")
	const passwordFile = "password.json"
	const keyFile = "key.json"
	const canary = "fixture-password-must-not-appear"
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	client, clientKey := bootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			target := bootstrapDatabaseTarget{Host: "127.0.0.1", Port: 1, User: "user", Database: "broker", TLSName: "database.test"}
			database := bootstrapDatabase{Driver: driver, Server: &bootstrapServerDatabase{
				Target: target, CA: "inbox.database.ca", PasswordFile: passwordFile,
				ClientTLS: &bootstrapKeyPair{Cert: "inbox.database.client.cert", KeyFile: keyFile},
			}}
			for _, name := range []string{"exact", "wrong role", "wrong account", "wrong key destination", "missing password", "wrong password type"} {
				t.Run(name, func(t *testing.T) {
					destination := bootstrapDatabaseDestination{Driver: driver, Role: config.Inbox, Target: target}
					password := bootstrapDatabasePassword{Version: 1, Destination: destination, Password: canary}
					key := bootstrapDatabaseClientKey{Version: 1, Destination: destination, KeyPEM: bootstrapTestKey(t, clientKey)}
					dir := t.TempDir()
					plan, err := database.plan(dir, config.Inbox)
					mustWork(t, err)
					var want error
					switch name {
					case "wrong role":
						password.Destination.Role = config.Execution
					case "wrong account":
						password.Destination.Target.User = "other"
					case "wrong key destination":
						key.Destination.Target.TLSName = "other.test"
					case "missing password":
						want = errFile
					}
					encodedKey, err := json.Marshal(key)
					mustWork(t, err)
					files := map[string][]byte{keyFile: encodedKey, "inbox.database.ca": []byte(bootstrapTestCertificatePEM(ca)), "inbox.database.client.cert": []byte(bootstrapTestCertificatePEM(client))}
					if want == nil {
						value, err := json.Marshal(password)
						mustWork(t, err)
						files[passwordFile] = value
					}
					if name == "wrong password type" {
						files[passwordFile] = encodedKey
					}
					writeBootstrapFiles(t, dir, files)
					var keys bootstrapTLSKeys
					ready, err := plan.preflight(&keys)
					if name == "exact" {
						mustWork(t, err)
						if driver == "postgres" {
							t.Setenv("PGSERVICEFILE", "unrequested-service-file")
							var ambientKeys bootstrapTLSKeys
							_, err := plan.preflight(&ambientKeys)
							if category := FailureCategory(err); category != "ambient-configuration" {
								t.Fatalf("preflight accepted ambient PostgreSQL: %q", category)
							}
						}
						if ready.Server == nil || strings.Contains(fmt.Sprintf("%#v", ready), canary) {
							t.Fatal("database preflight did not return a redacted server plan")
						}
					} else if err == nil || ready.Selected() || want != nil && !errors.Is(err, want) || strings.Contains(err.Error(), canary) {
						t.Fatalf("invalid secret accepted, not classified, or leaked: %v", err)
					}
				})
			}
		})
	}
}
