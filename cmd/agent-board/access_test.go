package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestAccessCLIEnrollAndRestart(t *testing.T) {
	dir := t.TempDir()
	database := filepath.Join(dir, "access", "access.sqlite")
	init := []string{"initialize-store", "--database", database}
	// Publication succeeded, but stdout was lost. The same create must fail;
	// read-only inspection recovers the known authority ID.
	accessCLILoseOutput(t, "", init)
	accessCLI(t, "", "store-exists", init...)
	pin := accessCLIPin(t, accessCLI(t, "", "", "inspect-authority", "--database", database))

	manifest, address, trust := accessCLIDeployment(t, dir, pin)
	accessCLI(t, "", "access-server-database-required", "transfer", "--source", filepath.Join(dir, "no-source.sqlite"), "--manifest", manifest)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if category := app.StartManifest(ctx, manifest, nil); category != "enrollment-required" {
		t.Fatalf("pristine authority startup = %q, want enrollment-required", category)
	}

	key := access.GenerateBearer()
	enroll := accessCLIEnrollmentArgs(database, pin)
	accessCLILoseOutput(t, key+"\r\n", enroll)
	receiptJSON := accessCLI(t, key+"\n", "", enroll...)
	var receipt access.Receipt
	configtest.MustWork(t, json.Unmarshal(receiptJSON, &receipt))
	if receipt.AuthorityID != pin || receipt.Event.Key.Operation != access.OpBootstrap ||
		receipt.Event.Key.RequestID != "first-enrollment" || receipt.Event.Key.Target.Principal.SubjectID != "first-admin" ||
		receipt.Event.Key.Target.CredentialID != "first-key" || !receipt.Event.Result.AccessAdmin {
		t.Fatal("enrollment did not return the bound public receipt")
	}
	if replay := accessCLI(t, key, "", enroll...); !bytes.Equal(replay, receiptJSON) {
		t.Fatal("exact CLI retry changed the historical receipt")
	}
	changed := append([]string(nil), enroll...)
	changed[len(changed)-1] = "other-request"
	accessCLI(t, key, "enrollment-superseded", changed...)
	otherKey := access.GenerateBearer()
	accessCLI(t, otherKey, "enrollment-superseded", enroll...)

	for range 2 {
		checkAccessCLIOnRestart(t, manifest, address, trust, pin, key, otherKey)
	}
	leaves, err := os.ReadDir(filepath.Dir(database))
	configtest.MustWork(t, err)
	for _, leaf := range leaves {
		data, err := os.ReadFile(filepath.Join(filepath.Dir(database), leaf.Name()))
		configtest.MustWork(t, err)
		if bytes.Contains(data, []byte(key)) || bytes.Contains(data, []byte(otherKey)) {
			t.Fatal("Access state contains a plaintext enrollment key")
		}
	}
}

func TestAccessCLIRejectsUnsafeAndInvalidEnrollment(t *testing.T) {
	dir := t.TempDir()
	database := filepath.Join(dir, "access", "access.sqlite")
	key := access.GenerateBearer()
	enroll := accessCLIEnrollmentArgs(database, configtest.TestAuthorityID)
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, key[len(key)-1])
	noncanonical := key[:len(key)-1] + alphabet[last+1:last+2]
	for _, tc := range []struct{ name, data string }{
		{"missing", ""}, {"short", key[1:]}, {"space", key + " "}, {"padding", key + "="},
		{"lone CR", key + "\r"}, {"two newlines", key + "\n\n"}, {"another record", key + "\n" + key},
		{"overflow", key + strings.Repeat("\n", 1024)}, {"noncanonical trailing bits", noncanonical},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accessCLI(t, tc.data, "key-invalid", enroll...)
			if _, err := os.Stat(filepath.Dir(database)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("malformed input reached state custody")
			}
		})
	}
	input := strings.NewReader(key + strings.Repeat("x", 1024))
	var out, diag bytes.Buffer
	if code := runAccessCommand(t.Context(), enroll, input, &out, &diag); code != 2 ||
		input.Len() != len(key)+1024-46 || out.Len() != 0 || diag.String() != "access: key-invalid\n" {
		t.Fatal("CLI did not stop reading at the overflow sentinel")
	}

	accessCLI(t, key, "store-unavailable", enroll...)
	accessCLI(t, "", "store-unavailable", "inspect-authority", "--database", database)
	if _, err := os.Stat(database); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("existing-only commands created the authority")
	}
	accessCLI(t, "", "state-unavailable", "initialize-store", "--database", "relative/access.sqlite")
	accessCLI(t, "", "arguments-invalid", "stage")
	accessCLI(t, "", "arguments-invalid", "commit")

	secretInMetadata := append([]string(nil), enroll...)
	secretInMetadata[8] = "credential-" + key
	// Check directly: the test key must not actually be placed in process argv.
	out.Reset()
	diag.Reset()
	if code := runAccessCommand(t.Context(), secretInMetadata, strings.NewReader(key), &out, &diag); code != 2 ||
		out.Len() != 0 || diag.String() != "access: arguments-invalid\n" {
		t.Fatal("CLI accepted an enrollment key as public credential metadata")
	}

	guard, err := sqlitestate.Hold(database)
	configtest.MustWork(t, err)
	defer func() {
		if guard != nil {
			_ = guard.Close()
		}
	}()
	accessCLI(t, "", "state-unavailable", "initialize-store", "--database", database)
	accessCLI(t, key, "state-unavailable", enroll...)
	accessCLI(t, "", "state-unavailable", "inspect-authority", "--database", database)
	configtest.MustWork(t, guard.Close())
	guard = nil

	unsafe := filepath.Join(filepath.Dir(database), "unexpected-subdir")
	configtest.MustWork(t, os.Mkdir(unsafe, 0700))
	accessCLI(t, "", "state-unavailable", "initialize-store", "--database", database)
	accessCLI(t, key, "state-unavailable", enroll...)
	configtest.MustWork(t, os.Remove(unsafe))

	configtest.MustWork(t, os.WriteFile(database, nil, 0600))
	accessCLI(t, "", "store-exists", "initialize-store", "--database", database)
	accessCLI(t, key, "store-unavailable", enroll...)
	info, err := os.Stat(database)
	configtest.MustWork(t, err)
	if info.Size() != 0 {
		t.Fatal("the existing empty file was modified")
	}
	configtest.MustWork(t, os.Remove(database))
	pin := accessCLIPin(t, accessCLI(t, "", "", "initialize-store", "--database", database))
	enroll[4] = "wrong-" + pin
	before, err := os.ReadFile(database)
	configtest.MustWork(t, err)
	accessCLI(t, key, "authority-mismatch", enroll...)
	after, err := os.ReadFile(database)
	configtest.MustWork(t, err)
	if !bytes.Equal(before, after) {
		t.Fatal("wrong pin changed the initialized database")
	}
	enroll[4] = pin
	accessCLI(t, key, "", enroll...)
}

func accessCLIDeployment(t *testing.T, dir, pin string) (string, string, *tls.Config) {
	t.Helper()
	ca, signer := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, key := configtest.BootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	bind, err := net.Listen("tcp4", "127.0.0.1:0")
	configtest.MustWork(t, err)
	address := bind.Addr().String()
	configtest.MustWork(t, bind.Close())
	manifest := fmt.Sprintf(`{"version":1,"roles":["access"],"listeners":{"grpc":%q,"tls":{"cert":"server.pem","key_file":"key.pem"}},"access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"access"}}}`, address, pin)
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{
		"deployment.json": []byte(manifest), "server.pem": []byte(configtest.BootstrapTestCertificatePEM(leaf)),
		"key.pem": configtest.BootstrapTestKey(t, key),
	})
	return filepath.Join(dir, "deployment.json"), address, &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
}

func checkAccessCLIOnRestart(t *testing.T, manifest, address string, tlsConfig *tls.Config, pin, key, otherKey string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan string, 1)
	go func() { done <- app.StartManifest(ctx, manifest, nil) }()
	defer func() {
		cancel()
		if category := <-done; category != "" {
			t.Errorf("installed Access startup: %s", category)
		}
	}()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	configtest.MustWork(t, err)
	defer func() { _ = conn.Close() }()
	client := accessv1.NewAccessServiceClient(conn)
	caller := func(bearer string) (*accessv1.GetCallerResponse, error) {
		auth := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, bearer), grpctransport.AuthorityIDHeader, pin)
		return client.GetCaller(auth, &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
	}
	identity, err := caller(key)
	configtest.MustWork(t, err)
	if !identity.GetAccessAdmin() || identity.GetSubjectId() != "first-admin" || identity.GetAuthorityId() != pin {
		t.Fatal("supplied key did not authenticate as the pinned Access administrator after startup")
	}
	if _, err := caller(otherKey); status.Code(err) != codes.Unauthenticated {
		t.Fatal("superseded key authenticated after startup")
	}
}

func accessCLIEnrollmentArgs(database, pin string) []string {
	return []string{"enroll", "--database", database, "--authority-id", pin, "--administrator", "first-admin", "--credential-id", "first-key", "--request-id", "first-enrollment"}
}

func accessCLIPin(t *testing.T, data []byte) string {
	t.Helper()
	var id accessAuthorityID
	configtest.MustWork(t, json.Unmarshal(data, &id))
	if id.AuthorityID == "" {
		t.Fatal("CLI did not report the authority ID")
	}
	return id.AuthorityID
}

func accessCLI(t *testing.T, input, category string, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestAccessCLIProcess$", "--", "access"}, args...)...)
	cmd.Env = append(os.Environ(), "AGENT_BOARD_TEST_ACCESS_CLI=1")
	cmd.Stdin = strings.NewReader(input)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if record := strings.TrimRight(input, "\r\n"); len(record) >= access.BearerLength &&
		(bytes.Contains(out, []byte(record[:access.BearerLength])) || strings.Contains(stderr.String(), record[:access.BearerLength])) {
		t.Fatal("enrollment key appeared on the CLI output")
	}
	if category == "" {
		if err != nil || stderr.Len() != 0 {
			t.Fatalf("access %s failed: %v (%s)", args[0], err, stderr.String())
		}
	} else {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 2 || len(out) != 0 || stderr.String() != "access: "+category+"\n" {
			t.Fatalf("access %s: want %s, got %v (%s)", args[0], category, err, stderr.String())
		}
	}
	return out
}

func TestAccessCLIProcess(t *testing.T) {
	if os.Getenv("AGENT_BOARD_TEST_ACCESS_CLI") != "1" {
		return
	}
	os.Args = append([]string{os.Args[0]}, os.Args[3:]...)
	main()
	t.Fatal("Access command returned instead of exiting")
}

type unavailableAccessOutput struct{}

func (unavailableAccessOutput) Write([]byte) (int, error) { return 0, os.ErrClosed }

func accessCLILoseOutput(t *testing.T, input string, args []string) {
	t.Helper()
	var diag bytes.Buffer
	if code := runAccessCommand(t.Context(), args, strings.NewReader(input), unavailableAccessOutput{}, &diag); code != 2 ||
		diag.String() != "access: receipt-output\n" {
		t.Fatal("CLI did not report lost output after durable publication")
	}
}
