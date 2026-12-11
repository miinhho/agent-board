package bootstrapartifact

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"filippo.io/age"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"golang.org/x/sys/unix"
)

func openDir(t *testing.T, path string) *os.File {
	t.Helper()
	dir, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return dir
}

func newIdentity(t *testing.T) *age.X25519Identity {
	t.Helper()
	//nolint:staticcheck // Enrollment accepts the X25519 artifact format.
	key, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func testIntent() access.BootstrapIntent {
	return access.BootstrapIntent{
		AuthorityID:  "4ec1d753ff3e4dd9971cf6dd955e3927",
		RequestID:    "first-admin-issuance",
		Principal:    identity.Principal{Kind: identity.User, SubjectID: "on-call <admin> 홍길동"},
		CredentialID: "first-admin-credential",
	}
}

func TestStageAndLoadReopenedArtifact(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	id := newIdentity(t)
	key := []byte(id.String() + "\r\n")
	intent := testIntent()
	if err := Stage(dir, key, intent); err != nil {
		t.Fatal(err)
	}
	firstReceipt, firstBearer, err := Load(dir, key, intent)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	leaves, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(leaves) != 1 || leaves[0].Name() != "first-admin.age" {
		t.Fatal("expected only the stable artifact leaf")
	}
	leaf := filepath.Join(path, leaves[0].Name())
	info, err := os.Stat(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		t.Fatal("artifact is not a private regular file")
	}
	ciphertext, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(ciphertext, []byte("age-encryption.org/v1\n")) ||
		bytes.Contains(ciphertext, []byte(intent.RequestID)) || bytes.Contains(ciphertext, []byte(firstBearer)) {
		t.Fatal("artifact is not exclusively age ciphertext")
	}
	// An administrator with a standard age client must be able to recover
	// both the intended account and the usable token, without an Agent Board codec.
	plain, err := age.Decrypt(bytes.NewReader(ciphertext), id)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(plain)
	if err != nil {
		t.Fatal(err)
	}
	record, token, ok := bytes.Cut(body, []byte("\n"))
	var fields map[string]string
	if !ok || string(token) != firstBearer || json.Unmarshal(record, &fields) != nil ||
		fields["authority_id"] != intent.AuthorityID || fields["principal_id"] != intent.Principal.SubjectID {
		t.Fatal("standard age decryption did not recover the administrator credential and its binding")
	}

	dir = openDir(t, path)
	if err := Stage(dir, key, intent); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, ciphertext) {
		t.Fatal("exact retry rewrote the artifact")
	}
	receipt, bearer, err := Load(dir, key, intent)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != firstBearer || receipt != firstReceipt || receipt.Intent != intent || receipt.BearerDigest != sha256.Sum256([]byte(bearer)) {
		t.Fatal("reopened artifact did not recover the original credential and proof")
	}
}

func TestExistingArtifactRefusesWrongKeyOrIntent(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	id := newIdentity(t)
	key := []byte(id.String())
	intent := testIntent()
	if err := Stage(dir, key, intent); err != nil {
		t.Fatal(err)
	}
	leaf := filepath.Join(path, artifactName)
	original, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		key    []byte
		change func(*access.BootstrapIntent)
	}{
		{name: "wrong key", key: []byte(newIdentity(t).String())},
		{name: "wrong authority", change: func(i *access.BootstrapIntent) { i.AuthorityID += "-different" }},
		{name: "wrong request", change: func(i *access.BootstrapIntent) { i.RequestID += "-different" }},
		{name: "wrong principal", change: func(i *access.BootstrapIntent) { i.Principal.SubjectID += "-different" }},
		{name: "wrong credential", change: func(i *access.BootstrapIntent) { i.CredentialID += "-different" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usedKey, expected := key, intent
			if tc.key != nil {
				usedKey = tc.key
			}
			if tc.change != nil {
				tc.change(&expected)
			}
			assertLoadError(t, dir, usedKey, expected, ErrConflict)
			if err := Stage(dir, usedKey, expected); !errors.Is(err, ErrConflict) {
				t.Fatalf("stage error = %v, want conflict", err)
			}
		})
	}
	after, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, original) {
		t.Fatal("a conflicting retry rewrote the artifact")
	}
}

func TestLoadMissingDoesNotMintOrUseTemporaryLeaf(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	key := []byte(newIdentity(t).String())
	intent := testIntent()
	assertLoadError(t, dir, key, intent, ErrMissing)
	if _, err := os.Stat(filepath.Join(path, artifactName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing load created a final leaf")
	}
	if err := Stage(dir, key, intent); err != nil {
		t.Fatal(err)
	}
	final := filepath.Join(path, artifactName)
	if err := os.Rename(final, filepath.Join(path, ".first-admin-crash")); err != nil {
		t.Fatal(err)
	}
	assertLoadError(t, dir, key, intent, ErrMissing)
	if _, err := os.Stat(final); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("load promoted an uncommitted leaf")
	}
}

func TestFinalArtifactRejectsUnsafeLeaf(t *testing.T) {
	key := []byte(newIdentity(t).String())
	intent := testIntent()
	for _, tc := range []struct {
		name   string
		create func(string) error
	}{
		{name: "dangling symlink", create: func(path string) error { return os.Symlink("absent", path) }},
		{name: "FIFO", create: func(path string) error { return unix.Mkfifo(path, 0600) }},
		{name: "directory", create: func(path string) error { return os.Mkdir(path, 0700) }},
		{name: "oversize", create: func(path string) error { return os.WriteFile(path, make([]byte, maxArtifactBytes+1), 0600) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			leaf := filepath.Join(path, artifactName)
			if err := tc.create(leaf); err != nil {
				t.Fatal(err)
			}
			dir := openDir(t, path)
			assertLoadError(t, dir, key, intent, ErrConflict)
			if err := Stage(dir, key, intent); !errors.Is(err, ErrConflict) {
				t.Fatalf("stage error = %v, want conflict", err)
			}
		})
	}
}

func TestLoadRejectsChangedCiphertextAndSecondRecipient(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	id := newIdentity(t)
	key := []byte(id.String())
	intent := testIntent()
	if err := Stage(dir, key, intent); err != nil {
		t.Fatal(err)
	}
	leaf := filepath.Join(path, artifactName)
	original, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := age.Decrypt(bytes.NewReader(original), id)
	if err != nil {
		t.Fatal(err)
	}
	var multi bytes.Buffer
	writer, err := age.Encrypt(&multi, id.Recipient(), newIdentity(t).Recipient())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(writer, reader); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	original[len(original)-1] ^= 0x01
	for _, body := range [][]byte{original, multi.Bytes()} {
		if err := os.WriteFile(leaf, body, 0600); err != nil {
			t.Fatal(err)
		}
		assertLoadError(t, dir, key, intent, ErrConflict)
	}
}

func TestFailedDirectoryBarrierCanOnlyRecoverExactArtifact(t *testing.T) {
	path := t.TempDir()
	fd, err := unix.Open(path, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	unsyncable := os.NewFile(uintptr(fd), path)
	defer func() {
		if err := unsyncable.Close(); err != nil {
			t.Error(err)
		}
	}()
	key := []byte(newIdentity(t).String())
	intent := testIntent()
	// O_PATH supports the relative filesystem operations, but not fsync.
	if err := Stage(unsyncable, key, intent); !errors.Is(err, ErrStorage) {
		t.Fatalf("stage error = %v, want failed directory barrier", err)
	}
	leaf := filepath.Join(path, artifactName)
	before, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	assertLoadError(t, unsyncable, key, intent, ErrStorage)

	dir := openDir(t, path)
	if err := Stage(dir, key, intent); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(leaf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("reestablishing durability replaced the original artifact")
	}
	if _, _, err := Load(dir, key, intent); err != nil {
		t.Fatal(err)
	}
}

func assertLoadError(t *testing.T, dir *os.File, key []byte, intent access.BootstrapIntent, expected error) {
	t.Helper()
	receipt, bearer, err := Load(dir, key, intent)
	if !errors.Is(err, expected) || receipt != (access.BootstrapStageReceipt{}) || bearer != "" {
		t.Fatalf("load error = %v, want %v with no proof or bearer", err, expected)
	}
}
