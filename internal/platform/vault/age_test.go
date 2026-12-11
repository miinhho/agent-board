package vault

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"
)

func TestExplicitCustodyWithoutSourceFallback(t *testing.T) {
	identity := newIdentity(t)
	wrongIdentity := newIdentity(t)
	passphrase := []byte("correct fixture passphrase; never taken from env")
	wrongPassphrase := []byte("wrong fixture passphrase")
	snapshot, err := NewSnapshot(binding(), 23, map[EntryID]Entry{entryID: {Type: DatabasePassword, Value: []byte(secret)}})
	if err != nil {
		t.Fatal(err)
	}
	var publicKeyBundle, passphraseBundle bytes.Buffer
	if err := SealX25519(&publicKeyBundle, snapshot, identity.Recipient()); err != nil {
		t.Fatal(err)
	}
	if err := SealPassphrase(&passphraseBundle, snapshot, passphrase); err != nil {
		t.Fatal(err)
	}

	// Alternate sources are real and valid, not merely empty environment values.
	dir := t.TempDir()
	mountedPath := filepath.Join(dir, "vault.json")
	identityPath := filepath.Join(dir, "identity.txt")
	for path, contents := range map[string]string{mountedPath: validJSON, identityPath: identity.String()} {
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", dir)
	t.Setenv("APPDATA", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("AGENT_BOARD_VAULT_PATH", mountedPath)
	t.Setenv("AGE_IDENTITIES", identityPath)
	t.Setenv("AGE_PASSPHRASE", string(passphrase))

	for _, tc := range []struct {
		name string
		open func() (*Snapshot, error)
		want error
	}{
		{"selected passphrase", func() (*Snapshot, error) {
			return ReadPassphrase(bytes.NewReader(passphraseBundle.Bytes()), passphrase, binding())
		}, nil},
		{"selected native identity", func() (*Snapshot, error) {
			return ReadX25519(bytes.NewReader(publicKeyBundle.Bytes()), strings.NewReader(identity.String()+"\r\n"), binding())
		}, nil},
		{"wrong passphrase", func() (*Snapshot, error) {
			return ReadPassphrase(bytes.NewReader(passphraseBundle.Bytes()), wrongPassphrase, binding())
		}, ErrUnlock},
		{"wrong native identity", func() (*Snapshot, error) {
			return ReadX25519(bytes.NewReader(publicKeyBundle.Bytes()), strings.NewReader(wrongIdentity.String()), binding())
		}, ErrUnlock},
		{"no prompted passphrase", func() (*Snapshot, error) {
			return ReadPassphrase(bytes.NewReader(passphraseBundle.Bytes()), nil, binding())
		}, ErrCredential},
		{"malformed native identity", func() (*Snapshot, error) {
			return ReadX25519(bytes.NewReader(publicKeyBundle.Bytes()), strings.NewReader("test-secret-do-not-echo"), binding())
		}, ErrCredential},
		{"passphrase selected for native ciphertext", func() (*Snapshot, error) {
			return ReadPassphrase(bytes.NewReader(publicKeyBundle.Bytes()), passphrase, binding())
		}, ErrUnlock},
		{"identity selected for passphrase ciphertext", func() (*Snapshot, error) {
			return ReadX25519(bytes.NewReader(passphraseBundle.Bytes()), strings.NewReader(identity.String()), binding())
		}, ErrUnlock},
		{"passphrase source is plaintext", func() (*Snapshot, error) {
			return ReadPassphrase(strings.NewReader(validJSON), passphrase, binding())
		}, ErrUnlock},
		{"identity source is plaintext", func() (*Snapshot, error) {
			return ReadX25519(strings.NewReader(validJSON), strings.NewReader(identity.String()), binding())
		}, ErrUnlock},
		{"mounted source is encrypted", func() (*Snapshot, error) {
			return ReadMounted(bytes.NewReader(publicKeyBundle.Bytes()), binding())
		}, ErrInvalidSnapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.open()
			if tc.want != nil {
				requireRejected(t, got, err, tc.want)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			value, err := got.Resolve(Ref{ID: entryID, Type: DatabasePassword})
			if err != nil || string(value) != secret || got.Metadata().Generation != 23 {
				t.Fatal("selected custody did not recover the correct value and generation")
			}
		})
	}
}

func TestReadX25519PinnedAuthenticatesExactInputs(t *testing.T) {
	t.Parallel()
	identity := newIdentity(t)
	key := identity.String() + "\r\n"
	ciphertext := encryptFixture(t, []byte(validJSON), identity.Recipient())
	ciphertextPin, keyPin := sha256.Sum256(ciphertext), sha256.Sum256([]byte(key))
	got, err := ReadX25519Pinned(bytes.NewReader(ciphertext), strings.NewReader(key), binding(), ciphertextPin, keyPin)
	if err != nil {
		t.Fatal(err)
	}
	value, err := got.Resolve(Ref{ID: entryID, Type: DatabasePassword})
	if err != nil || string(value) != "pass" {
		t.Fatal("selected ciphertext did not resolve the expected value")
	}

	otherKey := newIdentity(t).String() + "\r\n"
	malformed := "test-secret-do-not-echo"
	otherCiphertext := encryptFixture(t, []byte(validJSON), identity.Recipient())
	for _, tc := range []struct {
		name                  string
		ciphertext, key       io.Reader
		ciphertextPin, keyPin [sha256.Size]byte
		want                  error
	}{
		{"ciphertext substitution", bytes.NewReader(otherCiphertext), strings.NewReader(key), ciphertextPin, keyPin, ErrContentMismatch},
		{"byte-only identity substitution", bytes.NewReader(ciphertext), strings.NewReader(identity.String() + "\n"), ciphertextPin, keyPin, ErrContentMismatch},
		{"stale pin before key parsing", bytes.NewReader(ciphertext), strings.NewReader(malformed), ciphertextPin, keyPin, ErrContentMismatch},
		{"pinned malformed key", bytes.NewReader(ciphertext), strings.NewReader(malformed), ciphertextPin, sha256.Sum256([]byte(malformed)), ErrCredential},
		{"pinned wrong key", bytes.NewReader(ciphertext), strings.NewReader(otherKey), ciphertextPin, sha256.Sum256([]byte(otherKey)), ErrUnlock},
		{"oversize ciphertext", strings.NewReader(strings.Repeat("a", maxCiphertextBytes+1)), strings.NewReader(key), ciphertextPin, keyPin, ErrTooLarge},
		{"oversize identity", bytes.NewReader(ciphertext), strings.NewReader(strings.Repeat("a", maxIdentityBytes+1)), ciphertextPin, keyPin, ErrTooLarge},
		{"ciphertext terminal error", &terminalErrorReader{Reader: bytes.NewReader(ciphertext)}, strings.NewReader(key), ciphertextPin, keyPin, ErrRead},
		{"identity terminal error", bytes.NewReader(ciphertext), &terminalErrorReader{Reader: strings.NewReader(key)}, ciphertextPin, keyPin, ErrRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := ReadX25519Pinned(tc.ciphertext, tc.key, binding(), tc.ciphertextPin, tc.keyPin)
			requireRejected(t, snapshot, err, tc.want)
		})
	}

	otherScope := binding()
	otherScope.ScopeID = "another-deployment"
	got, err = ReadX25519Pinned(bytes.NewReader(ciphertext), strings.NewReader(key), otherScope, ciphertextPin, keyPin)
	requireRejected(t, got, err, ErrBindingMismatch)
}

func TestAgeRejectsUnauthenticatedOrAdditionalData(t *testing.T) {
	t.Parallel()
	identity := newIdentity(t)
	// A full final chunk exercises the EOF check after successful chunk auth.
	const ageChunkBytes = 64 << 10
	cleartext := []byte(validJSON + strings.Repeat(" ", ageChunkBytes-len(validJSON)))
	ciphertext := encryptFixture(t, cleartext, identity.Recipient())
	corrupted := bytes.Clone(ciphertext)
	corrupted[len(corrupted)-1] ^= 1
	withTrailing := append(bytes.Clone(ciphertext), []byte(validJSON)...)
	for _, tc := range []struct {
		name string
		src  io.Reader
		want error
	}{
		{"truncated header", bytes.NewReader(ciphertext[:10]), ErrUnlock},
		{"truncated payload", bytes.NewReader(ciphertext[:len(ciphertext)-1]), ErrRead},
		{"invalid final authentication tag", bytes.NewReader(corrupted), ErrRead},
		{"trailing data after valid full chunk", bytes.NewReader(withTrailing), ErrRead},
		{"selected input errors after complete bytes", &terminalErrorReader{Reader: bytes.NewReader(ciphertext)}, ErrRead},
		{"oversize ciphertext", strings.NewReader("age-encryption.org/v1\n-> " + strings.Repeat("A", maxCiphertextBytes)), ErrTooLarge},
		{"additional custodian", bytes.NewReader(encryptFixture(t, cleartext, identity.Recipient(), newIdentity(t).Recipient())), ErrUnlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := ReadX25519(tc.src, strings.NewReader(identity.String()), binding())
			requireRejected(t, snapshot, err, tc.want)
		})
	}

	longCiphertext := encryptFixture(t, append(cleartext, []byte(" ")...), identity.Recipient())
	// Keep a valid first chunk containing the entire JSON, but remove the final chunk.
	got, err := ReadX25519(bytes.NewReader(longCiphertext[:len(longCiphertext)-17]), strings.NewReader(identity.String()), binding())
	requireRejected(t, got, err, ErrRead)
}

func TestReadersRejectIncompleteHandleReads(t *testing.T) {
	t.Parallel()
	snapshot, err := ReadMounted(&terminalErrorReader{Reader: strings.NewReader(validJSON)}, binding())
	requireRejected(t, snapshot, err, ErrRead)
	identity := newIdentity(t)
	ciphertext := encryptFixture(t, []byte(validJSON), identity.Recipient())
	for _, tc := range []struct {
		name string
		key  io.Reader
		want error
	}{
		{"oversize identity", strings.NewReader(strings.Repeat("A", maxIdentityBytes+1)), ErrTooLarge},
		{"additional identity", strings.NewReader(identity.String() + "\n" + newIdentity(t).String()), ErrTooLarge},
		{"unexpected trailing line", strings.NewReader(identity.String() + "\nextra"), ErrCredential},
		{"identity reader error", &terminalErrorReader{Reader: strings.NewReader(identity.String())}, ErrRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := ReadX25519(bytes.NewReader(ciphertext), tc.key, binding())
			requireRejected(t, snapshot, err, tc.want)
		})
	}
}

func TestSealSanitizesFinalWriteFailure(t *testing.T) {
	t.Parallel()
	snapshot, err := ReadMounted(strings.NewReader(validJSON), binding())
	if err != nil {
		t.Fatal(err)
	}
	recipient := newIdentity(t).Recipient()
	var complete bytes.Buffer
	if err := SealX25519(&complete, snapshot, recipient); err != nil {
		t.Fatal(err)
	}
	if err := SealX25519(&limitedWriter{remaining: complete.Len() - 1}, snapshot, recipient); err != ErrSeal {
		t.Fatal("sealing did not return a sanitized final-write error")
	}
}

func newIdentity(t *testing.T) *age.X25519Identity {
	t.Helper()
	//nolint:staticcheck // The vault's classical X25519 custody contract requires this key type.
	identity, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	return identity
}

func encryptFixture(t *testing.T, cleartext []byte, recipients ...age.Recipient) []byte {
	t.Helper()
	var dst bytes.Buffer
	w, err := age.Encrypt(&dst, recipients...)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(cleartext); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return dst.Bytes()
}

var errUnsanitized = errors.New("I/O failure with test-secret-do-not-echo")

type lenReader interface {
	io.Reader
	Len() int
}

type terminalErrorReader struct{ Reader lenReader }

func (r *terminalErrorReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 && r.Reader.Len() == 0 {
		return n, errUnsanitized
	}
	return n, err
}

type limitedWriter struct{ remaining int }

func (w *limitedWriter) Write(p []byte) (int, error) {
	if len(p) > w.remaining {
		return w.remaining, errUnsanitized
	}
	w.remaining -= len(p)
	return len(p), nil
}
