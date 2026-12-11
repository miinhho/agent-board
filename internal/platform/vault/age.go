package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"

	"filippo.io/age"
)

const (
	maxCiphertextBytes = maxSnapshotBytes + 4<<10 // One native stanza and age stream overhead.
	maxIdentityBytes   = 128
	maxPassphraseBytes = 4096
	scryptWorkFactor   = 18
)

var (
	ErrCredential = errors.New("invalid secret snapshot unlock material")
	ErrUnlock     = errors.New("cannot unlock secret snapshot with selected custody mode")
	ErrSeal       = errors.New("cannot seal secret snapshot")
)

// ReadPassphrase takes a passphrase acquired by the caller from a protected
// prompt. It consumes only the selected age stream, never mounted plaintext.
func ReadPassphrase(src io.Reader, passphrase []byte, expected Binding) (*Snapshot, error) {
	if !validPassphrase(passphrase) {
		return nil, ErrCredential
	}
	identity, err := age.NewScryptIdentity(string(passphrase))
	if err != nil {
		return nil, ErrCredential
	}
	identity.SetMaxWorkFactor(scryptWorkFactor)
	return readAge(src, "scrypt", identity, expected)
}

// ReadX25519 takes separately opened ciphertext and private-identity handles.
// Identity input is one native age X25519 key line (optional LF or CRLF). The
// caller owns path/ACL validation, isolation of the two handles, and closing.
func ReadX25519(src, identitySrc io.Reader, expected Binding) (*Snapshot, error) {
	var storage [maxIdentityBytes + 1]byte
	defer clear(storage[:])
	key, err := readIdentityBytes(identitySrc, &storage)
	if err != nil {
		return nil, err
	}
	return readX25519(src, key, expected)
}

// ReadX25519Pinned authenticates both complete inputs against trusted enrollment
// pins and unlocks only the verified bytes. The caller owns both handles.
func ReadX25519Pinned(src, identitySrc io.Reader, expected Binding, ciphertextPin, identityPin [sha256.Size]byte) (*Snapshot, error) {
	ciphertext, err := io.ReadAll(&boundedReader{src: src, remaining: maxCiphertextBytes})
	if err != nil {
		return nil, err
	}
	var storage [maxIdentityBytes + 1]byte
	defer clear(storage[:])
	key, err := readIdentityBytes(identitySrc, &storage)
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(ciphertext) != ciphertextPin || sha256.Sum256(key) != identityPin {
		return nil, ErrContentMismatch
	}
	return readX25519(bytes.NewReader(ciphertext), key, expected)
}

func readIdentityBytes(src io.Reader, storage *[maxIdentityBytes + 1]byte) ([]byte, error) {
	n, err := io.ReadFull(&boundedReader{src: src, remaining: maxIdentityBytes}, storage[:])
	if n > maxIdentityBytes {
		return nil, ErrTooLarge
	}
	if err != io.EOF && err != io.ErrUnexpectedEOF {
		return nil, err
	}
	return storage[:n], nil
}

func readX25519(src io.Reader, key []byte, expected Binding) (*Snapshot, error) {
	if line, found := bytes.CutSuffix(key, []byte("\n")); found {
		key, _ = bytes.CutSuffix(line, []byte("\r"))
	}
	identity, err := age.ParseX25519Identity(string(key))
	if err != nil {
		return nil, ErrCredential
	}
	return readAge(src, "X25519", identity, expected)
}

func readAge(src io.Reader, stanzaType string, identity age.Identity, expected Binding) (*Snapshot, error) {
	ciphertext := &boundedReader{src: src, remaining: maxCiphertextBytes}
	plain, err := age.Decrypt(ciphertext, singleRecipientIdentity{identity, stanzaType})
	if err != nil {
		if ciphertext.err != nil && ciphertext.err != io.EOF {
			return nil, ciphertext.err
		}
		return nil, ErrUnlock
	}
	snapshot, err := readSnapshot(plain, expected, nil)
	if ciphertext.err != nil && ciphertext.err != io.EOF {
		return nil, ciphertext.err
	}
	return snapshot, err
}

// In particular, a second X25519 recipient is a second custodian; age alone
// permits it, but this vault does not.
type singleRecipientIdentity struct {
	age.Identity
	stanzaType string
}

func (i singleRecipientIdentity) Unwrap(stanzas []*age.Stanza) ([]byte, error) {
	if len(stanzas) != 1 || stanzas[0].Type != i.stanzaType {
		return nil, age.ErrIncorrectIdentity
	}
	return i.Identity.Unwrap(stanzas)
}

// SealPassphrase writes only age ciphertext to a caller-owned staging writer.
// It does not publish, sync, replace, or close any filesystem object.
func SealPassphrase(dst io.Writer, snapshot *Snapshot, passphrase []byte) error {
	if !validPassphrase(passphrase) {
		return ErrCredential
	}
	recipient, err := age.NewScryptRecipient(string(passphrase))
	if err != nil {
		return ErrCredential
	}
	recipient.SetWorkFactor(scryptWorkFactor)
	return seal(dst, snapshot, recipient)
}

// SealX25519 writes staged ciphertext for exactly one public recipient. A
// recipient lets anyone seal replacement data; it does not authenticate authors.
func SealX25519(dst io.Writer, snapshot *Snapshot, recipient *age.X25519Recipient) error {
	if recipient == nil {
		return ErrCredential
	}
	return seal(dst, snapshot, recipient)
}

func seal(dst io.Writer, snapshot *Snapshot, recipient age.Recipient) error {
	if snapshot == nil || snapshot.generation == 0 {
		return ErrInvalidSnapshot
	}
	data, err := json.Marshal(wireSnapshot{
		Version: snapshotVersion, ScopeID: snapshot.binding.ScopeID, Roles: snapshot.binding.Roles,
		Generation: snapshot.generation, Entries: snapshot.entries,
	})
	defer clear(data)
	if err != nil {
		return ErrSeal
	}
	if len(data) > maxSnapshotBytes {
		return ErrTooLarge
	}
	out, err := age.Encrypt(dst, recipient)
	if err != nil {
		return ErrSeal
	}
	if _, err := out.Write(data); err != nil {
		return ErrSeal
	}
	if err := out.Close(); err != nil {
		return ErrSeal
	}
	return nil
}

func validPassphrase(passphrase []byte) bool {
	return len(passphrase) > 0 && len(passphrase) <= maxPassphraseBytes
}
