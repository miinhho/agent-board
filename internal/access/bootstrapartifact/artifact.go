// Package bootstrapartifact keeps the first Access administrator's bearer in
// an immutable, single-recipient age artifact.
package bootstrapartifact

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"strings"
	"unicode"
	"unicode/utf8"

	"filippo.io/age"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

const (
	artifactName     = "first-admin.age"
	artifactRole     = "access-first-admin"
	generation       = 1
	maxArtifactBytes = 8 << 10
	maxIdentityBytes = 128
)

var (
	ErrMissing       = errors.New("first-admin artifact is absent")
	ErrConflict      = errors.New("first-admin artifact cannot be verified as the exact staged artifact")
	ErrStorage       = errors.New("cannot read or durably stage first-admin artifact")
	ErrInvalidIntent = errors.New("invalid first-admin intent")
	ErrInvalidKey    = errors.New("invalid first-admin age identity")
)

// Stage creates a bearer only when the final leaf is absent. An exact retry
// reestablishes durability without replacing it. The caller holds the offline
// maintenance lock and owns the pinned, private, fsyncable dir and key bytes.
// A storage error may leave the final leaf in place for an exact retry.
func Stage(dir *os.File, key []byte, intent access.BootstrapIntent) error {
	defer runtime.KeepAlive(dir)
	binding, canonical, err := canonicalIntent(intent)
	if err != nil {
		return err
	}
	bearer, err := load(dir, key, binding, canonical)
	clear(bearer)
	if err != ErrMissing {
		return err
	}
	recipient, err := selectedRecipient(key)
	if err != nil {
		return err
	}
	value := append(append(canonical, '\n'), access.GenerateBearer()...)
	defer clear(value)
	id := vault.EntryID(randomID())
	snapshot, err := vault.NewSnapshot(binding, generation, map[vault.EntryID]vault.Entry{
		id: {Type: vault.FirstAdminArtifact, Value: value},
	})
	if err != nil {
		return ErrInvalidIntent
	}
	return publishArtifact(dir, func(out io.Writer) error { return vault.SealX25519(out, snapshot, recipient) })
}

// Load validates and re-syncs the final leaf before returning the receipt and
// bearer for the Access transaction. It never writes a leaf or mints a bearer.
// The caller holds the same offline maintenance lock as Stage.
func Load(dir *os.File, key []byte, intent access.BootstrapIntent) (access.BootstrapStageReceipt, string, error) {
	defer runtime.KeepAlive(dir)
	binding, canonical, err := canonicalIntent(intent)
	if err != nil {
		return access.BootstrapStageReceipt{}, "", err
	}
	bearer, err := load(dir, key, binding, canonical)
	if err != nil {
		return access.BootstrapStageReceipt{}, "", err
	}
	defer clear(bearer)
	return access.BootstrapStageReceipt{Intent: intent, BearerDigest: sha256.Sum256(bearer)}, string(bearer), nil
}

func canonicalIntent(intent access.BootstrapIntent) (vault.Binding, []byte, error) {
	if len(intent.AuthorityID) == 0 || len(intent.AuthorityID) > 128 || strings.ContainsFunc(intent.AuthorityID, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' && r != '_' && r != '.'
	}) || intent.Principal.Kind != identity.User || !validText(intent.Principal.SubjectID, 256) ||
		!validText(intent.RequestID, 128) || !validText(intent.CredentialID, 128) {
		return vault.Binding{}, nil, ErrInvalidIntent
	}
	binding := vault.Binding{ScopeID: intent.AuthorityID, Roles: []string{artifactRole}}
	// The encrypted entry is this ordered JSON record, an LF, and the bearer.
	canonical, err := json.Marshal(struct {
		AuthorityID  string        `json:"authority_id"`
		RequestID    string        `json:"request_id"`
		Kind         identity.Kind `json:"principal_kind"`
		SubjectID    string        `json:"principal_id"`
		CredentialID string        `json:"credential_id"`
	}{intent.AuthorityID, intent.RequestID, intent.Principal.Kind, intent.Principal.SubjectID, intent.CredentialID})
	if err != nil {
		return vault.Binding{}, nil, ErrInvalidIntent
	}
	return binding, canonical, nil
}

func validText(s string, maxBytes int) bool {
	return len(s) > 0 && len(s) <= maxBytes && utf8.ValidString(s) && strings.TrimSpace(s) == s && !strings.ContainsFunc(s, unicode.IsControl)
}

func selectedRecipient(key []byte) (*age.X25519Recipient, error) {
	if len(key) > maxIdentityBytes {
		return nil, ErrInvalidKey
	}
	if line, found := bytes.CutSuffix(key, []byte("\n")); found {
		key, _ = bytes.CutSuffix(line, []byte("\r"))
	}
	id, err := age.ParseX25519Identity(string(key))
	if err != nil {
		return nil, ErrInvalidKey
	}
	return id.Recipient(), nil
}

func load(dir *os.File, key []byte, binding vault.Binding, canonical []byte) ([]byte, error) {
	file, err := openArtifact(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	if len(key) > maxIdentityBytes {
		return nil, ErrInvalidKey
	}
	limited := &io.LimitedReader{R: file, N: maxArtifactBytes + 1}
	snapshot, err := vault.ReadX25519(limited, bytes.NewReader(key), binding)
	if err == vault.ErrCredential {
		return nil, ErrInvalidKey
	}
	if err != nil || limited.N == 0 {
		return nil, ErrConflict
	}
	metadata := snapshot.Metadata()
	if metadata.Generation != generation || len(metadata.Entries) != 1 || metadata.Entries[0].Type != vault.FirstAdminArtifact {
		return nil, ErrConflict
	}
	value, err := snapshot.Resolve(metadata.Entries[0])
	if err != nil {
		return nil, ErrConflict
	}
	stored, bearer, ok := bytes.Cut(value, []byte("\n"))
	if !ok || !bytes.Equal(stored, canonical) || !validBearer(bearer) {
		clear(value)
		return nil, ErrConflict
	}
	if file.Sync() != nil || dir.Sync() != nil {
		clear(value)
		return nil, ErrStorage
	}
	return bearer, nil
}

func validBearer(bearer []byte) bool {
	var raw [32]byte
	defer clear(raw[:])
	encoding := base64.RawURLEncoding.Strict()
	if len(bearer) != encoding.EncodedLen(len(raw)) {
		return false
	}
	n, err := encoding.Decode(raw[:], bearer)
	return err == nil && n == len(raw)
}

func randomID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}
