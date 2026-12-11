package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

const (
	entryID   EntryID = "c847896412bc3bdc10e44f5be18f103d"
	otherID   EntryID = "e21f6a180d7b4d47a9bd5739e04da722"
	secret            = "test-secret-do-not-echo\x00\xff"
	entryJSON         = `{"type":"database_password","value":"cGFzcw=="}`
	validJSON         = `{"version":1,"scope_id":"deployment-01","roles":["workspace","inbox"],"generation":17,"entries":{"` + string(entryID) + `":` + entryJSON + `}}`
)

func binding() Binding {
	return Binding{ScopeID: "deployment-01", Roles: []string{"inbox", "workspace"}}
}

func TestReadMountedPinnedRejectsSameScopeSubstitution(t *testing.T) {
	t.Parallel()
	pin := sha256.Sum256([]byte(validJSON))
	snapshot, err := ReadMountedPinned(strings.NewReader(validJSON), binding(), pin)
	if err != nil {
		t.Fatal(err)
	}
	value, err := snapshot.Resolve(Ref{ID: entryID, Type: DatabasePassword})
	if err != nil || string(value) != "pass" {
		t.Fatal("the pinned snapshot did not resolve the expected value")
	}
	substitution := strings.Replace(validJSON, "cGFzcw==", "cGFzczI=", 1)
	_, err = ReadMountedPinned(strings.NewReader(substitution), binding(), pin)
	if !errors.Is(err, ErrContentMismatch) {
		t.Fatalf("substituted value under the same binding and generation: %v", err)
	}
}

func TestSnapshotMetadataAndTypedResolution(t *testing.T) {
	t.Parallel()
	deployment := binding()
	values := map[EntryID]Entry{
		otherID: {Type: TLSPrivateKey, Value: []byte("another secret")},
		entryID: {Type: DatabasePassword, Value: []byte(secret)},
	}
	snapshot, err := NewSnapshot(deployment, 17, values)
	if err != nil {
		t.Fatal(err)
	}
	deployment.Roles[0] = "wrong"
	clear(values[entryID].Value)
	delete(values, otherID)
	metadata := snapshot.Metadata()
	data, err := json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"scope_id":"deployment-01","roles":["inbox","workspace"],"generation":17,"entries":[{"id":"` + string(entryID) + `","type":"database_password"},{"id":"` + string(otherID) + `","type":"tls_private_key"}]}`
	if string(data) != want {
		t.Fatal("metadata contained unexpected fields or omitted entry references")
	}
	const redacted = "[redacted secret snapshot]"
	if fmt.Sprintf("%+v %#v %d %d", snapshot, *snapshot, snapshot, *snapshot) != strings.Repeat(redacted+" ", 3)+redacted {
		t.Fatal("snapshot formatting returned unredacted data")
	}
	metadata.Roles[0] = "wrong"
	metadata.Entries[0] = Ref{}
	if snapshot.Metadata().Roles[0] != "inbox" || snapshot.Metadata().Entries[0].ID != entryID {
		t.Fatal("metadata mutated the loaded snapshot")
	}
	ref := Ref{ID: entryID, Type: DatabasePassword}
	got, err := snapshot.Resolve(ref)
	if err != nil || string(got) != secret {
		t.Fatal("failed to resolve owned typed input")
	}
	clear(got)
	if got, err := snapshot.Resolve(ref); err != nil || string(got) != secret {
		t.Fatal("consumer modified the loaded snapshot")
	}
	for _, tc := range []struct {
		ref  Ref
		want error
	}{
		{Ref{ID: entryID, Type: TLSPrivateKey}, ErrEntryType},
		{Ref{ID: "f847896412bc3bdc10e44f5be18f103d", Type: DatabasePassword}, ErrEntryNotFound},
	} {
		if got, err := snapshot.Resolve(tc.ref); got != nil || err != tc.want {
			t.Fatal("resolved absent or wrong-type reference")
		}
	}
}

func TestSnapshotRejectsMalformedEntryBeforeValueSize(t *testing.T) {
	t.Parallel()
	entries := map[EntryID]Entry{
		entryID:     {Type: DatabasePassword, Value: make([]byte, maxEntryBytes+1)},
		"not-an-id": {Type: DatabasePassword, Value: []byte(secret)},
	}
	for range 32 {
		snapshot, err := NewSnapshot(binding(), 17, entries)
		requireRejected(t, snapshot, err, ErrInvalidSnapshot)
	}
}

func TestMountedAndAgeShareStrictDecoder(t *testing.T) {
	t.Parallel()
	identity := newIdentity(t)
	for _, tc := range []struct {
		name string
		data string
		want error
	}{
		{"valid with reordered roles", validJSON + "\n", nil},
		{"wrong scope", strings.Replace(validJSON, "deployment-01", "deployment-10", 1), ErrBindingMismatch},
		{"role subset", strings.Replace(validJSON, `"workspace","inbox"`, `"inbox"`, 1), ErrBindingMismatch},
		{"role superset", strings.Replace(validJSON, `"workspace","inbox"`, `"workspace","inbox","gateway"`, 1), ErrBindingMismatch},
		{"different roles", strings.Replace(validJSON, `"workspace"`, `"gateway"`, 1), ErrBindingMismatch},
		{"duplicate roles", strings.Replace(validJSON, `"workspace"`, `"inbox"`, 1), ErrInvalidSnapshot},
		{"unknown version", strings.Replace(validJSON, `"version":1`, `"version":2`, 1), ErrInvalidSnapshot},
		{"fractional generation", strings.Replace(validJSON, ":17,", ":17.0,", 1), ErrInvalidSnapshot},
		{"zero generation", strings.Replace(validJSON, ":17,", ":0,", 1), ErrInvalidSnapshot},
		{"overflow generation", strings.Replace(validJSON, ":17,", ":18446744073709551616,", 1), ErrInvalidSnapshot},
		{"missing generation", strings.Replace(validJSON, `"generation":17,`, "", 1), ErrInvalidSnapshot},
		{"unknown type", strings.Replace(validJSON, `"database_password"`, `"`+"test-secret-do-not-echo"+`"`, 1), ErrInvalidSnapshot},
		{"non-opaque ID", strings.Replace(validJSON, string(entryID), "db-production-password", 1), ErrInvalidSnapshot},
		{"noncanonical ID", strings.Replace(validJSON, string(entryID), strings.ToUpper(string(entryID)), 1), ErrInvalidSnapshot},
		{"duplicate root field", strings.Replace(validJSON, `"scope_id":`, `"scope_\u0069d":"deployment-01","scope_id":`, 1), ErrInvalidSnapshot},
		{"duplicate entry ID", strings.Replace(validJSON, entryJSON, entryJSON+`,"`+string(entryID)+`":`+entryJSON, 1), ErrInvalidSnapshot},
		{"duplicate entry field", strings.Replace(validJSON, `"value":`, `"value":"cGFzcw==","value":`, 1), ErrInvalidSnapshot},
		{"unknown root field", validJSON[:len(validJSON)-1] + `,"extra":"test-secret-do-not-echo"}`, ErrInvalidSnapshot},
		{"unknown entry field", strings.Replace(validJSON, entryJSON, `{"type":"database_password","value":"cGFzcw==","extra":0}`, 1), ErrInvalidSnapshot},
		{"wrong field case", strings.Replace(validJSON, `"scope_id"`, `"SCOPE_ID"`, 1), ErrInvalidSnapshot},
		{"noncanonical base64", strings.Replace(validJSON, `cGFzcw==`, `cGFzcx==`, 1), ErrInvalidSnapshot},
		{"base64 with newline", strings.Replace(validJSON, `cGFzcw==`, `cGFz\ncw==`, 1), ErrInvalidSnapshot},
		{"malformed base64", strings.Replace(validJSON, `cGFzcw==`, "test-secret-do-not-echo", 1), ErrInvalidSnapshot},
		{"malformed UTF-8", strings.Replace(validJSON, `cGFzcw==`, "\xff", 1), ErrInvalidSnapshot},
		{"unpaired surrogate", strings.Replace(validJSON, `cGFzcw==`, `\uD800`, 1), ErrInvalidSnapshot},
		{"empty value", strings.Replace(validJSON, `cGFzcw==`, ``, 1), ErrInvalidSnapshot},
		{"null entries", strings.Replace(validJSON, `{"`+string(entryID)+`":`+entryJSON+`}`, "null", 1), ErrInvalidSnapshot},
		{"trailing JSON", validJSON + `{"extra":"test-secret-do-not-echo"}`, ErrInvalidSnapshot},
		{"truncated document", validJSON[:len(validJSON)-1], ErrInvalidSnapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mounted, mountedErr := ReadMounted(strings.NewReader(tc.data), binding())
			ciphertext := encryptFixture(t, []byte(tc.data), identity.Recipient())
			encrypted, encryptedErr := ReadX25519(bytes.NewReader(ciphertext), strings.NewReader(identity.String()), binding())
			if tc.want != nil {
				requireRejected(t, mounted, mountedErr, tc.want)
				requireRejected(t, encrypted, encryptedErr, tc.want)
				return
			}
			for _, result := range []struct {
				snapshot *Snapshot
				err      error
			}{{mounted, mountedErr}, {encrypted, encryptedErr}} {
				if result.err != nil {
					t.Fatal(result.err)
				}
				value, err := result.snapshot.Resolve(Ref{ID: entryID, Type: DatabasePassword})
				if err != nil || string(value) != "pass" || result.snapshot.Metadata().Generation != 17 {
					t.Fatal("valid bundle did not preserve its required value and generation")
				}
			}
		})
	}
}

func TestSnapshotDecodeBounds(t *testing.T) {
	t.Parallel()
	identity := newIdentity(t)
	type decodeCase struct {
		name string
		data string
		want error
	}
	cases := []decodeCase{
		{"maximum wire bytes", validJSON + strings.Repeat(" ", maxSnapshotBytes-len(validJSON)), nil},
		{"oversize wire", validJSON + strings.Repeat(" ", maxSnapshotBytes-len(validJSON)+1), ErrTooLarge},
		{"oversize entry", strings.Replace(validJSON, `cGFzcw==`, base64.StdEncoding.EncodeToString(make([]byte, maxEntryBytes+1)), 1), ErrTooLarge},
	}
	for _, tc := range []struct {
		name       string
		count      int
		valueBytes int
		lastBytes  int
	}{
		{"oversize entry count", maxEntries + 1, 1, 1},
		{"oversize combined values", maxValueBytes/maxEntryBytes + 1, maxEntryBytes, maxValueBytes%maxEntryBytes + 1},
	} {
		value := make([]byte, tc.valueBytes)
		wire := wireSnapshot{Version: snapshotVersion, ScopeID: binding().ScopeID, Roles: binding().Roles, Generation: 17, Entries: make(map[EntryID]Entry, tc.count)}
		for i := range tc.count {
			entryValue := value
			if i == tc.count-1 {
				entryValue = value[:tc.lastBytes]
			}
			wire.Entries[EntryID(fmt.Sprintf("%032x", i))] = Entry{Type: DatabasePassword, Value: entryValue}
		}
		encoded, err := json.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		cases = append(cases, decodeCase{tc.name, string(encoded), ErrTooLarge})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mounted, mountedErr := ReadMounted(strings.NewReader(tc.data), binding())
			ciphertext := encryptFixture(t, []byte(tc.data), identity.Recipient())
			encrypted, encryptedErr := ReadX25519(bytes.NewReader(ciphertext), strings.NewReader(identity.String()), binding())
			if tc.want != nil {
				requireRejected(t, mounted, mountedErr, tc.want)
				requireRejected(t, encrypted, encryptedErr, tc.want)
				return
			}
			if mountedErr != nil || encryptedErr != nil || mounted.Metadata().Generation != 17 || encrypted.Metadata().Generation != 17 {
				t.Fatalf("generation failed at exact wire bound: mounted %v, age %v", mountedErr, encryptedErr)
			}
		})
	}
}

func requireRejected(t *testing.T, snapshot *Snapshot, err, want error) {
	t.Helper()
	if snapshot != nil || err != want {
		t.Fatalf("expected sanitized %v and no snapshot; error type %T, snapshot returned: %t", want, err, snapshot != nil)
	}
}
