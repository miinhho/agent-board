package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
)

type wireSnapshot struct {
	Version    uint64            `json:"version"`
	ScopeID    string            `json:"scope_id"`
	Roles      []string          `json:"roles"`
	Generation uint64            `json:"generation"`
	Entries    map[EntryID]Entry `json:"entries"`
}

// ReadMounted decodes one snapshot from a handle already selected and opened
// under the caller's trust policy. It does not open, reopen, or close anything.
func ReadMounted(src io.Reader, expected Binding) (*Snapshot, error) {
	return readSnapshot(src, expected, nil)
}

// ReadMountedPinned authenticates the complete mounted input against the
// launcher's immutable content pin before interpreting its contents.
func ReadMountedPinned(src io.Reader, expected Binding, pin [sha256.Size]byte) (*Snapshot, error) {
	return readSnapshot(src, expected, &pin)
}

func readSnapshot(src io.Reader, expected Binding, pin *[sha256.Size]byte) (*Snapshot, error) {
	expected, err := normalizeBinding(expected)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(&boundedReader{src: src, remaining: maxSnapshotBytes})
	defer clear(data)
	if err != nil {
		return nil, err
	}
	if pin != nil && sha256.Sum256(data) != *pin {
		return nil, ErrContentMismatch
	}

	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var wire wireSnapshot
	if err := object(d, func(field string) (err error) {
		switch field {
		case "version":
			wire.Version, err = uintToken(d)
		case "scope_id":
			wire.ScopeID, err = stringToken(d)
		case "roles":
			wire.Roles, err = roleTokens(d)
		case "generation":
			wire.Generation, err = uintToken(d)
		case "entries":
			wire.Entries, err = decodeEntries(d)
		default:
			return ErrInvalidSnapshot
		}
		return err
	}); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF || wire.Version != snapshotVersion || wire.Generation == 0 || wire.Entries == nil {
		return nil, ErrInvalidSnapshot
	}
	binding, err := normalizeBinding(Binding{ScopeID: wire.ScopeID, Roles: wire.Roles})
	if err != nil {
		return nil, err
	}
	if binding.ScopeID != expected.ScopeID || !slices.Equal(binding.Roles, expected.Roles) {
		return nil, ErrBindingMismatch
	}
	return &Snapshot{binding: binding, generation: wire.Generation, entries: wire.Entries}, nil
}

func decodeEntries(d *json.Decoder) (map[EntryID]Entry, error) {
	entries := make(map[EntryID]Entry)
	total := 0
	err := object(d, func(key string) error {
		id := EntryID(key)
		if !validID(id) {
			return ErrInvalidSnapshot
		}
		if len(entries) == maxEntries {
			return ErrTooLarge
		}
		entry, err := decodeEntry(d)
		if err != nil {
			return err
		}
		if len(entry.Value) > maxValueBytes-total {
			return ErrTooLarge
		}
		total += len(entry.Value)
		entries[id] = entry
		return nil
	})
	return entries, err
}

func decodeEntry(d *json.Decoder) (Entry, error) {
	var entry Entry
	err := object(d, func(field string) error {
		s, err := stringToken(d)
		if err != nil {
			return err
		}
		switch field {
		case "type":
			entry.Type = EntryType(s)
		case "value":
			if len(s) > base64.StdEncoding.EncodedLen(maxEntryBytes) {
				return ErrTooLarge
			}
			if strings.ContainsAny(s, "\r\n") {
				return ErrInvalidSnapshot
			}
			entry.Value, err = base64.StdEncoding.Strict().DecodeString(s)
			if err != nil {
				return ErrInvalidSnapshot
			}
			if len(entry.Value) > maxEntryBytes {
				return ErrTooLarge
			}
		default:
			return ErrInvalidSnapshot
		}
		return nil
	})
	if err != nil {
		return Entry{}, err
	}
	if !validType(entry.Type) || len(entry.Value) == 0 {
		return Entry{}, ErrInvalidSnapshot
	}
	return entry, nil
}

func roleTokens(d *json.Decoder) ([]string, error) {
	if !takeDelim(d, '[') {
		return nil, ErrInvalidSnapshot
	}
	var roles []string
	for d.More() {
		if len(roles) == maxRoles {
			return nil, ErrTooLarge
		}
		role, err := stringToken(d)
		if err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}
	if !takeDelim(d, ']') {
		return nil, ErrInvalidSnapshot
	}
	return roles, nil
}

// Read exact keys at each object boundary. encoding/json's ordinary struct/map
// decoding would accept case-folded keys and silently overwrite duplicates.
func object(d *json.Decoder, field func(string) error) error {
	if !takeDelim(d, '{') {
		return ErrInvalidSnapshot
	}
	seen := make(map[string]struct{})
	for d.More() {
		name, err := stringToken(d)
		if err != nil {
			return err
		}
		if _, duplicate := seen[name]; duplicate {
			return ErrInvalidSnapshot
		}
		if err := field(name); err != nil {
			return err
		}
		seen[name] = struct{}{}
	}
	if !takeDelim(d, '}') {
		return ErrInvalidSnapshot
	}
	return nil
}

func takeDelim(d *json.Decoder, delimiter json.Delim) bool {
	token, err := d.Token()
	return err == nil && token == delimiter
}

func stringToken(d *json.Decoder) (string, error) {
	token, err := d.Token()
	if s, ok := token.(string); ok && err == nil {
		return s, nil
	}
	return "", ErrInvalidSnapshot
}

func uintToken(d *json.Decoder) (uint64, error) {
	token, err := d.Token()
	if number, ok := token.(json.Number); ok && err == nil {
		if n, err := strconv.ParseUint(string(number), 10, 64); err == nil {
			return n, nil
		}
	}
	return 0, ErrInvalidSnapshot
}

// Accept the exact limit only if the next read really reaches EOF. Keep the
// terminal error sticky in case a buffered reader got bytes and an error at once.
type boundedReader struct {
	src       io.Reader
	remaining int
	err       error
}

func (r *boundedReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.src.Read(p[:min(len(p), r.remaining+1)])
	r.remaining -= n
	switch {
	case r.remaining < 0:
		err = ErrTooLarge
	case err != nil && err != io.EOF:
		err = ErrRead
	}
	r.err = err
	return n, err
}
