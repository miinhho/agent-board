package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"reflect"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/app/config/internal/input"
)

var errFile = errors.New("cannot read deployment file")

// Deployments control these paths; mounted symlinks are supported. Check the
// file type before opening it, and bound the read even if its size changes.
func readFile(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errFile
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errFile
	}
	defer func() { _ = f.Close() }()
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, errFile
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) == 0 || int64(len(b)) > limit {
		clear(b)
		return nil, errFile
	}
	return b, nil
}

func decodeJSON[T any](data []byte, dst *T) bool {
	if !utf8.Valid(data) || !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
		return false
	}
	keys := json.NewDecoder(bytes.NewReader(data))
	keys.UseNumber()
	return input.CheckJSONKeys(keys, reflect.TypeFor[T](), true) == nil && json.Unmarshal(data, dst) == nil
}
