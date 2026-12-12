package command

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"
)

var (
	ErrInvalidCommandInput   = errors.New("invalid approved command input")
	ErrCommandOutputOverflow = errors.New("approved command output exceeds its limit")
	ErrCommandNonzeroExit    = errors.New("approved command exited with a nonzero status")
	ErrInvalidCommandOutput  = errors.New("invalid approved command output")
)

// ValidateObject rejects duplicate keys so a schema validator and a program
// cannot choose different values when JSON is forwarded unchanged.
func ValidateObject(input json.RawMessage, maxBytes int) error {
	if len(input) > maxBytes {
		return fmt.Errorf("%w: input exceeds its byte limit", ErrInvalidCommandInput)
	}
	object := bytes.TrimLeft(input, " \t\r\n")
	if len(object) == 0 || object[0] != '{' || !utf8.Valid(input) {
		return fmt.Errorf("%w: expected one JSON object", ErrInvalidCommandInput)
	}
	decoder := json.NewDecoder(bytes.NewReader(object))
	decoder.UseNumber()
	if _, err := decoder.Token(); err != nil || !uniqueJSONContainer(decoder, '{') ||
		len(bytes.TrimLeft(object[decoder.InputOffset():], " \t\r\n")) != 0 {
		return fmt.Errorf("%w: expected one JSON object with unique keys", ErrInvalidCommandInput)
	}
	return nil
}

func uniqueJSONContainer(decoder *json.Decoder, open json.Delim) bool {
	var names map[string]struct{}
	for decoder.More() {
		if open == '{' {
			token, err := decoder.Token()
			name, ok := token.(string)
			if err != nil || !ok {
				return false
			}
			if _, duplicate := names[name]; duplicate {
				return false
			}
			if names == nil {
				names = make(map[string]struct{})
			}
			names[name] = struct{}{}
		}
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		if child, ok := token.(json.Delim); ok && !uniqueJSONContainer(decoder, child) {
			return false
		}
	}
	end, err := decoder.Token()
	return err == nil && (open == '{' && end == json.Delim('}') || open == '[' && end == json.Delim(']'))
}
