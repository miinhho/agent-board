// Package config validates configuration inputs without activating any services.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"

	"github.com/miinhho/agent-board/internal/app/config/internal/input"
)

func decodeConfiguredJSON[T any](data []byte, dst *T) error {
	keys := json.NewDecoder(bytes.NewReader(data))
	keys.UseNumber()
	if err := input.CheckJSONKeys(keys, reflect.TypeFor[T](), false); err != nil {
		return errors.New("invalid or ambiguous configuration JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return errors.New("configuration has an unknown field, invalid type, or malformed value")
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("configuration must contain exactly one JSON object")
	}
	return nil
}
