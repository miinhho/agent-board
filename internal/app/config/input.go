// Package config validates configuration inputs without activating any services.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"unicode/utf8"
)

var ErrFile = errors.New("cannot read deployment file")

// Deployments control these paths; mounted symlinks are supported. Check the
// file type before opening it, and bound the read even if its size changes.
func ReadFile(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, ErrFile
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, ErrFile
	}
	defer func() { _ = f.Close() }()
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, ErrFile
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) == 0 || int64(len(b)) > limit {
		clear(b)
		return nil, ErrFile
	}
	return b, nil
}

func DecodeDeploymentJSON[T any](data []byte, dst *T) bool {
	if !utf8.Valid(data) || !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
		return false
	}
	keys := json.NewDecoder(bytes.NewReader(data))
	keys.UseNumber()
	return checkJSONKeys(keys, reflect.TypeFor[T](), true) == nil && json.Unmarshal(data, dst) == nil
}

func DecodeConfiguredJSON[T any](data []byte, dst *T) error {
	keys := json.NewDecoder(bytes.NewReader(data))
	keys.UseNumber()
	if err := checkJSONKeys(keys, reflect.TypeFor[T](), false); err != nil {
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

// Struct field names are exact. Map keys and embedded schemas retain their
// case-sensitive meanings rather than being folded like Go struct fields.
func checkJSONKeys(dec *json.Decoder, shape reflect.Type, rejectNull bool) error {
	if shape != nil && shape.Kind() == reflect.Pointer {
		shape = shape.Elem()
	}
	if shape == reflect.TypeFor[json.RawMessage]() {
		shape = nil
	}
	token, err := dec.Token()
	if err != nil {
		return err
	}
	if rejectNull && token == nil {
		return errors.New("null configuration value")
	}
	switch token {
	case json.Delim('{'):
		var fields map[string]reflect.Type
		var member reflect.Type
		if shape != nil {
			switch shape.Kind() {
			case reflect.Struct:
				fields = make(map[string]reflect.Type, shape.NumField())
				for i := range shape.NumField() {
					field := shape.Field(i)
					name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
					if !field.IsExported() || name == "-" {
						continue
					}
					if name == "" {
						name = field.Name
					}
					fields[name] = field.Type
				}
			case reflect.Map:
				member = shape.Elem()
			}
		}
		seen := map[string]struct{}{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			name := key.(string)
			if _, ok := seen[name]; ok {
				return errors.New("duplicate configuration object key")
			}
			seen[name] = struct{}{}
			if fields != nil {
				var known bool
				member, known = fields[name]
				if !known {
					return errors.New("unknown configuration field")
				}
			}
			if err := checkJSONKeys(dec, member, rejectNull); err != nil {
				return err
			}
		}
		_, err = dec.Token()
	case json.Delim('['):
		var member reflect.Type
		if shape != nil && (shape.Kind() == reflect.Slice || shape.Kind() == reflect.Array) {
			member = shape.Elem()
		}
		for dec.More() {
			if err := checkJSONKeys(dec, member, rejectNull); err != nil {
				return err
			}
		}
		_, err = dec.Token()
	}
	return err
}
