package input

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
)

// CheckJSONKeys requires exact struct field names. Map keys and embedded schemas retain their
// case-sensitive meanings rather than being folded like Go struct fields.
func CheckJSONKeys(dec *json.Decoder, shape reflect.Type, rejectNull bool) error {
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
			if err := CheckJSONKeys(dec, member, rejectNull); err != nil {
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
			if err := CheckJSONKeys(dec, member, rejectNull); err != nil {
				return err
			}
		}
		_, err = dec.Token()
	}
	return err
}
