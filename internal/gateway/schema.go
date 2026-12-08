package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
	"strconv"
	"strings"
)

func CompileObjectSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	object, ok := value.(map[string]any)
	if !ok || object["type"] != "object" || !schemaNumbersBounded(object) {
		return nil, errors.New("schema must describe an object with bounded numeric literals")
	}
	const resource = "https://agent-board.invalid/capability-schema"
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	// Local fragments work; contracts must not depend on the host's files
	// or on resources that could change after registration.
	compiler.UseLoader(jsonschema.SchemeURLLoader{})
	if err := compiler.AddResource(resource, object); err != nil {
		return nil, err
	}
	return compiler.Compile(resource)
}

func MatchesObject(schema *jsonschema.Schema, raw json.RawMessage) bool {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	return err == nil && schemaNumbersBounded(value) && schema.Validate(value) == nil
}

// Bound the work performed by exact rational validation, including expansion
// of JSON exponents. Leave the decimal values intact for schema comparisons.
func schemaNumbersBounded(value any) bool {
	switch v := value.(type) {
	case json.Number:
		s := v.String()
		if len(s) > 128 {
			return false
		}
		if i := strings.IndexAny(s, "eE"); i >= 0 {
			exp, err := strconv.Atoi(s[i+1:])
			return err == nil && exp >= -400 && exp <= 400
		}
	case map[string]any:
		for _, item := range v {
			if !schemaNumbersBounded(item) {
				return false
			}
		}
	case []any:
		for _, item := range v {
			if !schemaNumbersBounded(item) {
				return false
			}
		}
	}
	return true
}
