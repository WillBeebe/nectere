package modeldir

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"unicode/utf8"
)

const maxSchemaDepth = 32

// ValidateJSONAgainstSchema validates data (UTF-8 JSON) against a bounded
// JSON Schema subset (type, required, properties, additionalProperties, items,
// enum, minLength/maxLength, minimum/maximum, minItems/maxItems) using stdlib only.
func ValidateJSONAgainstSchema(data []byte, schemaBytes json.RawMessage) error {
	if len(bytes.TrimSpace(schemaBytes)) == 0 {
		return nil
	}
	schemaObj, err := decodeSingleJSONValue(schemaBytes)
	if err != nil {
		return fmt.Errorf("%w: invalid schema JSON: %v", ErrSchemaValidation, err)
	}
	schemaMap, ok := schemaObj.(map[string]any)
	if !ok {
		return fmt.Errorf("%w: schema must be a JSON object", ErrSchemaValidation)
	}
	val, err := decodeSingleJSONValue(data)
	if err != nil {
		return fmt.Errorf("%w: invalid JSON payload: %v", ErrSchemaValidation, err)
	}
	return validateSchemaValue("$", val, schemaMap, 0)
}

func decodeSingleJSONValue(raw []byte) (any, error) {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("unexpected trailing JSON content")
		}
		return nil, err
	}
	return v, nil
}

func validateSchemaValue(path string, val any, schema map[string]any, depth int) error {
	if depth > maxSchemaDepth {
		return fmt.Errorf("%w: %s exceeds max depth %d", ErrSchemaValidation, path, maxSchemaDepth)
	}

	if rawType, hasType := schema["type"]; hasType {
		if !matchesSchemaType(val, rawType) {
			return fmt.Errorf("%w: %s has unexpected type %T (want %v)", ErrSchemaValidation, path, val, rawType)
		}
	}

	if rawEnum, hasEnum := schema["enum"]; hasEnum {
		enumList, ok := rawEnum.([]any)
		if !ok {
			return fmt.Errorf("%w: %s schema enum must be array", ErrSchemaValidation, path)
		}
		matched := false
		for _, candidate := range enumList {
			if jsonValuesEqual(val, candidate) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%w: %s value %v not in enum", ErrSchemaValidation, path, val)
		}
	}

	switch typed := val.(type) {
	case string:
		runeCount := utf8.RuneCountInString(typed)
		if minL, ok, err := schemaInt(schema, "minLength"); err != nil {
			return err
		} else if ok && runeCount < minL {
			return fmt.Errorf("%w: %s length %d < minLength %d", ErrSchemaValidation, path, runeCount, minL)
		}
		if maxL, ok, err := schemaInt(schema, "maxLength"); err != nil {
			return err
		} else if ok && runeCount > maxL {
			return fmt.Errorf("%w: %s length %d > maxLength %d", ErrSchemaValidation, path, runeCount, maxL)
		}
	case json.Number:
		f, err := typed.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("%w: %s invalid number %q", ErrSchemaValidation, path, typed.String())
		}
		if minV, ok, err := schemaFloat(schema, "minimum"); err != nil {
			return err
		} else if ok && f < minV {
			return fmt.Errorf("%w: %s value %v < minimum %v", ErrSchemaValidation, path, f, minV)
		}
		if maxV, ok, err := schemaFloat(schema, "maximum"); err != nil {
			return err
		} else if ok && f > maxV {
			return fmt.Errorf("%w: %s value %v > maximum %v", ErrSchemaValidation, path, f, maxV)
		}
	case []any:
		if minI, ok, err := schemaInt(schema, "minItems"); err != nil {
			return err
		} else if ok && len(typed) < minI {
			return fmt.Errorf("%w: %s items %d < minItems %d", ErrSchemaValidation, path, len(typed), minI)
		}
		if maxI, ok, err := schemaInt(schema, "maxItems"); err != nil {
			return err
		} else if ok && len(typed) > maxI {
			return fmt.Errorf("%w: %s items %d > maxItems %d", ErrSchemaValidation, path, len(typed), maxI)
		}
		if rawItems, hasItems := schema["items"]; hasItems {
			itemSchema, ok := rawItems.(map[string]any)
			if !ok {
				return fmt.Errorf("%w: %s schema items must be object", ErrSchemaValidation, path)
			}
			for i, item := range typed {
				if err := validateSchemaValue(fmt.Sprintf("%s[%d]", path, i), item, itemSchema, depth+1); err != nil {
					return err
				}
			}
		}
	case map[string]any:
		if rawReq, hasReq := schema["required"]; hasReq {
			reqList, ok := rawReq.([]any)
			if !ok {
				return fmt.Errorf("%w: %s schema required must be array", ErrSchemaValidation, path)
			}
			for _, item := range reqList {
				key, ok := item.(string)
				if !ok {
					return fmt.Errorf("%w: %s schema required entry must be string", ErrSchemaValidation, path)
				}
				if _, present := typed[key]; !present {
					return fmt.Errorf("%w: %s missing required field %q", ErrSchemaValidation, path, key)
				}
			}
		}

		var props map[string]any
		if rawProps, hasProps := schema["properties"]; hasProps {
			p, ok := rawProps.(map[string]any)
			if !ok {
				return fmt.Errorf("%w: %s schema properties must be object", ErrSchemaValidation, path)
			}
			props = p
		}

		keys := make([]string, 0, len(typed))
		for k := range typed {
			keys = append(keys, k)
		}
		slices.Sort(keys)

		for _, k := range keys {
			childPath := path + "." + k
			childVal := typed[k]
			if props != nil {
				if rawSub, exists := props[k]; exists {
					subSchema, ok := rawSub.(map[string]any)
					if !ok {
						return fmt.Errorf("%w: %s property schema must be object", ErrSchemaValidation, childPath)
					}
					if err := validateSchemaValue(childPath, childVal, subSchema, depth+1); err != nil {
						return err
					}
					continue
				}
			}
			if rawAdd, hasAdd := schema["additionalProperties"]; hasAdd {
				switch add := rawAdd.(type) {
				case bool:
					if !add {
						return fmt.Errorf("%w: %s unexpected additional property %q", ErrSchemaValidation, path, k)
					}
				case map[string]any:
					if err := validateSchemaValue(childPath, childVal, add, depth+1); err != nil {
						return err
					}
				default:
					return fmt.Errorf("%w: %s invalid additionalProperties schema", ErrSchemaValidation, path)
				}
			}
		}
	}
	return nil
}

func matchesSchemaType(val any, rawType any) bool {
	switch t := rawType.(type) {
	case string:
		return matchesSingleType(val, t)
	case []any:
		for _, item := range t {
			if s, ok := item.(string); ok && matchesSingleType(val, s) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func matchesSingleType(val any, schemaType string) bool {
	switch schemaType {
	case "null":
		return val == nil
	case "boolean":
		_, ok := val.(bool)
		return ok
	case "string":
		_, ok := val.(string)
		return ok
	case "array":
		_, ok := val.([]any)
		return ok
	case "object":
		_, ok := val.(map[string]any)
		return ok
	case "number":
		_, ok := val.(json.Number)
		return ok
	case "integer":
		num, ok := val.(json.Number)
		if !ok {
			return false
		}
		if _, err := strconv.ParseInt(num.String(), 10, 64); err == nil {
			return true
		}
		f, err := num.Float64()
		return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f
	default:
		return false
	}
}

func schemaInt(schema map[string]any, key string) (int, bool, error) {
	raw, ok := schema[key]
	if !ok {
		return 0, false, nil
	}
	num, ok := raw.(json.Number)
	if !ok {
		return 0, false, fmt.Errorf("%w: schema %s must be integer", ErrSchemaValidation, key)
	}
	v, err := strconv.Atoi(num.String())
	if err != nil {
		return 0, false, fmt.Errorf("%w: schema %s invalid integer: %v", ErrSchemaValidation, key, err)
	}
	return v, true, nil
}

func schemaFloat(schema map[string]any, key string) (float64, bool, error) {
	raw, ok := schema[key]
	if !ok {
		return 0, false, nil
	}
	num, ok := raw.(json.Number)
	if !ok {
		return 0, false, fmt.Errorf("%w: schema %s must be number", ErrSchemaValidation, key)
	}
	v, err := num.Float64()
	if err != nil {
		return 0, false, fmt.Errorf("%w: schema %s invalid number: %v", ErrSchemaValidation, key, err)
	}
	return v, true, nil
}

func jsonValuesEqual(a, b any) bool {
	na, aIsNum := a.(json.Number)
	nb, bIsNum := b.(json.Number)
	if aIsNum && bIsNum {
		fa, errA := na.Float64()
		fb, errB := nb.Float64()
		if errA == nil && errB == nil {
			return fa == fb
		}
		return na.String() == nb.String()
	}
	return reflect.DeepEqual(a, b)
}
