// Package fidesjson validates untrusted Fides inputs shared by the CLI
// and local worker countersigning route. Callers bound the byte size first.
package fidesjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"
)

// Validate checks nested collections and rejects ambiguous fields even
// inside an otherwise opaque Nexum proof export.
func Validate(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if !utf8.Valid(data) || !checkValue(d, 0) {
		return errors.New("invalid, ambiguous or excessively nested JSON")
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("unexpected trailing JSON")
	}
	return nil
}

// Decode requires the exact wire shape emitted by the protocol. Comparing
// JSON values permits formatting and key order changes while rejecting
// missing zero fields and encoding/json's case-insensitive key aliases.
func Decode(data []byte, dst any) error {
	if err := Validate(data); err != nil {
		return err
	}
	if !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) || json.Unmarshal(data, dst) != nil {
		return errors.New("invalid Fides object")
	}
	encoded, err := json.Marshal(dst)
	if err != nil {
		return err
	}
	value := func(raw []byte) (any, error) {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var v any
		err := d.Decode(&v)
		return v, err
	}
	actual, err := value(data)
	if err != nil {
		return err
	}
	expected, err := value(encoded)
	if err != nil || !reflect.DeepEqual(actual, expected) {
		return errors.New("Fides JSON does not match the schema")
	}
	return nil
}

// Preflight untrusted JSON before allocating typed slices. encoding/json
// otherwise merges duplicate fields, including differently cased spellings.
func checkValue(d *json.Decoder, depth int) bool {
	t, err := d.Token()
	if err != nil || depth > 64 {
		return false
	}
	if t != json.Delim('{') && t != json.Delim('[') {
		return true
	}
	seen := make(map[string]bool)
	for i := 0; d.More(); i++ {
		if i >= 8192 {
			return false
		}
		if t == json.Delim('{') {
			key, err := d.Token()
			name, ok := key.(string)
			name = strings.ToLower(strings.ToUpper(name))
			if err != nil || !ok || seen[name] {
				return false
			}
			seen[name] = true
		}
		if !checkValue(d, depth+1) {
			return false
		}
	}
	_, err = d.Token()
	return err == nil
}
