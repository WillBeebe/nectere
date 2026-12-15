package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/decision"
)

const maxBatchBytes = 64 << 20

func readFile(path string, limit int64, dst any) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("expected regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return decode(f, limit, dst)
}

// encoding/json normally permits duplicate fields, case aliases and null
// in place of a map or struct. Reject them before interpreting trust pins.
func unambiguous(d *json.Decoder, depth int) bool {
	tok, err := d.Token()
	if err != nil || depth > 8 || tok == nil {
		return false
	}
	switch tok {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for d.More() {
			name, err := d.Token()
			k, ok := name.(string)
			if err != nil || !ok || seen[k] || len(seen) >= decision.MaxAuthors || !wireKey(k) {
				return false
			}
			seen[k] = true
			if !unambiguous(d, depth+1) {
				return false
			}
		}
	case json.Delim('['):
		// Bound allocation before decoding an array of nodes or keys.
		maxCount := decision.MaxNodes
		if depth == 1 {
			maxCount = decision.MaxAuthors
		}
		if depth > 1 {
			maxCount = decision.MaxParents
		}
		for i := 0; d.More(); i++ {
			if i >= maxCount {
				return false
			}
			if !unambiguous(d, depth+1) {
				return false
			}
		}
	default:
		_, ok := tok.(string)
		return ok
	}
	_, err = d.Token()
	return err == nil
}

func wireKey(s string) bool {
	for _, c := range s {
		if c != '_' && !(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9') {
			return false
		}
	}
	return s != ""
}

func decode(in io.Reader, limit int64, dst any) error {
	b, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || int64(len(b)) > limit || !utf8.Valid(b) || !unambiguous(json.NewDecoder(bytes.NewReader(b)), 0) {
		return errors.New("invalid JSON document")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(new(any)) != io.EOF {
		return errors.New("invalid document fields")
	}
	return nil
}
