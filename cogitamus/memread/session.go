package memread

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"unicode/utf8"
)

var errStream = errors.New("memread: invalid or interrupted reader stream")
var fieldName = regexp.MustCompile("^[a-z]+$")

// encoding/json accepts repeated fields and matches keys without regard to
// case. Check exact field spelling and uniqueness on the CLI query.
func uniqueKeys(d *json.Decoder, depth int) bool {
	t, err := d.Token()
	if err != nil || t == nil {
		return false
	}
	delim, container := t.(json.Delim)
	if !container {
		return true
	}
	if depth >= 2 {
		return false
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			field, err := d.Token()
			name, ok := field.(string)
			if err != nil || !ok || !fieldName.MatchString(name) || seen[name] {
				return false
			}
			seen[name] = true
		}
		if !uniqueKeys(d, depth+1) {
			return false
		}
	}
	_, err = d.Token()
	return err == nil
}

func decode(line []byte, dst any) bool {
	if !utf8.Valid(line) || !uniqueKeys(json.NewDecoder(bytes.NewReader(line)), 0) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(line))
	d.DisallowUnknownFields()
	return d.Decode(dst) == nil && d.Decode(new(any)) == io.EOF
}

// Serve handles the CLI's local JSON lines. Only signed Fari turns travel
// between coordinators. The caller must close the client on return.
func (c *Client) Serve(ctx context.Context, list bool, questions io.Reader, output io.Writer) error {
	out := json.NewEncoder(output)
	if list {
		if err := out.Encode(c.Rooms()); err != nil {
			return errStream
		}
	} else {
		input := bufio.NewScanner(questions)
		input.Buffer(nil, 512<<10)
		for input.Scan() {
			var q Query
			if !decode(input.Bytes(), &q) {
				return errQuery
			}
			result, err := c.Recall(ctx, q)
			if err != nil {
				return err
			}
			if out.Encode(result) != nil {
				return errStream
			}
		}
		if input.Err() != nil {
			return errQuery
		}
	}
	return c.Finish(ctx)
}
