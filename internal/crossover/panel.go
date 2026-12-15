package crossover

import (
	"bytes"
	"encoding/json"
	"io"
	"unicode/utf8"
)

// The decoder uses json.Number, so quoted numbers and fractional, negative
// and exponent forms cannot be silently converted to valid indices.
func roundIndex(d *json.Decoder) int {
	token, err := d.Token()
	num, ok := token.(json.Number)
	if err != nil || !ok || num.String()[0] == '-' {
		return -1
	}
	i, err := num.Int64()
	if err != nil || i > maxPriorityRows {
		return -1
	}
	return int(i)
}

// readPanel fills the named axes in declaration order and requires one
// complete grid by cardinality. Rows can precede the axes. The caller checks
// row uniqueness and membership. A zero round count means no round axis.
func readPanel(in io.Reader, axes map[string]map[string]int, requireRounds bool, readRow func(*json.Decoder) bool) (int, bool) {
	const limit = 32 << 20
	raw, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || len(raw) > limit || !utf8.Valid(raw) {
		return 0, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !priorityToken(d, '{') {
		return 0, false
	}
	size, rounds, rows := 1, 0, 0
	for d.More() {
		name := priorityString(d)
		if requireRounds && name == "rounds" {
			if rounds != 0 {
				return 0, false
			}
			rounds = roundIndex(d)
			if rounds < 1 || rounds > maxPriorityRows/size {
				return 0, false
			}
			size *= rounds
			continue
		}
		if !priorityToken(d, '[') {
			return 0, false
		}
		if name == "rows" {
			if rows != 0 || !d.More() {
				return 0, false
			}
			for d.More() {
				if rows >= maxPriorityRows || !readRow(d) {
					return 0, false
				}
				rows++
			}
		} else {
			if old, ok := axes[name]; !ok || old != nil {
				return 0, false
			}
			index := make(map[string]int)
			for d.More() {
				v := priorityString(d)
				if _, seen := index[v]; seen || v == "" || len(index) >= maxPriorityRows/size {
					return 0, false
				}
				index[v] = len(index)
			}
			if len(index) == 0 {
				return 0, false
			}
			axes[name] = index
			size *= len(index)
		}
		if !priorityToken(d, ']') {
			return 0, false
		}
	}
	if !priorityToken(d, '}') || d.Decode(new(json.RawMessage)) != io.EOF || (requireRounds && rounds == 0) || rows != size {
		return 0, false
	}
	for _, axis := range axes {
		if axis == nil {
			return 0, false
		}
	}
	return rounds, true
}
