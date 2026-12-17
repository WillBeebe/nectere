package coordination

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
)

// Decode recovers the exact operation from a say or assembled end frame.
// It checks the grammar only. For untrusted packets use Open.
func Decode(tokens []uint16) ([]byte, error) {
	if len(tokens) == 0 || len(tokens) > MaxPayloadBytes/2 {
		return nil, errGrammar
	}
	body := make([]byte, 0, 2*len(tokens))
	for _, t := range tokens {
		body = binary.BigEndian.AppendUint16(body, t)
	}
	return decodeRecord(body, MaxPayloadBytes)
}

// DecodePage checks a reassembled page after every segment was verified.
func DecodePage(body []byte) ([]byte, error) {
	return decodeRecord(body, MaxPageBytes)
}

func decodeRecord(body []byte, limit int) ([]byte, error) {
	if len(body) == 0 || len(body) > limit || len(body)%2 != 0 {
		return nil, errGrammar
	}
	d := decoder{body: body, out: make([]byte, 0, len(body)), limit: limit}
	if !d.object(1, true) || len(d.out) > limit || len(d.body) > 1 || len(d.body) == 1 && d.body[0] != 0 {
		return nil, errGrammar
	}
	// A signed stream is still untrusted input. Check lexical validity, field
	// types, duplicate names and minimal spellings with the same encoder.
	again, err := encodeRecord(d.out, limit)
	if err != nil || !bytes.Equal(body, again) {
		return nil, errGrammar
	}
	return d.out, nil
}

type decoder struct {
	body  []byte
	out   []byte
	limit int
}

func (d *decoder) sized() ([]byte, bool) {
	n, used := binary.Uvarint(d.body)
	if used <= 0 || n > uint64(len(d.body)-used) {
		return nil, false
	}
	start, end := used, used+int(n)
	b := d.body[start:end]
	d.body = d.body[end:]
	return b, true
}

func (d *decoder) quoted(b []byte) {
	d.out = append(d.out, '"')
	d.out = append(d.out, b...)
	d.out = append(d.out, '"')
}

func (d *decoder) object(depth int, operation bool) bool {
	var op Operation
	if operation {
		if len(d.body) < 2 {
			return false
		}
		op = Operation(binary.BigEndian.Uint16(d.body))
		if op.String() == "" {
			return false
		}
		d.body = d.body[2:]
	}
	d.out = append(d.out, '{')
	for first := true; len(d.body) != 0 && len(d.out) <= d.limit; first = false {
		key := d.body[0]
		d.body = d.body[1:]
		if key == stop {
			d.out = append(d.out, '}')
			return op == 0
		}
		if !first {
			d.out = append(d.out, ',')
		}
		switch key {
		case opField:
			if op == 0 {
				return false
			}
			d.out = append(d.out, `"nectere_op":`...)
			d.quoted([]byte(op.String()))
			op = 0
			continue
		case literalField:
			b, ok := d.sized()
			if !ok {
				return false
			}
			d.quoted(b)
		default:
			if int(key-firstField) >= len(fields) {
				return false
			}
			d.quoted([]byte(fields[key-firstField]))
		}
		d.out = append(d.out, ':')
		if !d.value(depth + 1) {
			return false
		}
	}
	return false
}

func (d *decoder) value(depth int) bool {
	if depth > maxDepth || len(d.body) == 0 || len(d.out) > d.limit {
		return false
	}
	tag := d.body[0]
	d.body = d.body[1:]
	switch tag {
	case objectValue, operationValue:
		return d.object(depth, tag == operationValue)
	case arrayValue:
		d.out = append(d.out, '[')
		for first := true; len(d.body) != 0; first = false {
			if d.body[0] == stop {
				d.body = d.body[1:]
				d.out = append(d.out, ']')
				return true
			}
			if !first {
				d.out = append(d.out, ',')
			}
			if !d.value(depth + 1) {
				return false
			}
		}
		return false
	case stringValue, binaryValue, longNumber:
		b, ok := d.sized()
		if !ok {
			return false
		}
		switch tag {
		case stringValue:
			d.quoted(b)
		case binaryValue:
			d.out = append(d.out, '"')
			d.out = base64.StdEncoding.AppendEncode(d.out, b)
			d.out = append(d.out, '"')
		case longNumber:
			d.out = append(d.out, b...)
		}
	case nullValue:
		d.out = append(d.out, "null"...)
	case trueValue:
		d.out = append(d.out, "true"...)
	case falseValue:
		d.out = append(d.out, "false"...)
	default:
		switch {
		case tag >= smallDigit && tag < smallDigit+10:
			d.out = append(d.out, '0'+tag-smallDigit)
		case tag >= shortNumber:
			n := int(tag - shortNumber)
			if len(d.body) < n {
				return false
			}
			d.out = append(d.out, d.body[:n]...)
			d.body = d.body[n:]
		default:
			return false
		}
	}
	return true
}
