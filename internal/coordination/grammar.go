package coordination

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// A record starts with a two-byte operation, followed by ordered key/value
// pairs and a stop byte. The op field marks its original position. Arrays
// and nested records also end in stop. Names outside the dictionary, string
// literals and byte strings are length-prefixed. Lengths are minimal uvarints.
// Two grammar bytes make a big-endian Fari symbol. An odd last byte is padded
// with a single zero. Exact numeric and escaped string spellings survive replay.
const (
	stop byte = iota
	opField
	literalField
	firstField
)

const (
	nullValue byte = iota + 1
	falseValue
	trueValue
	objectValue
	arrayValue
	stringValue
	binaryValue
	longNumber
	operationValue

	smallDigit  = 16  // one byte for the integer 0..9
	shortNumber = 128 // low seven bits carry the spelling length
	maxDepth    = 128
)

var (
	errGrammar = errors.New("coordination: invalid operation grammar")
	errSize    = errors.New("coordination: operation exceeds v1 stream capacity")
)

type encoder struct {
	dec  *json.Decoder
	src  []byte
	body []byte
}

// Encode spells a compact marshaled operation without signing it. Field order
// is significant. A map supplied by encoding/json already has stable ordering.
func Encode(payload []byte) ([]uint16, error) {
	data, err := encodeRecord(payload, MaxPayloadBytes)
	if err != nil {
		return nil, err
	}
	tokens := make([]uint16, len(data)/2)
	for i := range tokens {
		tokens[i] = binary.BigEndian.Uint16(data[i*2:])
	}
	return tokens, nil
}

// MaxPageBytes covers a 4 MiB conversation page and its routing metadata.
// Pages use the same grammar across multiple independently signed streams.
const MaxPageBytes = 5 << 20

// EncodePage produces packed, big-endian symbols for signed page segments.
// The page by itself carries no authentication.
func EncodePage(payload []byte) ([]byte, error) {
	return encodeRecord(payload, MaxPageBytes)
}

func encodeRecord(payload []byte, limit int) ([]byte, error) {
	if len(payload) > limit {
		return nil, errSize
	}
	var compact bytes.Buffer
	if !utf8.Valid(payload) || json.Compact(&compact, payload) != nil || compact.Len() != len(payload) || payload[0] != '{' {
		return nil, errGrammar
	}
	e := encoder{dec: json.NewDecoder(bytes.NewReader(payload)), src: payload, body: make([]byte, 0, len(payload))}
	e.dec.UseNumber()
	if _, err := e.dec.Token(); err != nil {
		return nil, errGrammar
	}
	if err := e.object(1, true); err != nil {
		return nil, err
	}
	if len(e.body) > limit {
		return nil, errSize
	}
	if len(e.body)%2 != 0 {
		e.body = append(e.body, 0)
	}
	return e.body, nil
}

// Use the decoder to parse structure, retaining source slices for literals
// so numbers never pass through float64 and escapes never get rewritten.
func (e *encoder) token() (json.Token, []byte, error) {
	start := e.dec.InputOffset()
	value, err := e.dec.Token()
	if err != nil {
		return nil, nil, errGrammar
	}
	raw := e.src[start:e.dec.InputOffset()]
	if raw[0] == ',' || raw[0] == ':' {
		raw = raw[1:]
	}
	return value, raw, nil
}

func (e *encoder) sized(b []byte) {
	e.body = binary.AppendUvarint(e.body, uint64(len(b)))
	e.body = append(e.body, b...)
}

func (e *encoder) object(depth int, operation bool) error {
	header := len(e.body)
	if operation {
		e.body = append(e.body, 0, 0)
	}
	seen := make(map[string]bool)
	for e.dec.More() {
		k, raw, err := e.token()
		key, ok := k.(string)
		if err != nil || !ok || seen[key] {
			return errGrammar
		}
		seen[key] = true
		raw = raw[1 : len(raw)-1]
		value, spelling, err := e.token()
		if err != nil {
			return err
		}
		if operation && strings.EqualFold(key, "nectere_op") {
			name, ok := value.(string)
			code, known := Lookup(name)
			if !ok || !known || string(raw) != "nectere_op" || string(spelling[1:len(spelling)-1]) != name {
				return fmt.Errorf("%w: expected a registered nectere_op", errGrammar)
			}
			binary.BigEndian.PutUint16(e.body[header:], uint16(code))
			e.body = append(e.body, opField)
			continue
		}
		if operation && !validField(key, raw, value) {
			return fmt.Errorf("%w: invalid operation field", errGrammar)
		}
		if field, known := fieldIndex[string(raw)]; known {
			e.body = append(e.body, field)
		} else {
			e.body = append(e.body, literalField)
			e.sized(raw)
		}
		if err := e.value(depth+1, key, value, spelling, operation && key == "batch_ops", false); err != nil {
			return err
		}
	}
	if operation && !seen["nectere_op"] {
		return fmt.Errorf("%w: missing nectere_op", errGrammar)
	}
	e.body = append(e.body, stop)
	_, err := e.dec.Token()
	return err
}

// Enforce unambiguous spelling and scalar types for shared routing fields.
// Policy, required fields for a particular application and map keys inside
// payloads belong to the receiving operation handler.
func validField(key string, raw []byte, v json.Token) bool {
	if _, known := fieldIndex[strings.ToLower(key)]; known && (string(raw) != key || strings.ToLower(key) != key) {
		return false
	}
	switch key {
	case "msg_id", "operation_id", "swarm_id", "member_name", "task_name", "task_id", "slot", "content", "summary", "assessment", "outcome":
		_, ok := v.(string)
		return ok
	case "dissent", "read_only":
		_, ok := v.(bool)
		return ok
	case "batch_ops":
		return v == json.Delim('[')
	case "nectere_proto", "generation":
		num, ok := v.(json.Number)
		_, err := strconv.ParseUint(string(num), 10, 64)
		return ok && err == nil
	}
	return true
}

func (e *encoder) value(depth int, key string, value json.Token, raw []byte, batch, member bool) error {
	if depth > maxDepth || member && value != json.Delim('{') {
		return errGrammar
	}
	switch v := value.(type) {
	case json.Delim:
		switch v {
		case '{':
			tag := objectValue
			if member {
				tag = operationValue
			}
			e.body = append(e.body, tag)
			return e.object(depth, member)
		case '[':
			e.body = append(e.body, arrayValue)
			for e.dec.More() {
				item, spelling, err := e.token()
				if err != nil {
					return err
				}
				if err := e.value(depth+1, "", item, spelling, false, batch); err != nil {
					return err
				}
			}
			e.body = append(e.body, stop)
			_, err := e.dec.Token()
			return err
		default:
			return errGrammar
		}
	case string:
		s := raw[1 : len(raw)-1]
		switch key {
		case "data", "data_b64", "payload", "signature", "hello_sig", "signing_key", "encryption_key":
			if len(s) >= 4 && len(s)%4 == 0 {
				if data, err := base64.StdEncoding.Strict().AppendDecode(nil, s); err == nil {
					e.body = append(e.body, binaryValue)
					e.sized(data)
					return nil
				}
			}
		}
		e.body = append(e.body, stringValue)
		e.sized(s)
	case json.Number:
		switch {
		case len(raw) == 1:
			e.body = append(e.body, smallDigit+raw[0]-'0')
		case len(raw) < shortNumber:
			e.body = append(e.body, shortNumber+byte(len(raw)))
			e.body = append(e.body, raw...)
		default:
			e.body = append(e.body, longNumber)
			e.sized(raw)
		}
	case bool:
		if v {
			e.body = append(e.body, trueValue)
		} else {
			e.body = append(e.body, falseValue)
		}
	case nil:
		e.body = append(e.body, nullValue)
	default:
		return errGrammar
	}
	return nil
}
