package compute

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	// MaxTelemetryTTL bounds the maximum validity duration (ExpiresAt - ObservedAt)
	// accepted for a single Telemetry sample.
	MaxTelemetryTTL = 15 * time.Minute

	// maxQuotaIdentifierLen bounds opaque quota identifiers (Account, Bucket,
	// Provider, Harness, UsageReport.ID, and reservation IDs).
	maxQuotaIdentifierLen = 128

	quotaMinYear = 1970
	quotaMaxYear = 2200
)

var (
	// ErrQuotaInvalid indicates malformed, out-of-range, or missing required quota inputs.
	ErrQuotaInvalid = errors.New("compute: invalid quota input")
	// ErrQuotaNotAuthoritative indicates this host has not locally configured an
	// enabled authoritative provider for the requested (account, bucket) pair.
	ErrQuotaNotAuthoritative = errors.New("compute: quota provider not locally authoritative")
	// ErrQuotaMissing indicates no telemetry exists for the authoritative provider
	// and requested (account, bucket, reset) window.
	ErrQuotaMissing = errors.New("compute: missing quota telemetry")
	// ErrQuotaStale indicates telemetry or the reset window is expired, regressed,
	// or out of monotonic order.
	ErrQuotaStale = errors.New("compute: stale quota telemetry")
	// ErrQuotaExhausted indicates remaining paid quota is insufficient for the request.
	ErrQuotaExhausted = errors.New("compute: paid quota exhausted")
	// ErrQuotaConflict indicates an attempt to mutate an immutable reservation ID,
	// usage ID, or duplicate telemetry sequence.
	ErrQuotaConflict = errors.New("compute: quota record conflict")
)

// QuotaAuthority configures which provider is locally authoritative to grant
// paid quota for an (Account, Bucket) pair. By default (no row configured or
// AllowGrant == false), paid reservations fail closed.
type QuotaAuthority struct {
	Account    string `json:"account"`
	Bucket     string `json:"bucket"`
	Provider   string `json:"provider"`
	AllowGrant bool   `json:"allow_grant"`
}

type quotaAuthorityWire QuotaAuthority

// MarshalJSON validates QuotaAuthority symmetrically with UnmarshalJSON so
// invalid authority records fail closed before JSON serialization or persistence.
func (a QuotaAuthority) MarshalJSON() ([]byte, error) {
	if !validQuotaKey(a.Account) || !validQuotaKey(a.Bucket) {
		return nil, fmt.Errorf("%w: invalid quota authority account or bucket", ErrQuotaInvalid)
	}
	if a.AllowGrant {
		if !validQuotaKey(a.Provider) {
			return nil, fmt.Errorf("%w: authoritative provider is required when allow_grant is true", ErrQuotaInvalid)
		}
	} else if a.Provider != "" && !validQuotaKey(a.Provider) {
		return nil, fmt.Errorf("%w: invalid quota authority provider", ErrQuotaInvalid)
	}
	return json.Marshal(quotaAuthorityWire(a))
}

// UnmarshalJSON strictly decodes a QuotaAuthority JSON object, requiring
// explicit non-null "account", "bucket", and "allow_grant" fields (and a valid
// non-null "provider" when allow_grant is true), and rejecting duplicate keys,
// case-variant or unknown keys, null values, malformed Unicode, invalid
// identifiers, non-boolean allow_grant, and trailing data.
func (a *QuotaAuthority) UnmarshalJSON(data []byte) error {
	if a == nil {
		return fmt.Errorf("%w: nil quota authority target", ErrQuotaInvalid)
	}
	fields, err := decodeStrictJSONObject(data)
	if err != nil {
		return fmt.Errorf("%w: invalid quota authority json: %v", ErrQuotaInvalid, err)
	}
	var out QuotaAuthority
	for k, raw := range fields {
		switch k {
		case "account":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: quota authority account: %v", ErrQuotaInvalid, err)
			}
			out.Account = s
		case "bucket":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: quota authority bucket: %v", ErrQuotaInvalid, err)
			}
			out.Bucket = s
		case "provider":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: quota authority provider: %v", ErrQuotaInvalid, err)
			}
			out.Provider = s
		case "allow_grant":
			b, err := decodeStrictJSONBool(raw)
			if err != nil {
				return fmt.Errorf("%w: quota authority allow_grant: %v", ErrQuotaInvalid, err)
			}
			out.AllowGrant = b
		default:
			return fmt.Errorf("%w: unknown quota authority field %q", ErrQuotaInvalid, k)
		}
	}
	for _, req := range []string{"account", "bucket", "allow_grant"} {
		if _, ok := fields[req]; !ok {
			return fmt.Errorf("%w: missing required quota authority field %q", ErrQuotaInvalid, req)
		}
	}
	if !validQuotaKey(out.Account) || !validQuotaKey(out.Bucket) {
		return fmt.Errorf("%w: invalid quota authority account or bucket", ErrQuotaInvalid)
	}
	if out.AllowGrant {
		if !validQuotaKey(out.Provider) {
			return fmt.Errorf("%w: authoritative provider is required when allow_grant is true", ErrQuotaInvalid)
		}
	} else if out.Provider != "" && !validQuotaKey(out.Provider) {
		return fmt.Errorf("%w: invalid quota authority provider", ErrQuotaInvalid)
	}
	*a = out
	return nil
}

type allowanceWire Allowance

// MarshalJSON validates Allowance symmetrically with UnmarshalJSON and
// normalizes Reset to UTC so sub-minute zone offsets cannot shift the instant
// during RFC 3339 serialization.
func (a Allowance) MarshalJSON() ([]byte, error) {
	if !validQuotaKey(a.Account) || !validQuotaKey(a.Bucket) {
		return nil, fmt.Errorf("%w: invalid allowance account or bucket", ErrQuotaInvalid)
	}
	resetUTC, err := normalizeStrictQuotaTime(a.Reset)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid allowance reset: %v", ErrQuotaInvalid, err)
	}
	out := allowanceWire(a)
	out.Reset = resetUTC
	return json.Marshal(out)
}

// UnmarshalJSON strictly decodes an Allowance JSON object, requiring explicit
// non-null "account", "bucket", "reset", and "units" fields and rejecting
// duplicate keys, case-variant or unknown keys, null values, malformed Unicode,
// invalid identifiers, malformed RFC 3339 timestamps, non-integer units, and
// trailing data.
func (a *Allowance) UnmarshalJSON(data []byte) error {
	if a == nil {
		return fmt.Errorf("%w: nil allowance target", ErrQuotaInvalid)
	}
	fields, err := decodeStrictJSONObject(data)
	if err != nil {
		return fmt.Errorf("%w: invalid allowance json: %v", ErrQuotaInvalid, err)
	}
	var out Allowance
	for k, raw := range fields {
		switch k {
		case "account":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: allowance account: %v", ErrQuotaInvalid, err)
			}
			out.Account = s
		case "bucket":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: allowance bucket: %v", ErrQuotaInvalid, err)
			}
			out.Bucket = s
		case "reset":
			ts, err := decodeStrictJSONTime(raw)
			if err != nil {
				return fmt.Errorf("%w: allowance reset: %v", ErrQuotaInvalid, err)
			}
			out.Reset = ts
		case "units":
			n, err := decodeStrictJSONInt64(raw)
			if err != nil {
				return fmt.Errorf("%w: allowance units: %v", ErrQuotaInvalid, err)
			}
			out.Units = n
		default:
			return fmt.Errorf("%w: unknown allowance field %q", ErrQuotaInvalid, k)
		}
	}
	for _, req := range []string{"account", "bucket", "reset", "units"} {
		if _, ok := fields[req]; !ok {
			return fmt.Errorf("%w: missing required allowance field %q", ErrQuotaInvalid, req)
		}
	}
	if !validQuotaKey(out.Account) || !validQuotaKey(out.Bucket) {
		return fmt.Errorf("%w: invalid allowance account or bucket", ErrQuotaInvalid)
	}
	*a = out
	return nil
}

// UsageReport records one immutable usage event attributed to an
// (Account, Bucket, Reset) quota window.
type UsageReport struct {
	ID      string `json:"id"`
	Harness string `json:"harness,omitempty"`
	Units   int64  `json:"units"`
}

type usageReportWire UsageReport

// MarshalJSON validates UsageReport symmetrically with UnmarshalJSON.
func (u UsageReport) MarshalJSON() ([]byte, error) {
	if !validQuotaKey(u.ID) {
		return nil, fmt.Errorf("%w: invalid usage report id", ErrQuotaInvalid)
	}
	if u.Harness != "" && !validQuotaKey(u.Harness) {
		return nil, fmt.Errorf("%w: invalid usage report harness", ErrQuotaInvalid)
	}
	return json.Marshal(usageReportWire(u))
}

// Telemetry is a monotonic, time-bounded quota observation for one
// (Account, Bucket, Reset) window. Account is an opaque local alias;
// credentials must never appear in Telemetry.
type Telemetry struct {
	Account    string        `json:"account"`
	Bucket     string        `json:"bucket"`
	Reset      time.Time     `json:"reset"`
	Provider   string        `json:"provider"`
	Harness    string        `json:"harness,omitempty"`
	Sequence   uint64        `json:"sequence"`
	ObservedAt time.Time     `json:"observed_at"`
	ExpiresAt  time.Time     `json:"expires_at"`
	Limit      int64         `json:"limit"`
	Used       int64         `json:"used"`
	Usage      []UsageReport `json:"usage,omitempty"`
}

type telemetryWire Telemetry

// MarshalJSON validates Telemetry symmetrically with UnmarshalJSON and
// normalizes Reset, ObservedAt, and ExpiresAt to UTC so sub-minute zone offsets
// cannot shift instants during RFC 3339 serialization.
func (q Telemetry) MarshalJSON() ([]byte, error) {
	if !validQuotaKey(q.Account) || !validQuotaKey(q.Bucket) || !validQuotaKey(q.Provider) {
		return nil, fmt.Errorf("%w: invalid telemetry account, bucket, or provider identifier", ErrQuotaInvalid)
	}
	if q.Harness != "" && !validQuotaKey(q.Harness) {
		return nil, fmt.Errorf("%w: invalid telemetry harness identifier", ErrQuotaInvalid)
	}
	resetUTC, err := normalizeStrictQuotaTime(q.Reset)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid telemetry reset: %v", ErrQuotaInvalid, err)
	}
	obsUTC, err := normalizeStrictQuotaTime(q.ObservedAt)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid telemetry observed_at: %v", ErrQuotaInvalid, err)
	}
	expUTC, err := normalizeStrictQuotaTime(q.ExpiresAt)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid telemetry expires_at: %v", ErrQuotaInvalid, err)
	}
	out := telemetryWire(q)
	out.Reset = resetUTC
	out.ObservedAt = obsUTC
	out.ExpiresAt = expUTC
	return json.Marshal(out)
}

// UnmarshalJSON strictly decodes a UsageReport JSON object, requiring explicit
// non-null "id" and "units" fields and rejecting duplicate keys, unknown fields,
// null values, non-integer units, and trailing data.
func (u *UsageReport) UnmarshalJSON(data []byte) error {
	if u == nil {
		return fmt.Errorf("%w: nil usage report target", ErrQuotaInvalid)
	}
	fields, err := decodeStrictJSONObject(data)
	if err != nil {
		return fmt.Errorf("%w: invalid usage report json: %v", ErrQuotaInvalid, err)
	}
	var out UsageReport
	for k, raw := range fields {
		switch k {
		case "id":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: usage id: %v", ErrQuotaInvalid, err)
			}
			out.ID = s
		case "harness":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: usage harness: %v", ErrQuotaInvalid, err)
			}
			out.Harness = s
		case "units":
			n, err := decodeStrictJSONInt64(raw)
			if err != nil {
				return fmt.Errorf("%w: usage units: %v", ErrQuotaInvalid, err)
			}
			out.Units = n
		default:
			return fmt.Errorf("%w: unknown usage report field %q", ErrQuotaInvalid, k)
		}
	}
	for _, req := range []string{"id", "units"} {
		if _, ok := fields[req]; !ok {
			return fmt.Errorf("%w: missing required usage report field %q", ErrQuotaInvalid, req)
		}
	}
	if !validQuotaKey(out.ID) {
		return fmt.Errorf("%w: invalid usage report id", ErrQuotaInvalid)
	}
	if out.Harness != "" && !validQuotaKey(out.Harness) {
		return fmt.Errorf("%w: invalid usage report harness", ErrQuotaInvalid)
	}
	*u = out
	return nil
}

// UnmarshalJSON strictly decodes a Telemetry JSON object, requiring explicit
// non-null values for all required fields (including "used", preserving
// legitimate 0) and rejecting duplicate keys, unknown fields, null values,
// non-integer numeric fields, and trailing data.
func (q *Telemetry) UnmarshalJSON(data []byte) error {
	if q == nil {
		return fmt.Errorf("%w: nil telemetry target", ErrQuotaInvalid)
	}
	fields, err := decodeStrictJSONObject(data)
	if err != nil {
		return fmt.Errorf("%w: invalid telemetry json: %v", ErrQuotaInvalid, err)
	}
	var out Telemetry
	for k, raw := range fields {
		switch k {
		case "account":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: account: %v", ErrQuotaInvalid, err)
			}
			out.Account = s
		case "bucket":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: bucket: %v", ErrQuotaInvalid, err)
			}
			out.Bucket = s
		case "reset":
			ts, err := decodeStrictJSONTime(raw)
			if err != nil {
				return fmt.Errorf("%w: reset: %v", ErrQuotaInvalid, err)
			}
			out.Reset = ts
		case "provider":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: provider: %v", ErrQuotaInvalid, err)
			}
			out.Provider = s
		case "harness":
			s, err := decodeStrictJSONString(raw)
			if err != nil {
				return fmt.Errorf("%w: harness: %v", ErrQuotaInvalid, err)
			}
			out.Harness = s
		case "sequence":
			n, err := decodeStrictJSONUint64(raw)
			if err != nil {
				return fmt.Errorf("%w: sequence: %v", ErrQuotaInvalid, err)
			}
			out.Sequence = n
		case "observed_at":
			ts, err := decodeStrictJSONTime(raw)
			if err != nil {
				return fmt.Errorf("%w: observed_at: %v", ErrQuotaInvalid, err)
			}
			out.ObservedAt = ts
		case "expires_at":
			ts, err := decodeStrictJSONTime(raw)
			if err != nil {
				return fmt.Errorf("%w: expires_at: %v", ErrQuotaInvalid, err)
			}
			out.ExpiresAt = ts
		case "limit":
			n, err := decodeStrictJSONInt64(raw)
			if err != nil {
				return fmt.Errorf("%w: limit: %v", ErrQuotaInvalid, err)
			}
			out.Limit = n
		case "used":
			n, err := decodeStrictJSONInt64(raw)
			if err != nil {
				return fmt.Errorf("%w: used: %v", ErrQuotaInvalid, err)
			}
			out.Used = n
		case "usage":
			items, err := decodeStrictUsageSlice(raw)
			if err != nil {
				return err
			}
			out.Usage = items
		default:
			return fmt.Errorf("%w: unknown telemetry field %q", ErrQuotaInvalid, k)
		}
	}
	required := []string{
		"account", "bucket", "reset", "provider",
		"sequence", "observed_at", "expires_at", "limit", "used",
	}
	for _, req := range required {
		if _, ok := fields[req]; !ok {
			return fmt.Errorf("%w: missing required telemetry field %q", ErrQuotaInvalid, req)
		}
	}
	if !validQuotaKey(out.Account) || !validQuotaKey(out.Bucket) || !validQuotaKey(out.Provider) {
		return fmt.Errorf("%w: invalid telemetry account, bucket, or provider identifier", ErrQuotaInvalid)
	}
	if out.Harness != "" && !validQuotaKey(out.Harness) {
		return fmt.Errorf("%w: invalid telemetry harness identifier", ErrQuotaInvalid)
	}
	*q = out
	return nil
}

func decodeStrictJSONObject(data []byte) (map[string]json.RawMessage, error) {
	if err := validateJSONStringEscapes(data); err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("expected JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object start")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected JSON object key")
		}
		if _, dup := fields[key]; dup {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, err
		}
		fields[key] = raw
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("expected JSON object end")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("trailing data after JSON object")
	}
	return fields, nil
}

func decodeStrictUsageSlice(raw json.RawMessage) ([]UsageReport, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, fmt.Errorf("%w: usage must be a non-null JSON array", ErrQuotaInvalid)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: usage: %v", ErrQuotaInvalid, err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		return nil, fmt.Errorf("%w: usage must be a JSON array", ErrQuotaInvalid)
	}
	var out []UsageReport
	for dec.More() {
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return nil, fmt.Errorf("%w: usage element: %v", ErrQuotaInvalid, err)
		}
		var item UsageReport
		if err := item.UnmarshalJSON(elem); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: usage: %v", ErrQuotaInvalid, err)
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != ']' {
		return nil, fmt.Errorf("%w: usage array unterminated", ErrQuotaInvalid)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data in usage array", ErrQuotaInvalid)
	}
	return out, nil
}

func decodeStrictJSONString(raw json.RawMessage) (string, error) {
	if err := validateJSONStringEscapes(raw); err != nil {
		return "", err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", errors.New("expected non-null JSON string")
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", err
	}
	if !utf8.ValidString(s) || strings.ContainsRune(s, utf8.RuneError) {
		return "", errors.New("invalid unicode in JSON string")
	}
	return s, nil
}

func decodeStrictJSONTime(raw json.RawMessage) (time.Time, error) {
	s, err := decodeStrictJSONString(raw)
	if err != nil {
		return time.Time{}, errors.New("expected non-null RFC3339 timestamp string")
	}
	ts, err := parseStrictRFC3339(s)
	if err != nil {
		return time.Time{}, err
	}
	return ts.UTC(), nil
}

// normalizeStrictQuotaTime converts t to UTC, validates it against strict RFC
// 3339 formatting and UTC year bounds, and verifies parsed.Equal(t) so no
// offset-second truncation can alter the instant during JSON round-trip.
func normalizeStrictQuotaTime(t time.Time) (time.Time, error) {
	if !validQuotaTime(t) {
		return time.Time{}, errors.New("timestamp outside supported UTC year range")
	}
	u := t.UTC()
	parsed, err := parseStrictRFC3339(u.Format(time.RFC3339Nano))
	if err != nil {
		return time.Time{}, err
	}
	if !parsed.Equal(t) {
		return time.Time{}, errors.New("timestamp does not round-trip losslessly")
	}
	return u, nil
}

// validateJSONStringEscapes scans raw JSON bytes and rejects invalid UTF-8,
// literal U+FFFD runes, escaped \uFFFD, and unpaired UTF-16 surrogate escapes
// before encoding/json can perform lossy U+FFFD replacement.
func validateJSONStringEscapes(b []byte) error {
	if !utf8.Valid(b) {
		return errors.New("invalid UTF-8")
	}
	if bytes.Contains(b, []byte("\ufffd")) {
		return errors.New("disallowed replacement character U+FFFD")
	}
	inString := false
	for i := 0; i < len(b); i++ {
		if !inString {
			if b[i] == '"' {
				inString = true
			}
			continue
		}
		if b[i] == '"' {
			inString = false
			continue
		}
		if b[i] != '\\' {
			continue
		}
		if i+1 >= len(b) {
			return errors.New("unterminated escape sequence")
		}
		i++
		if b[i] != 'u' {
			continue
		}
		r1, ok := parseHex4(b, i+1)
		if !ok {
			return errors.New("invalid unicode escape")
		}
		i += 4
		if r1 == unicode.ReplacementChar {
			return errors.New("disallowed escaped U+FFFD")
		}
		if utf16.IsSurrogate(r1) {
			if r1 >= 0xDC00 {
				return errors.New("unpaired low UTF-16 surrogate")
			}
			if i+6 >= len(b) || b[i+1] != '\\' || b[i+2] != 'u' {
				return errors.New("unpaired high UTF-16 surrogate")
			}
			r2, ok := parseHex4(b, i+3)
			if !ok || r2 < 0xDC00 || r2 > 0xDFFF {
				return errors.New("invalid UTF-16 surrogate pair")
			}
			if utf16.DecodeRune(r1, r2) == unicode.ReplacementChar {
				return errors.New("invalid UTF-16 surrogate pair")
			}
			i += 6
		}
	}
	return nil
}

func parseHex4(b []byte, start int) (rune, bool) {
	if start+4 > len(b) {
		return 0, false
	}
	var val rune
	for j := 0; j < 4; j++ {
		c := b[start+j]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = rune(c-'A') + 10
		default:
			return 0, false
		}
		val = (val << 4) | d
	}
	return val, true
}

func parseASCIIDigits(s string) (int, bool) {
	if len(s) == 0 {
		return 0, false
	}
	val := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		val = val*10 + int(c-'0')
	}
	return val, true
}

// parseStrictRFC3339 enforces strict RFC 3339 timestamp syntax including
// timezone hour 00..23 and timezone minute 00..59 (rejecting Go time.Parse's
// lenient acceptance of minute 60 such as "-00:60") and enforces UTC year bounds
// [1970, 2200] via validQuotaTime.
func parseStrictRFC3339(s string) (time.Time, error) {
	if len(s) < 20 {
		return time.Time{}, errors.New("timestamp too short")
	}
	year, ok := parseASCIIDigits(s[0:4])
	if !ok {
		return time.Time{}, errors.New("invalid year")
	}
	if s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' || s[16] != ':' {
		return time.Time{}, errors.New("invalid RFC3339 separators")
	}
	month, ok := parseASCIIDigits(s[5:7])
	if !ok || month < 1 || month > 12 {
		return time.Time{}, errors.New("invalid month")
	}
	day, ok := parseASCIIDigits(s[8:10])
	if !ok || day < 1 || day > 31 {
		return time.Time{}, errors.New("invalid day")
	}
	hour, ok := parseASCIIDigits(s[11:13])
	if !ok || hour < 0 || hour > 23 {
		return time.Time{}, errors.New("invalid hour")
	}
	minute, ok := parseASCIIDigits(s[14:16])
	if !ok || minute < 0 || minute > 59 {
		return time.Time{}, errors.New("invalid minute")
	}
	second, ok := parseASCIIDigits(s[17:19])
	if !ok || second < 0 || second > 59 {
		return time.Time{}, errors.New("invalid second")
	}
	i := 19
	if i < len(s) && s[i] == '.' {
		i++
		fracStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		fracLen := i - fracStart
		if fracLen == 0 || fracLen > 9 {
			return time.Time{}, errors.New("invalid fractional seconds")
		}
	}
	tz := s[i:]
	switch {
	case tz == "Z":
		// UTC
	case len(tz) == 6 && (tz[0] == '+' || tz[0] == '-') && tz[3] == ':':
		tzHour, okH := parseASCIIDigits(tz[1:3])
		tzMin, okM := parseASCIIDigits(tz[4:6])
		if !okH || !okM || tzHour < 0 || tzHour > 23 || tzMin < 0 || tzMin > 59 {
			return time.Time{}, errors.New("invalid timezone offset")
		}
	default:
		return time.Time{}, errors.New("invalid timezone suffix")
	}

	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	if ts.Year() != year || int(ts.Month()) != month || ts.Day() != day ||
		ts.Hour() != hour || ts.Minute() != minute || ts.Second() != second {
		return time.Time{}, errors.New("non-canonical calendar date")
	}
	if !validQuotaTime(ts) {
		return time.Time{}, errors.New("timestamp outside supported UTC year range")
	}
	return ts, nil
}

func decodeStrictJSONBool(raw json.RawMessage) (bool, error) {
	trimmed := bytes.TrimSpace(raw)
	switch string(trimmed) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, errors.New("expected non-null JSON boolean")
	}
}

func decodeStrictJSONInt64(raw json.RawMessage) (int64, error) {
	trimmed := bytes.TrimSpace(raw)
	if !isStrictJSONInteger(trimmed, true) {
		return 0, errors.New("expected non-null JSON integer")
	}
	n, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return 0, err
	}
	return n, nil
}

func decodeStrictJSONUint64(raw json.RawMessage) (uint64, error) {
	trimmed := bytes.TrimSpace(raw)
	if !isStrictJSONInteger(trimmed, false) {
		return 0, errors.New("expected non-null unsigned JSON integer")
	}
	n, err := strconv.ParseUint(string(trimmed), 10, 64)
	if err != nil {
		return 0, err
	}
	return n, nil
}

func isStrictJSONInteger(b []byte, allowNegative bool) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '-' {
		if !allowNegative || len(b) == 1 {
			return false
		}
		i = 1
	}
	if b[i] == '0' {
		return i == len(b)-1
	}
	if b[i] < '1' || b[i] > '9' {
		return false
	}
	for i++; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

const quotaSchemaSQL = `
CREATE TABLE IF NOT EXISTS quota_authorities (
	account TEXT NOT NULL,
	bucket TEXT NOT NULL,
	provider TEXT NOT NULL,
	allow_grant INTEGER NOT NULL CHECK (allow_grant IN (0, 1)),
	epoch INTEGER NOT NULL DEFAULT 1 CHECK (epoch > 0),
	PRIMARY KEY (account, bucket)
);

CREATE TABLE IF NOT EXISTS quota_windows (
	account TEXT NOT NULL,
	bucket TEXT NOT NULL,
	reset_ns INTEGER NOT NULL,
	auth_provider TEXT NOT NULL,
	auth_epoch INTEGER NOT NULL CHECK (auth_epoch > 0),
	used_floor INTEGER NOT NULL CHECK (used_floor >= 0),
	reported_used_floor INTEGER NOT NULL DEFAULT 0 CHECK (reported_used_floor >= 0),
	observed_at_floor_ns INTEGER NOT NULL,
	PRIMARY KEY (account, bucket, reset_ns)
);

CREATE TABLE IF NOT EXISTS quota_buckets (
	account TEXT NOT NULL,
	bucket TEXT NOT NULL,
	reset_ns INTEGER NOT NULL,
	provider TEXT NOT NULL,
	harness TEXT NOT NULL,
	last_sequence INTEGER NOT NULL CHECK (last_sequence > 0),
	observed_at_ns INTEGER NOT NULL,
	expires_at_ns INTEGER NOT NULL CHECK (expires_at_ns > observed_at_ns),
	limit_units INTEGER NOT NULL CHECK (limit_units >= 0),
	reported_used INTEGER NOT NULL CHECK (reported_used >= 0),
	auth_epoch INTEGER NOT NULL DEFAULT 0 CHECK (auth_epoch >= 0),
	PRIMARY KEY (account, bucket, reset_ns, provider)
);

CREATE TABLE IF NOT EXISTS quota_auth_usage (
	account TEXT NOT NULL,
	bucket TEXT NOT NULL,
	reset_ns INTEGER NOT NULL,
	usage_id TEXT NOT NULL,
	provider TEXT NOT NULL,
	harness TEXT NOT NULL,
	units INTEGER NOT NULL CHECK (units > 0),
	first_seq INTEGER NOT NULL CHECK (first_seq > 0),
	observed_at_ns INTEGER NOT NULL,
	recorded_at_ns INTEGER NOT NULL,
	PRIMARY KEY (account, bucket, reset_ns, usage_id)
);

CREATE TABLE IF NOT EXISTS quota_usage (
	account TEXT NOT NULL,
	bucket TEXT NOT NULL,
	reset_ns INTEGER NOT NULL,
	provider TEXT NOT NULL,
	usage_id TEXT NOT NULL,
	harness TEXT NOT NULL,
	units INTEGER NOT NULL CHECK (units > 0),
	first_seq INTEGER NOT NULL CHECK (first_seq > 0),
	observed_at_ns INTEGER NOT NULL,
	recorded_at_ns INTEGER NOT NULL,
	PRIMARY KEY (account, bucket, reset_ns, provider, usage_id)
);

CREATE TABLE IF NOT EXISTS quota_reservations (
	reservation_id TEXT PRIMARY KEY,
	account TEXT NOT NULL,
	bucket TEXT NOT NULL,
	reset_ns INTEGER NOT NULL,
	units INTEGER NOT NULL CHECK (units > 0),
	base_used INTEGER NOT NULL CHECK (base_used >= 0),
	created_at_ns INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_quota_reservations_window
	ON quota_reservations (account, bucket, reset_ns);
`

// initQuota initializes the SQLite schema used by the paid quota guard.
func initQuota(db *sql.DB) error {
	if db == nil {
		return fmt.Errorf("%w: nil db", ErrQuotaInvalid)
	}
	if _, err := db.Exec(quotaSchemaSQL); err != nil {
		return fmt.Errorf("compute: init quota schema: %w", err)
	}
	return nil
}

// ConfigureQuotaAuthority sets the local grant authority policy for an
// (Account, Bucket) pair. Only telemetry from the locally configured provider
// with AllowGrant=true can authorize paid reservations; all other pairs fail
// closed by default.
func ConfigureQuotaAuthority(ctx context.Context, db *sql.DB, cfg QuotaAuthority) error {
	if ctx == nil || db == nil {
		return fmt.Errorf("%w: nil context or db", ErrQuotaInvalid)
	}
	if !validQuotaKey(cfg.Account) || !validQuotaKey(cfg.Bucket) {
		return fmt.Errorf("%w: account and bucket are required", ErrQuotaInvalid)
	}
	if cfg.AllowGrant {
		if !validQuotaKey(cfg.Provider) {
			return fmt.Errorf("%w: authoritative provider is required when allow_grant is true", ErrQuotaInvalid)
		}
	} else if cfg.Provider != "" && !validQuotaKey(cfg.Provider) {
		return fmt.Errorf("%w: invalid provider name", ErrQuotaInvalid)
	}

	allowInt := 0
	if cfg.AllowGrant {
		allowInt = 1
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("compute: begin quota authority tx: %w", err)
	}
	defer tx.Rollback()

	var (
		prevProvider string
		prevAllow    int
		prevEpoch    int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT provider, allow_grant, epoch
		FROM quota_authorities
		WHERE account = ? AND bucket = ?
	`, cfg.Account, cfg.Bucket).Scan(&prevProvider, &prevAllow, &prevEpoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = tx.ExecContext(ctx, `
			INSERT INTO quota_authorities (account, bucket, provider, allow_grant, epoch)
			VALUES (?, ?, ?, ?, 1)
		`, cfg.Account, cfg.Bucket, cfg.Provider, allowInt)
		if err != nil {
			return fmt.Errorf("compute: store quota authority: %w", err)
		}
	case err != nil:
		return fmt.Errorf("compute: lookup quota authority: %w", err)
	case prevProvider == cfg.Provider && prevAllow == allowInt:
		// Identical policy: keep existing epoch unchanged.
		return nil
	default:
		nextEpoch, ok := addInt64(prevEpoch, 1)
		if !ok {
			return fmt.Errorf("%w: authority epoch overflow", ErrQuotaInvalid)
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE quota_authorities
			SET provider = ?, allow_grant = ?, epoch = ?
			WHERE account = ? AND bucket = ?
		`, cfg.Provider, allowInt, nextEpoch, cfg.Account, cfg.Bucket)
		if err != nil {
			return fmt.Errorf("compute: update quota authority: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("compute: commit quota authority: %w", err)
	}
	return nil
}

// QuotaAuthorityFor reads the locally configured authority policy for an
// (Account, Bucket) pair, if any.
func QuotaAuthorityFor(ctx context.Context, db *sql.DB, account, bucket string) (QuotaAuthority, bool, error) {
	if ctx == nil || db == nil {
		return QuotaAuthority{}, false, fmt.Errorf("%w: nil context or db", ErrQuotaInvalid)
	}
	if !validQuotaKey(account) || !validQuotaKey(bucket) {
		return QuotaAuthority{}, false, fmt.Errorf("%w: invalid account or bucket", ErrQuotaInvalid)
	}

	var provider string
	var allowInt int
	err := db.QueryRowContext(ctx, `
		SELECT provider, allow_grant
		FROM quota_authorities
		WHERE account = ? AND bucket = ?
	`, account, bucket).Scan(&provider, &allowInt)
	if errors.Is(err, sql.ErrNoRows) {
		return QuotaAuthority{}, false, nil
	}
	if err != nil {
		return QuotaAuthority{}, false, fmt.Errorf("compute: query quota authority: %w", err)
	}
	return QuotaAuthority{
		Account:    account,
		Bucket:     bucket,
		Provider:   provider,
		AllowGrant: allowInt == 1,
	}, true, nil
}

// RefreshQuota ingests a monotonic, time-bounded Telemetry sample into SQLite.
// Samples are deduplicated by (Account, Bucket, Reset) across harnesses and
// isolated per Provider so non-authoritative providers cannot poison or squat
// the locally configured authoritative provider's state. Stale, expired,
// regressed, invalid, or conflicting samples fail closed without mutating state.
func RefreshQuota(ctx context.Context, db *sql.DB, q Telemetry, now time.Time) error {
	if ctx == nil || db == nil {
		return fmt.Errorf("%w: nil context or db", ErrQuotaInvalid)
	}
	if !validQuotaTime(now) {
		return fmt.Errorf("%w: invalid current time", ErrQuotaInvalid)
	}
	if !validQuotaKey(q.Account) || !validQuotaKey(q.Bucket) || !validQuotaKey(q.Provider) {
		return fmt.Errorf("%w: account, bucket, and provider are required", ErrQuotaInvalid)
	}
	if q.Harness != "" && !validQuotaKey(q.Harness) {
		return fmt.Errorf("%w: invalid harness", ErrQuotaInvalid)
	}
	if !validQuotaTime(q.Reset) || !validQuotaTime(q.ObservedAt) || !validQuotaTime(q.ExpiresAt) {
		return fmt.Errorf("%w: reset, observed_at, and expires_at must be valid timestamps", ErrQuotaInvalid)
	}
	if q.Sequence == 0 || q.Sequence > math.MaxInt64 {
		return fmt.Errorf("%w: sequence must be in [1, MaxInt64]", ErrQuotaInvalid)
	}
	if q.Limit < 0 || q.Used < 0 {
		return fmt.Errorf("%w: limit and used must be non-negative", ErrQuotaInvalid)
	}

	nowUTC := now.UTC()
	resetUTC := q.Reset.UTC()
	obsUTC := q.ObservedAt.UTC()
	expUTC := q.ExpiresAt.UTC()

	if !expUTC.After(obsUTC) {
		return fmt.Errorf("%w: expires_at must be after observed_at", ErrQuotaInvalid)
	}
	if expUTC.Sub(obsUTC) > MaxTelemetryTTL {
		return fmt.Errorf("%w: telemetry ttl exceeds max %s", ErrQuotaInvalid, MaxTelemetryTTL)
	}
	if obsUTC.After(nowUTC) {
		return fmt.Errorf("%w: observed_at is in the future", ErrQuotaInvalid)
	}
	if !resetUTC.After(nowUTC) {
		return fmt.Errorf("%w: reset window already expired", ErrQuotaStale)
	}
	if !expUTC.After(nowUTC) {
		return fmt.Errorf("%w: telemetry sample already expired", ErrQuotaStale)
	}

	effectiveExpUTC := expUTC
	if effectiveExpUTC.After(resetUTC) {
		effectiveExpUTC = resetUTC
	}

	dedupUsage, err := normalizeUsageReports(q.Usage, q.Harness)
	if err != nil {
		return err
	}

	nowNS := nowUTC.UnixNano()
	resetNS := resetUTC.UnixNano()
	obsNS := obsUTC.UnixNano()
	expNS := effectiveExpUTC.UnixNano()
	seq := int64(q.Sequence)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("compute: begin refresh quota tx: %w", err)
	}
	defer tx.Rollback()

	var (
		isAuthoritative bool
		authEpoch       int64
		cfgProvider     string
		cfgAllow        int
		cfgEpoch        int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT provider, allow_grant, epoch
		FROM quota_authorities
		WHERE account = ? AND bucket = ?
	`, q.Account, q.Bucket).Scan(&cfgProvider, &cfgAllow, &cfgEpoch)
	if err == nil {
		if cfgAllow == 1 && cfgProvider == q.Provider {
			isAuthoritative = true
			authEpoch = cfgEpoch
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("compute: query quota authority: %w", err)
	}

	var (
		prevSeq       int64
		prevObsNS     int64
		prevExpNS     int64
		prevLimit     int64
		prevUsed      int64
		prevAuthEpoch int64
		bucketExists  bool
	)
	err = tx.QueryRowContext(ctx, `
		SELECT last_sequence, observed_at_ns, expires_at_ns, limit_units, reported_used, auth_epoch
		FROM quota_buckets
		WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ?
	`, q.Account, q.Bucket, resetNS, q.Provider).Scan(
		&prevSeq, &prevObsNS, &prevExpNS, &prevLimit, &prevUsed, &prevAuthEpoch,
	)
	if err == nil {
		bucketExists = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("compute: query quota bucket: %w", err)
	}

	if bucketExists {
		if seq < prevSeq {
			return fmt.Errorf("%w: sequence %d < %d", ErrQuotaStale, seq, prevSeq)
		}
		if obsNS < prevObsNS {
			return fmt.Errorf("%w: observed_at regressed", ErrQuotaStale)
		}

		if seq == prevSeq {
			if obsNS != prevObsNS || expNS != prevExpNS || q.Limit != prevLimit || q.Used != prevUsed {
				return fmt.Errorf("%w: duplicate sequence %d has conflicting snapshot fields", ErrQuotaConflict, seq)
			}
			for _, u := range dedupUsage {
				var existingUnits int64
				if prevAuthEpoch > 0 {
					err = tx.QueryRowContext(ctx, `
						SELECT units
						FROM quota_auth_usage
						WHERE account = ? AND bucket = ? AND reset_ns = ? AND usage_id = ?
					`, q.Account, q.Bucket, resetNS, u.ID).Scan(&existingUnits)
				} else {
					err = tx.QueryRowContext(ctx, `
						SELECT units
						FROM quota_usage
						WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ? AND usage_id = ?
					`, q.Account, q.Bucket, resetNS, q.Provider, u.ID).Scan(&existingUnits)
				}
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("%w: duplicate sequence %d cannot add new usage id %q", ErrQuotaConflict, seq, u.ID)
				}
				if err != nil {
					return fmt.Errorf("compute: check duplicate usage id %q: %w", u.ID, err)
				}
				if existingUnits != u.Units {
					return fmt.Errorf("%w: immutable usage id %q units mismatch (%d != %d)", ErrQuotaConflict, u.ID, u.Units, existingUnits)
				}
			}
			// Exact idempotent duplicate: no mutation, no replenishment, no expiry extension.
			return nil
		}

		// Re-sequencing the same measurement cannot make it fresh again or promote
		// a cached observation into a new authority epoch.
		if obsNS == prevObsNS && (expNS > prevExpNS || q.Limit > prevLimit) {
			return fmt.Errorf("%w: cannot extend expiry or increase quota without a new observation", ErrQuotaStale)
		}
		if isAuthoritative && prevAuthEpoch != authEpoch && obsNS <= prevObsNS {
			return fmt.Errorf("%w: observed_at must advance beyond cached observation for new authority epoch", ErrQuotaStale)
		}
		if q.Used < prevUsed {
			return fmt.Errorf("%w: reported usage regressed (%d < %d)", ErrQuotaStale, q.Used, prevUsed)
		}
		if obsNS == prevObsNS && len(dedupUsage) > 0 {
			for _, u := range dedupUsage {
				var existingUnits int64
				if isAuthoritative {
					err = tx.QueryRowContext(ctx, `
						SELECT units
						FROM quota_auth_usage
						WHERE account = ? AND bucket = ? AND reset_ns = ? AND usage_id = ?
					`, q.Account, q.Bucket, resetNS, u.ID).Scan(&existingUnits)
				} else {
					err = tx.QueryRowContext(ctx, `
						SELECT units
						FROM quota_usage
						WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ? AND usage_id = ?
					`, q.Account, q.Bucket, resetNS, q.Provider, u.ID).Scan(&existingUnits)
				}
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("%w: cannot add usage id %q without advancing observed_at", ErrQuotaStale, u.ID)
				}
				if err != nil {
					return fmt.Errorf("compute: check usage id %q at unchanged observed_at: %w", u.ID, err)
				}
				if existingUnits != u.Units {
					return fmt.Errorf("%w: immutable usage id %q units mismatch (%d != %d)", ErrQuotaConflict, u.ID, u.Units, existingUnits)
				}
			}
		}
	}

	var bucketAuthEpoch int64
	if isAuthoritative {
		if err := upsertAuthUsage(ctx, tx, q.Account, q.Bucket, resetNS, q.Provider, seq, obsNS, nowNS, dedupUsage); err != nil {
			return err
		}

		usageByID, itemizedTotal, err := loadAuthWindowUsage(ctx, tx, q.Account, q.Bucket, resetNS)
		if err != nil {
			return err
		}
		sampleEffectiveUsed := q.Used
		if itemizedTotal > sampleEffectiveUsed {
			sampleEffectiveUsed = itemizedTotal
		}

		var obsItemizedTotal int64
		for _, entry := range usageByID {
			if entry.observedAtNS <= obsNS {
				nextObs, ok := addInt64(obsItemizedTotal, entry.units)
				if !ok {
					return fmt.Errorf("%w: observed usage total overflow", ErrQuotaInvalid)
				}
				obsItemizedTotal = nextObs
			}
		}
		obsUsed := q.Used
		if obsItemizedTotal > obsUsed {
			obsUsed = obsItemizedTotal
		}

		var (
			winUsedFloor         int64
			winReportedUsedFloor int64
			winObsFloorNS        int64
		)
		err = tx.QueryRowContext(ctx, `
			SELECT used_floor, reported_used_floor, observed_at_floor_ns
			FROM quota_windows
			WHERE account = ? AND bucket = ? AND reset_ns = ?
		`, q.Account, q.Bucket, resetNS).Scan(&winUsedFloor, &winReportedUsedFloor, &winObsFloorNS)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			_, err = tx.ExecContext(ctx, `
				INSERT INTO quota_windows (
					account, bucket, reset_ns, auth_provider, auth_epoch, used_floor, reported_used_floor, observed_at_floor_ns
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			`, q.Account, q.Bucket, resetNS, q.Provider, authEpoch, sampleEffectiveUsed, q.Used, obsNS)
			if err != nil {
				return fmt.Errorf("compute: insert quota window floor: %w", err)
			}
		case err != nil:
			return fmt.Errorf("compute: query quota window floor: %w", err)
		default:
			if obsNS < winObsFloorNS || (obsNS == winObsFloorNS && prevAuthEpoch != authEpoch) {
				return fmt.Errorf("%w: observed_at must advance past the established window floor", ErrQuotaStale)
			}
			if sampleEffectiveUsed < winUsedFloor {
				return fmt.Errorf("%w: usage %d below established window floor %d", ErrQuotaStale, sampleEffectiveUsed, winUsedFloor)
			}
			if q.Used < winReportedUsedFloor {
				return fmt.Errorf("%w: reported usage %d below established window floor %d", ErrQuotaStale, q.Used, winReportedUsedFloor)
			}
			_, err = tx.ExecContext(ctx, `
				UPDATE quota_windows
				SET auth_provider = ?, auth_epoch = ?, used_floor = ?, reported_used_floor = ?, observed_at_floor_ns = ?
				WHERE account = ? AND bucket = ? AND reset_ns = ?
			`, q.Provider, authEpoch, sampleEffectiveUsed, q.Used, obsNS, q.Account, q.Bucket, resetNS)
			if err != nil {
				return fmt.Errorf("compute: update quota window floor: %w", err)
			}
		}

		// Preserve delayed aggregate observations that predate later reservations.
		if obsUsed > 0 {
			_, err = tx.ExecContext(ctx, `
				UPDATE quota_reservations
				SET base_used = CASE WHEN base_used < ? THEN ? ELSE base_used END
				WHERE account = ? AND bucket = ? AND reset_ns = ? AND created_at_ns > ?
			`, obsUsed, obsUsed, q.Account, q.Bucket, resetNS, obsNS)
			if err != nil {
				return fmt.Errorf("compute: update reservation baselines: %w", err)
			}
		}

		bucketAuthEpoch = authEpoch
	} else {
		if err := upsertNonAuthUsage(ctx, tx, q.Account, q.Bucket, resetNS, q.Provider, seq, obsNS, nowNS, dedupUsage); err != nil {
			return err
		}
	}

	if bucketExists {
		_, err = tx.ExecContext(ctx, `
			UPDATE quota_buckets
			SET harness = ?, last_sequence = ?, observed_at_ns = ?, expires_at_ns = ?, limit_units = ?, reported_used = ?, auth_epoch = ?
			WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ?
		`, q.Harness, seq, obsNS, expNS, q.Limit, q.Used, bucketAuthEpoch, q.Account, q.Bucket, resetNS, q.Provider)
		if err != nil {
			return fmt.Errorf("compute: update quota bucket: %w", err)
		}
	} else {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO quota_buckets (
				account, bucket, reset_ns, provider, harness,
				last_sequence, observed_at_ns, expires_at_ns, limit_units, reported_used, auth_epoch
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, q.Account, q.Bucket, resetNS, q.Provider, q.Harness, seq, obsNS, expNS, q.Limit, q.Used, bucketAuthEpoch)
		if err != nil {
			return fmt.Errorf("compute: insert quota bucket: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("compute: commit refresh quota: %w", err)
	}
	return nil
}

// reservePaid enforces paid quota admission inside the caller's ledger SQLite
// transaction. A nil paid Allowance indicates a CPU-only job and succeeds
// without touching paid quota state. Otherwise, reservePaid fails closed unless
// the local host has an enabled authoritative provider for (Account, Bucket)
// with fresh, valid telemetry and sufficient remaining capacity.
func reservePaid(ctx context.Context, tx *sql.Tx, id string, paid *Allowance, now time.Time) error {
	if paid == nil {
		return nil
	}
	if ctx == nil || tx == nil {
		return fmt.Errorf("%w: nil context or tx", ErrQuotaInvalid)
	}
	if !validQuotaKey(id) {
		return fmt.Errorf("%w: reservation id is required", ErrQuotaInvalid)
	}
	if !validQuotaKey(paid.Account) || !validQuotaKey(paid.Bucket) {
		return fmt.Errorf("%w: allowance account and bucket are required", ErrQuotaInvalid)
	}
	if !validQuotaTime(paid.Reset) || !validQuotaTime(now) {
		return fmt.Errorf("%w: invalid allowance reset or current time", ErrQuotaInvalid)
	}
	if paid.Units <= 0 {
		return fmt.Errorf("%w: allowance units must be positive", ErrQuotaInvalid)
	}

	nowUTC := now.UTC()
	resetUTC := paid.Reset.UTC()
	nowNS := nowUTC.UnixNano()
	resetNS := resetUTC.UnixNano()

	// Idempotent replay / immutable reservation ID check.
	var (
		existingAccount string
		existingBucket  string
		existingResetNS int64
		existingUnits   int64
	)
	err := tx.QueryRowContext(ctx, `
		SELECT account, bucket, reset_ns, units
		FROM quota_reservations
		WHERE reservation_id = ?
	`, id).Scan(&existingAccount, &existingBucket, &existingResetNS, &existingUnits)
	if err == nil {
		if existingAccount == paid.Account &&
			existingBucket == paid.Bucket &&
			existingResetNS == resetNS &&
			existingUnits == paid.Units {
			return nil
		}
		return fmt.Errorf("%w: reservation id %q already exists with different allowance", ErrQuotaConflict, id)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("compute: lookup reservation %q: %w", id, err)
	}

	if !resetUTC.After(nowUTC) {
		return fmt.Errorf("%w: allowance reset window expired", ErrQuotaStale)
	}

	// Only locally configured authoritative provider with allow_grant=1 may grant (default closed).
	var (
		authProvider string
		allowGrant   int
		authEpoch    int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT provider, allow_grant, epoch
		FROM quota_authorities
		WHERE account = ? AND bucket = ?
	`, paid.Account, paid.Bucket).Scan(&authProvider, &allowGrant, &authEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: no local authority for (%s, %s)", ErrQuotaNotAuthoritative, paid.Account, paid.Bucket)
	}
	if err != nil {
		return fmt.Errorf("compute: query quota authority: %w", err)
	}
	if allowGrant != 1 || !validQuotaKey(authProvider) || authEpoch <= 0 {
		return fmt.Errorf("%w: local grants disabled for (%s, %s)", ErrQuotaNotAuthoritative, paid.Account, paid.Bucket)
	}

	// Read authoritative provider's telemetry for this exact (account, bucket, reset) window.
	var (
		lastSeq         int64
		obsNS           int64
		expNS           int64
		limitUnits      int64
		reportedUsed    int64
		bucketAuthEpoch int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT last_sequence, observed_at_ns, expires_at_ns, limit_units, reported_used, auth_epoch
		FROM quota_buckets
		WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ?
	`, paid.Account, paid.Bucket, resetNS, authProvider).Scan(
		&lastSeq, &obsNS, &expNS, &limitUnits, &reportedUsed, &bucketAuthEpoch,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: no telemetry from authoritative provider %q", ErrQuotaMissing, authProvider)
	}
	if err != nil {
		return fmt.Errorf("compute: query quota bucket: %w", err)
	}

	// Defense-in-depth validation of stored telemetry freshness, bounds, and authority reconciliation.
	if lastSeq <= 0 || limitUnits < 0 || reportedUsed < 0 || expNS <= obsNS || (expNS-obsNS) > int64(MaxTelemetryTTL) {
		return fmt.Errorf("%w: invalid stored telemetry state", ErrQuotaInvalid)
	}
	if bucketAuthEpoch != authEpoch {
		return fmt.Errorf("%w: telemetry for provider %q not reconciled under current local authority", ErrQuotaStale, authProvider)
	}

	var (
		winProvider   string
		winEpoch      int64
		winUsedFloor  int64
		winObsFloorNS int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT auth_provider, auth_epoch, used_floor, observed_at_floor_ns
		FROM quota_windows
		WHERE account = ? AND bucket = ? AND reset_ns = ?
	`, paid.Account, paid.Bucket, resetNS).Scan(&winProvider, &winEpoch, &winUsedFloor, &winObsFloorNS)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (winProvider != authProvider || winEpoch != authEpoch || obsNS < winObsFloorNS)) {
		return fmt.Errorf("%w: window not reconciled under current local authority", ErrQuotaStale)
	}
	if err != nil {
		return fmt.Errorf("compute: query quota window floor: %w", err)
	}

	if nowNS < obsNS {
		return fmt.Errorf("%w: current time precedes telemetry observed_at", ErrQuotaStale)
	}
	if nowNS >= expNS || nowNS >= resetNS {
		return fmt.Errorf("%w: authoritative telemetry expired", ErrQuotaStale)
	}

	// Load immutable authoritative usage records across all authority handoffs in this window.
	usageByID, itemizedUsed, err := loadAuthWindowUsage(ctx, tx, paid.Account, paid.Bucket, resetNS)
	if err != nil {
		return err
	}
	// Reject creating a brand-new reservation whose ID already exists as completed usage.
	if _, alreadyUsed := usageByID[id]; alreadyUsed {
		return fmt.Errorf("%w: reservation id %q already recorded in usage", ErrQuotaConflict, id)
	}

	effectiveUsed := reportedUsed
	if itemizedUsed > effectiveUsed {
		effectiveUsed = itemizedUsed
	}
	if winUsedFloor > effectiveUsed {
		effectiveUsed = winUsedFloor
	}

	// Load existing reservations for this (account, bucket, reset) window across all harnesses.
	reservations, err := loadWindowReservations(ctx, tx, paid.Account, paid.Bucket, resetNS)
	if err != nil {
		return err
	}

	committed, effectiveBase, err := computeConservativeCommitted(effectiveUsed, usageByID, reservations)
	if err != nil {
		return err
	}

	needed, ok := addInt64(committed, paid.Units)
	if !ok || needed > limitUnits {
		return fmt.Errorf("%w: committed=%d requested=%d limit=%d", ErrQuotaExhausted, committed, paid.Units, limitUnits)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO quota_reservations (
			reservation_id, account, bucket, reset_ns, units, base_used, created_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?)
	`, id, paid.Account, paid.Bucket, resetNS, paid.Units, effectiveBase, nowNS)
	if err != nil {
		return fmt.Errorf("compute: insert quota reservation: %w", err)
	}
	return nil
}

type quotaUsageRow struct {
	units        int64
	observedAtNS int64
}

type quotaReservationRow struct {
	id          string
	units       int64
	baseUsed    int64
	createdAtNS int64
}

func loadAuthWindowUsage(ctx context.Context, tx *sql.Tx, account, bucket string, resetNS int64) (map[string]quotaUsageRow, int64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT usage_id, units, observed_at_ns
		FROM quota_auth_usage
		WHERE account = ? AND bucket = ? AND reset_ns = ?
	`, account, bucket, resetNS)
	if err != nil {
		return nil, 0, fmt.Errorf("compute: query authoritative quota usage: %w", err)
	}
	defer rows.Close()
	return scanUsageRows(rows)
}

func loadNonAuthWindowUsage(ctx context.Context, tx *sql.Tx, account, bucket string, resetNS int64, provider string) (map[string]quotaUsageRow, int64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT usage_id, units, observed_at_ns
		FROM quota_usage
		WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ?
	`, account, bucket, resetNS, provider)
	if err != nil {
		return nil, 0, fmt.Errorf("compute: query quota usage: %w", err)
	}
	defer rows.Close()
	return scanUsageRows(rows)
}

func scanUsageRows(rows *sql.Rows) (map[string]quotaUsageRow, int64, error) {
	usageByID := make(map[string]quotaUsageRow)
	var total int64
	for rows.Next() {
		var (
			uid   string
			entry quotaUsageRow
		)
		if err := rows.Scan(&uid, &entry.units, &entry.observedAtNS); err != nil {
			return nil, 0, fmt.Errorf("compute: scan quota usage: %w", err)
		}
		if entry.units <= 0 || entry.observedAtNS < 0 {
			return nil, 0, fmt.Errorf("%w: stored usage %q has invalid units or observed_at", ErrQuotaInvalid, uid)
		}
		usageByID[uid] = entry
		nextTotal, ok := addInt64(total, entry.units)
		if !ok {
			return nil, 0, fmt.Errorf("%w: usage total overflow", ErrQuotaInvalid)
		}
		total = nextTotal
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("compute: iterate quota usage: %w", err)
	}
	return usageByID, total, nil
}

func loadWindowReservations(ctx context.Context, tx *sql.Tx, account, bucket string, resetNS int64) ([]quotaReservationRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT reservation_id, units, base_used, created_at_ns
		FROM quota_reservations
		WHERE account = ? AND bucket = ? AND reset_ns = ?
	`, account, bucket, resetNS)
	if err != nil {
		return nil, fmt.Errorf("compute: query quota reservations: %w", err)
	}
	defer rows.Close()

	var out []quotaReservationRow
	for rows.Next() {
		var r quotaReservationRow
		if err := rows.Scan(&r.id, &r.units, &r.baseUsed, &r.createdAtNS); err != nil {
			return nil, fmt.Errorf("compute: scan quota reservation: %w", err)
		}
		if r.units <= 0 || r.baseUsed < 0 || r.createdAtNS < 0 {
			return nil, fmt.Errorf("%w: invalid stored reservation %q", ErrQuotaInvalid, r.id)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("compute: iterate quota reservations: %w", err)
	}
	return out, nil
}

// matchReservationUsage reconciles a reservation with its immutable usage
// record only when the usage record was observed at or after the reservation
// was created. Delayed usage reports observed prior to reservation creation
// cannot reconcile that reservation.
func matchReservationUsage(r quotaReservationRow, usageByID map[string]quotaUsageRow) (int64, bool) {
	u, ok := usageByID[r.id]
	if !ok || u.observedAtNS < r.createdAtNS {
		return 0, false
	}
	return u.units, true
}

// computeConservativeCommitted computes total committed units and the provable
// actual-usage baseline (effectiveBase) for a window while:
//  1. Avoiding double-charging deduplicated usage records across reports and
//     avoiding double-charging a reservation once a temporally valid immutable
//     usage record (observed_at >= reservation.created_at) is reported.
//  2. Keeping reservations conservative: unreconciled reservations (including
//     those whose matching ID was only observed before reservation creation)
//     remain fully counted, matched reservations never drop below their
//     reserved amount (max(reserved, actual)), and prior reservation excess is
//     preserved alongside every historical actual-usage baseline so lagging
//     aggregate Used counters cannot replenish committed quota.
func computeConservativeCommitted(effectiveUsed int64, usageByID map[string]quotaUsageRow, reservations []quotaReservationRow) (int64, int64, error) {
	var (
		totalExcess int64
		ok          bool
	)
	for _, r := range reservations {
		var excess int64
		if uUnits, matched := matchReservationUsage(r, usageByID); matched {
			if r.units > uUnits {
				excess = r.units - uUnits
			}
		} else {
			excess = r.units
		}
		if excess > 0 {
			totalExcess, ok = addInt64(totalExcess, excess)
			if !ok {
				return 0, 0, fmt.Errorf("%w: reservation excess overflow", ErrQuotaExhausted)
			}
		}
	}

	effectiveBase := effectiveUsed
	if len(reservations) > 0 {
		sorted := make([]quotaReservationRow, len(reservations))
		copy(sorted, reservations)
		sort.Slice(sorted, func(i, j int) bool {
			return sorted[i].baseUsed > sorted[j].baseUsed
		})

		var suffixActual int64
		for i := 0; i < len(sorted); {
			b := sorted[i].baseUsed
			for i < len(sorted) && sorted[i].baseUsed == b {
				if uUnits, matched := matchReservationUsage(sorted[i], usageByID); matched {
					suffixActual, ok = addInt64(suffixActual, uUnits)
					if !ok {
						return 0, 0, fmt.Errorf("%w: reservation usage sum overflow", ErrQuotaExhausted)
					}
				}
				i++
			}
			candidate, ok := addInt64(b, suffixActual)
			if !ok {
				return 0, 0, fmt.Errorf("%w: baseline committed overflow", ErrQuotaExhausted)
			}
			if candidate > effectiveBase {
				effectiveBase = candidate
			}
		}
	}

	committed, ok := addInt64(effectiveBase, totalExcess)
	if !ok {
		return 0, 0, fmt.Errorf("%w: committed quota overflow", ErrQuotaExhausted)
	}
	return committed, effectiveBase, nil
}

func normalizeUsageReports(reports []UsageReport, defaultHarness string) ([]UsageReport, error) {
	if len(reports) == 0 {
		return nil, nil
	}
	seen := make(map[string]int64, len(reports))
	out := make([]UsageReport, 0, len(reports))
	var batchTotal int64
	for _, r := range reports {
		if !validQuotaKey(r.ID) {
			return nil, fmt.Errorf("%w: usage id is required", ErrQuotaInvalid)
		}
		if r.Harness != "" && !validQuotaKey(r.Harness) {
			return nil, fmt.Errorf("%w: invalid usage harness", ErrQuotaInvalid)
		}
		if r.Units <= 0 {
			return nil, fmt.Errorf("%w: usage %q units must be positive", ErrQuotaInvalid, r.ID)
		}
		if prevUnits, exists := seen[r.ID]; exists {
			if prevUnits != r.Units {
				return nil, fmt.Errorf("%w: conflicting duplicate usage id %q in telemetry (%d != %d)", ErrQuotaConflict, r.ID, r.Units, prevUnits)
			}
			continue
		}
		nextTotal, ok := addInt64(batchTotal, r.Units)
		if !ok {
			return nil, fmt.Errorf("%w: usage batch total overflow", ErrQuotaInvalid)
		}
		batchTotal = nextTotal
		seen[r.ID] = r.Units
		harness := r.Harness
		if harness == "" {
			harness = defaultHarness
		}
		out = append(out, UsageReport{
			ID:      r.ID,
			Harness: harness,
			Units:   r.Units,
		})
	}
	return out, nil
}

func upsertAuthUsage(
	ctx context.Context,
	tx *sql.Tx,
	account, bucket string,
	resetNS int64,
	provider string,
	seq, obsNS, nowNS int64,
	reports []UsageReport,
) error {
	for _, u := range reports {
		var existingUnits int64
		err := tx.QueryRowContext(ctx, `
			SELECT units
			FROM quota_auth_usage
			WHERE account = ? AND bucket = ? AND reset_ns = ? AND usage_id = ?
		`, account, bucket, resetNS, u.ID).Scan(&existingUnits)
		if err == nil {
			if existingUnits != u.Units {
				return fmt.Errorf("%w: immutable usage id %q units mismatch (%d != %d)", ErrQuotaConflict, u.ID, u.Units, existingUnits)
			}
			// Already recorded with identical units: deduplicate without double-charging
			// and preserve the original immutable observed_at_ns across authority handoffs.
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("compute: lookup authoritative usage id %q: %w", u.ID, err)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO quota_auth_usage (
				account, bucket, reset_ns, usage_id, provider, harness, units, first_seq, observed_at_ns, recorded_at_ns
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, account, bucket, resetNS, u.ID, provider, u.Harness, u.Units, seq, obsNS, nowNS)
		if err != nil {
			return fmt.Errorf("compute: insert authoritative usage id %q: %w", u.ID, err)
		}
	}

	// Verify total stored authoritative usage for this window does not overflow int64.
	if _, _, err := loadAuthWindowUsage(ctx, tx, account, bucket, resetNS); err != nil {
		return err
	}
	return nil
}

func upsertNonAuthUsage(
	ctx context.Context,
	tx *sql.Tx,
	account, bucket string,
	resetNS int64,
	provider string,
	seq, obsNS, nowNS int64,
	reports []UsageReport,
) error {
	for _, u := range reports {
		var existingUnits int64
		err := tx.QueryRowContext(ctx, `
			SELECT units
			FROM quota_usage
			WHERE account = ? AND bucket = ? AND reset_ns = ? AND provider = ? AND usage_id = ?
		`, account, bucket, resetNS, provider, u.ID).Scan(&existingUnits)
		if err == nil {
			if existingUnits != u.Units {
				return fmt.Errorf("%w: immutable usage id %q units mismatch (%d != %d)", ErrQuotaConflict, u.ID, u.Units, existingUnits)
			}
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("compute: lookup usage id %q: %w", u.ID, err)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO quota_usage (
				account, bucket, reset_ns, provider, usage_id, harness, units, first_seq, observed_at_ns, recorded_at_ns
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, account, bucket, resetNS, provider, u.ID, u.Harness, u.Units, seq, obsNS, nowNS)
		if err != nil {
			return fmt.Errorf("compute: insert usage id %q: %w", u.ID, err)
		}
	}

	// Verify total stored non-authoritative usage for this provider window does not overflow int64.
	if _, _, err := loadNonAuthWindowUsage(ctx, tx, account, bucket, resetNS, provider); err != nil {
		return err
	}
	return nil
}

// validQuotaKey validates opaque quota identifiers (Account, Bucket, Provider,
// Harness, UsageReport.ID, and reservation IDs). Identifiers must be 1..128
// ASCII bytes containing only [A-Za-z0-9._:@/-] (rejecting whitespace, control
// characters, non-ASCII, invalid UTF-8, and U+FFFD).
func validQuotaKey(s string) bool {
	if len(s) == 0 || len(s) > maxQuotaIdentifierLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isPunct := c == '.' || c == '_' || c == ':' || c == '@' || c == '/' || c == '-'
		if !isAlpha && !isDigit && !isPunct {
			return false
		}
	}
	return true
}

func validQuotaTime(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	y := t.UTC().Year()
	return y >= quotaMinYear && y <= quotaMaxYear
}

func addInt64(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}
