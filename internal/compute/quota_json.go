package compute

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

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
