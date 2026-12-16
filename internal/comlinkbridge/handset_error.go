package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Typed Comlink handset error codes emitted in MCP structuredContent on tool errors.
const (
	HandsetErrUnreachable         = "unreachable"
	HandsetErrTimeout             = "timeout"
	HandsetErrRateLimited         = "rate_limited"
	HandsetErrUnavailable         = "unavailable"
	HandsetErrUnauthorized        = "unauthorized"
	HandsetErrForbidden           = "forbidden"
	HandsetErrRevoked             = "revoked"
	HandsetErrLiveHandsetConflict = "live_handset_conflict"
	HandsetErrInvalidConfig       = "invalid_config"
	HandsetErrInvalidRequest      = "invalid_request"

	maxStatusErrorRunes = 240
)

// HandsetError represents a typed error returned by the Comlink handset MCP server,
// wrapping the underlying tool/RPC error for errors.Is/errors.As inspection.
type HandsetError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Retryable  bool   `json:"retryable"`
	HTTPStatus int    `json:"http_status,omitempty"`
	Phase      string `json:"phase,omitempty"`
	err        error
}

// Error returns a concise description containing the normalized code and message.
func (e *HandsetError) Error() string {
	if e == nil {
		return ""
	}
	code := strings.ToLower(strings.TrimSpace(e.Code))
	msg := e.Message
	if msg == "" && e.err != nil {
		msg = e.err.Error()
	}
	switch {
	case code != "" && msg != "":
		return fmt.Sprintf("comlink handset %s: %s", code, msg)
	case code != "":
		return "comlink handset " + code
	case msg != "":
		return msg
	default:
		return "comlink handset error"
	}
}

// Unwrap returns the underlying error wrapped by HandsetError.
func (e *HandsetError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

// IsLiveHandsetConflict reports whether the error indicates an existing live handset lock.
func (e *HandsetError) IsLiveHandsetConflict() bool {
	if e == nil {
		return false
	}
	res, err := ClassifyHandsetError(ClassifyHandsetErrorInput{
		Code: fariExactASCII(strings.ToLower(strings.TrimSpace(e.Code))),
	})
	return err == nil && res.LiveConflict == "yes"
}

// IsPermanent reports whether the error code indicates a non-retryable configuration,
// authorization, or request error.
func (e *HandsetError) IsPermanent() bool {
	if e == nil {
		return false
	}
	res, err := ClassifyHandsetError(ClassifyHandsetErrorInput{
		Code: fariExactASCII(strings.ToLower(strings.TrimSpace(e.Code))),
	})
	return err == nil && res.Permanent == "yes"
}

// IsTransient reports whether the error code indicates a temporary connectivity or
// capacity condition safe to retry with backoff.
func (e *HandsetError) IsTransient() bool {
	if e == nil {
		return false
	}
	res, err := ClassifyHandsetError(ClassifyHandsetErrorInput{
		Code: fariExactASCII(strings.ToLower(strings.TrimSpace(e.Code))),
	})
	return err == nil && res.Transient == "yes"
}

// SanitizeStatusError normalizes err into a single-line status string with control
// characters stripped and length capped at 240 runes.
func SanitizeStatusError(err error) string {
	if err == nil {
		return ""
	}
	return sanitizeStatusText(err.Error())
}

func sanitizeStatusText(s string) string {
	var b strings.Builder
	n := 0
	prevSpace := true
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			i++
			continue
		}
		i += size
		if r == '\n' || r == '\r' || r == '\t' || r == '\u2028' || r == '\u2029' {
			if !prevSpace && n < maxStatusErrorRunes {
				b.WriteByte(' ')
				n++
				prevSpace = true
			}
			continue
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		if r == ' ' {
			if prevSpace {
				continue
			}
			prevSpace = true
		} else {
			prevSpace = false
		}
		if n >= maxStatusErrorRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	return strings.TrimSpace(b.String())
}

// ParseHandsetError extracts a structured HandsetError from raw when err is non-nil
// and raw unmarshals with a non-empty Code. Otherwise it returns nil (when err == nil)
// or err unchanged for legacy plain-error fallback.
func ParseHandsetError(raw json.RawMessage, err error) error {
	if err == nil {
		return nil
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return err
	}
	var he HandsetError
	if json.Unmarshal(trimmed, &he) != nil {
		return err
	}
	he.Code = strings.ToLower(strings.TrimSpace(he.Code))
	if he.Code == "" {
		return err
	}
	he.Message = sanitizeStatusText(he.Message)
	if he.Message == "" {
		he.Message = SanitizeStatusError(err)
	}
	he.Phase = sanitizeStatusText(he.Phase)
	he.err = err
	return &he
}
