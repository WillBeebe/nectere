package contextelastic

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	// MaxPublicTextBytes bounds all operator-facing, receipt, and redacted text fields.
	MaxPublicTextBytes = 2048

	// MaxOpaqueTokenBytes bounds opaque scoped identifiers, handles, and labels.
	MaxOpaqueTokenBytes = 128
)

// ErrPublicSafetyViolation is returned when raw host paths, emails, secrets,
// control bytes, oversized payloads, or unredacted prompt/transcript markers
// appear in public, telemetry, or redacted fields.
var ErrPublicSafetyViolation = errors.New("contextelastic: public/redacted text violation")

var (
	rawUnixPathPattern    = regexp.MustCompile(`(?:^|[\s"'(\[=:])/[A-Za-z0-9._-]+/[A-Za-z0-9._/-]*`)
	rawWindowsPathPattern = regexp.MustCompile(`(?i)(?:^|[\s"'(\[=:])[a-z]:[\\/]`)
	rawUNCPathPattern     = regexp.MustCompile(`(?i)\\\\[a-z0-9_.-]+\\`)
	emailPattern          = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	secretTokenPatterns   = []*regexp.Regexp{
		regexp.MustCompile(`\bsk-(?:proj-|live-|test-|ant-)?[A-Za-z0-9_\-]{12,}\b`),
		regexp.MustCompile(`\bAIza[0-9A-Za-z_\-]{16,}\b`),
		regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9_]{16,}\b`),
		regexp.MustCompile(`\bglpat-[A-Za-z0-9_\-]{12,}\b`),
		regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9\-]{10,}\b`),
		regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
		regexp.MustCompile(`\bya29\.[0-9A-Za-z_\-]{16,}\b`),
		regexp.MustCompile(`\beyJ[A-Za-z0-9_\-]{10,}\.eyJ[A-Za-z0-9_\-]{10,}`),
		regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*(?:PRIVATE KEY|OPENSSH PRIVATE KEY|CERTIFICATE)-----`),
		regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=\-]{6,}`),
		regexp.MustCompile(`(?i)(?:^|[\s,;({])(?:authorization|x-api-key|api[_-]?key|password|passwd|secret|private[_-]?key|access[_-]?token|refresh[_-]?token|auth[_-]?token|token)\s*[:=]\s*\S+`),
	}
)

var forbiddenPathMarkers = []string{
	"~/",
	"file://",
	"/usr/",
	"/home/",
	"/var/",
	"/tmp/",
	"/etc/",
	"/users/",
	"/opt/",
	"/root/",
	"/private/",
	"/volumes/",
	"/mnt/",
	"/proc/",
	"/sys/",
	"../",
	"..\\",
}

var forbiddenContentMarkers = []string{
	"prompt:",
	"transcript:",
	"system_prompt",
	"user_prompt",
	"assistant:",
	"tool_args:",
	"raw_content:",
	"private_reasoning:",
	"swm-",
}

// ContainsControlChars reports whether s contains invalid UTF-8 or disallowed
// control bytes (anything < 0x20 except '\n' and '\t', DEL 0x7f, or C1 0x80..0x9f).
func ContainsControlChars(s string) bool {
	if !utf8.ValidString(s) {
		return true
	}
	for _, r := range s {
		if (r < 0x20 && r != '\n' && r != '\t') || (r >= 0x7f && r <= 0x9f) {
			return true
		}
	}
	return false
}

// ContainsRawPath reports whether s contains host filesystem paths, home-relative
// paths, Windows drive/UNC paths, file:// URIs, or path traversal sequences.
func ContainsRawPath(s string) bool {
	lower := strings.ToLower(s)
	for _, marker := range forbiddenPathMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	if rawUnixPathPattern.MatchString(s) || rawWindowsPathPattern.MatchString(s) || rawUNCPathPattern.MatchString(s) {
		return true
	}
	return false
}

// ContainsEmail reports whether s contains an email-like identifier.
func ContainsEmail(s string) bool {
	return emailPattern.MatchString(s)
}

// ContainsSecret reports whether s contains recognizable API keys, bearer/JWT
// tokens, private key headers, or secret/password key-value assignments.
func ContainsSecret(s string) bool {
	for _, re := range secretTokenPatterns {
		if re.MatchString(s) {
			return true
		}
	}
	return false
}

// ValidatePublicText enforces strict public/redacted text safety rules:
// <= 2048 bytes, valid UTF-8, no control chars, no raw paths, no emails, no
// secrets, and no raw prompt/transcript/swarm identifiers.
func ValidatePublicText(field, text string) error {
	if len(text) > MaxPublicTextBytes {
		return fmt.Errorf("%w: %s exceeds %d bytes (%d)", ErrPublicSafetyViolation, field, MaxPublicTextBytes, len(text))
	}
	if ContainsControlChars(text) {
		return fmt.Errorf("%w: %s contains disallowed control character or invalid UTF-8", ErrPublicSafetyViolation, field)
	}
	if ContainsRawPath(text) {
		return fmt.Errorf("%w: %s contains raw filesystem path", ErrPublicSafetyViolation, field)
	}
	if ContainsEmail(text) {
		return fmt.Errorf("%w: %s contains email address", ErrPublicSafetyViolation, field)
	}
	if ContainsSecret(text) {
		return fmt.Errorf("%w: %s contains secret or credential material", ErrPublicSafetyViolation, field)
	}
	lower := strings.ToLower(text)
	for _, marker := range forbiddenContentMarkers {
		if strings.Contains(lower, marker) {
			return fmt.Errorf("%w: %s contains forbidden marker %q", ErrPublicSafetyViolation, field, marker)
		}
	}
	return nil
}

// ValidateRedactedText validates a required non-empty redacted text field under
// all ValidatePublicText safety constraints.
func ValidateRedactedText(field, text string) error {
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: %s must be non-empty redacted text", ErrPublicSafetyViolation, field)
	}
	return ValidatePublicText(field, text)
}

// ValidateOpaqueToken validates a scoped opaque identifier (1..128 printable
// non-whitespace ASCII bytes without path/email/control/secret markers).
func ValidateOpaqueToken(field, val string, forbidSwarmID bool) error {
	if val == "" || strings.TrimSpace(val) != val || len(val) > MaxOpaqueTokenBytes {
		return fmt.Errorf("%w: %s must be 1..%d trimmed bytes", ErrPublicSafetyViolation, field, MaxOpaqueTokenBytes)
	}
	for i := 0; i < len(val); i++ {
		c := val[i]
		if c < 0x21 || c > 0x7e {
			return fmt.Errorf("%w: %s contains whitespace or control/non-ASCII byte", ErrPublicSafetyViolation, field)
		}
		if c == '/' || c == '\\' || c == '@' {
			return fmt.Errorf("%w: %s contains disallowed path or email character %q", ErrPublicSafetyViolation, field, c)
		}
	}
	if strings.Contains(val, "..") {
		return fmt.Errorf("%w: %s contains path traversal marker", ErrPublicSafetyViolation, field)
	}
	if ContainsSecret(val) {
		return fmt.Errorf("%w: %s contains secret pattern", ErrPublicSafetyViolation, field)
	}
	lower := strings.ToLower(val)
	for _, marker := range forbiddenContentMarkers {
		if marker == "swm-" && !forbidSwarmID {
			continue
		}
		if strings.Contains(lower, marker) {
			return fmt.Errorf("%w: %s contains forbidden marker %q", ErrPublicSafetyViolation, field, marker)
		}
	}
	return nil
}

// OpaqueDigest computes a deterministic lowercase 64-hex SHA-256 digest over
// domain + NUL + rawValue so raw content or paths never cross privacy boundaries.
func OpaqueDigest(domain, rawValue string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(rawValue))
	return hex.EncodeToString(h.Sum(nil))
}

// OpaqueToken deterministically converts a raw runtime identifier into an
// opaque token of <= 64 ASCII bytes. When preserveClean is true and raw already
// passes ValidateOpaqueToken, trimmed raw is returned (capped at 64 bytes).
func OpaqueToken(prefix, raw string, preserveClean bool) string {
	cleanPrefix := sanitizeTokenPrefix(prefix)
	trimmed := strings.TrimSpace(raw)
	if preserveClean && trimmed != "" && len(trimmed) <= 64 && ValidateOpaqueToken("token", trimmed, true) == nil {
		return trimmed
	}
	digest := OpaqueDigest("contextelastic/token/"+cleanPrefix, trimmed)
	return cleanPrefix + "_" + digest[:16]
}

// RedactSummary returns raw truncated on a valid UTF-8 boundary to at most
// min(maxBytes, MaxPublicTextBytes) if it passes ValidatePublicText; otherwise
// it returns a deterministic opaque redacted placeholder.
func RedactSummary(raw string, maxBytes int) string {
	if maxBytes <= 0 || maxBytes > MaxPublicTextBytes {
		maxBytes = MaxPublicTextBytes
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "redacted_empty"
	}
	candidate := truncateUTF8(trimmed, maxBytes)
	if ValidatePublicText("summary", candidate) == nil {
		return candidate
	}
	return "redacted_" + OpaqueDigest("contextelastic/summary", trimmed)[:12]
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func sanitizeTokenPrefix(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return "tok"
	}
	var b strings.Builder
	b.Grow(len(lower))
	for i := 0; i < len(lower) && b.Len() < 24; i++ {
		c := lower[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "tok"
	}
	return b.String()
}
