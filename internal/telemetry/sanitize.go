package telemetry

import (
	"context"
	"errors"
	"os"
	"strings"
)

const (
	maxTokenLen = 64
	otherToken  = "other"
)

// SanitizeToken validates that raw is a safe, closed-vocabulary-compatible
// telemetry token without PII, paths, emails, UUIDs, swarm IDs, >=7-digit
// numeric runs (e.g. peer numbers), or >=16-char hex identifiers (including
// >=24-char digests/IDs).
func SanitizeToken(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > maxTokenLen {
		return "", false
	}
	if strings.ContainsAny(s, " \t\r\n/\\@") || strings.Contains(s, "..") {
		return "", false
	}
	lower := strings.ToLower(s)
	if strings.Contains(lower, "swm-") {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		if !isAllowedTokenChar(s[i]) {
			return "", false
		}
	}
	if containsUUID(s) || hasLongHexRun(s, 16) || hasLongDigitRun(s, 7) {
		return "", false
	}
	return s, true
}

// SanitizeOrOther returns SanitizeToken(raw) if valid, or "other" otherwise.
func SanitizeOrOther(raw string) string {
	if tok, ok := SanitizeToken(raw); ok {
		return tok
	}
	return otherToken
}

// IsDisabledEnv reports whether an environment variable value disables telemetry.
func IsDisabledEnv(val string) bool {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// IsDisabled reports whether local telemetry is disabled via environment variables.
func IsDisabled() bool {
	return IsDisabledEnv(os.Getenv("NECTERE_TELEMETRY_DISABLED")) ||
		IsDisabledEnv(os.Getenv("ANTIGRAVITY_TELEMETRY_DISABLED"))
}

// ClassifyMCPError normalizes an MCP error into a closed-vocabulary error class.
func ClassifyMCPError(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "deadline exceeded") || strings.Contains(msg, "timeout") || strings.Contains(msg, "timed out"):
		return "timeout"
	case strings.Contains(msg, "context canceled") || strings.Contains(msg, "canceled"):
		return "canceled"
	case strings.Contains(msg, "rate limit") || strings.Contains(msg, "429") || strings.Contains(msg, "quota") || strings.Contains(msg, "exhausted"):
		return "rate_limited"
	case strings.Contains(msg, "permission") || strings.Contains(msg, "unauthorized") || strings.Contains(msg, "unverified") ||
		strings.Contains(msg, "caller identity") || strings.Contains(msg, "only @coordinator") || strings.Contains(msg, "forbidden") ||
		strings.Contains(msg, "not allowed"):
		return "permission_denied"
	case strings.Contains(msg, "not found") || strings.Contains(msg, "no reported artifact") || strings.Contains(msg, "unknown "):
		return "not_found"
	case strings.Contains(msg, "required") || strings.Contains(msg, "invalid") || strings.Contains(msg, "unrecognized") ||
		strings.Contains(msg, "wrong tool") || strings.Contains(msg, "mismatch") || strings.Contains(msg, "must be"):
		return "invalid_argument"
	case strings.Contains(msg, "unavailable") || strings.Contains(msg, "connection refused") || strings.Contains(msg, "eof"):
		return "unavailable"
	case strings.Contains(msg, "conflict") || strings.Contains(msg, "already") || strings.Contains(msg, "locked") || strings.Contains(msg, "busy"):
		return "conflict"
	default:
		return "internal"
	}
}

func isAllowedTokenChar(c byte) bool {
	return (c >= 'a' && c <= 'z') ||
		(c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') ||
		c == '_' || c == '.' || c == ':' || c == '-'
}

func isHexChar(c byte) bool {
	return (c >= '0' && c <= '9') ||
		(c >= 'a' && c <= 'f') ||
		(c >= 'A' && c <= 'F')
}

func hasLongHexRun(s string, minLen int) bool {
	run := 0
	for i := 0; i < len(s); i++ {
		if isHexChar(s[i]) {
			run++
			if run >= minLen {
				return true
			}
		} else {
			run = 0
		}
	}
	return false
}

func hasLongDigitRun(s string, minLen int) bool {
	run := 0
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			run++
			if run >= minLen {
				return true
			}
		} else {
			run = 0
		}
	}
	return false
}

// containsUUID detects standard 8-4-4-4-12 hyphenated UUIDs anywhere in s.
func containsUUID(s string) bool {
	const uuidLen = 36
	if len(s) < uuidLen {
		return false
	}
	for i := 0; i <= len(s)-uuidLen; i++ {
		if isUUIDAt(s[i : i+uuidLen]) {
			return true
		}
	}
	return false
}

func isUUIDAt(sub string) bool {
	if len(sub) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		switch i {
		case 8, 13, 18, 23:
			if sub[i] != '-' {
				return false
			}
		default:
			if !isHexChar(sub[i]) {
				return false
			}
		}
	}
	return true
}
