package telemetry

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
)

const (
	maxTokenLen = 64
	otherToken  = "other"
)

var mcpErrorClasses = []struct {
	class   string
	needles []string
}{
	{"timeout", []string{"deadline exceeded", "timeout", "timed out"}},
	{"canceled", []string{"context canceled", "canceled"}},
	{"rate_limited", []string{"rate limit", "429", "quota", "exhausted"}},
	{"permission_denied", []string{"permission", "unauthorized", "unverified", "caller identity", "only @coordinator", "forbidden", "not allowed"}},
	{"not_found", []string{"not found", "no reported artifact", "unknown "}},
	{"invalid_argument", []string{"required", "invalid", "unrecognized", "wrong tool", "mismatch", "must be"}},
	{"unavailable", []string{"unavailable", "connection refused", "eof"}},
	{"conflict", []string{"conflict", "already", "locked", "busy"}},
}

func SanitizeToken(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > maxTokenLen || strings.ContainsAny(s, " \t\r\n/\\@") ||
		strings.Contains(s, "..") || strings.Contains(strings.ToLower(s), "swm-") {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !isDigit(c) && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && !strings.ContainsRune("_.:-", rune(c)) {
			return "", false
		}
	}
	if containsUUID(s) || hasCharRun(s, 16, isHex) || hasCharRun(s, 7, isDigit) {
		return "", false
	}
	return s, true
}

func SanitizeOrOther(raw string) string {
	if tok, ok := SanitizeToken(raw); ok {
		return tok
	}
	return otherToken
}

func IsDisabledEnv(val string) bool {
	return slices.Contains([]string{"1", "true", "yes", "on"}, strings.ToLower(strings.TrimSpace(val)))
}

func IsDisabled() bool {
	return IsDisabledEnv(os.Getenv("NECTERE_TELEMETRY_DISABLED")) || IsDisabledEnv(os.Getenv("ANTIGRAVITY_TELEMETRY_DISABLED"))
}

func ClassifyMCPError(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	msg := strings.ToLower(err.Error())
	for _, entry := range mcpErrorClasses {
		if slices.ContainsFunc(entry.needles, func(n string) bool { return strings.Contains(msg, n) }) {
			return entry.class
		}
	}
	return "internal"
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
func isHex(c byte) bool   { return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') }

func hasCharRun(s string, minLen int, pred func(byte) bool) bool {
	for i, run := 0, 0; i < len(s); i++ {
		if !pred(s[i]) {
			run = 0
		} else if run++; run >= minLen {
			return true
		}
	}
	return false
}

func containsUUID(s string) bool {
	for i := 0; i <= len(s)-36; i++ {
		sub := s[i : i+36]
		ok := sub[8] == '-' && sub[13] == '-' && sub[18] == '-' && sub[23] == '-'
		for j := 0; j < 36 && ok; j++ {
			ok = j == 8 || j == 13 || j == 18 || j == 23 || isHex(sub[j])
		}
		if ok {
			return true
		}
	}
	return false
}
