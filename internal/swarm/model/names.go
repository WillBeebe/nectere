package model

import (
	"strings"
)

func InferModelFamily(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	switch {
	case strings.Contains(joined, "anthropic") ||
		strings.Contains(joined, "claude") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "google") ||
		strings.Contains(joined, "flash") ||
		strings.Contains(joined, "pro-next") ||
		strings.Contains(joined, "pro next") ||
		strings.Contains(joined, "pro-max") ||
		strings.Contains(joined, "pro max") ||
		strings.Contains(joined, "pro-high") ||
		strings.Contains(joined, "pro high") ||
		strings.Contains(joined, "pro-orchestrator") ||
		strings.Contains(joined, "pro orchestrator"):
		return "google"
	case strings.Contains(joined, "openai") ||
		strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex"):
		return "openai"
	case strings.Contains(joined, "composer"):
		return "composer"
	default:
		return "other"
	}
}

func NormalizeMemberName(s string) string {
	// Zero-alloc ASCII fast path for already-normalized canonical names (e.g. "w0", "coordinator").
	if n := len(s); n > 0 && n <= 28 && s[0] != '-' && s[0] != '_' && s[n-1] != '-' && s[n-1] != '_' {
		clean := true
		for i := 0; i < n; i++ {
			c := s[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
				clean = false
				break
			}
		}
		if clean {
			return s
		}
	}
	s = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(s), "@"))
	var b strings.Builder
	b.Grow(min(len(s), 28))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-_")
	if len(out) > 28 {
		out = out[:28]
	}
	return out
}
