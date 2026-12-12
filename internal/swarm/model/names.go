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
	default:
		return "other"
	}
}

func NormalizeMemberName(s string) string {
	s = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(s), "@"))
	var b strings.Builder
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
