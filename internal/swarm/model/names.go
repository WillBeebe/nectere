package model

import (
	"strings"
)

func InferModelFamily(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	switch {
	case strings.Contains(joined, "claude") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "fable") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku") ||
		strings.Contains(joined, "m370") ||
		strings.Contains(joined, "m371") ||
		strings.Contains(joined, "m367") ||
		strings.Contains(joined, "m369") ||
		strings.Contains(joined, "m500") ||
		strings.Contains(joined, "m501") ||
		strings.Contains(joined, "m502") ||
		strings.Contains(joined, "m503") ||
		strings.Contains(joined, "m504") ||
		strings.Contains(joined, "m383") ||
		strings.Contains(joined, "m385") ||
		strings.Contains(joined, "m386") ||
		strings.Contains(joined, "m387"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "electron") ||
		strings.Contains(joined, "neon") ||
		strings.Contains(joined, "hydrogen") ||
		strings.Contains(joined, "flash") ||
		strings.Contains(joined, "carbon") ||
		strings.Contains(joined, "pro-next") ||
		strings.Contains(joined, "pro next") ||
		strings.Contains(joined, "m260") ||
		strings.Contains(joined, "m381") ||
		strings.Contains(joined, "m415") ||
		strings.Contains(joined, "m684") ||
		strings.Contains(joined, "m685") ||
		strings.Contains(joined, "m686") ||
		strings.Contains(joined, "m687") ||
		strings.Contains(joined, "m483") ||
		strings.Contains(joined, "m484") ||
		strings.Contains(joined, "m674") ||
		strings.Contains(joined, "m724") ||
		strings.Contains(joined, "m198"):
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
