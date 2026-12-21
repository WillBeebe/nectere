package model

import (
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

func InferModelFamily(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	exact := ""
	if !strings.ContainsAny(joined, " \t\r\n") && len(joined) <= 32 {
		exact = faritext.Keyword(joined)
	}
	var res DecideModelFamilyResult
	// The longest provider marker ("pro-orchestrator") spans 16 bytes.
	for i, text := range faritext.Windows(faritext.Substring(joined), 16) {
		ex := ""
		if i == 0 {
			ex = exact
		}
		var err error
		res, err = DecideModelFamily(DecideModelFamilyInput{
			Text:          text,
			Exact:         ex,
			PriorAnth:     res.Anth,
			PriorGoogle:   res.Google,
			PriorOpenai:   res.Openai,
			PriorComposer: res.Composer,
		})
		if err != nil {
			return "other"
		}
	}
	if res.Family == "" {
		return "other"
	}
	return res.Family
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
