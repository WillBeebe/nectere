package model

import (
	"strings"
)

func InferModelFamily(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	san := sanitizeFariModelText(joined)
	chunks := chunkFariModelText(san, 2048, 32)
	in := DefaultDecideModelFamilyInput()
	var res DecideModelFamilyResult
	for i, ch := range chunks {
		in.Text = ch
		if i > 0 {
			in.PriorAnth = yesUint(res.Anth)
			in.PriorGoogle = yesUint(res.Google)
			in.PriorOpenai = yesUint(res.Openai)
			in.PriorComposer = yesUint(res.Composer)
		}
		var err error
		res, err = DecideModelFamily(in)
		if err != nil {
			return "other"
		}
	}
	if res.Family == "" {
		return "other"
	}
	return res.Family
}

func yesUint(v string) uint64 {
	if v == "yes" {
		return 1
	}
	return 0
}

func sanitizeFariModelText(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7E {
			buf := []byte(s)
			for j := i; j < len(buf); j++ {
				if buf[j] < 0x20 || buf[j] > 0x7E {
					buf[j] = '|'
				}
			}
			return string(buf)
		}
	}
	return s
}

func chunkFariModelText(s string, maxBytes, overlap int) []string {
	if len(s) <= maxBytes {
		return []string{s}
	}
	step := maxBytes - overlap
	var chunks []string
	for pos := 0; pos < len(s); {
		end := min(pos+maxBytes, len(s))
		chunks = append(chunks, s[pos:end])
		if end == len(s) {
			break
		}
		pos += step
	}
	return chunks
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
