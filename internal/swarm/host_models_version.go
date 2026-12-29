package swarm

import (
	"fmt"
	"strings"
)

type modelVersion struct {
	found    bool
	major    int
	minor    int
	hasMinor bool
}

func isModelVerSep(b byte) bool {
	switch b {
	case '-', ' ', '_', '/', ':', '(', ')', '[', ']', '@', ',', '.':
		return true
	default:
		return false
	}
}

func isModelUnitLetter(b byte) bool {
	switch b {
	case 'b', 'm', 'k', 't', 'g', 'x':
		return true
	default:
		return false
	}
}

func isModelVerPrefixLetter(b byte) bool {
	return b == 'o' || b == 'v' || b == 'r'
}

func hasModelVerLeftBoundary(low string, i int) bool {
	if i <= 0 {
		return true
	}
	prev := low[i-1]
	if isModelVerSep(prev) {
		return true
	}
	if isModelVerPrefixLetter(prev) {
		return i == 1 || isModelVerSep(low[i-2])
	}
	return false
}

func hasOSeriesToken(low string) bool {
	n := len(low)
	for i := 0; i < n; i++ {
		if low[i] != 'o' {
			continue
		}
		if i > 0 && !isModelVerSep(low[i-1]) {
			continue
		}
		if i+1 >= n || low[i+1] < '1' || low[i+1] > '9' {
			continue
		}
		j := i + 2
		if j < n && low[j] >= '0' && low[j] <= '9' {
			j++
		}
		if j >= n || isModelVerSep(low[j]) {
			return true
		}
	}
	return false
}

// parseModelVersion extracts the first major(.|-)minor version token from a
// lowercase model ID or label while ignoring parameter sizes (120b, 20b),
// context tags (1m, 200k), and calendar dates (20261201). Mirrors
// hostw5.app_parse_model_version identically for oversized/fallback inputs.
func parseModelVersion(low string) modelVersion {
	n := len(low)
	for i := 0; i < n; {
		b := low[i]
		if b < '0' || b > '9' || !hasModelVerLeftBoundary(low, i) {
			i++
			continue
		}
		maj := int(b - '0')
		j := i + 1
		tooLong := false
		if j < n && low[j] >= '0' && low[j] <= '9' {
			maj = maj*10 + int(low[j]-'0')
			j = i + 2
			if j < n && low[j] >= '0' && low[j] <= '9' {
				tooLong = true
			}
		}
		if tooLong || maj <= 0 {
			i = j
			continue
		}
		if j >= n {
			return modelVersion{found: true, major: maj}
		}
		sep := low[j]
		if sep == '.' || sep == '-' {
			if j+1 < n && low[j+1] >= '0' && low[j+1] <= '9' {
				minV := int(low[j+1] - '0')
				k := j + 2
				minLong := false
				if k < n && low[k] >= '0' && low[k] <= '9' {
					minV = minV*10 + int(low[k]-'0')
					k = j + 3
					if k < n && low[k] >= '0' && low[k] <= '9' {
						minLong = true
					}
				}
				if !minLong && (k >= n || isModelVerSep(low[k])) {
					return modelVersion{found: true, major: maj, minor: minV, hasMinor: true}
				}
				if sep == '-' {
					return modelVersion{found: true, major: maj}
				}
				i = k
				continue
			}
			if sep == '-' {
				return modelVersion{found: true, major: maj}
			}
			i = j + 1
			continue
		}
		if isModelVerSep(sep) {
			return modelVersion{found: true, major: maj}
		}
		if sep >= 'a' && sep <= 'z' && !isModelUnitLetter(sep) && (j+1 >= n || isModelVerSep(low[j+1])) {
			return modelVersion{found: true, major: maj}
		}
		i = j + 1
	}
	return modelVersion{}
}

func modelVersionBonus(v modelVersion) int {
	if !v.found {
		return 0
	}
	maj := min(max(v.major, 0), 30)
	minV := min(max(v.minor, 0), 19)
	return maj*250 + minV*12
}

func formatModelVersion(v modelVersion) string {
	maj := min(max(v.major, 0), 99)
	if !v.hasMinor {
		return fmt.Sprintf("%d", maj)
	}
	minV := min(max(v.minor, 0), 99)
	return fmt.Sprintf("%d.%d", maj, minV)
}

func inferGeminiCheckpointSlugFallback(joined string, tokGemini bool) string {
	if !tokGemini && !strings.Contains(joined, "gemini") {
		return ""
	}
	ver := parseModelVersion(joined)
	var variant string
	switch {
	case containsAny(joined, "flash-lite", "flash lite"):
		variant = "flash-lite"
	case strings.Contains(joined, "flash"):
		variant = "flash"
	case strings.Contains(joined, "pro"):
		variant = "pro"
	}
	if ver.found && variant != "" {
		return "gemini-" + formatModelVersion(ver) + "-" + variant
	}
	if tokGemini {
		return "gemini"
	}
	return ""
}
