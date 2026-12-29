// Package codexmodel contains the model selection rules shared by the Codex
// driver and the swarm scheduler. Callers supply models from the live catalog.
package codexmodel

import (
	"cmp"
	"strconv"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// Rank maps a model's size to Nectere's trivial, standard, complex or critical
// tier. Reasoning effort is a separate choice within the selected model.
func Rank(id, label string) int {
	name := strings.ToLower(id + " " + label)
	for _, token := range strings.FieldsFunc(name, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		switch token {
		case "luna", "nano", "mini", "spark":
			return 1
		case "terra":
			return 2
		case "sol":
			return 3
		case "astra", "pro", "max":
			return 4
		}
	}
	// Unnamed flagship generations follow the same rule as GPT-5.4.
	major, minor := Generation(id)
	if major > 5 || (major == 5 && minor >= 4) {
		return 4
	}
	// Earlier GPT and o-series models predate the named size families.
	switch {
	case strings.Contains(name, "gpt-5.2-codex"), strings.Contains(name, "gpt-5.1-codex"):
		return 2
	case strings.Contains(name, "gpt-5.3"), strings.Contains(name, "gpt-5.2"):
		return 3
	case strings.Contains(name, "gpt-5"), strings.Contains(name, "gpt-4"):
		return 2
	default:
		return 3
	}
}

// LatestFamily resolves an unversioned family name against the current picker.
// Keep the selected full ID for the lifetime of an explicit pin.
func LatestFamily(models []lsclient.ModelInfo, family string) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	for _, model := range models {
		if model.Disabled || (model.QuotaKnown && model.QuotaPct <= 0) {
			continue
		}
		versioned, ok := strings.CutPrefix(strings.ToLower(model.ModelEnum), "gpt-")
		if !ok {
			continue
		}
		_, suffix, ok := strings.Cut(versioned, "-")
		if !ok || !strings.EqualFold(suffix, family) {
			continue
		}
		if major, _ := Generation(model.ModelEnum); major == 0 {
			continue
		}
		if best.ModelEnum == "" || Compare(model, best) > 0 {
			best = model
		}
	}
	return best, best.ModelEnum != ""
}

// RankOrder gives the existing swarm preference and spillover order for a task.
func RankOrder(tier string) []int {
	switch tier {
	case "trivial":
		return []int{1, 2, 3, 4}
	case "complex":
		return []int{3, 4, 2, 1}
	case "critical":
		return []int{4, 3, 2, 1}
	default:
		return []int{2, 3, 1, 4}
	}
}

// Compare prefers the newest available GPT generation (or o-series generation
// when neither model is GPT) within a rank, then the host's default. Equal
// candidates can be distinguished by quota or list order.
func Compare(a, b lsclient.ModelInfo) int {
	majorA, minorA := Generation(a.ModelEnum)
	majorB, minorB := Generation(b.ModelEnum)
	if c := cmp.Or(cmp.Compare(majorA, majorB), cmp.Compare(minorA, minorB)); c != 0 {
		return c
	}
	if majorA == 0 && majorB == 0 {
		if c := cmp.Compare(oSeriesGeneration(a.ModelEnum), oSeriesGeneration(b.ModelEnum)); c != 0 {
			return c
		}
	}
	if a.IsDefault != b.IsDefault {
		if a.IsDefault {
			return 1
		}
		return -1
	}
	return 0
}

// Generation returns the major and minor numbers of a versioned GPT model ID.
func Generation(id string) (int, int) {
	low := strings.ToLower(strings.TrimSpace(id))
	if idx := strings.LastIndexByte(low, '/'); idx >= 0 {
		low = low[idx+1:]
	}
	rest, ok := strings.CutPrefix(low, "gpt-")
	if !ok {
		return 0, 0
	}
	head, tail, hasDash := strings.Cut(rest, "-")
	head = strings.TrimRightFunc(head, unicode.IsLetter)
	majorStr, minorStr, hasDot := strings.Cut(head, ".")
	a, err := strconv.Atoi(majorStr)
	if err != nil || a <= 0 {
		return 0, 0
	}
	if hasDot {
		b, _ := strconv.Atoi(minorStr)
		return a, b
	}
	if hasDash {
		seg, _, _ := strings.Cut(tail, "-")
		if len(seg) >= 1 && len(seg) <= 2 && isAllASCII(seg) {
			b, _ := strconv.Atoi(seg)
			return a, b
		}
	}
	return a, 0
}

func isAllASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

func oSeriesGeneration(id string) int {
	low := strings.ToLower(strings.TrimSpace(id))
	if idx := strings.LastIndexByte(low, '/'); idx >= 0 {
		low = low[idx+1:]
	}
	rest, ok := strings.CutPrefix(low, "o")
	if !ok || len(rest) == 0 {
		return 0
	}
	seg, _, _ := strings.Cut(rest, "-")
	if len(seg) == 0 || len(seg) > 2 || !isAllASCII(seg) {
		return 0
	}
	v, _ := strconv.Atoi(seg)
	return v
}
