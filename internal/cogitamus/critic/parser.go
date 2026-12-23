package critic

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic/internal/criticf5"
)

var (
	numberedClausePrefixRe = regexp.MustCompile(`(?:^|\s)(\d{1,2})\s*[\)\.]\s+`)
	bulletPrefixRe         = regexp.MustCompile(`^\s*(?:[-*•]|\[\s*[xX ]?\s*\])\s+`)
	goTestPkgRe            = regexp.MustCompile(`\./[a-zA-Z0-9_./-]+`)
	testNameRe             = regexp.MustCompile(`\bTest[A-Z][A-Za-z0-9_]*\b`)
)

// ParseAcceptanceClauses deterministically splits an acceptance_criteria string
// into bounded, categorized AcceptanceClause entries.
// Supports numbered inline/multiline clauses ("1) ... 2) ..."), markdown bullets
// ("- ..."), newline-delimited items, and semicolon-delimited items.
func ParseAcceptanceClauses(criteria string) []AcceptanceClause {
	text := capUTF8(strings.TrimSpace(criteria), MaxCriteriaBytes)
	if text == "" {
		return nil
	}

	rawSegments := splitRawClauses(text)
	clauses := make([]AcceptanceClause, 0, min(len(rawSegments), MaxClauses))
	seen := make(map[string]bool, len(rawSegments))

	for _, seg := range rawSegments {
		cleaned := cleanClauseText(seg)
		if cleaned == "" {
			continue
		}
		normKey := strings.ToLower(cleaned)
		if seen[normKey] {
			continue
		}
		seen[normKey] = true

		idx := len(clauses)
		clauses = append(clauses, classifyClause(idx, cleaned))
		if len(clauses) >= MaxClauses {
			break
		}
	}
	return clauses
}

func splitRawClauses(text string) []string {
	// First check if the text uses inline or multiline numbered markers like "1) ... 2) ..."
	// or "1. ... 2. ...".
	normalized := strings.ReplaceAll(text, "\r\n", "\n")
	if locs := numberedClausePrefixRe.FindAllStringSubmatchIndex(normalized, -1); len(locs) >= 2 {
		parts := make([]string, 0, len(locs)+1)
		// Capture any non-empty preamble before marker 1 if present.
		if pre := strings.TrimSpace(normalized[:locs[0][0]]); pre != "" {
			parts = append(parts, splitByNewlineOrSemicolon(pre)...)
		}
		for i, loc := range locs {
			start := loc[1] // end of "1) "
			end := len(normalized)
			if i+1 < len(locs) {
				end = locs[i+1][0]
			}
			chunk := strings.TrimSpace(normalized[start:end])
			if chunk != "" {
				parts = append(parts, chunk)
			}
		}
		return parts
	}

	return splitByNewlineOrSemicolon(normalized)
}

func splitByNewlineOrSemicolon(text string) []string {
	lines := strings.Split(text, "\n")
	var out []string
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// Strip leading bullet or single numbered prefix.
		line = bulletPrefixRe.ReplaceAllString(line, "")
		if loc := numberedClausePrefixRe.FindStringSubmatchIndex(line); loc != nil && loc[0] == 0 {
			line = strings.TrimSpace(line[loc[1]:])
		}
		// Split semicolon-separated clauses unless inside backticks.
		if strings.Contains(line, ";") {
			for _, sub := range splitSemicolonsOutsideBackticks(line) {
				sub = strings.TrimSpace(sub)
				if sub != "" {
					out = append(out, sub)
				}
			}
		} else if line != "" {
			out = append(out, line)
		}
	}
	return out
}

func splitSemicolonsOutsideBackticks(s string) []string {
	return criticf5.SplitSemicolonsOutsideBackticks(fitCriticUTF8(s, 16384))
}

func cleanClauseText(s string) string {
	s = strings.TrimSpace(s)
	s = bulletPrefixRe.ReplaceAllString(s, "")
	s = strings.TrimSpace(s)
	s = strings.TrimRight(s, ".;")
	return strings.TrimSpace(s)
}

func classifyClause(idx int, text string) AcceptanceClause {
	lower := fitCriticUTF8(strings.ToLower(text), 16384)
	pkgs := goTestPkgRe.FindAllString(text, 4)
	normPkgs := make([]string, 0, len(pkgs))
	for _, p := range pkgs {
		normPkgs = append(normPkgs, fitCriticUTF8(p, 256))
	}
	out := criticf5.ClassifyClauseCore(lower, normPkgs)
	return AcceptanceClause{
		ID:               fmt.Sprintf("clause_%02d", idx+1),
		Text:             text,
		Category:         ClauseCategory(out.Category),
		Keywords:         extractKeywords(lower),
		RequiredCommands: out.RequiredCommands,
		RequiredTests:    dedupeStrings(testNameRe.FindAllString(text, 8)),
		Index:            idx,
		RequiresReceipt:  out.RequiresReceipt,
		RequiresRace:     out.RequiresRace,
		RequiresFari:     out.RequiresFari,
		RequiresHygiene:  out.RequiresHygiene,
		RequiresDigest:   out.RequiresDigest,
	}
}

func hasBehavioralCue(lower string) bool {
	return criticf5.HasBehavioralCue(fitCriticUTF8(lower, 16384))
}

// ExtractMarkdownHeadings extracts bounded ATX markdown headings (# .. ######)
// from body, ignoring lines inside fenced code blocks (``` or ~~~).
func ExtractMarkdownHeadings(body string) []string {
	bounded := capUTF8(body, MaxBodyBytes)
	if strings.TrimSpace(bounded) == "" {
		return nil
	}
	var headings []string
	seen := make(map[string]bool)
	inFence := false
	fenceChar := uint8(0)
	for _, raw := range strings.Split(strings.ReplaceAll(bounded, "\r\n", "\n"), "\n") {
		st := criticf5.ParseMarkdownHeadingLine(fitCriticUTF8(strings.TrimSpace(raw), 1024), inFence, fenceChar)
		inFence, fenceChar = st.InFence, st.FenceChar
		if st.Title == "" {
			continue
		}
		key := strings.ToLower(st.Title)
		if seen[key] {
			continue
		}
		seen[key] = true
		headings = append(headings, st.Title)
		if len(headings) >= MaxHeadings {
			break
		}
	}
	return headings
}

// collectHeadings merges caller-supplied ArtifactHeadings with headings parsed
// from ArtifactBody without mutating input slices.
func collectHeadings(in SubmissionInput) []string {
	var out []string
	seen := make(map[string]bool)
	add := func(h string) {
		clean := criticf5.TrimHeadingPrefix(fitCriticUTF8(h, 1024))
		if clean == "" {
			return
		}
		key := strings.ToLower(clean)
		if seen[key] || len(out) >= MaxHeadings {
			return
		}
		seen[key] = true
		out = append(out, clean)
	}
	for _, h := range in.ArtifactHeadings {
		add(h)
	}
	for _, h := range ExtractMarkdownHeadings(in.ArtifactBody) {
		add(h)
	}
	return out
}

func extractKeywords(lower string) []string {
	// Normalize non-ASCII punctuation (e.g. em-dash, bullet) to space for exact Unicode parity.
	cleaned := strings.Map(func(r rune) rune {
		if r < utf8.RuneSelf || unicode.IsLetter(r) || unicode.IsDigit(r) {
			return r
		}
		return ' '
	}, lower)
	return criticf5.ExtractKeywords(fitCriticUTF8(cleaned, 16384))
}

func dedupeStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	n := min(len(in), 64)
	norm := make([]string, n)
	for i := 0; i < n; i++ {
		norm[i] = fitCriticUTF8(in[i], 256)
	}
	return criticf5.DedupeStrings64(norm)
}

func hasCLIFlag(lower, flag string) bool {
	return criticf5.HasCliFlag(fitCriticUTF8(lower, 16384), fitCriticUTF8(flag, 32))
}

func capUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
