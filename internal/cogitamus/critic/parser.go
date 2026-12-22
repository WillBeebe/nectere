package critic

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	numberedClausePrefixRe = regexp.MustCompile(`(?:^|\s)(\d{1,2})\s*[\)\.]\s+`)
	bulletPrefixRe         = regexp.MustCompile(`^\s*(?:[-*•]|\[\s*[xX ]?\s*\])\s+`)
	goTestPkgRe            = regexp.MustCompile(`\./[a-zA-Z0-9_./-]+`)
	testNameRe             = regexp.MustCompile(`\bTest[A-Z][A-Za-z0-9_]*\b`)
)

var stopWords = map[string]bool{
	"a": true, "an": true, "and": true, "any": true, "are": true, "as": true,
	"at": true, "be": true, "by": true, "can": true, "for": true, "from": true,
	"has": true, "have": true, "in": true, "into": true, "is": true, "it": true,
	"its": true, "may": true, "must": true, "no": true, "not": true, "of": true,
	"on": true, "only": true, "or": true, "per": true, "run": true, "runs": true,
	"set": true, "should": true, "that": true, "the": true, "their": true,
	"this": true, "to": true, "use": true, "using": true, "via": true,
	"vs": true, "when": true, "with": true, "without": true, "all": true,
	"zero": true, "never": true, "always": true, "each": true, "every": true,
	"pass": true, "passes": true, "passing": true,
}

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
	var parts []string
	inCode := false
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '`':
			inCode = !inCode
		case ';':
			if !inCode {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func cleanClauseText(s string) string {
	s = strings.TrimSpace(s)
	s = bulletPrefixRe.ReplaceAllString(s, "")
	s = strings.TrimSpace(s)
	s = strings.TrimRight(s, ".;")
	return strings.TrimSpace(s)
}

func classifyClause(idx int, text string) AcceptanceClause {
	lower := strings.ToLower(text)
	cl := AcceptanceClause{
		ID:       fmt.Sprintf("clause_%02d", idx+1),
		Text:     text,
		Index:    idx,
		Keywords: extractKeywords(lower),
	}

	hasTestCue := strings.Contains(lower, "go test") ||
		strings.Contains(lower, "unit test") ||
		strings.Contains(lower, "integration test") ||
		strings.Contains(lower, "regression test") ||
		strings.Contains(lower, "call-count test") ||
		strings.Contains(lower, "parity test") ||
		strings.Contains(lower, "benchmark") ||
		strings.Contains(lower, "-race") ||
		strings.Contains(lower, "test pass") ||
		strings.Contains(lower, "tests pass")

	hasRaceCue := strings.Contains(lower, "-race") ||
		strings.Contains(lower, "race detector") ||
		strings.Contains(lower, "race-free") ||
		strings.Contains(lower, "data race")

	hasFariCue := strings.Contains(lower, "farigen") ||
		strings.Contains(lower, ".fari") ||
		strings.Contains(lower, "fari 2") ||
		strings.Contains(lower, "fari2") ||
		strings.Contains(lower, "faric") ||
		strings.Contains(lower, "fari.gen.json")

	hasHygieneCue := strings.Contains(lower, "testnointernalleaks") ||
		strings.Contains(lower, "internal leak") ||
		strings.Contains(lower, "leak_test") ||
		strings.Contains(lower, "zero cgo") ||
		strings.Contains(lower, "no cgo") ||
		strings.Contains(lower, "zero unsafe") ||
		strings.Contains(lower, "zero sqlite") ||
		strings.Contains(lower, "hygiene") ||
		strings.Contains(lower, "read-only") ||
		strings.Contains(lower, "held-out") ||
		strings.Contains(lower, "zero llm")

	hasBuildCue := strings.Contains(lower, "go build") ||
		strings.Contains(lower, "go vet") ||
		strings.Contains(lower, "compiles") ||
		strings.Contains(lower, "build receipt") ||
		strings.Contains(lower, "executionreceipt") ||
		strings.Contains(lower, "buildbroker")

	hasDigestCue := strings.Contains(lower, "sha256") ||
		strings.Contains(lower, "sha-256") ||
		strings.Contains(lower, "digest") ||
		strings.Contains(lower, "self-pinned") ||
		strings.Contains(lower, "signature")

	hasArtifactCue := strings.Contains(lower, "heading") ||
		strings.Contains(lower, "report") ||
		strings.Contains(lower, "summary") ||
		strings.Contains(lower, "section") ||
		strings.Contains(lower, "document") ||
		strings.Contains(lower, "markdown") ||
		strings.Contains(lower, "schema")

	// Extract concrete command requirements if named in the clause.
	var cmds []string
	if strings.Contains(lower, "go test") {
		cmds = append(cmds, "go test")
	}
	if hasRaceCue {
		cmds = append(cmds, "-race")
	}
	if strings.Contains(lower, "farigen") {
		cmds = append(cmds, "farigen")
	} else if strings.Contains(lower, "faric") {
		cmds = append(cmds, "faric")
	}
	if hasFariCue && hasCLIFlag(lower, "-build") {
		cmds = append(cmds, "-build")
	}
	if hasFariCue && hasCLIFlag(lower, "-check") {
		cmds = append(cmds, "-check")
	}
	if strings.Contains(lower, "testnointernalleaks") {
		cmds = append(cmds, "TestNoInternalLeaks")
	}
	if strings.Contains(lower, "go build") {
		cmds = append(cmds, "go build")
	}
	if pkgs := goTestPkgRe.FindAllString(text, 4); len(pkgs) > 0 {
		for _, p := range pkgs {
			cmds = append(cmds, p)
		}
	}
	cl.RequiredCommands = dedupeStrings(cmds)
	cl.RequiredTests = dedupeStrings(testNameRe.FindAllString(text, 8))
	cl.RequiresRace = hasRaceCue
	cl.RequiresFari = hasFariCue
	cl.RequiresHygiene = strings.Contains(lower, "testnointernalleaks") ||
		strings.Contains(lower, "internal leak") ||
		strings.Contains(lower, "leak_test") ||
		strings.Contains(lower, "hygiene")
	cl.RequiresDigest = hasDigestCue

	switch {
	case hasTestCue:
		cl.Category = ClauseCategoryTest
		cl.RequiresReceipt = true
	case hasFariCue:
		cl.Category = ClauseCategoryFari
		cl.RequiresReceipt = true
	case hasHygieneCue:
		cl.Category = ClauseCategoryHygiene
		cl.RequiresReceipt = cl.RequiresHygiene
	case hasBuildCue:
		cl.Category = ClauseCategoryBuild
		cl.RequiresReceipt = true
	case hasArtifactCue:
		cl.Category = ClauseCategoryArtifact
	default:
		if hasBehavioralCue(lower) {
			cl.Category = ClauseCategoryBehavior
		} else {
			cl.Category = ClauseCategoryGeneral
		}
	}

	return cl
}

func hasBehavioralCue(lower string) bool {
	cues := []string{
		"output", "parse", "vote", "voting", "panel", "critic", "threshold",
		"fail-closed", "fail closed", "abstain", "invariant", "api", "contract",
		"calibrated", "risk", "bps", "recommend", "determinis", "replay",
		"blend", "decay", "eligibility", "deliberat", "quorum", "disagree",
	}
	for _, c := range cues {
		if strings.Contains(lower, c) {
			return true
		}
	}
	return false
}

// ExtractMarkdownHeadings extracts bounded ATX markdown headings (# .. ######)
// from body, ignoring lines inside fenced code blocks (``` or ~~~).
func ExtractMarkdownHeadings(body string) []string {
	bounded := capUTF8(body, MaxBodyBytes)
	if strings.TrimSpace(bounded) == "" {
		return nil
	}
	lines := strings.Split(strings.ReplaceAll(bounded, "\r\n", "\n"), "\n")
	var headings []string
	seen := make(map[string]bool)
	inFence := false
	fenceChar := byte(0)

	for _, raw := range lines {
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			ch := trimmed[0]
			if !inFence {
				inFence = true
				fenceChar = ch
			} else if ch == fenceChar {
				inFence = false
				fenceChar = 0
			}
			continue
		}
		if inFence || !strings.HasPrefix(trimmed, "#") {
			continue
		}
		hashes := 0
		for hashes < len(trimmed) && hashes < 6 && trimmed[hashes] == '#' {
			hashes++
		}
		if hashes == 0 || hashes >= len(trimmed) || trimmed[hashes] != ' ' {
			continue
		}
		title := strings.TrimSpace(strings.TrimRight(trimmed[hashes+1:], "# "))
		if title == "" {
			continue
		}
		key := strings.ToLower(title)
		if seen[key] {
			continue
		}
		seen[key] = true
		headings = append(headings, title)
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
		clean := strings.TrimSpace(strings.TrimLeft(h, "# "))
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
	var tokens []string
	seen := make(map[string]bool)
	var b strings.Builder

	flush := func() {
		if b.Len() == 0 {
			return
		}
		tok := strings.Trim(b.String(), "_-./")
		b.Reset()
		if len(tok) < 3 || stopWords[tok] || seen[tok] {
			return
		}
		seen[tok] = true
		tokens = append(tokens, tok)
	}

	for _, r := range lower {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.' || r == '/' {
			b.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()

	// Also emit sub-parts of hyphenated/slashed/underscored compound tokens for robust matching.
	baseLen := len(tokens)
	for i := 0; i < baseLen; i++ {
		tok := tokens[i]
		if strings.ContainsAny(tok, "_-/.") {
			for _, part := range strings.FieldsFunc(tok, func(r rune) bool {
				return r == '_' || r == '-' || r == '/' || r == '.'
			}) {
				if len(part) >= 3 && !stopWords[part] && !seen[part] {
					seen[part] = true
					tokens = append(tokens, part)
				}
			}
		}
	}
	if len(tokens) > 24 {
		tokens = tokens[:24]
	}
	return tokens
}

func dedupeStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

func hasCLIFlag(lower, flag string) bool {
	if flag == "" {
		return false
	}
	offset := 0
	for {
		idx := strings.Index(lower[offset:], flag)
		if idx < 0 {
			return false
		}
		start := offset + idx
		end := start + len(flag)
		beforeOK := start == 0 || isCLIFlagBoundary(lower[start-1])
		afterOK := end == len(lower) || isCLIFlagBoundary(lower[end]) || lower[end] == '='
		if beforeOK && afterOK {
			return true
		}
		offset = start + 1
	}
}

func isCLIFlagBoundary(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '`' || b == '"' || b == '\'' || b == '(' || b == ')' || b == ',' || b == ';' || b == '.'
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
