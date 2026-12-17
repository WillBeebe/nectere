package placement

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// maxFariTextBytes matches limits.V1.LiteralBytes enforced by generated
	// Fari 2 Go string-input encoders (2,048 printable ASCII bytes).
	maxFariTextBytes = 2048
	// maxPhraseOverlap exceeds the longest phrase or glob pattern in task_tier.fari
	// (17 bytes for "high-availability" / "cost_tier=trivial") so overlapping
	// 2,048-byte windows never split a match across a chunk boundary.
	maxPhraseOverlap = 64
)

type taskTierFacts struct {
	taskName    string
	purpose     string
	brief       string
	extra       [][]string
	ownedPaths  []string
	readOnly    bool
	includeConc bool
	concOnly    bool
}

// HasMultiFileOwnedScope reports whether ownedPaths spans >=3 distinct paths
// or includes a recursive directory glob ("/**" or "**", including sanitized ".").
func HasMultiFileOwnedScope(ownedPaths []string) bool {
	res, err := evalTaskTier(taskTierFacts{ownedPaths: ownedPaths, concOnly: true})
	return err == nil && res.MultiFile == "yes"
}

// HasConcurrencySignal reports whether task metadata carries concurrency,
// lock-free, race, mutex, atomic, HA, consensus, replication, comlink, or
// federation signals.
func HasConcurrencySignal(taskName, purpose, brief string, extra ...[]string) bool {
	res, err := evalTaskTier(taskTierFacts{
		taskName:    taskName,
		purpose:     purpose,
		brief:       brief,
		extra:       extra,
		includeConc: true,
		concOnly:    true,
	})
	return err == nil && res.Conc == "yes"
}

// IsMultiFileConcurrencyTask reports whether a task combines multi-file owned
// scope (>=3 owned paths or '/**' dir glob) with concurrency/HA/consensus/
// replication/comlink/federation signals.
func IsMultiFileConcurrencyTask(taskName, purpose, brief string, ownedPaths, capabilityTags []string) bool {
	res, err := evalTaskTier(taskTierFacts{
		taskName:    taskName,
		purpose:     purpose,
		brief:       brief,
		extra:       [][]string{capabilityTags, ownedPaths},
		ownedPaths:  ownedPaths,
		includeConc: true,
		concOnly:    true,
	})
	return err == nil && res.MultiFileConc == "yes"
}

// SuggestLiteCostTier returns true when taskName/purpose signal read-only/recon work
// without mutating or complex/critical signals.
func SuggestLiteCostTier(taskName, purpose string) bool {
	res, err := evalTaskTier(taskTierFacts{taskName: taskName, purpose: purpose})
	return err == nil && res.LiteTier == "yes"
}

// SuggestAutoTaskCostTier infers an automatic cost tier ("trivial", "standard", or "")
// for untagged tasks without overriding complex/critical or concurrency signals.
func SuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	res, err := evalTaskTier(taskTierFacts{
		taskName:    taskName,
		purpose:     purpose,
		readOnly:    readOnly,
		includeConc: true,
	})
	if err != nil || res.AutoTier == "none" {
		return ""
	}
	return res.AutoTier
}

func evalTaskTier(f taskTierFacts) (ClassifyTaskTierResult, error) {
	in := DefaultClassifyTaskTierInput()
	if f.readOnly {
		in.ReadOnly = 1
	}

	var nameTokChunks, purpChunks, purpTokChunks []string
	var nameLow, purpLow string
	var nameTok, purpTok map[string]bool

	if !f.concOnly {
		nameLow = strings.ToLower(strings.TrimSpace(f.taskName))
		purpLow = strings.ToLower(strings.TrimSpace(f.purpose))
		nameSan := sanitizeASCIISubstring(nameLow)
		if len(nameSan) > maxFariTextBytes {
			nameSan = nameSan[:maxFariTextBytes]
		}
		in.Name = nameSan
		nameTok = TokenizeModelText(nameLow)
		purpTok = TokenizeModelText(purpLow)
		nameTokChunks = packWords(sortedASCIITokens(nameTok), maxFariTextBytes)
		if purpLow != "" {
			purpChunks = chunkString(sanitizeASCIISubstring(purpLow), maxFariTextBytes, maxPhraseOverlap)
		}
		purpTokChunks = packWords(sortedASCIITokens(purpTok), maxFariTextBytes)
	}

	var concChunks, concTokChunks []string
	if f.includeConc {
		var concParts []string
		concTok := map[string]bool{}
		addPre := func(low string, toks map[string]bool) {
			if low == "" {
				return
			}
			concParts = append(concParts, sanitizeASCIISubstring(low))
			maps.Copy(concTok, toks)
		}
		addRaw := func(raw string) {
			low := strings.ToLower(strings.TrimSpace(raw))
			if low == "" {
				return
			}
			concParts = append(concParts, sanitizeASCIISubstring(low))
			maps.Copy(concTok, TokenizeModelText(low))
		}
		if !f.concOnly {
			addPre(nameLow, nameTok)
			addPre(purpLow, purpTok)
		} else {
			addRaw(f.taskName)
			addRaw(f.purpose)
		}
		addRaw(f.brief)
		for _, list := range f.extra {
			for _, item := range list {
				addRaw(item)
			}
		}
		concChunks = chunkJoined(concParts, maxFariTextBytes, maxPhraseOverlap)
		concTokChunks = packWords(sortedASCIITokens(concTok), maxFariTextBytes)
	}

	var pathItemChunks, pathRawChunks []string
	if len(f.ownedPaths) > 0 {
		in.PathCount, pathItemChunks, pathRawChunks = collectOwnedPaths(f.ownedPaths)
	}

	rounds := max(1, len(nameTokChunks), len(purpChunks), len(purpTokChunks), len(concChunks), len(concTokChunks), len(pathItemChunks), len(pathRawChunks))
	var res ClassifyTaskTierResult
	for i := range rounds {
		in.NameTokens = chunkAt(nameTokChunks, i)
		in.Purpose = chunkAt(purpChunks, i)
		in.PurposeTokens = chunkAt(purpTokChunks, i)
		in.ConcText = chunkAt(concChunks, i)
		in.ConcTokens = chunkAt(concTokChunks, i)
		in.PathItems = chunkAt(pathItemChunks, i)
		in.PathRaw = chunkAt(pathRawChunks, i)
		if i > 0 {
			in.Name = ""
			in.PriorComplex = yesFlag(res.Complex)
			in.PriorMutating = yesFlag(res.Mutating)
			in.PriorLiteMatch = yesFlag(res.LiteMatch)
			in.PriorStdMatch = yesFlag(res.StdMatch)
			in.PriorConc = yesFlag(res.Conc)
			in.PriorGlob = yesFlag(res.Glob)
		}
		var err error
		res, err = ClassifyTaskTier(in)
		if err != nil {
			return ClassifyTaskTierResult{}, err
		}
	}
	return res, nil
}

func collectOwnedPaths(ownedPaths []string) (distinct uint64, itemChunks, rawChunks []string) {
	seen := make(map[string]struct{}, len(ownedPaths))
	items := make([]string, 0, len(ownedPaths))
	raws := make([]string, 0, len(ownedPaths))
	for _, raw := range ownedPaths {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if tok, ok := sanitizeExactPathToken(p); ok {
			items = append(items, tok)
		}
		raws = append(raws, sanitizeASCIISubstring(p))
		norm := strings.TrimSuffix(strings.TrimPrefix(p, "./"), "/")
		if norm == "" {
			continue
		}
		seen[norm] = struct{}{}
	}
	return uint64(len(seen)), packWords(items, maxFariTextBytes), chunkJoined(raws, maxFariTextBytes, maxPhraseOverlap)
}

// sanitizeASCIISubstring replaces bytes outside printable ASCII (0x20..0x7E)
// with '|', which appears in no phrase or glob pattern in task_tier.fari.
// Callers must pass strings already trimmed and lowercased so Unicode case
// folding (e.g. U+212A -> 'k') runs before byte sanitization.
func sanitizeASCIISubstring(s string) string {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

// sanitizeExactPathToken encodes a single path for whitespace-delimited exact
// membership checks (`any path_items in glob_exact`), replacing spaces and
// non-printable bytes with '_' so internal whitespace cannot split a path.
func sanitizeExactPathToken(p string) (string, bool) {
	if len(p) == 0 || len(p) > maxFariTextBytes {
		return "", false
	}
	for i := range len(p) {
		if p[i] < 0x21 || p[i] > 0x7e {
			b := []byte(p)
			for j := i; j < len(b); j++ {
				if b[j] < 0x21 || b[j] > 0x7e {
					b[j] = '_'
				}
			}
			return string(b), true
		}
	}
	return p, true
}

func isPrintableASCIIWord(s string) bool {
	for i := range len(s) {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func sortedASCIITokens(toks map[string]bool) []string {
	if len(toks) == 0 {
		return nil
	}
	out := make([]string, 0, len(toks))
	for tok := range toks {
		if len(tok) > 0 && len(tok) <= maxFariTextBytes && isPrintableASCIIWord(tok) {
			out = append(out, tok)
		}
	}
	slices.Sort(out)
	return out
}

func packWords(words []string, maxBytes int) []string {
	if len(words) == 0 {
		return nil
	}
	var out []string
	var cur strings.Builder
	for _, w := range words {
		if cur.Len() > 0 && cur.Len()+1+len(w) > maxBytes {
			out = append(out, cur.String())
			cur.Reset()
		}
		if cur.Len() > 0 {
			cur.WriteByte(' ')
		}
		cur.WriteString(w)
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

func chunkJoined(parts []string, maxBytes, overlap int) []string {
	if len(parts) == 0 {
		return nil
	}
	if len(parts) == 1 && len(parts[0]) <= maxBytes {
		return parts
	}
	return chunkString(strings.Join(parts, "|"), maxBytes, overlap)
}

func chunkString(s string, maxBytes, overlap int) []string {
	if len(s) <= maxBytes {
		return []string{s}
	}
	step := maxBytes - overlap
	var out []string
	for start := 0; start < len(s); start += step {
		end := min(start+maxBytes, len(s))
		out = append(out, s[start:end])
		if end == len(s) {
			break
		}
	}
	return out
}

func chunkAt(chunks []string, i int) string {
	if i < len(chunks) {
		return chunks[i]
	}
	return ""
}

func yesFlag(s string) uint64 {
	if s == "yes" {
		return 1
	}
	return 0
}
