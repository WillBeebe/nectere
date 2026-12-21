package placement

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

// Overlap preserves substring matches at a named input boundary.
const maxPhraseOverlap = 64

type taskTierFacts struct {
	taskName    string
	purpose     string
	brief       string
	extra       [][]string
	readOnly    bool
	includeConc bool
	concOnly    bool
}

// HasMultiFileOwnedScope reports whether ownedPaths spans >=3 distinct paths
// or includes a recursive directory glob ("/**" or "**", including sanitized ".").
func HasMultiFileOwnedScope(ownedPaths []string) bool {
	ok, err := evalOwnedScope(ownedPaths)
	return err == nil && ok
}

func evalOwnedScope(paths []string) (bool, error) {
	seen := make(map[string]struct{})
	for _, raw := range paths {
		path := filepath.ToSlash(strings.TrimSpace(raw))
		if path == "" {
			continue
		}
		if norm := strings.TrimSuffix(strings.TrimPrefix(path, "./"), "/"); norm != "" {
			seen[norm] = struct{}{}
		}
		for _, window := range faritext.Windows(faritext.Substring(path), maxPhraseOverlap) {
			multi, err := DecideOwnedScope(DecideOwnedScopeInput{Path: window, DistinctCount: uint64(len(seen))})
			if err != nil || multi {
				return multi, err
			}
		}
	}
	return false, nil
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
	return err == nil && res.Conc
}

// IsMultiFileConcurrencyTask reports whether a task combines multi-file owned
// scope (>=3 owned paths or '/**' dir glob) with concurrency/HA/consensus/
// replication/comlink/federation signals.
func IsMultiFileConcurrencyTask(taskName, purpose, brief string, ownedPaths, capabilityTags []string) bool {
	// A scoped spawn may carry a long brief. Avoid tokenizing it for a single file.
	return HasMultiFileOwnedScope(ownedPaths) && HasConcurrencySignal(taskName, purpose, brief, capabilityTags, ownedPaths)
}

// SuggestLiteCostTier returns true when taskName/purpose signal read-only/recon work
// without mutating or complex/critical signals.
func SuggestLiteCostTier(taskName, purpose string) bool {
	res, err := evalTaskTier(taskTierFacts{taskName: taskName, purpose: purpose})
	return err == nil && res.LiteTier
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
	in.ReadOnly = f.readOnly

	var nameTokChunks, purpChunks, purpTokChunks []string
	var nameLow, purpLow string
	var nameTok, purpTok map[string]bool

	if !f.concOnly {
		nameLow = strings.ToLower(strings.TrimSpace(f.taskName))
		purpLow = strings.ToLower(strings.TrimSpace(f.purpose))
		nameSan := faritext.Substring(nameLow)
		if len(nameSan) > limits.V1.InputTextBytes {
			nameSan = nameSan[:limits.V1.InputTextBytes]
		}
		in.Name = nameSan
		nameTok = TokenizeModelText(nameLow)
		purpTok = TokenizeModelText(purpLow)
		nameTokChunks = packWords(sortedASCIITokens(nameTok), limits.V1.InputTextBytes)
		if purpLow != "" {
			purpChunks = faritext.Windows(faritext.Substring(purpLow), maxPhraseOverlap)
		}
		purpTokChunks = packWords(sortedASCIITokens(purpTok), limits.V1.InputTextBytes)
	}

	var concChunks, concTokChunks []string
	if f.includeConc {
		var concParts []string
		concTok := map[string]bool{}
		addPre := func(low string, toks map[string]bool) {
			if low == "" {
				return
			}
			concParts = append(concParts, faritext.Substring(low))
			maps.Copy(concTok, toks)
		}
		addRaw := func(raw string) {
			low := strings.ToLower(strings.TrimSpace(raw))
			if low == "" {
				return
			}
			concParts = append(concParts, faritext.Substring(low))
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
		concChunks = faritext.Windows(strings.Join(concParts, "|"), maxPhraseOverlap)
		concTokChunks = packWords(sortedASCIITokens(concTok), limits.V1.InputTextBytes)
	}

	rounds := max(1, len(nameTokChunks), len(purpChunks), len(purpTokChunks), len(concChunks), len(concTokChunks))
	var res ClassifyTaskTierResult
	for i := range rounds {
		in.NameTokens = chunkAt(nameTokChunks, i)
		in.Purpose = chunkAt(purpChunks, i)
		in.PurposeTokens = chunkAt(purpTokChunks, i)
		in.ConcText = chunkAt(concChunks, i)
		in.ConcTokens = chunkAt(concTokChunks, i)
		if i > 0 {
			in.Name = ""
			in.PriorComplex = res.Complex
			in.PriorMutating = res.Mutating
			in.PriorLiteMatch = res.LiteMatch
			in.PriorStdMatch = res.StdMatch
			in.PriorConc = res.Conc
		}
		var err error
		res, err = ClassifyTaskTier(in)
		if err != nil {
			return ClassifyTaskTierResult{}, err
		}
	}
	return res, nil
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
		if len(tok) > 0 && len(tok) <= limits.V1.InputTextBytes && isPrintableASCIIWord(tok) {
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

func chunkAt(chunks []string, i int) string {
	if i < len(chunks) {
		return chunks[i]
	}
	return ""
}
