package placement

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

// Original Go word lists and helpers retained verbatim as a test-only second
// oracle (also referenced by task_tier_oracle_test.go corpus coverage checks).
func wordSet(words string) map[string]bool {
	fields := strings.Fields(words)
	m := make(map[string]bool, len(fields))
	for _, w := range fields {
		m[w] = true
	}
	return m
}

func containsAny(s string, subs ...string) bool {
	return slices.ContainsFunc(subs, func(sub string) bool { return strings.Contains(s, sub) })
}

var (
	liteTaskPrefixes              = strings.Fields("scout_ explore_ inv_ inventory_ sum_ summary_ extract_ lint_ index_ map_ triage_ catalog_ t0_ r0_ recon_ audit_ read_ check_ inspect_ scan_ search_ leaf_ probe_")
	standardTaskPrefixes          = strings.Fields("test_ tests_ unit_ doc_ docs_ readme_ fmt_ format_ gofmt_ chore_ clean_ cleanup_ config_ cfg_ yaml_ json_ schema_ typo_ rename_ helper_ util_ stub_ mock_ fixture_ validate_ verify_")
	litePurposeKeywords           = wordSet("scout scouting explore exploratory inventory inv summarize summary extract extraction lint linting index indexing map mapping triage catalog recon reconnaissance audit auditing read check checking inspect inspecting inspection scan scanning search searching grep probe probing leaf boilerplate trivial mechanical lookup list")
	standardPurposeKeywords       = wordSet("test tests testing unit doc docs documentation docstring comment comments markdown readme changelog typo typos format formatting gofmt cleanup chore rename renaming config configs yaml json schema fixture fixtures mock mocks stub stubs helper helpers validate validation verify verification standard routine straightforward minor")
	mutatingTaskKeywords          = wordSet("implement implements implemented implementing impl fix fixes fixed fixing hotfix patch patches patched patching edit edits edited editing modify modifies modified modifying write writes writing update updates updating upgrade upgrades upgrading integrate integrates integrating integration deploy deploys deployed deploying debug debugging add adds adding create creates creating remove delete build builds building")
	complexOrCriticalTaskKeywords = wordSet("architect architecture architectural design redesign refactor refactors refactored refactoring migrate migrates migrated migration rewrite rewrites rewriting security vulnerability auth oauth cryptographic crypto consensus accord concurrency concurrent race deadlock mutex distributed protocol compiler scheduler engine core kernel critical complex deep synthesize synthesis")
	concurrencySignalKeywords     = wordSet("concurrency concurrent concurrently lockfree waitfree race races racing racy mutex mutexes rwmutex rwlock spinlock deadlock deadlocks livelock semaphore semaphores waitgroup atomic atomics atomically ha failover quorum consensus replication replicate replicated federation federated federate comlink comlinkbridge comlinkd")
)

func origHasMultiFileOwnedScope(ownedPaths []string) bool {
	if len(ownedPaths) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(ownedPaths))
	for _, raw := range ownedPaths {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p == "." || p == "**" || strings.HasSuffix(p, "/**") || strings.Contains(p, "/**/") || strings.HasSuffix(p, "/**/*") || strings.Contains(p, "**") {
			return true
		}
		norm := strings.TrimSuffix(strings.TrimPrefix(p, "./"), "/")
		if norm == "" {
			continue
		}
		seen[norm] = struct{}{}
	}
	return len(seen) >= 3
}

func origHasConcurrencySignal(taskName, purpose, brief string, extra ...[]string) bool {
	checkText := func(raw string) bool {
		low := strings.ToLower(strings.TrimSpace(raw))
		if low == "" {
			return false
		}
		if containsAny(low,
			"lock-free", "lock free", "wait-free", "wait free",
			"race-condition", "race condition", "data-race", "data race",
			"high-availability", "high availability", "compare-and-swap",
			"split-brain", "split brain", "comlink",
		) {
			return true
		}
		return hasAnyRoutingToken(TokenizeModelText(low), concurrencySignalKeywords)
	}
	if checkText(taskName) || checkText(purpose) || checkText(brief) {
		return true
	}
	for _, list := range extra {
		for _, item := range list {
			if checkText(item) {
				return true
			}
		}
	}
	return false
}

func origIsMultiFileConcurrencyTask(taskName, purpose, brief string, ownedPaths, capabilityTags []string) bool {
	return origHasMultiFileOwnedScope(ownedPaths) && origHasConcurrencySignal(taskName, purpose, brief, capabilityTags, ownedPaths)
}

func hasAnyRoutingToken(tokens, dict map[string]bool) bool {
	for tok := range tokens {
		if dict[tok] {
			return true
		}
	}
	return false
}

func hasPrefixOrBase(name string, prefixes []string) bool {
	return slices.ContainsFunc(prefixes, func(pfx string) bool {
		base := strings.TrimSuffix(pfx, "_")
		return strings.HasPrefix(name, pfx) || strings.HasPrefix(name, base+"-") || name == base
	})
}

func classifyTaskText(taskName, purpose string) (name, purposeLow string, purpTok map[string]bool, isComplex, isMutating bool) {
	name, purposeLow = strings.ToLower(strings.TrimSpace(taskName)), strings.ToLower(strings.TrimSpace(purpose))
	nameTok := TokenizeModelText(name)
	purpTok = TokenizeModelText(purposeLow)
	isComplex = hasAnyRoutingToken(nameTok, complexOrCriticalTaskKeywords) ||
		hasAnyRoutingToken(purpTok, complexOrCriticalTaskKeywords) ||
		containsAny(purposeLow, "root-cause", "root cause", "threat model")
	isMutating = hasAnyRoutingToken(nameTok, mutatingTaskKeywords) || hasAnyRoutingToken(purpTok, mutatingTaskKeywords)
	return name, purposeLow, purpTok, isComplex, isMutating
}

func origSuggestLiteCostTier(taskName, purpose string) bool {
	name, purposeLow, purpTok, isComplex, isMutating := classifyTaskText(taskName, purpose)
	if isComplex || isMutating {
		return false
	}
	if hasPrefixOrBase(name, liteTaskPrefixes) {
		return true
	}
	return purposeLow != "" && (containsAny(purposeLow, "read-only", "read only", "readonly", "flash-lite", "flash lite", "cost_tier=trivial", "cost-tier=trivial", "status check", "health check", "file list", "symbol index") ||
		hasAnyRoutingToken(purpTok, litePurposeKeywords))
}

func origSuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	if origSuggestLiteCostTier(taskName, purpose) || readOnly {
		return CostTierTrivial
	}
	name, purposeLow, purpTok, isComplex, isMutating := classifyTaskText(taskName, purpose)
	if isComplex || origHasConcurrencySignal(taskName, purpose, "") {
		return ""
	}
	if hasPrefixOrBase(name, standardTaskPrefixes) || isMutating || hasAnyRoutingToken(purpTok, standardPurposeKeywords) ||
		containsAny(purposeLow, "unit test", "unit tests", "smoke test", "clean up", "small fix", "minor fix", "simple fix", "config update", "doc update", "update doc", "update docs") {
		return CostTierStandard
	}
	return ""
}

func checkTaskTierParity(t *testing.T, label, taskName, purpose, brief string, ownedPaths, tags []string, readOnly bool) {
	t.Helper()
	if _, err := evalOwnedScope(ownedPaths); err != nil {
		t.Fatalf("%s: evalOwnedScope err: %v", label, err)
	}
	if _, err := evalTaskTier(taskTierFacts{taskName: taskName, purpose: purpose, brief: brief, extra: [][]string{tags, ownedPaths}, includeConc: true, concOnly: true}); err != nil {
		t.Fatalf("%s: evalTaskTier(conc) err: %v", label, err)
	}
	if _, err := evalTaskTier(taskTierFacts{taskName: taskName, purpose: purpose, readOnly: readOnly, includeConc: true}); err != nil {
		t.Fatalf("%s: evalTaskTier(auto) err: %v", label, err)
	}

	if got, want := HasMultiFileOwnedScope(ownedPaths), origHasMultiFileOwnedScope(ownedPaths); got != want {
		t.Fatalf("%s: HasMultiFileOwnedScope(%q) = %v, want %v", label, ownedPaths, got, want)
	}
	if got, want := HasConcurrencySignal(taskName, purpose, ""), origHasConcurrencySignal(taskName, purpose, ""); got != want {
		t.Fatalf("%s: HasConcurrencySignal(text) = %v, want %v", label, got, want)
	}
	if got, want := HasConcurrencySignal(taskName, purpose, brief, tags, ownedPaths), origHasConcurrencySignal(taskName, purpose, brief, tags, ownedPaths); got != want {
		t.Fatalf("%s: HasConcurrencySignal(all) = %v, want %v", label, got, want)
	}
	if got, want := IsMultiFileConcurrencyTask(taskName, purpose, brief, ownedPaths, tags), origIsMultiFileConcurrencyTask(taskName, purpose, brief, ownedPaths, tags); got != want {
		t.Fatalf("%s: IsMultiFileConcurrencyTask = %v, want %v", label, got, want)
	}
	if got, want := SuggestLiteCostTier(taskName, purpose), origSuggestLiteCostTier(taskName, purpose); got != want {
		t.Fatalf("%s: SuggestLiteCostTier = %v, want %v", label, got, want)
	}
	if got, want := SuggestAutoTaskCostTier(taskName, purpose, readOnly), origSuggestAutoTaskCostTier(taskName, purpose, readOnly); got != want {
		t.Fatalf("%s: SuggestAutoTaskCostTier = %q, want %q", label, got, want)
	}
}

func TestTaskTierParityGoldenAndGenerated(t *testing.T) {
	raw, err := os.ReadFile(taskTierOraclePath)
	if err != nil {
		t.Fatalf("read %s: %v", taskTierOraclePath, err)
	}
	var fix taskTierOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", taskTierOraclePath, err)
	}
	for _, tc := range fix.Cases {
		checkTaskTierParity(t, "golden/"+tc.ID, tc.TaskName, tc.Purpose, tc.Brief, tc.OwnedPaths, tc.CapabilityTags, tc.ReadOnly)
	}

	// Deterministic corpus of 2,500 generated inputs.
	rng := rand.New(rand.NewPCG(0x7a57_71e2, 0x2026_1216))
	allKeys := func(m map[string]bool) []string {
		ks := make([]string, 0, len(m))
		for k := range m {
			ks = append(ks, k)
		}
		slices.Sort(ks)
		return ks
	}
	prefixes := append(slices.Clone(liteTaskPrefixes), standardTaskPrefixes...)
	words := []string{"alpha", "beta", "gamma", "billing", "invoice", "chart", "ledger", "module", "graceful", "clockwork", "anatomical", "score", "prefix", "author", "raceday", "locksmith", "haha", "telecom", "link", "lock", "free", "x", "high", "café", "naïve", "日本語"}
	words = append(words, allKeys(litePurposeKeywords)...)
	words = append(words, allKeys(standardPurposeKeywords)...)
	words = append(words, allKeys(mutatingTaskKeywords)...)
	words = append(words, allKeys(complexOrCriticalTaskKeywords)...)
	words = append(words, allKeys(concurrencySignalKeywords)...)
	phrases := []string{
		"lock-free", "lock free", "wait-free", "wait free", "race-condition", "race condition",
		"data-race", "data race", "high-availability", "high availability", "compare-and-swap",
		"split-brain", "split brain", "comlink", "root-cause", "root cause", "threat model",
		"read-only", "read only", "readonly", "flash-lite", "flash lite", "cost_tier=trivial",
		"cost-tier=trivial", "status check", "health check", "file list", "symbol index",
		"unit test", "unit tests", "smoke test", "clean up", "small fix", "minor fix",
		"simple fix", "config update", "doc update", "update doc", "update docs",
	}
	seps := []string{" ", "  ", "\t", "\n", "\r\n", "-", "_", "/", "|", ",", ":", ";", ".", "—", "\x00"}
	pathPool := []string{
		"", "  ", ".", "./", "/", "**", "a.go", "./a.go", "a.go/", "b.go", "c.go", "d.go",
		"pkg/*.go", "pkg/**", "pkg/**/x.go", "pkg/**/*", "foo**bar", "a*", "*b", "a . b",
		"internal/comlink/p.go", "café/résumé.go", "a\tb.go", "a\x00b.go", "a|b.go", "a\\b.go",
	}
	pick := func(xs []string) string { return xs[rng.IntN(len(xs))] }
	randCase := func(s string) string {
		switch rng.IntN(4) {
		case 0:
			return strings.ToUpper(s)
		case 1:
			return strings.ToLower(s)
		case 2:
			return "  " + s + "\t"
		default:
			return s
		}
	}
	randText := func(maxParts int) string {
		n := rng.IntN(maxParts + 1)
		var b strings.Builder
		for i := range n {
			if i > 0 {
				b.WriteString(pick(seps))
			}
			if rng.IntN(4) == 0 {
				b.WriteString(pick(phrases))
			} else {
				b.WriteString(pick(words))
			}
		}
		return randCase(b.String())
	}
	randName := func() string {
		if rng.IntN(8) == 0 {
			return ""
		}
		switch rng.IntN(5) {
		case 0:
			base := strings.TrimSuffix(pick(prefixes), "_")
			endings := []string{"_item", "-item", "", "x_item", "/item", "é"}
			return randCase(base + pick(endings))
		case 1:
			return randCase(pick(prefixes) + pick(words))
		default:
			return randText(4)
		}
	}

	for i := range 2500 {
		var paths, tags []string
		for range rng.IntN(6) {
			paths = append(paths, pick(pathPool))
		}
		for range rng.IntN(4) {
			tags = append(tags, randText(2))
		}
		checkTaskTierParity(t, fmt.Sprintf("gen/%04d", i), randName(), randText(8), randText(4), paths, tags, rng.IntN(2) == 1)
	}
}

func TestTaskTierParityAdversarialAndChunking(t *testing.T) {
	pad := strings.Repeat("z", 2040)
	longTokens := make([]string, 350)
	for i := range longTokens {
		longTokens[i] = fmt.Sprintf("neutraltok%04d", i)
	}
	longTokStr := strings.Join(longTokens, " ")

	cases := []struct {
		label    string
		name     string
		purpose  string
		brief    string
		paths    []string
		tags     []string
		readOnly bool
	}{
		{"kelvin_to_k", "loc\u212a-free", "comlin\u212a", "", nil, nil, false},
		{"dotted_I", "coml\u0130nk", "read\u0130only", "", nil, nil, false},
		{"control_breaks_phrase", "lock\nfree", "read\tonly root\rcause unit\x00test", "", nil, nil, false},
		{"non_ascii_breaks_phrase", "lockéfree", "split—brain", "", nil, nil, false},
		{"cross_field_no_join", "lock", "free", "read", []string{"only"}, []string{"high"}, false},
		{"pipe_inside_input", "a|b", "lock|free", "com|link", []string{"a*", "*b"}, nil, false},
		{"path_dot_with_spaces", "t", "p", "", []string{"a . b", " . "}, nil, false},
		{"phrase_across_2048", "neutral", pad + "high-availability" + "zzzz", "", nil, nil, false},
		{"lite_phrase_across_2048", "neutral", pad + "cost_tier=trivial" + "zzzz", "", nil, nil, false},
		{"std_phrase_across_2048", "neutral", pad + "config update" + "zzzz", "", nil, nil, false},
		{"conflict_across_chunks_mut", "neutral", "scout " + strings.Repeat("q ", 2000) + "fix", "", nil, nil, false},
		{"conflict_across_chunks_cpx", "scout_item", strings.Repeat("q ", 2000) + "root-cause", "", nil, nil, false},
		{"long_name_prefix_ok", "scout_" + strings.Repeat("a", 3000), "neutral", "", nil, nil, false},
		{"long_name_base_not_exact", "scout" + strings.Repeat("a", 3000), "neutral", "", nil, nil, false},
		{"long_name_late_comlink", strings.Repeat("a", 3000) + "_comlink", "neutral", "", nil, nil, false},
		{"long_token_set_late_conc", "neutral", longTokStr + " waitgroup", "", nil, nil, false},
		{"long_path_glob_across_2048", "neutral", "mutex", "", []string{strings.Repeat("a", 2047) + "**" + strings.Repeat("b", 50)}, nil, false},
		{"long_path_exact_dot_late", "neutral", "mutex", "", append(slices.Repeat([]string{"a.go"}, 200), "."), nil, false},
		{"long_token_over_2048", "neutral", strings.Repeat("w", 2500) + " scout", "", nil, nil, false},
		{"long_path_over_2048_no_glob", "neutral", "mutex", "", []string{strings.Repeat("x", 2500), "b.go"}, nil, false},
		{"huge_readonly_override", "rewrite_kernel", strings.Repeat("q ", 2000) + "deadlock", "", nil, nil, true},
	}
	for _, tc := range cases {
		checkTaskTierParity(t, "adv/"+tc.label, tc.name, tc.purpose, tc.brief, tc.paths, tc.tags, tc.readOnly)
	}

	// Verify the generated Fari function itself rejects unsanitized inputs (fail-closed boundary).
	badLen := DefaultClassifyTaskTierInput()
	badLen.Purpose = strings.Repeat("a", 65537)
	if _, err := ClassifyTaskTier(badLen); err == nil {
		t.Fatal("ClassifyTaskTier accepted >65536-byte string input")
	}
	badASCII := DefaultClassifyTaskTierInput()
	badASCII.Purpose = "hello\nworld"
	if _, err := ClassifyTaskTier(badASCII); err == nil {
		t.Fatal("ClassifyTaskTier accepted non-printable-ASCII string input")
	}
}

func TestPlacementTextInputBoundary(t *testing.T) {
	n := limits.V1.InputTextBytes
	pad := strings.Repeat("a", n-6)
	checkTaskTierParity(t, "concurrency-split", "neutral", pad+"high-availability", "", []string{"."}, nil, false)
	checkTaskTierParity(t, "scope-split", "neutral", "mutex", "", []string{strings.Repeat("a", n-1) + "**/end"}, nil, false)
	checkTaskTierParity(t, "scope-trailing-dot", "neutral", "mutex", "", []string{strings.Repeat("x", n) + "."}, nil, false)
	checkTaskTierParity(t, "priority-across-windows", "scout_task", strings.Repeat("x", n+1)+" root-cause", "", nil, nil, false)
	checkTaskTierParity(t, "single-file", "task", "review", pad+"mutex", []string{"x.go"}, nil, false)
}

func BenchmarkSingleFileConcurrency(b *testing.B) {
	purpose := strings.Repeat("Confirm basic forms and associated diagrams without changing modules. ", 80) + "Write tests"
	paths := []string{"path/to/file.go"}
	b.ReportAllocs()
	for b.Loop() {
		if IsMultiFileConcurrencyTask("test_retry", purpose, "", paths, nil) {
			b.Fatal("single file classified as multi-file")
		}
	}
}
