package placement

import (
	"path/filepath"
	"slices"
	"strings"
)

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

// HasMultiFileOwnedScope reports whether ownedPaths spans >=3 distinct paths
// or includes a recursive directory glob ("/**" or "**", including sanitized ".").
func HasMultiFileOwnedScope(ownedPaths []string) bool {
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

// HasConcurrencySignal reports whether task metadata carries concurrency,
// lock-free, race, mutex, atomic, HA, consensus, replication, comlink, or
// federation signals.
func HasConcurrencySignal(taskName, purpose, brief string, extra ...[]string) bool {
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

// IsMultiFileConcurrencyTask reports whether a task combines multi-file owned
// scope (>=3 owned paths or '/**' dir glob) with concurrency/HA/consensus/
// replication/comlink/federation signals.
func IsMultiFileConcurrencyTask(taskName, purpose, brief string, ownedPaths, capabilityTags []string) bool {
	return HasMultiFileOwnedScope(ownedPaths) && HasConcurrencySignal(taskName, purpose, brief, capabilityTags, ownedPaths)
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

// SuggestLiteCostTier returns true when taskName/purpose signal read-only/recon work
// without mutating or complex/critical signals.
func SuggestLiteCostTier(taskName, purpose string) bool {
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

// SuggestAutoTaskCostTier infers an automatic cost tier ("trivial", "standard", or "")
// for untagged tasks without overriding complex/critical or concurrency signals.
func SuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	if SuggestLiteCostTier(taskName, purpose) || readOnly {
		return CostTierTrivial
	}
	name, purposeLow, purpTok, isComplex, isMutating := classifyTaskText(taskName, purpose)
	if isComplex || HasConcurrencySignal(taskName, purpose, "") {
		return ""
	}
	if hasPrefixOrBase(name, standardTaskPrefixes) || isMutating || hasAnyRoutingToken(purpTok, standardPurposeKeywords) ||
		containsAny(purposeLow, "unit test", "unit tests", "smoke test", "clean up", "small fix", "minor fix", "simple fix", "config update", "doc update", "update doc", "update docs") {
		return CostTierStandard
	}
	return ""
}
