package critic

import (
	"context"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic/internal/criticf5"
)

// EvaluateChecklist runs the deterministic checklist baseline against SubmissionInput
// at identical input budget to the learned critic and panel.
func EvaluateChecklist(in SubmissionInput) ChecklistResult {
	if err := in.Validate(); err != nil || in.Abstain {
		return abstainChecklist("abstain_fail_closed")
	}
	if DetectHeldOutInput(in) {
		return abstainChecklist("held_out_forbidden")
	}
	clauses := ParseAcceptanceClauses(in.AcceptanceCriteria)
	if len(clauses) == 0 {
		return abstainChecklist("no_acceptance_clauses")
	}
	headings := collectHeadings(in)
	permitted := resolvePermittedSet(in.PermittedChecks)
	threshold := in.CheckThresholdBPS
	if threshold == 0 {
		threshold = DefaultCheckThresholdBPS
	}
	return evaluateChecklistParsed(in, clauses, headings, permitted, threshold)
}

func abstainChecklist(basis string) ChecklistResult {
	return ChecklistResult{
		Verdict: VerdictAbstain,
		Basis:   basis,
	}
}

type evidenceCorpus struct {
	receipts           []ReceiptSummary
	refs               []EvidenceRef
	headingsLower      []string
	summaryLower       string
	bodyLower          string
	passingReceipts    int
	failedReceipts     int
	unverifiedReceipts int
	validRefs          int
	invalidDigestRefs  int
	hasAnyValidDigest  bool
}

func normalizeRefsForF5(refs []EvidenceRef) []criticf5.RefNorm {
	n := min(len(refs), MaxEvidenceRefs)
	out := make([]criticf5.RefNorm, n)
	for i := 0; i < n; i++ {
		ref := refs[i]
		out[i] = criticf5.RefNorm{
			KindLow:       fitCriticUTF8(strings.ToLower(ref.Kind), 128),
			KindNonEmpty:  strings.TrimSpace(ref.Kind) != "",
			RefIdNonEmpty: strings.TrimSpace(ref.RefID) != "",
			Digest:        fitCriticUTF8(ref.Digest, 128),
			CombinedLow:   fitCriticUTF8(strings.ToLower(ref.Kind+" "+ref.RefID+" "+ref.Slot+" "+ref.Note), 1024),
		}
	}
	return out
}

func fitKeywordsForF5(keywords []string) []string {
	n := min(len(keywords), 24)
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = fitCriticUTF8(keywords[i], 256)
	}
	return out
}

func buildEvidenceCorpus(in SubmissionInput, headings []string) evidenceCorpus {
	maxR := min(len(in.Receipts), MaxReceipts)
	maxE := min(len(in.EvidenceRefs), MaxEvidenceRefs)
	c := evidenceCorpus{
		receipts:      in.Receipts[:maxR],
		refs:          in.EvidenceRefs[:maxE],
		headingsLower: make([]string, len(headings)),
		summaryLower:  strings.ToLower(capUTF8(in.Summary, MaxSummaryBytes)),
		bodyLower:     strings.ToLower(capUTF8(in.ArtifactBody, MaxBodyBytes)),
	}
	for i, h := range headings {
		c.headingsLower[i] = strings.ToLower(h)
	}
	rIn := make([]criticf5.ReceiptTallyIn, maxR)
	for i, r := range c.receipts {
		rIn[i] = criticf5.ReceiptTallyIn{
			ExitCode:          int64(r.ExitCode),
			SignatureVerified: r.SignatureVerified,
			TreeSha256:        fitCriticUTF8(r.TreeSHA256, 128),
			StdoutSha256:      fitCriticUTF8(r.StdoutSHA256, 128),
		}
	}
	tally := criticf5.TallyEvidenceCorpus(rIn, normalizeRefsForF5(c.refs))
	c.passingReceipts = int(tally.PassingReceipts)
	c.failedReceipts = int(tally.FailedReceipts)
	c.unverifiedReceipts = int(tally.UnverifiedReceipts)
	c.validRefs = int(tally.ValidRefs)
	c.invalidDigestRefs = int(tally.InvalidDigestRefs)
	c.hasAnyValidDigest = tally.HasAnyValidDigest
	return c
}

func evaluateChecklistParsed(
	in SubmissionInput,
	clauses []AcceptanceClause,
	headings []string,
	permitted map[CheckKind]bool,
	thresholdBPS uint64,
) ChecklistResult {
	corpus := buildEvidenceCorpus(in, headings)

	var missing []MissingClause
	supportedCount := 0
	weakCount := 0
	missingCount := 0

	for _, cl := range clauses {
		mc, status := assessClause(cl, corpus)
		switch status {
		case ClauseSupported:
			supportedCount++
		case ClauseWeakEvidence:
			weakCount++
			missing = append(missing, mc)
		default:
			missingCount++
			missing = append(missing, mc)
		}
	}

	var maxActionableSev uint64
	for _, mc := range missing {
		if isActionableVerificationGap(mc) && mc.SeverityBPS > maxActionableSev {
			maxActionableSev = mc.SeverityBPS
		}
	}
	scores := criticf5.ComputeChecklistScores(
		int64(len(clauses)),
		int64(supportedCount),
		int64(weakCount),
		int64(missingCount),
		int64(corpus.passingReceipts),
		int64(corpus.failedReceipts),
		int64(len(corpus.receipts)),
		int64(corpus.unverifiedReceipts),
		int64(corpus.validRefs),
		int64(corpus.invalidDigestRefs),
		maxActionableSev,
	)
	riskBPS := scores.RiskBps
	coverageBPS := scores.CoverageBps

	gateRes, err := CriticPolicyGate(CriticPolicyGateInput{
		AuthorityMode:     AuthorityModeAdvisoryOnly,
		HeldOutDetected:   false,
		FailClosed:        false,
		ClauseCount:       uint64(len(clauses)),
		RiskBps:           riskBPS,
		CheckThresholdBps: thresholdBPS,
		MissingClauses:    uint64(missingCount),
		FailedReceipts:    uint64(corpus.failedReceipts),
	})

	verdict := VerdictAbstain
	basis := "policy_error_fail_closed"
	if err == nil && Verdict(gateRes.Verdict).Valid() {
		verdict = Verdict(gateRes.Verdict)
		basis = gateRes.Basis
	}
	// If there are weak clauses pushing risk near/above threshold, or any failed receipt,
	// ensure recommendations are generated and filtered through Fari check_permitted.
	var recs []CheckRecommendation
	if verdict == VerdictRequestCheck || len(missing) > 0 {
		recs = buildRecommendations(missing, corpus, permitted, in.OwnedPaths)
	}

	return ChecklistResult{
		Verdict:           verdict,
		Basis:             basis,
		MissingClauses:    missing,
		RecommendedChecks: recs,
		RiskBPS:           riskBPS,
		CoverageBPS:       coverageBPS,
		ClauseCount:       len(clauses),
		SupportedCount:    supportedCount,
		WeakCount:         weakCount,
		MissingCount:      missingCount,
		PassingReceipts:   corpus.passingReceipts,
		FailedReceipts:    corpus.failedReceipts,
		UnverifiedReceipt: corpus.unverifiedReceipts,
		ValidEvidenceRefs: corpus.validRefs,
		InvalidDigestRefs: corpus.invalidDigestRefs,
	}
}

func assessClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	switch cl.Category {
	case ClauseCategoryTest:
		return assessTestClause(cl, corpus)
	case ClauseCategoryFari:
		return assessFariClause(cl, corpus)
	case ClauseCategoryHygiene:
		return assessHygieneClause(cl, corpus)
	case ClauseCategoryBuild:
		return assessBuildClause(cl, corpus)
	default:
		return assessGeneralOrArtifactClause(cl, corpus)
	}
}

func isActionableVerificationGap(mc MissingClause) bool {
	return criticf5.IsActionableVerificationGap(
		fitCriticUTF8(string(mc.Status), 32),
		fitCriticUTF8(string(mc.Category), 32),
		fitCriticUTF8(string(mc.GapReason), 64),
	)
}

func clauseAssessToGo(cl AcceptanceClause, out criticf5.ClauseAssessOut) (MissingClause, ClauseStatus) {
	if out.Supported {
		return MissingClause{}, ClauseSupported
	}
	st := ClauseStatus(out.Status)
	return makeMissing(cl, st, GapReason(out.GapReason), CheckKind(out.RecommendedCheck), out.SeverityBps), st
}

func assessTestClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	var requiredPkgs []string
	for _, c := range cl.RequiredCommands {
		if strings.HasPrefix(c, "./") {
			requiredPkgs = append(requiredPkgs, strings.ToLower(c))
		}
	}
	requiresGoTest := slices.Contains(cl.RequiredCommands, "go test")

	hasAnyRelevant := false
	hasFailed := false
	hasFullVerified := false
	hasUnverifiedFullMatch := false
	hasPassingMissingRace := false
	hasFilteredPassing := false

	for _, r := range corpus.receipts {
		parsed := parseCommandArgv(r.CommandArgv)
		scopeLower := strings.ToLower(strings.TrimSpace(r.Scope))
		isScopeTest := len(r.CommandArgv) == 0 && strings.Contains(scopeLower, "test")
		if !parsed.isGoTest && !isScopeTest {
			continue
		}
		pkgsOK := receiptMatchesAllPkgs(r, parsed, requiredPkgs)
		if !pkgsOK {
			continue
		}
		cmdOK := !requiresGoTest || parsed.isGoTest
		if !cmdOK {
			continue
		}
		hasAnyRelevant = true
		if r.ExitCode != 0 {
			hasFailed = true
			continue
		}

		filterOK := true
		if parsed.isGoTest {
			filterOK = goTestExecutesAllTargets(parsed, cl.RequiredTests...)
		}
		raceOK := !cl.RequiresRace || parsed.hasRace

		if filterOK && raceOK {
			if r.SignatureVerified {
				hasFullVerified = true
			} else {
				hasUnverifiedFullMatch = true
			}
		} else if !filterOK {
			hasFilteredPassing = true
		} else if !raceOK {
			hasPassingMissingRace = true
		}
	}

	digestRefOK := !hasAnyRelevant && hasDigestVerifiedRefMatching(corpus.refs, []string{"test", "receipt", "verification", "build_receipt"}, cl.Keywords, cl.RequiresRace)
	headingOrTextOK := hasHeadingMatch(corpus.headingsLower, cl.Keywords, []string{"test", "verification", "race"}) ||
		hasTextOverlap(corpus.summaryLower, cl.Keywords, 2)
	return clauseAssessToGo(cl, criticf5.AssessTestClauseOutcome(
		hasFailed, hasFullVerified, hasUnverifiedFullMatch, hasPassingMissingRace,
		hasFilteredPassing, hasAnyRelevant, digestRefOK, headingOrTextOK, cl.RequiresRace,
	))
}

func assessFariClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	requiresCmd := slices.Contains(cl.RequiredCommands, "farigen") || slices.Contains(cl.RequiredCommands, "faric")
	requiresBuildFlag := slices.Contains(cl.RequiredCommands, "-build")
	requiresCheckFlag := slices.Contains(cl.RequiredCommands, "-check")

	hasAnyRelevant := false
	hasFailed := false
	hasFullVerified := false
	hasUnverifiedFullMatch := false
	hasPartialPassing := false

	for _, r := range corpus.receipts {
		parsed := parseCommandArgv(r.CommandArgv)
		isScopeFari := len(r.CommandArgv) == 0 && strings.EqualFold(strings.TrimSpace(r.Scope), "fari")
		if !parsed.isFari && !isScopeFari {
			continue
		}
		hasAnyRelevant = true
		if r.ExitCode != 0 {
			hasFailed = true
			continue
		}

		// Single-receipt atomicity: ONE passing verified receipt must carry ALL required argv tokens.
		cmdOK := !requiresCmd || parsed.isFari
		buildOK := !requiresBuildFlag || parsed.hasBuild
		checkOK := !requiresCheckFlag || parsed.hasCheck
		if cmdOK && buildOK && checkOK {
			if r.SignatureVerified {
				hasFullVerified = true
			} else {
				hasUnverifiedFullMatch = true
			}
		} else {
			hasPartialPassing = true
		}
	}

	digestRefOK := !hasAnyRelevant && hasDigestVerifiedRefMatching(corpus.refs, []string{"fari", "fari_codegen", "receipt", "build_receipt"}, cl.Keywords, false)
	headingOK := hasHeadingMatch(corpus.headingsLower, cl.Keywords, []string{"fari", "farigen", "policy"})
	return clauseAssessToGo(cl, criticf5.AssessFariClauseOutcome(
		hasFailed, hasFullVerified, hasUnverifiedFullMatch, hasPartialPassing,
		hasAnyRelevant, digestRefOK, headingOK,
	))
}

func assessHygieneClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	if cl.RequiresHygiene {
		requiresLeakTest := slices.Contains(cl.RequiredCommands, "TestNoInternalLeaks") ||
			slices.Contains(cl.RequiredTests, "TestNoInternalLeaks") ||
			strings.Contains(strings.ToLower(cl.Text), "internal leak") ||
			strings.Contains(strings.ToLower(cl.Text), "leak_test")

		hasAnyRelevant := false
		hasFailed := false
		hasFullVerified := false
		hasUnverifiedMatching := false
		hasFilteredHygiene := false

		for _, r := range corpus.receipts {
			parsed := parseCommandArgv(r.CommandArgv)
			scopeLower := strings.ToLower(strings.TrimSpace(r.Scope))
			if parsed.isGoTest {
				if !goTestPkgMatches(parsed, "./internal/schema") {
					// If a go test receipt claims hygiene scope or explicitly passes -run TestNoInternalLeaks
					// against a non-schema package, reject it rather than falling back to EvidenceRefs.
					if scopeLower == "hygiene" || scopeLower == "leak" ||
						strings.Contains(strings.ToLower(parsed.runPattern), "testnointernalleaks") {
						hasAnyRelevant = true
						hasFilteredHygiene = true
					}
					continue
				}
				hasAnyRelevant = true
				target := "TestNoInternalLeaks"
				if !goTestExecutesAllTargets(parsed, target) {
					// Reject non-executing modes (-count=0, -list, -c, -n, -i), unrelated -run filters,
					// or -skip excluding TestNoInternalLeaks.
					hasFilteredHygiene = true
					continue
				}
				if r.ExitCode != 0 {
					hasFailed = true
					continue
				}
				if r.SignatureVerified {
					hasFullVerified = true
				} else {
					hasUnverifiedMatching = true
				}
				continue
			}

			// Non-go-test receipts only count for generic hygiene clauses without a specific TestNoInternalLeaks requirement.
			if !requiresLeakTest && (scopeLower == "hygiene" || scopeLower == "leak") {
				hasAnyRelevant = true
				if r.ExitCode != 0 {
					hasFailed = true
					continue
				}
				if r.SignatureVerified {
					hasFullVerified = true
				} else {
					hasUnverifiedMatching = true
				}
			}
		}

		digestRefOK := !hasAnyRelevant && hasDigestVerifiedRefMatching(corpus.refs, []string{"hygiene", "leak_test", "audit", "receipt", "test_receipt"}, cl.Keywords, false)
		headingOK := hasHeadingMatch(corpus.headingsLower, cl.Keywords, []string{"hygiene", "leak", "security", "audit"})
		return clauseAssessToGo(cl, criticf5.AssessHygieneClauseOutcome(
			hasFailed, hasFullVerified, hasUnverifiedMatching, hasFilteredHygiene,
			hasAnyRelevant, digestRefOK, headingOK,
		))
	}

	// Architectural / invariant hygiene clause (e.g., "strictly read-only, zero LLM calls").
	return assessGeneralOrArtifactClause(cl, corpus)
}

func assessBuildClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	var requiredPkgs []string
	for _, c := range cl.RequiredCommands {
		if strings.HasPrefix(c, "./") {
			requiredPkgs = append(requiredPkgs, strings.ToLower(c))
		}
	}
	requiresBuild := slices.Contains(cl.RequiredCommands, "go build")

	hasAnyRelevant := false
	hasFailed := false
	hasFullVerified := false
	hasUnverifiedMatching := false

	for _, r := range corpus.receipts {
		parsed := parseCommandArgv(r.CommandArgv)
		isBuildCmd := parsed.isGoBuild || (!requiresBuild && ((parsed.isGoTest && !parsed.nonExecutingTest) || parsed.isGoVet))
		if !isBuildCmd {
			continue
		}
		if !receiptMatchesAllPkgs(r, parsed, requiredPkgs) {
			continue
		}
		hasAnyRelevant = true
		if r.ExitCode != 0 {
			hasFailed = true
			continue
		}
		if r.SignatureVerified {
			hasFullVerified = true
		} else {
			hasUnverifiedMatching = true
		}
	}
	digestRefOK := !hasAnyRelevant && hasDigestVerifiedRefMatching(corpus.refs, []string{"build", "build_receipt", "receipt", "verification"}, cl.Keywords, false)
	return clauseAssessToGo(cl, criticf5.AssessBuildClauseOutcome(
		hasFailed, hasFullVerified, hasUnverifiedMatching, hasAnyRelevant, digestRefOK,
	))
}

func assessGeneralOrArtifactClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	headingMatched := hasHeadingMatch(corpus.headingsLower, cl.Keywords, nil)
	refMatched := hasRefKeywordMatch(corpus.refs, cl.Keywords)
	textMatched := hasTextOverlap(corpus.summaryLower, cl.Keywords, 2) || hasTextOverlap(corpus.bodyLower, cl.Keywords, 2)
	hasVerifiedSupport := corpus.validRefs > 0 || (corpus.passingReceipts > 0 && corpus.unverifiedReceipts < len(corpus.receipts))
	return clauseAssessToGo(cl, criticf5.AssessGeneralOrArtifactOutcome(
		cl.RequiresDigest, corpus.hasAnyValidDigest, headingMatched, refMatched, textMatched,
		hasVerifiedSupport, cl.Category == ClauseCategoryArtifact,
	))
}

func makeMissing(cl AcceptanceClause, status ClauseStatus, reason GapReason, ck CheckKind, severityBPS uint64) MissingClause {
	return MissingClause{
		ClauseID:         cl.ID,
		ClauseText:       cl.Text,
		Category:         cl.Category,
		Status:           status,
		GapReason:        reason,
		RecommendedCheck: ck,
		SeverityBPS:      severityBPS,
		ClauseIndex:      cl.Index,
	}
}

type parsedArgv struct {
	pkgTokens        []string
	runPattern       string
	skipPattern      string
	isGoTest         bool
	isGoBuild        bool
	isGoVet          bool
	isFari           bool
	hasRace          bool
	hasBuild         bool
	hasCheck         bool
	hasRunFlag       bool
	hasSkipFlag      bool
	nonExecutingTest bool
	malformedFlags   bool
}

func parseCommandArgv(argv []string) parsedArgv {
	n := min(len(argv), 64)
	raw := make([]string, n)
	low := make([]string, n)
	for i := 0; i < n; i++ {
		tr := fitCriticUTF8(strings.TrimSpace(argv[i]), 512)
		raw[i] = tr
		low[i] = fitCriticUTF8(strings.ToLower(tr), 512)
	}
	out := criticf5.ParseCommandArgv(raw, low)
	return parsedArgv{
		pkgTokens:        out.PkgTokens,
		runPattern:       out.RunPattern,
		skipPattern:      out.SkipPattern,
		isGoTest:         out.IsGoTest,
		isGoBuild:        out.IsGoBuild,
		isGoVet:          out.IsGoVet,
		isFari:           out.IsFari,
		hasRace:          out.HasRace,
		hasBuild:         out.HasBuild,
		hasCheck:         out.HasCheck,
		hasRunFlag:       out.HasRunFlag,
		hasSkipFlag:      out.HasSkipFlag,
		nonExecutingTest: out.NonExecutingTest,
		malformedFlags:   out.MalformedFlags,
	}
}

func goTestPkgMatches(parsed parsedArgv, reqPkg string) bool {
	return criticf5.GoTestPkgMatches(parsed.pkgTokens, fitCriticUTF8(strings.ToLower(strings.TrimSpace(reqPkg)), 256))
}

func receiptMatchesAllPkgs(r ReceiptSummary, parsed parsedArgv, requiredPkgs []string) bool {
	n := min(len(requiredPkgs), 16)
	reqs := make([]string, n)
	for i := 0; i < n; i++ {
		reqs[i] = fitCriticUTF8(requiredPkgs[i], 256)
	}
	return criticf5.ReceiptMatchesAllPkgs(
		parsed.isGoTest || parsed.isGoBuild || parsed.isGoVet,
		parsed.pkgTokens,
		fitCriticUTF8(strings.ToLower(strings.TrimSpace(r.Scope)), 256),
		reqs,
	)
}

func goTestExecutesAllTargets(parsed parsedArgv, targets ...string) bool {
	if len(targets) == 0 {
		return goTestFilterAllowsTarget(parsed, "")
	}
	for _, target := range targets {
		if !goTestFilterAllowsTarget(parsed, target) {
			return false
		}
	}
	return true
}

func goTestFilterAllowsTarget(parsed parsedArgv, targetTest string) bool {
	if parsed.malformedFlags || parsed.nonExecutingTest {
		return false
	}
	if targetTest == "" {
		if parsed.hasSkipFlag && parsed.skipPattern != "" {
			return false
		}
		if parsed.hasRunFlag && parsed.runPattern != "" && parsed.runPattern != "." && parsed.runPattern != ".*" {
			return false
		}
		return true
	}

	if parsed.hasSkipFlag && parsed.skipPattern != "" {
		skipTop, _, _ := strings.Cut(parsed.skipPattern, "/")
		re, err := regexp.Compile(skipTop)
		if err != nil {
			return false
		}
		if re.MatchString(targetTest) {
			return false
		}
	}

	if parsed.hasRunFlag && parsed.runPattern != "" {
		topPat, subPat, hasSub := strings.Cut(parsed.runPattern, "/")
		if hasSub && subPat != "" && subPat != "." && subPat != ".*" {
			// Running only a subtest filter does not establish that the full targetTest passed.
			return false
		}
		re, err := regexp.Compile(topPat)
		if err != nil {
			return false
		}
		return re.MatchString(targetTest)
	}

	return true
}

func hasDigestVerifiedRefMatching(refs []EvidenceRef, kindHints []string, keywords []string, requireRace bool) bool {
	hn := min(len(kindHints), 8)
	hints := make([]string, hn)
	for i := 0; i < hn; i++ {
		hints[i] = fitCriticUTF8(kindHints[i], 64)
	}
	return criticf5.HasDigestVerifiedRefMatching(normalizeRefsForF5(refs), hints, fitKeywordsForF5(keywords), requireRace)
}

func hasRefKeywordMatch(refs []EvidenceRef, keywords []string) bool {
	return criticf5.HasRefKeywordMatch(normalizeRefsForF5(refs), fitKeywordsForF5(keywords))
}

func hasHeadingMatch(headingsLower []string, keywords []string, categoryAliases []string) bool {
	hn := min(len(headingsLower), MaxHeadings)
	hs := make([]string, hn)
	for i := 0; i < hn; i++ {
		hs[i] = fitCriticUTF8(headingsLower[i], 1024)
	}
	an := min(len(categoryAliases), 8)
	as := make([]string, an)
	for i := 0; i < an; i++ {
		as[i] = fitCriticUTF8(categoryAliases[i], 64)
	}
	return criticf5.HasHeadingMatch(hs, fitKeywordsForF5(keywords), as)
}

func hasTextOverlap(textLower string, keywords []string, minHits int) bool {
	return criticf5.HasTextOverlap(fitCriticUTF8(textLower, MaxBodyBytes), fitKeywordsForF5(keywords), int64(minHits))
}

func keywordHits(haystack string, keywords []string) int {
	return int(criticf5.KeywordHits(fitCriticUTF8(haystack, MaxBodyBytes), fitKeywordsForF5(keywords)))
}

func buildRecommendations(
	missing []MissingClause,
	corpus evidenceCorpus,
	permitted map[CheckKind]bool,
	ownedPaths []string,
) []CheckRecommendation {
	var recs []CheckRecommendation
	seen := make(map[CheckKind]bool)

	addRec := func(ck CheckKind, clauseID, reason string, priority int) {
		if ck == "" || seen[ck] {
			return
		}
		// Double-check both caller-scoped permitted set and Fari check_permitted allowlist.
		if !permitted[ck] || !IsCheckPermitted(ck) {
			return
		}
		seen[ck] = true
		recs = append(recs, CheckRecommendation{
			Kind:        ck,
			ClauseID:    clauseID,
			Reason:      reason,
			CommandHint: advisoryCommandHint(ck, ownedPaths),
			Priority:    priority,
			Permitted:   true,
		})
	}

	// Sort missing clauses by severity desc, then index asc for deterministic priority ordering.
	ordered := slices.Clone(missing)
	slices.SortFunc(ordered, func(a, b MissingClause) int {
		if a.SeverityBPS != b.SeverityBPS {
			if a.SeverityBPS > b.SeverityBPS {
				return -1
			}
			return 1
		}
		if a.ClauseIndex != b.ClauseIndex {
			if a.ClauseIndex < b.ClauseIndex {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ClauseID, b.ClauseID)
	})

	for i, mc := range ordered {
		addRec(mc.RecommendedCheck, mc.ClauseID, string(mc.GapReason), i+1)
	}

	// Surface receipt-level hygiene recommendations even if not tied to a single clause.
	if corpus.failedReceipts > 0 {
		addRec(CheckRunTests, "", string(GapFailedReceipt), len(recs)+1)
	}
	if corpus.unverifiedReceipts > 0 {
		addRec(CheckVerifyReceiptSignature, "", string(GapUnverifiedReceiptSignature), len(recs)+1)
	}
	if corpus.invalidDigestRefs > 0 {
		addRec(CheckVerifySchemaDigest, "", string(GapMissingDigest), len(recs)+1)
	}

	return recs
}

func advisoryCommandHint(ck CheckKind, ownedPaths []string) string {
	firstOwned := ""
	if len(ownedPaths) > 0 {
		firstOwned = fitCriticUTF8(strings.TrimSpace(ownedPaths[0]), 256)
	}
	return criticf5.AdvisoryCommandHint(fitCriticUTF8(string(ck), 64), firstOwned)
}

// ChecklistReader adapts the deterministic checklist baseline to the panel Reader interface.
type ChecklistReader struct {
	id string
}

// NewChecklistReader returns the deterministic checklist baseline reader.
func NewChecklistReader() ChecklistReader {
	return ChecklistReader{id: "checklist_baseline"}
}

func (r ChecklistReader) ID() string       { return r.id }
func (r ChecklistReader) Kind() ReaderKind { return ReaderKindChecklist }

func (r ChecklistReader) Evaluate(ctx context.Context, snap ParsedSnapshot) (ReaderVote, error) {
	if err := ctx.Err(); err != nil {
		return ReaderVote{}, err
	}
	ch := snap.Checklist
	checks := make([]CheckKind, 0, len(ch.RecommendedChecks))
	for _, rec := range ch.RecommendedChecks {
		checks = append(checks, rec.Kind)
	}
	conf := confidenceFromRisk(ch.RiskBPS, snap.CheckThreshold)
	return ReaderVote{
		ReaderID:          r.id,
		Kind:              ReaderKindChecklist,
		Verdict:           ch.Verdict,
		Basis:             ch.Basis,
		MissingClauses:    slices.Clone(ch.MissingClauses),
		RecommendedChecks: checks,
		RiskBPS:           ch.RiskBPS,
		ConfidenceBPS:     conf,
	}, nil
}

func confidenceFromRisk(riskBPS, thresholdBPS uint64) uint64 {
	return criticf5.ConfidenceFromRisk(riskBPS, thresholdBPS)
}
