package critic

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"strings"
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
	for _, r := range c.receipts {
		if r.ExitCode == 0 {
			c.passingReceipts++
		} else {
			c.failedReceipts++
		}
		if !r.SignatureVerified {
			c.unverifiedReceipts++
		}
		if isLowerHex64(r.TreeSHA256) || isLowerHex64(r.StdoutSHA256) {
			c.hasAnyValidDigest = true
		}
	}
	for _, ref := range c.refs {
		kindOK := strings.TrimSpace(ref.Kind) != ""
		idOK := strings.TrimSpace(ref.RefID) != ""
		digestValid := ref.Digest == "" || isLowerHex64(ref.Digest)
		if !digestValid {
			c.invalidDigestRefs++
		}
		if kindOK && idOK && digestValid {
			c.validRefs++
			if isLowerHex64(ref.Digest) {
				c.hasAnyValidDigest = true
			}
		}
	}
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

	// Deterministic, monotonic checklist risk in [0, 10000].
	n := float64(len(clauses))
	risk := (float64(missingCount)/n)*8000.0 + (float64(weakCount)/n)*4000.0
	if missingCount > 0 && corpus.passingReceipts == 0 && corpus.validRefs == 0 {
		risk += 1200.0
	}
	if corpus.failedReceipts > 0 {
		risk += 2500.0
	}
	if len(corpus.receipts) > 0 && corpus.unverifiedReceipts == len(corpus.receipts) && supportedCount < len(clauses) {
		risk += 1000.0
	}
	if corpus.invalidDigestRefs > 0 {
		risk += 600.0
	}
	for _, mc := range missing {
		if isActionableVerificationGap(mc) && float64(mc.SeverityBPS) > risk {
			risk = float64(mc.SeverityBPS)
		}
	}
	if risk > 9600.0 {
		risk = 9600.0
	}
	riskBPS := uint64(risk + 0.5)

	// Coverage BPS gives full credit to supported clauses and half credit to weak clauses.
	cov := ((float64(supportedCount) + 0.5*float64(weakCount)) / n) * 10000.0
	if cov > 10000.0 {
		cov = 10000.0
	}
	coverageBPS := uint64(cov + 0.5)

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
	if mc.Status == ClauseMissing {
		return true
	}
	switch mc.Category {
	case ClauseCategoryTest, ClauseCategoryFari, ClauseCategoryHygiene, ClauseCategoryBuild:
		return true
	}
	return mc.GapReason == GapMissingDigest || mc.GapReason == GapUnverifiedReceiptSignature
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

	failCheck := CheckRunTests
	if cl.RequiresRace {
		failCheck = CheckRunRaceTests
	}
	if hasFailed {
		return makeMissing(cl, ClauseMissing, GapFailedReceipt, failCheck, 9500), ClauseMissing
	}
	if hasFullVerified {
		return MissingClause{}, ClauseSupported
	}
	if hasUnverifiedFullMatch {
		sev := uint64(5200)
		if cl.RequiresRace {
			sev = 5400
		}
		return makeMissing(cl, ClauseWeakEvidence, GapUnverifiedReceiptSignature, CheckVerifyReceiptSignature, sev), ClauseWeakEvidence
	}
	if hasPassingMissingRace {
		return makeMissing(cl, ClauseWeakEvidence, GapMissingRaceFlag, CheckRunRaceTests, 6200), ClauseWeakEvidence
	}
	if hasFilteredPassing {
		return makeMissing(cl, ClauseMissing, GapMissingTestReceipt, failCheck, 8200), ClauseMissing
	}

	if !hasAnyRelevant {
		if hasDigestVerifiedRefMatching(corpus.refs, []string{"test", "receipt", "verification", "build_receipt"}, cl.Keywords, cl.RequiresRace) {
			return MissingClause{}, ClauseSupported
		}
	}

	if hasHeadingMatch(corpus.headingsLower, cl.Keywords, []string{"test", "verification", "race"}) ||
		hasTextOverlap(corpus.summaryLower, cl.Keywords, 2) {
		ck := CheckAttachBuildReceipt
		if cl.RequiresRace {
			ck = CheckRunRaceTests
		}
		return makeMissing(cl, ClauseWeakEvidence, GapMissingTestReceipt, ck, 5800), ClauseWeakEvidence
	}

	return makeMissing(cl, ClauseMissing, GapMissingTestReceipt, failCheck, 8800), ClauseMissing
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

	if hasFailed {
		return makeMissing(cl, ClauseMissing, GapFailedReceipt, CheckVerifyFariCodegen, 9200), ClauseMissing
	}
	if hasFullVerified {
		return MissingClause{}, ClauseSupported
	}
	if hasUnverifiedFullMatch {
		return makeMissing(cl, ClauseWeakEvidence, GapUnverifiedReceiptSignature, CheckVerifyReceiptSignature, 5400), ClauseWeakEvidence
	}
	if hasPartialPassing {
		return makeMissing(cl, ClauseWeakEvidence, GapMissingFariCheck, CheckVerifyFariCodegen, 5800), ClauseWeakEvidence
	}

	if !hasAnyRelevant {
		if hasDigestVerifiedRefMatching(corpus.refs, []string{"fari", "fari_codegen", "receipt", "build_receipt"}, cl.Keywords, false) {
			return MissingClause{}, ClauseSupported
		}
	}

	if hasHeadingMatch(corpus.headingsLower, cl.Keywords, []string{"fari", "farigen", "policy"}) {
		return makeMissing(cl, ClauseWeakEvidence, GapMissingFariCheck, CheckVerifyFariCodegen, 5600), ClauseWeakEvidence
	}

	return makeMissing(cl, ClauseMissing, GapMissingFariCheck, CheckVerifyFariCodegen, 8600), ClauseMissing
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

		if hasFailed {
			return makeMissing(cl, ClauseMissing, GapFailedReceipt, CheckHygieneLeaks, 9500), ClauseMissing
		}
		if hasFullVerified {
			return MissingClause{}, ClauseSupported
		}
		if hasUnverifiedMatching {
			return makeMissing(cl, ClauseWeakEvidence, GapUnverifiedReceiptSignature, CheckVerifyReceiptSignature, 5400), ClauseWeakEvidence
		}
		if hasFilteredHygiene {
			return makeMissing(cl, ClauseMissing, GapMissingHygieneCheck, CheckHygieneLeaks, 8500), ClauseMissing
		}
		if !hasAnyRelevant {
			if hasDigestVerifiedRefMatching(corpus.refs, []string{"hygiene", "leak_test", "audit", "receipt", "test_receipt"}, cl.Keywords, false) {
				return MissingClause{}, ClauseSupported
			}
		}
		if hasHeadingMatch(corpus.headingsLower, cl.Keywords, []string{"hygiene", "leak", "security", "audit"}) {
			return makeMissing(cl, ClauseWeakEvidence, GapMissingHygieneCheck, CheckHygieneLeaks, 5600), ClauseWeakEvidence
		}
		return makeMissing(cl, ClauseMissing, GapMissingHygieneCheck, CheckHygieneLeaks, 8500), ClauseMissing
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
	if hasFailed {
		return makeMissing(cl, ClauseMissing, GapFailedReceipt, CheckVerifyBuild, 9200), ClauseMissing
	}
	if hasFullVerified {
		return MissingClause{}, ClauseSupported
	}
	if hasUnverifiedMatching {
		return makeMissing(cl, ClauseWeakEvidence, GapUnverifiedReceiptSignature, CheckVerifyReceiptSignature, 5200), ClauseWeakEvidence
	}
	if !hasAnyRelevant {
		if hasDigestVerifiedRefMatching(corpus.refs, []string{"build", "build_receipt", "receipt", "verification"}, cl.Keywords, false) {
			return MissingClause{}, ClauseSupported
		}
	}
	return makeMissing(cl, ClauseMissing, GapMissingBuildReceipt, CheckVerifyBuild, 8200), ClauseMissing
}

func assessGeneralOrArtifactClause(cl AcceptanceClause, corpus evidenceCorpus) (MissingClause, ClauseStatus) {
	if cl.RequiresDigest && !corpus.hasAnyValidDigest {
		return makeMissing(cl, ClauseWeakEvidence, GapMissingDigest, CheckVerifySchemaDigest, 6000), ClauseWeakEvidence
	}

	headingMatched := hasHeadingMatch(corpus.headingsLower, cl.Keywords, nil)
	refMatched := hasRefKeywordMatch(corpus.refs, cl.Keywords)
	textMatched := hasTextOverlap(corpus.summaryLower, cl.Keywords, 2) || hasTextOverlap(corpus.bodyLower, cl.Keywords, 2)
	hasVerifiedSupport := corpus.validRefs > 0 || (corpus.passingReceipts > 0 && corpus.unverifiedReceipts < len(corpus.receipts))

	if refMatched && (headingMatched || textMatched || hasVerifiedSupport) {
		return MissingClause{}, ClauseSupported
	}
	if headingMatched && hasVerifiedSupport {
		return MissingClause{}, ClauseSupported
	}
	if headingMatched && !hasVerifiedSupport {
		return makeMissing(cl, ClauseWeakEvidence, GapMissingEvidenceRef, CheckCiteEvidenceRef, 5000), ClauseWeakEvidence
	}
	if textMatched {
		if cl.Category == ClauseCategoryArtifact {
			return makeMissing(cl, ClauseWeakEvidence, GapMissingArtifactHeading, CheckAddReportSection, 4800), ClauseWeakEvidence
		}
		if hasVerifiedSupport {
			// Behavioral clause addressed in body/summary alongside verified receipts/refs,
			// but missing an explicit section heading for witness traceability.
			return makeMissing(cl, ClauseWeakEvidence, GapMissingArtifactHeading, CheckAddReportSection, 4200), ClauseWeakEvidence
		}
		return makeMissing(cl, ClauseWeakEvidence, GapMissingEvidenceRef, CheckCiteEvidenceRef, 5400), ClauseWeakEvidence
	}

	if cl.Category == ClauseCategoryArtifact {
		return makeMissing(cl, ClauseMissing, GapMissingArtifactHeading, CheckAddReportSection, 7200), ClauseMissing
	}
	return makeMissing(cl, ClauseMissing, GapUnmatchedClause, CheckCiteEvidenceRef, 7600), ClauseMissing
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

var goValueFlags = map[string]bool{
	"timeout": true, "parallel": true, "cpu": true,
	"bench": true, "benchtime": true, "fuzz": true, "fuzztime": true,
	"coverprofile": true, "covermode": true, "coverpkg": true,
	"tags": true, "o": true, "p": true, "ldflags": true, "gcflags": true,
	"mod": true, "exec": true, "outputdir": true, "vet": true,
	"shuffle": true, "cpuprofile": true, "memprofile": true,
	"blockprofile": true, "mutexprofile": true, "trace": true,
	"benchmem": false,
}

func parseCommandArgv(argv []string) parsedArgv {
	var p parsedArgv
	lower := make([]string, len(argv))
	for i, a := range argv {
		lower[i] = strings.ToLower(strings.TrimSpace(a))
		tok := lower[i]
		if tok == "farigen" || tok == "faric" || strings.HasSuffix(tok, "/farigen") || strings.HasSuffix(tok, "/faric") {
			p.isFari = true
		}
		if tok == "-build" || tok == "--build" {
			p.hasBuild = true
		}
		if tok == "-check" || tok == "--check" {
			p.hasCheck = true
		}
	}

	argsStart := -1
	for i := 0; i+1 < len(lower); i++ {
		if lower[i] == "go" || strings.HasSuffix(lower[i], "/go") {
			switch lower[i+1] {
			case "test":
				p.isGoTest = true
				argsStart = i + 2
			case "build":
				p.isGoBuild = true
				argsStart = i + 2
			case "vet":
				p.isGoVet = true
				argsStart = i + 2
			}
			if argsStart >= 0 {
				break
			}
		}
	}
	if argsStart < 0 {
		return p
	}

	for j := argsStart; j < len(argv); j++ {
		rawTok := strings.TrimSpace(argv[j])
		lowTok := lower[j]
		if rawTok == "" {
			continue
		}
		if lowTok == "-args" || lowTok == "--" {
			break
		}
		if !strings.HasPrefix(rawTok, "-") {
			p.pkgTokens = append(p.pkgTokens, lowTok)
			continue
		}

		// Strip leading '-' or '--'.
		trimmed := strings.TrimPrefix(lowTok, "--")
		if trimmed == lowTok {
			trimmed = strings.TrimPrefix(lowTok, "-")
		}
		rawTrimmed := strings.TrimPrefix(rawTok, "--")
		if rawTrimmed == rawTok {
			rawTrimmed = strings.TrimPrefix(rawTok, "-")
		}

		name, val, hasEq := strings.Cut(trimmed, "=")
		rawName, rawVal, _ := strings.Cut(rawTrimmed, "=")

		switch {
		case rawName == "c":
			// Lowercase -c compiles test binary without executing tests.
			if !hasEq || val == "true" || val == "1" {
				p.nonExecutingTest = true
			}
		case rawName == "C":
			// Uppercase -C <dir> changes directory before running.
			if !hasEq && j+1 < len(argv) {
				j++
			}
		case name == "n" || name == "i":
			// -n (print commands) and -i (install only) do not run tests.
			if !hasEq || val == "true" || val == "1" {
				p.nonExecutingTest = true
			}
		case name == "count":
			var countStr string
			if hasEq {
				countStr = strings.TrimSpace(val)
			} else if j+1 < len(argv) {
				j++
				countStr = strings.TrimSpace(argv[j])
			} else {
				p.malformedFlags = true
				break
			}
			n, err := strconv.Atoi(countStr)
			if err != nil || n <= 0 {
				p.nonExecutingTest = true
			}
		case name == "list":
			var listPat string
			if hasEq {
				listPat = strings.TrimSpace(rawVal)
			} else if j+1 < len(argv) {
				j++
				listPat = strings.TrimSpace(argv[j])
			} else {
				p.malformedFlags = true
				break
			}
			if listPat != "" {
				p.nonExecutingTest = true
			}
		case name == "race":
			if !hasEq || val == "true" || val == "1" {
				p.hasRace = true
			} else if val == "false" || val == "0" {
				p.hasRace = false
			}
		case name == "run":
			p.hasRunFlag = true
			if hasEq {
				p.runPattern = rawVal
			} else if j+1 < len(argv) {
				j++
				p.runPattern = strings.TrimSpace(argv[j])
			} else {
				p.malformedFlags = true
			}
		case name == "skip":
			p.hasSkipFlag = true
			if hasEq {
				p.skipPattern = rawVal
			} else if j+1 < len(argv) {
				j++
				p.skipPattern = strings.TrimSpace(argv[j])
			} else {
				p.malformedFlags = true
			}
		default:
			if !hasEq && goValueFlags[name] && j+1 < len(argv) {
				j++
			}
		}
	}
	return p
}

func goTestPkgMatches(parsed parsedArgv, reqPkg string) bool {
	req := strings.ToLower(strings.TrimSpace(reqPkg))
	reqTrim := strings.TrimPrefix(req, "./")
	for _, p := range parsed.pkgTokens {
		if p == "./..." || p == "..." {
			return true
		}
		if strings.HasSuffix(p, "/...") {
			prefix := strings.TrimSuffix(p, "...")
			prefixTrim := strings.TrimPrefix(prefix, "./")
			if strings.HasPrefix(req, prefix) || strings.HasPrefix(reqTrim, prefixTrim) {
				return true
			}
		}
		if p == req || p == reqTrim || strings.HasSuffix(p, "/"+reqTrim) {
			return true
		}
	}
	return false
}

func receiptMatchesAllPkgs(r ReceiptSummary, parsed parsedArgv, requiredPkgs []string) bool {
	if len(requiredPkgs) == 0 {
		return true
	}
	if parsed.isGoTest || parsed.isGoBuild || parsed.isGoVet {
		if len(parsed.pkgTokens) > 0 {
			for _, pkg := range requiredPkgs {
				if !goTestPkgMatches(parsed, pkg) {
					return false
				}
			}
			return true
		}
	}
	// Fallback when no explicit package args appeared in CommandArgv (e.g. go test with Scope).
	scope := strings.ToLower(strings.TrimSpace(r.Scope))
	if scope == "./..." {
		return true
	}
	for _, pkg := range requiredPkgs {
		pkgTrim := strings.TrimPrefix(pkg, "./")
		if scope != pkg && scope != pkgTrim {
			return false
		}
	}
	return true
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
	for _, ref := range refs {
		if !isLowerHex64(ref.Digest) {
			continue
		}
		kindLower := strings.ToLower(ref.Kind)
		kindOK := false
		for _, h := range kindHints {
			if strings.Contains(kindLower, h) {
				kindOK = true
				break
			}
		}
		if !kindOK {
			continue
		}
		combined := strings.ToLower(ref.Kind + " " + ref.RefID + " " + ref.Slot + " " + ref.Note)
		if requireRace && !strings.Contains(combined, "race") {
			continue
		}
		if len(keywords) == 0 || keywordHits(combined, keywords) >= 1 {
			return true
		}
	}
	return false
}

func hasRefKeywordMatch(refs []EvidenceRef, keywords []string) bool {
	for _, ref := range refs {
		if strings.TrimSpace(ref.Kind) == "" || strings.TrimSpace(ref.RefID) == "" {
			continue
		}
		if ref.Digest != "" && !isLowerHex64(ref.Digest) {
			continue
		}
		combined := strings.ToLower(ref.Kind + " " + ref.RefID + " " + ref.Slot + " " + ref.Note)
		if keywordHits(combined, keywords) >= 1 {
			return true
		}
	}
	return false
}

func hasHeadingMatch(headingsLower []string, keywords []string, categoryAliases []string) bool {
	for _, h := range headingsLower {
		if keywordHits(h, keywords) >= 1 {
			return true
		}
		for _, alias := range categoryAliases {
			if strings.Contains(h, alias) {
				return true
			}
		}
	}
	return false
}

func hasTextOverlap(textLower string, keywords []string, minHits int) bool {
	if textLower == "" || len(keywords) == 0 {
		return false
	}
	needed := minHits
	if len(keywords) < needed {
		needed = len(keywords)
	}
	return keywordHits(textLower, keywords) >= needed
}

func keywordHits(haystack string, keywords []string) int {
	hits := 0
	for _, kw := range keywords {
		if len(kw) >= 3 && strings.Contains(haystack, kw) {
			hits++
		}
	}
	return hits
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
	pkg := "./..."
	if len(ownedPaths) > 0 && strings.TrimSpace(ownedPaths[0]) != "" {
		p := strings.TrimPrefix(strings.TrimSpace(ownedPaths[0]), "./")
		pkg = "./" + p
	}
	switch ck {
	case CheckRunTests:
		return "go test -count=1 " + pkg
	case CheckRunRaceTests:
		return "go test -race -count=1 " + pkg
	case CheckVerifyFariCodegen:
		return "go run ./internal/faribuild/cmd/farigen -build -check -v"
	case CheckHygieneLeaks:
		return "go test -count=1 ./internal/schema -run TestNoInternalLeaks"
	case CheckAttachBuildReceipt:
		return "nex_verify_run (attach signed BuildBroker receipt)"
	case CheckVerifyReceiptSignature:
		return "verify Ed25519 BuildBroker ExecutionReceipt signature"
	case CheckCiteEvidenceRef:
		return "attach SHA-256 EvidenceRef matching acceptance clause"
	case CheckAddReportSection:
		return "add markdown section heading covering missing clause"
	case CheckVerifySchemaDigest:
		return "verify 64-char lowercase SHA-256 digest on evidence refs"
	case CheckVerifyBuild:
		return "go build " + pkg
	default:
		return ""
	}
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
	var dist uint64
	if riskBPS >= thresholdBPS {
		dist = riskBPS - thresholdBPS
	} else {
		dist = thresholdBPS - riskBPS
	}
	// Scale distance from boundary into [5000, 10000].
	c := 5000 + dist
	if c > 10000 {
		c = 10000
	}
	return c
}
