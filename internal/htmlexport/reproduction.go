package htmlexport

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// Speculum lifecycle verdict constants (all 8 canonical states).
const (
	VerdictReproduced     = "reproduced"
	VerdictSignedMismatch = "signed_mismatch"
	VerdictUnverifiable   = "unverifiable"
	VerdictUnavailable    = "unavailable"
	VerdictInconclusive   = "inconclusive"
	VerdictStale          = "stale"
	VerdictExpired        = "expired"
	VerdictRevoked        = "revoked"
)

// Historical comparison transition constants.
const (
	TransitionNew       = "new"
	TransitionUnchanged = "unchanged"
	TransitionImproved  = "improved"
	TransitionRegressed = "regressed"
)

// Independence status values surfaced as anti-Sybil badges.
const (
	IndependenceIndependent      = "independent"
	IndependenceSameOperator     = "same_operator"
	IndependenceSameHost         = "same_host"
	IndependenceInsufficient     = "insufficient"
	IndependenceDistinctKeysOnly = "distinct_keys_only"
	IndependenceSingleBuilder    = "single_builder"
)

// Known Speculum and ecosystem wire schemas recognized by Legatus.
const (
	SchemaSpeculumComparison = "speculum/comparison-report/v1"
	SchemaSpeculumQuorum     = "speculum/quorum-report/v1"
	SchemaSpeculumCapsule    = "speculum/capsule/v1"
	SchemaSpeculumRedactions = "speculum/redactions/v1"
	SchemaSpeculumMethodPol  = "speculum/method-policy/v1"
	SchemaSpeculumQuorumPol  = "speculum/quorum-policy/v1"
	SchemaSpeculumAttestEnv  = "speculum/attestation-envelope/v1"
	SchemaSpeculumExecResult = "speculum/execution-result/v1"
	SchemaNectereReceipt     = "nectere/reproduction-receipt/v1"
	SchemaTestisQuorumResult = "testis/quorum-result/v1"
)

// AllReproductionVerdicts lists the 8 canonical Speculum lifecycle states in display order.
var AllReproductionVerdicts = []string{
	VerdictReproduced,
	VerdictSignedMismatch,
	VerdictUnverifiable,
	VerdictUnavailable,
	VerdictInconclusive,
	VerdictStale,
	VerdictExpired,
	VerdictRevoked,
}

// IsValidReproductionVerdict reports whether v is one of the 8 canonical Speculum verdicts.
func IsValidReproductionVerdict(v string) bool {
	return IsValidVerdict(fitF5UTF8(v, 64))
}

func normalizeVerdict(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if IsValidReproductionVerdict(v) {
		return v
	}
	return ""
}

// verdictHealthRank assigns a total health order across the 8 lifecycle states so
// historical transitions classify improvements and regressions deterministically.
func verdictHealthRank(v string) int {
	return int(VerdictHealthRank(fitF5UTF8(v, 64)))
}

func verdictLabel(v string) string {
	return VerdictLabel(fitF5UTF8(v, 64))
}

func verdictSymbol(v string) string {
	return VerdictSymbol(fitF5UTF8(v, 64))
}

// verdictCSSClass returns a strictly whitelisted CSS class token for v.
func verdictCSSClass(v string) string {
	return VerdictCssClass(fitF5UTF8(v, 64))
}

// VerdictLabel returns the uppercase display label for the record's verdict.
func (r ReproductionRecord) VerdictLabel() string { return verdictLabel(r.Verdict) }

// VerdictSymbol returns the non-color visual indicator for the record's verdict.
func (r ReproductionRecord) VerdictSymbol() string { return verdictSymbol(r.Verdict) }

// VerdictClass returns a strictly whitelisted CSS class token for the verdict.
func (r ReproductionRecord) VerdictClass() string { return verdictCSSClass(r.Verdict) }

// DisplayTarget returns the primary artifact or target identifier for display.
func (r ReproductionRecord) DisplayTarget() string {
	if strings.TrimSpace(r.ArtifactName) != "" {
		return r.ArtifactName
	}
	if strings.TrimSpace(r.CapsuleID) != "" {
		return r.CapsuleID
	}
	if strings.TrimSpace(r.SourceRevision) != "" {
		return r.SourceRevision
	}
	return r.Project
}

// ShortArtifactSHA returns a 12-hex prefix of ArtifactSHA256.
func (r ReproductionRecord) ShortArtifactSHA() string { return shortHex(r.ArtifactSHA256, 12) }

// ShortSecondarySHA returns a 12-hex prefix of SecondarySHA256.
func (r ReproductionRecord) ShortSecondarySHA() string { return shortHex(r.SecondarySHA256, 12) }

// ShortCapsuleSHA returns a 12-hex prefix of CapsuleSHA256.
func (r ReproductionRecord) ShortCapsuleSHA() string { return shortHex(r.CapsuleSHA256, 12) }

// ShortMethodPolicySHA returns a 12-hex prefix of MethodPolicySHA256.
func (r ReproductionRecord) ShortMethodPolicySHA() string { return shortHex(r.MethodPolicySHA256, 12) }

// ShortRecipeDigest returns a 12-hex prefix of RecipeDigest.
func (r ReproductionRecord) ShortRecipeDigest() string { return shortHex(r.RecipeDigest, 12) }

// ShortTreeSHA returns a 12-hex prefix of TreeSHA256.
func (r ReproductionRecord) ShortTreeSHA() string { return shortHex(r.TreeSHA256, 12) }

// ShortSealSignerID returns a 12-hex prefix of SealSignerID.
func (r ReproductionRecord) ShortSealSignerID() string { return shortHex(r.SealSignerID, 12) }

// ShortParentCapsuleSHA returns a 12-hex prefix of ParentCapsuleSHA256.
func (r ReproductionRecord) ShortParentCapsuleSHA() string {
	return shortHex(r.ParentCapsuleSHA256, 12)
}

// EffectiveTime returns TimestampUTC when available, otherwise IngestedAt.
func (r ReproductionRecord) EffectiveTime() string {
	if strings.TrimSpace(r.TimestampUTC) != "" {
		return r.TimestampUTC
	}
	return r.IngestedAt
}

// HasQuorum reports whether this record carries k-of-n quorum metadata.
func (r ReproductionRecord) HasQuorum() bool {
	return HasQuorum(int64(r.QuorumK), int64(r.QuorumN))
}

// QuorumSatisfied reports whether this record satisfied a k-of-n quorum policy.
func (r ReproductionRecord) QuorumSatisfied() bool {
	return QuorumSatisfied(int64(r.QuorumK), int64(r.AgreeingCount), fitF5UTF8(r.Verdict, 64))
}

// QuorumBadge returns a concise k/n quorum badge string.
func (r ReproductionRecord) QuorumBadge() string {
	if !r.HasQuorum() {
		return ""
	}
	if r.AgreeingCount > 0 {
		return fmt.Sprintf("Quorum %d/%d (%d agreeing)", r.QuorumK, r.QuorumN, r.AgreeingCount)
	}
	if r.ValidCount > 0 {
		return fmt.Sprintf("Quorum %d/%d (%d valid)", r.QuorumK, r.QuorumN, r.ValidCount)
	}
	return fmt.Sprintf("Quorum %d/%d", r.QuorumK, r.QuorumN)
}

// QuorumClass returns a whitelisted badge CSS class for quorum display.
func (r ReproductionRecord) QuorumClass() string {
	return QuorumClass(int64(r.QuorumK), int64(r.AgreeingCount), fitF5UTF8(r.Verdict, 64))
}

// IndependenceBadge returns a concise anti-Sybil independence badge label.
func (r ReproductionRecord) IndependenceBadge() string {
	switch r.IndependenceStatus {
	case IndependenceIndependent:
		if r.DistinctOperators > 0 && r.DistinctHosts > 0 {
			return fmt.Sprintf("Independent (%d ops · %d hosts)", r.DistinctOperators, r.DistinctHosts)
		}
		return "Independent"
	case IndependenceSameOperator:
		if r.DistinctOperators > 0 {
			return fmt.Sprintf("Anti-Sybil: Same Operator (%d op)", r.DistinctOperators)
		}
		return "Anti-Sybil: Same Operator"
	case IndependenceSameHost:
		if r.DistinctHosts > 0 {
			return fmt.Sprintf("Anti-Sybil: Same Host (%d host)", r.DistinctHosts)
		}
		return "Anti-Sybil: Same Host"
	case IndependenceInsufficient:
		if r.DistinctOperators > 0 || r.DistinctHosts > 0 {
			return fmt.Sprintf("Insufficient Independence (%d op · %d host)", r.DistinctOperators, r.DistinctHosts)
		}
		return "Insufficient Independence"
	case IndependenceDistinctKeysOnly:
		if r.DistinctSigners > 0 {
			return fmt.Sprintf("Distinct Keys Only (%d signers)", r.DistinctSigners)
		}
		return "Distinct Keys Only"
	case IndependenceSingleBuilder:
		return "Single Builder"
	default:
		return ""
	}
}

// IndependenceClass returns a whitelisted CSS class for the independence badge.
func (r ReproductionRecord) IndependenceClass() string {
	return IndependenceClass(fitF5UTF8(r.IndependenceStatus, 64))
}

// DisclosureBadge returns a human-readable selective disclosure state badge.
func (r ReproductionRecord) DisclosureBadge() string {
	mode := strings.ToLower(strings.TrimSpace(r.DisclosureMode))
	if mode == "" {
		return ""
	}
	switch mode {
	case "full":
		return "Disclosure: Full"
	case "redacted":
		if r.RedactedCount > 0 {
			return fmt.Sprintf("Disclosure: Redacted (%d redacted)", r.RedactedCount)
		}
		return "Disclosure: Redacted"
	case "encrypted":
		switch {
		case r.EncryptedCount > 0 && r.RedactedCount > 0:
			return fmt.Sprintf("Disclosure: Encrypted (%d .farix · %d redacted)", r.EncryptedCount, r.RedactedCount)
		case r.EncryptedCount > 0:
			return fmt.Sprintf("Disclosure: Encrypted (%d .farix)", r.EncryptedCount)
		default:
			return "Disclosure: Encrypted"
		}
	default:
		return "Disclosure: " + mode
	}
}

// DisclosureClass returns a whitelisted CSS class for the selective disclosure badge.
func (r ReproductionRecord) DisclosureClass() string {
	return DisclosureClass(fitF5UTF8(strings.ToLower(strings.TrimSpace(r.DisclosureMode)), 64))
}

// SealBadge returns a concise badge describing .faris capsule seal verification.
func (r ReproductionRecord) SealBadge() string {
	return SealBadge(r.SealVerified, r.CapsuleID != "")
}

// SealClass returns a whitelisted CSS class for the seal badge.
func (r ReproductionRecord) SealClass() string {
	return SealClass(r.SealVerified)
}

// TransitionLabel returns the uppercase display label for a historical transition.
func (h HistoricalComparison) TransitionLabel() string {
	return TransitionLabel(fitF5UTF8(h.Transition, 64))
}

// TransitionClass returns a whitelisted CSS class for the transition badge.
func (h HistoricalComparison) TransitionClass() string {
	return TransitionClass(fitF5UTF8(h.Transition, 64))
}

// LatestVerdictLabel returns the display label of LatestVerdict.
func (h HistoricalComparison) LatestVerdictLabel() string { return verdictLabel(h.LatestVerdict) }

// LatestVerdictSymbol returns the symbol of LatestVerdict.
func (h HistoricalComparison) LatestVerdictSymbol() string { return verdictSymbol(h.LatestVerdict) }

// LatestVerdictClass returns a whitelisted CSS class for LatestVerdict.
func (h HistoricalComparison) LatestVerdictClass() string { return verdictCSSClass(h.LatestVerdict) }

// PreviousVerdictLabel returns the display label of PreviousVerdict.
func (h HistoricalComparison) PreviousVerdictLabel() string { return verdictLabel(h.PreviousVerdict) }

// PreviousVerdictClass returns a whitelisted CSS class for PreviousVerdict.
func (h HistoricalComparison) PreviousVerdictClass() string {
	return verdictCSSClass(h.PreviousVerdict)
}

// ShortLatestSHA returns a 12-hex prefix of LatestSHA256.
func (h HistoricalComparison) ShortLatestSHA() string { return shortHex(h.LatestSHA256, 12) }

// ShortPreviousSHA returns a 12-hex prefix of PreviousSHA256.
func (h HistoricalComparison) ShortPreviousSHA() string { return shortHex(h.PreviousSHA256, 12) }

// HasChanges reports whether any digest flip, state regression, or method/env drift occurred.
func (h HistoricalComparison) HasChanges() bool {
	return h.DigestFlip || h.StateRegression || h.MethodChanged || h.EnvironmentChanged || len(h.Changes) > 0
}

func shortHex(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// SummarizeReproductions computes aggregate counts across all 8 Speculum verdicts
// and quorum-satisfied evaluations. Returns nil when records is empty.
func SummarizeReproductions(records []ReproductionRecord) *ReproductionSummary {
	if len(records) == 0 {
		return nil
	}
	acc := EmptyReproSummaryAcc()
	for _, r := range records {
		acc = StepReproSummary(acc, fitF5UTF8(r.Verdict, 64), r.QuorumSatisfied())
	}
	return &ReproductionSummary{
		Total:          int(acc.Total),
		Reproduced:     int(acc.Reproduced),
		SignedMismatch: int(acc.SignedMismatch),
		Unverifiable:   int(acc.Unverifiable),
		Unavailable:    int(acc.Unavailable),
		Inconclusive:   int(acc.Inconclusive),
		Stale:          int(acc.Stale),
		Expired:        int(acc.Expired),
		Revoked:        int(acc.Revoked),
		QuorumMet:      int(acc.QuorumMet),
	}
}

// BuildHistoricalComparisons groups reproduction records by (ArtifactName, SourceRevision),
// orders each target's runs chronologically, and highlights digest flips, state
// regressions/improvements, and method or environment drift across runs.
func BuildHistoricalComparisons(records []ReproductionRecord) []HistoricalComparison {
	if len(records) == 0 {
		return nil
	}

	type groupKey struct {
		artifactNorm string
		revNorm      string
	}
	groups := make(map[groupKey][]ReproductionRecord)
	displayArtifact := make(map[groupKey]string)
	displayRev := make(map[groupKey]string)

	for _, r := range records {
		art := strings.TrimSpace(r.ArtifactName)
		if art == "" {
			art = r.DisplayTarget()
		}
		rev := strings.TrimSpace(r.SourceRevision)
		gk := groupKey{
			artifactNorm: strings.ToLower(art),
			revNorm:      strings.ToLower(rev),
		}
		if _, exists := displayArtifact[gk]; !exists {
			displayArtifact[gk] = art
			displayRev[gk] = rev
		}
		groups[gk] = append(groups[gk], r)
	}

	keys := make([]groupKey, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].artifactNorm != keys[j].artifactNorm {
			return keys[i].artifactNorm < keys[j].artifactNorm
		}
		if displayArtifact[keys[i]] != displayArtifact[keys[j]] {
			return displayArtifact[keys[i]] < displayArtifact[keys[j]]
		}
		return keys[i].revNorm < keys[j].revNorm
	})

	out := make([]HistoricalComparison, 0, len(keys))
	for _, gk := range keys {
		runs := append([]ReproductionRecord(nil), groups[gk]...)
		sort.SliceStable(runs, func(i, j int) bool {
			ti, oki := effectiveRunTime(runs[i])
			tj, okj := effectiveRunTime(runs[j])
			if oki && okj && !ti.Equal(tj) {
				return ti.Before(tj)
			}
			if oki != okj {
				return oki
			}
			if runs[i].InputIndex != runs[j].InputIndex {
				return runs[i].InputIndex < runs[j].InputIndex
			}
			return runs[i].Source < runs[j].Source
		})

		hc := HistoricalComparison{
			ArtifactName:   displayArtifact[gk],
			SourceRevision: displayRev[gk],
			RunCount:       len(runs),
		}

		runs[0].VerdictTransition = TransitionNew
		var changes []string
		for i := 1; i < len(runs); i++ {
			prev := runs[i-1]
			curr := &runs[i]

			// Verdict transition
			curr.VerdictTransition = ClassifyTransition(fitF5UTF8(prev.Verdict, 64), fitF5UTF8(curr.Verdict, 64))
			switch curr.VerdictTransition {
			case TransitionRegressed:
				hc.RegressionCount++
				changes = append(changes, fmt.Sprintf("State regressed: %s -> %s", prev.Verdict, curr.Verdict))
			case TransitionImproved:
				changes = append(changes, fmt.Sprintf("State improved: %s -> %s", prev.Verdict, curr.Verdict))
			}

			// Digest flip
			if prev.ArtifactSHA256 != "" && curr.ArtifactSHA256 != "" && prev.ArtifactSHA256 != curr.ArtifactSHA256 {
				curr.DigestFlippedFromPrev = true
				hc.DigestFlip = true
				hc.DigestFlipCount++
				changes = append(changes, fmt.Sprintf("Digest flipped: %s -> %s", shortHex(prev.ArtifactSHA256, 12), shortHex(curr.ArtifactSHA256, 12)))
			}

			// Method / method policy change
			methodDiff := prev.Method != "" && curr.Method != "" && prev.Method != curr.Method
			policyDiff := prev.MethodPolicySHA256 != "" && curr.MethodPolicySHA256 != "" && prev.MethodPolicySHA256 != curr.MethodPolicySHA256
			if methodDiff || policyDiff {
				curr.MethodChangedFromPrev = true
				hc.MethodChanged = true
				if methodDiff {
					changes = append(changes, fmt.Sprintf("Method changed: %s -> %s", prev.Method, curr.Method))
				} else {
					changes = append(changes, fmt.Sprintf("Method policy digest changed: %s -> %s", shortHex(prev.MethodPolicySHA256, 12), shortHex(curr.MethodPolicySHA256, 12)))
				}
			}

			// Environment change
			envDigestDiff := prev.EnvironmentDigest != "" && curr.EnvironmentDigest != "" && prev.EnvironmentDigest != curr.EnvironmentDigest
			envSummaryDiff := prev.EnvironmentSummary != "" && curr.EnvironmentSummary != "" && prev.EnvironmentSummary != curr.EnvironmentSummary
			if envDigestDiff || envSummaryDiff {
				curr.EnvironmentChangedFromPrev = true
				hc.EnvironmentChanged = true
				prevLabel := firstNonEmpty(prev.EnvironmentSummary, shortHex(prev.EnvironmentDigest, 12))
				currLabel := firstNonEmpty(curr.EnvironmentSummary, shortHex(curr.EnvironmentDigest, 12))
				changes = append(changes, fmt.Sprintf("Environment changed: %s -> %s", prevLabel, currLabel))
			}
		}

		latest := runs[len(runs)-1]
		hc.LatestVerdict = latest.Verdict
		hc.LatestSHA256 = latest.ArtifactSHA256
		hc.LatestMethod = latest.Method
		hc.LatestEnvironment = firstNonEmpty(latest.EnvironmentSummary, shortHex(latest.EnvironmentDigest, 12))
		hc.Records = runs
		hc.Changes = changes

		if len(runs) == 1 {
			hc.Transition = TransitionNew
		} else {
			prev := runs[len(runs)-2]
			hc.PreviousVerdict = prev.Verdict
			hc.PreviousSHA256 = prev.ArtifactSHA256
			hc.PreviousMethod = prev.Method
			hc.PreviousEnvironment = firstNonEmpty(prev.EnvironmentSummary, shortHex(prev.EnvironmentDigest, 12))
			hc.Transition = latest.VerdictTransition
			if hc.Transition == TransitionRegressed {
				hc.StateRegression = true
			}
		}
		out = append(out, hc)
	}
	return out
}

func effectiveRunTime(r ReproductionRecord) (time.Time, bool) {
	if t, ok := parseRFC3339Time(r.TimestampUTC); ok {
		return t, true
	}
	if t, ok := parseRFC3339Time(r.IngestedAt); ok {
		return t, true
	}
	return time.Time{}, false
}

func parseRFC3339Time(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}
