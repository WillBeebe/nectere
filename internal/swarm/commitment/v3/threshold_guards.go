package v3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func V3OutcomeToAccordOutcome(
	spec nex.TwoPhaseSealedAccordSpec,
	frozenOpts []nex.AccordOption,
	partCount, partWeight uint64,
	tallies []nex.OptionTally,
	winnerID string,
	deadlock nex.DeadlockReason,
	facts []nex.VerifiedEvidenceFact,
	resolvedHeight uint64,
) *model.AccordOutcome {
	phase := nex.AccordPhaseDecided
	if winnerID == "" {
		phase = nex.AccordPhaseDeadlocked
	}
	var winningBinding *nex.OptionBinding
	var winningCommitment string
	if winnerID != "" {
		for _, opt := range frozenOpts {
			if opt.ID == winnerID {
				b := opt.Binding
				winningBinding = &b
				winningCommitment = b.Commitment()
				break
			}
		}
	}
	var tiedIDs []string
	if deadlock == nex.DeadlockTie {
		var maxW uint64
		for _, tl := range tallies {
			if tl.Eligible && tl.ApproveWeight > maxW {
				maxW = tl.ApproveWeight
			}
		}
		for _, tl := range tallies {
			if tl.Eligible && tl.ApproveWeight == maxW {
				tiedIDs = append(tiedIDs, tl.OptionID)
			}
		}
	}
	_ = spec
	return &model.AccordOutcome{
		Phase:               phase,
		WinningOptionID:     winnerID,
		WinningBinding:      winningBinding,
		WinningCommitment:   winningCommitment,
		ParticipatingCount:  partCount,
		ParticipatingWeight: partWeight,
		Tallies:             slices.Clone(tallies),
		EvidenceSummary:     slices.Clone(facts),
		DeadlockReason:      deadlock,
		TiedOptionIDs:       tiedIDs,
		ResolvedAtHeight:    resolvedHeight,
	}
}

func V3RecordToAccordOptionSpecs(opts []nex.AccordOption) []model.AccordOptionSpec {
	if len(opts) == 0 {
		return nil
	}
	out := make([]model.AccordOptionSpec, len(opts))
	for i, opt := range opts {
		disp := opt.Binding.Disposition
		if disp == "" {
			disp = mapDisposition(opt.ID)
		}
		out[i] = model.AccordOptionSpec{
			ID:          opt.ID,
			Title:       opt.Title,
			Disposition: disp,
		}
	}
	return out
}

func V3GuardStatusesFromFacts(opts []nex.AccordOption, facts []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	if len(opts) == 0 {
		return nil
	}
	factMap := make(map[string]nex.VerifiedEvidenceFact, len(facts))
	for _, f := range facts {
		factMap[f.EvidenceID] = f
	}
	out := make([]nex.OptionGuardStatus, len(opts))
	for i, opt := range opts {
		st := nex.OptionGuardStatus{
			OptionID: opt.ID,
			Passed:   true,
		}
		for idx, p := range opt.Guard.AllOf {
			ok, reason := EvaluateV3EvidencePredicate(p, factMap)
			if ok {
				if p.Op != nex.GuardNotAttested && !slices.Contains(st.SatisfiedEvidenceIDs, p.EvidenceID) {
					st.SatisfiedEvidenceIDs = append(st.SatisfiedEvidenceIDs, p.EvidenceID)
				}
			} else {
				st.Passed = false
				st.FailedPredicates = append(st.FailedPredicates, nex.PredicateFailure{
					Clause:     "all_of",
					Index:      idx,
					EvidenceID: p.EvidenceID,
					Op:         p.Op,
					Reason:     reason,
				})
			}
		}
		if len(opt.Guard.AnyOf) > 0 {
			anyOK := false
			var anyFails []nex.PredicateFailure
			for idx, p := range opt.Guard.AnyOf {
				ok, reason := EvaluateV3EvidencePredicate(p, factMap)
				if ok {
					anyOK = true
					if p.Op != nex.GuardNotAttested && !slices.Contains(st.SatisfiedEvidenceIDs, p.EvidenceID) {
						st.SatisfiedEvidenceIDs = append(st.SatisfiedEvidenceIDs, p.EvidenceID)
					}
				} else {
					anyFails = append(anyFails, nex.PredicateFailure{
						Clause:     "any_of",
						Index:      idx,
						EvidenceID: p.EvidenceID,
						Op:         p.Op,
						Reason:     reason,
					})
				}
			}
			if !anyOK {
				st.Passed = false
				st.FailedPredicates = append(st.FailedPredicates, anyFails...)
			}
		}
		out[i] = st
	}
	return out
}

func EvaluateV3EvidencePredicate(p nex.EvidencePredicate, facts map[string]nex.VerifiedEvidenceFact) (bool, string) {
	fact, attested := facts[p.EvidenceID]
	if p.Op == nex.GuardNotAttested {
		if attested {
			return false, "evidence already attested"
		}
		return true, ""
	}
	if !attested {
		return false, "evidence not attested"
	}
	switch p.Op {
	case nex.GuardAttested:
		return true, ""
	case nex.GuardOutcomeIn:
		if slices.Contains(p.Outcomes, fact.Outcome) {
			return true, ""
		}
		return false, fmt.Sprintf("outcome %q not in allowed outcomes", fact.Outcome)
	case nex.GuardNoWitnessDissent:
		if !fact.HasWitnessDissent {
			return true, ""
		}
		return false, "witness dissent present"
	case nex.GuardHasWitnessDissent:
		if fact.HasWitnessDissent {
			return true, ""
		}
		return false, "no witness dissent present"
	case nex.GuardMinGeneration:
		if fact.Generation >= p.MinGeneration {
			return true, ""
		}
		return false, fmt.Sprintf("generation %d < %d", fact.Generation, p.MinGeneration)
	case nex.GuardWitnessReviewed:
		if slices.Contains(fact.ReviewingWitnesses, p.ActorID) {
			return true, ""
		}
		return false, "witness did not review"
	case nex.GuardWitnessApproved:
		if slices.Contains(fact.ReviewingWitnesses, p.ActorID) && !slices.Contains(fact.DissentingWitnesses, p.ActorID) {
			return true, ""
		}
		return false, "witness did not approve"
	case nex.GuardParticipantPresent:
		if slices.Contains(fact.Participants, p.ActorID) {
			return true, ""
		}
		return false, "participant absent"
	case nex.GuardAuthorityMatch:
		if fact.AuthorityID == p.ActorID {
			return true, ""
		}
		return false, "authority mismatch"
	case nex.GuardDispositionIn:
		if slices.Contains(p.Dispositions, fact.Disposition) {
			return true, ""
		}
		return false, "disposition mismatch"
	case nex.GuardArtifactSlot:
		if len(p.Outcomes) > 0 && !slices.Contains(p.Outcomes, fact.Outcome) {
			return false, "outcome mismatch"
		}
		for _, a := range fact.Artifacts {
			if a.Slot == p.Slot && (p.Digest == "" || a.Digest == p.Digest) {
				return true, ""
			}
		}
		for _, a := range fact.ArtifactRefs {
			if a.Name == p.Slot && (p.Digest == "" || a.Ref.Digest == p.Digest) {
				return true, ""
			}
		}
		return false, "artifact slot missing"
	default:
		return false, fmt.Sprintf("unknown guard op %q", p.Op)
	}
}

// JsonRawEqual checks canonical JSON equality for internal sanity helpers.
func JsonRawEqual(a, b any) bool {
	ra, err1 := json.Marshal(a)
	rb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ra, rb)
}

func mapDisposition(opt string) string {
	low := strings.ToLower(opt)
	switch {
	case strings.Contains(low, "revis"), strings.Contains(low, "remediat"), strings.Contains(low, "fix"):
		return "remediate"
	case strings.Contains(low, "retry"):
		return "retry"
	case strings.Contains(low, "hold"), strings.Contains(low, "pause"):
		return "hold"
	case strings.Contains(low, "refus"), strings.Contains(low, "reject"), strings.Contains(low, "block"), strings.Contains(low, "abort"):
		return "refuse"
	case strings.Contains(low, "renegotiat"):
		return "renegotiate"
	default:
		return "continue"
	}
}

const maxAccordOptions = 32

func truncateText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return strings.TrimSpace(utf8Prefix(s, maxLen))
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func utf8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
