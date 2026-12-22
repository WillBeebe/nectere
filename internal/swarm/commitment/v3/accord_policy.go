package v3

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// SealedRationaleHashDomain separates salted sealed-ballot rationale commitments.
	SealedRationaleHashDomain = "nectere/sealed-rationale/v1"
	// AccordPromotionHashDomain separates Stage-2 promoted Accord policy commitments.
	AccordPromotionHashDomain = "nectere/accord-promote/v1"
)

// AccordCacheKey returns the canonical swarm-scoped AccordSupport cache key.
func AccordCacheKey(swarmID, accordID string) string {
	return swarmID + ":" + accordID
}

// ComputeSealedRationaleHash computes the domain-separated 32-byte-salted commitment
// stored inside RecordedSealedBallot.RationaleHash so unsalted preimage joins are impossible.
func ComputeSealedRationaleHash(salt32Hex, text string) string {
	return nex.Hash(struct {
		Domain string `json:"domain"`
		Salt   string `json:"salt"`
		Text   string `json:"text"`
	}{
		Domain: SealedRationaleHashDomain,
		Salt:   salt32Hex,
		Text:   text,
	})
}

// ComputeAccordPromotionPolicyHash computes the canonical offline-verifiable AccordSpec.PolicyHash
// committing a Stage-2 promoted Accord to its Stage-1 source Accord lineage and frozen option IDs.
func ComputeAccordPromotionPolicyHash(sourceAccordID, sourceHead, sourceOutcomeHash string, optionIDs []string) string {
	return nex.Hash(struct {
		Domain            string   `json:"domain"`
		SourceAccordID    string   `json:"source_accord_id"`
		SourceHead        string   `json:"source_head"`
		SourceOutcomeHash string   `json:"source_outcome_hash"`
		OptionIDs         []string `json:"option_ids"`
	}{
		Domain:            AccordPromotionHashDomain,
		SourceAccordID:    sourceAccordID,
		SourceHead:        sourceHead,
		SourceOutcomeHash: sourceOutcomeHash,
		OptionIDs:         optionIDs,
	})
}

// ComputeDefaultAccordPolicyHash computes the default AccordSpec.PolicyHash when
// no promotion override is present.
func ComputeDefaultAccordPolicyHash(gateID string, privacy nex.BallotPrivacy, ballotMode nex.BallotMode) string {
	return nex.Hash(fmt.Sprintf("%s:%s:%s", gateID, privacy, ballotMode))
}

// ComputePromotedOptionMetaDigest commits a Stage-1 option's verified metadata
// into a Stage-2 OptionBinding.ParametersHash.
func ComputePromotedOptionMetaDigest(sourceAccordID, sourceHead, optionID, title string, priority uint32) string {
	return nex.Hash(struct {
		SourceAccordID string `json:"source_accord_id"`
		SourceHead     string `json:"source_head"`
		OptionID       string `json:"option_id"`
		Title          string `json:"title"`
		Priority       uint32 `json:"priority"`
	}{
		SourceAccordID: sourceAccordID,
		SourceHead:     sourceHead,
		OptionID:       optionID,
		Title:          title,
		Priority:       priority,
	})
}

// ProposalPolicyInput captures the detached parameters needed to construct a
// persisted AccordProposalPolicy and its recoverable AccordSupport cache entry.
type ProposalPolicyInput struct {
	AllowProposals          bool
	IsV3Privacy             bool
	RequireProposalClose    bool
	MinProposals            int
	ProposalDeadlineSeconds int
	GenesisOptions          int
	FreezePhase             nex.TwoPhaseAccordPhase
	FreezeCommitmentDigest  string
	ThresholdT              int
	ThresholdN              int
}

// BuildProposalPolicy builds the persisted and cached proposal-window policy for
// an AllowProposals Accord, returning ok=false when no proposal guard applies.
func BuildProposalPolicy(in ProposalPolicyInput, now time.Time) (*model.AccordProposalPolicy, ProposalPolicy, bool) {
	if !in.AllowProposals {
		return nil, ProposalPolicy{}, false
	}
	var deadline time.Time
	if in.ProposalDeadlineSeconds > 0 {
		deadline = now.Add(time.Duration(in.ProposalDeadlineSeconds) * time.Second)
	}
	requireClose := in.RequireProposalClose || in.IsV3Privacy
	if !requireClose && in.MinProposals <= 0 && deadline.IsZero() && !in.IsV3Privacy {
		return nil, ProposalPolicy{}, false
	}
	persisted := &model.AccordProposalPolicy{
		RequireClose:           requireClose,
		MinProposals:           in.MinProposals,
		Deadline:               deadline,
		GenesisOptions:         in.GenesisOptions,
		Closed:                 false,
		FreezePhase:            in.FreezePhase,
		FreezeCommitmentDigest: in.FreezeCommitmentDigest,
		ThresholdT:             in.ThresholdT,
		ThresholdN:             in.ThresholdN,
	}
	cached := ProposalPolicy{
		RequireClose:   requireClose,
		MinProposals:   in.MinProposals,
		Deadline:       deadline,
		GenesisOptions: in.GenesisOptions,
		Closed:         false,
	}
	return persisted, cached, true
}

// RehydrateProposalPolicies restores persisted ProposalPolicy records into
// AccordSupport on startup or residency reload so AllowProposals Accords never
// fail open across process restarts or cache eviction.
func RehydrateProposalPolicies(support *AccordSupport, swarmID string, accords map[string]*model.AccordRecord) {
	if support == nil || swarmID == "" || len(accords) == 0 {
		return
	}
	for _, ac := range accords {
		if ac == nil || ac.AccordID == "" || ac.ProposalPolicy == nil {
			continue
		}
		pp := ac.ProposalPolicy
		if ac.Phase != "" && ac.Phase != nex.AccordPhaseOpen && pp.Closed {
			continue
		}
		support.StoreProposal(AccordCacheKey(swarmID, ac.AccordID), ProposalPolicy{
			RequireClose:   pp.RequireClose,
			MinProposals:   pp.MinProposals,
			Deadline:       pp.Deadline,
			GenesisOptions: pp.GenesisOptions,
			Closed:         pp.Closed,
		})
	}
}

// ValidateProposeEligibility verifies that an Accord is open and configured to
// accept dynamic proposals.
func ValidateProposeEligibility(gateID string, rec *model.AccordRecord) error {
	if rec == nil {
		return fmt.Errorf("accord %q not found", gateID)
	}
	if !rec.AllowProposals {
		return fmt.Errorf("accord %q does not allow dynamic proposals", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		return fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
	}
	return nil
}

// ValidateProposalWindowOpen verifies that dynamic proposals are still accepted
// at the current Accord height and under persisted/cached proposal policy state.
func ValidateProposalWindowOpen(swarmID, gateID string, rec *model.AccordRecord, height uint64, support *AccordSupport) error {
	if rec == nil {
		return fmt.Errorf("accord %q not found", gateID)
	}
	if height >= rec.ProposalByHeight {
		return fmt.Errorf("proposal window closed for accord %q", gateID)
	}
	if rec.ProposalPolicy != nil && rec.ProposalPolicy.Closed {
		return fmt.Errorf("proposal window closed for accord %q", gateID)
	}
	if support != nil && swarmID != "" && rec.AccordID != "" {
		if pol, ok := support.Proposal(AccordCacheKey(swarmID, rec.AccordID)); ok && pol.Closed {
			return fmt.Errorf("proposal window closed for accord %q", gateID)
		}
	}
	return nil
}

// ValidateCloseProposals checks that an Accord's dynamic proposal window can be
// closed and transitioned to voting.
func ValidateCloseProposals(gateID string, rec *model.AccordRecord) error {
	if rec == nil {
		return fmt.Errorf("accord %q not found", gateID)
	}
	if !rec.AllowProposals {
		return fmt.Errorf("accord %q does not have a dynamic proposal window", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		return fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
	}
	if len(rec.Options) == 0 {
		return fmt.Errorf("cannot close proposals for accord %q with zero options", gateID)
	}
	return nil
}

// ValidateProposalWindowBeforeVote enforces proposal-window guards prior to
// casting a ballot, rehydrating open persisted policies into AccordSupport on
// cache miss so ballots never fail open.
func ValidateProposalWindowBeforeVote(swarmID string, rec *model.AccordRecord, support *AccordSupport, now time.Time) error {
	if rec == nil || !rec.AllowProposals {
		return nil
	}
	if len(rec.Options) == 0 {
		return fmt.Errorf("proposal window for accord %q has zero options; submit options via nex_accord_propose first", rec.GateID)
	}
	if rec.Height >= rec.ProposalByHeight {
		return nil
	}
	var (
		pol       ProposalPolicy
		hasPolicy bool
	)
	if rec.ProposalPolicy != nil {
		hasPolicy = true
		pol = ProposalPolicy{
			RequireClose:   rec.ProposalPolicy.RequireClose,
			MinProposals:   rec.ProposalPolicy.MinProposals,
			Deadline:       rec.ProposalPolicy.Deadline,
			GenesisOptions: rec.ProposalPolicy.GenesisOptions,
			Closed:         rec.ProposalPolicy.Closed,
		}
		if support != nil && swarmID != "" && rec.AccordID != "" && !pol.Closed {
			key := AccordCacheKey(swarmID, rec.AccordID)
			if _, ok := support.Proposal(key); !ok {
				support.StoreProposal(key, pol)
			}
		}
	} else if support != nil && swarmID != "" && rec.AccordID != "" {
		pol, hasPolicy = support.Proposal(AccordCacheKey(swarmID, rec.AccordID))
	}
	if !hasPolicy || pol.Closed {
		return nil
	}
	if pol.RequireClose {
		return fmt.Errorf("proposal window for accord %q is still open; submit options via nex_accord_propose or have @coordinator close proposals before voting", rec.GateID)
	}
	dynamicCount := len(rec.Options) - pol.GenesisOptions
	if pol.MinProposals > 0 && dynamicCount < pol.MinProposals {
		return fmt.Errorf("proposal window for accord %q requires at least %d dynamic proposals before voting (have %d)", rec.GateID, pol.MinProposals, dynamicCount)
	}
	if !pol.Deadline.IsZero() {
		if now.IsZero() {
			now = time.Now().UTC()
		}
		if now.Before(pol.Deadline) {
			return fmt.Errorf("proposal window for accord %q is open until %s; wait or have @coordinator close proposals before voting", rec.GateID, pol.Deadline.Format(time.RFC3339))
		}
	}
	return nil
}
