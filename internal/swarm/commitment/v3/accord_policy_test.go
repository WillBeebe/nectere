package v3

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordPolicyHashesDeterministicAndDomainSeparated(t *testing.T) {
	salt := strings.Repeat("a", 64)
	h1 := ComputeSealedRationaleHash(salt, "ship it")
	h2 := ComputeSealedRationaleHash(salt, "ship it")
	if h1 == "" || h1 != h2 {
		t.Fatalf("ComputeSealedRationaleHash not deterministic: %q vs %q", h1, h2)
	}
	if h1 == nex.Hash("ship it") {
		t.Fatal("ComputeSealedRationaleHash must not equal unsalted text hash")
	}
	if h1 == ComputeSealedRationaleHash(strings.Repeat("b", 64), "ship it") {
		t.Fatal("ComputeSealedRationaleHash must depend on salt")
	}

	p1 := ComputeAccordPromotionPolicyHash("acc-1", "head-1", "out-1", []string{"opt_a", "opt_b"})
	p2 := ComputeAccordPromotionPolicyHash("acc-1", "head-1", "out-1", []string{"opt_a", "opt_b"})
	p3 := ComputeAccordPromotionPolicyHash("acc-1", "head-1", "out-1", []string{"opt_b", "opt_a"})
	if p1 == "" || p1 != p2 {
		t.Fatalf("ComputeAccordPromotionPolicyHash not deterministic: %q vs %q", p1, p2)
	}
	if p1 == p3 {
		t.Fatal("ComputeAccordPromotionPolicyHash must commit to option order")
	}

	d1 := ComputeDefaultAccordPolicyHash("gate-a", nex.BallotPrivacyPublic, nex.BallotSingleChoice)
	d2 := ComputeDefaultAccordPolicyHash("gate-a", BallotPrivacyTwoPhaseSealed, nex.BallotSingleChoice)
	if d1 == "" || d1 == d2 {
		t.Fatalf("ComputeDefaultAccordPolicyHash must distinguish privacy: %q vs %q", d1, d2)
	}
	if _, err := nex.NormalizeV3BallotPrivacy(nex.BallotPrivacy("sealed_paillier"), nex.BallotPrivacyPublic); err == nil {
		t.Fatal("expected retired sealed_paillier privacy mode to fail closed")
	}

	m1 := ComputePromotedOptionMetaDigest("acc-1", "head-1", "opt_a", "Option A", 1)
	m2 := ComputePromotedOptionMetaDigest("acc-1", "head-1", "opt_a", "Option A", 2)
	if m1 == "" || m1 == m2 {
		t.Fatalf("ComputePromotedOptionMetaDigest must commit to priority: %q vs %q", m1, m2)
	}
}

func TestBuildRehydrateAndValidateProposalWindow(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

	// No guard when AllowProposals=false or no policy knobs for v2.
	if p, _, ok := BuildProposalPolicy(ProposalPolicyInput{AllowProposals: false, RequireProposalClose: true}, now); ok || p != nil {
		t.Fatalf("expected no policy when AllowProposals=false, got ok=%v p=%+v", ok, p)
	}
	if p, _, ok := BuildProposalPolicy(ProposalPolicyInput{AllowProposals: true}, now); ok || p != nil {
		t.Fatalf("expected no policy when no v2 guard knobs set, got ok=%v p=%+v", ok, p)
	}

	// V3 privacy always requires close when AllowProposals=true.
	persisted, cached, ok := BuildProposalPolicy(ProposalPolicyInput{
		AllowProposals:          true,
		IsV3Privacy:             true,
		MinProposals:            1,
		ProposalDeadlineSeconds: 60,
		GenesisOptions:          1,
		FreezePhase:             nex.TwoPhaseOpenProposals,
		ThresholdT:              2,
		ThresholdN:              3,
	}, now)
	if !ok || persisted == nil || !persisted.RequireClose || !cached.RequireClose {
		t.Fatalf("expected v3 proposal policy with RequireClose=true, got ok=%v persisted=%+v cached=%+v", ok, persisted, cached)
	}
	if !persisted.Deadline.Equal(now.Add(60 * time.Second)) {
		t.Fatalf("unexpected deadline: %v", persisted.Deadline)
	}

	// Rehydration restores open unclosed and open closed records, skipping terminal closed accords.
	support := NewAccordSupport(4)
	accords := map[string]*model.AccordRecord{
		"open_unclosed": {
			GateID:           "open_unclosed",
			AccordID:         "acc-1",
			Phase:            nex.AccordPhaseOpen,
			AllowProposals:   true,
			ProposalByHeight: 20,
			Height:           2,
			Options:          []model.AccordOptionSpec{{ID: "opt_0"}},
			ProposalPolicy: &model.AccordProposalPolicy{
				RequireClose:   true,
				MinProposals:   1,
				GenesisOptions: 1,
				Closed:         false,
			},
		},
		"open_closed": {
			GateID:           "open_closed",
			AccordID:         "acc-2",
			Phase:            nex.AccordPhaseOpen,
			AllowProposals:   true,
			ProposalByHeight: 20,
			Height:           2,
			Options:          []model.AccordOptionSpec{{ID: "opt_0"}},
			ProposalPolicy: &model.AccordProposalPolicy{
				RequireClose: true,
				Closed:       true,
			},
		},
		"decided_closed": {
			GateID:         "decided_closed",
			AccordID:       "acc-3",
			Phase:          nex.AccordPhaseDecided,
			AllowProposals: true,
			ProposalPolicy: &model.AccordProposalPolicy{
				RequireClose: true,
				Closed:       true,
			},
		},
	}
	RehydrateProposalPolicies(support, "swm-1", accords)

	if pol, ok := support.Proposal(AccordCacheKey("swm-1", "acc-1")); !ok || pol.Closed || !pol.RequireClose {
		t.Fatalf("expected open_unclosed rehydrated, got ok=%v pol=%+v", ok, pol)
	}
	if pol, ok := support.Proposal(AccordCacheKey("swm-1", "acc-2")); !ok || !pol.Closed {
		t.Fatalf("expected open_closed rehydrated, got ok=%v pol=%+v", ok, pol)
	}
	if _, ok := support.Proposal(AccordCacheKey("swm-1", "acc-3")); ok {
		t.Fatal("expected terminal closed accord to be skipped during rehydration")
	}

	// ValidateProposeEligibility & ValidateProposalWindowOpen.
	if err := ValidateProposeEligibility("open_unclosed", accords["open_unclosed"]); err != nil {
		t.Fatalf("ValidateProposeEligibility(open_unclosed): %v", err)
	}
	if err := ValidateProposalWindowOpen("swm-1", "open_unclosed", accords["open_unclosed"], 2, support); err != nil {
		t.Fatalf("ValidateProposalWindowOpen(open_unclosed): %v", err)
	}
	if err := ValidateProposalWindowOpen("swm-1", "open_unclosed", accords["open_unclosed"], 20, support); err == nil || !strings.Contains(err.Error(), "proposal window closed") {
		t.Fatalf("expected height cutoff error, got %v", err)
	}
	if err := ValidateProposalWindowOpen("swm-1", "open_closed", accords["open_closed"], 2, support); err == nil || !strings.Contains(err.Error(), "proposal window closed") {
		t.Fatalf("expected closed policy error, got %v", err)
	}
	// Cache-only closed enforcement (e.g., when rec.ProposalPolicy is nil).
	cacheOnlyClosed := &model.AccordRecord{
		GateID:           "open_closed",
		AccordID:         "acc-2",
		Phase:            nex.AccordPhaseOpen,
		AllowProposals:   true,
		ProposalByHeight: 20,
		Height:           2,
	}
	if err := ValidateProposalWindowOpen("swm-1", "open_closed", cacheOnlyClosed, 2, support); err == nil || !strings.Contains(err.Error(), "proposal window closed") {
		t.Fatalf("expected cached closed policy error, got %v", err)
	}

	// ValidateProposalWindowBeforeVote must fail closed AND rehydrate into cache after eviction.
	support.ForgetProposal(AccordCacheKey("swm-1", "acc-1"))
	if _, ok := support.Proposal(AccordCacheKey("swm-1", "acc-1")); ok {
		t.Fatal("expected ForgetProposal to evict acc-1")
	}
	if err := ValidateProposalWindowBeforeVote("swm-1", accords["open_unclosed"], support, now); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected vote rejected while proposal window open, got %v", err)
	}
	if pol, ok := support.Proposal(AccordCacheKey("swm-1", "acc-1")); !ok || pol.Closed {
		t.Fatalf("expected ValidateProposalWindowBeforeVote to rehydrate open policy into AccordSupport, got ok=%v pol=%+v", ok, pol)
	}

	// MinProposals & Deadline checks when RequireClose=false.
	minAndDeadline := &model.AccordRecord{
		GateID:           "min_deadline",
		AccordID:         "acc-4",
		Phase:            nex.AccordPhaseOpen,
		AllowProposals:   true,
		ProposalByHeight: 20,
		Height:           2,
		Options:          []model.AccordOptionSpec{{ID: "opt_0"}},
		ProposalPolicy: &model.AccordProposalPolicy{
			RequireClose:   false,
			MinProposals:   1,
			Deadline:       now.Add(30 * time.Second),
			GenesisOptions: 1,
		},
	}
	if err := ValidateProposalWindowBeforeVote("swm-1", minAndDeadline, support, now); err == nil || !strings.Contains(err.Error(), "at least 1 dynamic proposals") {
		t.Fatalf("expected min proposals error, got %v", err)
	}
	minAndDeadline.Options = append(minAndDeadline.Options, model.AccordOptionSpec{ID: "opt_dyn"})
	if err := ValidateProposalWindowBeforeVote("swm-1", minAndDeadline, support, now); err == nil || !strings.Contains(err.Error(), "open until") {
		t.Fatalf("expected deadline error, got %v", err)
	}
	if err := ValidateProposalWindowBeforeVote("swm-1", minAndDeadline, support, now.Add(31*time.Second)); err != nil {
		t.Fatalf("expected vote allowed after min proposals and deadline passed, got %v", err)
	}

	// ValidateCloseProposals rejects zero options and non-AllowProposals records.
	if err := ValidateCloseProposals("empty", &model.AccordRecord{GateID: "empty", Phase: nex.AccordPhaseOpen, AllowProposals: true}); err == nil || !strings.Contains(err.Error(), "zero options") {
		t.Fatalf("expected zero options error, got %v", err)
	}
	if err := ValidateCloseProposals("fixed", &model.AccordRecord{GateID: "fixed", Phase: nex.AccordPhaseOpen, AllowProposals: false}); err == nil || !strings.Contains(err.Error(), "does not have a dynamic proposal window") {
		t.Fatalf("expected no dynamic proposal window error, got %v", err)
	}
}
