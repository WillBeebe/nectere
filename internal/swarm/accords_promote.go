package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PromoteAccordRequest configures two-stage promotion of a verified terminal public
// brainstorm Accord (Stage 1) into a fixed-option Stage-2 Accord (default: two_phase_sealed)
// whose AccordSpec.PolicyHash commits the Stage-1 lineage and frozen option IDs.
type PromoteAccordRequest struct {
	SwarmID                 string                `json:"swarm_id,omitempty"`
	CallerConvID            string                `json:"caller_conv_id,omitempty"`
	SourceGateID            string                `json:"source_gate_id"`
	TargetGateID            string                `json:"target_gate_id"`
	Title                   string                `json:"title,omitempty"`
	Purpose                 string                `json:"purpose,omitempty"`
	Domain                  string                `json:"domain,omitempty"`
	TopK                    int                   `json:"top_k,omitempty"`
	OptionIDs               []string              `json:"option_ids,omitempty"`
	Privacy                 nex.BallotPrivacy     `json:"privacy,omitempty"` // default two_phase_sealed
	BallotMode              nex.BallotMode        `json:"ballot_mode,omitempty"`
	Voters                  []string              `json:"voters,omitempty"`
	SubcommitteeMembers     []string              `json:"subcommittee_members,omitempty"`
	DeriveFromTasks         []string              `json:"derive_from_tasks,omitempty"`
	Weights                 map[string]uint64     `json:"weights,omitempty"`
	VoterRoles              map[string][]string   `json:"voter_roles,omitempty"`
	MandatoryRoles          []nex.RoleRequirement `json:"mandatory_roles,omitempty"`
	EvidenceTasks           []string              `json:"evidence_tasks,omitempty"`
	CarryGuards             bool                  `json:"carry_guards,omitempty"`
	AllowVeto               bool                  `json:"allow_veto,omitempty"`
	VetoOverridable         bool                  `json:"veto_overridable,omitempty"`
	OverrideWeight          uint64                `json:"override_weight,omitempty"`
	VetoAllowedRoles        []string              `json:"veto_allowed_roles,omitempty"`
	VetoRequireEvidence     *bool                 `json:"veto_require_evidence,omitempty"`
	MaxVetoesPerActor       uint32                `json:"max_vetoes_per_actor,omitempty"`
	AutoResolve             *bool                 `json:"auto_resolve,omitempty"`
	RevealRationaleAuthors  bool                  `json:"reveal_rationale_authors,omitempty"`
	Quorum                  uint64                `json:"quorum,omitempty"`
	Threshold               uint64                `json:"threshold,omitempty"`
	MinParticipationWeight  uint64                `json:"min_participation_weight,omitempty"`
	MinApprovalCount        uint64                `json:"min_approval_count,omitempty"`
	MinApprovalW            uint64                `json:"min_approval_weight,omitempty"`
	MinApprovalMarginWeight uint64                `json:"min_approval_margin_weight,omitempty"`
	TieBreak                nex.TieBreakPolicy    `json:"tie_break,omitempty"`
}

// PromoteAccord offline-verifies a terminal decided public brainstorm Accord (Stage 1)
// via nex.VerifyV3AccordBundle, freezes 1..32 canonical options with deterministic top_k
// tie-breaking, commits Stage-1 lineage into Stage-2 PolicyHash, forces
// AllowProposals=false, atomically carries over or clears coupled guards/roles/bindings,
// and opens the Stage-2 Accord (default: two_phase_sealed). Coordinator-only.
func (m *Manager) PromoteAccord(_ context.Context, swarmID, callerConvID string, req PromoteAccordRequest) (*AccordRecord, error) {
	swarmID = nonEmpty(swarmID, req.SwarmID)
	callerConvID = nonEmpty(callerConvID, req.CallerConvID)
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may promote an Accord")
	}
	sourceGateID := sanitizeName(req.SourceGateID)
	targetGateID := sanitizeName(req.TargetGateID)
	if sourceGateID == "" || targetGateID == "" {
		return nil, errors.New("source_gate_id and target_gate_id are required")
	}
	if sourceGateID == targetGateID {
		return nil, fmt.Errorf("target_gate_id %q must differ from source_gate_id", targetGateID)
	}
	if req.TopK < 0 {
		return nil, fmt.Errorf("top_k must be >= 0 (got %d)", req.TopK)
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for PromoteAccord(%q): %w", sourceGateID, sErr)
	}

	ls.mu.RLock()
	src, ok := ls.aggregate.Accords().Lookup(sourceGateID)
	if !ok || src == nil {
		ls.mu.RUnlock()
		releaseStores()
		return nil, fmt.Errorf("source accord %q not found", sourceGateID)
	}
	if ls.aggregate.Accords().Has(targetGateID) {
		ls.mu.RUnlock()
		releaseStores()
		return nil, fmt.Errorf("target accord gate %q already exists", targetGateID)
	}
	if src.Privacy != nex.BallotPrivacyPublic {
		priv := src.Privacy
		ls.mu.RUnlock()
		releaseStores()
		return nil, fmt.Errorf("source accord %q must be a public Accord (got privacy=%s)", sourceGateID, priv)
	}
	srcIsTieDeadlock := src.Phase == nex.AccordPhaseDeadlocked && src.Outcome != nil && src.Outcome.DeadlockReason == nex.DeadlockTie
	if src.Phase != nex.AccordPhaseDecided && !srcIsTieDeadlock {
		ph := src.Phase
		var dlReason nex.DeadlockReason
		if src.Outcome != nil {
			dlReason = src.Outcome.DeadlockReason
		}
		ls.mu.RUnlock()
		releaseStores()
		if dlReason != "" {
			return nil, fmt.Errorf("source accord %q must be terminal decided or deadlocked(unbroken_tie) before promotion (got phase=%s reason=%s)", sourceGateID, ph, dlReason)
		}
		return nil, fmt.Errorf("source accord %q must be terminal decided or deadlocked(unbroken_tie) before promotion (got phase=%s)", sourceGateID, ph)
	}
	srcAccordID := src.AccordID
	srcHead := src.Head
	srcPurpose := src.Purpose
	srcDomain := src.Domain
	srcEvidenceTasks := slices.Clone(src.EvidenceTasks)
	srcMandatoryRoles := slices.Clone(src.MandatoryRoles)
	srcWeights := make(map[string]uint64, len(src.Weights))
	for k, v := range src.Weights {
		srcWeights[k] = v
	}
	srcVoterRoles := make(map[string][]string, len(src.VoterRoles))
	for k, v := range src.VoterRoles {
		srcVoterRoles[k] = slices.Clone(v)
	}
	var activeSrcVoters []string
	for _, vn := range src.Voters {
		if vn == "" || vn == RoleCoordinator || slices.Contains(activeSrcVoters, vn) {
			continue
		}
		if mem := ls.aggregate.Member(vn); mem != nil && mem.State != MemberStateKilled {
			activeSrcVoters = append(activeSrcVoters, vn)
			if len(activeSrcVoters) >= maxAccordVoters {
				break
			}
		}
	}
	ls.mu.RUnlock()

	// Offline verify Stage-1 V3 bundle completely outside ls.mu before trusting its options/outcome.
	srcBundle, err := stores.Accords.ExportBundle(srcAccordID)
	releaseStores()
	if err != nil {
		return nil, fmt.Errorf("export source accord %q bundle: %w", sourceGateID, err)
	}
	verifiedView, err := VerifyV3AccordBundleCached(DefaultProofCache(), srcBundle, srcAccordID, srcHead, nex.TrustedSoDContextV3{})
	if err != nil {
		return nil, fmt.Errorf("offline verify source accord %q failed: %w", sourceGateID, err)
	}
	if verifiedView.Privacy != nex.BallotPrivacyPublic || srcBundle.Public == nil {
		return nil, fmt.Errorf("verified source accord %q is not public (got %s)", sourceGateID, verifiedView.Privacy)
	}
	verifiedIsTieDeadlock := verifiedView.Phase == nex.AccordPhaseDeadlocked &&
		verifiedView.Decision.DeadlockReason == nex.DeadlockTie
	srcOutcome := srcBundle.Public.Outcome
	if (verifiedView.Phase != nex.AccordPhaseDecided && !verifiedIsTieDeadlock) || srcOutcome == nil {
		return nil, fmt.Errorf("verified source accord %q is not terminal decided or deadlocked(unbroken_tie) (phase=%s)", sourceGateID, verifiedView.Phase)
	}
	srcOutcomeHash := srcOutcome.OutcomeHash
	if !isHex64(srcOutcomeHash) {
		srcOutcomeHash = nex.Hash(*publicV3OutcomeToModel(srcOutcome, 0))
	}

	var rawOpts []nex.AccordOption
	if srcBundle.Public.Freeze != nil && len(srcBundle.Public.Freeze.Options) > 0 {
		rawOpts = srcBundle.Public.Freeze.Options
	} else {
		rawOpts = slices.Clone(srcBundle.Public.Spec.GenesisOptions)
		for _, prop := range srcBundle.Public.Proposals {
			rawOpts = append(rawOpts, prop.Option)
		}
	}
	optByID := make(map[string]nex.AccordOption, len(rawOpts))
	for _, opt := range rawOpts {
		optByID[opt.ID] = opt
	}
	tallyByID := make(map[string]nex.OptionTally, len(verifiedView.Decision.Tallies))
	for _, tl := range verifiedView.Decision.Tallies {
		tallyByID[tl.OptionID] = tl
	}

	var frozenOpts []nex.AccordOption
	if len(req.OptionIDs) > 0 {
		seen := make(map[string]bool, len(req.OptionIDs))
		for _, rawID := range req.OptionIDs {
			oid := sanitizeName(rawID)
			if oid == "" || seen[oid] {
				continue
			}
			opt, exists := optByID[oid]
			if !exists {
				return nil, fmt.Errorf("requested option %q not found in verified source accord %q", rawID, sourceGateID)
			}
			seen[oid] = true
			frozenOpts = append(frozenOpts, opt)
		}
		if len(frozenOpts) == 0 {
			return nil, errors.New("option_ids resolved to zero valid options")
		}
		if len(frozenOpts) > maxAccordOptions {
			return nil, fmt.Errorf("cannot promote more than %d options (got %d)", maxAccordOptions, len(frozenOpts))
		}
	} else {
		tiedSet := make(map[string]bool, len(verifiedView.Decision.TiedOptionIDs))
		for _, tid := range verifiedView.Decision.TiedOptionIDs {
			if tid != "" {
				tiedSet[tid] = true
			}
		}
		candidates := append([]nex.AccordOption(nil), rawOpts...)
		winnerID := verifiedView.Decision.WinningOptionID
		slices.SortFunc(candidates, func(a, b nex.AccordOption) int {
			aWin := a.ID == winnerID
			bWin := b.ID == winnerID
			if aWin != bWin {
				if aWin {
					return -1
				}
				return 1
			}
			aTied := tiedSet[a.ID]
			bTied := tiedSet[b.ID]
			if aTied != bTied {
				if aTied {
					return -1
				}
				return 1
			}
			ta := tallyByID[a.ID]
			tb := tallyByID[b.ID]
			if ta.Eligible != tb.Eligible {
				if ta.Eligible {
					return -1
				}
				return 1
			}
			if ta.ApproveWeight != tb.ApproveWeight {
				if ta.ApproveWeight > tb.ApproveWeight {
					return -1
				}
				return 1
			}
			if ta.ApproveCount != tb.ApproveCount {
				if ta.ApproveCount > tb.ApproveCount {
					return -1
				}
				return 1
			}
			if ta.DissentWeight != tb.DissentWeight {
				if ta.DissentWeight < tb.DissentWeight {
					return -1
				}
				return 1
			}
			if ta.DissentCount != tb.DissentCount {
				if ta.DissentCount < tb.DissentCount {
					return -1
				}
				return 1
			}
			if a.Priority != b.Priority {
				if a.Priority < b.Priority {
					return -1
				}
				return 1
			}
			return strings.Compare(a.ID, b.ID)
		})
		if verifiedIsTieDeadlock && req.TopK == 0 && len(tiedSet) > 0 {
			var tiedFinalists []nex.AccordOption
			for _, c := range candidates {
				if tiedSet[c.ID] {
					tiedFinalists = append(tiedFinalists, c)
					if len(tiedFinalists) >= maxAccordOptions {
						break
					}
				}
			}
			if len(tiedFinalists) > 0 {
				frozenOpts = tiedFinalists
			}
		}
		if len(frozenOpts) == 0 {
			limit := len(candidates)
			if req.TopK > 0 && req.TopK < limit {
				limit = req.TopK
			}
			if limit > maxAccordOptions {
				limit = maxAccordOptions
			}
			if limit == 0 {
				return nil, fmt.Errorf("source accord %q has zero options to promote", sourceGateID)
			}
			frozenOpts = candidates[:limit]
		}
	}

	frozenIDs := make([]string, len(frozenOpts))
	stage2Specs := make([]AccordOptionSpec, len(frozenOpts))
	stage2Bindings := make(map[string]nex.OptionBinding, len(frozenOpts))
	var stage2Guards map[string]nex.OptionGuard
	var stage2ExtraRoles map[string][]nex.RoleRequirement
	if req.CarryGuards {
		stage2Guards = make(map[string]nex.OptionGuard, len(frozenOpts))
		stage2ExtraRoles = make(map[string][]nex.RoleRequirement, len(frozenOpts))
	}

	for i, opt := range frozenOpts {
		frozenIDs[i] = opt.ID
		disp := opt.Binding.Disposition
		if disp == "" {
			disp = mapDisposition(opt.ID)
		}
		// Map ONLY real nex.AccordOption fields (no Description field exists on nex.AccordOption).
		stage2Specs[i] = AccordOptionSpec{
			ID:          opt.ID,
			Title:       opt.Title,
			Disposition: disp,
		}
		stage1MetaDigest := v3.ComputePromotedOptionMetaDigest(srcAccordID, srcHead, opt.ID, opt.Title, opt.Priority)
		if req.CarryGuards {
			if len(opt.Guard.AllOf) > 0 || len(opt.Guard.AnyOf) > 0 {
				stage2Guards[opt.ID] = nex.OptionGuard{
					AllOf: slices.Clone(opt.Guard.AllOf),
					AnyOf: slices.Clone(opt.Guard.AnyOf),
				}
			}
			if len(opt.ExtraMandatoryRoles) > 0 {
				stage2ExtraRoles[opt.ID] = slices.Clone(opt.ExtraMandatoryRoles)
			}
			bCopy := opt.Binding
			if bCopy.Kind == "" {
				bCopy = nex.OptionBinding{
					Kind:           nex.BindingDisposition,
					Disposition:    disp,
					ActionHash:     nex.Hash(targetGateID + ":" + opt.ID),
					ParametersHash: stage1MetaDigest,
				}
			}
			stage2Bindings[opt.ID] = bCopy
		} else {
			// Clear coupled guards/extra roles/bindings atomically; emit clean BindingDisposition
			// committing Stage-1 option metadata digest in ParametersHash.
			stage2Bindings[opt.ID] = nex.OptionBinding{
				Kind:           nex.BindingDisposition,
				Disposition:    disp,
				ActionHash:     nex.Hash(targetGateID + ":" + opt.ID),
				ParametersHash: stage1MetaDigest,
			}
		}
	}

	// Atomically carry over or clear EvidenceTasks / MandatoryRoles / VoterRoles.
	var evidenceTasks []string
	var mandatoryRoles []nex.RoleRequirement
	voterRoles := req.VoterRoles
	if req.CarryGuards {
		seenEv := make(map[string]bool)
		for _, tn := range append(slices.Clone(srcEvidenceTasks), req.EvidenceTasks...) {
			clean := sanitizeName(tn)
			if clean != "" && !seenEv[clean] {
				seenEv[clean] = true
				evidenceTasks = append(evidenceTasks, clean)
			}
		}
		if len(req.MandatoryRoles) > 0 {
			mandatoryRoles = req.MandatoryRoles
		} else {
			mandatoryRoles = srcMandatoryRoles
		}
		if len(voterRoles) == 0 && len(srcVoterRoles) > 0 {
			voterRoles = srcVoterRoles
		}
	} else {
		evidenceTasks = slices.Clone(req.EvidenceTasks)
		mandatoryRoles = slices.Clone(req.MandatoryRoles)
	}

	privacy := req.Privacy
	if privacy == "" {
		privacy = BallotPrivacyTwoPhaseSealed
	}
	if privacy == nex.BallotPrivacy("sealed_paillier") {
		return nil, fmt.Errorf("%w: sealed_paillier promotion is retired; use two_phase_sealed or threshold_paillier", custody.ErrUnsupportedPrivacyMode)
	}
	voters := slices.Clone(req.Voters)
	if len(voters) == 0 && len(req.SubcommitteeMembers) == 0 && len(req.DeriveFromTasks) == 0 {
		voters = activeSrcVoters
	}
	weights := req.Weights
	if len(weights) == 0 && len(srcWeights) > 0 && len(req.Voters) == 0 && len(req.SubcommitteeMembers) == 0 && len(req.DeriveFromTasks) == 0 {
		weights = srcWeights
	}
	minAppW := req.MinApprovalW
	if minAppW == 0 && req.Threshold > 0 {
		minAppW = req.Threshold
	}
	domain := nonEmpty(req.Domain, srcDomain)
	purpose := nonEmpty(req.Purpose, nonEmpty(req.Title, fmt.Sprintf("Stage-2 promoted decision from %q: %s", sourceGateID, srcPurpose)))
	policyHash := ComputeAccordPromotionPolicyHash(srcAccordID, srcHead, srcOutcomeHash, frozenIDs)

	openReq := OpenAccordRequest{
		SwarmID:                 swarmID,
		CallerConvID:            callerConvID,
		GateID:                  targetGateID,
		Purpose:                 purpose,
		Domain:                  domain,
		Privacy:                 privacy,
		BallotMode:              req.BallotMode,
		AllowProposals:          false, // Mandatory for Stage-2 promoted & two_phase_sealed Accords.
		AllowVeto:               req.AllowVeto,
		VetoOverridable:         req.VetoOverridable,
		OverrideWeight:          req.OverrideWeight,
		VetoAllowedRoles:        req.VetoAllowedRoles,
		VetoRequireEvidence:     req.VetoRequireEvidence,
		MaxVetoesPerActor:       req.MaxVetoesPerActor,
		AutoResolve:             req.AutoResolve,
		Voters:                  voters,
		SubcommitteeMembers:     req.SubcommitteeMembers,
		DeriveFromTasks:         req.DeriveFromTasks,
		RevealRationaleAuthors:  req.RevealRationaleAuthors,
		Weights:                 weights,
		VoterRoles:              voterRoles,
		MandatoryRoles:          mandatoryRoles,
		EvidenceTasks:           evidenceTasks,
		Options:                 stage2Specs,
		OptionGuards:            stage2Guards,
		OptionBindings:          stage2Bindings,
		OptionExtraRoles:        stage2ExtraRoles,
		Quorum:                  req.Quorum,
		MinParticipationWeight:  req.MinParticipationWeight,
		MinApprovalCount:        req.MinApprovalCount,
		MinApprovalW:            minAppW,
		MinApprovalMarginWeight: req.MinApprovalMarginWeight,
		TieBreak:                req.TieBreak,
		policyHashOverride:      policyHash,
		promotedFromGateID:      sourceGateID,
		promotedFromAccordID:    srcAccordID,
		promotedFromHead:        srcHead,
		promotedFromOutcomeHash: srcOutcomeHash,
	}
	return m.openAccordInternal(openReq)
}
