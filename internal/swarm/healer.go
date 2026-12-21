package swarm

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	healerActionSignatureDomain   = "healer-action"
	defaultHealerMinWitnessStall  = 90 * time.Second
)

// HealerActionReceipt is a domain-separated Ed25519-signed audit record emitted
// on the Commitment Plane whenever a RoleHealer (or @coordinator) executes an
// attenuated recovery verb (swap_stalled_witness or break_review_pin_livelock).
type HealerActionReceipt struct {
	Action             string    `json:"action"`
	SwarmID            string    `json:"swarm_id"`
	TaskName           string    `json:"task_name"`
	PriorGeneration    uint64    `json:"prior_generation,omitempty"`
	Generation         uint64    `json:"generation,omitempty"`
	Actor              string    `json:"actor"`
	ActorPublicID      string    `json:"actor_public_id"`
	StalledWitness     string    `json:"stalled_witness,omitempty"`
	ReplacementWitness string    `json:"replacement_witness,omitempty"`
	StalledSeconds     int64     `json:"stalled_seconds,omitempty"`
	DroppedPaths       []string  `json:"dropped_paths,omitempty"`
	UnblockedWriters   []string  `json:"unblocked_writers,omitempty"`
	Reason             string    `json:"reason"`
	Timestamp          time.Time `json:"timestamp"`
	SignatureHex       string    `json:"signature_hex,omitempty"`
	ReceiptHash        string    `json:"receipt_hash,omitempty"`
}

// VerifyHealerActionReceipt verifies the Ed25519 signature and receipt hash offline.
func VerifyHealerActionReceipt(pub nex.Public, r HealerActionReceipt) bool {
	if strings.TrimSpace(r.SignatureHex) == "" || pub.ID() == "" || pub.ID() != r.ActorPublicID {
		return false
	}
	sig, err := hex.DecodeString(strings.TrimSpace(r.SignatureHex))
	if err != nil || len(sig) == 0 {
		return false
	}
	unsigned := r
	unsigned.SignatureHex, unsigned.ReceiptHash = "", ""
	if err := nex.Verify(pub, healerActionSignatureDomain, unsigned, sig); err != nil {
		return false
	}
	if r.ReceiptHash != "" {
		withSig := unsigned
		withSig.SignatureHex = r.SignatureHex
		if nex.Hash(withSig) != r.ReceiptHash {
			return false
		}
	}
	return true
}

func signHealerReceipt(vault *KeyVault, actorName string, r HealerActionReceipt) (HealerActionReceipt, error) {
	if vault == nil {
		return HealerActionReceipt{}, errors.New("healer action signing vault unavailable")
	}
	pub, ok, err := vault.PublicKey(actorName)
	if err != nil || !ok {
		return HealerActionReceipt{}, fmt.Errorf("signing key missing for @%s", actorName)
	}
	unsigned := r
	unsigned.ActorPublicID, unsigned.SignatureHex, unsigned.ReceiptHash = pub.ID(), "", ""
	sig, err := vault.SignDomain(actorName, healerActionSignatureDomain, unsigned)
	if err != nil {
		return HealerActionReceipt{}, fmt.Errorf("sign healer receipt for @%s: %w", actorName, err)
	}
	signed := unsigned
	signed.SignatureHex = hex.EncodeToString(sig)
	signed.ReceiptHash = nex.Hash(signed)
	return signed, nil
}

type SwapStalledWitnessRequest struct {
	SwarmID            string                         `json:"swarm_id"`
	CallerConvID       string                         `json:"caller_conv_id"`
	TaskName           string                         `json:"task_name"`
	StalledWitness     string                         `json:"stalled_witness"`
	ReplacementWitness string                         `json:"replacement_witness,omitempty"`
	Reason             string                         `json:"reason,omitempty"`
	InPlaceSlot        bool                           `json:"in_place_slot,omitempty"`
	ReasonCode         nex.AssignmentTransitionReason `json:"reason_code,omitempty"`
	EvidenceRef        string                         `json:"evidence_ref,omitempty"`
}

type SwapStalledWitnessResult struct {
	Task               *TaskRecord         `json:"task"`
	StalledWitness     string              `json:"stalled_witness"`
	ReplacementWitness string              `json:"replacement_witness"`
	PriorGeneration    uint64              `json:"prior_generation"`
	NewGeneration      uint64              `json:"new_generation"`
	StalledSeconds     int64               `json:"stalled_seconds"`
	Receipt            HealerActionReceipt `json:"receipt"`
}

type BreakReviewPinLivelockRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	TaskName     string `json:"task_name"`
	Reason       string `json:"reason,omitempty"`
}

type BreakReviewPinLivelockResult struct {
	Task             *TaskRecord         `json:"task"`
	DroppedPaths     []string            `json:"dropped_paths"`
	UnblockedWriters []string            `json:"unblocked_writers,omitempty"`
	AffectedSwarms   []string            `json:"affected_swarms,omitempty"`
	Receipt          HealerActionReceipt `json:"receipt"`
}

func memberEffectiveFamily(mem *MemberRecord) string {
	if mem == nil {
		return ""
	}
	if fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily)); fam != "" {
		return fam
	}
	return inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
}

func taskReportedAge(rec *TaskRecord, now time.Time) time.Duration {
	ref := rec.UpdatedAt
	if rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
		ref = *rec.ReportedAt
	}
	return now.Sub(ref)
}

func (m *Manager) resolveHealerOrCoordinator(swarmID, callerConvID string) (*liveSwarm, string, string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, "", "", errors.New("caller_conv_id is required for healer recovery actions")
	}
	if ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID); err == nil {
		ls.mu.RLock()
		mem := ls.aggregate.Member(caller)
		role, killed := "", false
		if mem != nil {
			role, killed = mem.Role, mem.State == MemberStateKilled
		}
		ls.mu.RUnlock()
		if killed {
			return nil, "", "", fmt.Errorf("caller @%s is killed", caller)
		}
		if role == RoleHealer || role == RoleCoordinator {
			return ls, caller, caller, nil
		}
		if m.isCoordinatorOrAncestor(ls, callerConvID) {
			return ls, caller, RoleCoordinator, nil
		}
		return nil, "", "", fmt.Errorf("only healer or coordinator may invoke attenuated recovery actions (caller=@%s role=%q)", caller, role)
	}
	if strings.TrimSpace(swarmID) == "" {
		return nil, "", "", errors.New("swarm_id is required when invoking healer actions as ancestor coordinator")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, "", "", err
	}
	if !m.isCoordinatorOrAncestor(ls, callerConvID) {
		return nil, "", "", fmt.Errorf("caller %q is not authorized as healer or coordinator for swarm %q", callerConvID, swarmID)
	}
	return ls, RoleCoordinator, RoleCoordinator, nil
}

type healerActorPair struct {
	name  string
	vault *KeyVault
	pub   nex.Public
}

type healerSwapPlan struct {
	opTok                               uint64
	opOwned                             bool
	newWitnessList                      []string
	replacementName                     string
	stalledSec                          int64
	now                                 time.Time
	coordID, workerID                   nex.Identity
	coordPub, workerPub, swapDeciderPub nex.Public
	callerVault, vault                  *KeyVault
	artsStore                           *ArtifactStore
	participants                        []nex.Public
	admitActors                         []healerActorPair
	witnessMeta                         [][2]string // {name, pubID}
	reqWitnessPubIDs                    []string
	oldGen, nextGen                     uint64
	oldProtoID                          string
	oldLease                            nex.TaskLease
	oldReturnByH                        uint64
	oldHead                             string
	oldStatus                           string
	goalID, swarmID                     string
	taskID, scope                       string
	purpose, assignee                   string
	dissentPolicy                       string
	artifactsCopy                       map[string]nex.ArtifactRef
	outputsCopy                         []string
	pinnedDepsCopy                      []nex.TaskDependency
	reportSummary                       string
	methodHash                          string
	reportOutcome                       nex.WorkOutcome
	newH, workBy                        uint64
	returnBy, leaseUntil                uint64
	swapParentLease                     *nex.ParentLeaseRef
	swapEnvelope                        *nex.AttenuatedEnvelope
}

func validateReplacementWitnessLocked(ls *liveSwarm, rec *TaskRecord, taskName, stalledWitness string, assigneeMem *MemberRecord, oldFam, assigneeFam string, otherFams map[string]bool, cand *MemberRecord) error {
	if cand == nil || cand.State == MemberStateKilled {
		return errors.New("replacement witness is not an active swarm member")
	}
	if cand.Role != RoleVerifier {
		return fmt.Errorf("nexum independence violation: replacement @%s has role %q (must be verifier)", cand.Name, cand.Role)
	}
	if cand.Name == stalledWitness {
		return fmt.Errorf("replacement witness @%s must differ from stalled witness", cand.Name)
	}
	if slices.Contains(rec.RequiredWitnesses, cand.Name) {
		return fmt.Errorf("replacement witness @%s is already assigned to task %q", cand.Name, taskName)
	}
	if !ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ConversationID, assigneeMem) {
		return fmt.Errorf("nexum independence violation: replacement witness @%s fails cross-tree witness disjointness on task %q", cand.Name, taskName)
	}
	if ls.aggregate.RequireStrictCrossFamily() {
		if cand.FallbackFrom3P {
			return fmt.Errorf("strict cross-family violation: replacement witness @%s is a 3P-exhausted fallback verifier", cand.Name)
		}
		candFam := memberEffectiveFamily(cand)
		if oldFam != "" && oldFam != "other" && !otherFams[oldFam] && candFam != oldFam {
			return fmt.Errorf("strict cross-family violation: replacing sole %s witness @%s requires %s verifier, got @%s (%s)",
				oldFam, stalledWitness, oldFam, cand.Name, nonEmpty(candFam, "unknown"))
		}
		if len(rec.RequiredWitnesses) == 1 && assigneeFam != "" && assigneeFam != "other" && candFam == assigneeFam {
			return fmt.Errorf("strict cross-family violation: replacement witness @%s (%s) matches assignee @%s family (%s)",
				cand.Name, candFam, assigneeMem.Name, assigneeFam)
		}
	}
	return nil
}

func (m *Manager) prepareSwapStalledWitness(ls *liveSwarm, signActor, rawTaskName, taskName, stalledWitness, explicitReplacement string) (*healerSwapPlan, error) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return nil, fmt.Errorf("swarm %q is not active", ls.swarmID)
	}
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		return nil, fmt.Errorf("task %q not found in swarm %q", rawTaskName, ls.aggregate.SwarmID())
	}
	if rec.Status != TaskStatusReported && rec.Status != TaskStatusReviewed {
		return nil, fmt.Errorf("task %q is not awaiting witness review (status=%s)", taskName, rec.Status)
	}
	if !slices.Contains(rec.RequiredWitnesses, stalledWitness) {
		return nil, fmt.Errorf("@%s is not a required witness on task %q (witnesses=%v)", stalledWitness, taskName, rec.RequiredWitnesses)
	}
	if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == stalledWitness }) {
		return nil, fmt.Errorf("witness @%s already submitted a review for task %q (gen %d)", stalledWitness, taskName, rec.Generation)
	}
	if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent }) {
		return nil, fmt.Errorf("cannot swap stalled witness on task %q (gen %d): an existing witness review already recorded dissent (resolve or reject instead)", taskName, rec.Generation)
	}
	now := m.nowForLineage().UTC()
	stalledFor := taskReportedAge(rec, now)
	if stalledFor <= defaultHealerMinWitnessStall {
		return nil, fmt.Errorf("kernel stall guard: witness @%s on task %q has been pending for %s (requires strictly > %s)",
			stalledWitness, taskName, stalledFor.Truncate(time.Second), defaultHealerMinWitnessStall)
	}
	assigneeMem := ls.aggregate.Member(rec.Assignee)
	if assigneeMem == nil {
		return nil, fmt.Errorf("assignee @%s for task %q missing", rec.Assignee, taskName)
	}
	// A witness swap issues a fresh lease to the existing assignee.
	if err := m.checkObligationLocked(ls, assigneeMem, rec); err != nil {
		return nil, err
	}
	if err := guideTaskClaimError(assigneeMem, rec); err != nil {
		return nil, err
	}
	oldFam, assigneeFam := memberEffectiveFamily(ls.aggregate.Member(stalledWitness)), memberEffectiveFamily(assigneeMem)
	otherFams := make(map[string]bool)
	for _, wn := range rec.RequiredWitnesses {
		if wn != stalledWitness {
			if f := memberEffectiveFamily(ls.aggregate.Member(wn)); f != "" && f != "other" {
				otherFams[f] = true
			}
		}
	}
	var replacementMem *MemberRecord
	var selectedPoolPV *poolVerifierInfo
	if explicitReplacement != "" {
		cand := ls.aggregate.Member(explicitReplacement)
		if cand == nil {
			return nil, fmt.Errorf("replacement witness @%s not found in swarm %q", explicitReplacement, ls.aggregate.SwarmID())
		}
		if err := validateReplacementWitnessLocked(ls, rec, taskName, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, cand); err != nil {
			return nil, err
		}
		replacementMem = cand
	} else {
		var cands []*MemberRecord
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled &&
				validateReplacementWitnessLocked(ls, rec, taskName, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, mem) == nil {
				cands = append(cands, mem)
			}
		}
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].NeedsRotation != cands[j].NeedsRotation {
				return !cands[i].NeedsRotation
			}
			sameI := oldFam != "" && oldFam != "other" && memberEffectiveFamily(cands[i]) == oldFam
			sameJ := oldFam != "" && oldFam != "other" && memberEffectiveFamily(cands[j]) == oldFam
			if sameI != sameJ {
				return sameI
			}
			if cands[i].ReviewsCompleted != cands[j].ReviewsCompleted {
				return cands[i].ReviewsCompleted < cands[j].ReviewsCompleted
			}
			return cands[i].Name < cands[j].Name
		})
		if len(cands) > 0 {
			replacementMem = cands[0]
		} else if lin := ls.aggregate.Lineage(); lin != nil && ls.treeTracker != nil && lin.VerifierPoolSwarmID != "" {
			selectedPoolPV = m.selectPoolReplacementForSwapLocked(ls, lin.VerifierPoolSwarmID, rec, taskName, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams)
		}
		if replacementMem == nil && selectedPoolPV == nil {
			return nil, fmt.Errorf("no eligible independent replacement verifier available for task %q (require_strict_cross_family=%t)", taskName, ls.aggregate.RequireStrictCrossFamily())
		}
	}
	if rec.Lease == nil {
		return nil, fmt.Errorf("task %q has no active Nexum TaskLease", taskName)
	}
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		return nil, opErr
	}
	abort := func(err error) (*healerSwapPlan, error) {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		return nil, err
	}
	if replacementMem == nil && selectedPoolPV != nil {
		enrolled, enrollErr := m.enrollPoolReplacementForSwapLocked(ls, *selectedPoolPV, rec.Name, now)
		if enrollErr != nil {
			return abort(enrollErr)
		}
		replacementMem = enrolled
	}

	newWitnessList := make([]string, len(rec.RequiredWitnesses))
	for i, wn := range rec.RequiredWitnesses {
		if wn == stalledWitness {
			newWitnessList[i] = replacementMem.Name
		} else {
			newWitnessList[i] = wn
		}
	}
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return abort(errors.New("coordinator identity missing"))
	}
	workerID, workerPub, ok, err := ls.vault.Identity(rec.Assignee)
	if err != nil || !ok {
		return abort(fmt.Errorf("worker @%s identity missing", rec.Assignee))
	}
	if m.hasObligationsLocked(ls) && workerPub.ID() != assigneeMem.PublicID {
		return abort(errors.New("obligation worker identity does not match vault"))
	}
	participants := []nex.Public{coordPub, workerPub}
	admitActors := []healerActorPair{{RoleCoordinator, ls.vault, coordPub}, {rec.Assignee, ls.vault, workerPub}}
	var witnessMeta [][2]string
	var reqWitnessPubIDs []string
	for _, wn := range newWitnessList {
		wVault := ls.memberVaultLocked(wn)
		if wVault == nil {
			return abort(fmt.Errorf("witness @%s keyvault missing", wn))
		}
		wPub, wOK, wErr := wVault.PublicKey(wn)
		if wErr != nil || !wOK {
			return abort(fmt.Errorf("witness @%s identity missing", wn))
		}
		reqWitnessPubIDs = append(reqWitnessPubIDs, wPub.ID())
		witnessMeta = append(witnessMeta, [2]string{wn, wPub.ID()})
		if wn != RoleCoordinator {
			participants = append(participants, wPub)
			admitActors = append(admitActors, healerActorPair{wn, wVault, wPub})
		}
	}
	oldLease := *rec.Lease
	swapParentLease, swapEnvelope := cloneNexParentLeaseRef(oldLease.ParentLease), cloneNexAttenuatedEnvelope(oldLease.Envelope)
	var swapDeciderPub nex.Public
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), swapParentLease != nil) {
		_, dPub, dErr := ls.vault.EnsureIdentity(subleaseDeciderVaultKey)
		if dErr != nil {
			return abort(fmt.Errorf("ensure sublease decider identity for witness swap: %w", dErr))
		}
		swapDeciderPub = dPub
		participants = append(participants, dPub)
		admitActors = append(admitActors, healerActorPair{subleaseDeciderVaultKey, ls.vault, dPub})
	}

	dissentPolicy := nonEmpty(rec.DissentPolicy, "block")
	if !rec.DissentPolicyExplicit && dissentPolicy == "block" && len(reqWitnessPubIDs) >= 2 {
		dissentPolicy = "block_fast"
	}
	newH := max(ls.aggregate.Height(), rec.ReturnByHeight+2)
	if ls.aggregate.Height() > rec.ReturnByHeight {
		newH = ls.aggregate.Height()
	}
	ls.aggregate.AdvanceCommitmentHeight(newH + 2)
	return &healerSwapPlan{
		opTok: opTok, opOwned: opOwned, newWitnessList: newWitnessList, replacementName: replacementMem.Name,
		stalledSec: int64(stalledFor / time.Second), now: now,
		coordID: coordID, workerID: workerID, coordPub: coordPub, workerPub: workerPub, swapDeciderPub: swapDeciderPub,
		callerVault: cmp.Or(ls.memberVaultLocked(signActor), ls.vault), vault: ls.vault, artsStore: ls.artifacts,
		participants: participants, admitActors: admitActors, witnessMeta: witnessMeta, reqWitnessPubIDs: reqWitnessPubIDs,
		oldGen: rec.Generation, nextGen: rec.Generation + 1, oldProtoID: rec.ProtocolID, oldLease: oldLease,
		oldReturnByH: rec.ReturnByHeight, oldHead: rec.ProtocolHead, oldStatus: rec.Status,
		goalID: ls.aggregate.NexumGoalID(), swarmID: ls.aggregate.SwarmID(), taskID: rec.TaskID, scope: rec.Scope,
		purpose: rec.Purpose, assignee: rec.Assignee, dissentPolicy: dissentPolicy,
		artifactsCopy: maps.Clone(rec.Artifacts), outputsCopy: slices.Clone(rec.Outputs), pinnedDepsCopy: slices.Clone(rec.PinnedDeps),
		methodHash:    taskMethod(rec).hash(),
		reportSummary: rec.ReportSummary, reportOutcome: cmp.Or(rec.ReportOutcome, nex.WorkCompleted),
		newH: newH, workBy: newH + 10000, returnBy: newH + 20000, leaseUntil: newH + 25000,
		swapParentLease: swapParentLease, swapEnvelope: swapEnvelope,
	}, nil
}

func buildSwapProtocolSpecV3(protocolID, taskName string, p *healerSwapPlan, taskSpec nex.TaskSpec) (nex.ProtocolSpecV3, error) {
	seenID := make(map[string]bool, len(p.participants)+2)
	participants := make([]nex.Public, 0, len(p.participants)+2)
	for _, part := range p.participants {
		if len(part.Signing) == 0 {
			continue
		}
		if id := part.ID(); !seenID[id] {
			seenID[id] = true
			participants = append(participants, part)
		}
	}
	var quorum *nex.WitnessQuorum
	if len(p.reqWitnessPubIDs) > 0 {
		reqM := len(p.reqWitnessPubIDs)
		if p.dissentPolicy == "majority" {
			reqM = (len(p.reqWitnessPubIDs) / 2) + 1
		}
		quorum = &nex.WitnessQuorum{
			RequiredM: reqM,
			TotalN:    len(p.reqWitnessPubIDs),
		}
	}
	deciderID := p.coordPub.ID()
	if len(p.swapDeciderPub.Signing) > 0 {
		deciderID = p.swapDeciderPub.ID()
	}
	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protocolID,
		Nonce:        sanitizeName(fmt.Sprintf("%s-g%d", taskName, p.nextGen)),
		Purpose:      taskSpec.Purpose,
		Participants: participants,
		Stages: []nex.StageSpec{
			{
				ID:               "work",
				Name:             taskSpec.Purpose,
				Kind:             nex.StageKindWork,
				Entry:            true,
				Terminal:         true,
				Quorum:           quorum,
				AllowedWorkers:   []string{p.workerPub.ID()},
				AllowedWitnesses: slices.Clone(p.reqWitnessPubIDs),
				AllowedDeciders:  []string{deciderID},
			},
		},
	}
	if err := spec.Validate(); err != nil {
		return nex.ProtocolSpecV3{}, err
	}
	return spec, nil
}

func swapWitnessTransition(p *healerSwapPlan, stage lifecycle.WitnessSwapStage, lease *nex.TaskLease, head string, attemptH uint64) lifecycle.WitnessSwapTransition {
	return lifecycle.WitnessSwapTransition{Expected: lifecycle.TaskVersion{Generation: p.oldGen, ProtocolHead: p.oldHead, Status: p.oldStatus}, TaskID: p.taskID, Stage: stage,
		Lease: lease, ProtocolHead: head, DissentPolicy: p.dissentPolicy, Witnesses: slices.Clone(p.newWitnessList), AttemptHeight: attemptH,
		WorkByHeight: p.workBy, ReturnByHeight: p.returnBy, Now: p.now}
}

func (m *Manager) selectPoolReplacementForSwapLocked(ls *liveSwarm, poolSwarmID string, rec *TaskRecord, taskName, stalledWitness string, assigneeMem *MemberRecord, oldFam, assigneeFam string, otherFams map[string]bool) *poolVerifierInfo {
	poolList := ls.treeTracker.ListPoolVerifiers(poolSwarmID)
	var eligible []poolVerifierInfo
	for _, pv := range poolList {
		if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
			continue
		}
		cand := &MemberRecord{
			Name:             pv.Name,
			Role:             RoleVerifier,
			PublicID:         pv.PublicID,
			ConversationID:   pv.ConvID,
			ForkRootConvID:   pv.ForkRootConvID,
			ForkSourceConvID: pv.ForkSourceConvID,
			ModelFamily:      pv.ModelFamily,
			ModelLabel:       pv.ModelLabel,
			ModelEnum:        pv.ModelEnum,
			ModelRequested:   pv.ModelRequested,
			State:            MemberStateWaiting,
		}
		if validateReplacementWitnessLocked(ls, rec, taskName, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, cand) != nil {
			continue
		}
		eligible = append(eligible, pv)
	}
	if len(eligible) == 0 {
		return nil
	}
	unitKey := ls.aggregate.SwarmID() + ":" + rec.Name
	poolRot := func(pv poolVerifierInfo) bool {
		pm := &MemberRecord{
			ConversationID: pv.ConvID,
			ModelRequested: pv.ModelRequested,
			ModelEnum:      pv.ModelEnum,
			ModelLabel:     pv.ModelLabel,
			ModelFamily:    pv.ModelFamily,
		}
		if m != nil && m.bucketCtrl != nil {
			pm.BucketID = m.bucketCtrl.BucketForModel(nonEmpty(pv.ModelEnum, pv.ModelRequested), pv.ModelLabel)
		}
		th, ctxExc := verifierRotationThresholdForMember(pm), false
		if m != nil {
			th, ctxExc = m.verifierRotationThresholdForTaskLocked(pm, unitKey)
		}
		return ctxExc || pv.ReviewsCompleted >= th
	}
	sort.Slice(eligible, func(i, j int) bool {
		rotI, rotJ := poolRot(eligible[i]), poolRot(eligible[j])
		if rotI != rotJ {
			return !rotI
		}
		famI := nonEmpty(strings.ToLower(strings.TrimSpace(eligible[i].ModelFamily)), inferModelFamily(eligible[i].ModelLabel, eligible[i].ModelEnum, eligible[i].ModelRequested))
		famJ := nonEmpty(strings.ToLower(strings.TrimSpace(eligible[j].ModelFamily)), inferModelFamily(eligible[j].ModelLabel, eligible[j].ModelEnum, eligible[j].ModelRequested))
		sameI := oldFam != "" && oldFam != "other" && famI == oldFam
		sameJ := oldFam != "" && oldFam != "other" && famJ == oldFam
		if sameI != sameJ {
			return sameI
		}
		if eligible[i].InFlight != eligible[j].InFlight {
			return eligible[i].InFlight < eligible[j].InFlight
		}
		if eligible[i].ReviewsCompleted != eligible[j].ReviewsCompleted {
			return eligible[i].ReviewsCompleted < eligible[j].ReviewsCompleted
		}
		return eligible[i].Name < eligible[j].Name
	})
	picked := eligible[0]
	return &picked
}

func (m *Manager) enrollPoolReplacementForSwapLocked(ls *liveSwarm, pv poolVerifierInfo, taskName string, now time.Time) (*MemberRecord, error) {
	if existing := ls.aggregate.Member(pv.Name); existing != nil && existing.State != MemberStateKilled {
		return existing, nil
	}
	pm := &MemberRecord{
		ConversationID: pv.ConvID,
		ModelRequested: pv.ModelRequested,
		ModelEnum:      pv.ModelEnum,
		ModelLabel:     pv.ModelLabel,
		ModelFamily:    pv.ModelFamily,
	}
	if m != nil && m.bucketCtrl != nil {
		pm.BucketID = m.bucketCtrl.BucketForModel(nonEmpty(pv.ModelEnum, pv.ModelRequested), pv.ModelLabel)
	}
	th, ctxExc := verifierRotationThresholdForMember(pm), false
	if m != nil {
		th, ctxExc = m.verifierRotationThresholdForTaskLocked(pm, ls.aggregate.SwarmID()+":"+taskName)
	}
	enrolled, err := ls.aggregate.EnrollInheritedVerifier(&MemberRecord{
		Name:              pv.Name,
		Role:              RoleVerifier,
		Agent:             "nexum-verifier",
		ConversationID:    pv.ConvID,
		ForkSourceConvID:  pv.ForkSourceConvID,
		ForkRootConvID:    pv.ForkRootConvID,
		PublicID:          pv.PublicID,
		ModelRequested:    pv.ModelRequested,
		ModelEnum:         pv.ModelEnum,
		ModelLabel:        pv.ModelLabel,
		ModelFamily:       pv.ModelFamily,
		CostTier:          pv.CostTier,
		BucketID:          pm.BucketID,
		Transport:         nonEmpty(pv.Transport, TransportLocal),
		ComlinkPeer:       pv.ComlinkPeer,
		ComlinkCallID:     pv.ComlinkCallID,
		PermissionPolicy:  ls.aggregate.PermissionPolicy(),
		WorkspaceMode:     WorkspaceInherit,
		State:             MemberStateWaiting,
		WakeMode:          WakeModeMentions,
		WaitingExplicit:   true,
		KickoffDelivered:  true,
		Inherited:         true,
		ReviewsCompleted:  pv.ReviewsCompleted,
		NeedsRotation:     ctxExc || pv.ReviewsCompleted >= th,
		LastReadSeq:       ls.aggregate.BoardSeq(),
		LastSeenPromptSeq: ls.aggregate.BoardSeq(),
		CreatedAt:         now,
		LastActiveAt:      now,
	}, now)
	if err != nil {
		return nil, err
	}
	ls.dirtySet.MarkMember(pv.Name)
	ls.treeTracker.RegisterExistingMember(ls.swarmID, pv.ConvID)
	var parentSwarmID, parentTaskName string
	if lin := ls.aggregate.Lineage(); lin != nil {
		parentSwarmID, parentTaskName = lin.ParentSwarmID, lin.ParentTaskName
	}
	ls.queueConvMembershipAddLocked(pv.ConvID, ConvMembership{
		SwarmID:        ls.swarmID,
		MemberName:     pv.Name,
		Role:           RoleVerifier,
		Depth:          ls.depth,
		ParentSwarmID:  parentSwarmID,
		ParentTaskName: parentTaskName,
	})
	return enrolled, nil
}

// SwapStalledWitness executes the RoleHealer attenuated recovery verb swap_stalled_witness.
func (m *Manager) SwapStalledWitness(ctx context.Context, req SwapStalledWitnessRequest) (*SwapStalledWitnessResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ls, caller, signActor, err := m.resolveHealerOrCoordinator(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName, stalledWitness := sanitizeName(req.TaskName), normalizeMemberName(req.StalledWitness)
	if taskName == "" {
		return nil, errors.New("task_name is required for swap_stalled_witness")
	}
	if stalledWitness == "" {
		return nil, errors.New("stalled_witness is required for swap_stalled_witness")
	}
	reason := nonEmpty(req.Reason, fmt.Sprintf("swapped stalled witness @%s (>%s)", stalledWitness, defaultHealerMinWitnessStall))

	// ALWAYS use in-place P2A AssignmentTransition on the SAME ReviewSubject /
	// WorkGeneration / WorkReport whenever P2A ReviewSlotState is active (even with
	// 0 sibling reviews) — never fall through to the legacy generation-bumping rewrite.
	ls.mu.RLock()
	preRec := ls.aggregate.Task(taskName)
	useInPlace := preRec != nil && preRec.ReviewSlotState != nil
	ls.mu.RUnlock()
	if useInPlace {
		return m.swapWitnessInPlaceSlot(ctx, ls, caller, signActor, taskName, stalledWitness, normalizeMemberName(req.ReplacementWitness), req, reason)
	}

	p, err := m.prepareSwapStalledWitness(ls, signActor, req.TaskName, taskName, stalledWitness, normalizeMemberName(req.ReplacementWitness))
	if err != nil {
		return nil, err
	}

	var newLease nex.TaskLease
	var commitHead, reportHead, oldIncHead string
	var newReport nex.StageReport
	var signedReceipt HealerActionReceipt
	var closedOldGen, claimedNewGen bool
	var ioErr error

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for witness swap %q: %w", taskName, sErr)
	} else {
		func() {
			defer releaseStores()
			taskSpec, tsErr := stores.Goals.Task(p.goalID, p.taskID)
			if tsErr != nil {
				ioErr = fmt.Errorf("load TaskSpec %q: %w", taskName, tsErr)
				return
			}
			newProtoID := nex.Hash(fmt.Sprintf("healer-swap-%s-g%d-%s-%v", taskSpec.ID(), p.nextGen, p.oldHead, p.reqWitnessPubIDs))
			pSpec, pErr := buildSwapProtocolSpecV3(newProtoID, taskName, p, taskSpec)
			if pErr != nil {
				ioErr = fmt.Errorf("nexum ProtocolSpecV3(%q gen %d): %w", taskName, p.nextGen, pErr)
				return
			}
			specDigest, sdErr := pSpec.Digest()
			if sdErr != nil {
				ioErr = fmt.Errorf("digest ProtocolSpecV3(%q gen %d): %w", taskName, p.nextGen, sdErr)
				return
			}
			rcpt, rSigErr := signHealerReceipt(p.callerVault, signActor, HealerActionReceipt{
				Action: "swap_stalled_witness", SwarmID: p.swarmID, TaskName: taskName,
				PriorGeneration: p.oldGen, Generation: p.nextGen, Actor: caller,
				StalledWitness: stalledWitness, ReplacementWitness: p.replacementName,
				StalledSeconds: p.stalledSec, Reason: reason, Timestamp: p.now,
			})
			if rSigErr != nil {
				ioErr = rSigErr
				return
			}

			// 1. Close stalled generation N cleanly via V3 incomplete terminal binding, preserving artifact digests.
			slotKeys := slices.Sorted(maps.Keys(p.artifactsCopy))
			var incArts []nex.NamedArtifact
			var taskArts []nex.TaskArtifact
			var ev []string
			for _, sk := range slotKeys {
				ref := p.artifactsCopy[sk]
				if ref.Digest == "" {
					continue
				}
				incArts = append(incArts, nex.NamedArtifact{Name: sk, Ref: ref})
				taskArts = append(taskArts, nex.TaskArtifact{Slot: sk, Digest: ref.Digest})
				if !slices.Contains(ev, ref.Digest) {
					ev = append(ev, ref.Digest)
				}
			}
			oldView, ovErr := stores.Protocols.View(p.oldProtoID)
			if ovErr != nil {
				ioErr = fmt.Errorf("load old V3 protocol %q: %w", p.oldProtoID, ovErr)
				return
			}
			oldTrDigest := oldView.TranscriptDigest
			if oldTrDigest == "" {
				rawSpec, _, _, _, expErr := stores.Protocols.ExportSignedBytes(p.oldProtoID)
				if expErr != nil {
					ioErr = fmt.Errorf("export raw V3 protocol %q spec: %w", p.oldProtoID, expErr)
					return
				}
				oldSpec, dErr := nex.DecodeProtocolSpecV3Strict(rawSpec)
				if dErr != nil {
					ioErr = fmt.Errorf("decode V3 protocol %q spec: %w", p.oldProtoID, dErr)
					return
				}
				oldTrDigest, dErr = nex.ComputeProtocolV3TranscriptDigest(oldSpec, nex.ProtocolV3Transcript{ProtocolID: p.oldProtoID})
				if dErr != nil {
					ioErr = fmt.Errorf("digest empty V3 transcript %q: %w", p.oldProtoID, dErr)
					return
				}
			}
			oldTerm := nex.TaskTerminalBindingV3{
				GoalID:              p.goalID,
				TaskID:              p.taskID,
				AuthorityID:         p.coordPub.ID(),
				WorkerID:            p.workerPub.ID(),
				ProtocolID:          p.oldProtoID,
				SpecDigest:          oldView.SpecDigest,
				TranscriptDigest:    oldTrDigest,
				Generation:          p.oldGen,
				FinalizedAtHeight:   p.oldReturnByH,
				Outcome:             nex.TaskIncomplete,
				WorkOutcome:         nex.WorkAttempted,
				ResolutionOutcome:   "incomplete",
				ProtocolPhase:       "incomplete",
				Disposition:         "",
				IncompleteArtifacts: incArts,
				Artifacts:           taskArts,
				ReasonHash:          nex.Hash(fmt.Sprintf("healer swap_stalled_witness @%s -> @%s: %s", stalledWitness, p.replacementName, reason)),
			}
			signedOldTerm, stErr := nex.SignTaskTerminalBindingV3(p.coordID, oldTerm)
			if stErr != nil {
				ioErr = fmt.Errorf("sign V3 incomplete terminal %q: %w", taskName, stErr)
				return
			}
			oldIdx, tErr := stores.Protocols.Finalize(p.oldProtoID, p.coordPub, signedOldTerm, nil, nex.TrustedSoDContextV3{})
			if tErr != nil {
				ioErr = fmt.Errorf("nexum finalize V3 stalled generation %d for %q: %w", p.oldGen, taskName, tErr)
				return
			}
			if _, fErr := stores.Coordination.Finalize(p.oldLease, oldIdx.TerminalHead, p.oldReturnByH); fErr != nil {
				ioErr = fmt.Errorf("nexum coordinate finalize stalled generation %d for %q: %w", p.oldGen, taskName, fErr)
				return
			}
			closedOldGen, oldIncHead = true, oldIdx.TerminalHead

			// 2. Claim generation N+1 with swapped witness list in ProtocolSpecV3.
			var resolvedDeps []nex.TaskDependency
			if len(taskSpec.PlannedDependencies) > 0 {
				resolvedDeps = p.pinnedDepsCopy
			}
			claimReq := nex.ClaimRequest{
				GoalID: p.goalID, TaskID: taskSpec.ID(), WorkerID: p.workerPub.ID(),
				RequestID: sanitizeName(fmt.Sprintf("swap-claim-%s-g%d", taskName, p.nextGen)), ProtocolID: pSpec.ProtocolID,
				ExpectedGeneration: p.oldGen, LeaseUntilHeight: p.leaseUntil, ResolvedDependencies: resolvedDeps,
				ParentLease: p.swapParentLease, Envelope: p.swapEnvelope,
			}
			claimSig := nex.Sign(p.coordID, nex.ClaimSignatureDomain, claimReq)
			cLease, cErr := stores.Coordination.Claim(claimReq, claimSig, pSpec, p.newH)
			if cErr != nil {
				ioErr = fmt.Errorf("nexum Claim(%q gen %d): %w", taskName, p.nextGen, cErr)
				return
			}
			claimV3, scErr := nex.SignTaskClaimV3(p.coordID, nex.TaskClaimV3{
				GoalID:               p.goalID,
				TaskID:               taskSpec.ID(),
				AuthorityID:          p.coordPub.ID(),
				WorkerID:             p.workerPub.ID(),
				RequestID:            claimReq.RequestID,
				ProtocolID:           pSpec.ProtocolID,
				SpecDigest:           specDigest,
				ExpectedGeneration:   p.oldGen,
				Generation:           p.nextGen,
				LeaseUntilHeight:     p.leaseUntil,
				ResolvedDependencies: resolvedDeps,
				ParentLease:          p.swapParentLease,
				Envelope:             p.swapEnvelope,
			})
			if scErr != nil {
				ioErr = fmt.Errorf("sign TaskClaimV3(%q gen %d): %w", taskName, p.nextGen, scErr)
				return
			}
			if v3Err := p.vault.PutClaimV3(cLease.ProtocolID, claimV3); v3Err != nil {
				ioErr = v3Err
				return
			}
			newLease, commitHead, claimedNewGen = cLease, specDigest, true

			// 3. Re-submit the preserved immutable SHA-256 deliverable as a signed V3 StageReport on gen N+1.
			primaryDigest := ""
			if ref, ok := p.artifactsCopy["output"]; ok && ref.Digest != "" {
				primaryDigest = ref.Digest
			} else if len(ev) > 0 {
				primaryDigest = ev[0]
			} else {
				primaryDigest = nex.Hash(nonEmpty(p.reportSummary, p.purpose))
			}
			stageRep, srErr := nex.SignStageReport(p.workerID, nex.StageReport{
				ProtocolID:  cLease.ProtocolID,
				SpecDigest:  specDigest,
				StageID:     "work",
				WorkerID:    p.workerPub.ID(),
				Digest:      primaryDigest,
				Summary:     nonEmpty(p.reportSummary, p.purpose),
				SubmittedAt: p.now.Unix(),
			})
			if srErr != nil {
				ioErr = fmt.Errorf("sign V3 StageReport(%q gen %d): %w", taskName, p.nextGen, srErr)
				return
			}
			newReport = stageRep
			execTranscript := nex.ProtocolV3Transcript{
				ProtocolID: cLease.ProtocolID,
				Stages: []nex.StageExecution{
					{
						StageID: "work",
						Report:  &stageRep,
						Status:  nex.QuorumPending,
					},
				},
			}
			rIdx, rErr := stores.Protocols.RecordTranscript(cLease.ProtocolID, execTranscript, nil, nex.TrustedSoDContextV3{})
			if rErr != nil {
				ioErr = fmt.Errorf("nexum RecordTranscript(%q gen %d): %w", taskName, p.nextGen, rErr)
				return
			}
			reportHead, signedReceipt = rIdx.TranscriptDigest, rcpt
		}()
	}

	var eff postUnlockEffects
	commit := func() (*TaskRecord, []wakeRequest, []*MemberRecord, *RemoteTaskCancelRequest, string, []byte, error) {
		ls.mu.Lock()
		defer func() {
			eff = ls.takePostUnlockEffectsLocked()
			ls.releaseTaskOpLocked(taskName, p.opTok, p.opOwned)
			ls.mu.Unlock()
		}()
		snapshotStalledCancel := func() *RemoteTaskCancelRequest {
			sm := ls.aggregate.Member(stalledWitness)
			if sm == nil || sm.Transport != TransportComlink || strings.TrimSpace(sm.ComlinkPeer) == "" {
				return nil
			}
			return &RemoteTaskCancelRequest{
				SwarmID:    p.swarmID,
				Peer:       strings.TrimSpace(sm.ComlinkPeer),
				MemberName: sm.Name,
				TaskName:   taskName,
				Generation: p.oldGen,
				ConvID:     sm.ConversationID,
				Reason:     fmt.Sprintf("witness_swapped_for:@%s: %s", p.replacementName, reason),
			}
		}
		if ioErr != nil {
			var cancelStalled *RemoteTaskCancelRequest
			if claimedNewGen || closedOldGen {
				if closedOldGen {
					cancelStalled = snapshotStalledCancel()
				}
				command := swapWitnessTransition(p, lifecycle.WitnessSwapPriorClosed, nil, oldIncHead, 0)
				command.Reason = fmt.Sprintf("partial witness swap failure after closing gen %d: %v", p.oldGen, ioErr)
				if claimedNewGen {
					command = swapWitnessTransition(p, lifecycle.WitnessSwapLeaseCommitted, &newLease, commitHead, p.newH+1)
				}
				if _, err := ls.aggregate.ApplyWitnessSwap(taskName, p.opTok, command); err != nil {
					return nil, nil, nil, cancelStalled, "", nil, errors.Join(ioErr, err)
				}
				_, _ = ls.aggregate.SetTaskReviewSlotState(taskName, nil, "", "")
				ls.setSlotSession(taskName, nil)
				ls.aggregate.Touch(p.now)
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(taskName)
				_ = ls.flushDirtyLocked()
			}
			return nil, nil, nil, cancelStalled, "", nil, ioErr
		}
		command := swapWitnessTransition(p, lifecycle.WitnessSwapReported, &newLease, reportHead, p.newH+2)
		command.ReportHash = nex.Hash(newReport)
		rec, err := ls.aggregate.ApplyWitnessSwap(taskName, p.opTok, command)
		if err != nil {
			return nil, nil, nil, nil, "", nil, err
		}
		if cleared, cErr := ls.aggregate.SetTaskReviewSlotState(taskName, nil, "", ""); cErr == nil {
			rec = cleared
		}
		ls.setSlotSession(taskName, nil)
		ls.aggregate.Touch(p.now)
		if cm := ls.aggregate.Member(caller); cm != nil {
			_, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(cm), p.now)
			ls.dirtySet.MarkMember(caller)
		}
		ls.syncTaskSubscriptionsOnClaimLocked(rec, p.assignee, p.newWitnessList)
		if lin := ls.aggregate.Lineage(); lin != nil && ls.treeTracker != nil && lin.VerifierPoolSwarmID != "" {
			if sm := ls.aggregate.Member(stalledWitness); sm != nil && sm.Inherited {
				ls.treeTracker.AdjustPoolVerifierInFlight(lin.VerifierPoolSwarmID, stalledWitness, -1)
			}
			if rm := ls.aggregate.Member(p.replacementName); rm != nil && rm.Inherited {
				ls.treeTracker.AdjustPoolVerifierInFlight(lin.VerifierPoolSwarmID, p.replacementName, 1)
			}
		}
		ls.dirtySet.MarkMeta()
		ls.dirtySet.MarkTask(taskName)
		entry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind: BoardKindCommitment, Action: "healer_swap_stalled_witness", Author: caller, Mentions: p.newWitnessList,
			TaskName: taskName, Channel: "task:" + taskName, ReceiptHash: signedReceipt.ReceiptHash, Head: reportHead,
			Text: fmt.Sprintf("Healer @%s swapped stalled witness @%s (%ds > 90s) -> @%s on task %q (gen %d -> %d): %s", caller, stalledWitness, p.stalledSec, p.replacementName, taskName, p.oldGen, p.nextGen, reason),
			Meta: map[string]string{
				"action": "swap_stalled_witness", "stalled_witness": stalledWitness, "replacement_witness": p.replacementName,
				"stalled_seconds": fmt.Sprintf("%d", p.stalledSec), "prior_generation": fmt.Sprintf("%d", p.oldGen),
				"new_generation": fmt.Sprintf("%d", p.nextGen), "actor_public_id": signedReceipt.ActorPublicID,
				"signature_hex": signedReceipt.SignatureHex, "channel": "task:" + taskName,
			},
		})
		_ = ls.flushDirtyLocked()

		var wakes []wakeRequest
		var remoteReviews []*MemberRecord
		cascadedRemote := false
		primaryDigest, _, _ := primaryTaskArtifact(rec)
		for _, wn := range p.newWitnessList {
			wm := ls.aggregate.Member(wn)
			if wm == nil || wm.State == MemberStateKilled {
				continue
			}
			if wm.Transport == TransportComlink {
				if m.maybeCascadeRemoteVerifierForDispatchLocked(ls, wm, taskName) {
					cascadedRemote = true
				}
				remoteReviews = append(remoteReviews, cloneMember(wm))
				continue
			}
			if wm.Transport == TransportExec || activeconv.IsSyntheticConvID(wm.ConversationID) {
				continue
			}
			if m.maybeCascadeLocalVerifierForDispatchLocked(ls, wm, taskName) {
				cascadedRemote = true
				if updated := ls.aggregate.Member(wn); updated != nil {
					wm = updated
				}
			}
			wakes = append(wakes, wakeRequest{
				swarmID: p.swarmID, memberName: wn, convID: wm.ConversationID, modelEnum: wm.ModelEnum, seq: entry.Seq,
				reason: fmt.Sprintf("witness swap on task %q (gen %d; replaced stalled @%s)", taskName, p.nextGen, stalledWitness),
				actionPrompt: fmt.Sprintf("- Review task %q (gen %d, assignee=@%s, sha256=%s) after witness swap (@%s -> @%s) -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\", park=true)`.",
					taskName, p.nextGen, p.assignee, shortStr(primaryDigest, 16), stalledWitness, p.replacementName, p.swarmID, taskName, p.swarmID, taskName),
				urgent: true, commitment: true,
			})
		}
		var artBytes []byte
		if len(remoteReviews) > 0 && primaryDigest != "" && ls.artifacts != nil {
			if data, rErr := ls.artifacts.GetByDigest(primaryDigest); rErr == nil {
				artBytes = data
			}
		}
		if cascadedRemote {
			m.scheduleDirtyFlushLocked(ls)
		}
		return cloneTask(rec), wakes, remoteReviews, snapshotStalledCancel(), primaryDigest, artBytes, nil
	}
	cp, wakes, remoteReviews, cancelStalled, primaryDigest, artBytes, err := commit()
	m.runPostUnlockEffects(eff)
	if cancelStalled != nil {
		go func(cr RemoteTaskCancelRequest) {
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cCancel()
			_ = m.cancelRemoteTask(cCtx, cr)
		}(*cancelStalled)
	}
	if err != nil {
		return nil, err
	}
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	if len(remoteReviews) > 0 {
		m.dispatchRemoteReviewsAsync(ls, p.swarmID, cp, primaryDigest, artBytes, remoteReviews)
	}
	m.syncActiveConvsIndex()
	return &SwapStalledWitnessResult{
		Task: cp, StalledWitness: stalledWitness, ReplacementWitness: p.replacementName,
		PriorGeneration: p.oldGen, NewGeneration: p.nextGen, StalledSeconds: p.stalledSec, Receipt: signedReceipt,
	}, nil
}

// BreakReviewPinLivelock executes the RoleHealer attenuated recovery verb break_review_pin_livelock.
func (m *Manager) BreakReviewPinLivelock(ctx context.Context, req BreakReviewPinLivelockRequest) (*BreakReviewPinLivelockResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ls, caller, signActor, err := m.resolveHealerOrCoordinator(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName := sanitizeName(req.TaskName)
	if taskName == "" {
		return nil, errors.New("task_name is required for break_review_pin_livelock")
	}
	reason := nonEmpty(req.Reason, fmt.Sprintf("break review_pin livelock on task %q", taskName))

	var opTok, taskGen uint64
	var taskVersion lifecycle.TaskVersion
	var opOwned, isTerminal bool
	var swarmID string
	var wsURIs, pinnedPaths, blockedWriters []string
	var now time.Time
	var pinAge time.Duration
	var callerVault *KeyVault

	prepErr := func() error {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
			return fmt.Errorf("swarm %q is not active", ls.swarmID)
		}
		rec, ok := ls.aggregate.LookupTask(taskName)
		if !ok || rec == nil {
			return fmt.Errorf("task %q not found in swarm %q", req.TaskName, ls.aggregate.SwarmID())
		}
		if m.pathIndex == nil {
			return errors.New("path lease index unavailable")
		}
		tok, owned, err := ls.acquireTaskOpLocked(taskName, 0)
		if err != nil {
			return err
		}
		release := func(e error) error {
			ls.releaseTaskOpLocked(taskName, tok, owned)
			return e
		}
		swarmID = ls.aggregate.SwarmID()
		wsURIs = slices.Clone(ls.aggregate.WorkspaceURIs())
		hasPin, pPaths, blocked := m.pathIndex.InspectReviewPin(swarmID, taskName)
		if !hasPin {
			return release(fmt.Errorf("task %q does not hold an active review_pin", taskName))
		}
		for _, other := range ls.aggregate.Tasks() {
			if other == nil || other.Name == taskName || other.Status != TaskStatusWaitingPaths {
				continue
			}
			if ref := swarmID + ":" + other.Name; !slices.Contains(blocked, ref) && healerPathsOverlapAny(pPaths, other.OwnedPaths) {
				blocked = append(blocked, ref)
			}
		}
		now = m.nowForLineage().UTC()
		pinAge = taskReportedAge(rec, now)
		isTerminal = rec.Status == TaskStatusAccepted || rec.Status == TaskStatusRejected || rec.Status == TaskStatusIncomplete
		opTok, opOwned, pinnedPaths, blockedWriters, taskGen = tok, owned, pPaths, blocked, rec.Generation
		taskVersion = lifecycle.VersionOf(rec)
		callerVault = cmp.Or(ls.memberVaultLocked(signActor), ls.vault)
		return nil
	}()
	if prepErr != nil {
		return nil, prepErr
	}
	releaseOp := func() {
		ls.mu.Lock()
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
	}

	// Also inspect cross-swarm TaskStatusWaitingPaths writers off ls.mu without nesting locks.
	blockedWriters = m.appendCrossSwarmWaitingTasks(ls, swarmID, wsURIs, pinnedPaths, blockedWriters)
	sort.Strings(blockedWriters)
	if len(blockedWriters) == 0 && !isTerminal && pinAge <= defaultHealerMinWitnessStall {
		releaseOp()
		return nil, fmt.Errorf("task %q review_pin is not livelocked (0 blocked waiting_paths writers and review_pin age %s <= %s)",
			taskName, pinAge.Truncate(time.Second), defaultHealerMinWitnessStall)
	}

	droppedPaths, affectedSwarms := m.pathIndex.DropReviewPin(swarmID, taskName)
	if len(droppedPaths) == 0 {
		releaseOp()
		return nil, fmt.Errorf("task %q review_pin was released concurrently", taskName)
	}
	if !slices.Contains(affectedSwarms, swarmID) {
		affectedSwarms = append(affectedSwarms, swarmID)
	}
	signedReceipt, sigErr := signHealerReceipt(callerVault, signActor, HealerActionReceipt{
		Action: "break_review_pin_livelock", SwarmID: swarmID, TaskName: taskName, Generation: taskGen,
		Actor: caller, StalledSeconds: int64(pinAge / time.Second),
		DroppedPaths: droppedPaths, UnblockedWriters: blockedWriters, Reason: reason, Timestamp: now,
	})
	if sigErr != nil {
		releaseOp()
		return nil, sigErr
	}

	var cp *TaskRecord
	commitErr := func() error {
		ls.mu.Lock()
		defer func() { ls.releaseTaskOpLocked(taskName, opTok, opOwned); ls.mu.Unlock() }()
		if ls.aggregate.Status() != SwarmStatusActive {
			return fmt.Errorf("task %q no longer active after dropping review_pin", taskName)
		}
		rec, err := ls.aggregate.TouchTask(taskName, opTok, taskVersion, now)
		if err != nil {
			return err
		}
		ls.aggregate.Touch(now)
		if cm := ls.aggregate.Member(caller); cm != nil {
			_, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(cm), now)
			ls.dirtySet.MarkMember(caller)
		}
		ls.dirtySet.MarkMeta()
		ls.dirtySet.MarkTask(taskName)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind: BoardKindCommitment, Action: "healer_break_review_pin_livelock", Author: caller,
			TaskName: taskName, Channel: "task:" + taskName, ReceiptHash: signedReceipt.ReceiptHash,
			Text: fmt.Sprintf("Healer @%s dropped contested review_pin on task %q (paths=%s, unblocked=%s): %s", caller, taskName, strings.Join(droppedPaths, ","), nonEmpty(strings.Join(blockedWriters, ","), "none"), reason),
			Meta: map[string]string{
				"action": "break_review_pin_livelock", "dropped_paths": strings.Join(droppedPaths, ","),
				"unblocked_writers": strings.Join(blockedWriters, ","), "pin_age_seconds": fmt.Sprintf("%d", int64(pinAge/time.Second)),
				"actor_public_id": signedReceipt.ActorPublicID, "signature_hex": signedReceipt.SignatureHex, "channel": "task:" + taskName,
			},
		})
		_ = ls.flushDirtyLocked()
		wsURIs, cp = slices.Clone(ls.aggregate.WorkspaceURIs()), cloneTask(rec)
		return nil
	}()
	if commitErr != nil {
		return nil, commitErr
	}

	m.notifyWorkspaceLeaseChanged(swarmID, wsURIs)
	m.DrainWaitingPathsForSwarms(affectedSwarms)
	m.syncActiveConvsIndex()
	return &BreakReviewPinLivelockResult{
		Task: cp, DroppedPaths: droppedPaths, UnblockedWriters: blockedWriters, AffectedSwarms: affectedSwarms, Receipt: signedReceipt,
	}, nil
}

func normalizeHealerWSKeys(uris []string) []string {
	var out []string
	for _, raw := range uris {
		if k := normalizeSingleWorkspaceURI(raw); k != "" && !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return []string{defaultWorkspaceTrieKey}
	}
	return out
}

func healerWSKeysOverlap(a, b []string) bool {
	ka := normalizeHealerWSKeys(a)
	kb := normalizeHealerWSKeys(b)
	for _, x := range ka {
		if slices.Contains(kb, x) {
			return true
		}
	}
	return false
}

func (m *Manager) appendCrossSwarmWaitingTasks(skipLS *liveSwarm, swarmID string, wsURIs, pinnedPaths, blocked []string) []string {
	if m == nil || len(pinnedPaths) == 0 {
		return blocked
	}
	m.mu.RLock()
	others := make([]*liveSwarm, 0, len(m.swarms))
	for _, candidate := range m.swarms {
		if candidate != nil && candidate != skipLS && candidate.active.Load() {
			others = append(others, candidate)
		}
	}
	m.mu.RUnlock()

	for _, otherLS := range others {
		otherLS.mu.RLock()
		if otherLS.aggregate.Hydrated() && otherLS.aggregate.Status() == SwarmStatusActive &&
			healerWSKeysOverlap(wsURIs, otherLS.aggregate.WorkspaceURIs()) {
			otherID := otherLS.aggregate.SwarmID()
			if otherID != swarmID {
				for _, other := range otherLS.aggregate.Tasks() {
					if other == nil || other.Status != TaskStatusWaitingPaths {
						continue
					}
					if ref := otherID + ":" + other.Name; !slices.Contains(blocked, ref) && healerPathsOverlapAny(pinnedPaths, other.OwnedPaths) {
						blocked = append(blocked, ref)
					}
				}
			}
		}
		otherLS.mu.RUnlock()
	}
	return blocked
}

func healerPathsOverlapAny(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	cleanA, errA := SanitizePathList(a)
	cleanB, errB := SanitizePathList(b)
	if errA != nil || errB != nil {
		return false
	}
	for _, pa := range cleanA {
		for _, pb := range cleanB {
			if pa == "." || pb == "." || pa == pb || strings.HasPrefix(pa, pb+"/") || strings.HasPrefix(pb, pa+"/") {
				return true
			}
		}
	}
	return false
}
