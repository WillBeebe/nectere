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
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/taskflow"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	healerActionSignatureDomain         = "healer-action"
	defaultHealerMinWitnessStall        = 90 * time.Second
	defaultWorkingStallWatchdog         = DefaultStallWatchdogThreshold
	defaultWorkingStallLargeCtxWatchdog = LargeContextStallWatchdogThreshold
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
	sig, err := hex.DecodeString(strings.TrimSpace(r.SignatureHex))
	if strings.TrimSpace(r.SignatureHex) == "" || pub.ID() == "" || pub.ID() != r.ActorPublicID || err != nil || len(sig) == 0 {
		return false
	}
	unsigned := r
	unsigned.SignatureHex, unsigned.ReceiptHash = "", ""
	if err := nex.Verify(pub, healerActionSignatureDomain, unsigned, sig); err != nil {
		return false
	}
	if r.ReceiptHash == "" {
		return true
	}
	withSig := unsigned
	withSig.SignatureHex = r.SignatureHex
	return nex.Hash(withSig) == r.ReceiptHash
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
	unsigned.SignatureHex = hex.EncodeToString(sig)
	unsigned.ReceiptHash = nex.Hash(unsigned)
	return unsigned, nil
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
	return nonEmpty(strings.ToLower(strings.TrimSpace(mem.ModelFamily)), inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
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

func makeHealerWitCand(idx int, ls *liveSwarm, rec *TaskRecord, stalledWitness string, assigneeMem *MemberRecord, oldFam, assigneeFam string, otherFams map[string]bool, cand *MemberRecord, needsRot bool, inFlight, revCompleted, lexRank int) taskflow.F5HealerWitCandIn {
	if cand == nil {
		return taskflow.F5HealerWitCandIn{OrigIdx: int64(idx)}
	}
	return taskflow.F5HealerWitCandIn{
		OrigIdx: int64(idx), ActiveVerifier: cand.State != MemberStateKilled && cand.Role == RoleVerifier,
		DiffFromStalled: cand.Name != stalledWitness, NotAlreadyReq: !slices.Contains(rec.RequiredWitnesses, cand.Name),
		CrossTreeDisjoint: ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ConversationID, assigneeMem),
		StrictCf:          ls.aggregate.RequireStrictCrossFamily(), Fallback3p: cand.FallbackFrom3P,
		OldFamLow: f5LowUTF8(oldFam, 32), OldFamOtherPresent: otherFams[oldFam],
		CandFamLow: f5LowUTF8(memberEffectiveFamily(cand), 32), SingleWitness: len(rec.RequiredWitnesses) == 1,
		AssigneeFamLow: f5LowUTF8(assigneeFam, 32), NeedsRotation: needsRot,
		InFlight: int64(inFlight), ReviewsCompleted: int64(revCompleted), LexRank: int64(lexRank),
	}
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
	code, err := taskflow.TryAppValidateReplacementWitness(makeHealerWitCand(0, ls, rec, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, cand, false, 0, 0, 0))
	if err != nil {
		return err
	}
	candFam := memberEffectiveFamily(cand)
	switch code {
	case 2:
		return fmt.Errorf("strict cross-family violation: replacement witness @%s is a 3P-exhausted fallback verifier", cand.Name)
	case 3:
		return fmt.Errorf("strict cross-family violation: replacing sole %s witness @%s requires %s verifier, got @%s (%s)", oldFam, stalledWitness, oldFam, cand.Name, nonEmpty(candFam, "unknown"))
	case 4:
		return fmt.Errorf("strict cross-family violation: replacement witness @%s (%s) matches assignee @%s family (%s)", cand.Name, candFam, assigneeMem.Name, assigneeFam)
	}
	if err := checkEligibility(ls.reviewEligibilityLocked(cand, rec), RoleVerifier); err != nil {
		return err
	}
	return nil
}

func pickHealerWitness(f5Cands []taskflow.F5HealerWitCandIn) int {
	return pickChunkedFariWinner(f5Cands, 256, func(c taskflow.F5HealerWitCandIn) int { return int(c.OrigIdx) }, taskflow.TryAppPickBestReplacementWitness)
}

func memberLexRanks[T any](items []T, nameFn func(T) string) map[string]int {
	names := make([]string, len(items))
	for i, it := range items {
		names[i] = nameFn(it)
	}
	slices.Sort(names)
	lex := make(map[string]int, len(names))
	for i, n := range names {
		lex[n] = i
	}
	return lex
}

func healerOtherFamsLocked(ls *liveSwarm, reqWits []string, stalledWitness string) map[string]bool {
	otherFams := make(map[string]bool)
	for _, wn := range reqWits {
		if wn != stalledWitness {
			if f := memberEffectiveFamily(ls.aggregate.Member(wn)); f != "" && f != "other" {
				otherFams[f] = true
			}
		}
	}
	return otherFams
}

func (m *Manager) prepareSwapStalledWitness(ls *liveSwarm, signActor, rawTaskName, taskName, stalledWitness, explicitReplacement string) (*healerSwapPlan, error) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var statusAwait, isReqWit, alreadyRev, hasDis bool
	var stalledFor time.Duration
	var assigneeMem *MemberRecord
	now, activeSwarm := m.nowForLineage().UTC(), ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive
	rec, ok := ls.aggregate.LookupTask(taskName)
	if activeSwarm && ok && rec != nil {
		statusAwait, isReqWit = rec.Status == TaskStatusReported || rec.Status == TaskStatusReviewed, slices.Contains(rec.RequiredWitnesses, stalledWitness)
		alreadyRev = slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == stalledWitness })
		hasDis = slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		stalledFor, assigneeMem = taskReportedAge(rec, now), ls.aggregate.Member(rec.Assignee)
	}
	pre, pErr := taskflow.TryAppEvalHealerSwapPreconditions(activeSwarm, ok && rec != nil, statusAwait, isReqWit, alreadyRev, hasDis, int64(stalledFor), int64(defaultHealerMinWitnessStall), assigneeMem != nil, "", false, 0)
	if pErr != nil {
		return nil, pErr
	}
	if pre.ErrCode != 0 {
		return nil, healerSwapPreErr(pre.ErrCode, ls, rawTaskName, taskName, stalledWitness, rec, stalledFor)
	}
	if err := cmp.Or(m.checkObligationLocked(ls, assigneeMem, rec), checkEligibility(ls.eligibilityForTaskLocked(assigneeMem, rec), RoleWorker)); err != nil {
		return nil, err
	}
	oldFam, assigneeFam, otherFams := memberEffectiveFamily(ls.aggregate.Member(stalledWitness)), memberEffectiveFamily(assigneeMem), healerOtherFamsLocked(ls, rec.RequiredWitnesses, stalledWitness)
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
		var mems []*MemberRecord
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled && ls.reviewEligibilityLocked(mem, rec).Allowed {
				mems = append(mems, mem)
			}
		}
		lex, f5Cands := memberLexRanks(mems, func(m *MemberRecord) string { return m.Name }), make([]taskflow.F5HealerWitCandIn, len(mems))
		for i, mem := range mems {
			f5Cands[i] = makeHealerWitCand(i, ls, rec, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, mem, mem.NeedsRotation, 0, mem.ReviewsCompleted, lex[mem.Name])
		}
		if picked := pickHealerWitness(f5Cands); picked >= 0 {
			replacementMem = mems[picked]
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
		var enrollErr error
		if replacementMem, enrollErr = m.enrollPoolReplacementForSwapLocked(ls, *selectedPoolPV, rec.Name, now); enrollErr != nil {
			return abort(enrollErr)
		}
	}
	newWitnessList := slices.Clone(rec.RequiredWitnesses)
	if idx := slices.Index(newWitnessList, stalledWitness); idx >= 0 {
		newWitnessList[idx] = replacementMem.Name
	}
	coordID, coordPub, workerID, workerPub, participants, admitActors, witnessMeta, reqWitnessPubIDs, swapDeciderPub, err := collectSwapActorsLocked(m, ls, rec, assigneeMem, newWitnessList, rec.Lease.ParentLease != nil)
	if err != nil {
		return abort(err)
	}
	oldLease := *rec.Lease
	preOut, _ := taskflow.TryAppEvalHealerSwapPreconditions(true, true, true, true, false, false, 2, 1, true, f5LowUTF8(rec.DissentPolicy, 16), rec.DissentPolicyExplicit, int64(len(reqWitnessPubIDs)))
	newH := max(ls.aggregate.Height(), rec.ReturnByHeight+2)
	ls.aggregate.AdvanceCommitmentHeight(newH + 2)
	return &healerSwapPlan{
		opTok: opTok, opOwned: opOwned, newWitnessList: newWitnessList, replacementName: replacementMem.Name,
		stalledSec: int64(stalledFor / time.Second), now: now, coordID: coordID, workerID: workerID, coordPub: coordPub, workerPub: workerPub, swapDeciderPub: swapDeciderPub,
		callerVault: cmp.Or(ls.memberVaultLocked(signActor), ls.vault), vault: ls.vault, artsStore: ls.artifacts,
		participants: participants, admitActors: admitActors, witnessMeta: witnessMeta, reqWitnessPubIDs: reqWitnessPubIDs,
		oldGen: rec.Generation, nextGen: rec.Generation + 1, oldProtoID: rec.ProtocolID, oldLease: oldLease,
		oldReturnByH: rec.ReturnByHeight, oldHead: rec.ProtocolHead, oldStatus: rec.Status, goalID: ls.aggregate.NexumGoalID(), swarmID: ls.aggregate.SwarmID(),
		taskID: rec.TaskID, scope: rec.Scope, purpose: rec.Purpose, assignee: rec.Assignee, dissentPolicy: nonEmpty(preOut.DissentPolicy, "block"),
		artifactsCopy: maps.Clone(rec.Artifacts), outputsCopy: slices.Clone(rec.Outputs), pinnedDepsCopy: slices.Clone(rec.PinnedDeps),
		methodHash: taskMethod(rec).hash(), reportSummary: rec.ReportSummary, reportOutcome: cmp.Or(rec.ReportOutcome, nex.WorkCompleted),
		newH: newH, workBy: newH + 10000, returnBy: newH + 20000, leaseUntil: newH + 25000,
		swapParentLease: cloneNexParentLeaseRef(oldLease.ParentLease), swapEnvelope: cloneNexAttenuatedEnvelope(oldLease.Envelope),
	}, nil
}

func healerSwapPreErr(code int64, ls *liveSwarm, rawTaskName, taskName, stalledWitness string, rec *TaskRecord, stalledFor time.Duration) error {
	if rec == nil {
		rec = &TaskRecord{}
	}
	msgs := map[int64]string{
		1: fmt.Sprintf("swarm %q is not active", ls.swarmID),
		2: fmt.Sprintf("task %q not found in swarm %q", rawTaskName, ls.aggregate.SwarmID()),
		3: fmt.Sprintf("task %q is not awaiting witness review (status=%s)", taskName, rec.Status),
		4: fmt.Sprintf("@%s is not a required witness on task %q (witnesses=%v)", stalledWitness, taskName, rec.RequiredWitnesses),
		5: fmt.Sprintf("witness @%s already submitted a review for task %q (gen %d)", stalledWitness, taskName, rec.Generation),
		6: fmt.Sprintf("cannot swap stalled witness on task %q (gen %d): an existing witness review already recorded dissent (resolve or reject instead)", taskName, rec.Generation),
		7: fmt.Sprintf("kernel stall guard: witness @%s on task %q has been pending for %s (requires strictly > %s)", stalledWitness, taskName, stalledFor.Truncate(time.Second), defaultHealerMinWitnessStall),
	}
	return errors.New(nonEmpty(msgs[code], fmt.Sprintf("assignee @%s for task %q missing", rec.Assignee, taskName)))
}

func collectSwapActorsLocked(m *Manager, ls *liveSwarm, rec *TaskRecord, assigneeMem *MemberRecord, witnesses []string, hasParent bool) (coordID nex.Identity, coordPub nex.Public, workerID nex.Identity, workerPub nex.Public, participants []nex.Public, admitActors []healerActorPair, witMeta [][2]string, witPubIDs []string, deciderPub nex.Public, err error) {
	coordID, coordPub, ok, cErr := ls.vault.Identity(RoleCoordinator)
	if cErr != nil || !ok {
		err = errors.New("coordinator identity missing")
		return
	}
	workerID, workerPub, ok, wErr := ls.vault.Identity(rec.Assignee)
	if wErr != nil || !ok {
		err = fmt.Errorf("worker @%s identity missing", rec.Assignee)
		return
	}
	if m.hasObligationsLocked(ls) && workerPub.ID() != assigneeMem.PublicID {
		err = errors.New("obligation worker identity does not match vault")
		return
	}
	participants = []nex.Public{coordPub, workerPub}
	admitActors = []healerActorPair{{RoleCoordinator, ls.vault, coordPub}, {rec.Assignee, ls.vault, workerPub}}
	for _, wn := range witnesses {
		wv := ls.memberVaultLocked(wn)
		if wv == nil {
			err = fmt.Errorf("witness @%s keyvault missing", wn)
			return
		}
		wp, wOK, pErr := wv.PublicKey(wn)
		if pErr != nil || !wOK {
			err = fmt.Errorf("witness @%s identity missing", wn)
			return
		}
		witPubIDs, witMeta = append(witPubIDs, wp.ID()), append(witMeta, [2]string{wn, wp.ID()})
		if wn != RoleCoordinator {
			participants, admitActors = append(participants, wp), append(admitActors, healerActorPair{wn, wv, wp})
		}
	}
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), hasParent) {
		_, dPub, dErr := ls.vault.EnsureIdentity(subleaseDeciderVaultKey)
		if dErr != nil {
			err = fmt.Errorf("ensure sublease decider identity for witness swap: %w", dErr)
			return
		}
		deciderPub = dPub
		participants, admitActors = append(participants, dPub), append(admitActors, healerActorPair{subleaseDeciderVaultKey, ls.vault, dPub})
	}
	return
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
		preQ, _ := taskflow.TryAppEvalHealerSwapPreconditions(true, true, true, true, false, false, 2, 1, true, f5LowUTF8(p.dissentPolicy, 16), true, int64(len(p.reqWitnessPubIDs)))
		quorum = &nex.WitnessQuorum{RequiredM: int(preQ.QuorumM), TotalN: len(p.reqWitnessPubIDs)}
	}
	deciderID := p.coordPub.ID()
	if len(p.swapDeciderPub.Signing) > 0 {
		deciderID = p.swapDeciderPub.ID()
	}
	spec := nex.ProtocolSpecV3{
		Version: nex.ProtocolVersionV3, ProtocolID: protocolID, Nonce: sanitizeName(fmt.Sprintf("%s-g%d", taskName, p.nextGen)),
		Purpose: taskSpec.Purpose, Participants: participants,
		Stages: []nex.StageSpec{{
			ID: "work", Name: taskSpec.Purpose, Kind: nex.StageKindWork, Entry: true, Terminal: true, Quorum: quorum,
			AllowedWorkers: []string{p.workerPub.ID()}, AllowedWitnesses: slices.Clone(p.reqWitnessPubIDs), AllowedDeciders: []string{deciderID},
		}},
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

func (m *Manager) poolVerifierRotationMemberLocked(pv poolVerifierInfo, taskName, swarmID string) (*MemberRecord, bool) {
	pm := &MemberRecord{
		Name: pv.Name, Role: RoleVerifier, Agent: "nexum-verifier", PublicID: pv.PublicID, ConversationID: pv.ConvID,
		ModelRequested: pv.ModelRequested, ModelEnum: pv.ModelEnum, ModelLabel: pv.ModelLabel, ModelFamily: pv.ModelFamily,
		ProviderFamily: pv.ModelFamily, CostTier: pv.CostTier, Transport: nonEmpty(pv.Transport, TransportLocal),
		ComlinkPeer: pv.ComlinkPeer, Inherited: true, State: MemberStateWaiting,
	}
	if m != nil && m.bucketCtrl != nil {
		pm.BucketID = m.bucketCtrl.BucketForModel(nonEmpty(pv.ModelEnum, pv.ModelRequested), pv.ModelLabel)
	}
	th, ctxExc := verifierRotationThresholdForMember(pm), false
	if m != nil {
		th, ctxExc = m.verifierRotationThresholdForTaskLocked(pm, swarmID+":"+taskName)
	}
	return pm, ctxExc || pv.ReviewsCompleted >= th
}

func (m *Manager) selectPoolReplacementForSwapLocked(ls *liveSwarm, poolSwarmID string, rec *TaskRecord, taskName, stalledWitness string, assigneeMem *MemberRecord, oldFam, assigneeFam string, otherFams map[string]bool) *poolVerifierInfo {
	swarmID := ls.aggregate.SwarmID()
	var eligible []poolVerifierInfo
	for _, pv := range ls.treeTracker.ListPoolVerifiers(poolSwarmID) {
		if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
			continue
		}
		pm, _ := m.poolVerifierRotationMemberLocked(pv, rec.Name, swarmID)
		if !ls.reviewEligibilityLocked(pm, rec).Allowed {
			continue
		}
		eligible = append(eligible, pv)
	}
	if len(eligible) == 0 {
		return nil
	}
	lex := memberLexRanks(eligible, func(pv poolVerifierInfo) string { return pv.Name })
	f5Cands := make([]taskflow.F5HealerWitCandIn, len(eligible))
	for i, pv := range eligible {
		pm, rot := m.poolVerifierRotationMemberLocked(pv, rec.Name, swarmID)
		f5Cands[i] = makeHealerWitCand(i, ls, rec, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, pm, rot, pv.InFlight, pv.ReviewsCompleted, lex[pv.Name])
	}
	if pickedIdx := pickHealerWitness(f5Cands); pickedIdx >= 0 {
		picked := eligible[pickedIdx]
		return &picked
	}
	return nil
}

func (m *Manager) enrollPoolReplacementForSwapLocked(ls *liveSwarm, pv poolVerifierInfo, taskName string, now time.Time) (*MemberRecord, error) {
	rec := ls.aggregate.Task(taskName)
	if existing := ls.aggregate.Member(pv.Name); existing != nil && existing.State != MemberStateKilled {
		if err := checkEligibility(ls.reviewEligibilityLocked(existing, rec), RoleVerifier); err != nil {
			return nil, err
		}
		return existing, nil
	}
	pm, rot := m.poolVerifierRotationMemberLocked(pv, taskName, ls.aggregate.SwarmID())
	if err := checkEligibility(ls.reviewEligibilityLocked(pm, rec), RoleVerifier); err != nil {
		return nil, err
	}
	enrolled, err := ls.aggregate.EnrollInheritedVerifier(&MemberRecord{
		Name: pv.Name, Role: RoleVerifier, Agent: "nexum-verifier", ConversationID: pv.ConvID,
		ForkSourceConvID: pv.ForkSourceConvID, ForkRootConvID: pv.ForkRootConvID, PublicID: pv.PublicID,
		ModelRequested: pv.ModelRequested, ModelEnum: pv.ModelEnum, ModelLabel: pv.ModelLabel, ModelFamily: pv.ModelFamily,
		CostTier: pv.CostTier, BucketID: pm.BucketID, Transport: nonEmpty(pv.Transport, TransportLocal),
		ComlinkPeer: pv.ComlinkPeer, ComlinkCallID: pv.ComlinkCallID, PermissionPolicy: ls.aggregate.PermissionPolicy(),
		WorkspaceMode: WorkspaceInherit, State: MemberStateWaiting, WakeMode: WakeModeMentions,
		WaitingExplicit: true, KickoffDelivered: true, Inherited: true, ReviewsCompleted: pv.ReviewsCompleted,
		NeedsRotation: rot, LastReadSeq: ls.aggregate.BoardSeq(), LastSeenPromptSeq: ls.aggregate.BoardSeq(), CreatedAt: now, LastActiveAt: now,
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
		SwarmID: ls.swarmID, MemberName: pv.Name, Role: RoleVerifier, Depth: ls.depth, ParentSwarmID: parentSwarmID, ParentTaskName: parentTaskName,
	})
	return enrolled, nil
}

func (m *Manager) finishHealerCommitLocked(ls *liveSwarm, caller, action, taskName, text, head string, mentions []string, meta map[string]string, rcpt HealerActionReceipt, now time.Time) BoardEntry {
	ls.aggregate.Touch(now)
	if cm := ls.aggregate.Member(caller); cm != nil {
		_, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(cm), now)
		ls.dirtySet.MarkMember(caller)
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	meta["actor_public_id"], meta["signature_hex"], meta["channel"] = rcpt.ActorPublicID, rcpt.SignatureHex, "task:"+taskName
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind: BoardKindCommitment, Action: action, Author: caller, Mentions: mentions,
		TaskName: taskName, Channel: "task:" + taskName, ReceiptHash: rcpt.ReceiptHash, Head: head, Text: text, Meta: meta,
	})
	_ = ls.flushDirtyLocked()
	return entry
}

type swapNexumOutcome struct {
	newLease                    nex.TaskLease
	commitHead, reportHead      string
	oldIncHead                  string
	newReport                   nex.StageReport
	signedReceipt               HealerActionReceipt
	closedOldGen, claimedNewGen bool
}

func executeSwapNexumV3(stores *NexumStores, p *healerSwapPlan, taskName, caller, signActor, stalledWitness, reason string) (swapNexumOutcome, error) {
	var out swapNexumOutcome
	taskSpec, err := stores.Goals.Task(p.goalID, p.taskID)
	if err != nil {
		return out, fmt.Errorf("load TaskSpec %q: %w", taskName, err)
	}
	newProtoID := nex.Hash(fmt.Sprintf("healer-swap-%s-g%d-%s-%v", taskSpec.ID(), p.nextGen, p.oldHead, p.reqWitnessPubIDs))
	pSpec, err := buildSwapProtocolSpecV3(newProtoID, taskName, p, taskSpec)
	if err != nil {
		return out, fmt.Errorf("nexum ProtocolSpecV3(%q gen %d): %w", taskName, p.nextGen, err)
	}
	specDigest, err := pSpec.Digest()
	if err != nil {
		return out, fmt.Errorf("digest ProtocolSpecV3(%q gen %d): %w", taskName, p.nextGen, err)
	}
	out.signedReceipt, err = signHealerReceipt(p.callerVault, signActor, HealerActionReceipt{
		Action: "swap_stalled_witness", SwarmID: p.swarmID, TaskName: taskName, PriorGeneration: p.oldGen, Generation: p.nextGen,
		Actor: caller, StalledWitness: stalledWitness, ReplacementWitness: p.replacementName, StalledSeconds: p.stalledSec, Reason: reason, Timestamp: p.now,
	})
	if err != nil {
		return out, err
	}
	var incArts []nex.NamedArtifact
	var taskArts []nex.TaskArtifact
	firstDig := ""
	for _, sk := range slices.Sorted(maps.Keys(p.artifactsCopy)) {
		if ref := p.artifactsCopy[sk]; ref.Digest != "" {
			if firstDig == "" {
				firstDig = ref.Digest
			}
			incArts, taskArts = append(incArts, nex.NamedArtifact{Name: sk, Ref: ref}), append(taskArts, nex.TaskArtifact{Slot: sk, Digest: ref.Digest})
		}
	}
	oldView, err := stores.Protocols.View(p.oldProtoID)
	if err != nil {
		return out, fmt.Errorf("load old V3 protocol %q: %w", p.oldProtoID, err)
	}
	oldTrDigest := oldView.TranscriptDigest
	if oldTrDigest == "" {
		rawSpec, _, _, _, expErr := stores.Protocols.ExportSignedBytes(p.oldProtoID)
		if expErr != nil {
			return out, fmt.Errorf("export raw V3 protocol %q spec: %w", p.oldProtoID, expErr)
		}
		oldSpec, dErr := nex.DecodeProtocolSpecV3Strict(rawSpec)
		if dErr != nil {
			return out, fmt.Errorf("decode V3 protocol %q spec: %w", p.oldProtoID, dErr)
		}
		if oldTrDigest, err = nex.ComputeProtocolV3TranscriptDigest(oldSpec, nex.ProtocolV3Transcript{ProtocolID: p.oldProtoID}); err != nil {
			return out, fmt.Errorf("digest empty V3 transcript %q: %w", p.oldProtoID, err)
		}
	}
	signedOldTerm, err := nex.SignTaskTerminalBindingV3(p.coordID, nex.TaskTerminalBindingV3{
		GoalID: p.goalID, TaskID: p.taskID, AuthorityID: p.coordPub.ID(), WorkerID: p.workerPub.ID(),
		ProtocolID: p.oldProtoID, SpecDigest: oldView.SpecDigest, TranscriptDigest: oldTrDigest, Generation: p.oldGen,
		FinalizedAtHeight: p.oldReturnByH, Outcome: nex.TaskIncomplete, WorkOutcome: nex.WorkAttempted,
		ResolutionOutcome: "incomplete", ProtocolPhase: "incomplete", IncompleteArtifacts: incArts, Artifacts: taskArts,
		ReasonHash: nex.Hash(fmt.Sprintf("healer swap_stalled_witness @%s -> @%s: %s", stalledWitness, p.replacementName, reason)),
	})
	if err != nil {
		return out, fmt.Errorf("sign V3 incomplete terminal %q: %w", taskName, err)
	}
	oldIdx, err := stores.Protocols.Finalize(p.oldProtoID, p.coordPub, signedOldTerm, nil, nex.TrustedSoDContextV3{})
	if err != nil {
		return out, fmt.Errorf("nexum finalize V3 stalled generation %d for %q: %w", p.oldGen, taskName, err)
	}
	if _, err := stores.Coordination.Finalize(p.oldLease, oldIdx.TerminalHead, p.oldReturnByH); err != nil {
		return out, fmt.Errorf("nexum coordinate finalize stalled generation %d for %q: %w", p.oldGen, taskName, err)
	}
	out.closedOldGen, out.oldIncHead = true, oldIdx.TerminalHead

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
	cLease, err := stores.Coordination.Claim(claimReq, nex.Sign(p.coordID, nex.ClaimSignatureDomain, claimReq), pSpec, p.newH)
	if err != nil {
		return out, fmt.Errorf("nexum Claim(%q gen %d): %w", taskName, p.nextGen, err)
	}
	claimV3, err := nex.SignTaskClaimV3(p.coordID, nex.TaskClaimV3{
		GoalID: p.goalID, TaskID: taskSpec.ID(), AuthorityID: p.coordPub.ID(), WorkerID: p.workerPub.ID(),
		RequestID: claimReq.RequestID, ProtocolID: pSpec.ProtocolID, SpecDigest: specDigest, ExpectedGeneration: p.oldGen,
		Generation: p.nextGen, LeaseUntilHeight: p.leaseUntil, ResolvedDependencies: resolvedDeps,
		ParentLease: p.swapParentLease, Envelope: p.swapEnvelope,
	})
	if err != nil {
		return out, fmt.Errorf("sign TaskClaimV3(%q gen %d): %w", taskName, p.nextGen, err)
	}
	if err := p.vault.PutClaimV3(cLease.ProtocolID, claimV3); err != nil {
		return out, err
	}
	out.newLease, out.commitHead, out.claimedNewGen = cLease, specDigest, true

	primaryDigest := ""
	if ref, ok := p.artifactsCopy["output"]; ok && ref.Digest != "" {
		primaryDigest = ref.Digest
	} else if firstDig != "" {
		primaryDigest = firstDig
	} else {
		primaryDigest = nex.Hash(nonEmpty(p.reportSummary, p.purpose))
	}
	out.newReport, err = nex.SignStageReport(p.workerID, nex.StageReport{
		ProtocolID: cLease.ProtocolID, SpecDigest: specDigest, StageID: "work", WorkerID: p.workerPub.ID(),
		Digest: primaryDigest, Summary: nonEmpty(p.reportSummary, p.purpose), SubmittedAt: p.now.Unix(),
	})
	if err != nil {
		return out, fmt.Errorf("sign V3 StageReport(%q gen %d): %w", taskName, p.nextGen, err)
	}
	rIdx, err := stores.Protocols.RecordTranscript(cLease.ProtocolID, nex.ProtocolV3Transcript{
		ProtocolID: cLease.ProtocolID, Stages: []nex.StageExecution{{StageID: "work", Report: &out.newReport, Status: nex.QuorumPending}},
	}, nil, nex.TrustedSoDContextV3{})
	if err != nil {
		return out, fmt.Errorf("nexum RecordTranscript(%q gen %d): %w", taskName, p.nextGen, err)
	}
	out.reportHead = rIdx.TranscriptDigest
	return out, nil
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

	m.refreshChildEligibilitySnapshot(ls)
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
	var res swapNexumOutcome
	var ioErr error
	if stores, _, releaseStores, sErr := ls.residency.Acquire(); sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for witness swap %q: %w", taskName, sErr)
	} else {
		res, ioErr = executeSwapNexumV3(stores, p, taskName, caller, signActor, stalledWitness, reason)
		releaseStores()
	}
	cp, wakes, remoteReviews, cancelStalled, primaryDigest, artBytes, eff, err := m.commitSwapStalledWitnessLocked(ls, p, caller, taskName, stalledWitness, reason, res, ioErr)
	m.runPostUnlockEffects(eff)
	if cancelStalled != nil {
		m.cancelRemoteTasksAsync(*cancelStalled)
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
		PriorGeneration: p.oldGen, NewGeneration: p.nextGen, StalledSeconds: p.stalledSec, Receipt: res.signedReceipt,
	}, nil
}

func (m *Manager) commitSwapStalledWitnessLocked(ls *liveSwarm, p *healerSwapPlan, caller, taskName, stalledWitness, reason string, res swapNexumOutcome, ioErr error) (*TaskRecord, []wakeRequest, []*MemberRecord, *RemoteTaskCancelRequest, string, []byte, postUnlockEffects, error) {
	ls.mu.Lock()
	var eff postUnlockEffects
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
			SwarmID: p.swarmID, Peer: strings.TrimSpace(sm.ComlinkPeer), MemberName: sm.Name, TaskName: taskName,
			Generation: p.oldGen, ConvID: sm.ConversationID, Reason: fmt.Sprintf("witness_swapped_for:@%s: %s", p.replacementName, reason),
		}
	}
	if ioErr != nil {
		var cancelStalled *RemoteTaskCancelRequest
		if res.claimedNewGen || res.closedOldGen {
			if res.closedOldGen {
				cancelStalled = snapshotStalledCancel()
			}
			cmd := swapWitnessTransition(p, lifecycle.WitnessSwapPriorClosed, nil, res.oldIncHead, 0)
			cmd.Reason = fmt.Sprintf("partial witness swap failure after closing gen %d: %v", p.oldGen, ioErr)
			if res.claimedNewGen {
				cmd = swapWitnessTransition(p, lifecycle.WitnessSwapLeaseCommitted, &res.newLease, res.commitHead, p.newH+1)
			}
			if _, err := ls.aggregate.ApplyWitnessSwap(taskName, p.opTok, cmd); err != nil {
				return nil, nil, nil, cancelStalled, "", nil, eff, errors.Join(ioErr, err)
			}
			_, _ = ls.aggregate.SetTaskReviewSlotState(taskName, nil, "", "")
			ls.setSlotSession(taskName, nil)
			ls.aggregate.Touch(p.now)
			ls.dirtySet.MarkMeta()
			ls.dirtySet.MarkTask(taskName)
			_ = ls.flushDirtyLocked()
		}
		return nil, nil, nil, cancelStalled, "", nil, eff, ioErr
	}
	cmd := swapWitnessTransition(p, lifecycle.WitnessSwapReported, &res.newLease, res.reportHead, p.newH+2)
	cmd.ReportHash = nex.Hash(res.newReport)
	rec, err := ls.aggregate.ApplyWitnessSwap(taskName, p.opTok, cmd)
	if err != nil {
		return nil, nil, nil, nil, "", nil, eff, err
	}
	if cleared, cErr := ls.aggregate.SetTaskReviewSlotState(taskName, nil, "", ""); cErr == nil {
		rec = cleared
	}
	ls.setSlotSession(taskName, nil)
	entry := m.finishHealerCommitLocked(ls, caller, "healer_swap_stalled_witness", taskName,
		fmt.Sprintf("Healer @%s swapped stalled witness @%s (%ds > 90s) -> @%s on task %q (gen %d -> %d): %s", caller, stalledWitness, p.stalledSec, p.replacementName, taskName, p.oldGen, p.nextGen, reason),
		res.reportHead, p.newWitnessList, map[string]string{
			"action": "swap_stalled_witness", "stalled_witness": stalledWitness, "replacement_witness": p.replacementName,
			"stalled_seconds": fmt.Sprintf("%d", p.stalledSec), "prior_generation": fmt.Sprintf("%d", p.oldGen), "new_generation": fmt.Sprintf("%d", p.nextGen),
		}, res.signedReceipt, p.now)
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
			prevWM := cloneMember(wm)
			if m.maybeCascadeRemoteVerifierForDispatchLocked(ls, wm, taskName) {
				cascadedRemote = true
				wm = cmp.Or(ls.aggregate.Member(wn), wm)
				if !ls.reviewEligibilityLocked(wm, rec).Allowed {
					wm = restoreMemberModelForTaskLocked(ls, prevWM, rec, p.now)
				}
			}
			if wm == nil || !ls.reviewEligibilityLocked(wm, rec).Allowed {
				continue
			}
			remoteReviews = append(remoteReviews, cloneMember(wm))
			continue
		}
		if wm.Transport == TransportExec || activeconv.IsSyntheticConvID(wm.ConversationID) {
			continue
		}
		prevWM := cloneMember(wm)
		if m.maybeCascadeLocalVerifierForDispatchLocked(ls, wm, taskName) {
			cascadedRemote = true
			if updated := ls.aggregate.Member(wn); updated != nil {
				wm = updated
			}
			if !ls.reviewEligibilityLocked(wm, rec).Allowed {
				wm = restoreMemberModelForTaskLocked(ls, prevWM, rec, p.now)
			}
		}
		if wm == nil || !ls.reviewEligibilityLocked(wm, rec).Allowed {
			continue
		}
		if wk, ok := newCommitmentWake(p.swarmID, wn, wm, entry.Seq,
			fmt.Sprintf("witness swap on task %q (gen %d; replaced stalled @%s)", taskName, p.nextGen, stalledWitness),
			fmt.Sprintf("- Review task %q (gen %d, assignee=@%s, sha256=%s) after witness swap (@%s -> @%s) -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\", park=true)`.",
				taskName, p.nextGen, p.assignee, shortStr(primaryDigest, 16), stalledWitness, p.replacementName, p.swarmID, taskName, p.swarmID, taskName),
			true, false); ok {
			wakes = append(wakes, wk)
		}
	}
	var artBytes []byte
	if len(remoteReviews) > 0 && primaryDigest != "" && ls.artifacts != nil {
		artBytes, _ = ls.artifacts.GetByDigest(primaryDigest)
	}
	if cascadedRemote {
		m.scheduleDirtyFlushLocked(ls)
	}
	return cloneTask(rec), wakes, remoteReviews, snapshotStalledCancel(), primaryDigest, artBytes, eff, nil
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

	preErr := func() error {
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
	if preErr != nil {
		return nil, preErr
	}
	defer func() {
		if opOwned || opTok != 0 {
			ls.mu.Lock()
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
		}
	}()
	blockedWriters = m.appendCrossSwarmWaitingTasks(ls, swarmID, wsURIs, pinnedPaths, blockedWriters)
	sort.Strings(blockedWriters)
	if canBreak, err := taskflow.TryAppEvalLivelockPinBreak(int64(len(blockedWriters)), isTerminal, int64(pinAge), int64(defaultHealerMinWitnessStall)); err != nil || !canBreak {
		return nil, fmt.Errorf("task %q review_pin is not livelocked (0 blocked waiting_paths writers and review_pin age %s <= %s)",
			taskName, pinAge.Truncate(time.Second), defaultHealerMinWitnessStall)
	}
	droppedPaths, affectedSwarms := m.pathIndex.DropReviewPin(swarmID, taskName)
	if len(droppedPaths) == 0 {
		return nil, fmt.Errorf("task %q review_pin was released concurrently", taskName)
	}
	if !slices.Contains(affectedSwarms, swarmID) {
		affectedSwarms = append(affectedSwarms, swarmID)
	}
	signedReceipt, sigErr := signHealerReceipt(callerVault, signActor, HealerActionReceipt{
		Action: "break_review_pin_livelock", SwarmID: swarmID, TaskName: taskName, Generation: taskGen, Actor: caller,
		StalledSeconds: int64(pinAge / time.Second), DroppedPaths: droppedPaths, UnblockedWriters: blockedWriters, Reason: reason, Timestamp: now,
	})
	if sigErr != nil {
		return nil, sigErr
	}
	var cp *TaskRecord
	if commitErr := func() error {
		ls.mu.Lock()
		defer func() { ls.releaseTaskOpLocked(taskName, opTok, opOwned); opTok, opOwned = 0, false; ls.mu.Unlock() }()
		if ls.aggregate.Status() != SwarmStatusActive {
			return fmt.Errorf("task %q no longer active after dropping review_pin", taskName)
		}
		rec, err := ls.aggregate.TouchTask(taskName, opTok, taskVersion, now)
		if err != nil {
			return err
		}
		_ = m.finishHealerCommitLocked(ls, caller, "healer_break_review_pin_livelock", taskName,
			fmt.Sprintf("Healer @%s dropped contested review_pin on task %q (paths=%s, unblocked=%s): %s", caller, taskName, strings.Join(droppedPaths, ","), nonEmpty(strings.Join(blockedWriters, ","), "none"), reason),
			"", nil, map[string]string{
				"action": "break_review_pin_livelock", "dropped_paths": strings.Join(droppedPaths, ","),
				"unblocked_writers": strings.Join(blockedWriters, ","), "pin_age_seconds": fmt.Sprintf("%d", int64(pinAge/time.Second)),
			}, signedReceipt, now)
		wsURIs, cp = slices.Clone(ls.aggregate.WorkspaceURIs()), cloneTask(rec)
		return nil
	}(); commitErr != nil {
		return nil, commitErr
	}
	m.notifyWorkspaceLeaseChanged(swarmID, wsURIs)
	m.DrainWaitingPathsForSwarms(affectedSwarms)
	m.syncActiveConvsIndex()
	return &BreakReviewPinLivelockResult{Task: cp, DroppedPaths: droppedPaths, UnblockedWriters: blockedWriters, AffectedSwarms: affectedSwarms, Receipt: signedReceipt}, nil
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
	out, err := taskflow.TryAppCheckAnyStringOverlap(normalizeHealerWSKeys(a), normalizeHealerWSKeys(b))
	return err == nil && out.ErrCode == 0 && out.Overlap
}

func (m *Manager) appendCrossSwarmWaitingTasks(skipLS *liveSwarm, swarmID string, wsURIs, pinnedPaths, blocked []string) []string {
	if m == nil || len(pinnedPaths) == 0 {
		return blocked
	}
	return collectWaitingChildPathBlocksLocked(m, swarmID, skipLS, wsURIs, pinnedPaths, blocked)
}

func (m *Manager) activeSwarmsSnapshot(skip *liveSwarm, activeOnly bool) []*liveSwarm {
	m.mu.RLock()
	out := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls != skip && (!activeOnly || ls.active.Load()) {
			out = append(out, ls)
		}
	}
	m.mu.RUnlock()
	return out
}

func collectWaitingChildPathBlocksLocked(m *Manager, swarmID string, skipLS *liveSwarm, wsURIs, pinnedPaths, blocked []string) []string {
	if len(wsURIs) == 0 || len(pinnedPaths) == 0 {
		return blocked
	}
	for _, otherLS := range m.activeSwarmsSnapshot(skipLS, true) {
		otherLS.mu.RLock()
		if otherLS.aggregate.Hydrated() && otherLS.aggregate.Status() == SwarmStatusActive && healerWSKeysOverlap(wsURIs, otherLS.aggregate.WorkspaceURIs()) && otherLS.aggregate.SwarmID() != swarmID {
			otherID := otherLS.aggregate.SwarmID()
			for _, other := range otherLS.aggregate.Tasks() {
				if other != nil && other.Status == TaskStatusWaitingPaths {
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
	prep := func(in []string) []string {
		out := make([]string, len(in))
		for i, p := range in {
			out[i] = f5ClampUTF8(p+"/", 256)
			if p == "." {
				out[i] = "."
			}
		}
		return out
	}
	pa, pb := prep(cleanA), prep(cleanB)
	for sa := 0; sa < len(pa); sa += 256 {
		ca := pa[sa:min(len(pa), sa+256)]
		for sb := 0; sb < len(pb); sb += 256 {
			if out, err := taskflow.TryAppEvalPathsOverlapAny(ca, pb[sb:min(len(pb), sb+256)]); err == nil && out.ErrCode == 0 && out.Overlap {
				return true
			}
		}
	}
	return false
}

// RunWorkingStallWatchdog sweeps every active working member in swarmID (including @coordinator
// and workers/verifiers), evaluating zero-output stall thresholds (120s default, 240s when
// context_tokens >= 250000) strictly from last_model_step_at without letting SYSTEM_MESSAGE wakes
// reset the stall clock. Stalled members with no running child task switch off unhealthy/stalled
// pools via preflight unless strict_model_pin or all eligible fallback pools are exhausted.
func (m *Manager) RunWorkingStallWatchdog(ctx context.Context, swarmID string, opts ...StallWatchdogOption) []StallWatchdogResult {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return nil
	}
	baseReq := StallWatchdogRequest{SwarmID: strings.TrimSpace(swarmID)}
	for _, opt := range opts {
		if opt != nil {
			opt(&baseReq)
		}
	}
	ls, err := m.getLive(baseReq.SwarmID)
	if err != nil {
		return nil
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil
	}
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.Unlock()
		return nil
	}
	type candidateMember struct {
		name     string
		taskName string
	}
	var members []candidateMember
	activeTaskByMember := make(map[string]string)
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			activeTaskByMember[normalizeMemberName(t.Assignee)] = t.Name
		}
	}
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || mem.State != MemberStateWorking {
			continue
		}
		members = append(members, candidateMember{
			name:     mem.Name,
			taskName: activeTaskByMember[normalizeMemberName(mem.Name)],
		})
	}
	ls.mu.Unlock()

	sort.Slice(members, func(i, j int) bool {
		if members[i].name == RoleCoordinator && members[j].name != RoleCoordinator {
			return true
		}
		if members[j].name == RoleCoordinator && members[i].name != RoleCoordinator {
			return false
		}
		return members[i].name < members[j].name
	})

	var results []StallWatchdogResult
	for _, cand := range members {
		req := baseReq
		req.MemberName = cand.name
		if req.TaskName == "" {
			req.TaskName = cand.taskName
		}
		res := m.EvaluateStallWatchdog(ctx, req)
		results = append(results, res)
	}
	return results
}

// RunAllWorkingStallWatchdogs runs RunWorkingStallWatchdog across all currently active swarms.
func (m *Manager) RunAllWorkingStallWatchdogs(ctx context.Context, opts ...StallWatchdogOption) []StallWatchdogResult {
	if m == nil {
		return nil
	}
	var out []StallWatchdogResult
	for _, ls := range m.activeSwarmsSnapshot(nil, true) {
		if ls == nil {
			continue
		}
		out = append(out, m.RunWorkingStallWatchdog(ctx, ls.swarmID, opts...)...)
	}
	return out
}
