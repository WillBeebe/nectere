package swarm

import (
	"cmp"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

const reviewOperationKind = "task_review_v1"

var ErrReviewOutcomeUnknown = errors.New("review outcome unknown; task remains fenced for reconciliation")

type reviewCheckpoint struct {
	Version            int
	Expected           lifecycle.TaskVersion
	Member             lifecycle.MemberIdentity
	Commit             lifecycle.ReviewCommit
	Record             ReviewRecord
	PolicySHA          string `json:"policy_sha256,omitempty"`
	ReviewerModelEnum  string `json:"reviewer_model_enum,omitempty"`
	ReviewerModelLabel string `json:"reviewer_model_label,omitempty"`
	ReviewerModelReq   string `json:"reviewer_model_requested,omitempty"`
	PeerAttested       bool   `json:"peer_attested,omitempty"`
}
type savedReview struct {
	Commit      lifecycle.ReviewCommit
	Receipt     lifecycle.ReviewReceipt
	Record      ReviewRecord
	SlotState   *ReviewSlotTaskState `json:"slot_state,omitempty"`
	V3Blocking  bool
	ProjectedAt time.Time
}
type journaledReview struct {
	journal    *statebackend.OperationJournal
	record     state.OperationRecord
	checkpoint reviewCheckpoint
	saved      savedReview
}

func (m *Manager) beginJournaledReviewLocked(ls *liveSwarm, checkpoint reviewCheckpoint) (*journaledReview, error) {
	if m == nil || m.operationJournal == nil {
		return nil, nil
	}
	if err := ls.persistDurableProjectionLocked(); err != nil {
		return nil, err
	}
	journal := m.operationJournal
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return nil, err
	}
	hash, err := journal.PutPayload(ls.swarmID, raw)
	if err != nil {
		return nil, err
	}
	opID := "review:" + state.OperationDigest([]byte(ls.swarmID+":"+checkpoint.Commit.ProtocolID+":"+checkpoint.Commit.Caller+":"+hash))
	now, rootID := time.Now().UTC(), ls.swarmID
	if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		rootID = ls.aggregate.Lineage().RootSwarmID
	}
	op := &journaledReview{journal: journal, checkpoint: checkpoint, record: state.OperationRecord{
		FormatVersion: state.OperationFormatVersion, OperationID: opID, Revision: 1, Kind: reviewOperationKind, Phase: state.OperationIntended,
		Actor: checkpoint.Commit.Caller, FenceOwner: opID, RootSwarmID: rootID, SwarmID: ls.swarmID, TaskName: checkpoint.Commit.TaskName,
		ExpectedGeneration: checkpoint.Expected.Generation, ExpectedProtocolHead: checkpoint.Expected.ProtocolHead, ExpectedStatus: checkpoint.Expected.Status,
		PayloadHash: hash, EvidenceHash: state.OperationDigest([]byte(checkpoint.Commit.ReportHash)), StagingRefs: []string{hash}, CreatedAt: now, UpdatedAt: now,
	}}
	if existing, err := journal.Get(ls.swarmID, opID); err == nil {
		if existing.PayloadHash != hash || existing.Kind != reviewOperationKind || existing.Phase != state.OperationIntended {
			return op, fmt.Errorf("review operation already exists in phase %s", existing.Phase)
		}
		op.record = existing
	} else if !errors.Is(err, os.ErrNotExist) {
		return op, err
	} else {
		stored, err := journal.Begin(op.record)
		if err != nil {
			return op, err
		}
		op.record = stored
	}
	return op, op.advance(state.OperationDispatching, "", "")
}

func (op *journaledReview) advance(phase, stage, reason string) error {
	next := state.CloneOperationRecord(op.record)
	next.Revision++
	next.Phase, next.Reason, next.UpdatedAt = phase, reason, time.Now().UTC()
	if stage != "" && !slices.Contains(next.CompletedStages, stage) {
		next.CompletedStages = append(next.CompletedStages, stage)
	}
	stored, err := op.journal.Advance(next, op.record.Revision)
	if err == nil {
		op.record = stored
	}
	return err
}
func (op *journaledReview) saveReceipt(saved savedReview) error {
	raw, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	op.saved = saved
	op.record.LastVerifiedReceipt, op.record.ReceiptHash = raw, state.OperationDigest(raw)
	return op.advance(state.OperationDispatching, "commitment", "")
}
func (ls *liveSwarm) retainReviewLocked(op *journaledReview, token uint64, cause error) error {
	holdErr := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID)
	if op.record.Phase == state.OperationIntended {
		// No signed attempt was entered. Leave the durable intended checkpoint
		// resumable after restart instead of converting a known non-attempt into
		// a permanent quarantine. An uncertain dispatch checkpoint stays fenced.
		return fmt.Errorf("%w (%s): %w", ErrReviewOutcomeUnknown, op.record.OperationID, errors.Join(cause, holdErr))
	}
	phase := state.OperationUnknown
	if op.record.Phase == state.OperationQuarantined {
		phase = state.OperationQuarantined
	}
	checkpointErr := op.advance(phase, "", cause.Error())
	return fmt.Errorf("%w (%s): %w", ErrReviewOutcomeUnknown, op.record.OperationID, errors.Join(cause, holdErr, checkpointErr))
}
func (ls *liveSwarm) finishJournaledReviewLocked(op *journaledReview, boardErr error) error {
	if op == nil {
		return nil
	}
	if boardErr != nil {
		return boardErr
	}
	if err := ls.persistDurableProjectionLocked(); err != nil {
		return err
	}
	return op.advance(state.OperationConfirmed, "projection", "")
}

func (m *Manager) reconcileReviewOperationsOnStartup() error {
	if m.operationJournal == nil {
		return nil
	}
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return err
	}
	for _, record := range records {
		if record.Kind != reviewOperationKind {
			continue
		}
		ls := m.swarms[record.SwarmID]
		if ls == nil || !ls.aggregate.Hydrated() {
			return fmt.Errorf("review operation %s belongs to unhydrated swarm", record.OperationID)
		}
		if record.Phase == state.OperationConfirmed {
			task := ls.aggregate.Task(record.TaskName)
			if task == nil || task.Generation < record.ExpectedGeneration {
				return fmt.Errorf("confirmed review %s projection missing", record.OperationID)
			}
			if task.Generation == record.ExpectedGeneration && !slices.ContainsFunc(task.Reviews, func(r ReviewRecord) bool { return r.Witness == record.Actor }) {
				return fmt.Errorf("confirmed review %s record missing", record.OperationID)
			}
			continue
		}
		if !ls.active.Load() {
			return fmt.Errorf("pending review %s belongs to inactive swarm", record.OperationID)
		}
		raw, err := m.operationJournal.ReadPayload(record.SwarmID, record.PayloadHash)
		if err != nil {
			return err
		}
		var checkpoint reviewCheckpoint
		if err := json.Unmarshal(raw, &checkpoint); err != nil {
			return err
		}
		if checkpoint.Version != 1 || checkpoint.Commit.TaskName != record.TaskName || checkpoint.Commit.Caller != record.Actor ||
			checkpoint.Expected.Generation != record.ExpectedGeneration || checkpoint.Expected.ProtocolHead != record.ExpectedProtocolHead || checkpoint.Expected.Status != record.ExpectedStatus ||
			checkpoint.Member.Name != record.Actor || checkpoint.Member.PublicID != checkpoint.Commit.ActorID {
			return fmt.Errorf("review checkpoint binding mismatch for %s", record.OperationID)
		}
		// An intended record proves the commitment attempt was never entered. Its
		// abandoned process reservation need not be restored; a retry may resume it.
		if record.Phase == state.OperationIntended {
			continue
		}
		op := &journaledReview{journal: m.operationJournal, record: record, checkpoint: checkpoint}
		if len(record.LastVerifiedReceipt) != 0 {
			if err := json.Unmarshal(record.LastVerifiedReceipt, &op.saved); err != nil {
				return err
			}
		}
		m.refreshChildEligibilitySnapshot(ls)
		stores, _, release, err := ls.residency.Acquire()
		if err != nil {
			return err
		}
		ls.mu.Lock()
		err = m.recoverReviewLocked(ls, stores, op)
		ls.mu.Unlock()
		release()
		if err != nil && !errors.Is(err, ErrReviewOutcomeUnknown) {
			return err
		}
	}
	return nil
}

func (m *Manager) recoverReviewLocked(ls *liveSwarm, stores *statebackend.NexumStores, op *journaledReview) error {
	cp, task := op.checkpoint, ls.aggregate.Task(op.record.TaskName)
	token, owned, err := ls.aggregate.AcquireTaskOperation(op.record.TaskName, 0)
	if err != nil {
		return err
	}
	defer ls.aggregate.ReleaseTaskOperation(op.record.TaskName, token, owned)
	if err := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID); err != nil {
		return err
	}
	reviewerMem := ls.aggregate.Member(cp.Member.Name)
	if task == nil || task.Generation != cp.Expected.Generation || task.ProtocolID != cp.Commit.ProtocolID || task.ReportHash != cp.Commit.ReportHash || !cp.Member.MatchesEnrollment(reviewerMem) {
		return ls.retainReviewLocked(op, token, errors.New("review recovery task/member generation changed"))
	}
	if op.record.Phase == state.OperationQuarantined {
		return ls.retainReviewLocked(op, token, errors.New("review remains quarantined"))
	}
	if cp.ReviewerModelEnum != "" && reviewerMem.ModelEnum != cp.ReviewerModelEnum {
		return ls.retainReviewLocked(op, token, errors.New("review recovery reviewer model changed"))
	}
	if cp.ReviewerModelLabel != "" && reviewerMem.ModelLabel != cp.ReviewerModelLabel {
		return ls.retainReviewLocked(op, token, errors.New("review recovery reviewer model label changed"))
	}
	if reviewerMem.Transport != TransportExec && hasRecordedModelGuide(cp.Record.ModelGuide) {
		if !cp.Record.ModelGuide.Allowed || !reviewGuideMatchesActive(cp.Record.ModelGuide) {
			return ls.retainReviewLocked(op, token, errors.New("review recovery recorded model guide is denied or stale"))
		}
		if cp.Commit.Attestation != nil && strings.TrimSpace(cp.Commit.Attestation.ModelID) != "" &&
			!attestedReviewerModelMatchesGuide(modelguide.Active(), cp.Commit.Attestation.ModelID, cp.Record.ModelGuide.Model, reviewerMem, false) {
			return ls.retainReviewLocked(op, token, errors.New("review recovery attested model mismatches recorded model guide"))
		}
	}
	if !attestationModelAndFamilyEqual(cp.Record.Attestation, cp.Commit.Attestation) {
		return ls.retainReviewLocked(op, token, errors.New("review recovery record attestation mismatches commit attestation"))
	}
	rDec, rErr := verifyReviewerEligibilityLocked(ls, reviewerMem, task, cp.Commit.Attestation, cp.PolicySHA)
	if rErr != nil {
		return ls.retainReviewLocked(op, token, fmt.Errorf("review recovery eligibility denied: %w", rErr))
	}
	protectedRemoteRec := isRemoteComlinkMember(reviewerMem) && isProtectedScope(rDec.EffectiveScope)
	provPolicySHA := nonEmpty(strings.TrimSpace(cp.PolicySHA), strings.TrimSpace(modelguide.EligibilityPolicySHA()))
	if protectedRemoteRec {
		if !cp.PeerAttested {
			return ls.retainReviewLocked(op, token, errors.New("review recovery protected remote review lacks peer-supplied attestation"))
		}
		cpRec := ReviewRecord{Witness: cp.Member.Name, WitnessID: cp.Commit.ActorID, AssessmentHash: cp.Commit.AssessmentHash, Attestation: cp.Commit.Attestation}
		if pErr := verifyRemoteReviewProvenanceLocked(ls, task, nil, &cpRec, rDec.EffectiveScope, provPolicySHA); pErr != nil {
			return ls.retainReviewLocked(op, token, fmt.Errorf("review recovery provenance invalid: %w", pErr))
		}
	}
	if len(op.record.LastVerifiedReceipt) == 0 {
		receipt, err := commitment.RecoverReviewReceipt(stores.Protocols, cp.Commit, cp.Expected.ProtocolHead)
		if err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
		record := cp.Record
		record.ReceiptHash, record.Timestamp = receipt.Head, op.record.CreatedAt
		op.saved = savedReview{Commit: cp.Commit, Receipt: receipt, Record: record, ProjectedAt: op.record.CreatedAt}
		// Unknown operations may be reconciled to confirmed, never re-dispatched.
		raw, err := json.Marshal(op.saved)
		if err != nil {
			return err
		}
		op.record.LastVerifiedReceipt, op.record.ReceiptHash = raw, state.OperationDigest(raw)
		if err := op.advance(op.record.Phase, "commitment", op.record.Reason); err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
	}
	commit := cp.Commit
	commit.Dissent = op.saved.Commit.Dissent
	if !reflect.DeepEqual(commit, op.saved.Commit) || op.saved.ProjectedAt.IsZero() || (cp.Commit.Dissent && !commit.Dissent) ||
		(!cp.Commit.Dissent && commit.Dissent && !op.saved.V3Blocking) || op.saved.Record.Assessment != cp.Record.Assessment ||
		op.saved.Record.ChallengeAssessment != cp.Record.ChallengeAssessment ||
		!attestationModelAndFamilyEqual(op.saved.Record.Attestation, cp.Commit.Attestation) {
		return ls.retainReviewLocked(op, token, errors.New("review recovery receipt changed immutable input"))
	}
	receipt, err := commitment.RecoverReviewReceipt(stores.Protocols, commit, cp.Expected.ProtocolHead)
	if err != nil || !reflect.DeepEqual(receipt, op.saved.Receipt) {
		return ls.retainReviewLocked(op, token, errors.Join(err, errors.New("review protocol receipt mismatch")))
	}
	if protectedRemoteRec {
		if pErr := verifyRemoteReviewProvenanceLocked(ls, task, op.saved.SlotState, &op.saved.Record, rDec.EffectiveScope, provPolicySHA); pErr != nil {
			return ls.retainReviewLocked(op, token, fmt.Errorf("review recovery saved provenance invalid: %w", pErr))
		}
	}
	ls.recordGuideOutcome(reviewObservation(op.saved.Record.ModelGuide, commit.Generation, commit.Dissent), receipt.Head)
	idx := slices.IndexFunc(task.Reviews, func(r ReviewRecord) bool { return r.Witness == cp.Commit.Caller })
	if idx >= 0 {
		if task.Reviews[idx].ReceiptHash != receipt.Head || task.Reviews[idx].AssessmentHash != commit.AssessmentHash {
			return ls.retainReviewLocked(op, token, errors.New("review projection conflicts with receipt"))
		}
		if protectedRemoteRec {
			if pErr := verifyRemoteReviewProvenanceLocked(ls, task, nil, &task.Reviews[idx], rDec.EffectiveScope, provPolicySHA); pErr != nil {
				return ls.retainReviewLocked(op, token, fmt.Errorf("review projection provenance invalid: %w", pErr))
			}
		}
	} else {
		result, err := ls.aggregate.CommitReview(task.Name, token, lifecycle.ReviewTransition{Expected: cp.Expected, Commit: commit, Receipt: receipt,
			Record: op.saved.Record, V3Blocking: op.saved.V3Blocking, Now: op.saved.ProjectedAt, Automatic: ls.aggregate.AutoSettle(), MaxRework: ls.aggregate.MaxAutoRework(), InfraRetryBudget: ls.aggregate.InfraRetryBudget()})
		if err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
		task = result.Task
		if op.saved.SlotState != nil {
			if nextTask, sErr := ls.aggregate.SetTaskReviewSlotState(task.Name, op.saved.SlotState, op.saved.SlotState.SubjectDigest, op.saved.SlotState.SettlementDigest); sErr == nil {
				task = nextTask
			}
		}
		member := ls.aggregate.Member(cp.Member.Name)
		member, err = ls.aggregate.RecordReviewActivity(lifecycle.ObserveEnrollment(member), task.Name, lifecycle.VersionOf(task), verifierRotationThresholdForMember(member), maxTime(member.LastActiveAt, op.saved.ProjectedAt))
		if err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
		if ls.treeTracker != nil {
			poolID := ls.swarmID
			if member.Inherited && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().VerifierPoolSwarmID != "" {
				poolID = ls.aggregate.Lineage().VerifierPoolSwarmID
			}
			ls.treeTracker.IncrementPoolVerifierCompleted(poolID, cp.Member.Name)
		}
	}
	ls.aggregate.Touch(maxTime(ls.aggregate.UpdatedAt(), op.saved.ProjectedAt))
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: task.Name, Action: "witness_reviewed"})
	if err != nil {
		return ls.retainReviewLocked(op, token, err)
	}
	found := false
	for _, entry := range entries {
		if entry.Meta["operation_id"] == op.record.OperationID {
			found = true
			ls.aggregate.ObserveBoardSequence(entry.Seq)
			ls.advanceRelevantBoardSeqLocked(entry)
		}
	}
	if !found {
		meta := map[string]string{"operation_id": op.record.OperationID, "dissent": fmt.Sprint(commit.Dissent)}
		if op.saved.Record.Attestation != nil && strings.HasPrefix(strings.TrimSpace(op.saved.Record.Attestation.MetadataHash), remoteReviewProvenancePrefix) {
			meta["peer_attested"] = "true"
			meta["eligibility_policy_sha256"] = provPolicySHA
			meta["review_provenance"] = strings.TrimSpace(op.saved.Record.Attestation.MetadataHash)
			meta["witness_id"] = strings.TrimSpace(cp.Commit.ActorID)
			if op.saved.Record.SlotVerdictDigest != "" {
				meta["slot_verdict_digest"] = op.saved.Record.SlotVerdictDigest
			}
		}
		_, err = m.appendBoardLocked(ls, BoardEntry{Kind: BoardKindCommitment, Action: "witness_reviewed", Author: cp.Member.Name, TaskName: task.Name,
			Channel: "task:" + task.Name, ReceiptHash: receipt.Head, Head: receipt.Head, Text: fmt.Sprintf("Recovered verified witness review by @%s: %s", cp.Member.Name, strings.TrimSpace(op.saved.Record.Assessment)),
			Meta: meta})
	}
	if err := ls.finishJournaledReviewLocked(op, err); err != nil {
		return ls.retainReviewLocked(op, token, err)
	}
	return ls.aggregate.CompleteTaskOperationHold(task.Name, token, op.record.OperationID)
}

func reviewEligibilityPolicyMatches(recordedSHA, expectedSHA string, effectiveScope modelguide.ProtectedScope) bool {
	expected := strings.TrimSpace(nonEmpty(expectedSHA, modelguide.EligibilityPolicySHA()))
	if expected == "" {
		return false
	}
	recorded := strings.TrimSpace(recordedSHA)
	if recorded != "" {
		return recorded == expected
	}
	return !isProtectedScope(effectiveScope)
}

func unattestedEligibilityDecision(scope modelguide.ProtectedScope, policySHA string, advice modelguide.Advice, detail string) modelguide.EligibilityDecision {
	advice.Allowed = false
	advice.Score = 0
	advice.Brief = ""
	advice.Reason = modelguide.OutcomeHoldUnattested + ": " + detail
	return modelguide.EligibilityDecision{
		Schema:         modelguide.EligibilitySchema,
		Verdict:        "hold",
		Reason:         "unattested",
		Code:           modelguide.OutcomeHoldUnattested,
		Allowed:        false,
		PolicySHA:      nonEmpty(strings.TrimSpace(policySHA), modelguide.EligibilityPolicySHA()),
		Advice:         advice,
		EffectiveScope: scope,
		Error:          detail,
	}
}

// hasRecordedModelGuide reports whether adv carries any non-zero guide field
// (including populated explicit denials where Model is empty). Strictly
// zero-value policy.Advice remains treated as absent for legacy compatibility.
func hasRecordedModelGuide(adv policy.Advice) bool {
	return adv != (policy.Advice{})
}

func reviewGuideMatchesActive(adv policy.Advice) bool {
	if !hasRecordedModelGuide(adv) {
		return true
	}
	if !adv.Allowed {
		return false
	}
	model := strings.TrimSpace(adv.Model)
	if model == "" {
		return false
	}
	cat := modelguide.Active()
	if modelguide.Err() != nil || cat == nil {
		return false
	}
	digest := strings.TrimSpace(adv.Digest)
	if digest == "" {
		return false
	}
	work := adv.Work
	if !work.Valid() {
		work = modelguide.Work{Role: "research", ReadOnly: true}
	}
	cur := cat.Evaluate(model, work)
	return cur.Model == model && cur.Allowed && cur.Digest == digest
}

func memberWithModelOverride(base *MemberRecord, enum, label, requested, providerFamily string) *MemberRecord {
	var cp MemberRecord
	if base != nil {
		cp = *cloneMember(base)
	}
	cp.ModelEnum = strings.TrimSpace(enum)
	cp.ModelLabel = strings.TrimSpace(label)
	cp.ModelRequested = strings.TrimSpace(requested)
	if pf := strings.TrimSpace(providerFamily); pf != "" {
		cp.ModelFamily = pf
		cp.ProviderFamily = pf
	} else {
		fam := inferModelFamily(cp.ModelLabel, cp.ModelEnum, cp.ModelRequested)
		cp.ModelFamily = fam
		cp.ProviderFamily = fam
	}
	return &cp
}

func isEffortToken(s string) bool {
	switch s {
	case "low", "medium", "high", "xhigh", "max", "minimal", "highest", "thinking":
		return true
	}
	return false
}

func splitModelEffort(raw string) (explicit, suffix string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ""
	}
	base, eff := codexmodel.SplitEffort(trimmed)
	if tok := strings.ToLower(strings.TrimSpace(eff)); isEffortToken(tok) {
		explicit = tok
		trimmed = base
	}
	norm := policy.Normalize(trimmed)
	if i := strings.LastIndexByte(norm, '-'); i > 0 {
		if tok := norm[i+1:]; isEffortToken(tok) {
			suffix = tok
		}
	}
	return explicit, suffix
}

func modelEffortMismatch(expected, actual string) bool {
	eExp, eSuf := splitModelEffort(expected)
	aExp, aSuf := splitModelEffort(actual)
	if eExp != "" || aExp != "" {
		if eExp != "" && aExp != "" {
			return eExp != aExp
		}
		if eExp != "" && aSuf != "" {
			return eExp != aSuf
		}
		if aExp != "" && eSuf != "" {
			return aExp != eSuf
		}
		return eExp != ""
	}
	return eSuf != "" && aSuf != "" && eSuf != aSuf
}

func hasMixedChainHints(task *TaskRecord, mem *MemberRecord) bool {
	var hints []string
	if task != nil {
		hints = append(hints, task.Name, task.Purpose, task.Scope, task.RequiredAgent)
		hints = append(hints, task.OwnedPaths...)
		hints = append(hints, task.ReadPaths...)
		hints = append(hints, task.CapabilityTags...)
	}
	if mem != nil {
		hints = append(hints, mem.Agent, mem.Brief)
		hints = append(hints, mem.CapabilityTags...)
	}
	_, _, mixed, _ := classifyEligibilityScope(task != nil && task.ReadOnly, hints...)
	return mixed
}

func reportModelStableWithPolicy(task *TaskRecord, mem *MemberRecord, supplied *nex.ExecutionAttestation, recordedPolicySHA string) bool {
	if task == nil || mem == nil {
		return false
	}
	curPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curPolicySHA == "" {
		return false
	}
	if recSHA := strings.TrimSpace(recordedPolicySHA); recSHA != "" && recSHA != curPolicySHA {
		return false
	}
	if task.ClaimModelSHA256 == "" || claimModelSHA256(mem) != task.ClaimModelSHA256 {
		return false
	}
	id := reportModelID(mem)
	if id == "" {
		return false
	}
	cat := modelguide.Active()
	if modelguide.Err() != nil || cat == nil {
		return false
	}
	if hasRecordedModelGuide(task.ModelGuide) {
		if !task.ModelGuide.Allowed || !reviewGuideMatchesActive(task.ModelGuide) {
			return false
		}
		if model := strings.TrimSpace(task.ModelGuide.Model); model == "" || cat.Match(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested) != model {
			return false
		}
	}
	enumStr := strings.TrimSpace(mem.ModelEnum)
	labelStr := strings.TrimSpace(mem.ModelLabel)
	reqStr := strings.TrimSpace(mem.ModelRequested)
	if enumStr != "" && labelStr != "" {
		em, lm := cat.Match(enumStr), cat.Match(labelStr)
		if em != "default" && lm != "default" && em != lm {
			return false
		}
		if modelEffortMismatch(enumStr, labelStr) {
			return false
		}
	}
	if reqStr != "" && !isAutoQueryString(reqStr) && (enumStr != "" || labelStr != "") {
		if cat.Match(reqStr) != cat.Match(enumStr, labelStr) {
			return false
		}
		if modelEffortMismatch(reqStr, nonEmpty(enumStr, labelStr)) {
			return false
		}
	}
	if hasMixedChainHints(task, mem) {
		return false
	}
	if supplied != nil {
		if attFam := strings.TrimSpace(supplied.ProviderFamily); attFam != "" && strings.TrimSpace(mem.ModelFamily) != "" &&
			!strings.EqualFold(attFam, strings.TrimSpace(mem.ModelFamily)) {
			return false
		}
		if supplied.EscalationRung > 0 && mem.EscalationRung > 0 && supplied.EscalationRung != uint32(mem.EscalationRung) {
			return false
		}
		if attID := strings.TrimSpace(supplied.ModelID); attID != "" {
			if attID != id || cat.Match(attID) != cat.Match(id) {
				return false
			}
			return !modelEffortMismatch(id, attID) && !modelEffortMismatch(attID, id)
		}
	}
	// The local default attestation reflects the member snapshot. A remote
	// executor needs to supply its own concrete model identity.
	return !isRemoteComlinkMember(mem)
}

func isRemoteComlinkMember(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	return mem.Transport == TransportComlink || strings.HasPrefix(strings.TrimSpace(mem.ConversationID), "comlink:")
}

func attestationModelAndFamilyEqual(a, b *nex.ExecutionAttestation) bool {
	var aID, aFam, bID, bFam string
	if a != nil {
		aID, aFam = strings.TrimSpace(a.ModelID), strings.TrimSpace(a.ProviderFamily)
	}
	if b != nil {
		bID, bFam = strings.TrimSpace(b.ModelID), strings.TrimSpace(b.ProviderFamily)
	}
	return aID == bID && strings.EqualFold(aFam, bFam)
}

func hasConcretePeerModelAttestation(att *nex.ExecutionAttestation) bool {
	if att == nil {
		return false
	}
	id := strings.TrimSpace(att.ModelID)
	return id != "" && !isAutoQueryString(id)
}

const (
	remoteReviewProvenanceDomain = "nectere/remote-review-provenance/v1"
	remoteReviewProvenancePrefix = "peer-v1:"
)

type remoteReviewProvenancePayload struct {
	SwarmID        string `json:"swarm_id"`
	TaskName       string `json:"task_name"`
	TaskID         string `json:"task_id"`
	Generation     uint64 `json:"generation"`
	ProtocolID     string `json:"protocol_id"`
	ReportHash     string `json:"report_hash"`
	SubjectDigest  string `json:"subject_digest"`
	Witness        string `json:"witness"`
	WitnessID      string `json:"witness_id"`
	ModelID        string `json:"model_id"`
	ProviderFamily string `json:"provider_family"`
	AssessmentHash string `json:"assessment_hash"`
	PolicySHA      string `json:"policy_sha256"`
	PeerAttested   bool   `json:"peer_attested"`
}

func buildRemoteReviewProvenancePayload(ls *liveSwarm, task *TaskRecord, slotState *ReviewSlotTaskState, witness, witnessID string, att *nex.ExecutionAttestation, assessHash, policySHA string) (remoteReviewProvenancePayload, error) {
	if ls == nil || task == nil || !hasConcretePeerModelAttestation(att) {
		return remoteReviewProvenancePayload{}, errors.New("missing task or concrete peer attestation")
	}
	wName := strings.TrimSpace(witness)
	wID := strings.TrimSpace(witnessID)
	pSHA := strings.TrimSpace(policySHA)
	if wName == "" || wID == "" || pSHA == "" {
		return remoteReviewProvenancePayload{}, errors.New("missing witness identity or eligibility policy digest")
	}
	subj := strings.TrimSpace(task.ReviewSubjectDigest)
	if subj == "" && slotState != nil {
		subj = strings.TrimSpace(slotState.SubjectDigest)
	}
	if subj == "" && task.ReviewSlotState != nil {
		subj = strings.TrimSpace(task.ReviewSlotState.SubjectDigest)
	}
	return remoteReviewProvenancePayload{
		SwarmID:        strings.TrimSpace(ls.aggregate.SwarmID()),
		TaskName:       strings.TrimSpace(task.Name),
		TaskID:         strings.TrimSpace(task.TaskID),
		Generation:     task.Generation,
		ProtocolID:     strings.TrimSpace(task.ProtocolID),
		ReportHash:     strings.TrimSpace(task.ReportHash),
		SubjectDigest:  subj,
		Witness:        wName,
		WitnessID:      wID,
		ModelID:        strings.TrimSpace(att.ModelID),
		ProviderFamily: strings.ToLower(strings.TrimSpace(att.ProviderFamily)),
		AssessmentHash: strings.TrimSpace(assessHash),
		PolicySHA:      pSHA,
		PeerAttested:   true,
	}, nil
}

func signRemoteReviewProvenanceLocked(ls *liveSwarm, task *TaskRecord, slotState *ReviewSlotTaskState, witness, witnessID string, att *nex.ExecutionAttestation, assessHash, policySHA string) (string, error) {
	if ls == nil || ls.vault == nil {
		return "", errors.New("missing coordinator keyvault for remote review provenance")
	}
	payload, err := buildRemoteReviewProvenancePayload(ls, task, slotState, witness, witnessID, att, assessHash, policySHA)
	if err != nil {
		return "", err
	}
	sig, err := ls.vault.SignDomain(RoleCoordinator, remoteReviewProvenanceDomain, payload)
	if err != nil {
		return "", err
	}
	return remoteReviewProvenancePrefix + base64.RawURLEncoding.EncodeToString(sig), nil
}

func verifyRemoteReviewProvenanceLocked(ls *liveSwarm, task *TaskRecord, slotState *ReviewSlotTaskState, rv *ReviewRecord, scope modelguide.ProtectedScope, expectedPolicySHA string) error {
	fail := func(detail string) error {
		return checkEligibility(unattestedEligibilityDecision(scope, expectedPolicySHA, modelguide.Advice{}, detail), RoleVerifier)
	}
	if ls == nil || ls.vault == nil || task == nil || rv == nil || !hasConcretePeerModelAttestation(rv.Attestation) {
		return fail("protected remote review lacks durable peer-attested provenance")
	}
	meta := strings.TrimSpace(rv.Attestation.MetadataHash)
	if !strings.HasPrefix(meta, remoteReviewProvenancePrefix) {
		return fail("protected remote review lacks durable peer-attested provenance marker")
	}
	sig, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(meta, remoteReviewProvenancePrefix))
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fail("protected remote review provenance signature is malformed")
	}
	coordPub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if err != nil || !ok {
		return fail("coordinator identity unavailable to verify remote review provenance")
	}
	if task.ReviewSlotState != nil && strings.TrimSpace(task.ReviewSubjectDigest) != "" &&
		strings.TrimSpace(task.ReviewSlotState.SubjectDigest) != "" &&
		strings.TrimSpace(task.ReviewSubjectDigest) != strings.TrimSpace(task.ReviewSlotState.SubjectDigest) {
		return fail("protected remote review subject digest mismatch with slot state")
	}
	payload, err := buildRemoteReviewProvenancePayload(ls, task, slotState, rv.Witness, rv.WitnessID, rv.Attestation, rv.AssessmentHash, expectedPolicySHA)
	if err != nil {
		return fail("protected remote review provenance binding incomplete: " + err.Error())
	}
	if err := nex.Verify(coordPub, remoteReviewProvenanceDomain, payload, sig); err != nil {
		return fail("protected remote review provenance does not match witness, subject, or active eligibility policy")
	}
	return nil
}

// verifyRemoteReviewReceiptBoardLocked requires a matching durable commitment board
// entry binding rv.ReceiptHash, witness identity, optional slot verdict digest, and
// review-time PolicySHA to rv.Attestation.MetadataHash. Callers must hold ls.mu.Lock().
func verifyRemoteReviewReceiptBoardLocked(ls *liveSwarm, task *TaskRecord, rv *ReviewRecord, scope modelguide.ProtectedScope, expectedPolicySHA string) error {
	fail := func(detail string) error {
		return checkEligibility(unattestedEligibilityDecision(scope, expectedPolicySHA, modelguide.Advice{}, detail), RoleVerifier)
	}
	rHash := strings.TrimSpace(rv.ReceiptHash)
	if rHash == "" {
		return fail("protected remote review missing receipt hash")
	}
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: task.Name, Action: "witness_reviewed"})
	if err != nil {
		return fail("unable to query durable review commitment log: " + err.Error())
	}
	wantMeta := strings.TrimSpace(rv.Attestation.MetadataHash)
	wantPolicy := strings.TrimSpace(expectedPolicySHA)
	wantWitID := strings.TrimSpace(rv.WitnessID)
	wantSlotDig := strings.TrimSpace(rv.SlotVerdictDigest)
	for _, entry := range entries {
		if entry.Kind != BoardKindCommitment || entry.Author != rv.Witness {
			continue
		}
		if strings.TrimSpace(entry.ReceiptHash) != rHash || strings.TrimSpace(entry.Head) != rHash {
			continue
		}
		if entry.Meta["peer_attested"] != "true" ||
			strings.TrimSpace(entry.Meta["eligibility_policy_sha256"]) != wantPolicy ||
			strings.TrimSpace(entry.Meta["review_provenance"]) != wantMeta ||
			strings.TrimSpace(entry.Meta["witness_id"]) != wantWitID {
			continue
		}
		if wantSlotDig != strings.TrimSpace(entry.Meta["slot_verdict_digest"]) {
			continue
		}
		return nil
	}
	return fail("protected remote review lacks matching durable receipt commitment binding")
}

func applyRecordedPolicyCheck(dec modelguide.EligibilityDecision, recordedSHA string) modelguide.EligibilityDecision {
	curSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curSHA == "" || strings.TrimSpace(dec.PolicySHA) != curSHA {
		return unresolvedEligibilityDecision(dec.EffectiveScope, "eligibility policy digest missing or mismatched")
	}
	if (dec.Allowed || dec.Code == modelguide.OutcomeHoldUnavailable) && !reviewEligibilityPolicyMatches(recordedSHA, curSHA, dec.EffectiveScope) {
		return unattestedEligibilityDecision(dec.EffectiveScope, curSHA, dec.Advice, "eligibility policy digest mismatch")
	}
	return dec
}

func verifyWorkerReportEligibilityLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord, supplied *nex.ExecutionAttestation, recordedPolicySHA string, stableModel bool, workOutcome nex.WorkOutcome) (modelguide.EligibilityDecision, error) {
	if ls == nil || mem == nil || task == nil {
		return unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "missing swarm, worker, or task"), errors.New("missing worker or task for report eligibility check")
	}
	if mem.Transport != TransportExec && hasRecordedModelGuide(task.ModelGuide) {
		if !task.ModelGuide.Allowed || !reviewGuideMatchesActive(task.ModelGuide) {
			return unattestedEligibilityDecision(classifyTaskRecordScope(task, true), modelguide.EligibilityPolicySHA(), task.ModelGuide, "claimed model guide is denied or stale"),
				errors.New("model guide declined worker report (hold:unattested): claimed model guide is denied or stale")
		}
	}
	dec := applyRecordedPolicyCheck(ls.eligibilityForTaskLocked(mem, task), recordedPolicySHA)
	if !dec.Allowed {
		return dec, checkEligibility(dec, RoleWorker)
	}
	protectedRemote := isRemoteComlinkMember(mem) && isProtectedScope(dec.EffectiveScope)
	if protectedRemote && workOutcome == nex.WorkCompleted && !hasConcretePeerModelAttestation(supplied) {
		u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "protected remote report requires concrete peer-supplied model attestation")
		return u, checkEligibility(u, RoleWorker)
	}
	if supplied != nil {
		if attID := strings.TrimSpace(supplied.ModelID); attID != "" {
			attMem := memberWithModelOverride(mem, attID, "", "", strings.TrimSpace(supplied.ProviderFamily))
			attDec := applyRecordedPolicyCheck(ls.eligibilityForTaskLocked(attMem, task), recordedPolicySHA)
			if !attDec.Allowed {
				return attDec, checkEligibility(attDec, RoleWorker)
			}
			if isProtectedScope(dec.EffectiveScope) && mem.Transport != TransportExec && attID != reportModelID(mem) {
				u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested report model does not match leased worker model")
				return u, checkEligibility(u, RoleWorker)
			}
		} else if attFam := strings.TrimSpace(supplied.ProviderFamily); attFam != "" && !strings.EqualFold(attFam, strings.TrimSpace(mem.ModelFamily)) {
			attMem := memberWithModelOverride(mem, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, attFam)
			attDec := applyRecordedPolicyCheck(ls.eligibilityForTaskLocked(attMem, task), recordedPolicySHA)
			if !attDec.Allowed {
				return attDec, checkEligibility(attDec, RoleWorker)
			}
		}
	}
	if isProtectedScope(dec.EffectiveScope) && mem.Transport != TransportExec && workOutcome == nex.WorkCompleted && !stableModel {
		u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "report model chain is unstable or unattested for protected task")
		return u, checkEligibility(u, RoleWorker)
	}
	return dec, nil
}

// staleReviewerModelError wraps the narrow OutcomeHoldUnattested error emitted
// when every prior reviewer eligibility check passed and only the final
// enrolled-model comparison failed for attID != mem.ModelEnum.
type staleReviewerModelError struct{ err error }

func (e staleReviewerModelError) Error() string { return e.err.Error() }
func (e staleReviewerModelError) Unwrap() error { return e.err }

func verifyReviewerEligibilityLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord, supplied *nex.ExecutionAttestation, recordedPolicySHA string) (modelguide.EligibilityDecision, error) {
	if ls == nil || mem == nil || task == nil {
		return unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "missing swarm, reviewer, or task"), errors.New("missing reviewer or task for eligibility check")
	}
	dec := applyRecordedPolicyCheck(ls.reviewEligibilityLocked(mem, task), recordedPolicySHA)
	if !dec.Allowed {
		return dec, checkEligibility(dec, RoleVerifier)
	}
	protectedRemote := isRemoteComlinkMember(mem) && isProtectedScope(dec.EffectiveScope)
	if protectedRemote && !hasConcretePeerModelAttestation(supplied) {
		u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "protected remote review requires concrete peer-supplied model attestation")
		return u, checkEligibility(u, RoleVerifier)
	}
	if supplied != nil {
		attFam := strings.TrimSpace(supplied.ProviderFamily)
		attID := strings.TrimSpace(supplied.ModelID)
		memFam := nonEmpty(strings.TrimSpace(mem.ModelFamily), strings.TrimSpace(mem.ProviderFamily))
		if attFam != "" && memFam != "" && !strings.EqualFold(attFam, memFam) {
			u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested reviewer provider family mismatch")
			return u, checkEligibility(u, RoleVerifier)
		}
		if supplied.EscalationRung > 0 && mem.EscalationRung > 0 && supplied.EscalationRung != uint32(mem.EscalationRung) {
			u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested reviewer escalation rung mismatch")
			return u, checkEligibility(u, RoleVerifier)
		}
		if attID != "" {
			if attFam != "" {
				if inferred := strings.TrimSpace(inferModelFamily("", attID, "")); inferred != "" && inferred != "other" && !strings.EqualFold(attFam, inferred) {
					u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested reviewer model does not match attested provider family")
					return u, checkEligibility(u, RoleVerifier)
				}
			}
			attMem := memberWithModelOverride(mem, attID, "", "", attFam)
			attDec := applyRecordedPolicyCheck(ls.reviewEligibilityLocked(attMem, task), recordedPolicySHA)
			if !attDec.Allowed {
				return attDec, checkEligibility(attDec, RoleVerifier)
			}
			memID := reportModelID(mem)
			if protectedRemote && (memID == "" || attID != memID) {
				u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested reviewer model does not match enrolled remote member model")
				return u, checkEligibility(u, RoleVerifier)
			}
			if mem.Transport != TransportExec && memID != "" && isProtectedScope(dec.EffectiveScope) && attID != memID {
				u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested reviewer model does not match enrolled member model")
				return u, checkEligibility(u, RoleVerifier)
			}
			if mem.Transport != TransportExec {
				cat := modelguide.Active()
				if modelguide.Err() != nil || cat == nil {
					u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "modelguide catalog unavailable")
					return u, checkEligibility(u, RoleVerifier)
				}
				enrolledModel := strings.TrimSpace(dec.Advice.Model)
				if enrolledModel == "" {
					enrolledModel = cat.Match(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
				}
				if enrolledModel != "" && (enrolledModel != "default" || strings.TrimSpace(mem.ModelEnum) != "") {
					if !attestedReviewerModelMatchesGuide(cat, attID, enrolledModel, mem, false) {
						u := unattestedEligibilityDecision(dec.EffectiveScope, dec.PolicySHA, dec.Advice, "attested reviewer model does not match enrolled member model")
						err := checkEligibility(u, RoleVerifier)
						if !protectedRemote && !isProtectedScope(dec.EffectiveScope) && !strings.EqualFold(attID, strings.TrimSpace(mem.ModelEnum)) {
							return u, staleReviewerModelError{err: err}
						}
						return u, err
					}
					// Keep dec so opaque/coarser-checkpoint attestations matching
					// mem.ModelEnum do not downgrade the recorded guide to "default"
					// or a coarser checkpoint ID.
					return dec, nil
				}
			}
			return attDec, nil
		}
	}
	return dec, nil
}

func cascadeEntryMatchesCurrentEnrollment(entry BoardEntry, caller string, callerMem *MemberRecord) bool {
	if callerMem == nil || !slices.Contains(entry.Mentions, caller) {
		return false
	}
	pubID := strings.TrimSpace(callerMem.PublicID)
	convID := strings.TrimSpace(callerMem.ConversationID)
	if pubID == "" && convID == "" {
		return false
	}
	if pubID != "" && strings.TrimSpace(entry.Meta["member_public_id"]) != pubID {
		return false
	}
	if convID != "" && strings.TrimSpace(entry.Meta["member_conv_id"]) != convID {
		return false
	}
	if !callerMem.CreatedAt.IsZero() {
		if !entry.Timestamp.IsZero() && entry.Timestamp.Before(callerMem.CreatedAt) {
			return false
		}
		if rawCreated := strings.TrimSpace(entry.Meta["member_created_at"]); rawCreated != "" &&
			rawCreated != callerMem.CreatedAt.UTC().Format(time.RFC3339Nano) {
			return false
		}
	}
	fromEnum := strings.TrimSpace(entry.Meta["from_enum"])
	toEnum := strings.TrimSpace(entry.Meta["to_enum"])
	return fromEnum != "" && toEnum != "" && fromEnum != toEnum
}

func cascadeEntryMatchesPriorModel(cat *modelguide.Catalog, entry BoardEntry, attID, attFam, memFam string) bool {
	fromEnum := strings.TrimSpace(entry.Meta["from_enum"])
	fromModel := strings.TrimSpace(entry.Meta["from_model"])
	fromReq := strings.TrimSpace(entry.Meta["from_requested"])
	if fromEnum == "" {
		return false
	}
	nonAutoFromReq := fromReq
	if isAutoQueryString(nonAutoFromReq) {
		nonAutoFromReq = ""
	}
	attInferred := strings.TrimSpace(inferModelFamily("", attID, ""))
	fromInferred := strings.TrimSpace(inferModelFamily(fromModel, fromEnum, nonAutoFromReq))
	attConcrete := attInferred != "" && attInferred != "other"
	fromConcrete := fromInferred != "" && fromInferred != "other"
	if attFam != "" {
		if attConcrete && !strings.EqualFold(attFam, attInferred) {
			return false
		}
		if fromConcrete {
			if !strings.EqualFold(attFam, fromInferred) {
				return false
			}
		} else if memFam != "" && !strings.EqualFold(attFam, memFam) {
			return false
		}
	} else if attConcrete && fromConcrete && !strings.EqualFold(attInferred, fromInferred) {
		return false
	}
	if attID == fromEnum {
		return true
	}
	if cat == nil || modelguide.Err() != nil {
		return false
	}
	attMatched := strings.TrimSpace(cat.Match(attID))
	if attMatched == "" || attMatched == "default" {
		return false
	}
	fromMatched := strings.TrimSpace(cat.Match(fromEnum, fromModel, nonAutoFromReq))
	if fromMatched == "" || fromMatched == "default" || attMatched != fromMatched {
		return false
	}
	if hasConflictingEffortTokens(attID, fromEnum, fromModel, nonAutoFromReq) {
		return false
	}
	if modelEffortMismatch(fromMatched, attID) || modelEffortMismatch(fromEnum, attID) {
		return false
	}
	return true
}

// tryHandleStaleRemoteQuotaDissentLocked records a late remote verifier 429
// notification as a non-voting quota event only when verifyReviewerEligibilityLocked
// failed solely with staleReviewerModelError and a coordinator-recorded
// model_cascaded chain bound to the current enrollment proves the attested model
// matches an exact prior model (or canonical alias without effort/family conflict)
// from a distinct known bucket. Callers must hold ls.mu.Lock().
func (m *Manager) tryHandleStaleRemoteQuotaDissentLocked(ls *liveSwarm, callerMem *MemberRecord, rec *TaskRecord, caller, taskName string, req WitnessReviewRequest, revEligErr error) bool {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() || callerMem == nil || rec == nil {
		return false
	}
	if callerMem.State == MemberStateKilled || callerMem.Role != RoleVerifier || !isRemoteComlinkMember(callerMem) {
		return false
	}
	if !req.Dissent || !reviewpolicy.IsQuotaExhaustedReview(req.Assessment) || req.Attestation == nil {
		return false
	}
	attID := strings.TrimSpace(req.Attestation.ModelID)
	curEnum := strings.TrimSpace(callerMem.ModelEnum)
	if attID == "" || curEnum == "" || strings.EqualFold(attID, curEnum) {
		return false
	}
	var staleErr staleReviewerModelError
	var eErr *eligibilityError
	if !errors.As(revEligErr, &staleErr) || !errors.As(revEligErr, &eErr) ||
		eErr.Decision.Code != modelguide.OutcomeHoldUnattested || isProtectedScope(eErr.Decision.EffectiveScope) {
		return false
	}
	if !ls.reviewEligibilityLocked(callerMem, rec).Allowed {
		return false
	}
	if callerMem.HorizontalSwitches <= 0 || callerMem.LastModelSwitchAt.IsZero() {
		return false
	}
	attFam := strings.TrimSpace(req.Attestation.ProviderFamily)
	if attFam != "" {
		if inferred := strings.TrimSpace(inferModelFamily("", attID, "")); inferred != "" && inferred != "other" && !strings.EqualFold(attFam, inferred) {
			return false
		}
	}
	// Limit: 0 returns all matching coordinator model_cascaded entries without truncation.
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{Kind: BoardKindSystem, Action: "model_cascaded", Author: RoleCoordinator})
	if err != nil {
		return false
	}
	var enrolled []BoardEntry
	for _, entry := range entries {
		if cascadeEntryMatchesCurrentEnrollment(entry, caller, callerMem) {
			enrolled = append(enrolled, entry)
		}
	}
	if len(enrolled) == 0 {
		return false
	}
	slices.SortFunc(enrolled, func(a, b BoardEntry) int {
		if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
			return c
		}
		return a.Timestamp.Compare(b.Timestamp)
	})
	type chainAnchor struct {
		ts      time.Time
		seq     uint64
		bounded bool
	}
	reachable := map[string]chainAnchor{curEnum: {}}
	cat := modelguide.Active()
	memFam := nonEmpty(strings.TrimSpace(callerMem.ModelFamily), strings.TrimSpace(callerMem.ProviderFamily))
	matchedCascade := false
	for i := len(enrolled) - 1; i >= 0; i-- {
		entry := enrolled[i]
		toEnum := strings.TrimSpace(entry.Meta["to_enum"])
		fromEnum := strings.TrimSpace(entry.Meta["from_enum"])
		anchor, ok := reachable[toEnum]
		if !ok {
			continue
		}
		if anchor.bounded && (entry.Seq > anchor.seq || (!anchor.ts.IsZero() && !entry.Timestamp.IsZero() && entry.Timestamp.After(anchor.ts))) {
			continue
		}
		if prev, exists := reachable[fromEnum]; !exists || entry.Seq > prev.seq {
			reachable[fromEnum] = chainAnchor{ts: entry.Timestamp, seq: entry.Seq, bounded: true}
		}
		if cascadeEntryMatchesPriorModel(cat, entry, attID, attFam, memFam) {
			matchedCascade = true
			break
		}
	}
	if !matchedCascade {
		return false
	}
	attBid := strings.TrimSpace(m.bucketCtrl.BucketForModel(attID, attID))
	curBid := strings.TrimSpace(m.memberBucketID(callerMem))
	lowAttBid := strings.ToLower(attBid)
	if attBid == "" || curBid == "" || strings.EqualFold(attBid, curBid) ||
		strings.HasPrefix(lowAttBid, "unmapped:") || strings.HasPrefix(lowAttBid, "cluster:") {
		return false
	}
	m.handleRemoteWitnessQuotaExhaustedLocked(ls, caller, taskName, attID)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "stale_remote_quota_ignored",
		Author:   RoleCoordinator,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Recorded non-voting stale quota signal from @%s for prior cascaded bucket %s (%s); no review recorded.", caller, attBid, attID),
		Meta: map[string]string{
			"silent":         "true",
			"member":         caller,
			"attested_model": attID,
			"bucket_id":      attBid,
		},
	})
	return true
}

func hasConflictingEffortTokens(raws ...string) bool {
	seen := ""
	for _, raw := range raws {
		exp, suf := splitModelEffort(raw)
		for _, tok := range [2]string{exp, suf} {
			if tok == "" {
				continue
			}
			if seen == "" {
				seen = tok
			} else if tok != seen {
				return true
			}
		}
	}
	return false
}

// reviewerIdentityEffortConflict checks all concrete effort tokens pairwise
// across guideModel, attID, and (only when unswitched) rm's enrolled identity,
// while still rejecting dropped explicit effort from guideModel or rm.ModelEnum.
func reviewerIdentityEffortConflict(attID, guideModel string, rm *MemberRecord, switchedAfterReview bool) bool {
	if modelEffortMismatch(guideModel, attID) {
		return true
	}
	if switchedAfterReview || rm == nil {
		return hasConflictingEffortTokens(guideModel, attID)
	}
	rmEnum := strings.TrimSpace(rm.ModelEnum)
	if rmEnum != "" && attID != rmEnum && modelEffortMismatch(rmEnum, attID) {
		return true
	}
	rmReq := strings.TrimSpace(rm.ModelRequested)
	if isAutoQueryString(rmReq) {
		rmReq = ""
	}
	return hasConflictingEffortTokens(guideModel, attID, rmEnum, rm.ModelLabel, rmReq)
}

// attestedReviewerModelMatchesGuide verifies that a reviewer's non-empty
// attested ModelID agrees with the recorded canonical ModelGuide.Model.
// Before either success path, it validates all concrete effort tokens pairwise
// across guideModel, attModelID, and (when unswitched) rm's enrolled identity
// (post-switch reviews compare only guideModel and attModelID). When
// cat.Match(attModelID) returns "default" or resolves only via checkpoint
// fallback to a coarser checkpoint ID (e.g. an opaque host/synthetic ModelEnum
// whose checkpoint is "alpha" while ModelLabel matched "alpha-high"), it is
// accepted only when the reviewer has not switched models since the review,
// attModelID equals rm.ModelEnum, rm's full enrolled identity resolves to
// guideModel (proving attModelID is not a direct alias of another model because
// policy.Match stops at the first matching name), and the checkpoint matches
// guideModel/ModelLabel. Known mismatched IDs, mismatched/missing opaque enums,
// effort conflicts, and post-switch unmatched or coarser checkpoint IDs fail
// closed.
func attestedReviewerModelMatchesGuide(cat *modelguide.Catalog, attModelID, guideModel string, rm *MemberRecord, switchedAfterReview bool) bool {
	if cat == nil {
		return false
	}
	attID := strings.TrimSpace(attModelID)
	model := strings.TrimSpace(guideModel)
	if attID == "" || model == "" {
		return false
	}
	if reviewerIdentityEffortConflict(attID, model, rm, switchedAfterReview) {
		return false
	}
	attMatched := cat.Match(attID)
	if attMatched != "default" && attMatched == model {
		return true
	}
	if switchedAfterReview || rm == nil {
		return false
	}
	rmEnum := strings.TrimSpace(rm.ModelEnum)
	if rmEnum == "" || attID != rmEnum {
		return false
	}
	if cat.Match(rm.ModelEnum, rm.ModelLabel, rm.ModelRequested) != model {
		return false
	}
	cpAtt := strings.TrimSpace(inferCheckpointForMatch(attID))
	if cpAtt != "" && cpAtt != "other" {
		cpModel := strings.TrimSpace(inferCheckpointForMatch(model))
		cpLabel := ""
		if label := strings.TrimSpace(rm.ModelLabel); label != "" {
			cpLabel = strings.TrimSpace(inferCheckpointForMatch(label))
		}
		if cpModel != "" && cpModel != "other" && cpModel != cpAtt {
			return false
		}
		if cpLabel != "" && cpLabel != "other" && cpLabel != cpAtt {
			return false
		}
		if attMatched != "default" && (cpModel == "" || cpModel == "other") && (cpLabel == "" || cpLabel == "other") {
			normAtt, normModel := policy.Normalize(cpAtt), policy.Normalize(model)
			if normAtt == "" || (normModel != normAtt && !strings.HasPrefix(normModel, normAtt+"-")) {
				return false
			}
		}
	}
	if attMatched != "default" && (cpAtt == "" || cpAtt == "other" || cat.Match(cpAtt) != attMatched) {
		return false
	}
	return true
}

func verifyTaskAcceptanceEligibilityLocked(ls *liveSwarm, rec *TaskRecord, recordedPolicySHA string) error {
	if ls == nil || rec == nil {
		return errors.New("missing swarm or task for acceptance eligibility check")
	}
	curSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curSHA == "" {
		return checkEligibility(unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "eligibility policy digest missing"), RoleCoordinator)
	}
	wm := ls.aggregate.Member(rec.Assignee)
	if wm == nil {
		return fmt.Errorf("cannot accept task %q: worker @%s record missing", rec.Name, rec.Assignee)
	}
	wmPub := strings.TrimSpace(wm.PublicID)
	if rec.Lease != nil {
		if leaseWorkerID := strings.TrimSpace(rec.Lease.WorkerID); leaseWorkerID != "" && (wmPub == "" || wmPub != leaseWorkerID) {
			return fmt.Errorf("cannot accept task %q: worker @%s identity mismatch with lease", rec.Name, rec.Assignee)
		}
	}
	if rec.Result != nil {
		if resWorkerID := strings.TrimSpace(rec.Result.Lease.WorkerID); resWorkerID != "" && (wmPub == "" || wmPub != resWorkerID) {
			return fmt.Errorf("cannot accept task %q: worker @%s identity mismatch with result lease", rec.Name, rec.Assignee)
		}
	}
	if wm.Transport != TransportExec && hasRecordedModelGuide(rec.ModelGuide) {
		if !rec.ModelGuide.Allowed || !reviewGuideMatchesActive(rec.ModelGuide) {
			return fmt.Errorf("cannot accept task %q: recorded worker model guide is denied or stale", rec.Name)
		}
	}
	evalWorker := wm
	if rec.ReportedAt != nil && !rec.ReportedAt.IsZero() && wm.LastModelSwitchAt.After(*rec.ReportedAt) && rec.ModelGuide.Model != "" {
		evalWorker = memberWithModelOverride(wm, rec.ModelGuide.Model, "", "", "")
	}
	wDec := applyRecordedPolicyCheck(ls.eligibilityForTaskLocked(evalWorker, rec), recordedPolicySHA)
	if !wDec.Allowed {
		return fmt.Errorf("cannot accept task %q: worker @%s: %w", rec.Name, rec.Assignee, checkEligibility(wDec, RoleWorker))
	}
	if isProtectedScope(wDec.EffectiveScope) && wm.Transport != TransportExec && !rec.ReportModelStable {
		u := unattestedEligibilityDecision(wDec.EffectiveScope, curSHA, wDec.Advice, "worker report model chain is unstable or mixed on protected task")
		return fmt.Errorf("cannot accept task %q: %w", rec.Name, checkEligibility(u, RoleWorker))
	}
	checkedByPrincipal := make(map[string]bool, len(rec.Reviews))
	checkedByWitness := make(map[string]bool, len(rec.Reviews))
	checkedVerdictDigByPrincipal := make(map[string]string, len(rec.Reviews))
	checkedProtectedRemoteByPrincipal := make(map[string]bool, len(rec.Reviews))
	checkedProtectedRemoteByWitness := make(map[string]bool, len(rec.Reviews))
	for _, rv := range rec.Reviews {
		rm := ls.aggregate.Member(rv.Witness)
		if rm == nil {
			return fmt.Errorf("cannot accept task %q: reviewer @%s record missing", rec.Name, rv.Witness)
		}
		rmPub := strings.TrimSpace(rm.PublicID)
		rvWitID := strings.TrimSpace(rv.WitnessID)
		if rvWitID != "" && (rmPub == "" || rvWitID != rmPub) {
			return fmt.Errorf("cannot accept task %q: reviewer @%s identity mismatch", rec.Name, rv.Witness)
		}
		switchedAfterReview := !rv.Timestamp.IsZero() && rm.LastModelSwitchAt.After(rv.Timestamp)
		if rm.Transport != TransportExec && hasRecordedModelGuide(rv.ModelGuide) {
			if !rv.ModelGuide.Allowed || !reviewGuideMatchesActive(rv.ModelGuide) {
				return fmt.Errorf("cannot accept task %q: reviewer @%s model guide is denied or stale", rec.Name, rv.Witness)
			}
			if rv.Attestation != nil && strings.TrimSpace(rv.Attestation.ModelID) != "" {
				if !attestedReviewerModelMatchesGuide(modelguide.Active(), rv.Attestation.ModelID, rv.ModelGuide.Model, rm, switchedAfterReview) {
					return fmt.Errorf("cannot accept task %q: reviewer @%s attested model mismatches recorded model guide", rec.Name, rv.Witness)
				}
			}
		}
		evalRev := rm
		if switchedAfterReview {
			if rv.Attestation != nil && strings.TrimSpace(rv.Attestation.ModelID) != "" {
				evalRev = memberWithModelOverride(rm, strings.TrimSpace(rv.Attestation.ModelID), "", "", strings.TrimSpace(rv.Attestation.ProviderFamily))
			} else if rv.ModelGuide.Model != "" {
				evalRev = memberWithModelOverride(rm, rv.ModelGuide.Model, "", "", rv.ModelFamily)
			}
		}
		rDec, rErr := verifyReviewerEligibilityLocked(ls, evalRev, rec, rv.Attestation, recordedPolicySHA)
		if rErr != nil {
			return fmt.Errorf("cannot accept task %q: reviewer @%s: %w", rec.Name, rv.Witness, rErr)
		}
		protectedRemoteRev := isRemoteComlinkMember(rm) && isProtectedScope(rDec.EffectiveScope)
		if protectedRemoteRev {
			if rvWitID == "" {
				return fmt.Errorf("cannot accept task %q: reviewer @%s missing witness identity on protected remote review", rec.Name, rv.Witness)
			}
			rvCopy := rv
			expPolicy := nonEmpty(strings.TrimSpace(recordedPolicySHA), curSHA)
			if pErr := verifyRemoteReviewProvenanceLocked(ls, rec, nil, &rvCopy, rDec.EffectiveScope, expPolicy); pErr != nil {
				return fmt.Errorf("cannot accept task %q: reviewer @%s: %w", rec.Name, rv.Witness, pErr)
			}
			if bErr := verifyRemoteReviewReceiptBoardLocked(ls, rec, &rvCopy, rDec.EffectiveScope, expPolicy); bErr != nil {
				return fmt.Errorf("cannot accept task %q: reviewer @%s: %w", rec.Name, rv.Witness, bErr)
			}
		}
		checkedByWitness[rv.Witness] = true
		checkedProtectedRemoteByWitness[rv.Witness] = protectedRemoteRev
		if rvWitID != "" {
			key := rv.Witness + "\x00" + rvWitID
			checkedByPrincipal[key] = true
			checkedVerdictDigByPrincipal[key] = strings.TrimSpace(rv.SlotVerdictDigest)
			checkedProtectedRemoteByPrincipal[key] = protectedRemoteRev
		}
	}
	if rec.ReviewSlotState != nil {
		for _, cv := range rec.ReviewSlotState.CountedVerdicts {
			rm := ls.aggregate.Member(cv.MemberName)
			if rm == nil {
				return fmt.Errorf("cannot accept task %q: counted verdict reviewer @%s record missing", rec.Name, cv.MemberName)
			}
			rmPub := strings.TrimSpace(rm.PublicID)
			cvPub := strings.TrimSpace(cv.PrincipalID)
			if cvPub != "" && (rmPub == "" || cvPub != rmPub) {
				return fmt.Errorf("cannot accept task %q: counted verdict reviewer @%s principal mismatch", rec.Name, cv.MemberName)
			}
			matched := false
			if cvPub != "" {
				key := cv.MemberName + "\x00" + cvPub
				matched = checkedByPrincipal[key]
				if matched && checkedProtectedRemoteByPrincipal[key] && checkedVerdictDigByPrincipal[key] != strings.TrimSpace(cv.VerdictDigest) {
					return fmt.Errorf("cannot accept task %q: counted verdict reviewer @%s verdict digest mismatch", rec.Name, cv.MemberName)
				}
			} else if !checkedProtectedRemoteByWitness[cv.MemberName] {
				matched = checkedByWitness[cv.MemberName]
			}
			if !matched {
				if _, rErr := verifyReviewerEligibilityLocked(ls, rm, rec, nil, recordedPolicySHA); rErr != nil {
					return fmt.Errorf("cannot accept task %q: counted verdict reviewer @%s: %w", rec.Name, cv.MemberName, rErr)
				}
			}
		}
	}
	return nil
}

func (ls *liveSwarm) isMemberEligibleForTaskLocked(memberName string, rec *TaskRecord) bool {
	if ls == nil || !ls.aggregate.Hydrated() || memberName == "" {
		return false
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	return ls.eligibilityForTaskLocked(mem, rec).Allowed
}

func restoreMemberModelLocked(ls *liveSwarm, prev *MemberRecord, now time.Time) *MemberRecord {
	return restoreMemberModelForTaskLocked(ls, prev, nil, now)
}

func restoreMemberModelForTaskLocked(ls *liveSwarm, prev *MemberRecord, task *TaskRecord, now time.Time) *MemberRecord {
	if ls == nil || prev == nil {
		return prev
	}
	cur := ls.aggregate.Member(prev.Name)
	if cur == nil || cur.State == MemberStateKilled {
		return cur
	}
	policySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return cur
	}
	isAssignee := task != nil && normalizeMemberName(task.Assignee) != "" && normalizeMemberName(task.Assignee) == normalizeMemberName(prev.Name)
	isReview := !isAssignee && (prev.Role == RoleVerifier || (task != nil && slices.Contains(task.RequiredWitnesses, prev.Name)))
	var dec modelguide.EligibilityDecision
	if isReview {
		dec = ls.reviewEligibilityLocked(prev, task)
	} else {
		dec = ls.eligibilityForTaskLocked(prev, task)
	}
	if !dec.Allowed || strings.TrimSpace(dec.PolicySHA) != policySHA {
		return cur
	}
	if _, wErr := checkMemberRequiredWitnessesEligibilityLocked(ls, prev, policySHA); wErr != nil {
		return cur
	}
	adv := eligibilityDecisionToAdvice(dec, dec.Advice.Work, dec.Advice.Model)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	restored, err := ls.aggregate.SwitchMemberModel(lifecycle.MemberModelSwitch{
		Expected:           lifecycle.ObserveEnrollment(cur),
		Enum:               prev.ModelEnum,
		Label:              prev.ModelLabel,
		Requested:          prev.ModelRequested,
		Family:             prev.ModelFamily,
		CostTier:           prev.CostTier,
		UpdateBucket:       true,
		BucketID:           prev.BucketID,
		ExplicitPin:        prev.ExplicitModelPin,
		ModelGuide:         &adv,
		PolicySHA:          dec.PolicySHA,
		ExpectedPolicySHA:  policySHA,
		EnforceEligibility: true,
		Now:                now,
	})
	if err != nil {
		return cur
	}
	ls.dirtySet.MarkMember(prev.Name)
	return restored
}

var defaultEvalReviewGuidePtr = reflect.ValueOf(reviewGuide).Pointer()

func evalReviewGuideLocked(ls *liveSwarm, mem *MemberRecord, rec *TaskRecord) modelguide.Advice {
	if reflect.ValueOf(evalReviewGuide).Pointer() != defaultEvalReviewGuidePtr {
		return evalReviewGuide(mem, rec)
	}
	if ls != nil {
		return ls.reviewGuideLocked(mem, rec)
	}
	return reviewGuide(mem, rec)
}

func poolVerifierCandidateMemberLocked(ls *liveSwarm, pv poolVerifierInfo, pvFam string) *MemberRecord {
	if cand := ls.aggregate.Member(pv.Name); cand != nil && cand.State != MemberStateKilled {
		return cand
	}
	return &MemberRecord{
		Name: pv.Name, Role: RoleVerifier, Agent: "nexum-verifier",
		ConversationID: pv.ConvID, ForkSourceConvID: pv.ForkSourceConvID, ForkRootConvID: pv.ForkRootConvID,
		PublicID: pv.PublicID, ModelRequested: pv.ModelRequested, ModelEnum: pv.ModelEnum,
		ModelLabel: pv.ModelLabel, ModelFamily: pv.ModelFamily, ProviderFamily: pvFam,
		CostTier: pv.CostTier, Transport: nonEmpty(pv.Transport, TransportLocal),
		ComlinkPeer: pv.ComlinkPeer, Inherited: true, State: MemberStateWaiting,
	}
}

func canDispatchRemoteReview(ls *liveSwarm, memberName, taskName, expectedEnum, expectedPolicySHA string) bool {
	if ls == nil || strings.TrimSpace(expectedPolicySHA) == "" {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() {
		return false
	}
	liveMem, liveTask := ls.aggregate.Member(memberName), ls.aggregate.Task(taskName)
	if liveMem == nil || liveMem.State == MemberStateKilled || liveTask == nil {
		return false
	}
	if exp := strings.TrimSpace(expectedEnum); exp != "" && !strings.EqualFold(exp, strings.TrimSpace(liveMem.ModelEnum)) {
		return false
	}
	return applyRecordedPolicyCheck(ls.reviewEligibilityLocked(liveMem, liveTask), expectedPolicySHA).Allowed
}
