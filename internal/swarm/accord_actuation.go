package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// NX-3 raised scale cap constants matching Nexum v2.5+ NX-3 kernel limits.
const (
	MaxAccordParticipants = 256
	MaxAccordVoters       = MaxAccordParticipants - 1 // 255 non-coordinator voters + 1 independent @coordinator resolver
	MaxAccordEvents       = 4096
	MaxPlanTasks          = 2048
	MaxPlanGates          = 128

	maxReturnSuccessorSpecs = 16
)

// EvidenceProtocolSpec declares an upstream ProtocolVersionV3 ProtocolV3EvidenceBundle
// evidence slot (nex.EvidenceProtocolV3) on an Accord. It unmarshals from
// either a structured JSON object or a bare string (64-char hex protocol ID or task name).
type EvidenceProtocolSpec = model.EvidenceProtocolSpec

// AccordActuationResult records the outcome of offline-verified NX-1 OptionBinding
// actuation when a decided Accord executes its WinningBinding.
type AccordActuationResult = model.AccordActuationResult

// AccordActuationOptions controls optional successor-protocol verification during
// offline OptionBinding authorization.
type AccordActuationOptions struct {
	AllowSuccessors bool
	EvidenceID      string
	SuccessorSpecs  []nex.ProtocolSpecV3
}

type pendingProtocolAttest struct {
	slotID string
	bundle nex.ProtocolV3EvidenceBundle
}

func cloneNexProtocolSpec(ps nex.ProtocolSpecV3) nex.ProtocolSpecV3 {
	return model.CloneNexProtocolSpec(ps)
}

func cloneNexTaskSpec(ts nex.TaskSpec) nex.TaskSpec { return model.CloneNexTaskSpec(ts) }

func cloneGuardStatuses(in []nex.OptionGuardStatus) []nex.OptionGuardStatus {
	return model.CloneGuardStatuses(in)
}

func cloneActuatedResults(in []AccordActuationResult) []AccordActuationResult {
	return model.CloneActuatedResults(in)
}

func cloneProtocolSpecs(in []nex.ProtocolSpecV3) []nex.ProtocolSpecV3 {
	return model.CloneProtocolSpecs(in)
}

func hasAttestedSuccessorHashesFromEvidence(evidence []nex.VerifiedEvidenceFact, evidenceID string) bool {
	for _, fact := range evidence {
		if evidenceID != "" && fact.EvidenceID != evidenceID {
			continue
		}
		if (fact.ProtocolPhase == "complete" || fact.ProtocolPhase == "terminal") && len(fact.SuccessorSpecs) > 0 {
			return true
		}
	}
	return false
}

func collectAttestedSuccessorHashesFromEvidence(evidence []nex.VerifiedEvidenceFact, evidenceID string) ([]string, error) {
	if evidenceID != "" {
		if strings.TrimSpace(evidenceID) == "" || len(evidenceID) > 64 {
			return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
		}
		for _, fact := range evidence {
			if fact.EvidenceID != evidenceID {
				continue
			}
			if (fact.ProtocolPhase != "complete" && fact.ProtocolPhase != "terminal") || len(fact.SuccessorSpecs) == 0 {
				return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
			}
			return slices.Clone(fact.SuccessorSpecs), nil
		}
		return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
	}
	seen := make(map[string]bool)
	var out []string
	for _, fact := range evidence {
		if (fact.ProtocolPhase != "complete" && fact.ProtocolPhase != "terminal") || len(fact.SuccessorSpecs) == 0 {
			continue
		}
		for _, h := range fact.SuccessorSpecs {
			if !isHex64(h) {
				return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
			}
			if !seen[h] {
				seen[h] = true
				out = append(out, h)
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
	}
	slices.Sort(out)
	return out, nil
}

func authorizeAccordBindingFromV3Result(
	view nex.V3AccordVerifiedResult,
	opts AccordActuationOptions,
	now time.Time,
) (*AccordActuationResult, error) {
	res := &AccordActuationResult{
		AccordID:   view.AccordID,
		Head:       view.Head,
		ActuatedAt: now,
	}
	if view.Phase != nex.AccordPhaseDecided || view.WinningBinding == nil {
		res.Error = fmt.Sprintf("accord is not decided with a winning binding (phase=%s)", view.Phase)
		return res, fmt.Errorf("%w: accord phase=%s", nex.ErrAccordBinding, view.Phase)
	}

	wb := view.WinningBinding
	res.WinningOptionID = view.Decision.WinningOptionID
	res.WinningCommitment = view.WinningCommitment
	res.BindingKind = wb.Kind

	if wb.Commitment() == "" || wb.Commitment() != view.WinningCommitment {
		res.Error = "winning binding commitment mismatch"
		return res, fmt.Errorf("%w: winning binding commitment mismatch", nex.ErrAccordBinding)
	}

	switch wb.Kind {
	case nex.BindingTaskSpec:
		if wb.TaskSpec == nil {
			res.Error = "binding task_spec is nil"
			return res, nex.ErrAccordBinding
		}
		if wb.TaskSpec.ID() != view.WinningCommitment {
			res.Error = "AuthorizeTaskFromV3Accord failed: task commitment mismatch"
			return res, nex.ErrAccordBinding
		}
		res.Verified = true
		res.CreatedTaskID = wb.TaskSpec.ID()
		return res, nil

	case nex.BindingProtocolSpecV3:
		if wb.ProtocolSpecV3 == nil {
			res.Error = "binding protocol_spec_v3 is nil"
			return res, nex.ErrAccordBinding
		}
		spec := cloneNexProtocolSpec(*wb.ProtocolSpecV3)
		if opts.AllowSuccessors && hasAttestedSuccessorHashesFromEvidence(view.Evidence, opts.EvidenceID) {
			proposedHashes, err := collectAttestedSuccessorHashesFromEvidence(view.Evidence, opts.EvidenceID)
			if err != nil {
				res.Error = fmt.Sprintf("AuthorizeV3SuccessorsFromAccord failed: %v", err)
				return res, err
			}
			if err := nex.ValidateSuccessorV3Specs(proposedHashes, []nex.ProtocolSpecV3{spec}); err != nil {
				res.Error = fmt.Sprintf("AuthorizeV3SuccessorsFromAccord failed: %v", err)
				return res, err
			}
		}
		specDigest, sdErr := spec.Digest()
		if sdErr != nil || specDigest != view.WinningCommitment {
			res.Error = "AuthorizeProtocolV3FromAccord failed: commitment mismatch"
			return res, nex.ErrAccordBinding
		}
		if err := spec.Validate(); err != nil {
			res.Error = fmt.Sprintf("AuthorizeProtocolV3FromAccord failed: %v", err)
			return res, err
		}
		res.Verified = true
		if spec.ProtocolID != "" {
			res.ProtocolIDs = []string{spec.ProtocolID}
		} else {
			res.ProtocolIDs = []string{specDigest}
		}
		return res, nil

	case nex.BindingDisposition:
		res.Disposition = wb.Disposition
		res.ActionHash = wb.ActionHash
		res.ParametersHash = wb.ParametersHash
		candidate := nex.OptionBinding{
			Kind:           nex.BindingDisposition,
			Disposition:    wb.Disposition,
			ActionHash:     wb.ActionHash,
			ParametersHash: wb.ParametersHash,
		}
		if candidate.Commitment() == "" || candidate.Commitment() != view.WinningCommitment {
			res.Error = "AuthorizeDispositionFromV3Accord failed: commitment mismatch"
			return res, nex.ErrAccordBinding
		}
		if opts.AllowSuccessors && len(opts.SuccessorSpecs) > 0 && (wb.Disposition == "continue" || wb.Disposition == "retry") {
			proposedHashes, err := collectAttestedSuccessorHashesFromEvidence(view.Evidence, opts.EvidenceID)
			if err != nil {
				res.Error = fmt.Sprintf("AuthorizeV3SuccessorsFromAccord failed: %v", err)
				return res, err
			}
			if err := nex.ValidateSuccessorV3Specs(proposedHashes, opts.SuccessorSpecs); err != nil {
				res.Error = fmt.Sprintf("AuthorizeV3SuccessorsFromAccord failed: %v", err)
				return res, err
			}
			wantActionHash, err := nex.SuccessorV3SpecsCommitment(opts.SuccessorSpecs)
			if err != nil || wb.ActionHash != wantActionHash {
				res.Error = "AuthorizeV3SuccessorsFromAccord failed: action_hash mismatch"
				return res, nex.ErrAccordBinding
			}
			ids := make([]string, len(opts.SuccessorSpecs))
			for i, s := range opts.SuccessorSpecs {
				if err := s.Validate(); err != nil {
					res.Error = fmt.Sprintf("AuthorizeV3SuccessorsFromAccord failed: %v", err)
					return res, err
				}
				if s.ProtocolID != "" {
					ids[i] = s.ProtocolID
				} else {
					ids[i], _ = s.Digest()
				}
			}
			res.ProtocolIDs = ids
		}
		res.Verified = true
		return res, nil

	default:
		res.Error = fmt.Sprintf("unsupported binding kind %q", wb.Kind)
		return res, fmt.Errorf("%w: unsupported binding kind %q", nex.ErrAccordBinding, wb.Kind)
	}
}

// VerifyAndAuthorizeAccordBinding runs single-pass offline verification via
// VerifyV3AccordBundleCached and validates the binding purely from V3AccordVerifiedResult,
// failing closed on any tamper, commitment mismatch, non-decided phase, or unproposed successor.
func VerifyAndAuthorizeAccordBinding(
	bundle nex.V3AccordExportBundle,
	expectedAccordID, expectedHead string,
	opts AccordActuationOptions,
) (*AccordActuationResult, nex.V3AccordVerifiedResult, error) {
	now := time.Now().UTC()
	view, err := VerifyV3AccordBundleCached(DefaultProofCache(), bundle, expectedAccordID, expectedHead, nex.TrustedSoDContextV3{})
	if err != nil {
		return &AccordActuationResult{
			AccordID:   expectedAccordID,
			Head:       expectedHead,
			ActuatedAt: now,
			Error:      fmt.Sprintf("offline VerifyV3AccordBundle failed: %v", err),
		}, nex.V3AccordVerifiedResult{}, fmt.Errorf("offline VerifyV3AccordBundle failed: %w", err)
	}
	res, authErr := authorizeAccordBindingFromV3Result(view, opts, now)
	res.AccordID = view.AccordID
	res.Head = view.Head
	return res, view, authErr
}

// actuateDecidedAccordOffLock verifies bundle (or uses caller-supplied preVerified)
// and creates authorized V3 protocols completely off ls.mu, acquiring ls.mu only briefly
// to commit Task/Disposition state and append the commitment card.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) actuateDecidedAccordOffLock(ls *liveSwarm,
	gateID string,
	recSnapshot AccordRecord,
	stores *NexumStores,
	bundle nex.V3AccordExportBundle,
	preVerified *nex.V3AccordVerifiedResult,
	head string,
	now time.Time,
) (*AccordActuationResult, error) {
	gID := sanitizeName(gateID)
	accordID := recSnapshot.AccordID
	opts := AccordActuationOptions{
		AllowSuccessors: recSnapshot.AllowSuccessors,
		SuccessorSpecs:  cloneProtocolSpecs(recSnapshot.SuccessorSpecs),
	}

	var (
		res  *AccordActuationResult
		view nex.V3AccordVerifiedResult
		err  error
	)
	if preVerified != nil && preVerified.AccordID == accordID && (head == "" || preVerified.Head == head) {
		view = *preVerified
		res, err = authorizeAccordBindingFromV3Result(view, opts, now)
		res.AccordID = accordID
		res.Head = head
	} else {
		res, view, err = VerifyAndAuthorizeAccordBinding(bundle, accordID, head, opts)
	}
	res.GateID = recSnapshot.GateID
	res.ActuatedAt = now

	if err == nil {
		switch res.BindingKind {
		case nex.BindingProtocolSpecV3:
			spec := cloneNexProtocolSpec(*view.WinningBinding.ProtocolSpecV3)
			if _, aErr := nex.AuthorizeProtocolV3FromAccord(bundle, accordID, head, nex.TrustedSoDContextV3{}, spec); aErr != nil {
				err = fmt.Errorf("AuthorizeProtocolV3FromAccord: %w", aErr)
				res.Error = err.Error()
			} else {
				id, cErr := stores.Protocols.Create(spec)
				if cErr != nil && !errors.Is(cErr, nex.ErrExists) {
					err = fmt.Errorf("CreateProtocolV3FromAccord: %w", cErr)
					res.Error = err.Error()
				} else {
					if id == "" {
						id = nonEmpty(spec.ProtocolID, res.WinningCommitment)
					}
					res.ProtocolIDs = []string{id}
					res.Actuated = true
					if opts.AllowSuccessors && hasAttestedSuccessorHashesFromEvidence(view.Evidence, opts.EvidenceID) {
						res.Summary = fmt.Sprintf("Authorized and created v3 successor protocol %.12s from decided Accord %q", shortStr(res.ProtocolIDs[0], 12), recSnapshot.GateID)
					} else {
						res.Summary = fmt.Sprintf("Authorized and created v3 protocol %.12s from decided Accord %q", shortStr(res.ProtocolIDs[0], 12), recSnapshot.GateID)
					}
				}
			}
		case nex.BindingDisposition:
			if opts.AllowSuccessors && len(opts.SuccessorSpecs) > 0 && (res.Disposition == "continue" || res.Disposition == "retry") {
				ids, _, cErr := nex.CreateV3SuccessorsFromAccord(stores.Protocols, bundle, accordID, head, opts.EvidenceID, nex.TrustedSoDContextV3{}, opts.SuccessorSpecs)
				if cErr != nil {
					err = fmt.Errorf("CreateV3SuccessorsFromAccord: %w", cErr)
					res.Error = err.Error()
				} else if len(ids) > 0 {
					res.ProtocolIDs = ids
				}
			}
		}
	}

	ls.mu.Lock()
	rec := ls.aggregate.Accords().Record(gID)
	if rec == nil {
		ls.mu.Unlock()
		if err != nil {
			return res, err
		}
		return res, fmt.Errorf("accord %q disappeared during actuation", gID)
	}
	if err != nil {
		res.Actuated = false
		if res.Error == "" {
			res.Error = err.Error()
		}
		ls.aggregate.Accords().RecordActuation(gID, *res, time.Time{})
		ls.dirtySet.MarkAccord(rec.GateID)
		ls.dirtySet.MarkMeta()
		ls.mu.Unlock()
		return res, err
	}

	switch res.BindingKind {
	case nex.BindingTaskSpec:
		if actErr := ls.actuateTaskSpecLocked(rec, stores, cloneNexTaskSpec(*view.WinningBinding.TaskSpec), res, now); actErr != nil {
			res.Actuated = false
			res.Error = actErr.Error()
			ls.aggregate.Accords().RecordActuation(gID, *res, time.Time{})
			ls.dirtySet.MarkAccord(rec.GateID)
			ls.dirtySet.MarkMeta()
			ls.mu.Unlock()
			return res, actErr
		}
	case nex.BindingDisposition:
		if actErr := ls.actuateDispositionLocked(rec, res, now); actErr != nil {
			res.Actuated = false
			res.Error = actErr.Error()
			ls.aggregate.Accords().RecordActuation(gID, *res, time.Time{})
			ls.dirtySet.MarkAccord(rec.GateID)
			ls.dirtySet.MarkMeta()
			ls.mu.Unlock()
			return res, actErr
		}
	}

	ls.aggregate.Accords().RecordActuation(gID, *res, now)
	rec.UpdatedAt = now
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkAccord(rec.GateID)
	ls.dirtySet.MarkMeta()

	meta := map[string]string{
		"binding_kind":       string(res.BindingKind),
		"winning_option":     res.WinningOptionID,
		"winning_commitment": shortStr(res.WinningCommitment, 16),
		"actuated":           fmt.Sprintf("%t", res.Actuated),
	}
	if res.CreatedTaskName != "" {
		meta["created_task"] = res.CreatedTaskName
		meta["created_task_id"] = shortStr(res.CreatedTaskID, 16)
	}
	if len(res.ProtocolIDs) > 0 {
		meta["protocol_ids"] = strings.Join(res.ProtocolIDs, ",")
	}
	if res.AppliedDisposition != "" {
		meta["disposition"] = res.AppliedDisposition
	}
	boardEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_binding_actuated",
		Author:       RoleCoordinator,
		TaskName:     res.CreatedTaskName,
		AccordGateID: rec.GateID,
		Text:         nonEmpty(res.Summary, fmt.Sprintf("Actuated %s binding from decided Accord %q (option=%q)", res.BindingKind, rec.GateID, res.WinningOptionID)),
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	var coordWake *wakeRequest
	if res.BindingKind == nex.BindingDisposition {
		if sysAction, sysText, wakeReason, actionHint, ok := accordDispositionCoordinatorRoute(ls.aggregate.SwarmID(), rec.GateID, res); ok {
			sysMeta := map[string]string{
				"disposition":        res.AppliedDisposition,
				"winning_option":     res.WinningOptionID,
				"winning_commitment": shortStr(res.WinningCommitment, 16),
			}
			if len(res.AffectedTasks) > 0 {
				sysMeta["affected_tasks"] = strings.Join(res.AffectedTasks, ",")
			}
			sysEntry, _ := m.appendBoardLocked(ls, BoardEntry{
				Kind:         BoardKindSystem,
				Action:       sysAction,
				Author:       RoleCoordinator,
				Mentions:     []string{RoleCoordinator},
				AccordGateID: rec.GateID,
				Channel:      DefaultChannelHazards,
				Text:         sysText,
				ReceiptHash:  head,
				Head:         head,
				Meta:         sysMeta,
			})
			seq := max(boardEntry.Seq, sysEntry.Seq)
			if seq == 0 {
				seq = ls.aggregate.BoardSeq()
			}
			ls.dirtySet.MarkMeta()
			m.scheduleDirtyFlushLocked(ls)
			if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
				coordWake = &wakeRequest{
					swarmID:      ls.aggregate.SwarmID(),
					memberName:   RoleCoordinator,
					convID:       coordMem.ConversationID,
					modelEnum:    coordMem.ModelEnum,
					seq:          seq,
					reason:       wakeReason,
					actionPrompt: actionHint,
					urgent:       true,
					commitment:   true,
				}
			}
		}
	}
	ls.mu.Unlock()
	if coordWake != nil && m.waker != nil {
		m.waker.ScheduleEvent(*coordWake)
	}
	return res, nil
}

func accordDispositionCoordinatorRoute(swarmID, gateID string, res *AccordActuationResult) (action, text, reason, hint string, ok bool) {
	if res == nil {
		return "", "", "", "", false
	}
	disp := strings.ToLower(strings.TrimSpace(res.AppliedDisposition))
	switch disp {
	case "refuse":
		return EscalationKindAccordRefused,
			fmt.Sprintf("Accord %q actuated disposition=refuse (option=%q, affected_tasks=%v): blocked evidence tasks; @coordinator must resolve or re-plan impacted work.", gateID, res.WinningOptionID, res.AffectedTasks),
			fmt.Sprintf("accord %q actuated disposition=refuse", gateID),
			fmt.Sprintf("- [ACCORD REFUSED] Accord %q actuated disposition=refuse (option=%q, blocked_tasks=%v). Inspect via `nex_swarm_status(swarm_id=%q)` and settle or re-plan impacted work via `nex_task_resolve(swarm_id=%q, task_name=..., outcome=\"reject\", disposition=\"refuse\")` (or `outcome=\"incomplete\"` without `disposition`), `nex_task_mutate(action=\"skip\"|\"cancel\", ...)`, or `nex_task_create`.",
				gateID, res.WinningOptionID, res.AffectedTasks, swarmID, swarmID),
			true
	case "renegotiate":
		return EscalationKindAccordRenegotiate,
			fmt.Sprintf("Accord %q actuated disposition=renegotiate (option=%q, commitment=%s): author revised successor tasks or close impacted tasks.", gateID, res.WinningOptionID, shortStr(res.WinningCommitment, 16)),
			fmt.Sprintf("accord %q actuated disposition=renegotiate", gateID),
			fmt.Sprintf("- [ACCORD RENEGOTIATE] Accord %q actuated disposition=renegotiate (option=%q, commitment=%s). Author revised tasks via `nex_task_create(swarm_id=%q, ...)`, resolve impacted tasks via `nex_task_resolve(swarm_id=%q, task_name=..., outcome=\"reject\", disposition=\"renegotiate\", successor_specs=[...])`, or re-propose via `nex_accord_open(swarm_id=%q, ...)`.",
				gateID, res.WinningOptionID, shortStr(res.WinningCommitment, 16), swarmID, swarmID, swarmID),
			true
	case "hold":
		return EscalationKindAccordHold,
			fmt.Sprintf("Accord %q actuated disposition=hold (option=%q): gate-dependent tasks remain held until @coordinator supersedes or cancels.", gateID, res.WinningOptionID),
			fmt.Sprintf("accord %q actuated disposition=hold", gateID),
			fmt.Sprintf("- [ACCORD HOLD] Accord %q actuated disposition=hold (option=%q). Inspect held tasks via `nex_swarm_status(swarm_id=%q)` and either open a superseding gate via `nex_accord_open(swarm_id=%q, ...)` or adjust/cancel waiting tasks via `nex_task_mutate`.",
				gateID, res.WinningOptionID, swarmID, swarmID),
			true
	default:
		return "", "", "", "", false
	}
}

// actuateTaskSpecLocked anchors an Accord-authorized TaskSpec verbatim into GoalStore
// and materializes a claimable task in the lifecycle aggregate. Caller must hold ls.mu.
func (ls *liveSwarm) actuateTaskSpecLocked(
	rec *AccordRecord,
	stores *NexumStores,
	taskSpec nex.TaskSpec,
	res *AccordActuationResult,
	now time.Time,
) error {
	taskID := taskSpec.ID()
	// Idempotent: if a task with this exact TaskID is already present, report it cleanly.
	for _, existingName := range ls.aggregate.TaskOrder() {
		if existing := ls.aggregate.Task(existingName); existing != nil && existing.TaskID == taskID {
			res.CreatedTaskName = existing.Name
			res.CreatedTaskID = taskID
			res.Actuated = true
			res.Summary = fmt.Sprintf("Authorized task %q (%.12s) already anchored from Accord %q", existing.Name, taskID, rec.GateID)
			return nil
		}
	}

	if taskSpec.GoalID != ls.aggregate.NexumGoalID() {
		return fmt.Errorf("%w: bound task goal_id %s does not match swarm goal_id %s", nex.ErrAccordBinding, taskSpec.GoalID, ls.aggregate.NexumGoalID())
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing for BindingTaskSpec actuation")
	}

	// Anchor verbatim taskSpec into GoalStore unless already present in GoalPlan.
	if _, loadErr := stores.Goals.Task(ls.aggregate.NexumGoalID(), taskID); loadErr != nil {
		rev := nex.PlanRevision{
			GoalID:    ls.aggregate.NexumGoalID(),
			Head:      ls.aggregate.NexumPlanHead(),
			Planner:   coordPub.ID(),
			RequestID: sanitizeName(fmt.Sprintf("actuate-task-%s-%s", rec.GateID, res.WinningOptionID)),
			Tasks:     []nex.TaskSpec{taskSpec},
		}
		newHead, applyErr := stores.Goals.Apply(rev, nex.Sign(coordID, nex.PlanSignatureDomain, rev))
		if applyErr != nil {
			return fmt.Errorf("GoalStore.Apply(actuate BindingTaskSpec): %w", applyErr)
		}
		ls.aggregate.InstallPlanHead(newHead)
	}

	// Derive a deterministic, collision-free TaskRecord name.
	baseName := sanitizeName(strings.TrimPrefix(taskSpec.Nonce, "task-"))
	if baseName == "" {
		baseName = sanitizeName(fmt.Sprintf("actuated-%s-%s", rec.GateID, res.WinningOptionID))
	}
	taskName := baseName
	for suffix := 2; ls.aggregate.Task(taskName) != nil; suffix++ {
		taskName = sanitizeName(fmt.Sprintf("%s-%d", baseName, suffix))
	}

	var gateDeps []TaskGateDepSpec
	for _, gd := range taskSpec.GateDependencies {
		gateDeps = append(gateDeps, TaskGateDepSpec{
			GateID:        gd.GateID,
			RequiredPhase: gd.RequiredPhase,
			OptionID:      gd.OptionID,
		})
	}
	outs := slices.Clone(taskSpec.Outputs)
	if len(outs) == 0 {
		outs = []string{"output"}
	}
	failOuts := slices.Clone(taskSpec.FailureOutputs)
	if len(failOuts) == 0 {
		failOuts = []string{"partial"}
	}

	newTask := &TaskRecord{
		Name:               taskName,
		Purpose:            taskSpec.Purpose,
		AcceptanceCriteria: fmt.Sprintf("Satisfy Accord %q (%s) authorized TaskSpec %s", rec.GateID, res.WinningOptionID, shortStr(taskID, 16)),
		Scope:              taskSpec.Scope,
		Outputs:            outs,
		FailureOutputs:     failOuts,
		PinnedDeps:         slices.Clone(taskSpec.Dependencies),
		GateDeps:           gateDeps,
		DissentPolicy:      "block",
		TaskID:             taskID,
		PlanRegistered:     true,
		Artifacts:          make(map[string]nex.ArtifactRef),
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	initialStatus := TaskStatusUnclaimed
	if len(gateDeps) > 0 {
		gReady, gMismatch := ls.evaluateGateDepsLocked(newTask)
		switch {
		case gReady:
			initialStatus = TaskStatusUnclaimed
		case gMismatch:
			initialStatus = TaskStatusBlocked
		default:
			initialStatus = TaskStatusWaitingGate
		}
	}
	initTaskPhaseLocked(newTask, initialStatus, now)
	if err := ls.aggregate.DeclareTasks([]*TaskRecord{newTask}); err != nil {
		return err
	}
	ls.dirtySet.MarkTask(taskName)

	res.CreatedTaskName = taskName
	res.CreatedTaskID = taskID
	res.Actuated = true
	res.Summary = fmt.Sprintf("Authorized and created task %q (task_id=%.12s, status=%s) from decided Accord %q option %q",
		taskName, taskID, initialStatus, rec.GateID, res.WinningOptionID)
	return nil
}

// actuateDispositionLocked applies an offline-verified BindingDisposition decision
// onto live swarm state and attention records. Caller must hold ls.mu.
func (ls *liveSwarm) actuateDispositionLocked(rec *AccordRecord, res *AccordActuationResult, now time.Time) error {
	disp := strings.ToLower(strings.TrimSpace(res.Disposition))

	switch disp {
	case "refuse":
		affected, err := ls.aggregate.RefuseGateEvidence(rec.EvidenceTasks, rec.GateID, res.WinningOptionID, now)
		if err != nil {
			return err
		}
		for _, name := range affected {
			ls.dirtySet.MarkTask(name)
		}
		res.AffectedTasks = append(res.AffectedTasks, affected...)

		evID := fmt.Sprintf("accord-refused-%s-%d", rec.GateID, ls.aggregate.BoardSeq()+1)
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    rec.GateID,
			Kind:      EscalationKindAccordRefused,
			Summary:   fmt.Sprintf("Accord %q actuated disposition=refuse (option=%s)", rec.GateID, res.WinningOptionID),
			Detail:    fmt.Sprintf("Winning commitment %s authorized refusal; affected_tasks=%v", shortStr(res.WinningCommitment, 16), res.AffectedTasks),
			Pending:   false,
		})

		res.Summary = fmt.Sprintf("Actuated disposition=refuse from decided Accord %q (option=%q, blocked_tasks=%d)", rec.GateID, res.WinningOptionID, len(res.AffectedTasks))

	case "renegotiate":
		evID := fmt.Sprintf("accord-renegotiate-%s-%d", rec.GateID, ls.aggregate.BoardSeq()+1)
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    rec.GateID,
			Kind:      EscalationKindAccordRenegotiate,
			Summary:   fmt.Sprintf("Accord %q actuated disposition=renegotiate (option=%s)", rec.GateID, res.WinningOptionID),
			Detail:    fmt.Sprintf("Winning commitment %s authorized renegotiation; coordinate revised successor specs via @coordinator / spec-defect-renegotiator.", shortStr(res.WinningCommitment, 16)),
			Pending:   false,
		})

		res.Summary = fmt.Sprintf("Actuated disposition=renegotiate from decided Accord %q (option=%q, commitment=%.12s)", rec.GateID, res.WinningOptionID, res.WinningCommitment)

	case "hold":
		evID := fmt.Sprintf("accord-hold-%s-%d", rec.GateID, ls.aggregate.BoardSeq()+1)
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    rec.GateID,
			Kind:      EscalationKindAccordHold,
			Summary:   fmt.Sprintf("Accord %q actuated disposition=hold (option=%s)", rec.GateID, res.WinningOptionID),
			Pending:   false,
		})

		res.Summary = fmt.Sprintf("Actuated disposition=hold from decided Accord %q (option=%q)", rec.GateID, res.WinningOptionID)

	default:
		if len(res.ProtocolIDs) > 0 {
			res.Summary = fmt.Sprintf("Actuated disposition=%s and created %d successor protocol(s) from decided Accord %q (option=%q)",
				disp, len(res.ProtocolIDs), rec.GateID, res.WinningOptionID)
		} else {
			res.Summary = fmt.Sprintf("Actuated disposition=%s from decided Accord %q (option=%q, commitment=%.12s)",
				disp, rec.GateID, res.WinningOptionID, res.WinningCommitment)
		}
	}
	res.AppliedDisposition = disp
	res.Actuated = true
	return nil
}

// ActuateAccordBinding verifies an explicitly supplied V3AccordExportBundle offline against
// expectedHead (or the stored Accord's head when empty) and actuates its decided
// WinningBinding under the per-accord mutex, keeping verification and ProtocolV3Store creation off ls.mu.
func (m *Manager) ActuateAccordBinding(
	swarmID, callerConvID, gateID string,
	bundle nex.V3AccordExportBundle,
	expectedHead string,
	successors []nex.ProtocolSpecV3,
) (*AccordActuationResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may actuate an Accord binding")
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return nil, errors.New("gate_id is required")
	}

	releaseOperation, operationErr := m.lockAccordOperation(ls, gID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for ActuateAccordBinding(%q): %w", gID, err)
	}
	defer releaseStores()

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	head := strings.TrimSpace(expectedHead)
	if head == "" {
		head = rec.Head
	}
	prevSucc := rec.SuccessorSpecs
	if len(successors) > 0 {
		rec.SuccessorSpecs = cloneProtocolSpecs(successors)
		ls.aggregate.Accords().SetSuccessors(gID, successors)
	}
	recSnapshot := cloneAccord(rec)
	ls.mu.Unlock()

	res, actErr := m.actuateDecidedAccordOffLock(ls, gID, *recSnapshot, stores, bundle, nil, head, time.Now().UTC())
	if actErr != nil && len(successors) > 0 {
		ls.mu.Lock()
		if cur := ls.aggregate.Accords().Record(gID); cur != nil {
			ls.aggregate.Accords().SetSuccessors(gID, prevSucc)
		}
		ls.mu.Unlock()
	}
	ls.mu.Lock()
	ls.dirtySet.MarkAccord(gID)
	ls.dirtySet.MarkMeta()
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()
	return res, actErr
}

func (ls *liveSwarm) findSpecDefectRenegotiatorsLocked() []string {
	var out []string
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || name == RoleCoordinator {
			continue
		}
		agentLow := strings.ToLower(strings.TrimSpace(mem.Agent))
		nameLow := strings.ToLower(strings.TrimSpace(name))
		if agentLow == "spec-defect-renegotiator" ||
			strings.Contains(agentLow, "renegotiator") ||
			strings.Contains(nameLow, "renegotiator") {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// routeWorkSpecDefectLocked routes a reviewed task whose WorkReport.Outcome is
// nex.WorkSpecDefect ("specification_defect_reported") cleanly OUT of blind
// AutoSettle accept/rework/escalation loops so @coordinator or spec-defect-renegotiator
// can resolve with disposition="renegotiate"|"refuse" and optional successor_specs[].
// Caller must hold ls.mu.
func (m *Manager) routeWorkSpecDefectLocked(ls *liveSwarm,
	rec *TaskRecord,
	caller, verdictLabel, assessment string,
	entrySeq uint64,
	now time.Time,
	deferPersist bool,
) (*TaskRecord, []wakeRequest) {
	taskName := rec.Name
	renegotiators := ls.findSpecDefectRenegotiatorsLocked()
	mentions := []string{RoleCoordinator}
	mentions = append(mentions, renegotiators...)

	evID := fmt.Sprintf("spec-defect-renegotiate-%s-g%d", taskName, rec.Generation)
	summary := fmt.Sprintf("Task %q reported specification_defect_reported (gen=%d, witness @%s %s) — routed out of blind AutoSettle rework for renegotiation",
		taskName, rec.Generation, caller, verdictLabel)
	detail := fmt.Sprintf("Report summary: %s | Witness @%s assessment: %s",
		truncateText(rec.ReportSummary, 200), caller, truncateText(assessment, 240))

	alreadyRecorded := slices.ContainsFunc(ls.aggregate.Attention(), func(ae AttentionEvent) bool {
		return ae.ID == evID
	})
	if !alreadyRecorded {
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: rec.Assignee,
			TaskName:   taskName,
			Kind:       EscalationKindSpecDefectRenegotiate,
			Summary:    summary,
			Detail:     detail,
			Pending:    false,
		})
	}

	sysEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   EscalationKindSpecDefectRenegotiate,
		Author:   RoleCoordinator,
		Mentions: []string{RoleCoordinator},
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     summary + " -> resolve via nex_task_resolve(outcome=\"reject\", disposition=\"renegotiate\"|\"refuse\", successor_specs=[...])",
		Head:     rec.ProtocolHead,
		Meta: map[string]string{
			"work_outcome": string(nex.WorkSpecDefect),
			"generation":   fmt.Sprintf("%d", rec.Generation),
			"channel":      "task:" + taskName,
		},
	})
	if sysEntry.Seq > entrySeq {
		entrySeq = sysEntry.Seq
	}

	routedEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "spec_defect_routed",
		Author:   RoleCoordinator,
		Mentions: mentions,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     summary + " -> resolve via nex_task_resolve(outcome=\"reject\", disposition=\"renegotiate\"|\"refuse\", successor_specs=[...])",
		Head:     rec.ProtocolHead,
		Meta: map[string]string{
			"work_outcome": string(nex.WorkSpecDefect),
			"generation":   fmt.Sprintf("%d", rec.Generation),
			"channel":      "task:" + taskName,
		},
	})
	if routedEntry.Seq > entrySeq {
		entrySeq = routedEntry.Seq
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if !deferPersist {
		_ = ls.flushDirtyLocked()
	}

	actionHint := fmt.Sprintf("- SPEC DEFECT RENEGOTIATION on %q (gen=%d, report_outcome=%s, witness @%s %s): %s -> bypassed blind AutoSettle rework. Resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", disposition=\"renegotiate\", successor_specs=[...], reason=\"...\")` (or `disposition=\"refuse\"`).",
		taskName, rec.Generation, nex.WorkSpecDefect, caller, verdictLabel, truncateText(assessment, 180), ls.aggregate.SwarmID(), taskName)

	var wakes []wakeRequest
	for _, target := range mentions {
		if target == caller {
			continue
		}
		mem := ls.aggregate.Member(target)
		if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" {
			continue
		}
		wakes = append(wakes, wakeRequest{
			swarmID:      ls.aggregate.SwarmID(),
			memberName:   target,
			convID:       mem.ConversationID,
			modelEnum:    mem.ModelEnum,
			seq:          entrySeq,
			reason:       fmt.Sprintf("specification_defect_reported on task %q requires renegotiation", taskName),
			actionPrompt: actionHint,
			urgent:       true,
			commitment:   true,
		})
	}
	return cloneTask(rec), wakes
}
