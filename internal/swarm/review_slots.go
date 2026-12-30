package swarm

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

func normalizeNexModelFamily(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "other"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "other"
	}
	out := b.String()
	if len(out) > 64 {
		out = out[:64]
	}
	return out
}

func reviewSlotIDForIndex(idx int) string {
	return fmt.Sprintf("slot-%d", idx+1)
}

func memberFamilyForMember(m *MemberRecord) string {
	if m == nil {
		return "other"
	}
	return normalizeNexModelFamily(nonEmpty(m.ModelFamily, inferModelFamily(m.ModelLabel, m.ModelEnum, m.ModelRequested)))
}

func concreteModelFamilyFromStr(raw string) string {
	fam := strings.ToLower(strings.TrimSpace(raw))
	if fam == "" || fam == "other" || fam == "auto" {
		return ""
	}
	return normalizeNexModelFamily(fam)
}

func concreteModelFamily(m *MemberRecord) string {
	if m == nil {
		return ""
	}
	return concreteModelFamilyFromStr(nonEmpty(m.ModelFamily, inferModelFamily(m.ModelLabel, m.ModelEnum, m.ModelRequested)))
}

type preparedReviewSlotInput struct {
	goalID                   string
	taskID                   string
	taskName                 string
	workGen                  uint64
	protocolID               string
	workerPub                nex.Public
	workerFamily             string
	coordPub                 nex.Public
	reportDigest             string
	manifest                 nex.EvidenceManifest
	pinnedDeps               []nex.TaskDependency
	guidedReview             bool
	requireStrictCrossFamily bool
	witnessStrategy          string
	dissentPolicy            string
	reqWitnesses             []string
	memberByPubID            map[string]string
	familyByPubID            map[string]string
	fallbackByPubID          map[string]bool
	pubByMember              map[string]nex.Public
	pinnedByMember           map[string]bool
}

func buildPreparedReviewSlotInputLocked(ls *liveSwarm, rec *TaskRecord, workerPub nex.Public, workerMem *MemberRecord) preparedReviewSlotInput {
	slotInput := preparedReviewSlotInput{
		goalID:                   ls.aggregate.NexumGoalID(),
		taskID:                   rec.TaskID,
		taskName:                 rec.Name,
		workGen:                  rec.Generation,
		protocolID:               rec.ProtocolID,
		workerPub:                workerPub,
		workerFamily:             memberFamilyForMember(workerMem),
		pinnedDeps:               slices.Clone(rec.PinnedDeps),
		guidedReview:             ls.aggregate.GuidedReview(),
		requireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(),
		witnessStrategy:          ls.aggregate.DefaultWitnessStrategy(),
		dissentPolicy:            rec.DissentPolicy,
		reqWitnesses:             slices.Clone(rec.RequiredWitnesses),
		memberByPubID:            make(map[string]string),
		familyByPubID:            make(map[string]string),
		fallbackByPubID:          make(map[string]bool),
		pubByMember:              make(map[string]nex.Public),
		pinnedByMember:           make(map[string]bool),
	}
	if cp, cOK, _ := ls.vault.PublicKey(RoleCoordinator); cOK {
		slotInput.coordPub = cp
	}
	for _, mem := range ls.aggregate.Members() {
		if mem == nil {
			continue
		}
		if wv := ls.memberVaultLocked(mem.Name); wv != nil {
			if pub, pOK, _ := wv.PublicKey(mem.Name); pOK {
				slotInput.pubByMember[mem.Name] = pub
				slotInput.memberByPubID[pub.ID()] = mem.Name
				slotInput.familyByPubID[pub.ID()] = memberFamilyForMember(mem)
				if mem.FallbackFrom3P {
					slotInput.fallbackByPubID[pub.ID()] = true
				}
			}
		}
	}
	return slotInput
}

// buildReviewSlotStateFromSpec constructs and signs the immutable P2A ReviewSubject,
// initial epoch-1 AssignmentTransitions, ReviewSlotSession, and durable ReviewSlotTaskState.
// Runs strictly without holding ls.mu so residency/protocol store reads never nest under ls.mu.
func buildReviewSlotStateFromSpec(
	vault *KeyVault,
	stores *statebackend.NexumStores,
	in preparedReviewSlotInput,
) (*model.ReviewSlotTaskState, *nex.ReviewSlotSession, error) {
	if vault == nil || stores == nil || stores.Protocols == nil || len(in.reqWitnesses) == 0 {
		return nil, nil, nil
	}
	rawSpec, _, _, _, err := stores.Protocols.ExportSignedBytes(in.protocolID)
	if err != nil {
		return nil, nil, fmt.Errorf("export V3 spec for review slots %q: %w", in.protocolID, err)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return nil, nil, fmt.Errorf("decode V3 spec for review slots %q: %w", in.protocolID, err)
	}
	specDigest, err := spec.Digest()
	if err != nil {
		return nil, nil, err
	}
	if len(spec.Stages) == 0 {
		return nil, nil, fmt.Errorf("V3 spec %q has no stages", in.protocolID)
	}
	stSpec := spec.Stages[0]

	initialWitnessPubIDs := make(map[string]bool, len(in.reqWitnesses))
	for _, wn := range in.reqWitnesses {
		if pub, ok := in.pubByMember[wn]; ok {
			initialWitnessPubIDs[pub.ID()] = true
		}
	}

	// Build EligiblePrincipals strictly matching spec.Participants ∩ stSpec.AllowedWitnesses
	// so cold offline VerifyReviewSlotSettlement succeeds with spec attached.
	partByID := make(map[string]nex.Public, len(spec.Participants))
	for _, p := range spec.Participants {
		partByID[p.ID()] = p
	}
	eligible := make([]nex.ReviewEligiblePrincipal, 0, len(stSpec.AllowedWitnesses))
	seenElig := make(map[string]bool, len(stSpec.AllowedWitnesses))
	for _, pid := range stSpec.AllowedWitnesses {
		if pid == "" || pid == in.workerPub.ID() || seenElig[pid] {
			continue
		}
		pub, ok := partByID[pid]
		if !ok {
			continue
		}
		rawFam := in.familyByPubID[pid]
		if in.requireStrictCrossFamily && !initialWitnessPubIDs[pid] {
			if in.fallbackByPubID[pid] || concreteModelFamilyFromStr(rawFam) == "" {
				continue
			}
		}
		seenElig[pid] = true
		eligible = append(eligible, nex.ReviewEligiblePrincipal{
			Principal:   pub,
			ModelFamily: normalizeNexModelFamily(rawFam),
		})
	}
	if len(eligible) < len(in.reqWitnesses) {
		return nil, nil, nil // non-standard/coordinator-only witness configuration; keep legacy path cleanly
	}

	quorum := nex.WitnessQuorum{RequiredM: len(in.reqWitnesses), TotalN: len(in.reqWitnesses)}
	if stSpec.Quorum != nil {
		quorum = *stSpec.Quorum
	} else {
		workerConcreteFam := concreteModelFamilyFromStr(in.workerFamily)
		assignedFams := make(map[string]bool, len(in.reqWitnesses))
		allDiffer := len(in.reqWitnesses) > 0 && workerConcreteFam != ""
		for _, wn := range in.reqWitnesses {
			pub, ok := in.pubByMember[wn]
			if !ok {
				allDiffer = false
				continue
			}
			wf := concreteModelFamilyFromStr(in.familyByPubID[pub.ID()])
			if wf != "" {
				assignedFams[wf] = true
			}
			if wf == "" || wf == workerConcreteFam {
				allDiffer = false
			}
		}
		if in.requireStrictCrossFamily {
			if len(assignedFams) >= 2 {
				quorum.RequiredFamilies = min(len(assignedFams), quorum.RequiredM)
			} else if len(assignedFams) == 1 {
				quorum.RequiredFamilies = 1
			}
			if allDiffer {
				quorum.RequireStrictCrossFamily = true
			}
		} else if strings.EqualFold(strings.TrimSpace(in.witnessStrategy), "cross_family") && len(assignedFams) >= 2 {
			quorum.RequiredFamilies = min(len(assignedFams), quorum.RequiredM)
		}
	}
	if quorum.TotalN != len(in.reqWitnesses) {
		return nil, nil, nil
	}
	enforceSlotFamily := in.requireStrictCrossFamily ||
		quorum.RequireStrictCrossFamily ||
		quorum.RequiredFamilies >= 2 ||
		strings.EqualFold(strings.TrimSpace(in.witnessStrategy), "cross_family")

	slots := make([]nex.ReviewSlotSpec, 0, len(in.reqWitnesses))
	slotInitMember := make(map[string]string, len(in.reqWitnesses))
	slotInitPubID := make(map[string]string, len(in.reqWitnesses))
	for i, wn := range in.reqWitnesses {
		pub, ok := in.pubByMember[wn]
		if !ok || !seenElig[pub.ID()] {
			return nil, nil, nil
		}
		sid := reviewSlotIDForIndex(i)
		sp := nex.ReviewSlotSpec{SlotID: sid}
		if in.guidedReview || in.pinnedByMember[wn] {
			sp.PinnedPrincipalID = pub.ID()
		}
		if enforceSlotFamily {
			if wf := concreteModelFamilyFromStr(in.familyByPubID[pub.ID()]); wf != "" {
				sp.RequiredModelFamily = wf
			}
		}
		slots = append(slots, sp)
		slotInitMember[sid] = wn
		slotInitPubID[sid] = pub.ID()
	}
	reviewPolicy := spec.ReviewPolicy
	if stSpec.ReviewPolicy != nil {
		reviewPolicy = *stSpec.ReviewPolicy
	}

	goalID := strings.TrimSpace(in.goalID)
	if !model.IsHex64(goalID) {
		goalID = ""
	}
	selectedDigest := strings.TrimSpace(in.reportDigest)
	if !model.IsHex64(selectedDigest) {
		selectedDigest = nex.Hash(selectedDigest)
	}
	manifest := in.manifest
	if !model.IsHex64(manifest.MethodHash) {
		manifest.MethodHash = nex.Hash("nectere-review-subject")
	}

	var validDeps []nex.TaskDependency
	seenDepInput := make(map[string]bool, len(in.pinnedDeps))
	for _, dep := range in.pinnedDeps {
		if dep.Input == "" || seenDepInput[dep.Input] {
			continue
		}
		if !model.IsHex64(dep.TaskID) || !model.IsHex64(dep.Head) || !model.IsHex64(dep.Digest) || dep.ProtocolID == "" {
			continue
		}
		seenDepInput[dep.Input] = true
		validDeps = append(validDeps, dep)
	}

	subject, err := vault.SignReviewSubject(RoleCoordinator, nex.ReviewSubject{
		GoalID:               goalID,
		TaskID:               in.taskID,
		AuthorityID:          in.coordPub.ID(),
		WorkGeneration:       in.workGen,
		ProtocolID:           in.protocolID,
		SpecDigest:           specDigest,
		StageID:              stSpec.ID,
		WorkerID:             in.workerPub.ID(),
		WorkerModelFamily:    normalizeNexModelFamily(in.workerFamily),
		SelectedReportDigest: selectedDigest,
		ReviewInputManifest:  manifest,
		ResolvedDependencies: validDeps,
		Slots:                slots,
		Quorum:               quorum,
		ReviewPolicy:         reviewPolicy,
		EligiblePrincipals:   eligible,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("sign P2A ReviewSubject(%q): %w", in.taskName, err)
	}
	subjDig, err := subject.Digest()
	if err != nil {
		return nil, nil, err
	}
	subjRaw, err := nex.EncodeReviewSubjectCanonical(subject)
	if err != nil {
		return nil, nil, err
	}

	session, err := nex.NewReviewSlotSession(in.coordPub, subject)
	if err != nil {
		return nil, nil, fmt.Errorf("new P2A ReviewSlotSession(%q): %w", in.taskName, err)
	}

	slotRefs := make([]model.ReviewSlotAssignmentRef, 0, len(subject.Slots))
	historyRaw := make([][]byte, 0, len(subject.Slots))
	for _, sl := range subject.Slots {
		wn := slotInitMember[sl.SlotID]
		pid := slotInitPubID[sl.SlotID]
		tr, tErr := vault.SignAssignmentTransition(RoleCoordinator, nex.AssignmentTransition{
			SubjectDigest: subjDig,
			SlotID:        sl.SlotID,
			PriorEpoch:    0,
			NextEpoch:     1,
			PrincipalID:   pid,
			AuthorityID:   in.coordPub.ID(),
			ReasonCode:    nex.TransitionReasonInitialAssignment,
			Reason:        fmt.Sprintf("initial review slot %s assignment to @%s", sl.SlotID, wn),
		})
		if tErr != nil {
			return nil, nil, fmt.Errorf("sign initial AssignmentTransition(%s): %w", sl.SlotID, tErr)
		}
		if err := session.ApplyTransition(tr); err != nil {
			return nil, nil, fmt.Errorf("apply initial AssignmentTransition(%s): %w", sl.SlotID, err)
		}
		trDig, err := tr.Digest()
		if err != nil {
			return nil, nil, err
		}
		trRaw, err := nex.EncodeAssignmentTransitionCanonical(tr)
		if err != nil {
			return nil, nil, err
		}
		historyRaw = append(historyRaw, trRaw)
		slotRefs = append(slotRefs, model.ReviewSlotAssignmentRef{
			SlotID:               sl.SlotID,
			CurrentMember:        wn,
			CurrentPrincipalID:   pid,
			CurrentEpoch:         1,
			CurrentAssignmentDig: trDig,
			RequiredModelFamily:  sl.RequiredModelFamily,
			PinnedPrincipalID:    sl.PinnedPrincipalID,
			GuidedPin:            sl.PinnedPrincipalID != "",
		})
	}

	state := &model.ReviewSlotTaskState{
		SubjectDigest:         subjDig,
		SubjectCanonicalJSON:  subjRaw,
		AuthorityPub:          in.coordPub,
		StageID:               stSpec.ID,
		SelectedReportDigest:  selectedDigest,
		Slots:                 slotRefs,
		TransitionHistoryJSON: historyRaw,
		MemberByPrincipalID:   maps.Clone(in.memberByPubID),
	}
	return state, session, nil
}

// rehydrateReviewSlotSession rebuilds a verified in-memory nex.ReviewSlotSession
// strictly from durable ReviewSlotTaskState canonical JSON records.
func rehydrateReviewSlotSession(st *model.ReviewSlotTaskState) (*nex.ReviewSlotSession, nex.ReviewSubject, error) {
	if st == nil || len(st.SubjectCanonicalJSON) == 0 {
		return nil, nex.ReviewSubject{}, errors.New("task has no persisted P2A review slot state")
	}
	subj, err := nex.DecodeReviewSubjectStrict(st.SubjectCanonicalJSON)
	if err != nil {
		return nil, nex.ReviewSubject{}, fmt.Errorf("decode persisted ReviewSubject: %w", err)
	}
	sess, err := nex.NewReviewSlotSession(st.AuthorityPub, subj)
	if err != nil {
		return nil, nex.ReviewSubject{}, fmt.Errorf("rehydrate ReviewSlotSession: %w", err)
	}
	for i, rawTr := range st.TransitionHistoryJSON {
		tr, tErr := nex.DecodeAssignmentTransitionStrict(rawTr)
		if tErr != nil {
			return nil, nex.ReviewSubject{}, fmt.Errorf("decode transition[%d]: %w", i, tErr)
		}
		if err := sess.ApplyTransition(tr); err != nil {
			return nil, nex.ReviewSubject{}, fmt.Errorf("replay transition[%d]: %w", i, err)
		}
	}
	for i, vr := range st.CountedVerdicts {
		v, vErr := nex.DecodeReviewSlotVerdictStrict(vr.CanonicalJSON)
		if vErr != nil {
			return nil, nex.ReviewSubject{}, fmt.Errorf("decode counted verdict[%d]: %w", i, vErr)
		}
		if _, err := sess.SubmitVerdict(v); err != nil {
			return nil, nex.ReviewSubject{}, fmt.Errorf("replay counted verdict[%d]: %w", i, err)
		}
	}
	for i, vr := range st.LateAuditVerdicts {
		v, vErr := nex.DecodeReviewSlotVerdictStrict(vr.CanonicalJSON)
		if vErr != nil {
			return nil, nex.ReviewSubject{}, fmt.Errorf("decode late verdict[%d]: %w", i, vErr)
		}
		if err := sess.RecordLateAuditVerdict(v); err != nil {
			return nil, nex.ReviewSubject{}, fmt.Errorf("replay late verdict[%d]: %w", i, err)
		}
	}
	return sess, subj, nil
}

func (ls *liveSwarm) getOrRehydrateSlotSession(taskName string, st *model.ReviewSlotTaskState) (*nex.ReviewSlotSession, nex.ReviewSubject, error) {
	if st == nil || len(st.SubjectCanonicalJSON) == 0 {
		return nil, nex.ReviewSubject{}, errors.New("no review slot state")
	}
	subj, err := nex.DecodeReviewSubjectStrict(st.SubjectCanonicalJSON)
	if err != nil {
		return nil, nex.ReviewSubject{}, err
	}
	ls.v3Mu.Lock()
	if ls.reviewSlotSessions != nil {
		if existing, ok := ls.reviewSlotSessions[taskName]; ok && existing != nil && existing.SubjectDigest() == st.SubjectDigest {
			ls.v3Mu.Unlock()
			return existing, subj, nil
		}
	}
	ls.v3Mu.Unlock()

	sess, subj, err := rehydrateReviewSlotSession(st)
	if err != nil {
		return nil, nex.ReviewSubject{}, err
	}
	ls.v3Mu.Lock()
	if ls.reviewSlotSessions == nil {
		ls.reviewSlotSessions = make(map[string]*nex.ReviewSlotSession)
	}
	ls.reviewSlotSessions[taskName] = sess
	ls.v3Mu.Unlock()
	return sess, subj, nil
}

func (ls *liveSwarm) setSlotSession(taskName string, sess *nex.ReviewSlotSession) {
	ls.v3Mu.Lock()
	defer ls.v3Mu.Unlock()
	if sess == nil {
		delete(ls.reviewSlotSessions, taskName)
		return
	}
	if ls.reviewSlotSessions == nil {
		ls.reviewSlotSessions = make(map[string]*nex.ReviewSlotSession)
	}
	ls.reviewSlotSessions[taskName] = sess
}

func findActiveSlotForMember(st *model.ReviewSlotTaskState, memberName, principalID string) (model.ReviewSlotAssignmentRef, bool) {
	if st == nil {
		return model.ReviewSlotAssignmentRef{}, false
	}
	for _, sl := range st.Slots {
		if (memberName != "" && sl.CurrentMember == memberName) || (principalID != "" && sl.CurrentPrincipalID == principalID) {
			return sl, true
		}
	}
	return model.ReviewSlotAssignmentRef{}, false
}

// findHistoricalFencedTransition returns the most recent historical AssignmentTransition
// where principalID occupied a slot that has since moved to a strictly higher epoch.
func findHistoricalFencedTransition(st *model.ReviewSlotTaskState, principalID string) (nex.AssignmentTransition, bool) {
	if st == nil || principalID == "" {
		return nex.AssignmentTransition{}, false
	}
	activeEpochBySlot := make(map[string]uint64, len(st.Slots))
	for _, sl := range st.Slots {
		activeEpochBySlot[sl.SlotID] = sl.CurrentEpoch
	}
	var match nex.AssignmentTransition
	found := false
	for _, rawTr := range st.TransitionHistoryJSON {
		tr, err := nex.DecodeAssignmentTransitionStrict(rawTr)
		if err != nil {
			continue
		}
		if tr.PrincipalID == principalID && tr.NextEpoch < activeEpochBySlot[tr.SlotID] {
			if !found || tr.NextEpoch > match.NextEpoch {
				match = tr
				found = true
			}
		}
	}
	return match, found
}

type slotVerdictCommitOutput struct {
	slotID        string
	epoch         uint64
	verdictDigest string
	canonicalJSON []byte
	updatedState  *model.ReviewSlotTaskState
}

// signAndRecordActiveSlotVerdict signs a P2A ReviewSlotVerdict bound to caller's
// active AssignmentTransition and records it into the task's ReviewSlotSession.
func signAndRecordActiveSlotVerdict(
	ls *liveSwarm,
	taskName string,
	st *model.ReviewSlotTaskState,
	caller string,
	witVault *KeyVault,
	witPub nex.Public,
	witFamily string,
	severity nex.ReviewSeverity,
	score float64,
	dissent bool,
	assessment string,
	assessHash string,
) (*slotVerdictCommitOutput, error) {
	record, err := signActiveSlotVerdict(ls, taskName, st, caller, witVault, witPub, witFamily, severity, score, dissent, assessment, assessHash, nil)
	if err != nil || record == nil {
		return nil, err
	}
	return record()
}

// signActiveSlotVerdict validates and signs a P2A ReviewSlotVerdict without
// mutating ReviewSlotSession or Nexum logs until the returned commit closure runs.
func signActiveSlotVerdict(
	ls *liveSwarm,
	taskName string,
	st *model.ReviewSlotTaskState,
	caller string,
	witVault *KeyVault,
	witPub nex.Public,
	witFamily string,
	severity nex.ReviewSeverity,
	score float64,
	dissent bool,
	assessment string,
	assessHash string,
	suppliedAtt *nex.ExecutionAttestation,
) (func() (*slotVerdictCommitOutput, error), error) {
	if st == nil || len(st.SubjectCanonicalJSON) == 0 {
		return nil, nil
	}
	slotRef, ok := findActiveSlotForMember(st, caller, witPub.ID())
	if !ok {
		return nil, nil
	}
	checkSlotCallerEligible := func() (uint64, string, error) {
		if ls == nil {
			return 0, "", errors.New("live swarm unavailable for review slot verdict")
		}
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		if !ls.aggregate.Hydrated() {
			return 0, "", errors.New("swarm not hydrated for review slot verdict")
		}
		rec := ls.aggregate.Task(taskName)
		mem := ls.aggregate.Member(caller)
		if rec == nil || mem == nil || mem.State == MemberStateKilled {
			return 0, "", fmt.Errorf("reviewer @%s or task %q unavailable for slot verdict", caller, taskName)
		}
		if witPub.ID() != "" && (strings.TrimSpace(mem.PublicID) == "" || mem.PublicID != witPub.ID()) {
			return 0, "", fmt.Errorf("reviewer @%s principal mismatch for slot verdict", caller)
		}
		if strings.TrimSpace(witFamily) != "" && strings.TrimSpace(mem.ModelFamily) != "" &&
			normalizeNexModelFamily(witFamily) != normalizeNexModelFamily(mem.ModelFamily) {
			return 0, "", fmt.Errorf("reviewer @%s model family provenance mismatch (%s != %s)", caller, witFamily, mem.ModelFamily)
		}
		dec, err := verifyReviewerEligibilityLocked(ls, mem, rec, suppliedAtt, strings.TrimSpace(modelguide.EligibilityPolicySHA()))
		if err != nil {
			return 0, "", err
		}
		return rec.Generation, dec.PolicySHA, nil
	}
	taskGen, expectedPolicySHA, err := checkSlotCallerEligible()
	if err != nil {
		return nil, err
	}
	sess, subj, err := ls.getOrRehydrateSlotSession(taskName, st)
	if err != nil {
		return nil, err
	}
	if taskGen > 0 && subj.WorkGeneration != taskGen {
		return nil, fmt.Errorf("review slot subject generation mismatch (%d != %d)", subj.WorkGeneration, taskGen)
	}
	curTr, ok := sess.CurrentAssignment(slotRef.SlotID)
	if !ok {
		return nil, fmt.Errorf("review slot %q missing active assignment transition", slotRef.SlotID)
	}
	if curTr.PrincipalID != witPub.ID() || (st.SubjectDigest != "" && curTr.SubjectDigest != st.SubjectDigest) {
		return nil, fmt.Errorf("review slot %q assignment transition provenance mismatch", slotRef.SlotID)
	}
	effSev := severity
	if effSev == "" {
		if dissent {
			effSev = nex.SeverityBlocking
		} else {
			effSev = nex.SeverityAdvisory
		}
	}
	if dissent && effSev == nex.SeverityAdvisory {
		effSev = nex.SeverityBlocking
	}
	effScore := score
	if effScore == 0 && !dissent {
		effScore = 1.0
	}
	cleanAssess := strings.ReplaceAll(strings.TrimSpace(assessment), "\x00", "")
	if len(cleanAssess) > nex.MaxProtocolV3TextBytes {
		cut := nex.MaxProtocolV3TextBytes
		for cut > 0 && !utf8.RuneStart(cleanAssess[cut]) {
			cut--
		}
		cleanAssess = cleanAssess[:cut]
	}
	signedVerdict, err := witVault.SignReviewSlotVerdict(caller, subj, curTr, nex.ReviewSlotVerdict{
		ModelFamily:      normalizeNexModelFamily(witFamily),
		Severity:         effSev,
		Approve:          !dissent,
		Score:            effScore,
		Assessment:       cleanAssess,
		AssessmentDigest: assessHash,
	})
	if err != nil {
		return nil, fmt.Errorf("sign P2A ReviewSlotVerdict(%s): %w", slotRef.SlotID, err)
	}
	return func() (*slotVerdictCommitOutput, error) {
		if _, curPolicySHA, err := checkSlotCallerEligible(); err != nil {
			return nil, err
		} else if curPolicySHA != expectedPolicySHA || expectedPolicySHA == "" {
			return nil, errors.New("review slot verdict policy digest changed before submit")
		}
		receipt, err := sess.SubmitVerdict(signedVerdict)
		if err != nil {
			return nil, fmt.Errorf("record P2A ReviewSlotVerdict(%s): %w", slotRef.SlotID, err)
		}
		rawBytes, ok := sess.VerdictBytes(slotRef.SlotID)
		if !ok {
			rawBytes, err = nex.EncodeReviewSlotVerdictCanonical(signedVerdict)
			if err != nil {
				return nil, err
			}
		}
		nextState := model.CloneReviewSlotTaskState(st)
		ref := model.ReviewSlotVerdictRef{
			SlotID:          slotRef.SlotID,
			MemberName:      caller,
			PrincipalID:     witPub.ID(),
			AssignmentEpoch: curTr.NextEpoch,
			VerdictDigest:   receipt.VerdictDigest,
			CanonicalJSON:   rawBytes,
			Approve:         !dissent,
		}
		idx := slices.IndexFunc(nextState.CountedVerdicts, func(v model.ReviewSlotVerdictRef) bool { return v.SlotID == slotRef.SlotID })
		if idx >= 0 {
			nextState.CountedVerdicts[idx] = ref
		} else {
			nextState.CountedVerdicts = append(nextState.CountedVerdicts, ref)
		}
		return &slotVerdictCommitOutput{
			slotID:        slotRef.SlotID,
			epoch:         curTr.NextEpoch,
			verdictDigest: receipt.VerdictDigest,
			canonicalJSON: rawBytes,
			updatedState:  nextState,
		}, nil
	}, nil
}

// handleLateFencedSlotVerdictLocked handles an authenticated witness review arriving
// from a fenced historical assignment (< active slot epoch) after a slot replacement.
// Credible late authenticated dissent is NEVER silently discarded: it is verified,
// recorded in LateAuditVerdicts, and places a visible safety hold on the task.
func (m *Manager) handleLateFencedSlotVerdictLocked(
	ls *liveSwarm,
	rec *TaskRecord,
	caller string,
	req WitnessReviewRequest,
) (*TaskRecord, []wakeRequest, bool, error) {
	if rec == nil || rec.ReviewSlotState == nil {
		return nil, nil, false, nil
	}
	witVault := ls.memberVaultLocked(caller)
	if witVault == nil {
		return nil, nil, false, nil
	}
	witPub, ok, err := witVault.PublicKey(caller)
	if err != nil || !ok {
		return nil, nil, false, nil
	}
	histTr, found := findHistoricalFencedTransition(rec.ReviewSlotState, witPub.ID())
	if !found {
		return nil, nil, false, nil
	}
	if strings.TrimSpace(req.Assessment) == "" {
		return nil, nil, true, errors.New("assessment is required for witness review")
	}

	if stDig := strings.TrimSpace(rec.ReviewSlotState.SubjectDigest); stDig != "" && histTr.SubjectDigest != "" && histTr.SubjectDigest != stDig {
		return nil, nil, true, errors.New("late fenced verdict subject digest mismatch")
	}
	sess, subj, err := ls.getOrRehydrateSlotSession(rec.Name, rec.ReviewSlotState)
	if err != nil {
		return nil, nil, true, err
	}
	if rec.Generation > 0 && subj.WorkGeneration != rec.Generation {
		return nil, nil, true, fmt.Errorf("late fenced verdict generation mismatch (%d != %d)", subj.WorkGeneration, rec.Generation)
	}
	callerMem := ls.aggregate.Member(caller)
	if callerMem == nil {
		return nil, nil, true, fmt.Errorf("late fenced witness @%s record missing", caller)
	}
	if witPub.ID() != "" && (strings.TrimSpace(callerMem.PublicID) == "" || callerMem.PublicID != witPub.ID()) {
		return nil, nil, true, fmt.Errorf("late fenced witness @%s principal mismatch", caller)
	}
	if _, err := verifyReviewerEligibilityLocked(ls, callerMem, rec, req.Attestation, strings.TrimSpace(modelguide.EligibilityPolicySHA())); err != nil {
		return nil, nil, true, err
	}
	witFamily := memberFamilyForMember(callerMem)
	effSev := req.ReviewSeverity
	if effSev == "" {
		if req.Dissent {
			effSev = nex.SeverityBlocking
		} else {
			effSev = nex.SeverityAdvisory
		}
	}
	if req.Dissent && effSev == nex.SeverityAdvisory {
		effSev = nex.SeverityBlocking
	}
	effScore := req.ReviewScore
	if effScore == 0 && !req.Dissent {
		effScore = 1.0
	}
	cleanAssess := strings.TrimSpace(req.Assessment)
	if len(cleanAssess) > nex.MaxProtocolV3TextBytes {
		cleanAssess = cleanAssess[:nex.MaxProtocolV3TextBytes]
	}
	assessHash := nex.Hash(req.Assessment)

	signedLate, err := witVault.SignReviewSlotVerdict(caller, subj, histTr, nex.ReviewSlotVerdict{
		ModelFamily:      witFamily,
		Severity:         effSev,
		Approve:          !req.Dissent,
		Score:            effScore,
		Assessment:       cleanAssess,
		AssessmentDigest: assessHash,
	})
	if err != nil {
		return nil, nil, true, fmt.Errorf("sign late P2A verdict: %w", err)
	}
	if err := sess.RecordLateAuditVerdict(signedLate); err != nil {
		return nil, nil, true, fmt.Errorf("record late P2A audit verdict: %w", err)
	}
	rawLate, err := nex.EncodeReviewSlotVerdictCanonical(signedLate)
	if err != nil {
		return nil, nil, true, err
	}
	lateDig := nex.Hash(rawLate)
	now := m.nowForLineage().UTC()

	nextState := model.CloneReviewSlotTaskState(rec.ReviewSlotState)
	lateRef := model.ReviewSlotVerdictRef{
		SlotID:          histTr.SlotID,
		MemberName:      caller,
		PrincipalID:     witPub.ID(),
		AssignmentEpoch: histTr.NextEpoch,
		VerdictDigest:   lateDig,
		CanonicalJSON:   rawLate,
		Approve:         !req.Dissent,
		LateAudit:       true,
	}
	if !slices.ContainsFunc(nextState.LateAuditVerdicts, func(v model.ReviewSlotVerdictRef) bool {
		return v.SlotID == lateRef.SlotID && v.AssignmentEpoch == lateRef.AssignmentEpoch
	}) {
		nextState.LateAuditVerdicts = append(nextState.LateAuditVerdicts, lateRef)
	}

	isBlocking := req.Dissent || sess.HasLateBlockingConcern()
	var wakes []wakeRequest
	var updated *TaskRecord
	if isBlocking {
		holdReason := fmt.Sprintf("late authenticated dissent from fenced witness @%s on %s (epoch %d): %s",
			caller, histTr.SlotID, histTr.NextEpoch, truncateText(cleanAssess, 200))
		nextState.SafetyHold = true
		nextState.SafetyHoldReason = holdReason
		updated, err = ls.aggregate.ApplyReviewSafetyHold(rec.Name, holdReason, nextState, now)
		if err != nil {
			return nil, nil, true, err
		}
		evID := fmt.Sprintf("late-dissent-hold-%s-%s-ep%d", rec.Name, histTr.SlotID, histTr.NextEpoch)
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: caller,
			TaskName:   rec.Name,
			Kind:       "late_dissent_safety_hold",
			Summary:    fmt.Sprintf("Safety hold on %q: late authenticated dissent from @%s (%s epoch %d)", rec.Name, caller, histTr.SlotID, histTr.NextEpoch),
			Detail:     truncateText(cleanAssess, 400),
			Pending:    true,
		})
		entry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindCommitment,
			Action:   "late_dissent_safety_hold",
			Author:   caller,
			Mentions: []string{RoleCoordinator},
			TaskName: rec.Name,
			Channel:  "task:" + rec.Name,
			Digest:   lateDig,
			Text:     fmt.Sprintf("SAFETY HOLD on %q: credible late authenticated dissent by fenced @%s (%s epoch %d): %s", rec.Name, caller, histTr.SlotID, histTr.NextEpoch, truncateText(cleanAssess, 240)),
			Meta: map[string]string{
				"slot_id":      histTr.SlotID,
				"epoch":        fmt.Sprintf("%d", histTr.NextEpoch),
				"safety_hold":  "true",
				"late_dissent": "true",
				"channel":      "task:" + rec.Name,
			},
		})
		if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled {
			wakes = append(wakes, wakeRequest{
				swarmID:      ls.swarmID,
				memberName:   RoleCoordinator,
				convID:       cm.ConversationID,
				modelEnum:    cm.ModelEnum,
				seq:          entry.Seq,
				reason:       holdReason,
				actionPrompt: fmt.Sprintf("- Task %q placed on SAFETY HOLD due to late authenticated dissent by fenced witness @%s (%s epoch %d): %s -> adjudicate before settling.", rec.Name, caller, histTr.SlotID, histTr.NextEpoch, truncateText(cleanAssess, 200)),
				urgent:       true,
				commitment:   true,
				taskName:     rec.Name,
				generation:   rec.Generation,
			})
		}
		m.recordReviewPortLateDissentLocked(ls, updated, histTr, caller, witPub.ID(), lateDig, cleanAssess, now)
	} else {
		updated, err = ls.aggregate.SetTaskReviewSlotState(rec.Name, nextState, nextState.SubjectDigest, nextState.SettlementDigest)
		if err != nil {
			return nil, nil, true, err
		}
	}
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(rec.Name)
	m.scheduleDirtyFlushLocked(ls)
	return updated, wakes, true, nil
}

// buildAndPersistReviewSlotSettlement constructs, signs, self-verifies, and stores
// the canonical Nexum P2A ReviewSlotSettlement artifact on task settlement.
// Called BEFORE adapter.CommitResolve so any settlement-build, verification, or
// artifact persistence error aborts cleanly before finalizing TaskAccepted in Nexum.
func buildAndPersistReviewSlotSettlement(
	ls *liveSwarm,
	stores *statebackend.NexumStores,
	artsStore interface {
		Put([]byte, string) (nex.ArtifactRef, error)
	},
	rec *TaskRecord,
	taskOut nex.TaskOutcome,
	finH uint64,
	outcome string,
	disposition string,
	reason string,
) (string, string, error) {
	if ls == nil || stores == nil || stores.Protocols == nil || rec == nil || rec.ReviewSlotState == nil {
		return "", "", nil
	}
	if outcome == "accept" || taskOut == nex.TaskAccepted {
		ls.mu.Lock()
		eligErr := verifyTaskAcceptanceEligibilityLocked(ls, rec, strings.TrimSpace(modelguide.EligibilityPolicySHA()))
		ls.mu.Unlock()
		if eligErr != nil {
			return "", "", eligErr
		}
	}
	return buildAndPersistReviewSlotSettlementCore(ls, stores, artsStore, rec, taskOut, finH, outcome, disposition, reason)
}

func buildAndPersistReviewSlotSettlementLocked(
	ls *liveSwarm,
	stores *statebackend.NexumStores,
	artsStore interface {
		Put([]byte, string) (nex.ArtifactRef, error)
	},
	rec *TaskRecord,
	taskOut nex.TaskOutcome,
	finH uint64,
	outcome string,
	disposition string,
	reason string,
) (string, string, error) {
	if ls == nil || stores == nil || stores.Protocols == nil || rec == nil || rec.ReviewSlotState == nil {
		return "", "", nil
	}
	if outcome == "accept" || taskOut == nex.TaskAccepted {
		if eligErr := verifyTaskAcceptanceEligibilityLocked(ls, rec, strings.TrimSpace(modelguide.EligibilityPolicySHA())); eligErr != nil {
			return "", "", eligErr
		}
	}
	return buildAndPersistReviewSlotSettlementCore(ls, stores, artsStore, rec, taskOut, finH, outcome, disposition, reason)
}

func buildAndPersistReviewSlotSettlementCore(
	ls *liveSwarm,
	stores *statebackend.NexumStores,
	artsStore interface {
		Put([]byte, string) (nex.ArtifactRef, error)
	},
	rec *TaskRecord,
	taskOut nex.TaskOutcome,
	finH uint64,
	outcome string,
	disposition string,
	reason string,
) (string, string, error) {
	if outcome == "accept" || taskOut == nex.TaskAccepted {
		if strings.TrimSpace(modelguide.EligibilityPolicySHA()) == "" {
			return "", "", errors.New("eligibility policy digest missing for review slot settlement")
		}
		if rec.ReviewSlotState.SafetyHold {
			return "", "", fmt.Errorf("cannot settle task %q as accept while safety hold is active", rec.Name)
		}
	}
	if artsStore == nil {
		artsStore = ls.artifacts
	}
	if artsStore == nil {
		return "", "", errors.New("artifact store unavailable for review slot settlement")
	}
	sess, subj, err := ls.getOrRehydrateSlotSession(rec.Name, rec.ReviewSlotState)
	if err != nil {
		return "", "", err
	}
	if rec.ReviewSlotState.SubjectDigest != "" {
		subjDig, dErr := subj.Digest()
		if dErr != nil || subjDig != rec.ReviewSlotState.SubjectDigest {
			return "", "", fmt.Errorf("review slot settlement subject digest mismatch for %q", rec.Name)
		}
	}
	if rec.Generation > 0 && subj.WorkGeneration != rec.Generation {
		return "", "", fmt.Errorf("review slot settlement generation mismatch for %q (%d != %d)", rec.Name, subj.WorkGeneration, rec.Generation)
	}
	rawSpec, rawTranscript, _, rawSoD, err := stores.Protocols.ExportSignedBytes(rec.ProtocolID)
	if err != nil {
		return "", "", err
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return "", "", err
	}
	var exec nex.ProtocolV3Transcript
	if len(rawTranscript) > 0 {
		exec, err = nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
		if err != nil {
			return "", "", err
		}
	}
	var stageRep *nex.StageReport
	for i := range exec.Stages {
		if exec.Stages[i].StageID == subj.StageID && exec.Stages[i].Report != nil {
			rep := *exec.Stages[i].Report
			stageRep = &rep
			break
		}
	}
	var sodProof *nex.CausalSoDProofBundle
	if len(rawSoD) > 0 {
		var dec nex.CausalSoDProofBundle
		if uErr := nex.DecodeStrictJSON(rawSoD, nex.MaxWireBundleBytes, &dec); uErr == nil {
			sodProof = &dec
		}
	}

	var workerPubPtr *nex.Public
	if wp, ok, wErr := ls.vault.PublicKey(rec.Assignee); wErr == nil && ok {
		workerPubPtr = &wp
	}
	if taskOut == "" {
		switch outcome {
		case "accept":
			taskOut = nex.TaskAccepted
		case "reject", "breach":
			taskOut = nex.TaskRejected
		default:
			taskOut = nex.TaskIncomplete
		}
	}
	workOut := rec.ReportOutcome
	if workOut == "" {
		if taskOut == nex.TaskRejected {
			workOut = nex.WorkRejected
		} else {
			workOut = nex.WorkCompleted
		}
	}
	var manifestOutputs []nex.NamedArtifact
	var taskArts []nex.TaskArtifact
	for _, k := range slices.Sorted(maps.Keys(rec.Artifacts)) {
		ref := rec.Artifacts[k]
		if ref.Digest == "" {
			continue
		}
		manifestOutputs = append(manifestOutputs, nex.NamedArtifact{Name: k, Ref: ref})
		taskArts = append(taskArts, nex.TaskArtifact{Slot: k, Digest: ref.Digest})
	}
	outManifest := &nex.EvidenceManifest{
		Inputs:     slices.Clone(subj.ReviewInputManifest.Inputs),
		Outputs:    manifestOutputs,
		MethodHash: subj.ReviewInputManifest.MethodHash,
		Claims:     slices.Clone(subj.ReviewInputManifest.Claims),
	}
	if finH == 0 {
		finH = max(rec.AttemptHeight, 1)
	}
	settlement, err := ls.vault.BuildReviewSlotSettlement(RoleCoordinator, sess, nex.ReviewSlotSettlementParams{
		Spec:              &spec,
		WorkerPublic:      workerPubPtr,
		Report:            stageRep,
		SoDProof:          sodProof,
		OutputManifest:    outManifest,
		Outcome:           taskOut,
		WorkOutcome:       workOut,
		ResolutionOutcome: outcome,
		Disposition:       disposition,
		Artifacts:         taskArts,
		ReasonHash:        nex.Hash(nonEmpty(reason, "review slot settlement")),
		FinalizedAtHeight: finH,
	})
	if err != nil {
		return "", "", fmt.Errorf("build P2A ReviewSlotSettlement(%q): %w", rec.Name, err)
	}
	rawSett, err := nex.EncodeReviewSlotSettlementCanonical(settlement)
	if err != nil {
		return "", "", err
	}
	settDig, err := settlement.Digest()
	if err != nil {
		return "", "", err
	}
	artRef, err := artsStore.Put(rawSett, "application/json")
	if err != nil {
		return "", "", fmt.Errorf("store P2A ReviewSlotSettlement(%q): %w", rec.Name, err)
	}
	return settDig, artRef.Digest, nil
}

// ExportReviewSlotSettlement returns the signed canonical Nexum P2A ReviewSlotSettlement
// and its exact canonical JSON bytes for cold offline verification.
func (m *Manager) ExportReviewSlotSettlement(swarmID, taskName string) (nex.ReviewSlotSettlement, []byte, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nex.ReviewSlotSettlement{}, nil, err
	}
	ls.mu.RLock()
	rec := ls.aggregate.Task(sanitizeName(taskName))
	var artDig string
	if rec != nil && rec.ReviewSlotState != nil {
		artDig = rec.ReviewSlotState.SettlementArtifactDig
	}
	arts := ls.artifacts
	ls.mu.RUnlock()
	if artDig == "" {
		return nex.ReviewSlotSettlement{}, nil, fmt.Errorf("task %q has no persisted P2A ReviewSlotSettlement", taskName)
	}
	raw, err := arts.GetByDigest(artDig)
	if err != nil {
		return nex.ReviewSlotSettlement{}, nil, err
	}
	sett, err := nex.DecodeReviewSlotSettlementStrict(raw)
	if err != nil {
		return nex.ReviewSlotSettlement{}, nil, err
	}
	return sett, raw, nil
}

// ReviewSlotVerdictCanonicalBytes returns the exact canonical JSON bytes of the
// counted ReviewSlotVerdict for (swarmID, taskName, slotID).
func (m *Manager) ReviewSlotVerdictCanonicalBytes(swarmID, taskName, slotID string) ([]byte, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	rec := ls.aggregate.Task(sanitizeName(taskName))
	if rec == nil || rec.ReviewSlotState == nil {
		return nil, fmt.Errorf("task %q has no P2A review slot state", taskName)
	}
	for _, v := range rec.ReviewSlotState.CountedVerdicts {
		if v.SlotID == slotID {
			return slices.Clone(v.CanonicalJSON), nil
		}
	}
	return nil, fmt.Errorf("slot %q has no counted verdict on task %q", slotID, taskName)
}

// ReviewSlotTaskSnapshot returns a detached clone of a task's P2A ReviewSlotTaskState.
func (m *Manager) ReviewSlotTaskSnapshot(swarmID, taskName string) (*ReviewSlotTaskState, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	rec := ls.aggregate.Task(sanitizeName(taskName))
	if rec == nil || rec.ReviewSlotState == nil {
		return nil, fmt.Errorf("task %q has no P2A review slot state", taskName)
	}
	return model.CloneReviewSlotTaskState(rec.ReviewSlotState), nil
}
