package swarm

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	reviewPortSourceID    = "nectere-local"
	reviewPortMaxRingSize = 4096
	reviewPortBatchCap    = 128
)

type confirmedSlotLoss struct {
	ReasonCode nex.AssignmentTransitionReason  `json:"reason_code"`
	ReasonRef  string                          `json:"reason_ref"`
	State      evnectere.ReviewAssignmentState `json:"state"`
	RecordedAt time.Time                       `json:"recorded_at"`
}

type durableRepairReceipt struct {
	EffectKey       string                            `json:"effect_key"`
	SwarmID         string                            `json:"swarm_id"`
	TaskName        string                            `json:"task_name"`
	SlotID          string                            `json:"slot_id"`
	CanonicalDigest string                            `json:"canonical_digest"`
	Result          evnectere.RepairPendingSlotResult `json:"result"`
	WakePending     bool                              `json:"wake_pending"`
	WakeMember      string                            `json:"wake_member,omitempty"`
	WakeConvID      string                            `json:"wake_conv_id,omitempty"`
	WakeModelEnum   string                            `json:"wake_model_enum,omitempty"`
	WakeSeq         uint64                            `json:"wake_seq,omitempty"`
	WakeReason      string                            `json:"wake_reason,omitempty"`
	WakePrompt      string                            `json:"wake_prompt,omitempty"`
	PolicySHA       string                            `json:"policy_sha256,omitempty"`
	WakeModelSHA    string                            `json:"wake_model_sha256,omitempty"`
	RecordedAt      time.Time                         `json:"recorded_at"`
}

type reviewPortStore struct {
	mgr               *Manager
	dir               string
	eventsPath        string
	repairsPath       string
	confirmedLossPath string

	mu                  sync.Mutex
	wakeMu              sync.Mutex
	seq                 uint64
	minRetainedSeq      uint64
	events              []evnectere.ReviewEvent
	repairs             map[string]*durableRepairReceipt
	confirmedLoss       map[string]confirmedSlotLoss
	crashBeforeWakeHook func(effectKey string) error
}

func newReviewPortStore(mgr *Manager, dataDir string) *reviewPortStore {
	dir := ""
	if strings.TrimSpace(dataDir) != "" {
		dir = filepath.Join(dataDir, "review_port")
	}
	s := &reviewPortStore{
		mgr:           mgr,
		dir:           dir,
		repairs:       make(map[string]*durableRepairReceipt),
		confirmedLoss: make(map[string]confirmedSlotLoss),
	}
	if dir != "" {
		s.eventsPath = filepath.Join(dir, "events.jsonl")
		s.repairsPath = filepath.Join(dir, "repairs.json")
		s.confirmedLossPath = filepath.Join(dir, "confirmed_loss.json")
		_ = os.MkdirAll(dir, 0o700)
		s.loadFromDisk()
	}
	return s
}

func (s *reviewPortStore) loadFromDisk() {
	if s.eventsPath != "" {
		if f, err := os.Open(s.eventsPath); err == nil {
			defer f.Close()
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
			for sc.Scan() {
				line := strings.TrimSpace(sc.Text())
				if line == "" {
					continue
				}
				var ev evnectere.ReviewEvent
				if err := json.Unmarshal([]byte(line), &ev); err != nil {
					continue
				}
				if ev.Seq > s.seq {
					s.seq = ev.Seq
				}
				s.events = append(s.events, ev)
			}
			if len(s.events) > reviewPortMaxRingSize {
				s.events = s.events[len(s.events)-reviewPortMaxRingSize:]
			}
			if len(s.events) > 0 {
				s.minRetainedSeq = s.events[0].Seq
			}
		}
	}
	if s.repairsPath != "" {
		if raw, err := os.ReadFile(s.repairsPath); err == nil && len(raw) > 0 {
			var loaded map[string]*durableRepairReceipt
			if err := json.Unmarshal(raw, &loaded); err == nil && loaded != nil {
				s.repairs = loaded
			}
		}
	}
	if s.confirmedLossPath != "" {
		if raw, err := os.ReadFile(s.confirmedLossPath); err == nil && len(raw) > 0 {
			var loaded map[string]confirmedSlotLoss
			if err := json.Unmarshal(raw, &loaded); err == nil && loaded != nil {
				s.confirmedLoss = loaded
			}
		}
	}
}

func atomicWriteFileDurable(dir, dst string, raw []byte) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d", dst, stateTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (s *reviewPortStore) persistRepairsLocked() error {
	if s.repairsPath == "" {
		return nil
	}
	raw, err := json.MarshalIndent(s.repairs, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFileDurable(s.dir, s.repairsPath, raw)
}

func (s *reviewPortStore) persistConfirmedLossLocked() error {
	if s.confirmedLossPath == "" {
		return nil
	}
	raw, err := json.MarshalIndent(s.confirmedLoss, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFileDurable(s.dir, s.confirmedLossPath, raw)
}

func (s *reviewPortStore) appendEventErr(ev evnectere.ReviewEvent) (uint64, error) {
	if s == nil {
		return 0, nil
	}
	s.mu.Lock()
	nextSeq := s.seq + 1
	ev.SourceID = reviewPortSourceID
	ev.Seq = nextSeq
	ev.Cursor = evnectere.FormatReviewCursorSeq(nextSeq)
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	if s.eventsPath != "" {
		raw, err := json.Marshal(ev)
		if err != nil {
			s.mu.Unlock()
			return 0, fmt.Errorf("marshal review port event: %w", err)
		}
		if err := os.MkdirAll(s.dir, 0o700); err != nil {
			s.mu.Unlock()
			return 0, fmt.Errorf("create review port dir: %w", err)
		}
		f, err := os.OpenFile(s.eventsPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			s.mu.Unlock()
			return 0, fmt.Errorf("open review port events log: %w", err)
		}
		if _, err := f.Write(append(raw, '\n')); err != nil {
			_ = f.Close()
			s.mu.Unlock()
			return 0, fmt.Errorf("write review port event: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			s.mu.Unlock()
			return 0, fmt.Errorf("sync review port event: %w", err)
		}
		if err := f.Close(); err != nil {
			s.mu.Unlock()
			return 0, fmt.Errorf("close review port events log: %w", err)
		}
	}
	s.seq = nextSeq
	s.events = append(s.events, ev)
	if len(s.events) > reviewPortMaxRingSize {
		s.events = s.events[len(s.events)-reviewPortMaxRingSize:]
		s.minRetainedSeq = s.events[0].Seq
	} else if s.minRetainedSeq == 0 {
		s.minRetainedSeq = ev.Seq
	}
	seq := s.seq
	swarmID := ev.Scope.SwarmID
	s.mu.Unlock()

	if s.mgr != nil && swarmID != "" {
		if fn := s.mgr.onReviewPortEvent.Load(); fn != nil && *fn != nil {
			(*fn)(swarmID)
		}
	}
	return seq, nil
}

func (s *reviewPortStore) appendEvent(ev evnectere.ReviewEvent) uint64 {
	seq, err := s.appendEventErr(ev)
	if err != nil {
		log.Printf("[review_port] persist event kind=%s swarm=%s task=%s failed: %v", ev.Kind, ev.Scope.SwarmID, ev.Subject.TaskName, err)
		return 0
	}
	return seq
}

func (s *reviewPortStore) hasEvent(swarmID, taskName, subjectDigest string, kind evnectere.ReviewEventKind) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ev := range s.events {
		if ev.Kind != kind || ev.Scope.SwarmID != swarmID || ev.Subject.TaskName != taskName {
			continue
		}
		if subjectDigest != "" && ev.Subject.SubjectDigest != "" && ev.Subject.SubjectDigest != subjectDigest {
			continue
		}
		return true
	}
	return false
}

func (s *reviewPortStore) currentHighWater() (uint64, evnectere.ReviewCursor) {
	if s == nil {
		return 0, evnectere.FormatReviewCursorSeq(0)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq, evnectere.FormatReviewCursorSeq(s.seq)
}

func lossKey(swarmID, taskName, slotID string, epoch uint64) string {
	return fmt.Sprintf("%s|%s|%s|%d", swarmID, taskName, slotID, epoch)
}

func (s *reviewPortStore) recordLoss(swarmID, taskName, slotID string, epoch uint64, loss confirmedSlotLoss) error {
	if s == nil {
		return nil
	}
	k := lossKey(swarmID, taskName, slotID, epoch)
	s.mu.Lock()
	prev, hadPrev := s.confirmedLoss[k]
	s.confirmedLoss[k] = loss
	err := s.persistConfirmedLossLocked()
	if err != nil {
		if hadPrev {
			s.confirmedLoss[k] = prev
		} else {
			delete(s.confirmedLoss, k)
		}
	}
	s.mu.Unlock()
	return err
}

func (s *reviewPortStore) lookupLoss(swarmID, taskName, slotID string, epoch uint64) (confirmedSlotLoss, bool) {
	if s == nil {
		return confirmedSlotLoss{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.confirmedLoss[lossKey(swarmID, taskName, slotID, epoch)]
	return l, ok
}

func sanitizePortTokenStr(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxLen))
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
		if b.Len() >= maxLen {
			break
		}
	}
	out := strings.ReplaceAll(strings.TrimSpace(b.String()), "..", "_")
	for _, banned := range []string{"bearer ", "prompt:", "sealed_ballot", "private_rationale", "secret="} {
		lo := strings.ToLower(out)
		if idx := strings.Index(lo, banned); idx >= 0 {
			out = out[:idx] + "[redacted]"
		}
	}
	if len(out) > maxLen {
		out = out[:maxLen]
	}
	return out
}

func sanitizePortReasonRef(s string) string {
	out := sanitizePortTokenStr(s, 240)
	if out == "" {
		return "unspecified"
	}
	return out
}

// ReviewPort returns Nectere's typed Watch & Repair Port backed by this Manager.
func (m *Manager) ReviewPort() evnectere.ReviewPort {
	if m == nil {
		return nil
	}
	if m.reviewPort == nil {
		m.reviewPort = newReviewPortStore(m, m.dataDir)
	}
	return &nectereReviewPort{mgr: m, store: m.reviewPort}
}

// SetOnReviewPortEvent registers a lightweight non-blocking callback triggered
// whenever a committed review observation is appended to the Watch & Repair Port.
func (m *Manager) SetOnReviewPortEvent(fn func(swarmID string)) {
	if m == nil {
		return
	}
	if fn == nil {
		m.onReviewPortEvent.Store(nil)
		return
	}
	m.onReviewPortEvent.Store(&fn)
}

// SetReviewPortCrashBeforeWakeHookForTest registers a deterministic test hook invoked
// after RepairPendingSlot commits durable state and repair receipt (WakePending=true)
// and immediately before delivering the wake to the replacement reviewer.
func (m *Manager) SetReviewPortCrashBeforeWakeHookForTest(fn func(effectKey string) error) {
	if m == nil || m.reviewPort == nil {
		return
	}
	m.reviewPort.mu.Lock()
	m.reviewPort.crashBeforeWakeHook = fn
	m.reviewPort.mu.Unlock()
}

// deliverPendingWakeOnce serializes pending wake delivery per effectKey so
// concurrent LookupRepair, RepairPendingSlot retries, and startup reconciliation
// deliver the replacement reviewer wake strictly once.
func (s *reviewPortStore) deliverPendingWakeOnce(effectKey string) (bool, error) {
	if s == nil || s.mgr == nil || effectKey == "" {
		return false, nil
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()

	s.mu.Lock()
	cur := s.repairs[effectKey]
	if cur == nil || !cur.WakePending || cur.Result.Outcome != evnectere.RepairApplied {
		s.mu.Unlock()
		return false, nil
	}
	cp := *cur
	hook := s.crashBeforeWakeHook
	s.mu.Unlock()

	if hook != nil {
		if err := hook(cp.EffectKey); err != nil {
			return false, err
		}
	}
	if ok, blocked := s.mgr.deliverReviewSlotRepairWake(&cp); blocked || !ok {
		if blocked {
			log.Printf("[swarm] blocked pending review slot repair wake %s for @%s on %s/%s due to eligibility/policy check", cp.EffectKey, cp.WakeMember, cp.SwarmID, cp.TaskName)
			return false, nil
		}
		return false, nil
	}

	s.mu.Lock()
	delivered := false
	var persistErr error
	if cur := s.repairs[effectKey]; cur != nil && cur.WakePending {
		cur.WakePending = false
		if err := s.persistRepairsLocked(); err != nil {
			cur.WakePending = true
			persistErr = err
		} else {
			delivered = true
		}
	}
	s.mu.Unlock()
	return delivered, persistErr
}

// ReconcilePendingReviewSlotWakes delivers any persisted repair wakes marked
// WakePending=true after a crash-before-wake and marks them delivered durably.
func (m *Manager) ReconcilePendingReviewSlotWakes() int {
	if m == nil || m.reviewPort == nil {
		return 0
	}
	s := m.reviewPort
	s.mu.Lock()
	var keys []string
	for k, rc := range s.repairs {
		if rc != nil && rc.WakePending && rc.Result.Outcome == evnectere.RepairApplied {
			keys = append(keys, k)
		}
	}
	s.mu.Unlock()

	delivered := 0
	for _, k := range keys {
		if ok, err := s.deliverPendingWakeOnce(k); err == nil && ok {
			delivered++
		}
	}
	return delivered
}

func (m *Manager) deliverReviewSlotRepairWake(rc *durableRepairReceipt) (delivered, blocked bool) {
	if m == nil || rc == nil || rc.WakeMember == "" {
		return false, false
	}
	ls, err := m.getLive(rc.SwarmID)
	if err != nil || ls == nil {
		return false, true
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return false, true
	}
	mem := ls.aggregate.Member(rc.WakeMember)
	rec := ls.aggregate.Task(rc.TaskName)
	if mem == nil || mem.State == MemberStateKilled || rec == nil || isTerminalTaskStatus(rec.Status) {
		ls.mu.RUnlock()
		return false, true
	}
	if rc.WakeConvID != "" && mem.ConversationID != "" && mem.ConversationID != rc.WakeConvID {
		ls.mu.RUnlock()
		return false, true
	}
	curSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curSHA == "" || (strings.TrimSpace(rc.PolicySHA) != "" && strings.TrimSpace(rc.PolicySHA) != curSHA) {
		ls.mu.RUnlock()
		return false, true
	}
	if strings.TrimSpace(rc.WakeModelSHA) != "" && strings.TrimSpace(rc.WakeModelSHA) != claimModelSHA256(mem) {
		ls.mu.RUnlock()
		return false, true
	}
	staleEnum := strings.TrimSpace(rc.WakeModelEnum)
	liveEnum := strings.TrimSpace(mem.ModelEnum)
	if staleEnum != "" && liveEnum != "" && !strings.EqualFold(staleEnum, liveEnum) {
		ls.mu.RUnlock()
		return false, true
	}
	dec := applyRecordedPolicyCheck(ls.reviewEligibilityLocked(mem, rec), rc.PolicySHA)
	if !dec.Allowed {
		ls.mu.RUnlock()
		return false, true
	}
	if staleEnum != "" && liveEnum == "" {
		staleMem := memberWithModelOverride(mem, staleEnum, "", "", "")
		if sDec := applyRecordedPolicyCheck(ls.reviewEligibilityLocked(staleMem, rec), rc.PolicySHA); !sDec.Allowed {
			ls.mu.RUnlock()
			return false, true
		}
	}
	if mem.Transport == TransportComlink {
		taskSnap := cloneTask(rec)
		memSnap := cloneMember(mem)
		primaryDig, _, _ := primaryTaskArtifact(rec)
		var artBytes []byte
		if primaryDig != "" && ls.artifacts != nil {
			if data, rErr := ls.artifacts.GetByDigest(primaryDig); rErr == nil {
				artBytes = data
			}
		}
		ls.mu.RUnlock()
		m.dispatchRemoteReviewsAsync(ls, rc.SwarmID, taskSnap, primaryDig, artBytes, []*MemberRecord{memSnap})
		return true, false
	}
	sendModel := nonEmpty(liveEnum, staleEnum)
	taskGen := rec.Generation
	convID := nonEmpty(mem.ConversationID, rc.WakeConvID)
	ls.mu.RUnlock()
	if m.waker == nil || convID == "" {
		return false, false
	}
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      rc.SwarmID,
		memberName:   rc.WakeMember,
		convID:       convID,
		modelEnum:    sendModel,
		seq:          rc.WakeSeq,
		reason:       rc.WakeReason,
		actionPrompt: rc.WakePrompt,
		urgent:       true,
		commitment:   true,
		review:       true,
		taskName:     rc.TaskName,
		generation:   taskGen,
	})
	return true, false
}

// MarkReviewerConfirmedLoss records objective terminal assignment loss, explicit
// release, or authorized revocation for memberName on (swarmID, taskName) and
// emits the committed ReviewEvent on the Watch & Repair Port.
func (m *Manager) MarkReviewerConfirmedLoss(swarmID, taskName, memberName, reasonRef string, code nex.AssignmentTransitionReason) error {
	if m == nil || m.reviewPort == nil {
		return errors.New("swarm manager review port unavailable")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	target := normalizeMemberName(memberName)
	tn := sanitizeName(taskName)
	now := m.nowForLineage().UTC()
	if code == "" {
		code = nex.TransitionReasonConfirmedTerminalLoss
	}
	ls.mu.RLock()
	rec := ls.aggregate.Task(tn)
	if rec == nil || rec.ReviewSlotState == nil {
		ls.mu.RUnlock()
		return fmt.Errorf("task %q has no active P2A review slot state", taskName)
	}
	sl, found := findActiveSlotForMember(rec.ReviewSlotState, target, "")
	if !found {
		ls.mu.RUnlock()
		return fmt.Errorf("member @%s does not hold an active review slot on task %q", target, taskName)
	}
	evKind := evnectere.EventAttemptLost
	assignState := evnectere.AssignmentLost
	switch code {
	case nex.TransitionReasonExplicitRelease:
		evKind = evnectere.EventAttemptReleased
		assignState = evnectere.AssignmentReleased
	case nex.TransitionReasonAuthorizedRevocation:
		evKind = evnectere.EventAttemptRevoked
		assignState = evnectere.AssignmentRevoked
	}
	cleanReason := sanitizePortReasonRef(nonEmpty(reasonRef, string(code)))
	if err := m.reviewPort.recordLoss(ls.swarmID, rec.Name, sl.SlotID, sl.CurrentEpoch, confirmedSlotLoss{
		ReasonCode: code,
		ReasonRef:  cleanReason,
		State:      assignState,
		RecordedAt: now,
	}); err != nil {
		ls.mu.RUnlock()
		return fmt.Errorf("persist confirmed loss for @%s on task %q: %w", target, taskName, err)
	}
	ev := m.buildSlotReviewEventLocked(ls, rec, sl, evKind, evnectere.SlotPending, cleanReason, string(code), nil, now)
	if ev.Assignment != nil {
		ev.Assignment.State = assignState
		ev.Assignment.ReasonRef = cleanReason
		switch assignState {
		case evnectere.AssignmentLost:
			ev.Assignment.LossConfirmed = true
		case evnectere.AssignmentReleased:
			ev.Assignment.ReleaseConfirmed = true
		case evnectere.AssignmentRevoked:
			ev.Assignment.RevocationConfirmed = true
		}
	}
	ls.mu.RUnlock()
	if _, err := m.reviewPort.appendEventErr(ev); err != nil {
		return fmt.Errorf("persist confirmed loss event for @%s on task %q: %w", target, taskName, err)
	}
	return nil
}

func (m *Manager) buildPortSubjectLocked(ls *liveSwarm, rec *TaskRecord) evnectere.ReviewSubject {
	st := rec.ReviewSlotState
	stageID := rec.Name
	artDig := rec.ReportHash
	subjectDig := ""
	if st != nil {
		subjectDig = st.SubjectDigest
		if st.StageID != "" {
			stageID = st.StageID
		}
		if st.SelectedReportDigest != "" {
			artDig = st.SelectedReportDigest
		}
	}
	workerFam := memberFamilyForMember(ls.aggregate.Member(rec.Assignee))
	settled := isTerminalTaskStatus(rec.Status)
	termOut := ""
	if settled {
		termOut = nonEmpty(rec.ResolutionOutcome, rec.Status)
	}
	depRefs := make([]string, 0, len(rec.PinnedDeps))
	for _, dep := range rec.PinnedDeps {
		if dep.Digest != "" {
			depRefs = append(depRefs, sanitizePortTokenStr(dep.Input+":"+dep.Digest, 240))
		}
	}
	return evnectere.ReviewSubject{
		SwarmID:           ls.swarmID,
		TaskName:          rec.Name,
		GoalID:            ls.aggregate.NexumGoalID(),
		ProtocolID:        rec.ProtocolID,
		StageID:           stageID,
		SubjectDigest:     subjectDig,
		ArtifactDigest:    artDig,
		TargetDigest:      rec.ReportHash,
		Generation:        rec.Generation,
		Revision:          1,
		DependencyRefs:    depRefs,
		WorkerModelFamily: workerFam,
		RequiresWitness:   len(rec.RequiredWitnesses) > 0,
		RequiresQuorum:    false, // Per-slot projection: each slot independently requires 1 valid verdict.
		QuorumRequiredM:   1,
		QuorumTotalN:      1,
		Settled:           settled,
		StageTerminal:     settled,
		TerminalOutcome:   termOut,
	}
}

func (m *Manager) buildPortSlotRefLocked(ls *liveSwarm, sl model.ReviewSlotAssignmentRef) evnectere.ReviewSlotRef {
	pinnedReviewer := ""
	if sl.PinnedPrincipalID != "" {
		pinnedReviewer = sl.CurrentMember
	}
	return evnectere.ReviewSlotRef{
		SlotID:                   sl.SlotID,
		Role:                     RoleVerifier,
		RequiredFamily:           sl.RequiredModelFamily,
		PinnedReviewer:           pinnedReviewer,
		GuidedPin:                sl.GuidedPin || sl.PinnedPrincipalID != "",
		PolicyAllowsSubstitution: !sl.GuidedPin && sl.PinnedPrincipalID == "",
	}
}

func (m *Manager) buildPortCandidatesLocked(ls *liveSwarm, rec *TaskRecord, sl model.ReviewSlotAssignmentRef) []evnectere.ReviewerIdentity {
	if rec == nil || rec.ReviewSlotState == nil || len(rec.ReviewSlotState.SubjectCanonicalJSON) == 0 {
		return nil
	}
	subj, err := nex.DecodeReviewSubjectStrict(rec.ReviewSlotState.SubjectCanonicalJSON)
	if err != nil {
		return nil
	}
	if sl.GuidedPin || sl.PinnedPrincipalID != "" {
		return nil
	}
	reqFam := strings.TrimSpace(sl.RequiredModelFamily)
	for _, sp := range subj.Slots {
		if sp.SlotID == sl.SlotID {
			if sp.PinnedPrincipalID != "" {
				return nil
			}
			if sp.RequiredModelFamily != "" {
				reqFam = strings.TrimSpace(sp.RequiredModelFamily)
			}
			break
		}
	}

	epFamilyByPubID := make(map[string]string, len(subj.EligiblePrincipals))
	for _, ep := range subj.EligiblePrincipals {
		epFamilyByPubID[ep.Principal.ID()] = strings.TrimSpace(ep.ModelFamily)
	}

	assigneeMem := ls.aggregate.Member(rec.Assignee)
	workerConcreteFam := concreteModelFamily(assigneeMem)
	if workerConcreteFam == "" {
		workerConcreteFam = concreteModelFamilyFromStr(subj.WorkerModelFamily)
	}
	strictSwarmCF := ls.aggregate.RequireStrictCrossFamily()

	assignedPubs := make(map[string]bool, len(rec.ReviewSlotState.Slots))
	assignedNames := make(map[string]bool, len(rec.RequiredWitnesses))
	siblingFams := make(map[string]bool, len(rec.ReviewSlotState.Slots))
	for _, s := range rec.ReviewSlotState.Slots {
		assignedPubs[s.CurrentPrincipalID] = true
		assignedNames[s.CurrentMember] = true
		if s.SlotID != sl.SlotID {
			sf := concreteModelFamily(ls.aggregate.Member(s.CurrentMember))
			if sf == "" {
				sf = concreteModelFamilyFromStr(epFamilyByPubID[s.CurrentPrincipalID])
			}
			if sf != "" {
				siblingFams[sf] = true
			}
		}
	}
	for _, wn := range rec.RequiredWitnesses {
		assignedNames[wn] = true
	}

	// Exclude all principals that already submitted a counted verdict or were
	// previously replaced/disqualified in TransitionHistoryJSON so replacement
	// selection never hits ErrReviewSlotDuplicatePrincipal.
	disqualifiedPubs := make(map[string]bool)
	for _, cv := range rec.ReviewSlotState.CountedVerdicts {
		if cv.PrincipalID != "" {
			disqualifiedPubs[cv.PrincipalID] = true
		}
		if cv.SlotID != sl.SlotID {
			if cf := concreteModelFamilyFromStr(epFamilyByPubID[cv.PrincipalID]); cf != "" {
				siblingFams[cf] = true
			}
		}
	}
	for _, rawTr := range rec.ReviewSlotState.TransitionHistoryJSON {
		tr, tErr := nex.DecodeAssignmentTransitionStrict(rawTr)
		if tErr != nil {
			continue
		}
		if tr.NextEpoch > 1 && tr.PriorPrincipalID != "" {
			disqualifiedPubs[tr.PriorPrincipalID] = true
		}
	}

	oldFam := concreteModelFamily(ls.aggregate.Member(sl.CurrentMember))
	if oldFam == "" {
		oldFam = concreteModelFamilyFromStr(epFamilyByPubID[sl.CurrentPrincipalID])
	}

	var cands []evnectere.ReviewerIdentity
	for _, ep := range subj.EligiblePrincipals {
		pid := ep.Principal.ID()
		if pid == "" || pid == subj.WorkerID || assignedPubs[pid] || disqualifiedPubs[pid] {
			continue
		}
		mName := rec.ReviewSlotState.MemberByPrincipalID[pid]
		if mName == "" || assignedNames[mName] || mName == rec.Assignee {
			continue
		}
		mem := ls.aggregate.Member(mName)
		if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleVerifier {
			continue
		}
		if !ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
			continue
		}
		if !ls.reviewEligibilityLocked(mem, rec).Allowed {
			continue
		}
		epFam := strings.TrimSpace(ep.ModelFamily)
		memFam := memberFamilyForMember(mem)
		candConcreteFam := concreteModelFamily(mem)
		if candConcreteFam == "" {
			candConcreteFam = concreteModelFamilyFromStr(epFam)
		}
		// Fail closed if slot RequiredModelFamily is set and ep.ModelFamily is empty or mismatched.
		if reqFam != "" {
			if epFam == "" || normalizeNexModelFamily(epFam) != reqFam {
				continue
			}
			if memFam != reqFam {
				continue
			}
		}
		// Nexum VerifyReviewSlotVerdict pins verdict.ModelFamily == ep.ModelFamily when ep.ModelFamily != "".
		if epFam != "" && memFam != epFam {
			continue
		}
		if strictSwarmCF {
			if mem.FallbackFrom3P {
				continue
			}
			if epFam == "" || candConcreteFam == "" {
				continue
			}
			if oldFam != "" && !siblingFams[oldFam] && candConcreteFam != oldFam {
				continue
			}
			if len(rec.ReviewSlotState.Slots) == 1 && workerConcreteFam != "" && candConcreteFam == workerConcreteFam {
				continue
			}
		}
		if subj.Quorum.RequireStrictCrossFamily {
			if epFam == "" || candConcreteFam == "" {
				continue
			}
			if workerConcreteFam != "" && candConcreteFam == workerConcreteFam {
				continue
			}
		}
		if subj.Quorum.RequiredFamilies >= 2 {
			if epFam == "" || candConcreteFam == "" {
				continue
			}
			totalDistinct := len(siblingFams)
			if !siblingFams[candConcreteFam] {
				totalDistinct++
			}
			if totalDistinct < subj.Quorum.RequiredFamilies {
				continue
			}
		}
		cands = append(cands, evnectere.ReviewerIdentity{
			MemberName:  mem.Name,
			AgentID:     pid,
			ModelFamily: memFam,
			Eligible:    true,
			Active:      true,
		})
	}
	slices.SortFunc(cands, func(a, b evnectere.ReviewerIdentity) int {
		return strings.Compare(a.MemberName, b.MemberName)
	})
	return cands
}

func (m *Manager) buildPortAssignmentLocked(ls *liveSwarm, rec *TaskRecord, sl model.ReviewSlotAssignmentRef, now time.Time) *evnectere.ReviewAssignment {
	mem := ls.aggregate.Member(sl.CurrentMember)
	active := mem != nil && mem.State != MemberStateKilled
	assignedAt := rec.UpdatedAt
	if rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
		assignedAt = *rec.ReportedAt
	}
	if assignedAt.IsZero() {
		assignedAt = now
	}
	a := &evnectere.ReviewAssignment{
		AssignmentID: sl.CurrentAssignmentDig,
		Epoch:        sl.CurrentEpoch,
		Reviewer: evnectere.ReviewerIdentity{
			MemberName:  sl.CurrentMember,
			AgentID:     sl.CurrentPrincipalID,
			ModelFamily: memberFamilyForMember(mem),
			Eligible:    true,
			Active:      active,
		},
		State:       evnectere.AssignmentAssigned,
		AssignedAt:  assignedAt,
		ExecutionID: rec.ReportHash,
	}
	hasVerdict := slices.ContainsFunc(rec.ReviewSlotState.CountedVerdicts, func(v model.ReviewSlotVerdictRef) bool {
		return v.SlotID == sl.SlotID
	})
	if hasVerdict {
		a.State = evnectere.AssignmentCompleted
		if !active {
			a.ProcessExitedAfterVerdict = true
		}
		return a
	}
	if loss, ok := m.reviewPort.lookupLoss(ls.swarmID, rec.Name, sl.SlotID, sl.CurrentEpoch); ok {
		a.State = loss.State
		a.ReasonRef = loss.ReasonRef
		switch loss.State {
		case evnectere.AssignmentLost:
			a.LossConfirmed = true
		case evnectere.AssignmentReleased:
			a.ReleaseConfirmed = true
		case evnectere.AssignmentRevoked:
			a.RevocationConfirmed = true
		}
		return a
	}
	if !active {
		a.State = evnectere.AssignmentLost
		a.LossConfirmed = true
		a.ReasonRef = "member_killed_terminal_loss"
	}
	return a
}

func (m *Manager) buildSlotReviewEventLocked(
	ls *liveSwarm,
	rec *TaskRecord,
	sl model.ReviewSlotAssignmentRef,
	kind evnectere.ReviewEventKind,
	slotStatus evnectere.ReviewSlotStatus,
	reasonRef string,
	reasonCode string,
	verdict *evnectere.ReviewVerdict,
	now time.Time,
) evnectere.ReviewEvent {
	subj := m.buildPortSubjectLocked(ls, rec)
	return evnectere.ReviewEvent{
		OccurredAt:            now,
		Kind:                  kind,
		Scope:                 evnectere.ReviewScope{SwarmID: ls.swarmID, TaskName: rec.Name, GoalID: subj.GoalID, ProtocolID: subj.ProtocolID, StageID: subj.StageID},
		Subject:               subj,
		Slot:                  m.buildPortSlotRefLocked(ls, sl),
		Epoch:                 sl.CurrentEpoch,
		SlotStatus:            slotStatus,
		Assignment:            m.buildPortAssignmentLocked(ls, rec, sl, now),
		Verdict:               verdict,
		CandidateReplacements: m.buildPortCandidatesLocked(ls, rec, sl),
		ReasonRef:             sanitizePortReasonRef(reasonRef),
		ReasonCode:            sanitizePortTokenStr(reasonCode, 128),
	}
}

func (m *Manager) recordReviewPortReportLocked(ls *liveSwarm, rec *TaskRecord, now time.Time) {
	if m == nil || m.reviewPort == nil || ls == nil || rec == nil || rec.ReviewSlotState == nil {
		return
	}
	for _, sl := range rec.ReviewSlotState.Slots {
		ev := m.buildSlotReviewEventLocked(ls, rec, sl, evnectere.EventSlotOpened, evnectere.SlotPending, "report_recorded", "", nil, now)
		m.reviewPort.appendEvent(ev)
	}
}

func (m *Manager) recordReviewPortSubjectRegisteredLocked(ls *liveSwarm, rec *TaskRecord, now time.Time) {
	m.recordReviewPortReportLocked(ls, rec, now)
}

func (m *Manager) recordReviewPortVerdictLocked(ls *liveSwarm, rec *TaskRecord, rev ReviewRecord, now time.Time) {
	if m == nil || m.reviewPort == nil || ls == nil || rec == nil || rec.ReviewSlotState == nil {
		return
	}
	sl, found := findActiveSlotForMember(rec.ReviewSlotState, rev.Witness, rev.WitnessID)
	if !found && rev.SlotID != "" {
		for _, cand := range rec.ReviewSlotState.Slots {
			if cand.SlotID == rev.SlotID {
				sl = cand
				found = true
				break
			}
		}
	}
	if !found {
		return
	}
	decision := evnectere.VerdictApprove
	kind := evnectere.EventVerdictRecorded
	status := evnectere.SlotFilled
	if rev.Dissent {
		decision = evnectere.VerdictDissent
		kind = evnectere.EventDissentRecorded
		status = evnectere.SlotDissentHeld
	}
	v := &evnectere.ReviewVerdict{
		VerdictID:      nonEmpty(rev.SlotVerdictDigest, rev.ReceiptHash),
		Decision:       decision,
		Severity:       rev.ReviewSeverity,
		Approve:        !rev.Dissent,
		SlotID:         sl.SlotID,
		Epoch:          max(rev.AssignmentEpoch, sl.CurrentEpoch),
		AssignmentID:   sl.CurrentAssignmentDig,
		Reviewer:       evnectere.ReviewerIdentity{MemberName: rev.Witness, AgentID: rev.WitnessID, ModelFamily: rev.ModelFamily, Eligible: true, Active: true},
		ArtifactDigest: rec.ReviewSlotState.SelectedReportDigest,
		ExecutionID:    rec.ReportHash,
		IssuedAt:       now,
		ReasonRef:      "witness_review",
		ReasonSummary:  sanitizePortTokenStr(rev.Assessment, 200),
	}
	ev := m.buildSlotReviewEventLocked(ls, rec, sl, kind, status, "witness_review", string(decision), v, now)
	m.reviewPort.appendEvent(ev)
}

func (m *Manager) recordReviewPortLateDissentLocked(ls *liveSwarm, rec *TaskRecord, histTr nex.AssignmentTransition, caller, callerPubID, lateDig, cleanAssess string, now time.Time) {
	if m == nil || m.reviewPort == nil || ls == nil || rec == nil || rec.ReviewSlotState == nil {
		return
	}
	var sl model.ReviewSlotAssignmentRef
	found := false
	for _, s := range rec.ReviewSlotState.Slots {
		if s.SlotID == histTr.SlotID {
			sl = s
			found = true
			break
		}
	}
	if !found {
		return
	}
	v := &evnectere.ReviewVerdict{
		VerdictID:      lateDig,
		Decision:       evnectere.VerdictDissent,
		Severity:       nex.SeverityBlocking,
		Approve:        false,
		SlotID:         sl.SlotID,
		Epoch:          sl.CurrentEpoch, // Escalated to active slot epoch so Eventum enforces visible safety hold without silently discarding.
		AssignmentID:   "",
		Reviewer:       evnectere.ReviewerIdentity{MemberName: caller, AgentID: callerPubID, ModelFamily: memberFamilyForMember(ls.aggregate.Member(caller)), Eligible: true, Active: true},
		ArtifactDigest: rec.ReviewSlotState.SelectedReportDigest,
		ExecutionID:    rec.ReportHash,
		IssuedAt:       now,
		ReasonRef:      fmt.Sprintf("late_fenced_dissent:slot_%s:epoch_%d", histTr.SlotID, histTr.NextEpoch),
		ReasonSummary:  sanitizePortTokenStr(cleanAssess, 200),
		ReasonCode:     "late_dissent_safety_hold",
	}
	ev := m.buildSlotReviewEventLocked(ls, rec, sl, evnectere.EventDissentRecorded, evnectere.SlotDissentHeld, v.ReasonRef, "late_dissent_safety_hold", v, now)
	m.reviewPort.appendEvent(ev)
}

func (m *Manager) recordReviewPortSettledLocked(ls *liveSwarm, rec *TaskRecord, outcome string, now time.Time) {
	if m == nil || m.reviewPort == nil || ls == nil || rec == nil || rec.ReviewSlotState == nil {
		return
	}
	for _, sl := range rec.ReviewSlotState.Slots {
		ev := m.buildSlotReviewEventLocked(ls, rec, sl, evnectere.EventStageSettled, evnectere.SlotSettled, "stage_settled", outcome, nil, now)
		ev.Subject.Settled = true
		ev.Subject.StageTerminal = true
		ev.Subject.TerminalOutcome = sanitizePortTokenStr(outcome, 64)
		m.reviewPort.appendEvent(ev)
	}
}

func (m *Manager) recordReviewPortMemberKilledLocked(ls *liveSwarm, memberName, action string, now time.Time) {
	if m == nil || m.reviewPort == nil || ls == nil || memberName == "" {
		return
	}
	cleanReason := sanitizePortReasonRef(nonEmpty(action, "member_killed_terminal_loss"))
	for _, rec := range ls.aggregate.Tasks() {
		if rec == nil || rec.ReviewSlotState == nil || isTerminalTaskStatus(rec.Status) {
			continue
		}
		if rec.Status != TaskStatusReported && rec.Status != TaskStatusReviewed {
			continue
		}
		sl, found := findActiveSlotForMember(rec.ReviewSlotState, memberName, "")
		if !found {
			continue
		}
		if slices.ContainsFunc(rec.ReviewSlotState.CountedVerdicts, func(v model.ReviewSlotVerdictRef) bool {
			return v.SlotID == sl.SlotID
		}) {
			continue
		}
		if err := m.reviewPort.recordLoss(ls.swarmID, rec.Name, sl.SlotID, sl.CurrentEpoch, confirmedSlotLoss{
			ReasonCode: nex.TransitionReasonConfirmedTerminalLoss,
			ReasonRef:  cleanReason,
			State:      evnectere.AssignmentLost,
			RecordedAt: now,
		}); err != nil {
			log.Printf("[review_port] persist confirmed loss for killed member @%s on %s/%s: %v", memberName, ls.swarmID, rec.Name, err)
		}
		ev := m.buildSlotReviewEventLocked(ls, rec, sl, evnectere.EventAttemptLost, evnectere.SlotPending, cleanReason, string(nex.TransitionReasonConfirmedTerminalLoss), nil, now)
		if ev.Assignment != nil {
			ev.Assignment.State = evnectere.AssignmentLost
			ev.Assignment.LossConfirmed = true
			ev.Assignment.Reviewer.Active = false
			ev.Assignment.ReasonRef = cleanReason
		}
		m.reviewPort.appendEvent(ev)
	}
}

type nectereReviewPort struct {
	mgr   *Manager
	store *reviewPortStore
}

func (p *nectereReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.ReviewPortCapabilities{}, err
	}
	return evnectere.LiveReviewCapabilities(evnectere.DefaultReviewPortVersion, true), nil
}

// ReviewRetentionWindow reports the currently retained global sequence window
// and ring capacity without mutating store state.
func (p *nectereReviewPort) ReviewRetentionWindow() (minRetainedSeq, highWaterSeq, capacity uint64) {
	if p == nil || p.store == nil {
		return 0, 0, reviewPortMaxRingSize
	}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	return p.store.minRetainedSeq, p.store.seq, reviewPortMaxRingSize
}

func (p *nectereReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.ObserveReviewsResponse{}, err
	}
	if err := scope.Validate(); err != nil {
		return evnectere.ObserveReviewsResponse{}, err
	}
	afterSeq, err := evnectere.ParseReviewCursorSeq(afterCursor)
	if err != nil {
		return evnectere.ObserveReviewsResponse{}, err
	}
	if _, err := p.mgr.getLive(scope.SwarmID); err != nil {
		return evnectere.ObserveReviewsResponse{}, contract.WrapError(contract.ErrKindPermanent, contract.ReasonNotFound, fmt.Sprintf("swarm %q not found", scope.SwarmID), err)
	}

	p.store.mu.Lock()
	defer p.store.mu.Unlock()

	resp := evnectere.ObserveReviewsResponse{
		Scope:           scope,
		AfterCursor:     afterCursor,
		HighWaterSeq:    p.store.seq,
		HighWaterCursor: evnectere.FormatReviewCursorSeq(p.store.seq),
	}
	if afterSeq > 0 && p.store.minRetainedSeq > 1 && afterSeq+1 < p.store.minRetainedSeq {
		resp.GapDetected = true
		resp.CursorExpired = true
		resp.GapReason = "cursor predates retained event window; refresh via SnapshotReviews"
		return resp, nil
	}
	if afterSeq > p.store.seq {
		resp.GapDetected = true
		resp.CursorExpired = true
		resp.GapReason = "cursor ahead of port high-water sequence; refresh via SnapshotReviews"
		return resp, nil
	}
	for _, ev := range p.store.events {
		if ev.Seq <= afterSeq {
			continue
		}
		if ev.Scope.SwarmID != scope.SwarmID {
			continue
		}
		if scope.TaskName != "" && ev.Subject.TaskName != sanitizeName(scope.TaskName) {
			continue
		}
		if scope.ProtocolID != "" && ev.Subject.ProtocolID != scope.ProtocolID {
			continue
		}
		if scope.StageID != "" && ev.Subject.StageID != scope.StageID {
			continue
		}
		if len(resp.Events) >= reviewPortBatchCap {
			resp.Truncated = true
			resp.HighWaterSeq = resp.Events[len(resp.Events)-1].Seq
			resp.HighWaterCursor = evnectere.FormatReviewCursorSeq(resp.HighWaterSeq)
			break
		}
		resp.Events = append(resp.Events, ev)
	}
	return resp, nil
}

func (p *nectereReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.ReviewSnapshot{}, err
	}
	if err := scope.Validate(); err != nil {
		return evnectere.ReviewSnapshot{}, err
	}
	ls, err := p.mgr.getLive(scope.SwarmID)
	if err != nil {
		return evnectere.ReviewSnapshot{}, contract.WrapError(contract.ErrKindPermanent, contract.ReasonNotFound, fmt.Sprintf("swarm %q not found", scope.SwarmID), err)
	}
	now := p.mgr.nowForLineage().UTC()
	ls.mu.RLock()
	// Match the writer's lock order. A rejection and reclaim must not
	// replace the live slots between sampling their cursor and reading them.
	hwSeq, hwCur := p.store.currentHighWater()
	tasks := ls.aggregate.Tasks()
	var slots []evnectere.ReviewSlotProjection
	for _, rec := range tasks {
		if rec == nil || rec.ReviewSlotState == nil {
			continue
		}
		if scope.TaskName != "" && rec.Name != sanitizeName(scope.TaskName) {
			continue
		}
		if scope.ProtocolID != "" && rec.ProtocolID != scope.ProtocolID {
			continue
		}
		subj := p.mgr.buildPortSubjectLocked(ls, rec)
		if scope.StageID != "" && subj.StageID != scope.StageID {
			continue
		}
		for _, sl := range rec.ReviewSlotState.Slots {
			proj := evnectere.ReviewSlotProjection{
				Subject:               subj,
				Slot:                  p.mgr.buildPortSlotRefLocked(ls, sl),
				Epoch:                 sl.CurrentEpoch,
				Status:                evnectere.SlotPending,
				CurrentAssignment:     p.mgr.buildPortAssignmentLocked(ls, rec, sl, now),
				CandidateReplacements: p.mgr.buildPortCandidatesLocked(ls, rec, sl),
				UpdatedAt:             rec.UpdatedAt,
			}
			if rec.ReportHash != "" {
				proj.KnownExecutions = []string{rec.ReportHash}
			}
			for _, cv := range rec.ReviewSlotState.CountedVerdicts {
				if cv.SlotID != sl.SlotID {
					continue
				}
				v := evnectere.ReviewVerdict{
					VerdictID:      cv.VerdictDigest,
					Decision:       evnectere.VerdictApprove,
					Approve:        cv.Approve,
					SlotID:         cv.SlotID,
					Epoch:          cv.AssignmentEpoch,
					AssignmentID:   sl.CurrentAssignmentDig,
					Reviewer:       evnectere.ReviewerIdentity{MemberName: cv.MemberName, AgentID: cv.PrincipalID, ModelFamily: memberFamilyForMember(ls.aggregate.Member(cv.MemberName)), Eligible: true, Active: true},
					ArtifactDigest: rec.ReviewSlotState.SelectedReportDigest,
					ExecutionID:    rec.ReportHash,
					IssuedAt:       rec.UpdatedAt,
					ReasonRef:      "counted_slot_verdict",
				}
				if !cv.Approve {
					v.Decision = evnectere.VerdictDissent
					proj.Dissents = append(proj.Dissents, v)
					proj.Status = evnectere.SlotDissentHeld
				} else {
					proj.SatisfiedVerdicts = append(proj.SatisfiedVerdicts, v)
					proj.Status = evnectere.SlotFilled
				}
			}
			if rec.ReviewSlotState.SafetyHold {
				proj.Status = evnectere.SlotDissentHeld
				proj.BlockedReason = sanitizePortReasonRef(rec.ReviewSlotState.SafetyHoldReason)
				for _, lv := range rec.ReviewSlotState.LateAuditVerdicts {
					if lv.SlotID != sl.SlotID || lv.Approve {
						continue
					}
					proj.Dissents = append(proj.Dissents, evnectere.ReviewVerdict{
						VerdictID:      lv.VerdictDigest,
						Decision:       evnectere.VerdictDissent,
						Severity:       nex.SeverityBlocking,
						Approve:        false,
						SlotID:         sl.SlotID,
						Epoch:          sl.CurrentEpoch,
						AssignmentID:   "",
						Reviewer:       evnectere.ReviewerIdentity{MemberName: lv.MemberName, AgentID: lv.PrincipalID, ModelFamily: memberFamilyForMember(ls.aggregate.Member(lv.MemberName)), Eligible: true, Active: true},
						ArtifactDigest: rec.ReviewSlotState.SelectedReportDigest,
						ExecutionID:    rec.ReportHash,
						IssuedAt:       rec.UpdatedAt,
						ReasonRef:      fmt.Sprintf("late_fenced_dissent:slot_%s:epoch_%d", lv.SlotID, lv.AssignmentEpoch),
						ReasonCode:     "late_dissent_safety_hold",
					})
				}
			}
			if subj.Settled {
				proj.Status = evnectere.SlotSettled
			}
			slots = append(slots, proj)
		}
	}
	ls.mu.RUnlock()

	slices.SortFunc(slots, func(a, b evnectere.ReviewSlotProjection) int {
		if c := strings.Compare(a.Subject.TaskName, b.Subject.TaskName); c != 0 {
			return c
		}
		return strings.Compare(a.Slot.SlotID, b.Slot.SlotID)
	})
	snap := evnectere.ReviewSnapshot{
		Schema:          evnectere.SchemaReviewSnapshotV1,
		Scope:           scope,
		HighWaterCursor: hwCur,
		HighWaterSeq:    hwSeq,
		CapturedAt:      now,
		Slots:           slots,
		Redacted:        true,
	}
	if err := evnectere.ValidateSnapshotRedacted(snap); err != nil {
		return evnectere.ReviewSnapshot{}, err
	}
	return snap, nil
}
