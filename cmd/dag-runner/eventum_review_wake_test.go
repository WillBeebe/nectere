package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type wakeTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newWakeTestClock(t0 time.Time) *wakeTestClock {
	return &wakeTestClock{now: t0.UTC()}
}

func (c *wakeTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *wakeTestClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

type wakeTestActivityClock struct {
	mu      sync.Mutex
	waiters []chan time.Time
}

func (c *wakeTestActivityClock) After(time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	c.waiters = append(c.waiters, ch)
	c.mu.Unlock()
	return ch
}

func (c *wakeTestActivityClock) Fire(ts time.Time) {
	c.mu.Lock()
	ws := c.waiters
	c.waiters = nil
	c.mu.Unlock()
	for _, ch := range ws {
		select {
		case ch <- ts:
		default:
		}
	}
}

type wakeTestLS struct {
	nextID atomic.Int64
}

func (*wakeTestLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Test Model", ModelEnum: "MODEL_PLACEHOLDER_M26", QuotaPct: 100, QuotaKnown: true}}, nil
}
func (*wakeTestLS) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_PLACEHOLDER_M26", Label: "Test Model"}, nil
}
func (w *wakeTestLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	n := w.nextID.Add(1)
	return fmt.Sprintf("cascade-wake-test-%d", n), nil
}
func (*wakeTestLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (*wakeTestLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (*wakeTestLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return nil, nil
}
func (*wakeTestLS) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return nil, nil
}
func (*wakeTestLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (*wakeTestLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (*wakeTestLS) CancelCascadeInvocation(context.Context, string, bool) error {
	return nil
}

// ambiguousRecordWakePort wraps a real trigger.WakePort to inject an ambiguous
// transport failure on RecordChange (either after forwarding or before forwarding)
// and records every submitted ChangeFact to verify exact resubmission identity.
type ambiguousRecordWakePort struct {
	trigger.WakePort
	mu            sync.Mutex
	failNext      bool
	forwardBefore bool
	recordedFacts []trigger.ChangeFact
	rawFactJSONs  []string
}

func (w *ambiguousRecordWakePort) RecordChange(ctx context.Context, fact trigger.ChangeFact, opts ...trigger.PublishOption) (trigger.ChangeReceipt, error) {
	raw, _ := json.Marshal(fact)
	w.mu.Lock()
	w.recordedFacts = append(w.recordedFacts, fact)
	w.rawFactJSONs = append(w.rawFactJSONs, string(raw))
	shouldFail := w.failNext
	forward := w.forwardBefore
	if shouldFail {
		w.failNext = false
	}
	w.mu.Unlock()

	if shouldFail {
		if forward {
			_, _ = w.WakePort.RecordChange(ctx, fact, opts...)
		}
		return trigger.ChangeReceipt{}, fmt.Errorf("ambiguous transport error: %w", context.DeadlineExceeded)
	}
	return w.WakePort.RecordChange(ctx, fact, opts...)
}

type blockedReadWakePort struct {
	trigger.WakePort
	blockNext atomic.Bool
}

func (b *blockedReadWakePort) ReadChanges(ctx context.Context, req trigger.ScopedReadRequest) (trigger.ScopedReadResult, error) {
	if b.blockNext.Swap(false) {
		return trigger.ScopedReadResult{}, &trigger.BlockedRecordError{
			Location: trigger.BlockedLocation{
				Seq:      req.AfterSeq + 1,
				EventKey: "blocked-review-event",
				Reason:   contract.ReasonCorruptState,
				Message:  fmt.Sprintf("simulated corrupt journal record at seq %d", req.AfterSeq+1),
			},
			Err: fmt.Errorf("simulated corrupt journal record at seq %d", req.AfterSeq+1),
		}
	}
	return b.WakePort.ReadChanges(ctx, req)
}

type countingReviewPort struct {
	evnectere.ReviewPort
	observeCalls atomic.Int64
	repairCalls  atomic.Int64
}

func (c *countingReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	c.observeCalls.Add(1)
	return c.ReviewPort.ObserveReviews(ctx, scope, afterCursor)
}

func (c *countingReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	c.repairCalls.Add(1)
	return c.ReviewPort.RepairPendingSlot(ctx, req)
}

func newWakeReviewEvent(
	sourceID string,
	swarmID, taskName, slotID string,
	seq uint64,
	epoch uint64,
	kind evnectere.ReviewEventKind,
	slotStatus evnectere.ReviewSlotStatus,
	t0 time.Time,
	reviewer string,
	assignmentID string,
	verdict *evnectere.ReviewVerdict,
	settled bool,
) evnectere.ReviewEvent {
	scope := evnectere.ReviewScope{SwarmID: swarmID, TaskName: taskName}
	subj := evnectere.ReviewSubject{
		SwarmID:           swarmID,
		TaskName:          taskName,
		SubjectDigest:     shortHexDigest("subj|"+swarmID+"|"+taskName, 64),
		ArtifactDigest:    shortHexDigest("art|"+swarmID+"|"+taskName, 64),
		Generation:        1,
		Revision:          1,
		WorkerModelFamily: "gemini",
		RequiresWitness:   true,
		Settled:           settled,
		StageTerminal:     settled,
	}
	if settled {
		subj.TerminalOutcome = "completed"
	}
	slot := evnectere.ReviewSlotRef{
		SlotID:         slotID,
		Role:           "witness",
		RequiredFamily: "claude",
		PinnedReviewer: reviewer,
	}
	var assign *evnectere.ReviewAssignment
	if reviewer != "" && assignmentID != "" {
		st := evnectere.AssignmentAssigned
		if kind == evnectere.EventAttemptLost {
			st = evnectere.AssignmentLost
		} else if kind == evnectere.EventVerdictRecorded || kind == evnectere.EventDissentRecorded {
			st = evnectere.AssignmentCompleted
		}
		assign = &evnectere.ReviewAssignment{
			AssignmentID: assignmentID,
			Epoch:        epoch,
			Reviewer: evnectere.ReviewerIdentity{
				MemberName:  reviewer,
				AgentID:     reviewer + "-agent",
				ModelFamily: "claude",
				Eligible:    true,
				Active:      kind != evnectere.EventAttemptLost,
			},
			State:         st,
			AssignedAt:    t0,
			LossConfirmed: kind == evnectere.EventAttemptLost,
		}
	}
	return evnectere.ReviewEvent{
		SourceID:   sourceID,
		Cursor:     evnectere.FormatReviewCursorSeq(seq),
		Seq:        seq,
		OccurredAt: t0.Add(time.Duration(seq) * time.Second),
		Kind:       kind,
		Scope:      scope,
		Subject:    subj,
		Slot:       slot,
		Epoch:      epoch,
		SlotStatus: slotStatus,
		Assignment: assign,
		Verdict:    verdict,
	}
}

func TestEventumReviewWake_DisabledByDefaultPreservesLegacyAndProvenance(t *testing.T) {
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 0, 0, 0, time.UTC))
	port := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 "src-disabled-default",
		ConditionalRepairEnabled: true,
	})
	rec, err := startEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
	})
	if err != nil {
		t.Fatalf("start default reconciler: %v", err)
	}
	defer rec.Stop()

	if rec.mode != eventumReviewModeLegacy {
		t.Fatalf("default mode=%q, want empty legacy mode", rec.mode)
	}
	if rec.wakeBridge != nil || rec.shadow != nil {
		t.Fatalf("default disabled mode must not initialize wakeBridge=%v or shadow=%v", rec.wakeBridge != nil, rec.shadow != nil)
	}
	if rec.sweepInterval != defaultEventumSweepInterval || defaultEventumSweepInterval != 15*time.Second {
		t.Fatalf("sweepInterval=%s, want untouched 15s default", rec.sweepInterval)
	}
	for _, unexpected := range []string{
		filepath.Join(dir, "eventum", "review_host.db"),
		filepath.Join(dir, "eventum", "review_wake.db"),
		filepath.Join(dir, "eventum", "reviewwatch_shadow.db"),
	} {
		if _, err := osStatNotExistCheck(unexpected); !errors.Is(err, errFileDoesNotExist) {
			t.Fatalf("unexpected WakePort/shadow db %s created under disabled default: %v", unexpected, err)
		}
	}

	swarmID := "swm-disabled-default"
	_, err = port.RecordEvent(newWakeReviewEvent("src-disabled-default", swarmID, "task-a", "witness-slot", 1, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "v-a", "asg-1", nil, false))
	if err != nil {
		t.Fatalf("RecordEvent 1: %v", err)
	}
	rep1, err := rec.ReconcileSwarm(context.Background(), swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm legacy 1: %v", err)
	}
	if !rep1.SnapshotUsed {
		t.Fatalf("expected legacy initial cold-start pass to use SnapshotReviews, got %+v", rep1)
	}
	_, err = port.RecordEvent(newWakeReviewEvent("src-disabled-default", swarmID, "task-a", "witness-slot", 2, 1,
		evnectere.EventAttemptLost, evnectere.SlotPending, clk.Now(), "v-a", "asg-1", nil, false))
	if err != nil {
		t.Fatalf("RecordEvent 2: %v", err)
	}
	rep2, err := rec.ReconcileSwarm(context.Background(), swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm legacy 2: %v", err)
	}
	if rep2.EventsConsumed != 1 {
		t.Fatalf("legacy EventsConsumed=%d, want 1", rep2.EventsConsumed)
	}
}

func TestEventumReviewWake_LiveSwarmNonBlockingNotifyAndLossBeforeNotification(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 5, 0, 0, time.UTC))

	mgr, err := swarm.NewManager(&wakeTestLS{}, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "E02 live review port",
		GoalPurpose:       "verify non-blocking notify and loss before notification",
		CoordinatorConvID: "coord-conv-1",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	swarmID := snap.SwarmID
	wMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      swarmID,
		CallerConvID: "coord-conv-1",
		Name:         "worker-1",
		Role:         "worker",
		Model:        "auto",
		Brief:        "worker execution member",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember worker: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      swarmID,
		CallerConvID: "coord-conv-1",
		Name:         "witness-1",
		Role:         "verifier",
		Model:        "auto",
		Brief:        "witness verifier member",
		StartParked:  true,
	}); err != nil {
		t.Fatalf("SpawnMember witness: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: "coord-conv-1",
		Name:         "t1",
		Purpose:      "review slot task",
		Witnesses:    []string{"witness-1"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: wMem.ConversationID,
		TaskName:     "t1",
		Assignee:     "worker-1",
		Witness:      "witness-1",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	// Simulate an observer notification loss / stopped observer: review submission MUST never block.
	done := make(chan error, 1)
	go func() {
		_, rErr := mgr.ReportWork(swarm.ReportWorkRequest{
			SwarmID:      swarmID,
			CallerConvID: wMem.ConversationID,
			TaskName:     "t1",
			Content:      "completed work artifact",
			Summary:      "done",
			Outcome:      nex.WorkCompleted,
		})
		done <- rErr
	}()
	select {
	case rErr := <-done:
		if rErr != nil {
			t.Fatalf("ReportWork: %v", rErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ReportWork blocked without active Eventum observer")
	}

	// Verify events.jsonl persisted committed review event before Eventum reconciler even started.
	livePort := mgr.ReviewPort()
	obs, err := livePort.ObserveReviews(ctx, evnectere.ReviewScope{
		SwarmID:         swarmID,
		CallerPrincipal: defaultEventumReviewPrincipal,
	}, evnectere.FormatReviewCursorSeq(0))
	if err != nil {
		t.Fatalf("ObserveReviews live port: %v", err)
	}
	if len(obs.Events) == 0 || obs.HighWaterSeq == 0 {
		t.Fatalf("expected committed review_port events before observer startup, got %+v", obs)
	}

	// Start WakePort reconciler WITHOUT calling NotifySwarm (simulating crash before notification).
	rec, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir:  dir,
		Port:     livePort,
		Clock:    clk,
		SwarmMgr: mgr,
		Mode:     eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler: %v", err)
	}
	defer rec.Stop()

	// NotifySwarm must also be strictly non-blocking even before Start.
	notifyDone := make(chan struct{})
	go func() {
		rec.NotifySwarm(swarmID)
		close(notifyDone)
	}()
	select {
	case <-notifyDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("NotifySwarm blocked")
	}

	rep, err := rec.ReconcileSwarm(ctx, swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm after missed notify: %v", err)
	}
	if rep.EventsConsumed == 0 {
		t.Fatalf("expected WakePort bridge to discover replayable ReviewPort events after lost notify, got %+v", rep)
	}
	ws, found, err := rec.wakeBridge.wakePort.LookupScopedWake(ctx, rec.wakeBridge.consumerScope(swarmID))
	if err != nil || !found {
		t.Fatalf("LookupScopedWake: found=%t err=%v", found, err)
	}
	if ws.AckedThroughSeq == 0 || ws.AckedThroughSeq != ws.HighestFactSeq {
		t.Fatalf("expected AckedThroughSeq == HighestFactSeq (>0), got %+v", ws)
	}
	snapMetrics := rec.MetricsSnapshot()
	if snapMetrics.FactsSubmitted == 0 || snapMetrics.AckCalls == 0 {
		t.Fatalf("expected facts submitted and acked metrics >0, got %+v", snapMetrics)
	}
	t.Logf("live_swarm_metrics=%+v", snapMetrics)
}

func TestEventumReviewWake_AmbiguousDeliveryResubmitsExactFact(t *testing.T) {
	ctx := context.Background()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 10, 0, 0, time.UTC))
	swarmID := "swm-ambiguous"
	srcID := "src-ambig"

	for _, tc := range []struct {
		name          string
		forwardBefore bool
	}{
		{name: "ambiguous_after_eventum_commit", forwardBefore: true},
		{name: "ambiguous_before_eventum_commit", forwardBefore: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			port := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
				Clock:                    clk,
				SourceID:                 srcID,
				ConditionalRepairEnabled: true,
			})
			_, err := port.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-amb", "slot-1", 1, 1,
				evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-1", "asg-1", nil, false))
			if err != nil {
				t.Fatalf("RecordEvent: %v", err)
			}

			wakeDB := filepath.Join(dir, "eventum", "review_wake.db")
			realWake, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
				DBPath:             wakeDB,
				Namespace:          defaultEventumReviewNamespace,
				Principal:          defaultEventumReviewPrincipal,
				OwnerID:            "owner-ambig",
				Clock:              clk,
				Executor:           newEventumReviewWakeExecutor(clk, nil),
				TargetID:           defaultEventumWakeTargetID,
				WorkflowID:         trigger.DefaultChangeWorkflowID,
				AllowedSources:     append(trigger.DefaultChangeSources(), defaultEventumReviewFactSource),
				AllowedRefPrefixes: []string{"review."},
			})
			if err != nil {
				t.Fatalf("OpenWakePort: %v", err)
			}
			ambig := &ambiguousRecordWakePort{
				WakePort:      realWake,
				failNext:      true,
				forwardBefore: tc.forwardBefore,
			}

			rec1, err := newEventumReviewReconciler(eventumReviewConfig{
				DataDir: dir,
				Port:    port,
				Clock:   clk,
				Mode:    eventumReviewModeEventumScheduler,
				Wake: &eventumReviewWakeOptions{
					WakePort:    realWake,
					IngressPort: ambig,
					AutoHandoff: true,
				},
			})
			if err != nil {
				_ = realWake.Close()
				t.Fatalf("newEventumReviewReconciler 1: %v", err)
			}

			_, err = rec1.ReconcileSwarm(ctx, swarmID)
			if err == nil || !strings.Contains(err.Error(), "ambiguous transport error") {
				rec1.Stop()
				_ = realWake.Close()
				t.Fatalf("expected ambiguous transport error on first send, got %v", err)
			}
			// Verify pending fact + digest persisted in review_host.db BEFORE retry.
			ing, ok, err := rec1.wakeBridge.hostStore.GetIngress(ctx, swarmID)
			if err != nil || !ok || ing.PendingEventID == "" || ing.PendingFactJSON == "" || ing.PendingFactDigest == "" {
				rec1.Stop()
				_ = realWake.Close()
				t.Fatalf("expected persisted pending fact in host DB after ambiguous failure, got ok=%t ing=%+v err=%v", ok, ing, err)
			}
			rec1.Stop()

			// Retry / restart against the same WakePort & host DB.
			rec2, err := newEventumReviewReconciler(eventumReviewConfig{
				DataDir: dir,
				Port:    port,
				Clock:   clk,
				Mode:    eventumReviewModeEventumScheduler,
				Wake: &eventumReviewWakeOptions{
					WakePort:    realWake,
					IngressPort: ambig,
					AutoHandoff: true,
				},
			})
			if err != nil {
				_ = realWake.Close()
				t.Fatalf("newEventumReviewReconciler 2: %v", err)
			}
			defer func() {
				rec2.Stop()
				_ = realWake.Close()
			}()

			rep, err := rec2.ReconcileSwarm(ctx, swarmID)
			if err != nil {
				t.Fatalf("ReconcileSwarm retry: %v", err)
			}
			if rep.EventsConsumed != 1 {
				t.Fatalf("EventsConsumed=%d, want 1", rep.EventsConsumed)
			}

			ambig.mu.Lock()
			if len(ambig.rawFactJSONs) != 2 {
				ambig.mu.Unlock()
				t.Fatalf("expected exactly 2 RecordChange attempts (initial + exact resubmit), got %d", len(ambig.rawFactJSONs))
			}
			if ambig.rawFactJSONs[0] != ambig.rawFactJSONs[1] {
				ambig.mu.Unlock()
				t.Fatalf("resubmitted fact drifted!\nfirst:  %s\nsecond: %s", ambig.rawFactJSONs[0], ambig.rawFactJSONs[1])
			}
			if ambig.recordedFacts[0].ID != ambig.recordedFacts[1].ID ||
				ambig.recordedFacts[0].PayloadDigest != ambig.recordedFacts[1].PayloadDigest ||
				*ambig.recordedFacts[0].SourceSeq != *ambig.recordedFacts[1].SourceSeq {
				ambig.mu.Unlock()
				t.Fatalf("resubmitted fact identity mismatch")
			}
			ambig.mu.Unlock()

			m := rec2.MetricsSnapshot()
			if m.FactResubmissions != 1 {
				t.Fatalf("FactResubmissions=%d, want 1", m.FactResubmissions)
			}
			if tc.forwardBefore && m.FactDuplicates != 1 {
				t.Fatalf("FactDuplicates=%d, want 1 when first send had committed in Eventum", m.FactDuplicates)
			}
			if !tc.forwardBefore && m.FactDuplicates != 0 {
				t.Fatalf("FactDuplicates=%d, want 0 when first send dropped before Eventum", m.FactDuplicates)
			}
			ingAfter, _, _ := rec2.wakeBridge.hostStore.GetIngress(ctx, swarmID)
			if ingAfter.PendingEventID != "" || ingAfter.SubmittedSeq != 1 {
				t.Fatalf("expected cleared pending fact and SubmittedSeq=1, got %+v", ingAfter)
			}
		})
	}
}

func TestEventumReviewWake_LossAfterDeliveryBoundedPagesAndBlockedFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 15, 0, 0, time.UTC))
	swarmID := "swm-bounded"
	srcID := "src-bounded"
	port := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 srcID,
		ConditionalRepairEnabled: true,
	})
	for i := uint64(1); i <= 4; i++ {
		_, err := port.RecordEvent(newWakeReviewEvent(srcID, swarmID, fmt.Sprintf("task-%d", i), "slot-1", i, 1,
			evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), fmt.Sprintf("rev-%d", i), fmt.Sprintf("asg-%d", i), nil, false))
		if err != nil {
			t.Fatalf("RecordEvent %d: %v", i, err)
		}
	}
	v5 := &evnectere.ReviewVerdict{
		VerdictID:      "vrd-5",
		Decision:       evnectere.VerdictApprove,
		Approve:        true,
		SlotID:         "slot-1",
		Epoch:          1,
		AssignmentID:   "asg-4",
		Reviewer:       evnectere.ReviewerIdentity{MemberName: "rev-4", Eligible: true, Active: true},
		ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-4", 64),
		IssuedAt:       clk.Now().Add(5 * time.Second),
	}
	if _, err := port.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-4", "slot-1", 5, 1,
		evnectere.EventVerdictRecorded, evnectere.SlotFilled, clk.Now(), "rev-4", "asg-4", v5, false)); err != nil {
		t.Fatalf("RecordEvent 5: %v", err)
	}

	wakeDB := filepath.Join(dir, "eventum", "review_wake.db")
	realWake, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             wakeDB,
		Namespace:          defaultEventumReviewNamespace,
		Principal:          defaultEventumReviewPrincipal,
		OwnerID:            "owner-bounded",
		Clock:              clk,
		Executor:           newEventumReviewWakeExecutor(clk, nil),
		TargetID:           defaultEventumWakeTargetID,
		WorkflowID:         trigger.DefaultChangeWorkflowID,
		AllowedSources:     append(trigger.DefaultChangeSources(), defaultEventumReviewFactSource),
		AllowedRefPrefixes: []string{"review."},
	})
	if err != nil {
		t.Fatalf("OpenWakePort: %v", err)
	}
	defer realWake.Close()

	// Step A: Crash right after RecordChange/delivery BEFORE drain & consumer run.
	crashBeforeDrain := func(_ context.Context, point eventumReviewCrashPoint, _ string) error {
		if point == reviewCrashOnWakeExecutorBeforeDrain {
			return errors.New("simulated crash before drain")
		}
		return nil
	}
	rec1, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			WakePort:    realWake,
			PageLimits:  eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 2, MaxBytes: 64 * 1024},
			CrashHook:   crashBeforeDrain,
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("new rec1: %v", err)
	}
	if _, err := rec1.ReconcileSwarm(ctx, swarmID); err == nil || !strings.Contains(err.Error(), "before drain") {
		rec1.Stop()
		t.Fatalf("expected crash before drain, got %v", err)
	}
	rec1.Stop()

	// Step B: Crash right after bounded page 1 (MaxRows=2 -> seq 1..2 only!).
	crashAfterPage1 := func(_ context.Context, point eventumReviewCrashPoint, _ string) error {
		if point == reviewCrashAfterPage {
			return errors.New("simulated crash after bounded page 1")
		}
		return nil
	}
	rec2, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			WakePort:    realWake,
			PageLimits:  eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 2, MaxBytes: 64 * 1024},
			CrashHook:   crashAfterPage1,
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("new rec2: %v", err)
	}
	if _, err := rec2.ReconcileSwarm(ctx, swarmID); err == nil || !strings.Contains(err.Error(), "after bounded page 1") {
		rec2.Stop()
		t.Fatalf("expected crash after page 1, got %v", err)
	}
	scopeKey := reviewwatch.ScopeKey(evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal})
	curMid, okMid, err := rec2.store.LoadCursor(ctx, scopeKey)
	if err != nil || !okMid || string(curMid) != "2" {
		rec2.Stop()
		t.Fatalf("bounded page 1 must advance cursor strictly to 2 (not live 5): ok=%t cursor=%q err=%v", okMid, curMid, err)
	}
	wsMid, _, _ := realWake.LookupScopedWake(ctx, rec2.wakeBridge.consumerScope(swarmID))
	if wsMid.AckedThroughSeq != 0 {
		rec2.Stop()
		t.Fatalf("WakePort must remain unacked after mid-boundary page crash, got AckedThroughSeq=%d", wsMid.AckedThroughSeq)
	}
	rec2.Stop()

	// Step C: Blocked record fail-closed on remaining read must not advance cursor past 2 or ack.
	blkWake := &blockedReadWakePort{WakePort: realWake}
	blkWake.blockNext.Store(true)
	recBlk, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			WakePort:    blkWake,
			PageLimits:  eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 2, MaxBytes: 64 * 1024},
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("new recBlk: %v", err)
	}
	if _, err := recBlk.ReconcileSwarm(ctx, swarmID); err == nil {
		recBlk.Stop()
		t.Fatal("expected blocked journal record error")
	} else if _, isBlk := trigger.BlockedLocationOf(err); !isBlk {
		recBlk.Stop()
		t.Fatalf("expected trigger.BlockedRecordError, got %v", err)
	}
	if mBlk := recBlk.MetricsSnapshot(); mBlk.BlockedRecords != 1 {
		recBlk.Stop()
		t.Fatalf("BlockedRecords=%d, want 1", mBlk.BlockedRecords)
	}
	curAfterBlk, _, _ := recBlk.store.LoadCursor(ctx, scopeKey)
	if string(curAfterBlk) != "2" {
		recBlk.Stop()
		t.Fatalf("cursor advanced past blocked record: got %q want 2", curAfterBlk)
	}
	recBlk.Stop()

	// Step D: Healthy resume completes remaining bounded pages (seq 3..5) and acknowledges WakePort.
	rec3, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			WakePort:    realWake,
			PageLimits:  eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 2, MaxBytes: 64 * 1024},
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("new rec3: %v", err)
	}
	defer rec3.Stop()
	rep, err := rec3.ReconcileSwarm(ctx, swarmID)
	if err != nil {
		t.Fatalf("resume ReconcileSwarm: %v", err)
	}
	if rep.EventsConsumed != 3 {
		t.Fatalf("expected remaining 3 events consumed on resume after page 1 (2/5), got %d", rep.EventsConsumed)
	}
	curFinal, okFinal, _ := rec3.store.LoadCursor(ctx, scopeKey)
	if !okFinal || string(curFinal) != "5" {
		t.Fatalf("final cursor=(%t,%q), want 5", okFinal, curFinal)
	}
	wsFinal, _, _ := realWake.LookupScopedWake(ctx, rec3.wakeBridge.consumerScope(swarmID))
	if wsFinal.AckedThroughSeq == 0 || wsFinal.AckedThroughSeq != wsFinal.HighestFactSeq {
		t.Fatalf("expected full ack after bounded completion, got %+v", wsFinal)
	}
	m3 := rec3.MetricsSnapshot()
	if m3.WakeReadCalls < 2 {
		t.Fatalf("expected >=2 bounded ReadChanges calls for seq 3..5 resume, got %d", m3.WakeReadCalls)
	}
	if m3.WakeRecordsRead != 3 {
		t.Fatalf("expected exactly 3 remaining facts read after page 1 (2/5 already committed), got %d", m3.WakeRecordsRead)
	}
	t.Logf("bounded_resume_metrics=%+v", m3)
}

func TestEventumReviewWake_LossAfterConsumerCommitRetriesAckAlone(t *testing.T) {
	ctx := context.Background()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 20, 0, 0, time.UTC))

	for _, crashPoint := range []eventumReviewCrashPoint{
		reviewCrashAfterConsumerCommitNoAck,
		reviewCrashAfterAckBeforeHostClear,
	} {
		t.Run(string(crashPoint), func(t *testing.T) {
			dir := t.TempDir()
			swarmID := "swm-ack-retry"
			srcID := "src-ack-retry"
			port := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
				Clock:                    clk,
				SourceID:                 srcID,
				ConditionalRepairEnabled: true,
			})
			for i := uint64(1); i <= 3; i++ {
				if _, err := port.RecordEvent(newWakeReviewEvent(srcID, swarmID, fmt.Sprintf("t-%d", i), "slot-1", i, 1,
					evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-a", fmt.Sprintf("asg-%d", i), nil, false)); err != nil {
					t.Fatalf("RecordEvent %d: %v", i, err)
				}
			}

			rec1, err := newEventumReviewReconciler(eventumReviewConfig{
				DataDir: dir,
				Port:    port,
				Clock:   clk,
				Mode:    eventumReviewModeEventumScheduler,
				Wake: &eventumReviewWakeOptions{
					AutoHandoff: true,
					CrashHook: func(_ context.Context, p eventumReviewCrashPoint, _ string) error {
						if p == crashPoint {
							return errors.New("simulated crash at " + string(p))
						}
						return nil
					},
				},
			})
			if err != nil {
				t.Fatalf("new rec1: %v", err)
			}
			if _, err := rec1.ReconcileSwarm(ctx, swarmID); err == nil || !strings.Contains(err.Error(), string(crashPoint)) {
				rec1.Stop()
				t.Fatalf("expected crash at %s, got %v", crashPoint, err)
			}

			// Verify consumer DB already committed seq 3 and host DB saved stable receipt before crash.
			scopeKey := reviewwatch.ScopeKey(evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal})
			cur, okCur, _ := rec1.store.LoadCursor(ctx, scopeKey)
			if !okCur || string(cur) != "3" {
				rec1.Stop()
				t.Fatalf("consumer cursor must be saved before ack: ok=%t cur=%q", okCur, cur)
			}
			prog, okProg, _ := rec1.wakeBridge.hostStore.GetConsumerProgress(ctx, swarmID)
			if !okProg || prog.PendingAckThroughSeq == 0 || prog.PendingAckReceiptRef == "" {
				rec1.Stop()
				t.Fatalf("expected saved pending ack receipt in review_host.db, got ok=%t prog=%+v", okProg, prog)
			}
			if _, _, _, valid := trigger.ParseScopedAckReceipt(prog.PendingAckReceiptRef); !valid {
				rec1.Stop()
				t.Fatalf("invalid saved ack receipt ref %q", prog.PendingAckReceiptRef)
			}
			savedReceipt := prog.PendingAckReceiptRef
			wsBefore, _, _ := rec1.wakeBridge.wakePort.LookupScopedWake(ctx, rec1.wakeBridge.consumerScope(swarmID))
			if crashPoint == reviewCrashAfterConsumerCommitNoAck && wsBefore.AckedThroughSeq != 0 {
				rec1.Stop()
				t.Fatalf("WakePort unexpectedly acked before crash: %+v", wsBefore)
			}
			rec1.Stop()

			// Reopen fresh instance and recover via saved receipt ONLY (zero ReadChanges, zero ConsumerRuns!).
			rec2, err := newEventumReviewReconciler(eventumReviewConfig{
				DataDir: dir,
				Port:    port,
				Clock:   clk,
				Mode:    eventumReviewModeEventumScheduler,
				Wake: &eventumReviewWakeOptions{
					AutoHandoff: true,
				},
			})
			if err != nil {
				t.Fatalf("new rec2: %v", err)
			}
			defer rec2.Stop()

			recovered, err := rec2.wakeBridge.RecoverPendingAcks(ctx)
			if err != nil || recovered != 1 {
				t.Fatalf("RecoverPendingAcks: recovered=%d err=%v", recovered, err)
			}
			m := rec2.MetricsSnapshot()
			if m.AckRetries != 1 || m.AckCalls != 1 {
				t.Fatalf("expected AckRetries=1 AckCalls=1, got %+v", m)
			}
			if m.WakeReadCalls != 0 || m.ConsumerRuns != 0 || m.ReviewPortObserveCalls != 0 {
				t.Fatalf("ack-only recovery must NOT re-read WakePort/ReviewPort or re-run consumer, got %+v", m)
			}
			if crashPoint == reviewCrashAfterAckBeforeHostClear && m.AckDuplicates != 1 {
				t.Fatalf("expected idempotent AckDuplicates=1 when ack had already committed, got %+v", m)
			}

			wsAfter, _, _ := rec2.wakeBridge.wakePort.LookupScopedWake(ctx, rec2.wakeBridge.consumerScope(swarmID))
			if wsAfter.AckedThroughSeq == 0 || wsAfter.AckedThroughSeq != wsAfter.HighestFactSeq || wsAfter.LastAckReceipt != savedReceipt {
				t.Fatalf("unexpected WakePort state after ack retry: %+v want receipt=%s", wsAfter, savedReceipt)
			}
			progAfter, _, _ := rec2.wakeBridge.hostStore.GetConsumerProgress(ctx, swarmID)
			if progAfter.PendingAckThroughSeq != 0 || progAfter.PendingAckReceiptRef != "" || progAfter.LastAckedReceiptRef != savedReceipt {
				t.Fatalf("expected cleared pending ack and preserved last_acked receipt, got %+v", progAfter)
			}
		})
	}
}

func TestEventumReviewWake_ReopenWithPendingRepairNoDuplicateAndQuiescence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 25, 0, 0, time.UTC))
	swarmID := "swm-pending-repair"
	srcID := "src-repair"

	memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 srcID,
		ConditionalRepairEnabled: true,
	})
	port := &countingReviewPort{ReviewPort: memPort}
	scope := evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal}

	evOpen := newWakeReviewEvent(srcID, swarmID, "task-rep", "slot-1", 1, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-a", "asg-1", nil, false)
	evOpen.Slot.PinnedReviewer = ""
	evOpen.Slot.PolicyAllowsSubstitution = true
	evOpen.CandidateReplacements = []evnectere.ReviewerIdentity{
		{MemberName: "rev-b", AgentID: "rev-b-agent", ModelFamily: "claude", Eligible: true, Active: true},
	}
	if _, err := memPort.RecordEvent(evOpen); err != nil {
		t.Fatalf("RecordEvent 1: %v", err)
	}
	evLost := newWakeReviewEvent(srcID, swarmID, "task-rep", "slot-1", 2, 1,
		evnectere.EventAttemptLost, evnectere.SlotPending, clk.Now(), "rev-a", "asg-1", nil, false)
	evLost.Slot.PinnedReviewer = ""
	evLost.Slot.PolicyAllowsSubstitution = true
	evLost.CandidateReplacements = []evnectere.ReviewerIdentity{
		{MemberName: "rev-b", AgentID: "rev-b-agent", ModelFamily: "claude", Eligible: true, Active: true},
	}
	if _, err := memPort.RecordEvent(evLost); err != nil {
		t.Fatalf("RecordEvent 2: %v", err)
	}

	memPort.UpsertSlotSeed(evnectere.ReviewSlotProjection{
		Subject:               evLost.Subject,
		Slot:                  evLost.Slot,
		Epoch:                 1,
		Status:                evnectere.SlotPending,
		CurrentAssignment:     evLost.Assignment,
		CandidateReplacements: evLost.CandidateReplacements,
	})
	memPort.SetRepairHook(func(r evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, bool, error) {
		return evnectere.RepairPendingSlotResult{}, false, nil
	})

	rec1, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("new rec1: %v", err)
	}
	rep1, err := rec1.ReconcileSwarm(ctx, swarmID)
	if err != nil {
		rec1.Stop()
		t.Fatalf("rec1 ReconcileSwarm: %v", err)
	}
	if rep1.RepairsApplied != 1 || port.repairCalls.Load() != 1 {
		rec1.Stop()
		t.Fatalf("expected 1 repair applied, got RepairsApplied=%d repairCalls=%d report=%+v", rep1.RepairsApplied, port.repairCalls.Load(), rep1)
	}

	// Now downgrade the persisted RepairIntent back to IntentSentUnknown BEFORE stopping
	// (simulating a crash right after Nectere applied repair before Eventum persisted IntentResolved).
	intents, err := rec1.store.ListRepairIntents(ctx, swarmID)
	if err != nil || len(intents) != 1 {
		rec1.Stop()
		t.Fatalf("expected 1 persisted repair intent before crash, got len=%d err=%v", len(intents), err)
	}
	intent := intents[0]
	obBefore, foundOb, err := rec1.store.GetObligation(ctx, intent.SlotKey)
	if err != nil || !foundOb {
		rec1.Stop()
		t.Fatalf("GetObligation before crash: found=%t err=%v", foundOb, err)
	}
	intent.Status = reviewwatch.IntentSentUnknown
	intent.Result = nil
	intent.Outcome = ""
	obBefore.PendingEffectKey = intent.EffectKey
	if err := rec1.store.SaveRepairIntentAndObligation(ctx, intent, obBefore); err != nil {
		rec1.Stop()
		t.Fatalf("SaveRepairIntentAndObligation: %v", err)
	}
	rec1.Stop()

	// Reopen on the same store with NO new journal facts and NO second RepairPendingSlot!
	rec2, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: dir,
		Port:    port,
		Clock:   clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			AutoHandoff: true,
		},
	})
	if err != nil {
		t.Fatalf("new rec2: %v", err)
	}
	defer rec2.Stop()

	rep2, err := rec2.ReconcileSwarm(ctx, swarmID)
	if err != nil {
		t.Fatalf("rec2 ReconcileSwarm after reopen: %v", err)
	}
	_ = rep2
	if gotCalls := port.repairCalls.Load(); gotCalls != 1 {
		t.Fatalf("reopen with pending repair must NOT duplicate RepairPendingSlot: calls=%d want 1", gotCalls)
	}
	if m2 := rec2.MetricsSnapshot(); m2.ReviewPortLookupCalls == 0 {
		t.Fatalf("expected LookupRepair to be invoked on reopen with pending repair, got %+v", m2)
	}
	resolvedIntent, foundResolved, err := rec2.store.GetRepairIntent(ctx, intent.EffectKey)
	if err != nil || !foundResolved || resolvedIntent.Status != reviewwatch.IntentResolved {
		t.Fatalf("expected resolved repair intent via LookupRepair on reopen, got found=%t status=%v err=%v",
			foundResolved, resolvedIntent.Status, err)
	}

	// Consume the approval + stage settlement emitted by/after MemoryReviewPort's CAS repair (epoch 2).
	snapAfterRepair, err := memPort.SnapshotReviews(ctx, scope)
	if err != nil || len(snapAfterRepair.Slots) != 1 || snapAfterRepair.Slots[0].CurrentAssignment == nil {
		t.Fatalf("SnapshotReviews after repair: %+v err=%v", snapAfterRepair, err)
	}
	repairedAssign := snapAfterRepair.Slots[0].CurrentAssignment
	vApprove := &evnectere.ReviewVerdict{
		VerdictID:      "vrd-rep-ok",
		Decision:       evnectere.VerdictApprove,
		Approve:        true,
		SlotID:         "slot-1",
		Epoch:          snapAfterRepair.Slots[0].Epoch,
		AssignmentID:   repairedAssign.AssignmentID,
		Reviewer:       repairedAssign.Reviewer,
		ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-rep", 64),
		IssuedAt:       clk.Now().Add(4 * time.Second),
	}
	fenced, _, err := memPort.CommitVerdict(ctx, scope, evOpen.Subject, evOpen.Slot, *vApprove)
	if err != nil || fenced {
		t.Fatalf("CommitVerdict repaired epoch: fenced=%t err=%v", fenced, err)
	}
	nextSeq := snapAfterRepair.HighWaterSeq + 2
	evSettled := newWakeReviewEvent(srcID, swarmID, "task-rep", "slot-1", nextSeq, snapAfterRepair.Slots[0].Epoch,
		evnectere.EventStageSettled, evnectere.SlotSettled, clk.Now(), repairedAssign.Reviewer.MemberName, repairedAssign.AssignmentID, nil, true)
	evSettled.Slot = evOpen.Slot
	if _, err := memPort.RecordEvent(evSettled); err != nil {
		t.Fatalf("RecordEvent settle: %v", err)
	}

	rep3, err := rec2.ReconcileSwarm(ctx, swarmID)
	if err != nil {
		t.Fatalf("rec2 ReconcileSwarm settle: %v", err)
	}
	if port.repairCalls.Load() != 1 {
		t.Fatalf("expected zero duplicate repairs after settlement, got calls=%d", port.repairCalls.Load())
	}
	if len(rep3.AttentionRows) != 0 {
		t.Fatalf("expected quiescence with 0 attention rows, got %+v", rep3.AttentionRows)
	}
}

func TestEventumReviewWake_ShadowCompareSeparateStoresZeroActuatorAndParity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 30, 0, 0, time.UTC))
	loopClk := &wakeTestActivityClock{}
	swarmID := "swm-shadow-compare"
	srcID := "src-shadow"

	memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 srcID,
		ConditionalRepairEnabled: true,
	})
	port := &countingReviewPort{ReviewPort: memPort}

	legacyDB := filepath.Join(dir, "eventum", "reviewwatch_legacy.db")
	shadowDB := filepath.Join(dir, "eventum", "reviewwatch_shadow.db")
	hostDB := filepath.Join(dir, "eventum", "review_shadow_host.db")
	wakeDB := filepath.Join(dir, "eventum", "review_shadow_wake.db")

	rec, err := startEventumReviewReconciler(eventumReviewConfig{
		DataDir:       dir,
		DBPath:        legacyDB,
		Port:          port,
		Clock:         clk,
		LoopClock:     loopClk,
		SweepInterval: defaultEventumSweepInterval, // explicit 15s default preservation
		Mode:          eventumReviewModeShadow,
		Wake: &eventumReviewWakeOptions{
			ShadowDBPath: shadowDB,
			HostDBPath:   hostDB,
			WakeDBPath:   wakeDB,
			PageLimits:   eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 8, MaxBytes: 64 * 1024},
		},
	})
	if err != nil {
		t.Fatalf("start shadow reconciler: %v", err)
	}
	defer rec.Stop()

	// Assert physically separate stores.
	if legacyDB == shadowDB || shadowDB == hostDB || hostDB == wakeDB || legacyDB == wakeDB {
		t.Fatalf("stores must be separate files")
	}

	// Slot 1: opened -> approved -> settled.
	if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-ok", "slot-ok", 1, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-ok", "asg-ok", nil, false)); err != nil {
		t.Fatalf("RecordEvent 1: %v", err)
	}
	vOK := &evnectere.ReviewVerdict{
		VerdictID:      "vrd-ok",
		Decision:       evnectere.VerdictApprove,
		Approve:        true,
		SlotID:         "slot-ok",
		Epoch:          1,
		AssignmentID:   "asg-ok",
		Reviewer:       evnectere.ReviewerIdentity{MemberName: "rev-ok", Eligible: true, Active: true},
		ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-ok", 64),
		IssuedAt:       clk.Now().Add(2 * time.Second),
	}
	if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-ok", "slot-ok", 2, 1,
		evnectere.EventVerdictRecorded, evnectere.SlotFilled, clk.Now(), "rev-ok", "asg-ok", vOK, false)); err != nil {
		t.Fatalf("RecordEvent 2: %v", err)
	}
	// Slot 2: dissenting rejection holding safety gate.
	if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-hold", "slot-hold", 3, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-d", "asg-d", nil, false)); err != nil {
		t.Fatalf("RecordEvent 3: %v", err)
	}
	vDis := &evnectere.ReviewVerdict{
		VerdictID:      "vrd-dis",
		Decision:       evnectere.VerdictDissent,
		Approve:        false,
		SlotID:         "slot-hold",
		Epoch:          1,
		AssignmentID:   "asg-d",
		Reviewer:       evnectere.ReviewerIdentity{MemberName: "rev-d", Eligible: true, Active: true},
		ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-hold", 64),
		ReasonSummary:  "blocking verification defect",
		IssuedAt:       clk.Now().Add(4 * time.Second),
	}
	if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-hold", "slot-hold", 4, 1,
		evnectere.EventDissentRecorded, evnectere.SlotDissentHeld, clk.Now(), "rev-d", "asg-d", vDis, false)); err != nil {
		t.Fatalf("RecordEvent 4: %v", err)
	}
	evShOpen := newWakeReviewEvent(srcID, swarmID, "task-rep-sh", "slot-rep-sh", 5, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-rep-1", "asg-rep-1", nil, false)
	evShOpen.Slot.PinnedReviewer = ""
	evShOpen.Slot.PolicyAllowsSubstitution = true
	evShOpen.CandidateReplacements = []evnectere.ReviewerIdentity{
		{MemberName: "rev-rep-2", AgentID: "rev-rep-2-agent", ModelFamily: "claude", Eligible: true, Active: true},
	}
	if _, err := memPort.RecordEvent(evShOpen); err != nil {
		t.Fatalf("RecordEvent 5: %v", err)
	}
	evShLost := newWakeReviewEvent(srcID, swarmID, "task-rep-sh", "slot-rep-sh", 6, 1,
		evnectere.EventAttemptLost, evnectere.SlotPending, clk.Now(), "rev-rep-1", "asg-rep-1", nil, false)
	evShLost.Slot.PinnedReviewer = ""
	evShLost.Slot.PolicyAllowsSubstitution = true
	evShLost.CandidateReplacements = evShOpen.CandidateReplacements
	memPort.UpsertSlotSeed(evnectere.ReviewSlotProjection{
		Subject:               evShLost.Subject,
		Slot:                  evShLost.Slot,
		Epoch:                 1,
		Status:                evnectere.SlotPending,
		CurrentAssignment:     evShLost.Assignment,
		CandidateReplacements: evShLost.CandidateReplacements,
	})
	if _, err := memPort.RecordEvent(evShLost); err != nil {
		t.Fatalf("RecordEvent 6: %v", err)
	}

	// Simulate 15s legacy tick cleanly via fake clock without waiting wall time, plus legacy ReconcileSwarm.
	clk.Advance(defaultEventumSweepInterval)
	loopClk.Fire(clk.Now())
	if _, err := rec.ReconcileSwarm(ctx, swarmID); err != nil {
		t.Fatalf("legacy ReconcileSwarm 1: %v", err)
	}
	if port.repairCalls.Load() != 1 {
		t.Fatalf("expected legacy sweep to issue 1 repair on lost slot 3, got %d", port.repairCalls.Load())
	}
	// MemoryReviewPort's CAS RepairPendingSlot recorded epoch 2 assignment at seq 7; commit verdict at seq 8.
	shSnap, err := memPort.SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal})
	if err != nil {
		t.Fatalf("SnapshotReviews slot 3: %v", err)
	}
	var slot3Rep *evnectere.ReviewSlotProjection
	for i := range shSnap.Slots {
		if shSnap.Slots[i].Slot.SlotID == "slot-rep-sh" {
			slot3Rep = &shSnap.Slots[i]
			break
		}
	}
	if slot3Rep == nil || slot3Rep.CurrentAssignment == nil || slot3Rep.Epoch < 2 {
		t.Fatalf("expected repaired epoch >=2 assignment on slot 3, got %+v", slot3Rep)
	}
	vRepOK := &evnectere.ReviewVerdict{
		VerdictID:      "vrd-rep-sh-ok",
		Decision:       evnectere.VerdictApprove,
		Approve:        true,
		SlotID:         "slot-rep-sh",
		Epoch:          slot3Rep.Epoch,
		AssignmentID:   slot3Rep.CurrentAssignment.AssignmentID,
		Reviewer:       slot3Rep.CurrentAssignment.Reviewer,
		ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-rep-sh", 64),
		IssuedAt:       clk.Now().Add(8 * time.Second),
	}
	fencedSh, _, err := memPort.CommitVerdict(ctx, evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal},
		evShOpen.Subject, evShOpen.Slot, *vRepOK)
	if err != nil || fencedSh {
		t.Fatalf("CommitVerdict slot 3 repaired: fenced=%t err=%v", fencedSh, err)
	}
	clk.Advance(defaultEventumSweepInterval)
	loopClk.Fire(clk.Now())
	if _, err := rec.ReconcileSwarm(ctx, swarmID); err != nil {
		t.Fatalf("legacy ReconcileSwarm 2: %v", err)
	}
	// Shadow run in separate store over exact same history (with CanRepair()==false and zero actuator calls).
	outcome, parity, err := rec.ReconcileShadow(ctx, swarmID)
	if err != nil {
		t.Fatalf("ReconcileShadow: %v", err)
	}
	if !parity.Matched {
		t.Fatalf("expected shadow parity match, got mismatches=%v report=%+v", parity.Mismatches, parity)
	}
	if outcome.PagesRead < 3 || outcome.RecordsRead == 0 {
		t.Fatalf("expected bounded pages (>=3) reading all events, got pages=%d recs=%d", outcome.PagesRead, outcome.RecordsRead)
	}
	if port.repairCalls.Load() != 1 {
		t.Fatalf("expected total repairCalls=1 (legacy only, zero from shadow), got %d", port.repairCalls.Load())
	}

	// Verify shadow ReviewPort enforces CanRepair()==false and fails closed on RepairPendingSlot.
	caps, err := rec.shadow.port.ReviewCapabilities(ctx)
	if err != nil {
		t.Fatalf("shadow ReviewCapabilities: %v", err)
	}
	if caps.CanRepair() || !caps.ShadowModeOnly {
		t.Fatalf("shadow port must disable repairs and advertise ShadowModeOnly=true, got %+v", caps)
	}
	// Verify no RepairPendingSlot actuator calls happened during shadow reconciliation.
	if m := rec.MetricsSnapshot(); m.ShadowActuatorAttempts != 0 {
		t.Fatalf("expected 0 ShadowActuatorAttempts during normal shadow compare, got %d", m.ShadowActuatorAttempts)
	}

	// Negative control 1: direct actuator call on shadow port fails closed and flags parity mismatch.
	req, _ := evnectere.NewRepairPendingSlotRequest(
		"forbidden-shadow-repair",
		evnectere.ReviewSubject{
			SwarmID:        swarmID,
			TaskName:       "task-ok",
			SubjectDigest:  shortHexDigest("subj|"+swarmID+"|task-ok", 64),
			ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-ok", 64),
			Generation:     1,
		},
		evnectere.ReviewSlotRef{SlotID: "slot-ok"},
		1, "asg-ok", "test",
	)
	if _, err := rec.shadow.port.RepairPendingSlot(ctx, req); err == nil {
		t.Fatal("shadow port RepairPendingSlot must fail closed")
	}
	_, negActParity, err := rec.ReconcileShadow(ctx, swarmID)
	if err != nil {
		t.Fatalf("negAct ReconcileShadow: %v", err)
	}
	if negActParity.Matched || negActParity.ShadowActuatorCalls != 1 {
		t.Fatalf("expected parity failure on shadow actuator violation, got %+v", negActParity)
	}

	// Negative control 2: injected witness assignment divergence detected by CompareReviewStores.
	obs, err := rec.shadow.store.ListObligations(ctx, swarmID)
	if err != nil || len(obs) == 0 {
		t.Fatalf("ListObligations shadow: err=%v len=%d", err, len(obs))
	}
	div := obs[0]
	if div.CurrentAssignment != nil {
		div.CurrentAssignment.Reviewer.MemberName = "mutated-witness"
		if err := rec.shadow.store.UpsertObligation(ctx, div); err != nil {
			t.Fatalf("UpsertObligation mutated: %v", err)
		}
		negDiv, err := CompareReviewStores(ctx, rec.store, rec.shadow.store, port,
			evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal}, rec.metrics)
		if err != nil {
			t.Fatalf("CompareReviewStores negative control: %v", err)
		}
		if negDiv.Matched || !strings.Contains(strings.Join(negDiv.Mismatches, ";"), "witness assignment mismatch") {
			t.Fatalf("expected witness assignment mismatch failure, got %+v", negDiv)
		}
	}

	// Negative control 3 & 4: duplicated or reordered per-slot transitions detected (per-slot order preserved).
	if err := rec.shadow.store.AppendDecisionLog(ctx, reviewwatch.DecisionRecord{
		SlotKey:     obs[0].SlotKey,
		Action:      "wait_probe_window",
		State:       reviewwatch.StateProbeScheduled,
		Explanation: "injected duplicate transition",
		EvaluatedAt: clk.Now().UTC(),
	}); err != nil {
		t.Fatalf("AppendDecisionLog negative control: %v", err)
	}
	if err := rec.store.AppendDecisionLog(ctx, reviewwatch.DecisionRecord{
		SlotKey:     obs[0].SlotKey,
		Action:      "other_transition",
		State:       reviewwatch.StateFollowJob,
		Explanation: "distinct legacy transition at same cardinality",
		EvaluatedAt: clk.Now().UTC(),
	}); err != nil {
		t.Fatalf("AppendDecisionLog legacy negative control: %v", err)
	}
	negReorder, err := CompareReviewStores(ctx, rec.store, rec.shadow.store, port,
		evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal}, rec.metrics)
	if err != nil {
		t.Fatalf("CompareReviewStores reorder/mismatch negative control: %v", err)
	}
	if negReorder.Matched || !strings.Contains(strings.Join(negReorder.Mismatches, ";"), "decision log") {
		t.Fatalf("expected per-slot decision log mismatch failure on diverged per-slot transition, got %+v", negReorder)
	}
	// Also test pure within-slot reordering (identical multiset, reversed chronological order) on fresh stores.
	reordLeg, err := reviewwatch.OpenSQLite(ctx, filepath.Join(dir, "eventum", "reorder_leg.db"), reviewwatch.SQLiteOptions{Clock: clk})
	if err != nil {
		t.Fatalf("open reorder_leg.db: %v", err)
	}
	defer reordLeg.Close()
	reordShd, err := reviewwatch.OpenSQLite(ctx, filepath.Join(dir, "eventum", "reorder_shd.db"), reviewwatch.SQLiteOptions{Clock: clk})
	if err != nil {
		t.Fatalf("open reorder_shd.db: %v", err)
	}
	defer reordShd.Close()
	dA := reviewwatch.DecisionRecord{SlotKey: obs[0].SlotKey, Action: "wait_probe_window", State: reviewwatch.StateProbeScheduled, EvaluatedAt: clk.Now().UTC()}
	dB := reviewwatch.DecisionRecord{SlotKey: obs[0].SlotKey, Action: "noop_terminal", State: reviewwatch.StateNoOpTerminal, EvaluatedAt: clk.Now().Add(time.Second).UTC()}
	_ = reordLeg.AppendDecisionLog(ctx, dA)
	_ = reordLeg.AppendDecisionLog(ctx, dB)
	_ = reordShd.AppendDecisionLog(ctx, dB)
	_ = reordShd.AppendDecisionLog(ctx, dA)
	negPureReorder, err := CompareReviewStores(ctx, reordLeg, reordShd, nil,
		evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal}, rec.metrics)
	if err != nil {
		t.Fatalf("CompareReviewStores pure reorder: %v", err)
	}
	if negPureReorder.Matched || !strings.Contains(strings.Join(negPureReorder.Mismatches, ";"), "decision log[0] mismatch") {
		t.Fatalf("expected pure within-slot transition reorder to fail parity, got %+v", negPureReorder)
	}
	t.Logf("shadow_compare_outcome=%+v metrics=%+v", outcome, rec.MetricsSnapshot())
}

func TestEventumReviewWake_SingleSchedulerHandoffFenceLostWakeAndRollback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 3, 40, 0, 0, time.UTC))
	loopClk := &wakeTestActivityClock{}
	swarmID := "swm-handoff"
	srcID := "src-handoff"

	memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 srcID,
		ConditionalRepairEnabled: true,
	})
	for i := uint64(1); i <= 2; i++ {
		if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, fmt.Sprintf("task-%d", i), "slot-1", i, 1,
			evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-h", fmt.Sprintf("asg-%d", i), nil, false)); err != nil {
			t.Fatalf("RecordEvent %d: %v", i, err)
		}
	}

	rec, err := startEventumReviewReconciler(eventumReviewConfig{
		DataDir:       dir,
		Port:          memPort,
		Clock:         clk,
		LoopClock:     loopClk,
		SweepInterval: defaultEventumSweepInterval,
		Mode:          eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			AutoHandoff: false, // legacy active initially until explicit handoff
			PageLimits:  eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 8, MaxBytes: 64 * 1024},
		},
	})
	if err != nil {
		t.Fatalf("start scheduler reconciler: %v", err)
	}
	defer rec.Stop()

	// Phase 1: Legacy scheduler owns scope; Eventum path MUST be fenced before handoff.
	if _, err := rec.ReconcileViaScheduler(ctx, swarmID); !errors.Is(err, errReviewSchedulerFenced) {
		t.Fatalf("Eventum scheduler must be fenced while legacy owns scope, got %v", err)
	}
	rep1, err := rec.ReconcileSwarm(ctx, swarmID)
	if err != nil || !rep1.SnapshotUsed || len(rep1.Obligations) != 2 {
		t.Fatalf("legacy pre-handoff ReconcileSwarm: rep=%+v err=%v", rep1, err)
	}

	// Phase 2: Atomic handoff freezes legacy admission, captures cursor "2", fences legacy.
	handoffState, err := rec.SchedulerHandoffToEventum(ctx, swarmID, "eventum-owner-2")
	if err != nil {
		t.Fatalf("SchedulerHandoffToEventum: %v", err)
	}
	if handoffState.ActiveScheduler != "eventum" || handoffState.AdmissionFrozen ||
		handoffState.HandoffSeq != 2 || handoffState.FencedOwnerID != legacyEventumSchedulerOwner {
		t.Fatalf("unexpected handoff state: %+v", handoffState)
	}
	if _, err := rec.ReconcileLegacySwarm(ctx, swarmID); !errors.Is(err, errReviewSchedulerFenced) {
		t.Fatalf("legacy scheduler must be fenced after handoff, got %v", err)
	}

	// Phase 3: Lost wake after handoff (seq 3, 4 arrive WITHOUT NotifySwarm!).
	for i := uint64(3); i <= 4; i++ {
		if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, fmt.Sprintf("task-%d", i), "slot-1", i, 1,
			evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-h", fmt.Sprintf("asg-%d", i), nil, false)); err != nil {
			t.Fatalf("RecordEvent %d: %v", i, err)
		}
	}
	// Run bounded lost-wake reconciliation via sweep (single active Eventum scheduler).
	rec.sweepActiveSwarms(ctx)

	scopeKey := reviewwatch.ScopeKey(evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal})
	curPost, okPost, err := rec.store.LoadCursor(ctx, scopeKey)
	if err != nil || !okPost || string(curPost) != "4" {
		t.Fatalf("expected cursor 4 after Eventum lost-wake reconcile, got ok=%t cur=%q err=%v", okPost, curPost, err)
	}
	m := rec.MetricsSnapshot()
	if m.FactsSubmitted != 2 {
		t.Fatalf("expected strictly 2 post-handoff facts submitted (resuming > seq 2, never duplicating 1..2), got %d", m.FactsSubmitted)
	}
	if m.LegacySuppressed == 0 || m.FencedRejections < 2 {
		t.Fatalf("expected fenced rejection counters >0, got %+v", m)
	}
	// Stale legacy writer attempting WakePort AcknowledgeScoped MUST be rejected.
	ws, _, _ := rec.wakeBridge.wakePort.LookupScopedWake(ctx, rec.wakeBridge.consumerScope(swarmID))
	_, staleErr := rec.wakeBridge.wakePort.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
		Scope:      rec.wakeBridge.consumerScope(swarmID),
		Generation: ws.ActiveGeneration,
		ThroughSeq: ws.HighestFactSeq,
		ReceiptRef: ws.LastAckReceipt,
		WriterID:   legacyEventumSchedulerOwner,
	})
	if staleErr == nil {
		t.Fatal("expected WakePort to reject fenced legacy writer AcknowledgeScoped")
	}

	// Phase 4: Rollback to legacy fences Eventum writer and restores legacy for seq 5.
	rbState, err := rec.RollbackToLegacy(ctx, swarmID, "legacy-restored")
	if err != nil {
		t.Fatalf("RollbackToLegacy: %v", err)
	}
	if rbState.ActiveScheduler != "legacy" || rbState.FencedOwnerID != "eventum-owner-2" {
		t.Fatalf("unexpected rollback state: %+v", rbState)
	}
	if _, err := rec.ReconcileViaScheduler(ctx, swarmID); !errors.Is(err, errReviewSchedulerFenced) {
		t.Fatalf("Eventum scheduler must be fenced after rollback, got %v", err)
	}
	if _, err := memPort.RecordEvent(newWakeReviewEvent(srcID, swarmID, "task-5", "slot-1", 5, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-h", "asg-5", nil, false)); err != nil {
		t.Fatalf("RecordEvent 5: %v", err)
	}
	rep5, err := rec.ReconcileSwarm(ctx, swarmID)
	if err != nil || rep5.EventsConsumed != 1 {
		t.Fatalf("expected legacy rollback reconcile for seq 5, got rep=%+v err=%v", rep5, err)
	}
	cur5, _, _ := rec.store.LoadCursor(ctx, scopeKey)
	if string(cur5) != "5" {
		t.Fatalf("expected final cursor 5 after rollback, got %q", cur5)
	}
	t.Logf("handoff_rollback_metrics=%+v", rec.MetricsSnapshot())
}

var errFileDoesNotExist = errors.New("file does not exist")

func osStatNotExistCheck(path string) (bool, error) {
	if _, err := filepath.Abs(path); err != nil {
		return false, err
	}
	_, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, errFileDoesNotExist
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
