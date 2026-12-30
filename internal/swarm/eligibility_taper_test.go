package swarm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

type taperSendHookLS struct {
	*testFakeLS
	onSend func(lsclient.SendMessageParams) error
}

func (f *taperSendHookLS) SupportsContextCompact(cid string) bool {
	return strings.TrimSpace(cid) != ""
}

func (f *taperSendHookLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	if f.onSend != nil {
		if err := f.onSend(p); err != nil {
			return err
		}
	}
	return f.testFakeLS.SendUserCascadeMessage(ctx, p)
}

func newMLTaperTestSwarm(t *testing.T, title string) (*testHarness, *swarmFixture, *liveSwarm) {
	t.Helper()
	// Keep waker live with a long poll/debounce so ScheduleEvent genuinely queues
	// eligible wakes (making zero-wake assertions on prohibited members non-vacuous).
	h := newCascadeHarness(t, withStoppedPromptSupervisor(), withTiming(time.Hour, time.Hour))
	h.ls.setModels([]lsclient.ModelInfo{
		mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
		mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
		mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100),
	})
	sw := h.initSwarm("conv-coord-"+sanitizeName(title), title, "Train pytorch model", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	return h, sw, sw.live()
}

func memberHasQueuedOrSentWake(h *testHarness, swarmID, memberName, convID string) bool {
	if h.mgr.waker != nil && h.mgr.waker.Pending(swarmID, memberName) {
		return true
	}
	return len(h.ls.sentFor(convID)) > 0
}

func setMemberAnthropicLocked(ls *liveSwarm, name string) {
	editMemberFixtureLocked(ls, name, func(m *MemberRecord) {
		m.ModelEnum = "claude-opus-4-6"
		m.ModelLabel = "Claude Opus 4.6"
		m.ModelRequested = "claude-opus-4-6"
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
	})
}

func TestEligibilityTaper_ResumeMemberBlockedAtAllSixCallers(t *testing.T) {
	now := time.Now().UTC()

	// 1. engine.go RecordMCPActivity
	t.Run("engine_record_mcp_activity", func(t *testing.T) {
		h, sw, ls := newMLTaperTestSwarm(t, "mcp-resume")
		wBad := sw.spawn("w-bad", RoleWorker, "gpt-6-1-terra", parked)
		wGood := sw.spawn("w-good", RoleWorker, "gpt-6-3-astra", parked)
		ls.mu.Lock()
		setMemberAnthropicLocked(ls, wBad.Name)
		_, _ = ls.aggregate.MarkMemberMCPDetached(lifecycle.ObserveEnrollment(ls.aggregate.Member(wBad.Name)), now)
		ls.aggregate.AppendAttention(AttentionEvent{ID: "att-bad", Kind: "mcp_detached", MemberName: wBad.Name, Pending: true})
		_, _ = ls.aggregate.MarkMemberMCPDetached(lifecycle.ObserveEnrollment(ls.aggregate.Member(wGood.Name)), now)
		ls.aggregate.AppendAttention(AttentionEvent{ID: "att-good", Kind: "mcp_detached", MemberName: wGood.Name, Pending: true})
		ls.mu.Unlock()

		h.mgr.RecordMCPActivity(wBad.ConversationID)
		h.mgr.RecordMCPActivity(wGood.ConversationID)

		ls.mu.RLock()
		defer ls.mu.RUnlock()
		if got := ls.aggregate.Member(wBad.Name).State; got != MemberStateMCPDetached {
			t.Fatalf("prohibited worker resumed on RecordMCPActivity: state=%s", got)
		}
		if got := ls.aggregate.Member(wGood.Name).State; got != MemberStateWorking {
			t.Fatalf("eligible worker failed to resume on RecordMCPActivity: state=%s", got)
		}
		for _, ev := range ls.aggregate.Attention() {
			if ev.ID == "att-bad" && !ev.Pending {
				t.Fatal("mcp_detached attention resolved for blocked prohibited worker")
			}
		}
	})

	// 2 & 3. session_context.go CheckStopGuard (both ResumeMemberForWork sites)
	t.Run("session_context_check_stop_guard", func(t *testing.T) {
		h, sw, ls := newMLTaperTestSwarm(t, "stop-guard")
		wDet := sw.spawn("w-det", RoleWorker, "gpt-6-1-terra", parked)
		wWait := sw.spawn("w-wait", RoleWorker, "gpt-6-1-terra", parked)
		sw.task("t_ml", "Update pytorch loss", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"train/loss.go"} })
		sw.claim("t_ml", wDet.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })

		// Bump mcpSuccessCount before mutating to mcp_detached + prohibited model.
		h.mgr.RecordMCPActivity(wDet.ConversationID)
		ls.mu.Lock()
		setMemberAnthropicLocked(ls, wDet.Name)
		_, _ = ls.aggregate.MarkMemberMCPDetached(lifecycle.ObserveEnrollment(ls.aggregate.Member(wDet.Name)), now)

		setMemberAnthropicLocked(ls, wWait.Name)
		_, _ = ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(ls.aggregate.Member(wWait.Name)),
			Decision: lifecycle.WaitPark, WakeMode: "mentions", Now: now,
		})
		_, _ = h.mgr.appendBoardLocked(ls, BoardEntry{
			Kind: BoardKindChat, Author: RoleCoordinator, Mentions: []string{wWait.Name},
			Text: "ping @w-wait please inspect",
		})
		ls.mu.Unlock()

		blockedDet, reasonDet := h.mgr.CheckStopGuard(wDet.ConversationID)
		if blockedDet {
			t.Fatalf("expected mcp_detached prohibited worker not blocked on stop, got %q", reasonDet)
		}
		blockedWait, reasonWait := h.mgr.CheckStopGuard(wWait.ConversationID)
		if blockedWait {
			t.Fatalf("expected parked prohibited worker not blocked on stop for post-wait mention, got %q", reasonWait)
		}
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		if got := ls.aggregate.Member(wDet.Name).State; got != MemberStateMCPDetached {
			t.Fatalf("mcp_detached prohibited worker resumed in CheckStopGuard: state=%s", got)
		}
		if got := ls.aggregate.Member(wWait.Name); !got.WaitingExplicit || got.State != MemberStateWaiting {
			t.Fatalf("parked prohibited worker cleared WaitingExplicit in CheckStopGuard: %+v", got)
		}
	})

	// 4. pkg_recovery_wake.go wakeMatchingParkedMembers
	t.Run("pkg_recovery_wake_matching", func(t *testing.T) {
		h, sw, ls := newMLTaperTestSwarm(t, "pkg-match")
		wBad := sw.spawn("w-bad", RoleWorker, "gpt-6-1-terra", parked)
		wGood := sw.spawn("w-good", RoleWorker, "gpt-6-3-astra", parked)
		ls.mu.Lock()
		setMemberAnthropicLocked(ls, wBad.Name)
		_, _ = ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(ls.aggregate.Member(wBad.Name)),
			Decision: lifecycle.WaitPark, WakeMode: "mentions", BlockedOnTask: "t_dep", Now: now,
		})
		_, _ = ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(ls.aggregate.Member(wGood.Name)),
			Decision: lifecycle.WaitPark, WakeMode: "mentions", BlockedOnTask: "t_dep", Now: now,
		})
		ls.mu.Unlock()

		if n := h.mgr.wakeMatchingParkedMembers(ls, "t_dep", nil, "completed"); n != 1 {
			t.Fatalf("expected exactly 1 resumed (eligible) member, got %d", n)
		}
		ls.mu.RLock()
		got := ls.aggregate.Member(wBad.Name)
		gotGood := ls.aggregate.Member(wGood.Name)
		ls.mu.RUnlock()
		if !got.WaitingExplicit || got.State != MemberStateWaiting {
			t.Fatalf("prohibited worker resumed in wakeMatchingParkedMembers: %+v", got)
		}
		if gotGood.WaitingExplicit || gotGood.State != MemberStateWorking {
			t.Fatalf("eligible worker failed to resume in wakeMatchingParkedMembers: %+v", gotGood)
		}
		if memberHasQueuedOrSentWake(h, sw.id, wBad.Name, wBad.ConversationID) {
			t.Fatal("expected no pending or sent wake for prohibited worker")
		}
	})

	// 5. pkg_recovery_wake.go runWaitingPkgProbeDecision (green + escalation peer gate)
	t.Run("pkg_recovery_probe_green_and_escalate", func(t *testing.T) {
		h, sw, ls := newMLTaperTestSwarm(t, "pkg-probe")
		wBad := sw.spawn("w-bad", RoleWorker, "gpt-6-1-terra", parked)
		wPeer := sw.spawn("w-peer", RoleWorker, "gpt-6-3-astra", parked)
		sw.task("t_ml", "Train pytorch step", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"train/step.go"} })
		sw.claim("t_ml", wBad.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })

		ls.mu.Lock()
		setMemberAnthropicLocked(ls, wBad.Name)
		setMemberAnthropicLocked(ls, wPeer.Name)
		_, _ = ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(ls.aggregate.Member(wBad.Name)),
			Decision: lifecycle.WaitPark, WakeMode: "mentions",
			BlockedOnPkg: "./train", BlockedOnMember: wPeer.Name, MaxWaitSec: 60, Now: now.Add(-2 * time.Minute),
		})
		tr := ls.aggregate.Task("t_ml")
		sa := stalledActiveTask{
			swarmID: sw.id, taskName: tr.Name, generation: tr.Generation,
			assignee: wBad.Name, assigneeConvID: wBad.ConversationID, waitingExplicit: true,
		}
		ls.mu.Unlock()

		// Green probe must NOT resume prohibited worker.
		h.mgr.SetPkgBuildProbe(func(context.Context, string, string) swarmruntime.PkgProbeResult {
			return swarmruntime.PkgProbeResult{Green: true, ReceiptHash: "deadbeef12345678"}
		})
		h.mgr.runWaitingPkgProbeDecision(sa, false)
		ls.mu.RLock()
		got := ls.aggregate.Member(wBad.Name)
		atts := ls.aggregate.Attention()
		ls.mu.RUnlock()
		for _, ev := range atts {
			if ev.Kind == "package_probe_deferred" {
				t.Fatalf("expected green probe to reach eligibility gate rather than defer: %+v", ev)
			}
		}
		if !got.WaitingExplicit || got.State != MemberStateWaiting {
			t.Fatalf("green probe resumed prohibited worker: %+v", got)
		}
		if memberHasQueuedOrSentWake(h, sw.id, wBad.Name, wBad.ConversationID) {
			t.Fatal("green probe scheduled or sent wake for prohibited worker")
		}

		// Two consecutive red probes escalate; prohibited breaking peer must NOT be woken.
		h.mgr.SetPkgBuildProbe(func(context.Context, string, string) swarmruntime.PkgProbeResult {
			return swarmruntime.PkgProbeResult{Green: false, StdoutTail: "compile error"}
		})
		h.mgr.runWaitingPkgProbeDecision(sa, false)
		h.mgr.runWaitingPkgProbeDecision(sa, false)
		if memberHasQueuedOrSentWake(h, sw.id, wPeer.Name, wPeer.ConversationID) {
			t.Fatal("escalation scheduled or sent wake for prohibited breaking peer")
		}
	})

	// 6. pkg_recovery_wake.go sweepExpiredMaxWait
	t.Run("pkg_recovery_sweep_max_wait", func(t *testing.T) {
		h, sw, ls := newMLTaperTestSwarm(t, "pkg-maxwait")
		h.mgr.SetLineageClockForTests(func() time.Time { return now })
		wBad := sw.spawn("w-bad", RoleWorker, "gpt-6-1-terra", parked)
		wGood := sw.spawn("w-good", RoleWorker, "gpt-6-3-astra", parked)
		ls.mu.Lock()
		setMemberAnthropicLocked(ls, wBad.Name)
		_, _ = ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(ls.aggregate.Member(wBad.Name)),
			Decision: lifecycle.WaitPark, WakeMode: "mentions", MaxWaitSec: 30, Now: now.Add(-2 * time.Minute),
		})
		_, _ = ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(ls.aggregate.Member(wGood.Name)),
			Decision: lifecycle.WaitPark, WakeMode: "mentions", MaxWaitSec: 30, Now: now.Add(-2 * time.Minute),
		})
		ls.mu.Unlock()

		if n := h.mgr.sweepExpiredMaxWait(context.Background()); n != 1 {
			t.Fatalf("expected exactly 1 expired max-wait resume (eligible), got %d", n)
		}
		ls.mu.RLock()
		got := ls.aggregate.Member(wBad.Name)
		gotGood := ls.aggregate.Member(wGood.Name)
		ls.mu.RUnlock()
		if !got.WaitingExplicit || got.State != MemberStateWaiting {
			t.Fatalf("sweepExpiredMaxWait resumed prohibited worker: %+v", got)
		}
		if gotGood.WaitingExplicit || gotGood.State != MemberStateWorking {
			t.Fatalf("sweepExpiredMaxWait failed to resume eligible worker: %+v", gotGood)
		}
		if memberHasQueuedOrSentWake(h, sw.id, wBad.Name, wBad.ConversationID) {
			t.Fatal("sweepExpiredMaxWait scheduled or sent wake for prohibited worker")
		}
	})
}

func TestEligibilityTaper_CompactControllerDirectSendBlocked(t *testing.T) {
	ctx := context.Background()
	baseLS := newTestFakeLS()
	baseLS.setModels([]lsclient.ModelInfo{
		mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
		mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100),
	})
	var sendMu sync.Mutex
	var sends []lsclient.SendMessageParams
	var mutateOnFirstSend atomic.Bool
	var targetLS atomic.Pointer[liveSwarm]
	hls := &taperSendHookLS{
		testFakeLS: baseLS,
		onSend: func(p lsclient.SendMessageParams) error {
			sendMu.Lock()
			sends = append(sends, p)
			sendMu.Unlock()
			if mutateOnFirstSend.CompareAndSwap(true, false) {
				if ls := targetLS.Load(); ls != nil {
					ls.mu.Lock()
					setMemberAnthropicLocked(ls, "w-good")
					ls.mu.Unlock()
				}
				return errors.New("checkpoint rejected")
			}
			return nil
		},
	}
	dir := t.TempDir()
	mgr, err := NewManager(hls, dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Compact ML", GoalPurpose: "Train pytorch model",
		CoordinatorConvID: "conv-coord-c", AutoDispatch: boolPtr(false),
	})
	noErr(t, err, "InitSwarm")
	wGood, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-c", Name: "w-good",
		Role: RoleWorker, Model: "gpt-6-3-astra", Brief: "Train model", StartParked: false,
	})
	noErr(t, err, "SpawnMember")
	_, err = mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-c", Name: "t_ml",
		Purpose: "Train pytorch model", OwnedPaths: []string{"train/m.go"},
	})
	noErr(t, err, "CreateTask")
	tr, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-c", TaskName: "t_ml", Assignee: wGood.Name, SuppressWake: true,
	})
	noErr(t, err, "ClaimTask")
	ls, err := mgr.getLive(snap.SwarmID)
	noErr(t, err, "getLive")
	targetLS.Store(ls)

	baseLS.mu.Lock()
	baseLS.statuses[wGood.ConversationID] = "CASCADE_RUN_STATUS_IDLE"
	baseLS.mu.Unlock()
	sendMu.Lock()
	sends = nil
	sendMu.Unlock()

	cc := mgr.contextCompact
	pol := DefaultContextCompactPolicy()
	pol.Mode = "active"
	pol.SafeStepGate = false

	// 1. Prohibited curEnum on ML task -> blocked before SendUserCascadeMessage or Cancel.
	if _, ok := cc.applyLocalCompaction(ctx, ls, snap.SwarmID, wGood.ConversationID, wGood.Name, tr.Name, tr.Generation,
		"claude-opus-4-6", "auto", 3, "mid_task", 1, 100000, 0.9, "dec-1", pol); ok {
		t.Fatal("expected prohibited curEnum compaction rejected")
	}

	// 2. Prohibited ckptModel on ML task -> blocked before SendUserCascadeMessage.
	polBadCkpt := pol
	polBadCkpt.CheckpointModel = "claude-opus-4-6"
	if _, ok := cc.applyLocalCompaction(ctx, ls, snap.SwarmID, wGood.ConversationID, wGood.Name, tr.Name, tr.Generation,
		"gpt-6-3-astra", "auto", 3, "mid_task", 2, 100000, 0.9, "dec-2", polBadCkpt); ok {
		t.Fatal("expected prohibited ckptModel compaction rejected")
	}

	sendMu.Lock()
	gotSends := len(sends)
	sendMu.Unlock()
	baseLS.mu.Lock()
	gotCancels := len(baseLS.cancelled)
	baseLS.mu.Unlock()
	if gotSends != 0 || gotCancels != 0 {
		t.Fatalf("expected 0 sends and 0 cancels for prohibited curEnum/ckptModel, got sends=%d cancels=%d", gotSends, gotCancels)
	}

	// 3. Remote compaction with prohibited curEnum -> remoteFn NOT called.
	var remoteCalls atomic.Int32
	mgr.SetRemoteMidTaskTaperFunc(func(context.Context, RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		remoteCalls.Add(1)
		return RemoteMidTaskTaperResult{Applied: true}, nil
	})
	if _, ok := cc.applyRemoteCompaction(ctx, ls, snap.SwarmID, wGood.ConversationID, "peer-1", wGood.Name, tr.Name, tr.Generation,
		"claude-opus-4-6", "Claude Opus 4.6", "auto", 3, "mid_task", 3, 100000, 0.9, "dec-3", pol); ok {
		t.Fatal("expected prohibited remote compaction rejected")
	}
	if remoteCalls.Load() != 0 {
		t.Fatalf("expected 0 remote compaction RPC calls, got %d", remoteCalls.Load())
	}

	// 4. Primary SendUserCascadeMessage fails while member turns prohibited -> NO -fallback send.
	mutateOnFirstSend.Store(true)
	_, _ = cc.applyLocalCompaction(ctx, ls, snap.SwarmID, wGood.ConversationID, wGood.Name, tr.Name, tr.Generation,
		"gpt-6-3-astra", "auto", 3, "mid_task", 4, 100000, 0.9, "dec-4", pol)
	if mutateOnFirstSend.Load() {
		t.Fatal("expected primary SendUserCascadeMessage to execute so -fallback gate is exercised")
	}
	sendMu.Lock()
	for _, s := range sends {
		if strings.HasSuffix(s.ClientMessageID, "-fallback") {
			sendMu.Unlock()
			t.Fatalf("unexpected -fallback SendUserCascadeMessage after member became prohibited: %+v", s)
		}
	}
	sendMu.Unlock()
}

func TestEligibilityTaper_CommitMidTaskSwitchPartialFailureAndVerifier(t *testing.T) {
	ctx := context.Background()
	h, sw, ls := newMLTaperTestSwarm(t, "commit-switch")
	w := sw.spawn("w1", RoleWorker, "gpt-6-3-astra", func(r *SpawnMemberRequest) { r.StartParked = false })
	v := sw.spawn("v1", RoleVerifier, "gpt-6-3-astra", func(r *SpawnMemberRequest) { r.StartParked = false })
	sw.task("t_ml", "Train pytorch model", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"train/net.go"}
		r.Witnesses = []string{v.Name}
	})
	sw.claim("t_ml", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name; r.SuppressWake = true })
	h.mgr.SetDynamicModelPolicy(testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeActive }))

	ls.mu.RLock()
	tr := cloneTask(ls.aggregate.Task("t_ml"))
	ls.mu.RUnlock()

	var remoteCalls atomic.Int32
	h.mgr.SetRemoteMidTaskTaperFunc(func(context.Context, RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		remoteCalls.Add(1)
		return RemoteMidTaskTaperResult{Applied: true}, nil
	})

	// 1. Remote switch to prohibited Anthropic model on ML task -> remoteFn NOT called.
	pol := *h.mgr.DynamicModelPolicy()
	sw1, _, _, _ := h.mgr.dynamicModel.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID: sw.id, canonTask: tr.Name, normMem: w.Name, convID: w.ConversationID, comlinkPeer: "peer-1",
		action: "taper_model", curEnum: "gpt-6-3-astra", curLabel: "GPT-6.3 Astra",
		policySHA: modelguide.EligibilityPolicySHA(),
		target:    TaperRungDecision{Enum: "claude-opus-4-6", Label: "Claude Opus 4.6", Alias: "claude-opus-4-6", Family: "anthropic", CostRank: 3},
		ss:        &lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE"}, pol: pol, snapGen: tr.Generation,
		isRemote: true,
	})
	if sw1 || remoteCalls.Load() != 0 {
		t.Fatalf("expected prohibited remote mid-task switch blocked before remoteFn (switched=%v calls=%d)", sw1, remoteCalls.Load())
	}

	// 2. Remote switch where peer returns a prohibited ActualModelEnum -> parent must NOT commit.
	h.mgr.SetRemoteMidTaskTaperFunc(func(context.Context, RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		remoteCalls.Add(1)
		return RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: "claude-opus-4-6", ActualModelLabel: "Claude Opus 4.6"}, nil
	})
	sw2, _, _, _ := h.mgr.dynamicModel.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID: sw.id, canonTask: tr.Name, normMem: w.Name, convID: w.ConversationID, comlinkPeer: "peer-1",
		action: "taper_model", curEnum: "gpt-6-3-astra", curLabel: "GPT-6.3 Astra",
		policySHA: modelguide.EligibilityPolicySHA(),
		target:    TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
		ss:        &lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE"}, pol: pol, snapGen: tr.Generation,
		isRemote: true,
	})
	if sw2 {
		t.Fatal("expected parent to reject remote switch returning prohibited ActualModelEnum")
	}
	ls.mu.RLock()
	if got := ls.aggregate.Member(w.Name).ModelEnum; got != "gpt-6-3-astra" {
		ls.mu.RUnlock()
		t.Fatalf("parent MemberRecord mutated after prohibited ActualModelEnum: got %q", got)
	}
	ls.mu.RUnlock()

	// 3. Stale PolicySHA must fail closed before remoteFn.
	callsBefore := remoteCalls.Load()
	swStale, _, _, _ := h.mgr.dynamicModel.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID: sw.id, canonTask: tr.Name, normMem: w.Name, convID: w.ConversationID, comlinkPeer: "peer-1",
		action: "taper_model", curEnum: "gpt-6-3-astra", curLabel: "GPT-6.3 Astra",
		policySHA: "stale-policy-sha",
		target:    TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
		ss:        &lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE"}, pol: pol, snapGen: tr.Generation,
		isRemote: true,
	})
	if swStale || remoteCalls.Load() != callsBefore {
		t.Fatalf("expected stale policySHA blocked before remoteFn (switched=%v)", swStale)
	}

	// 4. Verifier with verifierOnly=true and nil floorRec (canonTask=="") must evaluate
	// via reviewEligibilityLocked across actual review tasks, NOT readOnly=false.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, v.Name, func(m *MemberRecord) {
		m.ExplicitModelPin = false
		m.AllowSpillover = true
	})
	ls.mu.Unlock()
	ls.mu.RLock()
	vMem := ls.aggregate.Member(v.Name)
	// Prohibited Anthropic target on ML review task must be rejected.
	if h.mgr.dynamicModel.targetPassesCommitGuardsLocked(ls, nil, vMem, TaperRungDecision{
		Enum: "claude-opus-4-6", Label: "Claude Opus 4.6", Alias: "claude-opus-4-6", Family: "anthropic",
	}) {
		ls.mu.RUnlock()
		t.Fatal("expected verifier targetPassesCommitGuardsLocked to reject Anthropic on ML review")
	}
	// Review-only guide ("review-specialist") must be ALLOWED under reviewEligibilityLocked (not rejected as readOnly=false write).
	if !h.mgr.dynamicModel.targetPassesCommitGuardsLocked(ls, nil, vMem, TaperRungDecision{
		Enum: "review-specialist", Label: "Review Specialist", Alias: "review-specialist", Family: "openai",
	}) {
		ls.mu.RUnlock()
		t.Fatal("expected verifier with nil floorRec evaluated as review (readOnly=true), not write")
	}
	ls.mu.RUnlock()

	sentBefore := len(h.ls.sentFor(v.ConversationID))
	swV, _, _, _ := h.mgr.dynamicModel.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID: sw.id, canonTask: "", normMem: v.Name, convID: v.ConversationID,
		action: routing.ActionEscalate, curEnum: "gpt-6-3-astra", curLabel: "GPT-6.3 Astra",
		target: TaperRungDecision{Enum: "claude-opus-4-6", Label: "Claude Opus 4.6", Alias: "claude-opus-4-6", Family: "anthropic", CostRank: 4},
		ss:     &lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE"}, pol: pol, snapGen: 0,
		verifierOnly: true,
	})
	if swV || len(h.ls.sentFor(v.ConversationID)) != sentBefore {
		t.Fatalf("expected verifierOnly nil-floorRec prohibited switch rejected with 0 sends (switched=%v)", swV)
	}

	// 5. Remote Applied=true must bind actual model & effort to requested target and fail closed
	// on absent actual evidence for protected switches (leaving target uncommitted and holding for reconciliation).
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ComlinkPeer = "peer-1"
		m.ConversationID = "comlink:peer-1:bind"
		m.ModelEnum = "gpt-6-3-astra"
		m.ModelLabel = "GPT-6.3 Astra"
		m.ModelRequested = "gpt-6-3-astra"
		m.ExplicitModelPin = false
		m.AllowSpillover = true
	})
	ls.mu.Unlock()
	wConvBind := "comlink:peer-1:bind"
	seedRemote := func(tok int64) {
		now := time.Now().UTC()
		h.mgr.dynamicModel.mu.Lock()
		if h.mgr.dynamicModel.remoteProgress == nil {
			h.mgr.dynamicModel.remoteProgress = make(map[remoteMemberKey]*remoteProgressState)
		}
		h.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: sw.id, memberName: w.Name}] = &remoteProgressState{
			snap: RemoteTaskProgressSnapshot{
				SwarmID: sw.id, MemberName: w.Name, TaskName: tr.Name, ConvID: wConvBind, Generation: tr.Generation,
				Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
				CurrentModelEnum: "gpt-6-3-astra", PolicySHA: modelguide.EligibilityPolicySHA(), ModelAttestation: "att-v1",
				StepCount: 1, ObservedAt: now, ReceivedAt: now,
			},
			usage: lsclient.TokenUsage{InputTokens: tok}, version: 1, hasUsage: true, hasExecution: true,
		}
		h.mgr.dynamicModel.mu.Unlock()
	}

	holdCases := []struct {
		name       string
		target     TaperRungDecision
		res        RemoteMidTaskTaperResult
		wantReason string
		wantMixed  bool
	}{
		{
			name:       "mismatched_but_eligible_enum",
			target:     TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
			res:        RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: "gpt-6-3-astra", ActualModelLabel: "GPT-6.3 Astra", Usage: &lsclient.TokenUsage{InputTokens: 610}},
			wantReason: "remote_actual_model_mismatch",
			wantMixed:  true,
		},
		{
			name:       "mismatched_effort_suffix",
			target:     TaperRungDecision{Enum: "gpt-6-1-terra:high", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra:high", Family: "openai", CostRank: 3},
			res:        RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: "gpt-6-1-terra:medium", Usage: &lsclient.TokenUsage{InputTokens: 620}},
			wantReason: "remote_actual_effort_mismatch",
			wantMixed:  true,
		},
		{
			name:       "mismatched_effort_field",
			target:     TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
			res:        RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: "gpt-6-1-terra", ActualEffort: "low", Usage: &lsclient.TokenUsage{InputTokens: 630}},
			wantReason: "remote_actual_effort_mismatch",
			wantMixed:  true,
		},
		{
			name:       "mismatched_label_effort",
			target:     TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
			res:        RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: "gpt-6-1-terra", ActualModelLabel: "GPT-6.1 Terra (low)", Usage: &lsclient.TokenUsage{InputTokens: 640}},
			wantReason: "remote_actual_effort_mismatch",
			wantMixed:  true,
		},
		{
			name:       "absent_actual_evidence_protected",
			target:     TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
			res:        RemoteMidTaskTaperResult{Applied: true, Usage: &lsclient.TokenUsage{InputTokens: 650}},
			wantReason: "remote_actual_model_missing",
		},
		{
			name:       "label_only_without_enum_protected",
			target:     TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
			res:        RemoteMidTaskTaperResult{Applied: true, ActualModelLabel: "GPT-6.1 Terra", Usage: &lsclient.TokenUsage{InputTokens: 660}},
			wantReason: "remote_actual_model_missing",
		},
	}
	for _, tc := range holdCases {
		seedRemote(100)
		h.mgr.SetRemoteMidTaskTaperFunc(func(context.Context, RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
			return tc.res, nil
		})
		switched, _, _, _ := h.mgr.dynamicModel.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
			swarmID: sw.id, canonTask: tr.Name, normMem: w.Name, convID: wConvBind, comlinkPeer: "peer-1",
			action: "taper_model", curEnum: "gpt-6-3-astra", curLabel: "GPT-6.3 Astra",
			policySHA: modelguide.EligibilityPolicySHA(), target: tc.target,
			ss: &lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE"}, pol: pol, snapGen: tr.Generation,
			isRemote: true,
		})
		if switched {
			t.Fatalf("%s: expected target left uncommitted, got switched=true", tc.name)
		}
		ls.mu.RLock()
		gotEnum := ls.aggregate.Member(w.Name).ModelEnum
		gotSwitches := ls.aggregate.Member(w.Name).TaperSwitches
		ls.mu.RUnlock()
		if gotEnum != "gpt-6-3-astra" || gotSwitches != 0 {
			t.Fatalf("%s: parent MemberRecord mutated: enum=%q switches=%d", tc.name, gotEnum, gotSwitches)
		}
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTaskUnlocked(sw.id, w.Name, tr.Name, tr.Generation); ok {
			t.Fatalf("%s: expected cached remoteProgress held stale after reconciliation failure", tc.name)
		}
		h.mgr.dynamicModel.mu.Lock()
		rp := h.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: sw.id, memberName: w.Name}]
		gotReason, gotMixed, gotTok := rp.snap.IneligibleReason, rp.snap.MixedChain, rp.usage.InputTokens
		h.mgr.dynamicModel.mu.Unlock()
		if gotReason != tc.wantReason {
			t.Fatalf("%s: IneligibleReason=%q want %q", tc.name, gotReason, tc.wantReason)
		}
		if gotMixed != tc.wantMixed {
			t.Fatalf("%s: MixedChain=%v want %v", tc.name, gotMixed, tc.wantMixed)
		}
		if gotTok != tc.res.Usage.InputTokens {
			t.Fatalf("%s: billing usage not retained: got %d want %d", tc.name, gotTok, tc.res.Usage.InputTokens)
		}
		expectSysEntry(t, sw, "model_taper_reconcile_hold", func(e BoardEntry) bool {
			return e.TaskName == tr.Name && e.Meta["reason"] == tc.wantReason && e.Meta["target_enum"] == tc.target.Enum
		}, tc.name+": expected model_taper_reconcile_hold board entry")
	}

	// Positive control: exact matching ActualModelEnum commits on protected switch.
	seedRemote(100)
	h.mgr.SetRemoteMidTaskTaperFunc(func(context.Context, RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		return RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: "gpt-6-1-terra", ActualModelLabel: "GPT-6.1 Terra", Usage: &lsclient.TokenUsage{InputTokens: 700}}, nil
	})
	swOK, _, _, _ := h.mgr.dynamicModel.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID: sw.id, canonTask: tr.Name, normMem: w.Name, convID: wConvBind, comlinkPeer: "peer-1",
		action: "taper_model", curEnum: "gpt-6-3-astra", curLabel: "GPT-6.3 Astra",
		policySHA: modelguide.EligibilityPolicySHA(),
		target:    TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 3},
		ss:        &lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE"}, pol: pol, snapGen: tr.Generation,
		isRemote: true,
	})
	if !swOK {
		t.Fatal("expected exact matching ActualModelEnum to commit protected remote switch")
	}
	ls.mu.RLock()
	if got := ls.aggregate.Member(w.Name).ModelEnum; got != "gpt-6-1-terra" {
		ls.mu.RUnlock()
		t.Fatalf("expected committed enum gpt-6-1-terra, got %q", got)
	}
	ls.mu.RUnlock()
}

func TestEligibilityTaper_EmptySliceNoReloadAndSecondaryFallback(t *testing.T) {
	ctx := context.Background()
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))
	prof := currentCompiledProfile()
	bc := NewBucketQuotaController(0)
	bc.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", BucketID: "b1", QuotaKnown: true, QuotaPct: 95},
		{ModelEnum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", BucketID: "b2", QuotaKnown: true, QuotaPct: 90},
	})
	if len(bc.ModelsSnapshot()) == 0 {
		t.Fatal("expected populated BucketQuotaController snapshot")
	}

	// 1. taperCatalogAndEval with explicit empty slice (non-nil or ModelsExplicit=true) must NOT reload.
	for _, req := range []TaperRungRequest{
		{Models: []lsclient.ModelInfo{}, Buckets: bc, Role: RoleWorker, QuotaClass: QuotaClassWorker},
		{Models: nil, ModelsExplicit: true, Buckets: bc, Role: RoleWorker, QuotaClass: QuotaClassWorker},
	} {
		mods, _, hasCat, _ := taperCatalogAndEval(req)
		if hasCat || len(mods) != 0 {
			t.Fatalf("taperCatalogAndEval reloaded unfiltered snapshot for explicit empty input: hasCat=%v len=%d", hasCat, len(mods))
		}
		if _, ok := SelectNextThinkingRung(req); ok {
			t.Fatal("SelectNextThinkingRung returned rung on explicit empty catalog")
		}
		if _, ok := SelectNextModelTierRung(req); ok {
			t.Fatal("SelectNextModelTierRung returned rung on explicit empty catalog")
		}
		if _, ok := SelectCrossTierEscalationRung(req, false); ok {
			t.Fatal("SelectCrossTierEscalationRung returned rung on explicit empty catalog")
		}
		if _, ok := selectStartProfileRung(req, ModelExpCategoryModelTier, "next-tier", "standard", false, 0, 3); ok {
			t.Fatal("selectStartProfileRung returned rung on explicit empty catalog")
		}
	}

	// 2. orderedLiteTailCandidates must NOT synthesize defaultLiteSpec when explicit empty.
	if got := orderedLiteTailCandidates(prof, nil, true); len(got) != 0 {
		t.Fatalf("orderedLiteTailCandidates(nil, true) synthesized %v", got)
	}
	if got := orderedLiteTailCandidates(prof, []lsclient.ModelInfo{}, false); len(got) != 0 {
		t.Fatalf("orderedLiteTailCandidates(empty, false) synthesized %v", got)
	}

	// 3. ensureCatalogModels must NOT reload when caller passed non-nil empty slice.
	h, sw, ls := newMLTaperTestSwarm(t, "empty-reload")
	h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", BucketID: "b1", QuotaKnown: true, QuotaPct: 95},
		{ModelEnum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", BucketID: "b2", QuotaKnown: true, QuotaPct: 90},
	})
	if got := h.mgr.ensureCatalogModels(ctx, []lsclient.ModelInfo{}); len(got) != 0 {
		t.Fatalf("ensureCatalogModels reloaded on filtered-empty slice: %+v", got)
	}

	// 4. primaryRank3HeadroomOK & quotaPressureSnapshot must NOT reload on non-nil empty slice.
	if ok := h.mgr.dynamicModel.primaryRank3HeadroomOK([]lsclient.ModelInfo{}, "", "", QuotaClassWorker, RoleWorker); ok {
		t.Fatal("primaryRank3HeadroomOK returned true (reloaded) on filtered-empty slice")
	}
	if cfg, _, _, _ := h.mgr.quotaPressureSnapshot([]lsclient.ModelInfo{}, "gpt-6-3-astra", "", "", time.Now().UTC()); cfg {
		t.Fatal("quotaPressureSnapshot reloaded on filtered-empty slice")
	}

	// 5. selectCrossTierSingleJumpRung filters r2SecondaryFallbackRungs through req.Eligible.
	secEnum := "MODEL_GEMINI_FLASH"
	if len(prof.r2SecondaryFallbackRungs) > 0 {
		secEnum = prof.r2SecondaryFallbackRungs[0].enum
	}
	denyAll := TaperRungRequest{
		CurrentEnum: "gpt-6-3-astra", Role: RoleWorker, QuotaClass: QuotaClassWorker,
		Models: []lsclient.ModelInfo{
			{ModelEnum: secEnum, Label: "Secondary Flash", QuotaKnown: true, QuotaPct: 100},
		},
		ModelsExplicit: true,
		Eligible:       func(enum, label, alias string) bool { return false },
	}
	if _, ok := selectCrossTierSingleJumpRung(denyAll, ModelExpCategoryThinkingEffort, "cp", "gpt-6-3-astra", "", 4, 1, true, true, 0,
		func(TaperRungDecision, string, string) (bool, string, bool, bool, routing.CacheBreakEvenResult) {
			return false, "", true, false, routing.CacheBreakEvenResult{Allow: true, NetSavingsUSD: 1.0}
		}); ok {
		t.Fatal("selectCrossTierSingleJumpRung returned ineligible secondary fallback rung")
	}

	// 6. quota_turn_guard empty-slice no-reload.
	w := sw.spawn("w-q", RoleWorker, "gpt-6-3-astra", parked)
	ls.mu.RLock()
	same, next := h.mgr.selectFallbackCandidatesLocked(ls, ls.aggregate.Member(w.Name), "", "b1", CostTierStandard, []lsclient.ModelInfo{}, time.Now().UTC())
	ls.mu.RUnlock()
	if same != nil || next != nil {
		t.Fatalf("selectFallbackCandidatesLocked reloaded on explicit empty slice: same=%+v next=%+v", same, next)
	}
	gRes := h.mgr.GuardPreTurnDispatch(ctx, QuotaTurnGuardRequest{
		SwarmID: sw.id, MemberName: w.Name, ForceCurrentPoolSwitch: true,
		Models: nil, ModelsExplicit: true,
	})
	if gRes.Switched {
		t.Fatalf("GuardPreTurnDispatch reloaded and switched on ModelsExplicit empty slice: %+v", gRes)
	}
	now := time.Now().UTC()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.LastModelSwitchAt = now.Add(-10 * time.Minute)
	})
	ls.mu.Unlock()
	wRes := h.mgr.EvaluateStallWatchdog(ctx, StallWatchdogRequest{
		SwarmID: sw.id, MemberName: w.Name, Models: []lsclient.ModelInfo{}, Now: now,
	})
	if wRes.Switched {
		t.Fatalf("EvaluateStallWatchdog reloaded and switched on explicit empty slice: %+v", wRes)
	}
}

func TestEligibilityTaper_RemoteProgressStaleAndMixedChain(t *testing.T) {
	now := time.Now().UTC()
	h, sw, ls := newMLTaperTestSwarm(t, "remote-prog")
	h.mgr.SetLineageClockForTests(func() time.Time { return now })
	w := sw.spawn("w-rem", RoleWorker, "gpt-6-3-astra", parked)
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ComlinkPeer = "peer-1"
	})
	ls.mu.Unlock()
	sw.task("t_ml", "Train pytorch model", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"train/p.go"} })
	sw.claim("t_ml", w.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })

	base := RemoteTaskProgressSnapshot{
		SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
		Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum: "gpt-6-3-astra", PolicySHA: modelguide.EligibilityPolicySHA(),
		ModelAttestation: "att-v1", StepCount: 3, ObservedAt: now, ReceivedAt: now,
		Usage: &lsclient.TokenUsage{InputTokens: 100},
	}
	h.mgr.RecordRemoteTaskProgress(base)
	if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); !ok {
		t.Fatal("expected valid fresh remote progress accepted")
	}

	// Usage-only update with stale PolicySHA -> rejected.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
		PolicySHA: "stale-sha", Usage: &lsclient.TokenUsage{InputTokens: 200},
	})
	if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
		t.Fatal("expected usage-only update with stale PolicySHA rejected")
	}

	// Reset to valid, then usage-only update with drifted CurrentModelEnum (mixed chain).
	h.mgr.dynamicModel.mu.Lock()
	delete(h.mgr.dynamicModel.remoteProgress, remoteMemberKey{swarmID: sw.id, memberName: w.Name})
	h.mgr.dynamicModel.mu.Unlock()
	h.mgr.RecordRemoteTaskProgress(base)
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
		CurrentModelEnum: "gpt-6-1-terra", Usage: &lsclient.TokenUsage{InputTokens: 250},
	})
	if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
		t.Fatal("expected usage-only update with mixed-chain CurrentModelEnum drift rejected")
	}

	// Reset to valid, then usage-only update with mismatched attestation.
	h.mgr.dynamicModel.mu.Lock()
	delete(h.mgr.dynamicModel.remoteProgress, remoteMemberKey{swarmID: sw.id, memberName: w.Name})
	h.mgr.dynamicModel.mu.Unlock()
	h.mgr.RecordRemoteTaskProgress(base)
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
		ModelAttestation: "att-wrong", Usage: &lsclient.TokenUsage{InputTokens: 300},
	})
	if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
		t.Fatal("expected usage-only update with mismatched attestation rejected")
	}
}

func TestEligibilityTaper_RemoteUsageOnlyFreshnessScopeAndKilled(t *testing.T) {
	ctx := context.Background()
	wantSHA := modelguide.EligibilityPolicySHA()
	if strings.TrimSpace(wantSHA) == "" {
		t.Fatal("expected non-empty EligibilityPolicySHA")
	}

	setupRemoteFixture := func(t *testing.T, suffix, title, goal, taskName, taskPurpose string, taskPaths []string, configureSwarm func(*testHarness, *swarmFixture, *liveSwarm)) (*testHarness, *swarmFixture, *liveSwarm, *MemberRecord, string, *atomic.Int32, time.Time, func(time.Time), func()) {
		t.Helper()
		t0 := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
		curNow := t0
		var clockMu sync.Mutex
		h := newCascadeHarness(t, withStoppedPromptSupervisor(), withTiming(time.Hour, time.Hour))
		h.mgr.SetLineageClockForTests(func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return curNow
		})
		h.ls.setModels([]lsclient.ModelInfo{
			mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
			mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
		})
		sw := h.initSwarm("conv-coord-"+suffix, title, goal, func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
				p.ParentMidTaskComlinkEnabled = true
				p.StartRoutingEnabled = false
			})
		})
		ls := sw.live()
		w := sw.spawn("w-rem", RoleWorker, "gpt-6-3-astra", func(r *SpawnMemberRequest) {
			r.StartParked = true
			r.AllowSpillover = true
		})
		remConv := "comlink:peer-1:" + suffix
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.Transport = TransportComlink
			m.ComlinkPeer = "peer-1"
			m.ConversationID = remConv
			m.AllowSpillover = true
			m.ExplicitModelPin = false
		})
		ls.mu.Unlock()
		sw.task(taskName, taskPurpose, func(r *CreateTaskRequest) {
			r.CostTier = CostTierStandard
			r.OwnedPaths = taskPaths
		})
		sw.claim(taskName, w.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
		ls.mu.Unlock()
		if configureSwarm != nil {
			configureSwarm(h, sw, ls)
		}

		var remoteCalls atomic.Int32
		h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
			remoteCalls.Add(1)
			return RemoteMidTaskTaperResult{Applied: false, Reason: "test_intercept"}, nil
		})
		queueSwitch := func() {
			clockMu.Lock()
			exp := curNow.Add(time.Hour)
			clockMu.Unlock()
			scKey := sw.id + ":" + w.Name
			h.mgr.dynamicModel.queuePendingSwitch(scKey, &pendingTaperSwitch{
				SwarmID: sw.id, TaskName: taskName, MemberName: w.Name, ConvID: remConv, ComlinkPeer: "peer-1",
				Action: routing.ActionTaperModel, Category: ModelExpCategoryModelTier, Arm: TaperArmTreatment,
				FromEnum: "gpt-6-3-astra", PolicySHA: wantSHA,
				Target:    TaperRungDecision{Enum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", Alias: "gpt-6-1-terra", Family: "openai", CostRank: 2},
				ExpiresAt: exp, Generation: 1, IsRemote: true,
			})
		}
		setNow := func(ts time.Time) {
			clockMu.Lock()
			curNow = ts
			clockMu.Unlock()
		}
		return h, sw, ls, w, remConv, &remoteCalls, t0, setNow, queueSwitch
	}

	waitAsyncFlush := func(h *testHarness, swarmID, memberName string) {
		scKey := swarmID + ":" + memberName
		h.mgr.dynamicModel.mu.Lock()
		done := h.mgr.dynamicModel.pendingFlushDone[scKey]
		h.mgr.dynamicModel.mu.Unlock()
		if done != nil {
			<-done
		}
	}

	t.Run("positive_control_valid_evidence_preserves_timestamp_and_flushes_on_sync", func(t *testing.T) {
		h, sw, _, w, remConv, remoteCalls, t0, setNow, queueSwitch := setupRemoteFixture(
			t, "rem-pos", "Neutral Docs Swarm", "Maintain repository documentation",
			"t_ml", "Train pytorch model", []string{"train/pos.go"}, nil,
		)
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
			Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "att-v1",
			StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
			Usage: &lsclient.TokenUsage{InputTokens: 100},
		})
		queueSwitch()
		t1 := t0.Add(5 * time.Second)
		setNow(t1)
		// Omitted-task usage-only update updates accounting without refreshing ObservedAt or spuriously flushing.
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name,
			ObservedAt: t1,
			Usage:      &lsclient.TokenUsage{InputTokens: 175},
		})
		waitAsyncFlush(h, sw.id, w.Name)
		if remoteCalls.Load() != 0 {
			t.Fatalf("usage-only frame must not spuriously trigger remoteFn, got %d", remoteCalls.Load())
		}
		got, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1)
		if !ok {
			t.Fatal("expected valid fresh snapshot to remain fresh within TTL after omitted-task usage update")
		}
		if !got.ObservedAt.Equal(t0) || !got.ReceivedAt.Equal(t0) {
			t.Fatalf("usage-only frame refreshed execution timestamp: got obs=%v recv=%v want=%v", got.ObservedAt, got.ReceivedAt, t0)
		}
		u, hasU := h.mgr.dynamicModel.latestRemoteUsage(sw.id, w.Name, remConv, "t_ml", 1)
		if !hasU || u.InputTokens != 175 {
			t.Fatalf("expected updated usage InputTokens=175, got hasU=%v usage=%+v", hasU, u)
		}
		// Prove pending-switch flush harness is non-vacuous when evidence is valid and fresh.
		h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
		if remoteCalls.Load() != 1 {
			t.Fatalf("expected synchronous flush with valid fresh evidence to invoke remoteFn once, got %d", remoteCalls.Load())
		}
	})

	t.Run("omitted_task_usage_after_missing_evidence_neutral_swarm_ml_task", func(t *testing.T) {
		cases := []struct {
			name     string
			enum     string
			sha      string
			att      string
			peer     string
			preSeed  bool
			backfill bool
		}{
			{name: "all_absent_recorded", peer: "peer-1"},
			{name: "all_absent_preseeded_clean", peer: "peer-1", preSeed: true},
			{name: "all_absent_usage_backfill", peer: "peer-1", preSeed: true, backfill: true},
			{name: "missing_enum_only", sha: wantSHA, att: "att-v1", peer: "peer-1"},
			{name: "missing_policy_sha_only", enum: "gpt-6-3-astra", att: "att-v1", peer: "peer-1"},
			{name: "missing_attestation_only", enum: "gpt-6-3-astra", sha: wantSHA, peer: "peer-1"},
			{name: "missing_peer_only", enum: "gpt-6-3-astra", sha: wantSHA, att: "att-v1"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h, sw, _, w, remConv, remoteCalls, t0, setNow, queueSwitch := setupRemoteFixture(
					t, "rem-miss-"+tc.name, "Neutral Docs Swarm", "Maintain repository documentation",
					"t_ml", "Train pytorch model", []string{"train/m.go"}, nil,
				)
				initial := RemoteTaskProgressSnapshot{
					SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", ConvID: remConv, Generation: 1,
					Peer: tc.peer, Status: "CASCADE_RUN_STATUS_RUNNING",
					CurrentModelEnum: tc.enum, PolicySHA: tc.sha, ModelAttestation: tc.att,
					StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
				}
				if tc.preSeed {
					// Simulate prior snapshot stored before eligibility staleness was flagged.
					h.mgr.dynamicModel.mu.Lock()
					if h.mgr.dynamicModel.remoteProgress == nil {
						h.mgr.dynamicModel.remoteProgress = make(map[remoteMemberKey]*remoteProgressState)
					}
					h.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: sw.id, memberName: w.Name}] = &remoteProgressState{
						snap: initial, version: 1, hasExecution: true,
					}
					h.mgr.dynamicModel.mu.Unlock()
				} else {
					h.mgr.RecordRemoteTaskProgress(initial)
				}
				queueSwitch()
				setNow(t0.Add(2 * time.Second))
				upd := RemoteTaskProgressSnapshot{
					SwarmID: sw.id, MemberName: w.Name,
					Usage: &lsclient.TokenUsage{InputTokens: 222},
				}
				if tc.backfill {
					upd.CurrentModelEnum = "gpt-6-3-astra"
					upd.PolicySHA = wantSHA
					upd.ModelAttestation = "att-backfill"
				}
				h.mgr.RecordRemoteTaskProgress(upd)
				waitAsyncFlush(h, sw.id, w.Name)
				h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
				if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
					t.Fatalf("%s: expected no fresh progress on missing protected evidence", tc.name)
				}
				if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "", 0); ok {
					t.Fatalf("%s: expected no fresh progress (empty query task) on missing protected evidence", tc.name)
				}
				if remoteCalls.Load() != 0 {
					t.Fatalf("%s: expected 0 remoteFn calls, got %d", tc.name, remoteCalls.Load())
				}
				u, hasU := h.mgr.dynamicModel.latestRemoteUsage(sw.id, w.Name, remConv, "t_ml", 1)
				if !hasU || u.InputTokens != 222 {
					t.Fatalf("%s: expected usage accounting preserved (222), got hasU=%v usage=%+v", tc.name, hasU, u)
				}
			})
		}
	})

	t.Run("inherited_parent_and_pinned_dep_scope_require_evidence", func(t *testing.T) {
		for _, mode := range []string{"child_ml_parent", "pinned_ml_dep", "pinned_unresolved_dep"} {
			t.Run(mode, func(t *testing.T) {
				h, sw, _, w, remConv, remoteCalls, t0, _, queueSwitch := setupRemoteFixture(
					t, "rem-inh-"+mode, "Neutral Docs Swarm", "Maintain repository documentation",
					"t_docs", "Update README notes", []string{"docs/readme.md"},
					func(h *testHarness, sw *swarmFixture, ls *liveSwarm) {
						switch mode {
						case "child_ml_parent":
							parent := h.initSwarm("conv-parent-"+mode, "ML Parent", "Train pytorch model", func(r *InitSwarmRequest) {
								r.AutoDispatch = boolPtr(false)
							})
							ls.mu.Lock()
							ls.depth = 1
							mutateMetadataForTest(ls, func(s *SwarmSnapshot) {
								s.Lineage = &SwarmLineage{Depth: 1, ParentSwarmID: parent.id, PathEnvelope: []string{"models/lora.pt"}}
							})
							ls.mu.Unlock()
						case "pinned_ml_dep":
							up := sw.task("t_up_ml", "Fine tune neural network weights", func(r *CreateTaskRequest) {
								r.OwnedPaths = []string{"train/up.go"}
							})
							ls.mu.Lock()
							mutateTaskForTest(ls, "t_docs", func(tr *TaskRecord) {
								tr.PinnedDeps = []nex.TaskDependency{{Input: "in", TaskID: up.TaskID, Outcome: nex.TaskAccepted}}
							})
							ls.mu.Unlock()
						case "pinned_unresolved_dep":
							ls.mu.Lock()
							mutateTaskForTest(ls, "t_docs", func(tr *TaskRecord) {
								tr.PinnedDeps = []nex.TaskDependency{{Input: "in", TaskID: "missing-upstream-id", Outcome: nex.TaskAccepted}}
							})
							ls.mu.Unlock()
						}
					},
				)
				h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
					SwarmID: sw.id, MemberName: w.Name, TaskName: "t_docs", ConvID: remConv, Generation: 1,
					Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1,
					ObservedAt: t0, ReceivedAt: t0,
				})
				queueSwitch()
				h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
					SwarmID: sw.id, MemberName: w.Name,
					Usage: &lsclient.TokenUsage{InputTokens: 333},
				})
				waitAsyncFlush(h, sw.id, w.Name)
				h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
				if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_docs", 1); ok {
					t.Fatalf("%s: expected no fresh progress when inherited scope lacks evidence", mode)
				}
				if remoteCalls.Load() != 0 {
					t.Fatalf("%s: expected 0 remoteFn calls, got %d", mode, remoteCalls.Load())
				}
			})
		}
	})

	t.Run("omitted_task_usage_after_expired_snapshot_does_not_refresh_or_flush", func(t *testing.T) {
		h, sw, _, w, remConv, remoteCalls, t0, setNow, queueSwitch := setupRemoteFixture(
			t, "rem-exp", "Neutral Docs Swarm", "Maintain repository documentation",
			"t_ml", "Train pytorch model", []string{"train/e.go"}, nil,
		)
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
			Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "att-v1",
			StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
			Usage: &lsclient.TokenUsage{InputTokens: 100},
		})
		tExp := t0.Add(15 * time.Minute)
		setNow(tExp)
		queueSwitch()
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name,
			ObservedAt: tExp, ReceivedAt: tExp,
			Usage: &lsclient.TokenUsage{InputTokens: 444},
		})
		waitAsyncFlush(h, sw.id, w.Name)
		h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
			t.Fatal("expired snapshot must not become fresh after usage-only update")
		}
		if remoteCalls.Load() != 0 {
			t.Fatalf("expected 0 remoteFn calls after expired snapshot usage update, got %d", remoteCalls.Load())
		}
		h.mgr.dynamicModel.mu.Lock()
		st := h.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: sw.id, memberName: w.Name}]
		obs, recv := st.snap.ObservedAt, st.snap.ReceivedAt
		h.mgr.dynamicModel.mu.Unlock()
		if !obs.Equal(t0) || !recv.Equal(t0) {
			t.Fatalf("expired snapshot timestamps mutated: obs=%v recv=%v want=%v", obs, recv, t0)
		}
		u, hasU := h.mgr.dynamicModel.latestRemoteUsage(sw.id, w.Name, remConv, "t_ml", 1)
		if !hasU || u.InputTokens != 444 {
			t.Fatalf("expected updated usage InputTokens=444, got hasU=%v usage=%+v", hasU, u)
		}
	})

	t.Run("omitted_task_usage_after_killed_snapshot_stays_killed_and_no_flush", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			steps int
		}{{"step_1", 1}, {"step_0", 0}} {
			steps := tc.steps
			t.Run(tc.name, func(t *testing.T) {
				h, sw, _, w, remConv, remoteCalls, t0, setNow, queueSwitch := setupRemoteFixture(
					t, "rem-kill-"+tc.name, "Neutral Docs Swarm", "Maintain repository documentation",
					"t_ml", "Train pytorch model", []string{"train/k.go"}, nil,
				)
				h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
					SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
					Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING", Killed: true,
					CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "att-v1",
					StepCount: steps, ObservedAt: t0, ReceivedAt: t0,
					Usage: &lsclient.TokenUsage{InputTokens: 100},
				})
				setNow(t0.Add(2 * time.Second))
				queueSwitch()
				h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
					SwarmID: sw.id, MemberName: w.Name,
					Usage: &lsclient.TokenUsage{InputTokens: 555},
				})
				waitAsyncFlush(h, sw.id, w.Name)
				if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
					t.Fatal("killed snapshot must not become fresh after omitted-task usage update")
				}
				h.mgr.dynamicModel.mu.Lock()
				st := h.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: sw.id, memberName: w.Name}]
				killed := st != nil && st.snap.Killed
				obs := st.snap.ObservedAt
				h.mgr.dynamicModel.mu.Unlock()
				if !killed {
					t.Fatal("Killed state was cleared by usage-only update")
				}
				if !obs.Equal(t0) {
					t.Fatalf("killed snapshot ObservedAt refreshed: got=%v want=%v", obs, t0)
				}
				queueSwitch()
				h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
				if remoteCalls.Load() != 0 {
					t.Fatalf("expected 0 remoteFn calls after killed snapshot usage update, got %d", remoteCalls.Load())
				}
				u, hasU := h.mgr.dynamicModel.latestRemoteUsage(sw.id, w.Name, remConv, "t_ml", 1)
				if !hasU || u.InputTokens != 555 {
					t.Fatalf("expected updated usage InputTokens=555, got hasU=%v usage=%+v", hasU, u)
				}
			})
		}
	})

	t.Run("standalone_usage_only_dropped_attestation_and_killed_live_member", func(t *testing.T) {
		h, sw, ls, w, remConv, remoteCalls, t0, _, queueSwitch := setupRemoteFixture(
			t, "rem-edge", "Neutral Docs Swarm", "Maintain repository documentation",
			"t_ml", "Train pytorch model", []string{"train/g.go"}, nil,
		)
		// Standalone usage-only without prior execution is accounting-only.
		queueSwitch()
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name,
			Usage: &lsclient.TokenUsage{InputTokens: 77},
		})
		waitAsyncFlush(h, sw.id, w.Name)
		h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "", 0); ok {
			t.Fatal("standalone usage-only frame must not be reported as fresh execution progress")
		}
		if remoteCalls.Load() != 0 {
			t.Fatalf("expected 0 remoteFn calls for standalone usage-only frame, got %d", remoteCalls.Load())
		}

		// Valid execution followed by execution frame that drops attestation -> rejected.
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", ConvID: remConv, Generation: 1,
			Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "att-v1",
			StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
		})
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", ConvID: remConv, Generation: 1,
			Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "",
			StepCount: 2, ObservedAt: t0.Add(time.Second), ReceivedAt: t0.Add(time.Second),
		})
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
			t.Fatal("dropped attestation on subsequent execution snapshot must be rejected")
		}

		// Valid fresh snapshot (new gen) rejected once live member is killed.
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", ConvID: remConv, Generation: 2,
			Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "att-v1",
			StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
		})
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 2); !ok {
			t.Fatal("expected valid gen-2 snapshot accepted before live member kill")
		}
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.State = MemberStateKilled })
		ls.mu.Unlock()
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 2); ok {
			t.Fatal("expected fresh snapshot rejected once live member is killed")
		}
	})

	t.Run("unregistered_swarm_and_nil_manager_fail_closed_retaining_usage", func(t *testing.T) {
		h, sw, _, w, remConv, remoteCalls, t0, setNow, queueSwitch := setupRemoteFixture(
			t, "rem-unreg", "Neutral Docs Swarm", "Maintain repository documentation",
			"t_ml", "Train pytorch model", []string{"train/u.go"}, nil,
		)
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
			Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: "gpt-6-3-astra", PolicySHA: wantSHA, ModelAttestation: "att-v1",
			StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
			Usage: &lsclient.TokenUsage{InputTokens: 120},
		})
		if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTaskUnlocked(sw.id, w.Name, "t_ml", 1); !ok {
			t.Fatal("expected valid snapshot fresh before swarm unregister")
		}

		// Remove the protected swarm within TTL; both blocking and non-blocking reads must fail closed.
		h.mgr.mu.Lock()
		savedLS := h.mgr.swarms[sw.id]
		delete(h.mgr.swarms, sw.id)
		h.mgr.mu.Unlock()
		t.Cleanup(func() {
			if savedLS != nil {
				h.mgr.mu.Lock()
				h.mgr.swarms[sw.id] = savedLS
				h.mgr.mu.Unlock()
			}
		})

		assertAllReadsFalse := func(stage string) {
			t.Helper()
			if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
				t.Fatalf("%s: non-blocking latestFreshRemoteProgressForTask returned true after unregister", stage)
			}
			if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTaskUnlocked(sw.id, w.Name, "t_ml", 1); ok {
				t.Fatalf("%s: blocking latestFreshRemoteProgressForTaskUnlocked returned true after unregister", stage)
			}
			if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgress(sw.id, w.Name); ok {
				t.Fatalf("%s: blocking latestFreshRemoteProgress returned true after unregister", stage)
			}
			if h.mgr.dynamicModel.hasFreshRemoteProgress(sw.id, w.Name) {
				t.Fatalf("%s: non-blocking hasFreshRemoteProgress returned true after unregister", stage)
			}
		}
		assertAllReadsFalse("immediately_after_unregister")

		// Omitted-task usage-only update after unregister must retain billing-only usage while staying non-fresh.
		setNow(t0.Add(3 * time.Second))
		queueSwitch()
		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID: sw.id, MemberName: w.Name,
			Usage: &lsclient.TokenUsage{InputTokens: 321},
		})
		waitAsyncFlush(h, sw.id, w.Name)
		h.mgr.dynamicModel.flushAllPendingSwitchesSync(ctx)
		assertAllReadsFalse("after_omitted_task_usage")
		if remoteCalls.Load() != 0 {
			t.Fatalf("expected 0 remoteFn calls after unregister + usage, got %d", remoteCalls.Load())
		}
		u, hasU := h.mgr.dynamicModel.latestRemoteUsage(sw.id, w.Name, remConv, "t_ml", 1)
		if !hasU || u.InputTokens != 321 {
			t.Fatalf("expected billing-only usage retained (321), got hasU=%v usage=%+v", hasU, u)
		}

		// Detached controller with nil manager must also fail closed while keeping billing-only usage.
		nilCtrl := &dynamicModelController{}
		detachedSnap := RemoteTaskProgressSnapshot{
			SwarmID: "swm-detached", MemberName: "w1", TaskName: "t1", Generation: 1,
			Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1,
			ObservedAt: time.Now().UTC(), ReceivedAt: time.Now().UTC(),
			Usage: &lsclient.TokenUsage{InputTokens: 99},
		}
		nilCtrl.recordRemoteTaskProgress(detachedSnap)
		if _, ok := nilCtrl.latestFreshRemoteProgressForTask("swm-detached", "w1", "t1", 1); ok {
			t.Fatal("nil-manager non-blocking read must return false")
		}
		if _, ok := nilCtrl.latestFreshRemoteProgressForTaskUnlocked("swm-detached", "w1", "t1", 1); ok {
			t.Fatal("nil-manager blocking read must return false")
		}
		if nu, ok := nilCtrl.latestRemoteUsage("swm-detached", "w1", "", "t1", 1); !ok || nu.InputTokens != 99 {
			t.Fatalf("nil-manager billing usage not retained: ok=%v usage=%+v", ok, nu)
		}
	})
}

func TestEligibilityTaper_RemoteProgressNoRecursiveRLockDeadlock(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	h := newCascadeHarness(t, withStoppedPromptSupervisor(), withTiming(time.Hour, time.Hour))
	h.mgr.SetLineageClockForTests(func() time.Time { return t0 })
	h.ls.setModels([]lsclient.ModelInfo{mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100)})
	sw := h.initSwarm("conv-coord-rlock", "Neutral Swarm", "Check RLock safety", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	ls := sw.live()
	w := sw.spawn("w-rem", RoleWorker, "gpt-6-3-astra", parked)
	remConv := "comlink:peer-1:rlock"
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ComlinkPeer = "peer-1"
		m.ConversationID = remConv
	})
	ls.mu.Unlock()
	sw.task("t_ml", "Train pytorch model", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"train/r.go"} })
	sw.claim("t_ml", w.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Generation: 1,
		Peer: "peer-1", Status: "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum: "gpt-6-3-astra", PolicySHA: modelguide.EligibilityPolicySHA(), ModelAttestation: "att-v1",
		StepCount: 1, ObservedAt: t0, ReceivedAt: t0,
	})

	// Hold ls.mu.RLock while a writer queues on ls.mu.Lock (reproduces prompt_supervisor/watch_port vs dirty flusher).
	ls.mu.RLock()
	writerStarted := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		close(writerStarted)
		ls.mu.Lock()
		ls.mu.Unlock()
		close(writerDone)
	}()
	<-writerStarted
	// Wait until ls.mu.TryRLock returns false (writer queued).
	waitFor(t, 2*time.Second, "writer queued on ls.mu.Lock", func() bool {
		if ls.mu.TryRLock() {
			ls.mu.RUnlock()
			return false
		}
		return true
	})

	// Non-blocking callers must return false immediately (fail closed, no recursive RLock deadlock).
	if h.mgr.dynamicModel.hasFreshRemoteProgress(sw.id, w.Name) {
		ls.mu.RUnlock()
		t.Fatal("expected hasFreshRemoteProgress to fail closed while writer waits on ls.mu")
	}
	if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(sw.id, w.Name, "t_ml", 1); ok {
		ls.mu.RUnlock()
		t.Fatal("expected latestFreshRemoteProgressForTask to fail closed while writer waits on ls.mu")
	}
	// Locked helpers succeed directly using the caller's held ls.mu without re-acquiring locks.
	if !h.mgr.dynamicModel.hasFreshRemoteProgressLocked(ls, sw.id, w.Name) {
		ls.mu.RUnlock()
		t.Fatal("expected hasFreshRemoteProgressLocked to succeed while caller holds ls.mu.RLock")
	}
	if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTaskLocked(ls, sw.id, w.Name, "t_ml", 1); !ok {
		ls.mu.RUnlock()
		t.Fatal("expected latestFreshRemoteProgressForTaskLocked to succeed while caller holds ls.mu.RLock")
	}
	ls.mu.RUnlock()
	select {
	case <-writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not acquire ls.mu.Lock after RUnlock")
	}
}

func TestEligibilityTaper_QuotaTurnGuardFailClosedAndCurrentModel(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	h, sw, ls := newMLTaperTestSwarm(t, "qtg-guard")
	w := sw.spawn("w-ok", RoleWorker, "gpt-6-3-astra", parked)
	v := sw.spawn("v-rev", RoleVerifier, "gpt-6-3-astra", parked)
	sw.task("t_ml", "Train pytorch model", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"train/q.go"}
		r.Witnesses = []string{v.Name}
	})
	sw.claim("t_ml", w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name; r.SuppressWake = true })

	healthy := []lsclient.ModelInfo{
		{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", BucketID: "b1", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "claude-opus-4-6", Label: "Claude Opus 4.6", BucketID: "b2", QuotaKnown: true, QuotaPct: 100},
	}

	// 1. fariErr in GuardPreTurnDispatch and EvaluateStallWatchdog must fail closed (never Keep/OK).
	origPre := quotaTurnGuardPreflightFn
	origWD := quotaTurnGuardWatchdogFn
	t.Cleanup(func() {
		quotaTurnGuardPreflightFn = origPre
		quotaTurnGuardWatchdogFn = origWD
	})
	quotaTurnGuardPreflightFn = func(QuotaTurnGuardPreflightInput) (QuotaTurnGuardPreflightResult, error) {
		return QuotaTurnGuardPreflightResult{}, errors.New("synthetic fari trap")
	}
	quotaTurnGuardWatchdogFn = func(QuotaTurnGuardWatchdogInput) (QuotaTurnGuardWatchdogResult, error) {
		return QuotaTurnGuardWatchdogResult{}, errors.New("synthetic wd trap")
	}
	if r := h.mgr.GuardPreTurnDispatch(ctx, QuotaTurnGuardRequest{SwarmID: sw.id, MemberName: w.Name, Models: healthy, Now: now}); r.Action == QuotaGuardActionKeep || !r.ShouldEscalate {
		t.Fatalf("GuardPreTurnDispatch failed open on fariErr: %+v", r)
	}
	if r := h.mgr.EvaluateStallWatchdog(ctx, StallWatchdogRequest{SwarmID: sw.id, MemberName: w.Name, Models: healthy, Now: now}); r.Action == WatchdogActionOK || !r.ShouldEscalate {
		t.Fatalf("EvaluateStallWatchdog failed open on wdErr: %+v", r)
	}
	quotaTurnGuardPreflightFn = origPre
	quotaTurnGuardWatchdogFn = origWD

	// 2. Healthy quota + prohibited current model must NOT return Keep or OK.
	ls.mu.Lock()
	setMemberAnthropicLocked(ls, w.Name)
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.LastModelSwitchAt = now
		m.ExplicitModelPin = false
		m.AllowSpillover = true
	})
	ls.mu.Unlock()
	if r := h.mgr.GuardPreTurnDispatch(ctx, QuotaTurnGuardRequest{SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Models: healthy, Now: now}); r.Action != QuotaGuardActionEscalate || !r.ShouldEscalate {
		t.Fatalf("expected Escalate for prohibited current model on Keep, got %+v", r)
	}
	strictTrue := true
	if r := h.mgr.GuardPreTurnDispatch(ctx, QuotaTurnGuardRequest{SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Models: healthy, StrictModelPinOverride: &strictTrue, Now: now}); r.Action != QuotaGuardActionStrictPin || !r.BlockedByStrictPin {
		t.Fatalf("expected StrictPin for strictly pinned prohibited current model on Keep, got %+v", r)
	}
	if r := h.mgr.EvaluateStallWatchdog(ctx, StallWatchdogRequest{SwarmID: sw.id, MemberName: w.Name, TaskName: "t_ml", Models: healthy, Now: now}); r.Action == WatchdogActionOK || !r.ShouldEscalate {
		t.Fatalf("expected Escalate for prohibited current model on Watchdog OK, got %+v", r)
	}

	// 3. Verifier fallback selection for a reported ML task must reject Anthropic candidate (even with matching family).
	ls.mu.Lock()
	editMemberFixtureLocked(ls, v.Name, func(m *MemberRecord) {
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
	})
	ls.mu.Unlock()
	ls.mu.RLock()
	same, next := h.mgr.selectFallbackCandidatesLocked(ls, ls.aggregate.Member(v.Name), "t_ml", "b1", CostTierComplex, []lsclient.ModelInfo{
		{ModelEnum: "claude-opus-4-6", Label: "Claude Opus 4.6", AliasHints: []string{"opus-high"}, BucketID: "b2", QuotaKnown: true, QuotaPct: 100},
	}, now)
	ls.mu.RUnlock()
	if same != nil || next != nil {
		t.Fatalf("expected verifier ML fallback to skip Anthropic candidate, got same=%+v next=%+v", same, next)
	}
}

func TestEligibilityTaper_GhostRestartStrandedRecoverySkipProhibited(t *testing.T) {
	now := time.Now().UTC()
	h, sw, ls := newMLTaperTestSwarm(t, "recovery-skip")
	wBad := sw.spawn("w-bad", RoleWorker, "gpt-6-1-terra", parked)
	wGhost := sw.spawn("w-ghost", RoleWorker, "gpt-6-1-terra", parked)
	wGood := sw.spawn("w-good", RoleWorker, "gpt-6-3-astra", parked)
	sw.task("t_bad", "Train pytorch model A", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"train/a.go"} })
	sw.claim("t_bad", wBad.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })
	sw.task("t_good", "Train pytorch model B", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"train/b.go"} })
	sw.claim("t_good", wGood.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })

	ls.mu.Lock()
	setMemberAnthropicLocked(ls, wBad.Name)
	setMemberAnthropicLocked(ls, wGhost.Name)
	editMemberFixtureLocked(ls, wBad.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.StartParked = false
		m.PendingWakeSeq = 99
		m.LastReadSeq = 1
		m.LastWokenSeq = 1
	})
	editMemberFixtureLocked(ls, wGhost.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.PendingWakeSeq = 0
	})
	editMemberFixtureLocked(ls, wGood.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.StartParked = false
	})
	ls.mu.Unlock()

	// 1. quota_ghost_recovery: stale policySHA & prohibited member wakes skipped; ghost recovery blocked.
	if h.mgr.dispatchQuotaResetWake(recoveryMemberCandidate{
		swarmID: sw.id, memberName: wGood.Name, convID: wGood.ConversationID,
		modelEnum: "gpt-6-3-astra", policySHA: "stale-sha", activeTasks: []string{"t_good"},
	}, 1, now) {
		t.Fatal("dispatchQuotaResetWake accepted stale policySHA")
	}
	if h.mgr.dispatchQuotaResetWake(recoveryMemberCandidate{
		swarmID: sw.id, memberName: wBad.Name, convID: wBad.ConversationID,
		modelEnum: "gpt-6-1-terra", // stale allowed snapshot vs live prohibited model
		policySHA: modelguide.EligibilityPolicySHA(), activeTasks: []string{"t_bad"},
	}, 1, now) {
		t.Fatal("dispatchQuotaResetWake replayed stale modelEnum for prohibited live member")
	}
	if h.mgr.dispatchTransportRetryWake(recoveryMemberCandidate{
		swarmID: sw.id, memberName: wBad.Name, convID: wBad.ConversationID,
		modelEnum: "gpt-6-1-terra", policySHA: modelguide.EligibilityPolicySHA(), activeTasks: []string{"t_bad"},
	}, 1) {
		t.Fatal("dispatchTransportRetryWake scheduled wake for prohibited live member")
	}
	if h.mgr.recoverGhostWorkingLocalMember(sw.id, wGhost.Name, wGhost.ConversationID, "IDLE", now) {
		t.Fatal("recoverGhostWorkingLocalMember recovered prohibited ghost-working member")
	}
	ls.mu.RLock()
	if got := ls.aggregate.Member(wGhost.Name).State; got != MemberStateWorking {
		ls.mu.RUnlock()
		t.Fatalf("prohibited ghost member transitioned to %s", got)
	}
	ls.mu.RUnlock()

	// 2. stranded_recovery: FlushPendingMemberWake & collectMissedWorkerWakesLocked skip prohibited member.
	if h.mgr.FlushPendingMemberWake(wBad.ConversationID) {
		t.Fatal("FlushPendingMemberWake scheduled wake for prohibited member")
	}
	ls.mu.RLock()
	missed := h.mgr.collectMissedWorkerWakesLocked(ls)
	ls.mu.RUnlock()
	if slices.ContainsFunc(missed, func(wk wakeRequest) bool { return wk.memberName == wBad.Name }) {
		t.Fatalf("collectMissedWorkerWakesLocked included prohibited member: %+v", missed)
	}

	// 3. restart_recovery: ReconcileRestartedSwarms skips prohibited w-bad (both pre-existing pending & active),
	// while still waking eligible w-good.
	sum := h.mgr.ReconcileRestartedSwarms()
	if sum.LocalMembers != 1 {
		t.Fatalf("expected exactly 1 eligible local member reconciled on restart, got %+v", sum)
	}
	if memberHasQueuedOrSentWake(h, sw.id, wBad.Name, wBad.ConversationID) {
		t.Fatal("ReconcileRestartedSwarms scheduled or sent wake for prohibited member")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for !memberHasQueuedOrSentWake(h, sw.id, wGood.Name, wGood.ConversationID) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !memberHasQueuedOrSentWake(h, sw.id, wGood.Name, wGood.ConversationID) {
		t.Fatal("ReconcileRestartedSwarms failed to schedule or send wake for eligible member")
	}

	// 4. Prohibited coordinator escalation wake skipped in escalateWorkerTransportFailure.
	ls.mu.Lock()
	setMemberAnthropicLocked(ls, RoleCoordinator)
	ls.mu.Unlock()
	_ = h.mgr.escalateWorkerTransportFailure(recoveryMemberCandidate{
		swarmID: sw.id, memberName: wBad.Name, convID: wBad.ConversationID,
		coordConvID: sw.coordConv, coordModelEnum: "gpt-6-3-astra",
		policySHA: modelguide.EligibilityPolicySHA(), activeTasks: []string{"t_bad"},
	}, "eof", now)
	if memberHasQueuedOrSentWake(h, sw.id, RoleCoordinator, sw.coordConv) {
		t.Fatal("escalateWorkerTransportFailure scheduled or sent wake for prohibited coordinator")
	}

	// 5. Verify zero fake-LS SendUserCascadeMessage deliveries went to prohibited members.
	for _, cid := range []string{wBad.ConversationID, wGhost.ConversationID} {
		if sent := h.ls.sentFor(cid); len(sent) != 0 {
			var parts []string
			for _, s := range sent {
				parts = append(parts, s.PlanModel)
			}
			t.Fatalf("prohibited member %s received unexpected sends: %s", cid, strings.Join(parts, ","))
		}
	}
}
