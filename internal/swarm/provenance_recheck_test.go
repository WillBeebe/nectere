package swarm

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

func TestProvenanceEventHookRegistrationAndNotification(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

	var (
		mu   sync.Mutex
		seen []string
	)
	h.mgr.SetOnProvenanceEvent(func(swarmID string) {
		mu.Lock()
		seen = append(seen, swarmID)
		mu.Unlock()
	})
	h.mgr.NotifyProvenanceEvent("  swm-alpha  ")
	h.mgr.NotifyProvenanceEvent("")
	h.mgr.SetOnProvenanceEvent(nil)
	h.mgr.NotifyProvenanceEvent("swm-after-clear")

	mu.Lock()
	defer mu.Unlock()
	wantEq(t, len(seen), 1, "expected exactly one provenance hook notification")
	wantEq(t, seen[0], "swm-alpha", "trimmed swarmID notification")
}

func TestSurfaceProvenanceAttention_AcceptsTerminalAcceptedTasksAndDeduplicates(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 23, 20, 10, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

	f := h.initSwarm("coord-prov-att", "SurfaceProvenanceAttention", "Verify provenance drift attention on terminal accepted tasks", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)

	f.task("t_settled", "Settled task subject to drift", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
	f.claim("t_settled", w1.Name)
	f.report("w1", "t_settled", "deliverable-settled-v1")
	f.review(v1.ConversationID, "t_settled", false, "verified clean")

	st := f.state()
	rec := st.Tasks["t_settled"]
	wantEq(t, rec.Status, TaskStatusAccepted, "task must be terminal TaskStatusAccepted")
	claimID := provenance.ClaimID(rec.TaskID)

	// Verify SurfaceEventumAttention skips terminal TaskStatusAccepted tasks.
	evCount := h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{{
		TaskName:      "t_settled",
		SlotID:        "slot-1",
		Generation:    rec.Generation,
		Epoch:         1,
		State:         "needs_attention",
		BlockedReason: "should be ignored for terminal task",
	}})
	wantEq(t, evCount, 0, "SurfaceEventumAttention must ignore terminal TaskStatusAccepted tasks")

	// SurfaceProvenanceAttention must accept terminal TaskStatusAccepted tasks, even when matched by ClaimID alone.
	repairKey := strings.Repeat("a", 64)
	item := ProvenanceAttentionItem{
		ClaimID:    claimID,
		RepairKey:  repairKey,
		Reason:     "claim_revoked",
		Severity:   "quarantined",
		Summary:    "Upstream dependency revoked; selective recheck quarantined",
		NextAction: "Inspect revocation record and schedule rework task.",
	}
	got := h.mgr.SurfaceProvenanceAttention(h.ctx, f.id, []ProvenanceAttentionItem{item})
	wantEq(t, got, 1, "SurfaceProvenanceAttention must surface terminal TaskStatusAccepted task")

	// Repeat call with identical item must deduplicate cleanly.
	gotAgain := h.mgr.SurfaceProvenanceAttention(h.ctx, f.id, []ProvenanceAttentionItem{item})
	wantEq(t, gotAgain, 0, "duplicate provenance drift attention must be suppressed")

	// Verify coordinator wake and dedicated Kind="eventum_provenance_drift".
	h.ls.waitSentContains(t, f.coordConv, "EVENTUM PROVENANCE QUARANTINED", 2*time.Second)
	stAfter := f.state()
	found := false
	for _, att := range stAfter.Attention {
		if att.Kind == ProvenanceDriftAttentionKind && att.TaskName == "t_settled" && att.Pending {
			found = true
			break
		}
	}
	wantTrue(t, found, "expected pending AttentionEvent with Kind=%q and TaskName=t_settled, got %+v", ProvenanceDriftAttentionKind, stAfter.Attention)
}

func TestBindTaskRecheckTargetAndInPlaceProjectionAvoidsOrphanClaim(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 23, 20, 20, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

	f := h.initSwarm("coord-recheck", "InPlaceRecheckIdentity", "Preserve original claim identity for recheck rework tasks", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)

	f.task("orig_task", "Original deliverable", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
	f.claim("orig_task", w1.Name)
	f.report("w1", "orig_task", "orig-v1")
	f.review(v1.ConversationID, "orig_task", false, "orig ok")

	origRec := f.state().Tasks["orig_task"]
	wantEq(t, origRec.Status, TaskStatusAccepted, "orig_task accepted")
	origClaimID := provenance.ClaimID(origRec.TaskID)
	repairKey := strings.Repeat("b", 64)

	// Declare LLM rework task targeting origClaimID in place.
	f.task("recheck_orig", "Rework drifted orig_task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
	bound, err := h.mgr.BindTaskRecheckTarget(f.id, "recheck_orig", origClaimID, repairKey)
	noErr(t, err, "BindTaskRecheckTarget")
	wantEq(t, bound.RecheckTargetClaimID, origClaimID, "RecheckTargetClaimID stored")
	wantEq(t, bound.RecheckRepairKey, repairKey, "RecheckRepairKey stored")
	wantTrue(t, IsProvenanceRecheckTask(bound), "IsProvenanceRecheckTask true")

	// Reject malformed identifiers fail-closed.
	if _, err := h.mgr.BindTaskRecheckTarget(f.id, "recheck_orig", "bad claim id", repairKey); err == nil {
		t.Fatal("expected whitespace in recheck_target_claim_id to fail")
	}

	// Settle recheck_orig and verify ProvenanceGraphTarget exposes it as a RecheckCandidate.
	f.claim("recheck_orig", w1.Name)
	f.report("w1", "recheck_orig", "orig-rechecked-v2")
	f.review(v1.ConversationID, "recheck_orig", false, "recheck ok")

	target, ok := h.mgr.ProvenanceGraphTarget(f.id)
	wantTrue(t, ok, "ProvenanceGraphTarget available")
	if _, exists := target.AcceptedTasksByClaimID[origClaimID]; !exists {
		t.Fatalf("missing origClaimID %q in AcceptedTasksByClaimID: %+v", origClaimID, target.AcceptedTasksByClaimID)
	}
	wantEq(t, len(target.RecheckCandidates), 1, "expected 1 settled RecheckCandidate")
	cand := target.RecheckCandidates[0]
	wantEq(t, cand.TaskName, "recheck_orig", "candidate TaskName")
	wantEq(t, cand.RecheckTargetClaimID, origClaimID, "candidate RecheckTargetClaimID")
	wantEq(t, cand.RecheckRepairKey, repairKey, "candidate RecheckRepairKey")

	// Verify ProjectTaskProvenanceHandoff skips orphan task-<recheckID> node creation and fires onProvenanceEvent.
	ledgerDir := t.TempDir()
	ledger, err := nexumledger.OpenRunLedger(ledgerDir, "recheck-handoff", "purpose", "constraints", "policy", make([]byte, 32))
	noErr(t, err, "OpenRunLedger")
	att, err := ledger.RegisterAndClaimTask("recheck_orig", "rework", "accepted", nil, nil, 0)
	noErr(t, err, "RegisterAndClaimTask")
	fin, err := ledger.CompleteAttempt(att, nex.TaskAccepted, "rechecked-payload", "accepted", nil)
	noErr(t, err, "CompleteAttempt")
	var handoff nex.TaskHandoffV3
	noErr(t, json.Unmarshal(fin.HandoffJSON, &handoff), "unmarshal handoff")

	// Clear any prior vestigium.json from task_settlement's existing pre-w3f projectHandoff
	// so we isolate ProjectTaskProvenanceHandoff's exact SkipGraphRecord behavior.
	graphPath := filepath.Join(target.Dir, "vestigium.json")
	_ = os.Remove(graphPath)

	notified := make(chan string, 2)
	h.mgr.SetOnProvenanceEvent(func(swarmID string) {
		notified <- swarmID
	})
	defer h.mgr.SetOnProvenanceEvent(nil)

	verified := h.mgr.ProjectTaskProvenanceHandoff(f.id, "recheck_orig", handoff, fin.TaskID, nex.Hash(fin.Result))
	wantTrue(t, verified, "ProjectTaskProvenanceHandoff must verify valid handoff")
	select {
	case sid := <-notified:
		wantEq(t, sid, f.id, "onProvenanceEvent must receive swarmID")
	case <-time.After(time.Second):
		t.Fatal("onProvenanceEvent was not triggered")
	}
	if _, statErr := os.Stat(graphPath); !os.IsNotExist(statErr) {
		g, loadErr := vestigium.Load(graphPath)
		if loadErr == nil {
			if _, orphan := g.Get(provenance.ClaimID(fin.TaskID)); orphan {
				t.Fatalf("ProjectTaskProvenanceHandoff created orphan claim %q for recheck task", provenance.ClaimID(fin.TaskID))
			}
		}
		t.Fatalf("expected no vestigium.json write for SkipGraphRecord recheck task, stat err=%v", statErr)
	}
}
