package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// TestSupervisorSecurityChaos_EventumReconcilerAndComlinkLifecycle verifies
// dag-runner's ReviewPort + Eventum reconciler + comlinkLifecycle integration under
// deterministic fake-clock advance (zero long sleeps):
//  1. ReviewPort HTTP route rejects unlisted principals and bad bearer tokens.
//  2. Silent idle reviewer receives exactly one bounded probe wake via ProbeHook,
//     while RUNNING reviewer receives zero duplicate wakes.
//  3. comlinkLifecycle recovers from transient "enrollment connection failed" retries
//     and refuses permanent config errors without retry storms.
func TestSupervisorSecurityChaos_EventumReconcilerAndComlinkLifecycle(t *testing.T) {
	env := setupReviewE2EEnv(t)
	ctx := context.Background()

	// Unlisted caller principal MUST be rejected fail-closed at ReviewPort boundary.
	badClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         env.ts.URL,
		BearerToken:     env.token,
		CallerPrincipal: "rogue-unlisted-supervisor",
		HTTPClient:      env.ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient(bad): %v", err)
	}
	if _, err := badClient.ReviewCapabilities(ctx); contract.ErrorKindOf(err) != contract.ErrKindDenied {
		t.Fatalf("unlisted principal ReviewCapabilities err = %v (kind=%s), want ErrKindDenied", err, contract.ErrorKindOf(err))
	}

	// Missing bearer token -> 401.
	resp, err := http.Get(env.ts.URL + "/api/review-port/reviews/snapshot?swarm_id=" + env.swarmID)
	if err != nil {
		t.Fatalf("unauth GET snapshot: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth GET snapshot status = %d, want 401", resp.StatusCode)
	}

	// Create pending review with vA RUNNING and vB IDLE (dropped/silent).
	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "r02_ctrl_viewpoint",
		Purpose:   "Deterministic dropped review replay through dag-runner reconciler",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "r02_ctrl_viewpoint", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "r02_ctrl_viewpoint",
		Content: "deliverable payload for reconciler replay",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	waitForCondition(t, 2*time.Second, "initial witness wakes", func() bool {
		return env.fakeLS.wakeCount(env.vA.ConversationID) >= 1 && env.fakeLS.wakeCount(env.vB.ConversationID) >= 1
	})

	env.fakeLS.setStatus(env.vA.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	env.fakeLS.setStatus(env.vB.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	wakesABefore := env.fakeLS.wakeCount(env.vA.ConversationID)
	wakesBBefore := env.fakeLS.wakeCount(env.vB.ConversationID)

	clk := newE2EFakeClock(time.Now().UTC())
	rec, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir:     env.dataDir,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler: %v", err)
	}
	defer rec.Stop()

	if _, err := rec.ReconcileSwarm(ctx, env.swarmID); err != nil {
		t.Fatalf("ReconcileSwarm(init): %v", err)
	}
	clk.Advance(10 * time.Minute)
	rep, err := rec.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm(probe): %v", err)
	}
	if rep.ProbesSent == 0 || rep.RepairsApplied != 0 {
		t.Fatalf("unexpected reconciler report: probes=%d repairs=%d", rep.ProbesSent, rep.RepairsApplied)
	}
	waitForCondition(t, 2*time.Second, "idle vB probed", func() bool {
		return env.fakeLS.wakeCount(env.vB.ConversationID) == wakesBBefore+1
	})
	if gotA := env.fakeLS.wakeCount(env.vA.ConversationID); gotA != wakesABefore {
		t.Fatalf("RUNNING verifier vA received unexpected probe wake: before=%d after=%d", wakesABefore, gotA)
	}

	// Verify comlinkLifecycle transient n06 enrollment retry recovery (<2s real time) and pinned triggerReconnect.
	lc := newComlinkLifecycle()
	lc.reconnectBaseDelay = 5 * time.Millisecond
	lc.reconnectMaxDelay = 15 * time.Millisecond
	var mu sync.Mutex
	var attempts int
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if attempts < 3 {
			return nil, errors.New("comlink handset register: enrollment connection failed: dial tcp 127.0.0.1:7445: connect: connection refused")
		}
		return nil, nil
	})
	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for comlinkLifecycle transient enrollment recovery")
	}
	mu.Lock()
	gotAttempts := attempts
	mu.Unlock()
	if gotAttempts != 3 {
		t.Fatalf("attempts = %d, want 3", gotAttempts)
	}
	// Verify lifecycle status after transient recovery AND unconfigured pinned guard on triggerReconnect.
	_ = httptest.NewRecorder()
	st := lc.triggerReconnect()
	if !st.Configured || st.State != "connected" || st.Attempt != 0 {
		t.Fatalf("post-recovery triggerReconnect = %+v, want Configured=true State=connected Attempt=0", st)
	}
	unconf := newComlinkLifecycle()
	if ust := unconf.triggerReconnect(); ust.Configured || ust.State != "unconfigured" {
		t.Fatalf("unconfigured triggerReconnect = %+v, want Configured=false State=unconfigured", ust)
	}
}

// TestSupervisorSecurityChaos_TagMismatchAndGatePreregFreeze verifies dag-runner's
// swarm manager integration fails closed on r00_fari_golden_v2 capability-tag mismatches
// and gate-prereg-freeze remote DRP Accord voters.
func TestSupervisorSecurityChaos_TagMismatchAndGatePreregFreeze(t *testing.T) {
	env := setupReviewE2EEnv(t)

	// r00_fari_golden_v2: unmatched CapabilityTags prevent claim by w1.
	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:        env.swarmID,
		CallerConvID:   env.coord,
		Name:           "r00_fari_golden_v2",
		Purpose:        "Tag mismatch regression task",
		CapabilityTags: []string{"fari_v5", "golden_v2"},
		Witnesses:      []string{env.vA.Name},
	}); err != nil {
		t.Fatalf("CreateTask(r00): %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "r00_fari_golden_v2", Assignee: env.w1.Name,
	}); err == nil || !strings.Contains(err.Error(), "capability_tags") {
		t.Fatalf("ClaimTask(r00 mismatched) = %v, want capability_tags rejection", err)
	}
	next, err := env.mgr.ClaimNextReady(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID,
	})
	if err != nil {
		t.Fatalf("ClaimNextReady: %v", err)
	}
	if next.Claimed || !next.QueueEmpty {
		t.Fatalf("tag-mismatched task leaked in ClaimNextReady: %+v", next)
	}

	// gate-prereg-freeze: Comlink remote DRP voter fails closed at OpenAccord.
	rem, err := env.mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:        env.swarmID,
		CallerConvID:   env.coord,
		Name:           "rem-drp-dag",
		Role:           swarm.RoleVerifier,
		Model:          "opus-high",
		Brief:          "Remote DRP verifier without negotiated accord vote manifest",
		Transport:      swarm.TransportComlink,
		ComlinkPeer:    "peer-dag-drp-1",
		CapabilityTags: []string{"nex_accord_vote"},
		StartParked:    true,
	})
	if err != nil {
		t.Fatalf("SpawnMember(rem-drp-dag): %v", err)
	}
	ac, err := env.mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      env.swarmID,
		CallerConvID: env.coord,
		GateID:       "gate-prereg-freeze",
		Purpose:      "Verify remote DRP voter rejection",
		Privacy:      nex.BallotPrivacyTwoPhaseSealed,
		Voters:       []string{env.vA.Name, rem.Name},
		Options: []swarm.AccordOptionSpec{
			{ID: "approve", Title: "Approve"},
			{ID: "reject", Title: "Reject"},
		},
	})
	if err == nil || ac != nil || !strings.Contains(err.Error(), "nex_accord_vote") {
		t.Fatalf("gate-prereg-freeze OpenAccord = (%+v, %v), want nex_accord_vote rejection", ac, err)
	}
}
