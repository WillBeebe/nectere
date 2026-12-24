package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evapply "github.com/WillBeebe/eventum/adapter/vestigium/apply"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

// Stop at the first port call so tests control exactly when a pass completes.
type blockingReviewPort struct {
	evnectere.ReviewPort
	calls chan chan struct{}
}

func (p *blockingReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	release := make(chan struct{})
	select {
	case p.calls <- release:
		select {
		case <-release:
			return evnectere.ReviewPortCapabilities{}, errors.New("not found")
		case <-ctx.Done():
		}
	case <-ctx.Done():
	}
	return evnectere.ReviewPortCapabilities{}, ctx.Err()
}

func TestEventumLoopCoalescesAndStops(t *testing.T) {
	port := &blockingReviewPort{calls: make(chan chan struct{})}
	r, err := newEventumReviewReconciler(eventumReviewConfig{DataDir: t.TempDir(), Port: port, SweepInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Stop()
	waitCall := func() chan struct{} {
		t.Helper()
		select {
		case release := <-port.calls:
			return release
		case <-time.After(3 * time.Second):
			t.Fatal("no prompt review pass")
			return nil
		}
	}
	r.NotifySwarm("swm-test")
	r.Start()
	r.Start()
	first := waitCall()
	for range 100 {
		r.NotifySwarm(" swm-test ")
	}
	r.mu.Lock()
	queued := len(r.pending)
	r.mu.Unlock()
	if queued != 1 {
		t.Fatalf("queued %d swarms, want one", queued)
	}
	close(first)
	waitCall() // Leave the follow-up blocked; Stop must cancel it and join.
	stopped := make(chan struct{})
	go func() { r.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not cancel the in-flight review")
	}
	r.NotifySwarm("late")
	r.Start()
	if len(r.pending) != 0 {
		t.Fatal("notification accepted after Stop")
	}
}

func TestEventumLoopPeriodicSweep(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	r, err := newEventumReviewReconciler(eventumReviewConfig{DataDir: dir, Port: &blockingReviewPort{}, SweepInterval: 10 * time.Millisecond, SwarmMgr: mgr})
	if err != nil {
		t.Fatal(err)
	}
	r.lastLoggedAttention["inactive"] = 1
	r.Start()
	defer r.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for {
		r.lastAttMu.Lock()
		_, present := r.lastLoggedAttention["inactive"]
		r.lastAttMu.Unlock()
		if !present {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("inactive swarm was never swept")
		}
		time.Sleep(time.Millisecond)
	}
}

type fixedProvClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixedProvClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now.UTC()
}

func (c *fixedProvClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d).UTC()
}

type faultPointFunc func(ctx context.Context, point contract.FaultPoint) error

func (f faultPointFunc) OnFaultPoint(ctx context.Context, point contract.FaultPoint) error {
	return f(ctx, point)
}

type provTestFixture struct {
	dir     string
	mgr     *swarm.Manager
	swarmID string
	coord   string
	worker  string
	verif   string
}

func setupProvenanceSwarmFixture(t *testing.T, now time.Time) *provTestFixture {
	t.Helper()
	t.Setenv(swarm.EnvGuidedReview, "")
	dir := t.TempDir()
	fakeLS := newRecordingWakeLS()
	mgr, err := swarm.NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	t.Cleanup(mgr.Close)

	ctx := context.Background()
	coordConv := "conv-prov-coord"
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Provenance Recheck Test",
		GoalPurpose:       "Test Vestigium -> Eventum -> Nectere selective recheck",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	wMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Model:        "pro",
		Brief:        "provenance test worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember worker: %v", err)
	}
	vMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Model:        "opus-high",
		Brief:        "provenance test verifier",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember verifier: %v", err)
	}
	return &provTestFixture{
		dir:     dir,
		mgr:     mgr,
		swarmID: snap.SwarmID,
		coord:   coordConv,
		worker:  wMem.ConversationID,
		verif:   vMem.ConversationID,
	}
}

func (f *provTestFixture) settleTask(t *testing.T, name, content string, bindTargetClaim, bindRepairKey string) *swarm.TaskRecord {
	t.Helper()
	if _, err := f.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            f.swarmID,
		CallerConvID:       f.coord,
		Name:               name,
		Purpose:            "Deliver " + name,
		AcceptanceCriteria: "Accepted",
		Witnesses:          []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask(%s): %v", name, err)
	}
	if bindTargetClaim != "" {
		if _, err := f.mgr.BindTaskRecheckTarget(f.swarmID, name, bindTargetClaim, bindRepairKey); err != nil {
			t.Fatalf("BindTaskRecheckTarget(%s): %v", name, err)
		}
	}
	if _, err := f.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      f.swarmID,
		CallerConvID: f.worker,
		TaskName:     name,
	}); err != nil {
		t.Fatalf("ClaimTask(%s): %v", name, err)
	}
	if _, err := f.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      f.swarmID,
		CallerConvID: f.worker,
		TaskName:     name,
		Content:      content,
		Summary:      "Completed " + name,
		Outcome:      nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(%s): %v", name, err)
	}
	if _, err := f.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID:      f.swarmID,
		CallerConvID: f.verif,
		TaskName:     name,
		Assessment:   "Verified " + name,
	}); err != nil {
		t.Fatalf("WitnessReview(%s): %v", name, err)
	}
	snap, ok := f.mgr.GetSwarm(f.swarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) missing", f.swarmID)
	}
	rec := snap.Tasks[name]
	if rec == nil || rec.Status != swarm.TaskStatusAccepted {
		t.Fatalf("task %s status = %v, want accepted", name, rec)
	}
	return rec
}

func seedProvenanceGraphClaims(t *testing.T, graphPath string, now time.Time, upTask, downTask *swarm.TaskRecord, capSHA, method string) (upClaimID, downClaimID string) {
	t.Helper()
	upClaimID = provenance.ClaimID(upTask.TaskID)
	downClaimID = provenance.ClaimID(downTask.TaskID)
	mkStmt := func(rec *swarm.TaskRecord) string {
		var pins []string
		if rec.Result != nil {
			for _, a := range rec.Result.Artifacts {
				pins = append(pins, nex.Hash(a))
			}
		}
		raw, err := json.Marshal(provenance.HandoffEvidence{
			TaskID:       rec.TaskID,
			TaskName:     rec.Name,
			ResultHash:   rec.ResultHash,
			ProtocolID:   rec.ProtocolID,
			Head:         rec.ProtocolHead,
			Generation:   rec.Generation,
			ArtifactPins: pins,
			InputsHash:   vestigium.DigestString("inputs-" + rec.Name),
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	if err := os.Remove(graphPath); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
		if _, err := g.Add(vestigium.ClaimInput{
			ID:                 upClaimID,
			Statement:          mkStmt(upTask),
			EvidenceSHA256:     upTask.ResultHash,
			Author:             "nectere/nexum",
			Confidence:         1,
			Expiry:             now.Add(24 * time.Hour),
			CapsuleSHA256:      capSHA,
			VerificationMethod: method,
		}, now); err != nil {
			return err
		}
		_, err := g.Add(vestigium.ClaimInput{
			ID:                 downClaimID,
			Statement:          mkStmt(downTask),
			EvidenceSHA256:     downTask.ResultHash,
			Author:             "nectere/nexum",
			Dependencies:       []string{upClaimID},
			Confidence:         1,
			Expiry:             now.Add(24 * time.Hour),
			CapsuleSHA256:      capSHA,
			VerificationMethod: method,
		}, now)
		return err
	}); err != nil {
		t.Fatalf("seed vestigium graph: %v", err)
	}
	return upClaimID, downClaimID
}

func TestEventumProvenanceReconciler_AutoVerifyInPlaceCASAndIdempotency(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 20, 30, 0, 0, time.UTC)
	clk := &fixedProvClock{now: t0}
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "upstream-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "downstream-v1", "", "")

	target, ok := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	if !ok {
		t.Fatal("ProvenanceGraphTarget missing")
	}
	capSHA := vestigium.DigestString("capsule-auto-v1")
	upClaimID, downClaimID := seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, capSHA, "provenance")

	// Revise upstream claim so downstream claim becomes stale while upstream stays fresh.
	clk.Advance(time.Minute)
	revisedUp := vestigium.DigestString("upstream-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revisedUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	clk.Advance(time.Minute)
	recheckedSHA := vestigium.DigestString("buildbroker-recheck-v2")
	var verifyCalls atomic.Int32
	rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir:       fix.dir,
		Clock:         clk,
		SweepInterval: time.Hour,
		SwarmMgr:      fix.mgr,
		AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
			verifyCalls.Add(1)
			if ref.TaskName != "down_task" {
				return provenanceAutoVerifyResult{}, nil
			}
			return provenanceAutoVerifyResult{
				Verified:           true,
				EvidenceSHA256:     recheckedSHA,
				VerificationMethod: "provenance",
				CompletedAt:        clk.Now(),
				ReceiptRef:         "buildbroker:auto-v2",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("newEventumProvenanceReconciler: %v", err)
	}
	defer rec.Stop()

	rep, err := rec.ReconcileSwarm(context.Background(), fix.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm: %v", err)
	}
	if rep.Applied != 1 || rep.Quarantined != 0 || rep.Unknown != 0 {
		t.Fatalf("unexpected report: %+v", rep)
	}

	g, err := vestigium.Load(target.GraphPath)
	if err != nil {
		t.Fatal(err)
	}
	if g.Len() != 2 {
		t.Fatalf("graph len = %d, want 2 (strictly in-place revision)", g.Len())
	}
	got, ok := g.Get(downClaimID)
	if !ok {
		t.Fatal("missing revised downstream claim")
	}
	if got.Revision != 2 || got.Stale || got.EvidenceSHA256 != recheckedSHA {
		t.Fatalf("revised claim = (rev=%d stale=%v sha=%s), want (rev=2 stale=false sha=%s)", got.Revision, got.Stale, got.EvidenceSHA256, recheckedSHA)
	}
	if got.CapsuleSHA256 != capSHA || got.VerificationMethod != "provenance" {
		t.Fatalf("native fields lost on in-place revision: capsule=%q method=%q", got.CapsuleSHA256, got.VerificationMethod)
	}
	ev, err := provenance.ParseHandoffEvidence(got.Statement)
	if err != nil {
		t.Fatalf("ParseHandoffEvidence: %v", err)
	}
	if ev.TaskID != downTask.TaskID || ev.ResultHash != recheckedSHA || len(ev.ArtifactPins) == 0 {
		t.Fatalf("in-place statement corrupted: %+v", ev)
	}

	// Second reconcile pass must be a clean idempotent no-op.
	rep2, err := rec.ReconcileSwarm(context.Background(), fix.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm(idempotent): %v", err)
	}
	if rep2.Applied != 0 || rep2.AffectedClaims != 0 {
		t.Fatalf("second reconcile pass not idempotent: %+v", rep2)
	}
	if verifyCalls.Load() != 1 {
		t.Fatalf("AutoVerify calls = %d, want 1", verifyCalls.Load())
	}
}

func TestEventumProvenanceReconciler_CrashRecoveryOnBothSidesOfVisibilityPoint(t *testing.T) {
	for _, tc := range []struct {
		name              string
		faultPoint        contract.FaultPoint
		wantPreCrashRev   uint64
		wantPreCrashStale bool
		wantRecApplied    int
		wantRecPostimage  int
	}{
		{
			name:              "crash_before_graph_commit_retries_once",
			faultPoint:        contract.FaultBeforeGraphCommit,
			wantPreCrashRev:   1,
			wantPreCrashStale: true,
			wantRecApplied:    1,
			wantRecPostimage:  0,
		},
		{
			name:              "crash_after_graph_commit_observes_postimage_without_double_revision",
			faultPoint:        contract.FaultAfterGraphCommit,
			wantPreCrashRev:   2,
			wantPreCrashStale: false,
			wantRecApplied:    0,
			wantRecPostimage:  1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Date(2026, 12, 23, 20, 40, 0, 0, time.UTC)
			clk := &fixedProvClock{now: t0}
			fix := setupProvenanceSwarmFixture(t, t0)

			upTask := fix.settleTask(t, "up_task", "up-v1", "", "")
			downTask := fix.settleTask(t, "down_task", "down-v1", "", "")
			target, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
			upClaimID, downClaimID := seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-crash"), "byte")

			clk.Advance(time.Minute)
			revUp := vestigium.DigestString("up-v2")
			if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
				_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
				return err
			}); err != nil {
				t.Fatal(err)
			}

			clk.Advance(time.Minute)
			dbPath := filepath.Join(t.TempDir(), "provenance_crash.db")
			recheckSHA := vestigium.DigestString("recheck-crash-v2")
			crashErr := errors.New("simulated crash at " + string(tc.faultPoint))

			recCrash, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DBPath:        dbPath,
				Clock:         clk,
				SweepInterval: time.Hour,
				SwarmMgr:      fix.mgr,
				Faults: faultPointFunc(func(_ context.Context, pt contract.FaultPoint) error {
					if pt == tc.faultPoint {
						return crashErr
					}
					return nil
				}),
				AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
					return provenanceAutoVerifyResult{
						Verified:       true,
						EvidenceSHA256: recheckSHA,
						CompletedAt:    clk.Now(),
						ReceiptRef:     "buildbroker:crash-test",
					}, nil
				},
			})
			if err != nil {
				t.Fatalf("newEventumProvenanceReconciler(crash): %v", err)
			}
			_, err = recCrash.ReconcileSwarm(context.Background(), fix.swarmID)
			if err == nil || !strings.Contains(err.Error(), "simulated crash") {
				t.Fatalf("expected simulated crash at %s, got %v", tc.faultPoint, err)
			}
			recCrash.Stop()

			// Inspect exact visibility invariant immediately after interruption.
			gMid, err := vestigium.Load(target.GraphPath)
			if err != nil {
				t.Fatal(err)
			}
			cMid, _ := gMid.Get(downClaimID)
			if cMid.Revision != tc.wantPreCrashRev || cMid.Stale != tc.wantPreCrashStale {
				t.Fatalf("post-crash visibility mismatch: rev=%d stale=%v, want rev=%d stale=%v",
					cMid.Revision, cMid.Stale, tc.wantPreCrashRev, tc.wantPreCrashStale)
			}

			// Verify durable SQLite intent persisted unresolved across restart.
			stCheck, err := evapply.OpenSQLite(context.Background(), dbPath, evapply.SQLiteOptions{Clock: clk, ReadOnly: true})
			if err != nil {
				t.Fatalf("OpenSQLite(readonly): %v", err)
			}
			unresolved, err := stCheck.UnresolvedApplyIntentCount(context.Background(), defaultProvenanceNamespace, sanitizeProvenanceGraphID(fix.swarmID))
			_ = stCheck.Close()
			if err != nil || unresolved != 1 {
				t.Fatalf("unresolved intents after crash = (%d, %v), want 1", unresolved, err)
			}

			// Restart reconciler cleanly (no crash hook) and verify one consistent recovered result.
			clk.Advance(10 * time.Second)
			var rescanStatuses []contract.ApplyStatus
			recRecover, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DBPath:        dbPath,
				Clock:         clk,
				SweepInterval: time.Hour,
				SwarmMgr:      fix.mgr,
				OnRescan: func(_ string, out contract.ApplyOutcome) {
					rescanStatuses = append(rescanStatuses, out.Status)
				},
			})
			if err != nil {
				t.Fatalf("newEventumProvenanceReconciler(recover): %v", err)
			}
			defer recRecover.Stop()

			rep, err := recRecover.ReconcileSwarm(context.Background(), fix.swarmID)
			if err != nil {
				t.Fatalf("ReconcileSwarm(recover): %v", err)
			}
			if rep.RecoveredApplied != tc.wantRecApplied || rep.RecoveredPostimage != tc.wantRecPostimage || rep.Applied != 0 {
				t.Fatalf("recovery report = %+v, want recApplied=%d recPostimage=%d applied=0",
					rep, tc.wantRecApplied, tc.wantRecPostimage)
			}

			gFinal, err := vestigium.Load(target.GraphPath)
			if err != nil {
				t.Fatal(err)
			}
			cFinal, _ := gFinal.Get(downClaimID)
			if cFinal.Revision != 2 || cFinal.Stale || cFinal.EvidenceSHA256 != recheckSHA {
				t.Fatalf("recovered claim = (rev=%d stale=%v sha=%s), want (rev=2 stale=false sha=%s)",
					cFinal.Revision, cFinal.Stale, cFinal.EvidenceSHA256, recheckSHA)
			}

			// Confirm unresolved intents drained to 0 and a follow-up reconcile is strictly a no-op.
			nLeft, err := recRecover.store.UnresolvedApplyIntentCount(context.Background(), defaultProvenanceNamespace, sanitizeProvenanceGraphID(fix.swarmID))
			if err != nil || nLeft != 0 {
				t.Fatalf("unresolved intents after recovery = (%d, %v), want 0", nLeft, err)
			}
			repNext, err := recRecover.ReconcileSwarm(context.Background(), fix.swarmID)
			if err != nil || repNext.Applied != 0 || repNext.RecoveredApplied != 0 || repNext.RecoveredPostimage != 0 {
				t.Fatalf("post-recovery pass not idempotent: (%+v, %v)", repNext, err)
			}
			if len(rescanStatuses) == 0 {
				t.Fatal("expected OnRescan notification during recovery")
			}
		})
	}
}

func TestEventumProvenanceReconciler_LLMRecheckCandidateInPlaceAndRevocationAttention(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 21, 0, 0, 0, time.UTC)
	clk := &fixedProvClock{now: t0}
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "up-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "down-v1", "", "")
	revokedTask := fix.settleTask(t, "revoked_task", "revoked-v1", "", "")

	target, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	upClaimID, downClaimID := seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-llm"), "behavioral")
	revokedClaimID := provenance.ClaimID(revokedTask.TaskID)

	// Add revoked_task claim and mark it revoked; revise up_task to make down_task stale.
	clk.Advance(time.Minute)
	revUp := vestigium.DigestString("up-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		if _, err := g.Add(vestigium.ClaimInput{
			ID:               revokedClaimID,
			Statement:        "revoked claim",
			EvidenceSHA256:   revokedTask.ResultHash,
			Author:           "nectere/nexum",
			Confidence:       1,
			Expiry:           t0.Add(24 * time.Hour),
			Revoked:          true,
			RevocationReason: "compromised_signer_key",
		}, clk.Now()); err != nil {
			return err
		}
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Complete an LLM rework task bound in-place to downClaimID with explicit RecheckRepairKey.
	repairKey := strings.Repeat("c", 64)
	reworkRec := fix.settleTask(t, "recheck_down", "down-reworked-v2", downClaimID, repairKey)

	// Re-seed clean 3-claim graph (removing any pre-w3f direct projectHandoff entry for recheck_down)
	// so we validate eventumProvenanceReconciler strictly revises downClaimID in place.
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	recheckClaimID := provenance.ClaimID(reworkRec.TaskID)
	if gCheck, err := vestigium.Load(target.GraphPath); err == nil {
		if _, hasOrphan := gCheck.Get(recheckClaimID); hasOrphan {
			// Rebuild the 3-claim graph without the pre-w3f orphan entry to test reconciler isolation.
			seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-llm"), "behavioral")
			if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
				if _, err := g.Add(vestigium.ClaimInput{
					ID:               revokedClaimID,
					Statement:        "revoked claim",
					EvidenceSHA256:   revokedTask.ResultHash,
					Author:           "nectere/nexum",
					Confidence:       1,
					Expiry:           t0.Add(24 * time.Hour),
					Revoked:          true,
					RevocationReason: "compromised_signer_key",
				}, clk.Now()); err != nil {
					return err
				}
				_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
				return err
			}); err != nil {
				t.Fatal(err)
			}
		}
	}

	clk.Advance(time.Minute)
	rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir:       fix.dir,
		Clock:         clk,
		SweepInterval: time.Hour,
		SwarmMgr:      fix.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumProvenanceReconciler: %v", err)
	}
	defer rec.Stop()

	// Verify live hook registration wakes reconciler when Manager.NotifyProvenanceEvent fires.
	doneWake := make(chan struct{}, 1)
	rec.onRescanHook = func(_ string, out contract.ApplyOutcome) {
		if out.Status == contract.ApplyApplied {
			select {
			case doneWake <- struct{}{}:
			default:
			}
		}
	}
	rec.Start()
	fix.mgr.NotifyProvenanceEvent(fix.swarmID)
	select {
	case <-doneWake:
	case <-time.After(5 * time.Second):
		t.Fatal("eventumProvenanceReconciler did not wake on Manager.NotifyProvenanceEvent")
	}
	rec.Stop()

	gAfter, err := vestigium.Load(target.GraphPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, orphan := gAfter.Get(recheckClaimID); orphan {
		t.Fatalf("orphan claim %q created for rework task", recheckClaimID)
	}
	downAfter, ok := gAfter.Get(downClaimID)
	if !ok || downAfter.Revision != 2 || downAfter.Stale || downAfter.EvidenceSHA256 != reworkRec.ResultHash {
		t.Fatalf("down_task not revised in place via LLM recheck candidate: %+v (want rev=2 stale=false sha=%s)", downAfter, reworkRec.ResultHash)
	}
	revAfter, ok := gAfter.Get(revokedClaimID)
	if !ok || !revAfter.Revoked {
		t.Fatalf("revoked claim was unexpectedly modified or unrevoked: %+v", revAfter)
	}

	// Verify dedicated Kind="eventum_provenance_drift" attention surfaced on terminal accepted revoked_task.
	snap, _ := fix.mgr.GetSwarm(fix.swarmID)
	foundDrift := false
	for _, att := range snap.Attention {
		if att.Kind == swarm.ProvenanceDriftAttentionKind && att.TaskName == "revoked_task" && att.Pending {
			foundDrift = true
			break
		}
	}
	if !foundDrift {
		t.Fatalf("expected %q attention on terminal accepted revoked_task, got %+v", swarm.ProvenanceDriftAttentionKind, snap.Attention)
	}
}
