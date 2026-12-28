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

	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/mater/activity"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/vestigium"
)

type recordedWriterOp struct {
	op       string
	scopeKey string
	writerID string
	gen      uint64
	err      error
}

type recordingWriterWakePort struct {
	trigger.WakePort
	mu      sync.Mutex
	ops     []recordedWriterOp
	onFence func(scope trigger.ConsumerScope, expectedGen uint64, writerID string)
}

func (r *recordingWriterWakePort) setOnFence(fn func(scope trigger.ConsumerScope, expectedGen uint64, writerID string)) {
	r.mu.Lock()
	r.onFence = fn
	r.mu.Unlock()
}

func (r *recordingWriterWakePort) FenceScopedWriter(ctx context.Context, scope trigger.ConsumerScope, expectedGen uint64, writerID string) (trigger.ScopedWakeState, error) {
	r.mu.Lock()
	hook := r.onFence
	r.mu.Unlock()
	if hook != nil {
		hook(scope, expectedGen, writerID)
	}
	sk, _ := scope.CorrelationKey()
	st, err := r.WakePort.FenceScopedWriter(ctx, scope, expectedGen, writerID)
	r.mu.Lock()
	r.ops = append(r.ops, recordedWriterOp{op: "fence", scopeKey: sk, writerID: writerID, gen: expectedGen, err: err})
	r.mu.Unlock()
	return st, err
}

func (r *recordingWriterWakePort) AcknowledgeScoped(ctx context.Context, req trigger.ScopedAckRequest) (trigger.ScopedAckOutcome, error) {
	sk, _ := req.Scope.CorrelationKey()
	out, err := r.WakePort.AcknowledgeScoped(ctx, req)
	r.mu.Lock()
	r.ops = append(r.ops, recordedWriterOp{op: "ack", scopeKey: sk, writerID: req.WriterID, gen: req.Generation, err: err})
	r.mu.Unlock()
	return out, err
}

func (r *recordingWriterWakePort) snapshot() []recordedWriterOp {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedWriterOp(nil), r.ops...)
}

func mkProvStmtForTest(t *testing.T, rec *swarm.TaskRecord, sha, role string) string {
	t.Helper()
	raw, err := json.Marshal(provenance.HandoffEvidence{
		TaskID:     rec.TaskID,
		TaskName:   rec.Name,
		ResultHash: sha,
		Generation: rec.Generation,
		InputsHash: vestigium.DigestString("reg|" + role),
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func addSwarmWithUpDown(t *testing.T, ctx context.Context, mgr *swarm.Manager, dir, tag string, t0 time.Time, upExp, downExp time.Time) (swarmID, graphPath, upID, downID string) {
	t.Helper()
	coord := "coord-" + tag
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Reg-" + tag,
		GoalPurpose:       "Regression fixture",
		CoordinatorConvID: coord,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm(%s): %v", tag, err)
	}
	wMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	vMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coord, Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "verifier", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	fx := &provTestFixture{dir: dir, mgr: mgr, swarmID: snap.SwarmID, coord: coord, worker: wMem.ConversationID, verif: vMem.ConversationID}
	up := fx.settleTask(t, "up_"+tag, "up-v1-"+tag, "", "")
	down := fx.settleTask(t, "down_"+tag, "down-v1-"+tag, "", "")
	tgt, _ := mgr.ProvenanceGraphTarget(snap.SwarmID)
	upID = provenance.ClaimID(up.TaskID)
	downID = provenance.ClaimID(down.TaskID)
	upSHA := vestigium.DigestString("reg|" + tag + "|up|v1")
	downSHA := vestigium.DigestString("reg|" + tag + "|down|v1")
	capSHA := vestigium.DigestString("reg|" + tag + "|cap|v1")
	if err := os.Remove(tgt.GraphPath); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := vestigium.Update(tgt.GraphPath, func(g *vestigium.Graph) error {
		if _, err := g.Add(vestigium.ClaimInput{
			ID: upID, Statement: mkProvStmtForTest(t, up, upSHA, tag+"-up"), EvidenceSHA256: upSHA,
			Author: "nectere/nexum", Confidence: 1, Expiry: upExp, CapsuleSHA256: capSHA, VerificationMethod: "provenance",
		}, t0); err != nil {
			return err
		}
		_, err := g.Add(vestigium.ClaimInput{
			ID: downID, Statement: mkProvStmtForTest(t, down, downSHA, tag+"-down"), EvidenceSHA256: downSHA,
			Author: "nectere/nexum", Dependencies: []string{upID}, Confidence: 1, Expiry: downExp, CapsuleSHA256: capSHA, VerificationMethod: "provenance",
		}, t0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return snap.SwarmID, tgt.GraphPath, upID, downID
}

// TestEventumProvenanceWake_PreHandoffStaleDriftNotMasked verifies that
// SchedulerHandoffToEventum only seeds last_observed_head_digest when the graph
// snapshot is certified clean at now; otherwise it records durable initial work
// so pre-handoff drift (with lost notification and no prior wake) is never
// skipped across restarts, bounded recovery, live loop startup, rollback/re-handoff,
// or pre-handoff expiry.
func TestEventumProvenanceWake_PreHandoffStaleDriftNotMasked(t *testing.T) {
	t.Run("stale_before_handoff_lost_notify_and_restart", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 28, 5, 0, 0, 0, time.UTC)
		clk, fix, graphPath, _, downID, provScope := setupStaleProvenanceWakeFixture(t, t0)
		wakeDB := filepath.Join(fix.dir, "eventum", "pre_handoff_wake.db")
		wp := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "owner-pre", clk, []string{"provenance."})
		defer wp.Close()

		rec1, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: wp, Namespace: defaultProvenanceNamespace, WriterID: "owner-pre", AutoHandoff: false},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec1.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-pre"); err != nil {
			rec1.Stop()
			t.Fatalf("SchedulerHandoffToEventum: %v", err)
		}
		ing, ok, err := rec1.wakeBridge.hostStore.GetIngress(ctx, fix.swarmID)
		if err != nil || !ok || !ing.InitialReconcileNeeded || ing.LastObservedHeadDigest != "" {
			rec1.Stop()
			t.Fatalf("dirty handoff must record durable initial_reconcile_needed without seeding digest: ok=%t ing=%+v err=%v", ok, ing, err)
		}
		rec1.Stop()

		// Confirm zero prior wake exists before restart.
		if ws, found, err := wp.LookupScopedWake(ctx, provScope); err != nil || found {
			t.Fatalf("expected no prior wake before recovery, got found=%t ws=%+v err=%v", found, ws, err)
		}

		recheckSHA := vestigium.DigestString("pre-handoff-fixed-v2")
		var verifyCalls atomic.Int32
		rec2, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: wp, Namespace: defaultProvenanceNamespace, WriterID: "owner-pre", AutoHandoff: false},
			AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				verifyCalls.Add(1)
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: recheckSHA, CompletedAt: clk.Now(), ReceiptRef: "buildbroker:pre-handoff"}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec2.Stop()
		rec2.DropTransientPendingForTest()

		_, ran, err := rec2.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID)
		if err != nil || !ran {
			t.Fatalf("BoundedRecoveryCheck must detect pre-handoff drift: ran=%t err=%v", ran, err)
		}
		g, _ := vestigium.Load(graphPath)
		c, _ := g.Get(downID)
		if c.Revision != 2 || c.EvidenceSHA256 != recheckSHA || c.Stale {
			t.Fatalf("downstream left stale after pre-handoff drift: rev=%d sha=%s stale=%t", c.Revision, c.EvidenceSHA256, c.Stale)
		}
		if verifyCalls.Load() != 1 {
			t.Fatalf("expected 1 verify call, got %d", verifyCalls.Load())
		}
		// Subsequent bounded recovery check is strictly idle.
		mBefore := rec2.MetricsSnapshot()
		if _, ran2, err := rec2.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID); err != nil || ran2 {
			t.Fatalf("expected idle second BoundedRecoveryCheck, got ran=%t err=%v", ran2, err)
		}
		mAfter := rec2.MetricsSnapshot()
		if mAfter.ObserveCalls != mBefore.ObserveCalls || mAfter.WakeReadCalls != mBefore.WakeReadCalls {
			t.Fatalf("unexpected extra work after pre-handoff convergence: before=%+v after=%+v", mBefore, mAfter)
		}
	})

	t.Run("rollback_and_rehandoff_dirty_vs_clean_and_pre_expired", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 28, 5, 5, 0, 0, time.UTC)
		clk := newWakeTestClock(t0)
		fix := setupProvenanceSwarmFixture(t, t0)
		upTask := fix.settleTask(t, "up_task", "up-v1", "", "")
		downTask := fix.settleTask(t, "down_task", "down-v1", "", "")
		tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
		upID, downID := seedProvenanceGraphClaims(t, tgt.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-rh"), "provenance")
		wp := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "rh_wake.db"), defaultProvenanceNamespace, "owner-rh", clk, []string{"provenance."})
		defer wp.Close()

		var verifyCalls atomic.Int32
		rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: wp, Namespace: defaultProvenanceNamespace, WriterID: "owner-rh", AutoHandoff: false},
			AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
				verifyCalls.Add(1)
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("rh-rev-%d", cv.Revision)), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:rh"}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Stop()

		// Clean initial handoff -> certified clean, 0 work on bounded recovery.
		if _, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-rh"); err != nil {
			t.Fatal(err)
		}
		if _, ran, err := rec.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID); err != nil || ran {
			t.Fatalf("clean handoff should stay idle: ran=%t err=%v", ran, err)
		}

		// Rollback to legacy, advance clock past 24h expiry (SAME graph bytes!), re-handoff.
		if _, err := rec.RollbackToLegacy(ctx, fix.swarmID, "legacy-rh"); err != nil {
			t.Fatal(err)
		}
		clk.Advance(25 * time.Hour)
		if _, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-rh"); err != nil {
			t.Fatal(err)
		}
		ing, _, _ := rec.wakeBridge.hostStore.GetIngress(ctx, fix.swarmID)
		if !ing.InitialReconcileNeeded {
			t.Fatalf("re-handoff of pre-expired graph with unchanged bytes must set InitialReconcileNeeded, got %+v", ing)
		}
		if _, ran, err := rec.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID); err != nil || !ran {
			t.Fatalf("expected BoundedRecoveryCheck to reconcile pre-expired re-handoff: ran=%t err=%v", ran, err)
		}
		// Converge downstream after upstream expiry refresh (2-hop: up then down).
		if _, err := rec.ReconcileViaScheduler(ctx, fix.swarmID); err != nil {
			t.Fatal(err)
		}
		g, _ := vestigium.Load(tgt.GraphPath)
		cu, _ := g.Get(upID)
		cd, _ := g.Get(downID)
		if cu.Revision != 2 || cd.Revision != 2 || cd.Stale || !clk.Now().Before(cu.Expiry) || !clk.Now().Before(cd.Expiry) {
			t.Fatalf("pre-expired re-handoff did not converge: up=(rev=%d exp=%s) down=(rev=%d stale=%t exp=%s)", cu.Revision, cu.Expiry, cd.Revision, cd.Stale, cd.Expiry)
		}
		if verifyCalls.Load() != 2 {
			t.Fatalf("expected 2 verify calls (up+down), got %d", verifyCalls.Load())
		}

		// Rollback again, revise up AND settle under legacy, re-handoff -> certified clean (0 extra work).
		if _, err := rec.RollbackToLegacy(ctx, fix.swarmID, "legacy-rh"); err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Minute)
		revUp3 := vestigium.DigestString("rh-up-v3")
		if err := vestigium.Update(tgt.GraphPath, func(g *vestigium.Graph) error {
			_, err := g.Revise(vestigium.ClaimRevision{ID: upID, EvidenceSHA256: &revUp3}, clk.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if rep, err := rec.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil || rep.Applied != 1 {
			t.Fatalf("legacy reconcile before clean re-handoff: rep=%+v err=%v", rep, err)
		}
		if _, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-rh"); err != nil {
			t.Fatal(err)
		}
		mPre := rec.MetricsSnapshot()
		if _, ran, err := rec.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID); err != nil || ran {
			t.Fatalf("clean re-handoff after legacy settle must stay idle: ran=%t err=%v", ran, err)
		}
		if mPost := rec.MetricsSnapshot(); mPost.ObserveCalls != mPre.ObserveCalls || mPost.WakeReadCalls != mPre.WakeReadCalls {
			t.Fatalf("clean re-handoff incurred unexpected work: pre=%+v post=%+v", mPre, mPost)
		}
	})
}

// TestEventumProvenanceWake_UnrelatedConcurrentDriftDuringVerify verifies that
// post-apply digest checkpointing hashes strictly the proven processed graph
// and pre-observe target (never re-sampling fresh disk or swarmMgr state), so
// an unrelated branch revision or newly settled recheck candidate arriving
// during Verify of another branch is never erroneously marked consumed.
func TestEventumProvenanceWake_UnrelatedConcurrentDriftDuringVerify(t *testing.T) {
	setupTwoBranches := func(t *testing.T, t0 time.Time) (*wakeTestClock, *provTestFixture, string, string, string, string, string) {
		t.Helper()
		clk := newWakeTestClock(t0)
		fix := setupProvenanceSwarmFixture(t, t0)
		upA := fix.settleTask(t, "up_a", "up-a-v1", "", "")
		downA := fix.settleTask(t, "down_a", "down-a-v1", "", "")
		upB := fix.settleTask(t, "up_b", "up-b-v1", "", "")
		downB := fix.settleTask(t, "down_b", "down-b-v1", "", "")
		tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
		upAID, downAID := provenance.ClaimID(upA.TaskID), provenance.ClaimID(downA.TaskID)
		upBID, downBID := provenance.ClaimID(upB.TaskID), provenance.ClaimID(downB.TaskID)
		if err := os.Remove(tgt.GraphPath); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		capSHA := vestigium.DigestString("cap-2br")
		if err := vestigium.Update(tgt.GraphPath, func(g *vestigium.Graph) error {
			for _, ci := range []vestigium.ClaimInput{
				{ID: upAID, Statement: mkProvStmtForTest(t, upA, vestigium.DigestString("ua1"), "ua"), EvidenceSHA256: vestigium.DigestString("ua1"), Author: "nectere/nexum", Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: capSHA, VerificationMethod: "provenance"},
				{ID: downAID, Statement: mkProvStmtForTest(t, downA, vestigium.DigestString("da1"), "da"), EvidenceSHA256: vestigium.DigestString("da1"), Author: "nectere/nexum", Dependencies: []string{upAID}, Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: capSHA, VerificationMethod: "provenance"},
				{ID: upBID, Statement: mkProvStmtForTest(t, upB, vestigium.DigestString("ub1"), "ub"), EvidenceSHA256: vestigium.DigestString("ub1"), Author: "nectere/nexum", Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: capSHA, VerificationMethod: "provenance"},
				{ID: downBID, Statement: mkProvStmtForTest(t, downB, vestigium.DigestString("db1"), "db"), EvidenceSHA256: vestigium.DigestString("db1"), Author: "nectere/nexum", Dependencies: []string{upBID}, Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: capSHA, VerificationMethod: "provenance"},
			} {
				if _, err := g.Add(ci, t0); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return clk, fix, tgt.GraphPath, upAID, downAID, upBID, downBID
	}

	t.Run("separate_branch_revised_during_verify_lost_notify", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 28, 5, 10, 0, 0, time.UTC)
		clk, fix, graphPath, upAID, downAID, upBID, downBID := setupTwoBranches(t, t0)
		wp := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "conc_wake.db"), defaultProvenanceNamespace, "owner-conc", clk, []string{"provenance."})
		defer wp.Close()

		var (
			injectedB atomic.Bool
			verifyA   atomic.Int32
			verifyB   atomic.Int32
		)
		rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: wp, Namespace: defaultProvenanceNamespace, WriterID: "owner-conc", AutoHandoff: false},
			AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				switch ref.TaskName {
				case "down_a":
					verifyA.Add(1)
					if injectedB.CompareAndSwap(false, true) {
						ub2 := vestigium.DigestString("ub2")
						if uErr := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
							_, rErr := g.Revise(vestigium.ClaimRevision{ID: upBID, EvidenceSHA256: &ub2}, clk.Now())
							return rErr
						}); uErr != nil {
							return provenanceAutoVerifyResult{}, uErr
						}
					}
					return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString("da2"), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:da2"}, nil
				case "down_b":
					verifyB.Add(1)
					return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString("db2"), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:db2"}, nil
				default:
					return provenanceAutoVerifyResult{}, nil
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Stop()
		if _, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-conc"); err != nil {
			t.Fatal(err)
		}

		clk.Advance(time.Second)
		ua2 := vestigium.DigestString("ua2")
		if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
			_, err := g.Revise(vestigium.ClaimRevision{ID: upAID, EvidenceSHA256: &ua2}, clk.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}

		rep1, err := rec.ReconcileViaScheduler(ctx, fix.swarmID)
		if err != nil || rep1.Applied != 1 {
			t.Fatalf("first pass: rep=%+v err=%v", rep1, err)
		}
		// Simulate lost OnRescan notification by dropping transient pending map.
		rec.DropTransientPendingForTest()

		curSD, _, _, _, err := rec.provenanceStateDigestForSwarm(fix.swarmID)
		if err != nil {
			t.Fatal(err)
		}
		ing, _, _ := rec.wakeBridge.hostStore.GetIngress(ctx, fix.swarmID)
		if ing.LastObservedHeadDigest == string(curSD) {
			t.Fatalf("post-apply checkpoint erroneously absorbed concurrent unrelated up_b revision! digest=%s", curSD)
		}

		_, ran, err := rec.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID)
		if err != nil || !ran {
			t.Fatalf("BoundedRecoveryCheck must detect concurrent up_b drift: ran=%t err=%v", ran, err)
		}
		g, _ := vestigium.Load(graphPath)
		da, _ := g.Get(downAID)
		db, _ := g.Get(downBID)
		if da.Revision != 2 || da.Stale || db.Revision != 2 || db.Stale {
			t.Fatalf("branches failed to converge: downA=(rev=%d stale=%t) downB=(rev=%d stale=%t)", da.Revision, da.Stale, db.Revision, db.Stale)
		}
		if verifyA.Load() != 1 || verifyB.Load() != 1 {
			t.Fatalf("expected verifyA=1 verifyB=1, got %d/%d", verifyA.Load(), verifyB.Load())
		}
		if _, ran2, err := rec.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID); err != nil || ran2 {
			t.Fatalf("expected idle after both branches converged, got ran=%t err=%v", ran2, err)
		}
	})

	t.Run("recheck_candidate_settled_during_verify_not_masked", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 28, 5, 15, 0, 0, time.UTC)
		clk, fix, graphPath, upAID, _, upBID, downBID := setupTwoBranches(t, t0)

		rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WriterID: "owner-cand", AutoHandoff: false},
			AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				if ref.TaskName == "down_a" {
					// Settle a rework candidate for already-manual down_b mid-verify.
					fix.settleTask(t, "rework_b", "rework-b-v2", downBID, vestigium.DigestString("cand-b2"))
					return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString("da2"), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:da2"}, nil
				}
				return provenanceAutoVerifyResult{}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Stop()
		if _, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-cand"); err != nil {
			t.Fatal(err)
		}

		clk.Advance(time.Second)
		if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
			ua2, ub2 := vestigium.DigestString("ua2"), vestigium.DigestString("ub2")
			if _, err := g.Revise(vestigium.ClaimRevision{ID: upAID, EvidenceSHA256: &ua2}, clk.Now()); err != nil {
				return err
			}
			_, err := g.Revise(vestigium.ClaimRevision{ID: upBID, EvidenceSHA256: &ub2}, clk.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}

		// Pass 1 applies down_a; down_b was manual in pre-observe target, candidate arrived mid-verify.
		if rep, err := rec.ReconcileViaScheduler(ctx, fix.swarmID); err != nil || rep.Applied != 1 {
			t.Fatalf("pass 1: rep=%+v err=%v", rep, err)
		}
		rec.DropTransientPendingForTest()

		// Pass 2 via BoundedRecoveryCheck must see the newly settled RecheckCandidate for down_b.
		if _, ran, err := rec.wakeBridge.BoundedRecoveryCheck(ctx, fix.swarmID); err != nil || !ran {
			t.Fatalf("expected BoundedRecoveryCheck to apply mid-verify recheck candidate: ran=%t err=%v", ran, err)
		}
		g, _ := vestigium.Load(graphPath)
		db, _ := g.Get(downBID)
		if db.Revision != 2 || db.Stale {
			t.Fatalf("down_b candidate was masked: rev=%d stale=%t", db.Revision, db.Stale)
		}
	})
}

// TestEventumProvenanceWake_ExpiryOnlyDriftScheduledWithoutGraphMutation verifies
// that pure expiry transitions (zero graph file edits) are scheduled and
// reconciled at the exact expiry boundary across restarts and live 30s loop
// ticks without spinning on manual expired claims.
func TestEventumProvenanceWake_ExpiryOnlyDriftScheduledWithoutGraphMutation(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 5, 20, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)
	dir := t.TempDir()
	mgr, err := swarm.NewManager(newRecordingWakeLS(), dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	t.Cleanup(mgr.Close)

	autoSwarm, autoGraph, _, autoDownID := addSwarmWithUpDown(t, ctx, mgr, dir, "auto", t0, t0.Add(24*time.Hour), t0.Add(10*time.Second))
	manSwarm, manGraph, _, manDownID := addSwarmWithUpDown(t, ctx, mgr, dir, "man", t0, t0.Add(24*time.Hour), t0.Add(10*time.Second))
	origAutoSHA, _, err := readRegularFileSHA256NoFollow(autoGraph)
	if err != nil {
		t.Fatal(err)
	}
	wakeDB := filepath.Join(dir, "eventum", "exp_wake.db")
	wp := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "owner-exp", clk, []string{"provenance."})
	defer wp.Close()

	rec1, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir: dir, Clock: clk, SwarmMgr: mgr, Mode: eventumProvenanceModeEventumScheduler,
		Wake: &eventumProvenanceWakeOptions{WakePort: wp, Namespace: defaultProvenanceNamespace, WriterID: "owner-exp", AutoHandoff: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, sid := range []string{autoSwarm, manSwarm} {
		if _, err := rec1.SchedulerHandoffToEventum(ctx, sid, "owner-exp"); err != nil {
			rec1.Stop()
			t.Fatal(err)
		}
		ing, ok, err := rec1.wakeBridge.hostStore.GetIngress(ctx, sid)
		if err != nil || !ok || !ing.NextExpiryKnown || ing.NextExpiryAt != t0.Add(10*time.Second).Format(time.RFC3339Nano) {
			rec1.Stop()
			t.Fatalf("expected durable next_expiry_at=%s for %s, got ok=%t ing=%+v err=%v", t0.Add(10*time.Second), sid, ok, ing, err)
		}
	}
	// Just before expiry boundary (t0+10s-1ns): must NOT trigger.
	advanceClockTo(t, clk, t0.Add(10*time.Second-time.Nanosecond))
	if _, ran, err := rec1.wakeBridge.BoundedRecoveryCheck(ctx, autoSwarm); err != nil || ran {
		rec1.Stop()
		t.Fatalf("triggered before expiry boundary: ran=%t err=%v", ran, err)
	}
	rec1.Stop()

	// Restart with deterministic 30s loop clock; confirm expiry triggers at t0+30s tick
	// with zero external edits to autoGraph, and manual expired claim does not spin.
	loopClk := newProvLoopTestClock()
	passes := make(chan provLoopPassEvent, 64)
	var autoVerifies atomic.Int32
	freshSHA := vestigium.DigestString("expiry-refreshed-v2")
	rec2, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir: dir, Clock: clk, LoopClock: loopClk, SwarmMgr: mgr, Mode: eventumProvenanceModeEventumScheduler,
		OnPassDone: func(cause activity.Cause, rem int) { passes <- provLoopPassEvent{cause: cause, remainingPending: rem} },
		Wake:       &eventumProvenanceWakeOptions{WakePort: wp, Namespace: defaultProvenanceNamespace, WriterID: "owner-exp", AutoHandoff: false},
		AutoVerify: func(_ context.Context, sid string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
			if sid == autoSwarm && ref.TaskName == "down_auto" {
				autoVerifies.Add(1)
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: freshSHA, CompletedAt: clk.Now(), ReceiptRef: "buildbroker:exp"}, nil
			}
			return provenanceAutoVerifyResult{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rec2.Stop()
	rec2.DropTransientPendingForTest()

	curSHA, _, _ := readRegularFileSHA256NoFollow(autoGraph)
	if curSHA != origAutoSHA {
		t.Fatalf("graph unexpectedly mutated before expiry: %s != %s", curSHA, origAutoSHA)
	}

	// Verify exact boundary at t0+10s via live tick (t0+30s) and verify t0+60s does not spin.
	rec2.Start()
	waitLoopReady(t, loopClk, passes, defaultProvenanceSweepInterval)
	t30 := t0.Add(30 * time.Second)
	advanceClockTo(t, clk, t30)
	loopClk.waitArmed(t, 1, defaultProvenanceSweepInterval)
	loopClk.fireAt(t, 0, t30)
	waitReconcileAndSettle(t, passes, "expiry tick t0+30s")

	gAuto, _ := vestigium.Load(autoGraph)
	cAuto, _ := gAuto.Get(autoDownID)
	if cAuto.Revision != 2 || cAuto.EvidenceSHA256 != freshSHA || cAuto.Stale || !t30.Before(cAuto.Expiry) {
		t.Fatalf("expired auto claim not refreshed: rev=%d sha=%s stale=%t exp=%s", cAuto.Revision, cAuto.EvidenceSHA256, cAuto.Stale, cAuto.Expiry)
	}
	gMan, _ := vestigium.Load(manGraph)
	cMan, _ := gMan.Get(manDownID)
	if cMan.Revision != 1 {
		t.Fatalf("unverified manual expired claim mutated: rev=%d", cMan.Revision)
	}
	if autoVerifies.Load() != 1 {
		t.Fatalf("expected 1 auto verify, got %d", autoVerifies.Load())
	}
	m30 := rec2.MetricsSnapshot()

	// Next tick at t0+60s: neither refreshed autoSwarm nor already-processed manSwarm spins.
	t60 := t0.Add(60 * time.Second)
	advanceClockTo(t, clk, t60)
	loopClk.waitArmed(t, 2, defaultProvenanceSweepInterval)
	loopClk.fireAt(t, 1, t60)
	waitReconcileAndSettle(t, passes, "post-expiry quiet tick t0+60s")
	m60 := rec2.MetricsSnapshot()
	if m60.ObserveCalls != m30.ObserveCalls || m60.WakeReadCalls != m30.WakeReadCalls || m60.FactsSubmitted != m30.FactsSubmitted {
		t.Fatalf("post-expiry tick spun on already-processed expiry: m30=%+v m60=%+v", m30, m60)
	}
}

// TestEventumProvenanceWake_DistinctOwnerEpochAndRetiredInstanceFencing verifies
// per-scope owner/epoch admission and writer binding with zero cross-talk across
// scopes, direct takeover, rollback/re-handoff (including same owner string at a
// higher epoch), wrong-owner restart rejection, explicit-owner handoff to another
// owner, and retired pending-ack handling.
func TestEventumProvenanceWake_DistinctOwnerEpochAndRetiredInstanceFencing(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 5, 30, 0, 0, time.UTC)

	newMgr := func(t *testing.T, dir string) *swarm.Manager {
		t.Helper()
		mgr, err := swarm.NewManager(newRecordingWakeLS(), dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
		t.Cleanup(mgr.Close)
		return mgr
	}

	t.Run("single_host_distinct_owners_no_cross_talk", func(t *testing.T) {
		clk := newWakeTestClock(t0)
		dir := t.TempDir()
		mgr := newMgr(t, dir)
		sidA, gA, upA, _ := addSwarmWithUpDown(t, ctx, mgr, dir, "a", t0, t0.Add(24*time.Hour), t0.Add(24*time.Hour))
		sidB, gB, upB, _ := addSwarmWithUpDown(t, ctx, mgr, dir, "b", t0, t0.Add(24*time.Hour), t0.Add(24*time.Hour))
		realWP := openTestProvWakePort(t, ctx, filepath.Join(dir, "eventum", "xtalk_wake.db"), defaultProvenanceNamespace, "host", clk, []string{"provenance."})
		defer realWP.Close()
		recWP := &recordingWriterWakePort{WakePort: realWP}

		rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: dir, Clock: clk, SwarmMgr: mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: recWP, Namespace: defaultProvenanceNamespace, WriterID: "", AutoHandoff: false},
			AutoVerify: func(_ context.Context, sid string, _ swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("%s-%d", sid, cv.Revision)), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:xt"}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Stop()

		stA, err := rec.SchedulerHandoffToEventum(ctx, sidA, "owner-X")
		if err != nil {
			t.Fatal(err)
		}
		stB, err := rec.SchedulerHandoffToEventum(ctx, sidB, "owner-Y")
		if err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, gA, upA, "ua-2", clk.Now())
		reviseClaimSHAForTest(t, gB, upB, "ub-2", clk.Now())

		if rep, err := rec.ReconcileViaScheduler(ctx, sidA); err != nil || rep.Applied != 1 {
			t.Fatalf("reconcile A: rep=%+v err=%v", rep, err)
		}
		if rep, err := rec.ReconcileViaScheduler(ctx, sidB); err != nil || rep.Applied != 1 {
			t.Fatalf("reconcile B: rep=%+v err=%v", rep, err)
		}
		scA := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, sidA, trigger.ConsumerProvenance)
		scB := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, sidB, trigger.ConsumerProvenance)
		skA, _ := scA.CorrelationKey()
		skB, _ := scB.CorrelationKey()
		wantA := scopedEpochWriterID("owner-X", stA.SchedulerEpoch)
		wantB := scopedEpochWriterID("owner-Y", stB.SchedulerEpoch)

		var seenA, seenB int
		for _, op := range recWP.snapshot() {
			if op.scopeKey == skA {
				seenA++
				if op.writerID != wantA {
					t.Fatalf("scope A %s used wrong writer %q, want %q", op.op, op.writerID, wantA)
				}
			}
			if op.scopeKey == skB {
				seenB++
				if op.writerID != wantB {
					t.Fatalf("scope B %s used wrong writer %q, want %q", op.op, op.writerID, wantB)
				}
			}
		}
		if seenA < 2 || seenB < 2 {
			t.Fatalf("expected fence+ack on both scopes, got seenA=%d seenB=%d", seenA, seenB)
		}
		wsA, _, _ := realWP.LookupScopedWake(ctx, scA)
		wsB, _, _ := realWP.LookupScopedWake(ctx, scB)
		if wsA.ActiveWriterID != wantA || wsB.ActiveWriterID != wantB {
			t.Fatalf("ActiveWriterID mismatch: A=%q(want %q) B=%q(want %q)", wsA.ActiveWriterID, wantA, wsB.ActiveWriterID, wantB)
		}
	})

	t.Run("distinct_instances_takeover_same_owner_epoch_and_restart", func(t *testing.T) {
		clk := newWakeTestClock(t0)
		dir := t.TempDir()
		mgr := newMgr(t, dir)
		sidA, gA, upA, downA := addSwarmWithUpDown(t, ctx, mgr, dir, "a", t0, t0.Add(24*time.Hour), t0.Add(24*time.Hour))
		sidB, gB, upB, _ := addSwarmWithUpDown(t, ctx, mgr, dir, "b", t0, t0.Add(24*time.Hour), t0.Add(24*time.Hour))
		hostDB := filepath.Join(dir, "eventum", "shared_host.db")
		realWP := openTestProvWakePort(t, ctx, filepath.Join(dir, "eventum", "shared_wake.db"), defaultProvenanceNamespace, "shared-host", clk, []string{"provenance."})
		defer realWP.Close()
		recWP := &recordingWriterWakePort{WakePort: realWP}

		openRec := func(t *testing.T, writerID string, crashPt eventumReviewCrashPoint) *eventumProvenanceReconciler {
			t.Helper()
			var hook func(context.Context, eventumReviewCrashPoint, string) error
			if crashPt != "" {
				hook = func(_ context.Context, pt eventumReviewCrashPoint, _ string) error {
					if pt == crashPt {
						return errors.New("crash:" + string(pt))
					}
					return nil
				}
			}
			r, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DataDir: dir, Clock: clk, SwarmMgr: mgr, Mode: eventumProvenanceModeEventumScheduler,
				Wake: &eventumProvenanceWakeOptions{
					WakePort: recWP, HostDBPath: hostDB, Namespace: defaultProvenanceNamespace,
					WriterID: writerID, AutoHandoff: false, CrashHook: hook,
				},
				AutoVerify: func(_ context.Context, sid string, _ swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
					return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("%s-%s-%d", writerID, sid, cv.Revision)), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:" + writerID}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			return r
		}

		recX := openRec(t, "owner-X", "")
		defer recX.Stop()
		recY := openRec(t, "owner-Y", "")
		defer recY.Stop()

		stA2, err := recX.SchedulerHandoffToEventum(ctx, sidA, "owner-X")
		if err != nil || stA2.SchedulerEpoch != 2 {
			t.Fatalf("handoff A->X: st=%+v err=%v", stA2, err)
		}
		if _, err := recY.SchedulerHandoffToEventum(ctx, sidB, "owner-Y"); err != nil {
			t.Fatal(err)
		}
		// Cross-owner admission must be rejected.
		if _, err := recY.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recY fenced on A, got %v", err)
		}
		if _, err := recX.ReconcileViaScheduler(ctx, sidB); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recX fenced on B, got %v", err)
		}
		// Wrong-owner and blank-owner restarted instances must be rejected on A.
		recZ := openRec(t, "owner-Z", "")
		if _, err := recZ.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errProvenanceSchedulerFenced) {
			recZ.Stop()
			t.Fatalf("expected recZ fenced on A, got %v", err)
		}
		recZ.Stop()
		recBlank := openRec(t, "", "")
		if _, err := recBlank.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errProvenanceSchedulerFenced) {
			recBlank.Stop()
			t.Fatalf("expected blank-writer restart fenced on A, got %v", err)
		}
		recBlank.Stop()

		// Same-owner restart succeeds on B.
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, gB, upB, "ub-2", clk.Now())
		recYRestart := openRec(t, "owner-Y", "")
		if rep, err := recYRestart.ReconcileViaScheduler(ctx, sidB); err != nil || rep.Applied != 1 {
			recYRestart.Stop()
			t.Fatalf("same-owner restart on B failed: rep=%+v err=%v", rep, err)
		}
		recYRestart.Stop()

		// Same-owner rollback + re-handoff bumps epoch 2 -> 3 (legacy) -> 4 (owner-X):
		// retired recX (bound to epoch 2) must be rejected while recX2 (epoch 4) succeeds.
		recX2 := openRec(t, "owner-X", "")
		defer recX2.Stop()
		if _, err := recX2.RollbackToLegacy(ctx, sidA, "legacy-A-1"); err != nil {
			t.Fatal(err)
		}
		if _, err := recX.ReconcileLegacySwarm(ctx, sidA); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recX fenced on custom legacy owner, got %v", err)
		}
		stA4, err := recX2.SchedulerHandoffToEventum(ctx, sidA, "owner-X")
		if err != nil || stA4.SchedulerEpoch != 4 {
			t.Fatalf("re-handoff A->X: st=%+v err=%v", stA4, err)
		}
		if _, err := recX.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected retired recX (epoch 2) fenced against epoch 4, got %v", err)
		}
		if _, err := recX.SchedulerHandoffToEventum(ctx, sidA, "owner-X"); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected retired recX idempotent handoff rejected, got %v", err)
		}
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, gA, upA, "ua-2", clk.Now())
		if rep, err := recX2.ReconcileViaScheduler(ctx, sidA); err != nil || rep.Applied != 1 {
			t.Fatalf("recX2 (epoch 4) failed: rep=%+v err=%v", rep, err)
		}
		scA := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, sidA, trigger.ConsumerProvenance)
		wsA4, _, _ := realWP.LookupScopedWake(ctx, scA)
		if wsA4.ActiveWriterID != scopedEpochWriterID("owner-X", 4) {
			t.Fatalf("expected ActiveWriterID=%q, got %q", scopedEpochWriterID("owner-X", 4), wsA4.ActiveWriterID)
		}
		if _, err := realWP.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
			Scope: scA, Generation: wsA4.ActiveGeneration, ThroughSeq: wsA4.HighestFactSeq,
			ReceiptRef: wsA4.LastAckReceipt, WriterID: scopedEpochWriterID("owner-X", 2),
		}); err == nil || contract.ReasonOf(err) != contract.ReasonStaleEpoch {
			t.Fatalf("expected stale epoch-2 writer ack rejected, got %v", err)
		}

		// Crash recXCrash after SavePendingScopedAck before ack, then hand off A to owner-Y (epoch 5).
		// Retired owner-X cannot ack, and recY discards the stale pending ack and finishes as owner-Y@e5.
		recXCrash := openRec(t, "owner-X", reviewCrashAfterConsumerCommitNoAck)
		defer recXCrash.Stop()
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, gA, upA, "ua-3", clk.Now())
		if _, err := recXCrash.ReconcileViaScheduler(ctx, sidA); err == nil || !strings.Contains(err.Error(), string(reviewCrashAfterConsumerCommitNoAck)) {
			t.Fatalf("expected crash before ack, got %v", err)
		}
		// Explicit-owner recX2 hands off A directly to owner-Y -> retires recX2 & recXCrash.
		stA5, err := recX2.SchedulerHandoffToEventum(ctx, sidA, "owner-Y")
		if err != nil || stA5.SchedulerEpoch != 5 || stA5.OwnerID != "owner-Y" {
			t.Fatalf("direct takeover A->Y: st=%+v err=%v", stA5, err)
		}
		if _, err := recX2.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recX2 fenced after handing off A to owner-Y, got %v", err)
		}
		if n, err := recXCrash.RecoverPendingAcks(ctx); n != 0 || !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected retired recXCrash.RecoverPendingAcks fenced, got n=%d err=%v", n, err)
		}
		// recY discards stale owner-X@e4 pending ack (never acking as owner-X@e4) and completes cleanly as owner-Y@e5.
		if _, err := recY.ReconcileViaScheduler(ctx, sidA); err != nil {
			t.Fatalf("recY takeover reconcile failed: %v", err)
		}
		skA, _ := scA.CorrelationKey()
		wsA5, _, _ := realWP.LookupScopedWake(ctx, scA)
		wantA5 := scopedEpochWriterID("owner-Y", 5)
		if wsA5.ActiveWriterID != wantA5 || wsA5.AckedThroughSeq != wsA5.HighestFactSeq || wsA5.Dirty {
			t.Fatalf("unexpected WakePort state after Y takeover: %+v want writer=%q", wsA5, wantA5)
		}
		gAFinal, _ := vestigium.Load(gA)
		cAFinal, _ := gAFinal.Get(downA)
		if cAFinal.Revision != 3 || cAFinal.Stale {
			t.Fatalf("downA did not preserve rev=3 without double apply: rev=%d stale=%t", cAFinal.Revision, cAFinal.Stale)
		}
		for _, op := range recWP.snapshot() {
			if op.scopeKey == skA && op.gen == wsA5.ActiveGeneration && op.writerID == scopedEpochWriterID("owner-X", 4) && op.op == "ack" && op.err == nil {
				t.Fatalf("retired owner-X@e4 ack succeeded unexpectedly: %+v", op)
			}
		}
	})
}

func waitForSchedulerState(t *testing.T, ctx context.Context, hs *eventumProvenanceHostStore, sid string, desc string, pred func(provenanceSchedulerState) bool) provenanceSchedulerState {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, found, err := hs.GetSchedulerState(ctx, sid)
		if err != nil {
			t.Fatalf("GetSchedulerState(%s): %v", desc, err)
		}
		if found && pred(st) {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; last found=%t st=%+v", desc, found, st)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func reviseClaimSHAForTest(t *testing.T, graphPath, claimID, tag string, at time.Time) {
	t.Helper()
	sha := vestigium.DigestString(tag)
	if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: claimID, EvidenceSHA256: &sha}, at)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// TestEventumProvenanceWake_CustomLegacyRestartBindingAndRetiredRejection covers
// BindLegacyScope / LegacyOwnerID restart binding, rejection paths, and 30s tick.
func TestEventumProvenanceWake_CustomLegacyRestartBindingAndRetiredRejection(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 5, 40, 0, 0, time.UTC)
	mustFenced := func(t *testing.T, label string, err error) {
		t.Helper()
		if !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("%s: expected errProvenanceSchedulerFenced, got %v", label, err)
		}
	}

	t.Run("explicit_bind_blank_config_and_reopened_30s_tick", func(t *testing.T) {
		clk := newWakeTestClock(t0)
		fix := setupProvenanceSwarmFixture(t, t0)
		up := fix.settleTask(t, "up_task", "up-v1", "", "")
		down := fix.settleTask(t, "down_task", "down-v1", "", "")
		tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
		upID, downID := seedProvenanceGraphClaims(t, tgt.GraphPath, t0, up, down, vestigium.DigestString("cap-lb1"), "provenance")
		wp := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "lb1_wake.db"), defaultProvenanceNamespace, "owner-lb1", clk, []string{"provenance."})
		defer wp.Close()

		var verifyCalls atomic.Int32
		mk := func(lc *provLoopTestClock, passCh chan provLoopPassEvent, legacyOwner string) eventumProvenanceConfig {
			cfg := eventumProvenanceConfig{
				DataDir: fix.dir, Clock: clk, LoopClock: lc, SweepInterval: defaultProvenanceSweepInterval,
				SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
				Wake: &eventumProvenanceWakeOptions{
					WakePort: wp, Namespace: defaultProvenanceNamespace,
					WriterID: "owner-lb1", LegacyOwnerID: legacyOwner, AutoHandoff: false,
				},
				AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
					if ref.TaskName != "down_task" {
						return provenanceAutoVerifyResult{}, nil
					}
					verifyCalls.Add(1)
					return provenanceAutoVerifyResult{
						Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("lb1-rev-%d", cv.Revision)),
						CompletedAt: clk.Now(), ReceiptRef: "buildbroker:lb1",
					}, nil
				},
			}
			if passCh != nil {
				cfg.OnPassDone = func(cause activity.Cause, rem int) { passCh <- provLoopPassEvent{cause: cause, remainingPending: rem} }
			}
			return cfg
		}

		rec1, err := newEventumProvenanceReconciler(mk(nil, nil, ""))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec1.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-lb1"); err != nil {
			rec1.Stop()
			t.Fatal(err)
		}
		rb, err := rec1.RollbackToLegacy(ctx, fix.swarmID, "legacy-custom-1")
		if err != nil || rb.ActiveScheduler != "legacy" || rb.OwnerID != "legacy-custom-1" || rb.SchedulerEpoch != 3 {
			rec1.Stop()
			t.Fatalf("RollbackToLegacy: st=%+v err=%v", rb, err)
		}
		rec1.Stop()

		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, tgt.GraphPath, upID, "lb1-up-v2", clk.Now())

		recWrong, err := newEventumProvenanceReconciler(mk(nil, nil, "legacy-other"))
		if err != nil {
			t.Fatal(err)
		}
		defer recWrong.Stop()
		_, err = recWrong.ReconcileLegacySwarm(ctx, fix.swarmID)
		mustFenced(t, "recWrong reconcile", err)
		_, err = recWrong.RollbackToLegacy(ctx, fix.swarmID, "legacy-custom-1")
		mustFenced(t, "recWrong idempotent rollback", err)
		_, err = recWrong.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-1", rb.SchedulerEpoch)
		mustFenced(t, "recWrong BindLegacyScope", err)

		// Identical blank LegacyOwnerID restart stays fenced until explicit BindLegacyScope.
		loopClk := newProvLoopTestClock()
		passes := make(chan provLoopPassEvent, 64)
		rec2, err := startEventumProvenanceReconciler(mk(loopClk, passes, ""))
		if err != nil {
			t.Fatal(err)
		}
		defer rec2.Stop()
		waitLoopReady(t, loopClk, passes, defaultProvenanceSweepInterval)

		// Unbound 30s tick must stay fenced without mutating graph or poisoning rec2's lease map.
		t30 := t0.Add(30 * time.Second)
		advanceClockTo(t, clk, t30)
		loopClk.waitArmed(t, 1, defaultProvenanceSweepInterval)
		loopClk.fireAt(t, 0, t30)
		waitReconcileAndSettle(t, passes, "unbound reopened tick t0+30s")
		if verifyCalls.Load() != 0 {
			t.Fatalf("unbound tick unexpectedly verified %d times", verifyCalls.Load())
		}

		// Invalid explicit bind attempts fail closed.
		if _, err := rec2.BindLegacyScope(ctx, fix.swarmID, "", rb.SchedulerEpoch); err == nil {
			t.Fatal("expected empty owner error")
		}
		if _, err := rec2.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-1", 0); err == nil {
			t.Fatal("expected zero epoch error")
		}
		for _, tc := range []provenanceScopeLease{
			{"legacy-other", rb.SchedulerEpoch},
			{"legacy-custom-1", rb.SchedulerEpoch - 1},
			{"legacy-custom-1", rb.SchedulerEpoch + 1},
		} {
			_, err := rec2.BindLegacyScope(ctx, fix.swarmID, tc.ownerID, tc.epoch)
			mustFenced(t, fmt.Sprintf("BindLegacyScope(%q,%d)", tc.ownerID, tc.epoch), err)
		}

		// Explicit binding to exact durable (owner, epoch) succeeds and enables the next 30s tick.
		bound, err := rec2.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-1", rb.SchedulerEpoch)
		if err != nil || bound.OwnerID != "legacy-custom-1" || bound.SchedulerEpoch != rb.SchedulerEpoch {
			t.Fatalf("BindLegacyScope failed: st=%+v err=%v", bound, err)
		}
		if rbAgain, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-custom-1"); err != nil || rbAgain.SchedulerEpoch != rb.SchedulerEpoch {
			t.Fatalf("idempotent rollback after bind failed: st=%+v err=%v", rbAgain, err)
		}
		t60 := t0.Add(60 * time.Second)
		advanceClockTo(t, clk, t60)
		loopClk.waitArmed(t, 2, defaultProvenanceSweepInterval)
		loopClk.fireAt(t, 1, t60)
		waitReconcileAndSettle(t, passes, "bound reopened tick t0+60s")

		g, _ := vestigium.Load(tgt.GraphPath)
		c, _ := g.Get(downID)
		if c.Revision != 2 || c.Stale || verifyCalls.Load() != 1 {
			t.Fatalf("bound reopened 30s tick failed: rev=%d stale=%t verify=%d", c.Revision, c.Stale, verifyCalls.Load())
		}
	})

	t.Run("retired_instances_and_non_legacy_or_frozen_binds_rejected", func(t *testing.T) {
		clk := newWakeTestClock(t0)
		fix := setupProvenanceSwarmFixture(t, t0)
		up := fix.settleTask(t, "up_task", "up-v1", "", "")
		down := fix.settleTask(t, "down_task", "down-v1", "", "")
		tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
		upID, downID := seedProvenanceGraphClaims(t, tgt.GraphPath, t0, up, down, vestigium.DigestString("cap-lb2"), "provenance")
		wp := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "lb2_wake.db"), defaultProvenanceNamespace, "owner-lb2", clk, []string{"provenance."})
		defer wp.Close()

		open := func(legacyOwner string) *eventumProvenanceReconciler {
			t.Helper()
			r, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
				Wake: &eventumProvenanceWakeOptions{
					WakePort: wp, Namespace: defaultProvenanceNamespace,
					WriterID: "owner-lb2", LegacyOwnerID: legacyOwner, AutoHandoff: false,
				},
				AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
					return provenanceAutoVerifyResult{
						Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("lb2-rev-%d", cv.Revision)),
						CompletedAt: clk.Now(), ReceiptRef: "buildbroker:lb2",
					}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(r.Stop)
			return r
		}

		rec1 := open("legacy-custom-2")
		if _, err := rec1.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil {
			t.Fatalf("rec1 epoch-1 legacy reconcile: %v", err)
		}
		rec2 := open("legacy-custom-2")
		if st, err := rec2.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-lb2"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff epoch 2: st=%+v err=%v", st, err)
		}
		recProbe := open("")
		if _, err := recProbe.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-2", 2); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected BindLegacyScope rejected while eventum-owned, got %v", err)
		}
		if _, err := rec2.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, fix.swarmID, "eventum", 2); err != nil {
			t.Fatal(err)
		}
		if _, err := recProbe.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-2", 2); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected BindLegacyScope rejected while frozen, got %v", err)
		}
		if rb3, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-custom-2"); err != nil || rb3.SchedulerEpoch != 3 {
			t.Fatalf("rollback epoch 3: st=%+v err=%v", rb3, err)
		}

		rec3 := open("")
		if _, err := rec3.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-2", 3); err != nil {
			t.Fatalf("rec3 bind epoch 3: %v", err)
		}
		if _, err := rec3.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil {
			t.Fatalf("rec3 epoch-3 reconcile: %v", err)
		}

		// Bump 3 -> 4 (eventum) -> 5 (same legacy owner string).
		if _, err := rec2.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-lb2"); err != nil {
			t.Fatal(err)
		}
		if rb5, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-custom-2"); err != nil || rb5.SchedulerEpoch != 5 {
			t.Fatalf("rollback epoch 5: st=%+v err=%v", rb5, err)
		}
		for name, retired := range map[string]*eventumProvenanceReconciler{"rec1(e1)": rec1, "rec3(e3)": rec3} {
			_, e1 := retired.ReconcileLegacySwarm(ctx, fix.swarmID)
			mustFenced(t, "retired "+name+" reconcile", e1)
			_, e2 := retired.RollbackToLegacy(ctx, fix.swarmID, "legacy-custom-2")
			mustFenced(t, "retired "+name+" rollback", e2)
			_, e3 := retired.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-2", 5)
			mustFenced(t, "retired "+name+" rebind", e3)
		}
		rec4 := open("legacy-custom-2")
		if _, err := rec4.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-2", 3); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("fresh rec4 retired epoch 3 bind expected fenced, got %v", err)
		}
		if _, err := rec4.BindLegacyScope(ctx, fix.swarmID, "legacy-custom-2", 5); err != nil {
			t.Fatalf("fresh rec4 epoch 5 bind failed: %v", err)
		}

		// Explicit LegacyOwnerID instance transferring to a distinct legacy owner does not self-bind.
		if rb6, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-third"); err != nil || rb6.SchedulerEpoch != 6 {
			t.Fatalf("rollback epoch 6: st=%+v err=%v", rb6, err)
		}
		if _, err := rec2.ReconcileLegacySwarm(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("rec2 expected fenced after transferring to legacy-third, got %v", err)
		}
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, tgt.GraphPath, upID, "lb2-up-v2", clk.Now())
		rec5 := open("legacy-third")
		if rep, err := rec5.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil || rep.Applied != 1 {
			t.Fatalf("rec5 legacy-third reconcile failed: rep=%+v err=%v", rep, err)
		}
		g, _ := vestigium.Load(tgt.GraphPath)
		if c, _ := g.Get(downID); c.Revision != 2 || c.Stale {
			t.Fatalf("expected down rev 2, got rev=%d stale=%t", c.Revision, c.Stale)
		}
	})
}

// TestEventumProvenanceWake_CrossInstanceRollbackQuiescesGraphLockAndRechecks
// verifies that RollbackToLegacy and SchedulerHandoffToEventum quiesce competing
// instances under the shared `<graph>.recheck.lock` through commit (even when a
// first handle is paused inside VerifyAndApply after its last epoch check), and
// that both Eventum and legacy passes recheck admission once the lock is held.
func TestEventumProvenanceWake_CrossInstanceRollbackQuiescesGraphLockAndRechecks(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 5, 50, 0, 0, time.UTC)

	newFixture := func(t *testing.T) (*wakeTestClock, *provTestFixture, string, string, string, *recordingWriterWakePort) {
		t.Helper()
		clk := newWakeTestClock(t0)
		fix := setupProvenanceSwarmFixture(t, t0)
		up := fix.settleTask(t, "up_task", "up-v1", "", "")
		down := fix.settleTask(t, "down_task", "down-v1", "", "")
		tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
		upID, downID := seedProvenanceGraphClaims(t, tgt.GraphPath, t0, up, down, vestigium.DigestString("cap-xrb"), "provenance")
		realWP := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "xrb_wake.db"), defaultProvenanceNamespace, "owner-xrb", clk, []string{"provenance."})
		t.Cleanup(func() { _ = realWP.Close() })
		return clk, fix, tgt.GraphPath, upID, downID, &recordingWriterWakePort{WakePort: realWP}
	}

	t.Run("paused_in_verify_and_apply_blocks_rollback_until_release", func(t *testing.T) {
		clk, fix, graphPath, upID, downID, recWP := newFixture(t)
		enteredPreCommit := make(chan struct{})
		releasePreCommit := make(chan struct{})
		var (
			enteredOnce atomic.Bool
			verifyCalls atomic.Int32
		)
		open := func(writerID, legacyOwner string, faults contract.CrashHook) *eventumProvenanceReconciler {
			t.Helper()
			r, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
				Faults: faults,
				Wake: &eventumProvenanceWakeOptions{
					WakePort: recWP, Namespace: defaultProvenanceNamespace,
					WriterID: writerID, LegacyOwnerID: legacyOwner, AutoHandoff: false,
				},
				AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
					verifyCalls.Add(1)
					return provenanceAutoVerifyResult{
						Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("xrb1-rev-%d", cv.Revision)),
						CompletedAt: clk.Now(), ReceiptRef: "buildbroker:xrb1",
					}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(r.Stop)
			return r
		}

		fault1 := faultPointFunc(func(_ context.Context, pt contract.FaultPoint) error {
			if pt == contract.FaultBeforeGraphCommit && enteredOnce.CompareAndSwap(false, true) {
				close(enteredPreCommit)
				<-releasePreCommit
			}
			return nil
		})
		rec1 := open("owner-xrb", "", fault1)
		rec2 := open("owner-xrb-2", "legacy-xrb", nil)
		rec3 := open("owner-xrb-3", "legacy-xrb", nil)

		if st, err := rec1.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-xrb"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff: st=%+v err=%v", st, err)
		}
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, graphPath, upID, "xrb1-up-v2", clk.Now())

		var relPreOnce sync.Once
		releasePre := func() { relPreOnce.Do(func() { close(releasePreCommit) }) }
		rec1ErrCh := make(chan error, 1)
		rec1Done := make(chan struct{})
		go func() {
			defer close(rec1Done)
			_, err := rec1.ReconcileViaScheduler(ctx, fix.swarmID)
			rec1ErrCh <- err
		}()
		t.Cleanup(func() { releasePre(); <-rec1Done })
		select {
		case <-enteredPreCommit:
		case err := <-rec1ErrCh:
			t.Fatalf("rec1 exited before FaultBeforeGraphCommit: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for rec1 to pause pre-commit inside VerifyAndApply")
		}

		var fenceSawLockHeld atomic.Bool
		recWP.setOnFence(func(_ trigger.ConsumerScope, _ uint64, writerID string) {
			if strings.HasPrefix(writerID, "fenced:") {
				if _, lErr := rec3.applier.AcquireSchedulerLock(ctx, graphPath); contract.IsReason(lErr, contract.ReasonLockHeld) {
					fenceSawLockHeld.Store(true)
				}
			}
		})

		type rbRes struct {
			st  provenanceSchedulerState
			err error
		}
		rbCh := make(chan rbRes, 1)
		rbDoneCh := make(chan struct{})
		go func() {
			defer close(rbDoneCh)
			st, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-xrb")
			rbCh <- rbRes{st: st, err: err}
		}()
		t.Cleanup(func() { releasePre(); <-rbDoneCh })

		stFrozen := waitForSchedulerState(t, ctx, rec3.wakeBridge.hostStore, fix.swarmID, "admission_frozen", func(st provenanceSchedulerState) bool {
			return st.AdmissionFrozen
		})
		if stFrozen.ActiveScheduler != "eventum" || stFrozen.SchedulerEpoch != 2 {
			t.Fatalf("expected still eventum epoch 2 while rec1 holds graph lock, got %+v", stFrozen)
		}
		// Third handle with bounded deadline proves rollback is blocked on the shared graph scheduler lock.
		shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		_, shortErr := rec3.RollbackToLegacy(shortCtx, fix.swarmID, "legacy-xrb")
		cancel()
		if shortErr == nil || !contract.IsReason(shortErr, contract.ReasonLockHeld) || !errors.Is(shortErr, context.DeadlineExceeded) {
			t.Fatalf("expected short-deadline rollback blocked on ReasonLockHeld+DeadlineExceeded, got %v", shortErr)
		}
		select {
		case res := <-rbCh:
			t.Fatalf("rec2 committed rollback while rec1 was paused pre-commit! res=%+v", res)
		default:
		}
		if _, err := rec3.ReconcileLegacySwarm(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected legacy fenced while rollback awaits lock, got %v", err)
		}
		if gMid, _ := vestigium.Load(graphPath); func() uint64 { c, _ := gMid.Get(downID); return c.Revision }() != 1 {
			t.Fatal("expected graph still at rev 1 before rec1 resumes")
		}

		// Resume rec1: finishes VerifyAndApply under epoch 2, releases lock; rec2 commits rollback (epoch 3) under lock.
		releasePre()
		res := <-rbCh
		if res.err != nil || res.st.ActiveScheduler != "legacy" || res.st.OwnerID != "legacy-xrb" || res.st.SchedulerEpoch != 3 || res.st.AdmissionFrozen {
			t.Fatalf("rec2 rollback after rec1 release failed: %+v", res)
		}
		if !fenceSawLockHeld.Load() {
			t.Fatal("expected rec2 to hold shared graph scheduler lock through FenceScopedWriter / rollback commit")
		}
		if err := <-rec1ErrCh; !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected rec1 fenced before SavePendingScopedAck/ack, got %v", err)
		}
		if prog, ok, _ := rec1.wakeBridge.hostStore.GetConsumerProgress(ctx, fix.swarmID); ok && prog.PendingAckThroughSeq != 0 {
			t.Fatalf("expected no pending ack persisted by fenced rec1, got %+v", prog)
		}
		if gEnd, _ := vestigium.Load(graphPath); func() bool { c, _ := gEnd.Get(downID); return c.Revision != 2 || c.Stale }() {
			t.Fatal("expected down claim committed at rev 2")
		}
		if rep, err := rec2.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil || rep.Applied != 0 || verifyCalls.Load() != 1 {
			t.Fatalf("expected legacy post-rollback reconcile no-op (no dup apply): rep=%+v err=%v verify=%d", rep, err, verifyCalls.Load())
		}
	})

	t.Run("abort_pre_commit_before_lock_recheck_and_handoff_quiesce", func(t *testing.T) {
		clk, fix, graphPath, upID, downID, recWP := newFixture(t)
		var (
			verifyCalls atomic.Int32
			autoHookMu  sync.Mutex
			autoHook    func()
		)
		setAutoHook := func(fn func()) {
			autoHookMu.Lock()
			autoHook = fn
			autoHookMu.Unlock()
		}
		var (
			faultMu sync.Mutex
			faultFn func(contract.FaultPoint) error
		)
		setFaultFn := func(fn func(contract.FaultPoint) error) {
			faultMu.Lock()
			faultFn = fn
			faultMu.Unlock()
		}
		open := func(writerID, legacyOwner string, withHooks bool) *eventumProvenanceReconciler {
			t.Helper()
			var faults contract.CrashHook
			if withHooks {
				faults = faultPointFunc(func(_ context.Context, pt contract.FaultPoint) error {
					faultMu.Lock()
					fn := faultFn
					faultMu.Unlock()
					if fn != nil {
						return fn(pt)
					}
					return nil
				})
			}
			r, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
				Faults: faults,
				Wake: &eventumProvenanceWakeOptions{
					WakePort: recWP, Namespace: defaultProvenanceNamespace,
					WriterID: writerID, LegacyOwnerID: legacyOwner, AutoHandoff: false,
				},
				AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
					verifyCalls.Add(1)
					if withHooks {
						autoHookMu.Lock()
						fn := autoHook
						autoHookMu.Unlock()
						if fn != nil {
							fn()
						}
					}
					return provenanceAutoVerifyResult{
						Verified: true, EvidenceSHA256: vestigium.DigestString(fmt.Sprintf("xrb2-rev-%d", cv.Revision)),
						CompletedAt: clk.Now(), ReceiptRef: "buildbroker:xrb2",
					}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(r.Stop)
			return r
		}

		rec1 := open("owner-xrb", "legacy-xrb", true)
		rec2 := open("owner-xrb", "legacy-xrb", false)
		rec3 := open("owner-xrb", "legacy-xrb", false)

		spawnJoin := func(release func(), fn func()) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				fn()
			}()
			t.Cleanup(func() {
				if release != nil {
					release()
				}
				<-done
			})
		}
		onceClose := func(ch chan struct{}) func() {
			var once sync.Once
			return func() { once.Do(func() { close(ch) }) }
		}

		// A: Paused in AutoVerify (before VerifyAndApply recheck) -> rollback freezes & waits; rec1 aborts before VerifyAndApply.
		if _, err := rec1.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-xrb"); err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, graphPath, upID, "xrb2-up-v2", clk.Now())
		avEntered, avRelease := make(chan struct{}), make(chan struct{})
		relAV := onceClose(avRelease)
		setAutoHook(func() { close(avEntered); <-avRelease })
		errCh := make(chan error, 1)
		spawnJoin(relAV, func() { _, err := rec1.ReconcileViaScheduler(ctx, fix.swarmID); errCh <- err })
		<-avEntered
		rbDone := make(chan error, 1)
		spawnJoin(relAV, func() { _, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-xrb"); rbDone <- err })
		waitForSchedulerState(t, ctx, rec3.wakeBridge.hostStore, fix.swarmID, "frozen-in-autoverify", func(st provenanceSchedulerState) bool { return st.AdmissionFrozen })
		relAV()
		setAutoHook(nil)
		if err := <-errCh; !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("subcase A: expected rec1 fenced after AutoVerify, got %v", err)
		}
		if err := <-rbDone; err != nil {
			t.Fatalf("subcase A: rollback failed: %v", err)
		}
		if g, _ := vestigium.Load(graphPath); func() uint64 { c, _ := g.Get(downID); return c.Revision }() != 1 {
			t.Fatal("subcase A: expected down still rev 1 before legacy runs")
		}
		if rep, err := rec2.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil || rep.Applied != 1 {
			t.Fatalf("subcase A: legacy apply failed: rep=%+v err=%v", rep, err)
		}

		// B: Eventum paused before AcquireSchedulerLock -> rollback commits epoch 5; rec1 rechecks under lock & skips Observe.
		rec1b := open("owner-xrb", "legacy-xrb", true)
		if st, err := rec1b.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-xrb"); err != nil || st.SchedulerEpoch != 4 {
			t.Fatalf("subcase B: handoff st=%+v err=%v", st, err)
		}
		// rec2 was retired at legacy-xrb/3 when rec1b took epoch 4; open a fresh unbound handle.
		rec2 = open("owner-xrb", "legacy-xrb", false)
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, graphPath, upID, "xrb2-up-v3", clk.Now())
		blEntered, blRelease := make(chan struct{}), make(chan struct{})
		relBL := onceClose(blRelease)
		rec1b.beforeLockHook = func(string) { close(blEntered); <-blRelease }
		obsBefore, verBefore := rec1b.MetricsSnapshot().ObserveCalls, verifyCalls.Load()
		spawnJoin(relBL, func() { _, err := rec1b.ReconcileViaScheduler(ctx, fix.swarmID); errCh <- err })
		<-blEntered
		if st, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-xrb"); err != nil || st.SchedulerEpoch != 5 {
			t.Fatalf("subcase B: rollback st=%+v err=%v", st, err)
		}
		relBL()
		if err := <-errCh; !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("subcase B: expected rec1b fenced under lock, got %v", err)
		}
		if rec1b.MetricsSnapshot().ObserveCalls != obsBefore || verifyCalls.Load() != verBefore {
			t.Fatalf("subcase B: fenced rec1b ran Observe/Verify unexpectedly")
		}

		// C: Legacy paused before AcquireSchedulerLock -> handoff commits epoch 6; legacy rechecks under lock & skips Observe.
		rec1c := open("owner-xrb", "legacy-xrb", true)
		blEntered, blRelease = make(chan struct{}), make(chan struct{})
		relBLC := onceClose(blRelease)
		rec1c.beforeLockHook = func(string) { close(blEntered); <-blRelease }
		obsBefore, verBefore = rec1c.MetricsSnapshot().ObserveCalls, verifyCalls.Load()
		spawnJoin(relBLC, func() { _, err := rec1c.ReconcileLegacySwarm(ctx, fix.swarmID); errCh <- err })
		<-blEntered
		if st, err := rec2.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-xrb"); err != nil || st.SchedulerEpoch != 6 {
			t.Fatalf("subcase C: handoff st=%+v err=%v", st, err)
		}
		relBLC()
		if err := <-errCh; !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("subcase C: expected legacy rec1c fenced under lock, got %v", err)
		}
		if rec1c.MetricsSnapshot().ObserveCalls != obsBefore || verifyCalls.Load() != verBefore {
			t.Fatalf("subcase C: fenced legacy rec1c ran Observe/Verify unexpectedly")
		}

		// D: Eventum crashes at FaultBeforeGraphCommit while rollback waits -> rollback commits epoch 7; legacy recovers prepared intent.
		rec1d := open("owner-xrb", "legacy-xrb", true)
		fEntered, fRelease := make(chan struct{}), make(chan struct{})
		relFD := onceClose(fRelease)
		boom := errors.New("crash-pre-commit")
		setFaultFn(func(pt contract.FaultPoint) error {
			if pt == contract.FaultBeforeGraphCommit {
				close(fEntered)
				<-fRelease
				return boom
			}
			return nil
		})
		spawnJoin(relFD, func() { _, err := rec1d.ReconcileViaScheduler(ctx, fix.swarmID); errCh <- err })
		<-fEntered
		spawnJoin(relFD, func() { _, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-xrb"); rbDone <- err })
		waitForSchedulerState(t, ctx, rec3.wakeBridge.hostStore, fix.swarmID, "frozen-for-abort", func(st provenanceSchedulerState) bool { return st.AdmissionFrozen })
		relFD()
		setFaultFn(nil)
		if err := <-errCh; !errors.Is(err, boom) {
			t.Fatalf("subcase D: expected boom from rec1d, got %v", err)
		}
		if err := <-rbDone; err != nil {
			t.Fatalf("subcase D: rollback failed: %v", err)
		}
		if rep, err := rec2.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil || rep.RecoveredApplied != 1 || rep.Applied != 0 {
			t.Fatalf("subcase D: expected legacy recovery of prepared intent, got rep=%+v err=%v", rep, err)
		}

		// E: Legacy paused at FaultBeforeGraphCommit -> SchedulerHandoffToEventum also quiesces on shared graph scheduler lock.
		rec1e := open("owner-xrb", "legacy-xrb", true)
		clk.Advance(time.Second)
		reviseClaimSHAForTest(t, graphPath, upID, "xrb2-up-v4", clk.Now())
		fEntered, fRelease = make(chan struct{}), make(chan struct{})
		relFE := onceClose(fRelease)
		setFaultFn(func(pt contract.FaultPoint) error {
			if pt == contract.FaultBeforeGraphCommit {
				close(fEntered)
				<-fRelease
			}
			return nil
		})
		spawnJoin(relFE, func() { _, err := rec1e.ReconcileLegacySwarm(ctx, fix.swarmID); errCh <- err })
		<-fEntered
		hoDone := make(chan error, 1)
		spawnJoin(relFE, func() { _, err := rec2.SchedulerHandoffToEventum(ctx, fix.swarmID, "owner-xrb"); hoDone <- err })
		waitForSchedulerState(t, ctx, rec3.wakeBridge.hostStore, fix.swarmID, "frozen-for-handoff", func(st provenanceSchedulerState) bool { return st.AdmissionFrozen })
		shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		_, shortErr := rec3.SchedulerHandoffToEventum(shortCtx, fix.swarmID, "owner-xrb")
		cancel()
		if shortErr == nil || !contract.IsReason(shortErr, contract.ReasonLockHeld) || !errors.Is(shortErr, context.DeadlineExceeded) {
			t.Fatalf("subcase E: expected handoff blocked on ReasonLockHeld+DeadlineExceeded, got %v", shortErr)
		}
		relFE()
		setFaultFn(nil)
		if err := <-errCh; err != nil {
			t.Fatalf("subcase E: legacy rec1e finish failed: %v", err)
		}
		if err := <-hoDone; err != nil {
			t.Fatalf("subcase E: handoff failed: %v", err)
		}
		if g, _ := vestigium.Load(graphPath); func() bool { c, _ := g.Get(downID); return c.Revision != 4 || c.Stale }() {
			t.Fatal("subcase E: expected down claim at rev 4")
		}
	})
}

// TestEventumProvenanceWake_StaleBoundCallerTakeoverRejectedBeforeFreeze mirrors
// the review-side #437 contract on the provenance reconciler: retired instances
// holding a mismatched in-memory Eventum or legacy lease cannot bypass
// idempotent admitScope by requesting a different target owner (handoff or
// rollback), leave durable state unfrozen and unchanged, and cannot sneak back
// via cross-side BindLegacyScope or dispatch — while unbound controllers and
// unaffected scopes remain permitted.
func TestEventumProvenanceWake_StaleBoundCallerTakeoverRejectedBeforeFreeze(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 8, 50, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)
	fix := setupProvenanceSwarmFixture(t, t0)
	up := fix.settleTask(t, "up_task", "up-v1", "", "")
	down := fix.settleTask(t, "down_task", "down-v1", "", "")
	tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	seedProvenanceGraphClaims(t, tgt.GraphPath, t0, up, down, vestigium.DigestString("cap-st"), "provenance")
	wp := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "st_wake.db"), defaultProvenanceNamespace, "owner-A", clk, []string{"provenance."})
	t.Cleanup(func() { _ = wp.Close() })

	open := func(writerID, legacyOwner string) *eventumProvenanceReconciler {
		t.Helper()
		r, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{
				WakePort: wp, Namespace: defaultProvenanceNamespace,
				WriterID: writerID, LegacyOwnerID: legacyOwner, AutoHandoff: false,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Stop)
		return r
	}
	assertDurable := func(label string, hs *eventumProvenanceHostStore, sid, wantSched, wantOwner string, wantEpoch uint64, wantFrozen bool) {
		t.Helper()
		st, found, err := hs.GetSchedulerState(ctx, sid)
		if err != nil || !found {
			t.Fatalf("%s: GetSchedulerState found=%t err=%v", label, found, err)
		}
		if st.ActiveScheduler != wantSched || st.OwnerID != wantOwner || st.SchedulerEpoch != wantEpoch || st.AdmissionFrozen != wantFrozen {
			t.Fatalf("%s: got %+v, want active=%s owner=%s epoch=%d frozen=%t",
				label, st, wantSched, wantOwner, wantEpoch, wantFrozen)
		}
	}

	sid := fix.swarmID
	recL1 := open("owner-A", "legacy-A")
	recA := open("owner-A", "legacy-A")
	recB := open("owner-B", "legacy-B")
	recCtrl := open("ctrl-id", "ctrl-leg")
	hs := recCtrl.wakeBridge.hostStore

	if _, err := recL1.ReconcileLegacySwarm(ctx, sid); err != nil {
		t.Fatalf("recL1 epoch 1: %v", err)
	}
	if st, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil || st.SchedulerEpoch != 2 {
		t.Fatalf("handoff A/2: st=%+v err=%v", st, err)
	}
	// Retired legacy L1 cannot reclaim, hand off, or adopt A/2 even with matching WriterID.
	for _, fn := range []func() error{
		func() error { _, err := recL1.RollbackToLegacy(ctx, sid, "legacy-A"); return err },
		func() error { _, err := recL1.RollbackToLegacy(ctx, sid, "legacy-Z"); return err },
		func() error { _, err := recL1.SchedulerHandoffToEventum(ctx, sid, "owner-A"); return err },
		func() error { _, err := recL1.SchedulerHandoffToEventum(ctx, sid, "owner-Z"); return err },
		func() error { _, err := recL1.ReconcileViaScheduler(ctx, sid); return err },
	} {
		if err := fn(); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recL1 fenced, got %v", err)
		}
		assertDurable("recL1 blocked", hs, sid, "eventum", "owner-A", 2, false)
	}

	// Unbound B takes epoch 3.
	if st, err := recB.SchedulerHandoffToEventum(ctx, sid, "owner-B"); err != nil || st.OwnerID != "owner-B" || st.SchedulerEpoch != 3 {
		t.Fatalf("handoff B/3: st=%+v err=%v", st, err)
	}
	// Retired Eventum A/2 cannot hijack B/3 via different target "owner-A", "owner-C", or rollback.
	for _, fn := range []func() error{
		func() error { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); return err },
		func() error { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-C"); return err },
		func() error { _, err := recA.RollbackToLegacy(ctx, sid, "legacy-A"); return err },
		func() error { _, err := recA.ReconcileViaScheduler(ctx, sid); return err },
	} {
		if err := fn(); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recA fenced over B/3, got %v", err)
		}
		assertDurable("recA blocked over B/3", hs, sid, "eventum", "owner-B", 3, false)
	}

	// Unbound explicit-ID controller transfers B/3 -> C/4 -> legacy-A/5 without self-binding.
	if st, err := recCtrl.SchedulerHandoffToEventum(ctx, sid, "owner-C"); err != nil || st.OwnerID != "owner-C" || st.SchedulerEpoch != 4 {
		t.Fatalf("ctrl C/4: st=%+v err=%v", st, err)
	}
	if rb, err := recCtrl.RollbackToLegacy(ctx, sid, "legacy-A"); err != nil || rb.OwnerID != "legacy-A" || rb.SchedulerEpoch != 5 {
		t.Fatalf("ctrl legacy-A/5: st=%+v err=%v", rb, err)
	}
	// Retired A/2 cannot rebind, adopt, or hijack legacy-A/5.
	for _, fn := range []func() error{
		func() error { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); return err },
		func() error { _, err := recA.RollbackToLegacy(ctx, sid, "legacy-Z"); return err },
		func() error { _, err := recA.BindLegacyScope(ctx, sid, "legacy-A", 5); return err },
		func() error { _, err := recA.ReconcileLegacySwarm(ctx, sid); return err },
	} {
		if err := fn(); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected recA fenced over legacy-A/5, got %v", err)
		}
		assertDurable("recA blocked over legacy-A/5", hs, sid, "legacy", "legacy-A", 5, false)
	}
	// Unbound fresh instance with explicit LegacyOwnerID="legacy-L2" cannot assume legacy-A/5
	// idempotently, via bind, or reconcile, but CAN transition to legacy-L2/6 as replacement.
	recL2 := open("owner-L2", "legacy-L2")
	for _, fn := range []func() error{
		func() error { _, err := recL2.ReconcileLegacySwarm(ctx, sid); return err },
		func() error { _, err := recL2.BindLegacyScope(ctx, sid, "legacy-A", 5); return err },
		func() error { _, err := recL2.RollbackToLegacy(ctx, sid, "legacy-A"); return err },
	} {
		if err := fn(); !errors.Is(err, errProvenanceSchedulerFenced) {
			t.Fatalf("expected explicit legacy-L2 fenced on legacy-A/5, got %v", err)
		}
		assertDurable("legacy-A/5 unchanged", hs, sid, "legacy", "legacy-A", 5, false)
	}
	if rb, err := recL2.RollbackToLegacy(ctx, sid, "legacy-L2"); err != nil || rb.OwnerID != "legacy-L2" || rb.SchedulerEpoch != 6 {
		t.Fatalf("unbound legacy-L2 replacement rollback: st=%+v err=%v", rb, err)
	}
	// Missing durable row with held in-memory lease does not insert a row.
	sidGhost := "swm-prov-ghost"
	recB.wakeBridge.bindScopeAfterHandoff(sidGhost, "owner-B", 3)
	if _, err := recB.SchedulerHandoffToEventum(ctx, sidGhost, "owner-B"); !errors.Is(err, errProvenanceSchedulerFenced) {
		t.Fatalf("expected ghost handoff fenced, got %v", err)
	}
	if _, err := recB.RollbackToLegacy(ctx, sidGhost, "legacy-B"); !errors.Is(err, errProvenanceSchedulerFenced) {
		t.Fatalf("expected ghost rollback fenced, got %v", err)
	}
	if _, found, err := hs.GetSchedulerState(ctx, sidGhost); err != nil || found {
		t.Fatalf("stale caller inserted missing row: found=%t err=%v", found, err)
	}
}
