package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

func setupStaleProvenanceWakeFixture(t *testing.T, t0 time.Time) (*wakeTestClock, *provTestFixture, string, string, string, trigger.ConsumerScope) {
	t.Helper()
	clk := newWakeTestClock(t0)
	fix := setupProvenanceSwarmFixture(t, t0)
	upTask := fix.settleTask(t, "up_task", "upstream-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "downstream-v1", "", "")
	target, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	upID, downID := seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-crash"), "provenance")
	clk.Advance(time.Minute)
	revUp := vestigium.DigestString("upstream-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upID, EvidenceSHA256: &revUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	sc := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, fix.swarmID, trigger.ConsumerProvenance)
	return clk, fix, target.GraphPath, upID, downID, sc
}

// TestEventumProvenanceWake_DurableCrashMatrixBoundedPagesAndBlockedFailClosed verifies:
//  1. ambiguous_record_change (both before and after Eventum commit).
//  2. bounded_pages_and_blocked_record_fail_closed (MaxRows=1 crash + blocked record + resume).
//  3. ack_crash_retries_ack_alone (pre-ack and post-ack-before-host-clear across WakePort reopen).
//  4. graph_visibility_faults (FaultBeforeGraphCommit and FaultAfterGraphCommit).
func TestEventumProvenanceWake_DurableCrashMatrixBoundedPagesAndBlockedFailClosed(t *testing.T) {
	setupStale := func(t *testing.T) (*wakeTestClock, *provTestFixture, string, string, string, trigger.ConsumerScope) {
		t.Helper()
		return setupStaleProvenanceWakeFixture(t, time.Date(2026, 12, 28, 4, 15, 0, 0, time.UTC))
	}

	t.Run("ambiguous_record_change", func(t *testing.T) {
		for _, forwardBefore := range []bool{true, false} {
			name := "drop_before_commit"
			if forwardBefore {
				name = "drop_after_commit"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				clk, fix, _, _, _, _ := setupStale(t)
				wakeDB := filepath.Join(fix.dir, "eventum", "prov_ambig_wake.db")
				realWake := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "prov-ambig-owner", clk, []string{"provenance."})
				defer realWake.Close()

				ambig := &ambiguousRecordWakePort{WakePort: realWake, failNext: true, forwardBefore: forwardBefore}
				rec1, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
					DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{
						WakePort: realWake, IngressPort: ambig, Namespace: defaultProvenanceNamespace,
						Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
						WriterID: "prov-ambig-owner", AutoHandoff: true,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := rec1.ReconcileViaScheduler(ctx, fix.swarmID); err == nil || !strings.Contains(err.Error(), "ambiguous transport error") {
					rec1.Stop()
					t.Fatalf("expected ambiguous transport error, got %v", err)
				}
				ing, ok, err := rec1.IngressStateForTest(ctx, fix.swarmID)
				if err != nil || !ok || ing.PendingEventID == "" || ing.PendingFactJSON == "" || ing.PendingFactDigest == "" {
					rec1.Stop()
					t.Fatalf("expected persisted pending ingress fact before retry, got ok=%t ing=%+v err=%v", ok, ing, err)
				}
				rec1.Stop()

				rec2, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
					DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{
						WakePort: realWake, IngressPort: ambig, Namespace: defaultProvenanceNamespace,
						Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
						WriterID: "prov-ambig-owner", AutoHandoff: true,
					},
					AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
						return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString("ambig-ok"), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:ambig"}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer rec2.Stop()
				rec2.DropTransientPendingForTest()

				if rep, err := rec2.ReconcileViaScheduler(ctx, fix.swarmID); err != nil || rep.Applied != 1 {
					t.Fatalf("retry ReconcileViaScheduler: rep=%+v err=%v", rep, err)
				}
				ambig.mu.Lock()
				if len(ambig.rawFactJSONs) < 2 || ambig.rawFactJSONs[0] != ambig.rawFactJSONs[1] {
					ambig.mu.Unlock()
					t.Fatalf("resubmitted ChangeFact drifted: %v", ambig.rawFactJSONs)
				}
				ambig.mu.Unlock()
				m := rec2.MetricsSnapshot()
				if m.FactResubmissions != 1 {
					t.Fatalf("FactResubmissions=%d, want 1", m.FactResubmissions)
				}
				if forwardBefore && m.FactDuplicates != 1 {
					t.Fatalf("FactDuplicates=%d, want 1 when first send committed", m.FactDuplicates)
				}
				if !forwardBefore && m.FactDuplicates != 0 {
					t.Fatalf("FactDuplicates=%d, want 0 when first send dropped before commit", m.FactDuplicates)
				}
			})
		}
	})

	t.Run("bounded_pages_and_blocked_record_fail_closed", func(t *testing.T) {
		ctx := context.Background()
		clk, fix, graphPath, _, downClaimID, provScope := setupStale(t)
		wakeDB := filepath.Join(fix.dir, "eventum", "prov_bounded_wake.db")
		realWake := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "prov-bounded-owner", clk, []string{"provenance."})
		defer realWake.Close()

		recInit, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{
				WakePort: realWake, Namespace: defaultProvenanceNamespace,
				Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
				WriterID: "prov-bounded-owner", AutoHandoff: false,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := recInit.SchedulerHandoffToEventum(ctx, fix.swarmID, "prov-bounded-owner"); err != nil {
			recInit.Stop()
			t.Fatalf("SchedulerHandoffToEventum: %v", err)
		}
		recInit.Stop()

		var seqs [3]uint64
		for i := 0; i < 3; i++ {
			s := int64(i + 1)
			rcpt, err := realWake.RecordChange(ctx, trigger.ChangeFact{
				Topic:         trigger.TopicProvenanceChanged,
				Namespace:     defaultProvenanceNamespace,
				Source:        "nectere-provenance",
				ID:            fmt.Sprintf("prov.page.%d", i+1),
				OccurredAt:    clk.Now().Add(time.Duration(i) * time.Second),
				Scope:         provScope,
				RecordRef:     fmt.Sprintf("provenance.seq.%020d.page", i+1),
				PayloadDigest: contract.Digest(vestigium.DigestString(fmt.Sprintf("page-%d", i+1))),
				SourceSeq:     &s,
				GraphID:       sanitizeProvenanceGraphID(fix.swarmID),
			}, trigger.WithDeferWake(true))
			if err != nil {
				t.Fatalf("RecordChange page %d: %v", i+1, err)
			}
			seqs[i] = rcpt.Record.Seq
		}
		if !(seqs[0] < seqs[1] && seqs[1] < seqs[2]) {
			t.Fatalf("expected strictly increasing seqs, got %v", seqs)
		}

		recheckSHA := vestigium.DigestString("recheck-bounded-v2")
		var totalVerifyCalls atomic.Int32
		pageLim := eventumReviewPageLimits{MaxRows: 1, MaxScannedRecords: 1, MaxBytes: 64 * 1024}

		rec1, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{
				WakePort: realWake, Namespace: defaultProvenanceNamespace,
				Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
				WriterID: "prov-bounded-owner", PageLimits: pageLim,
				CrashHook: func(_ context.Context, pt eventumReviewCrashPoint, _ string) error {
					if pt == reviewCrashAfterPage {
						return errors.New("simulated crash at " + string(pt))
					}
					return nil
				},
			},
			AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				totalVerifyCalls.Add(1)
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: recheckSHA, CompletedAt: clk.Now(), ReceiptRef: "buildbroker:bounded"}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec1.ReconcileViaScheduler(ctx, fix.swarmID); err == nil || !strings.Contains(err.Error(), string(reviewCrashAfterPage)) {
			rec1.Stop()
			t.Fatalf("expected crash after page 1, got %v", err)
		}
		progBefore, okProg, err := rec1.ConsumerProgressForTest(ctx, fix.swarmID)
		if err != nil || !okProg || progBefore.PageScanCursor < seqs[0] || progBefore.PageScanCursor >= seqs[2] || progBefore.PendingAckThroughSeq != 0 {
			rec1.Stop()
			t.Fatalf("unexpected page-1 checkpoint: ok=%t prog=%+v seqs=%v err=%v", okProg, progBefore, seqs, err)
		}
		wsBefore, _, _ := realWake.LookupScopedWake(ctx, provScope)
		if wsBefore.AckedThroughSeq != 0 || !wsBefore.Dirty || wsBefore.PendingFacts < 3 {
			rec1.Stop()
			t.Fatalf("WakePort must remain unacked after page-1 crash: %+v", wsBefore)
		}
		rec1.Stop()

		gBefore, _ := vestigium.Load(graphPath)
		downBefore, _ := gBefore.Get(downClaimID)

		blkWake := &blockedReadWakePort{WakePort: realWake}
		blkWake.blockNext.Store(true)
		var verifyDuringBlocked atomic.Int32
		recBlk, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{
				WakePort: blkWake, Namespace: defaultProvenanceNamespace,
				Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
				WriterID: "prov-bounded-owner", PageLimits: pageLim,
			},
			AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				verifyDuringBlocked.Add(1)
				return provenanceAutoVerifyResult{}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		recBlk.DropTransientPendingForTest()
		if _, err := recBlk.ReconcileViaScheduler(ctx, fix.swarmID); err == nil {
			recBlk.Stop()
			t.Fatal("expected blocked journal record error")
		} else if loc, isBlk := trigger.BlockedLocationOf(err); !isBlk || loc.Seq != progBefore.PageScanCursor+1 {
			recBlk.Stop()
			t.Fatalf("expected BlockedRecordError at seq %d, got isBlk=%t loc=%+v err=%v", progBefore.PageScanCursor+1, isBlk, loc, err)
		}
		if verifyDuringBlocked.Load() != 0 {
			recBlk.Stop()
			t.Fatalf("blocked journal read must not invoke AutoVerify, got %d", verifyDuringBlocked.Load())
		}
		progAfter, _, _ := recBlk.ConsumerProgressForTest(ctx, fix.swarmID)
		if progAfter.PageScanCursor != progBefore.PageScanCursor ||
			progAfter.PendingAckThroughSeq != 0 ||
			progAfter.PendingAckReceiptRef != "" ||
			progAfter.LastAckedThroughSeq != progBefore.LastAckedThroughSeq {
			recBlk.Stop()
			t.Fatalf("blocked read mutated consumer progress/cursor! before=%+v after=%+v", progBefore, progAfter)
		}
		wsAfter, _, _ := realWake.LookupScopedWake(ctx, provScope)
		if wsAfter.AckedThroughSeq != wsBefore.AckedThroughSeq ||
			wsAfter.LastAckReceipt != wsBefore.LastAckReceipt ||
			wsAfter.Dirty != wsBefore.Dirty ||
			wsAfter.PendingFacts != wsBefore.PendingFacts {
			recBlk.Stop()
			t.Fatalf("blocked read mutated WakePort ack/dirty state! before=%+v after=%+v", wsBefore, wsAfter)
		}
		mBlk := recBlk.MetricsSnapshot()
		if mBlk.BlockedRecords != 1 || mBlk.AckCalls != 0 {
			recBlk.Stop()
			t.Fatalf("expected BlockedRecords=1 AckCalls=0, got %+v", mBlk)
		}
		gAfterBlk, _ := vestigium.Load(graphPath)
		downAfterBlk, _ := gAfterBlk.Get(downClaimID)
		if downAfterBlk.Revision != downBefore.Revision || downAfterBlk.EvidenceSHA256 != downBefore.EvidenceSHA256 || downAfterBlk.Stale != downBefore.Stale {
			recBlk.Stop()
			t.Fatalf("blocked read mutated graph claim! before=%+v after=%+v", downBefore, downAfterBlk)
		}
		recBlk.Stop()

		recResume, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{
				WakePort: realWake, Namespace: defaultProvenanceNamespace,
				Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
				WriterID: "prov-bounded-owner", PageLimits: pageLim,
			},
			AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				totalVerifyCalls.Add(1)
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: recheckSHA, CompletedAt: clk.Now(), ReceiptRef: "buildbroker:bounded"}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer recResume.Stop()
		recResume.DropTransientPendingForTest()

		if _, err := recResume.ReconcileViaScheduler(ctx, fix.swarmID); err != nil {
			t.Fatalf("resume ReconcileViaScheduler: %v", err)
		}
		gFinal, _ := vestigium.Load(graphPath)
		downFinal, _ := gFinal.Get(downClaimID)
		if downFinal.Revision != 2 || downFinal.EvidenceSHA256 != recheckSHA || downFinal.Stale {
			t.Fatalf("final claim mismatch after bounded resume: rev=%d sha=%s stale=%t", downFinal.Revision, downFinal.EvidenceSHA256, downFinal.Stale)
		}
		if totalVerifyCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 AutoVerify call across resume, got %d", totalVerifyCalls.Load())
		}
		wsFinal, _, _ := realWake.LookupScopedWake(ctx, provScope)
		if wsFinal.AckedThroughSeq != wsFinal.HighestFactSeq || wsFinal.Dirty || wsFinal.PendingFacts != 0 {
			t.Fatalf("expected full ack after bounded resume, got %+v", wsFinal)
		}
		if mRes := recResume.MetricsSnapshot(); mRes.WakeReadCalls < 2 {
			t.Fatalf("expected >=2 bounded ReadChanges calls for remaining pages, got %d", mRes.WakeReadCalls)
		}
	})

	t.Run("ack_crash_retries_ack_alone", func(t *testing.T) {
		for _, crashPt := range []eventumReviewCrashPoint{
			reviewCrashAfterConsumerCommitNoAck,
			reviewCrashAfterAckBeforeHostClear,
		} {
			t.Run(string(crashPt), func(t *testing.T) {
				ctx := context.Background()
				clk, fix, graphPath, _, downClaimID, provScope := setupStale(t)
				wakeDB := filepath.Join(fix.dir, "eventum", "prov_ack_wake.db")
				realWake := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "prov-ack-owner", clk, []string{"provenance."})

				recheckSHA := vestigium.DigestString("recheck-ack-only")
				var verifyCalls atomic.Int32
				rec1, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
					DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{
						WakePort: realWake, Namespace: defaultProvenanceNamespace,
						Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
						WriterID: "prov-ack-owner", AutoHandoff: true,
						CrashHook: func(_ context.Context, pt eventumReviewCrashPoint, _ string) error {
							if pt == crashPt {
								return errors.New("simulated crash at " + string(pt))
							}
							return nil
						},
					},
					AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
						verifyCalls.Add(1)
						if ref.TaskName != "down_task" {
							return provenanceAutoVerifyResult{}, nil
						}
						return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: recheckSHA, CompletedAt: clk.Now(), ReceiptRef: "buildbroker:ack-crash"}, nil
					},
				})
				if err != nil {
					_ = realWake.Close()
					t.Fatal(err)
				}
				if _, err := rec1.ReconcileViaScheduler(ctx, fix.swarmID); err == nil || !strings.Contains(err.Error(), string(crashPt)) {
					rec1.Stop()
					_ = realWake.Close()
					t.Fatalf("expected crash at %s, got %v", crashPt, err)
				}
				progMid, okProg, err := rec1.ConsumerProgressForTest(ctx, fix.swarmID)
				if err != nil || !okProg || progMid.PendingAckThroughSeq == 0 || progMid.PendingAckReceiptRef == "" {
					rec1.Stop()
					_ = realWake.Close()
					t.Fatalf("expected saved pending ack receipt before crash, got ok=%t prog=%+v err=%v", okProg, progMid, err)
				}
				if _, _, _, valid := trigger.ParseScopedAckReceipt(progMid.PendingAckReceiptRef); !valid {
					rec1.Stop()
					_ = realWake.Close()
					t.Fatalf("invalid saved ack receipt ref %q", progMid.PendingAckReceiptRef)
				}
				savedReceipt := progMid.PendingAckReceiptRef
				wsMid, _, _ := realWake.LookupScopedWake(ctx, provScope)
				if crashPt == reviewCrashAfterConsumerCommitNoAck && wsMid.AckedThroughSeq != 0 {
					rec1.Stop()
					_ = realWake.Close()
					t.Fatalf("WakePort unexpectedly acked before crash: %+v", wsMid)
				}
				if crashPt == reviewCrashAfterAckBeforeHostClear && (wsMid.AckedThroughSeq != wsMid.HighestFactSeq || wsMid.LastAckReceipt != savedReceipt) {
					rec1.Stop()
					_ = realWake.Close()
					t.Fatalf("expected WakePort acked prior to post-ack host-clear crash: %+v want receipt=%s", wsMid, savedReceipt)
				}
				rec1.Stop()
				_ = realWake.Close()

				gMid, _ := vestigium.Load(graphPath)
				cMid, _ := gMid.Get(downClaimID)
				if cMid.Revision != 2 || cMid.EvidenceSHA256 != recheckSHA || cMid.Stale {
					t.Fatalf("expected rev=2 applied prior to ack crash, got rev=%d sha=%s stale=%t", cMid.Revision, cMid.EvidenceSHA256, cMid.Stale)
				}

				reopenedWake := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "prov-ack-owner", clk, []string{"provenance."})
				defer reopenedWake.Close()
				rec2, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
					DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{
						WakePort: reopenedWake, Namespace: defaultProvenanceNamespace,
						Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
						WriterID: "prov-ack-owner", AutoHandoff: true,
					},
					AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
						verifyCalls.Add(1)
						return provenanceAutoVerifyResult{}, errors.New("unexpected AutoVerify during ack-only recovery")
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer rec2.Stop()
				rec2.DropTransientPendingForTest()

				ackedCount, err := rec2.RecoverPendingAcks(ctx)
				if err != nil || ackedCount != 1 {
					t.Fatalf("RecoverPendingAcks: count=%d err=%v", ackedCount, err)
				}
				m := rec2.MetricsSnapshot()
				if m.AckRetries != 1 || m.AckCalls != 1 || m.WakeReadCalls != 0 || m.JournalReadsDuringAckOnly != 0 || m.ConsumerRunsDuringAckOnly != 0 || verifyCalls.Load() != 1 {
					t.Fatalf("ack-only recovery violated isolation bounds: metrics=%+v verifyCalls=%d", m, verifyCalls.Load())
				}
				if crashPt == reviewCrashAfterAckBeforeHostClear && m.AckDuplicates != 1 {
					t.Fatalf("expected idempotent AckDuplicates=1, got %+v", m)
				}
				wsAfter, _, _ := reopenedWake.LookupScopedWake(ctx, provScope)
				if wsAfter.AckedThroughSeq != wsAfter.HighestFactSeq || wsAfter.LastAckReceipt != savedReceipt || wsAfter.Dirty {
					t.Fatalf("unexpected WakePort state after ack retry: %+v want receipt=%s", wsAfter, savedReceipt)
				}
				progAfter, _, _ := rec2.ConsumerProgressForTest(ctx, fix.swarmID)
				if progAfter.PendingAckThroughSeq != 0 || progAfter.PendingAckReceiptRef != "" || progAfter.LastAckedReceiptRef != savedReceipt {
					t.Fatalf("expected cleared pending ack and preserved last_acked receipt, got %+v", progAfter)
				}
			})
		}
	})

	t.Run("graph_visibility_faults", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			fault          contract.FaultPoint
			wantPreRev     uint64
			wantRecApplied int
			wantRecPostimg int
		}{
			{"before_graph_commit", contract.FaultBeforeGraphCommit, 1, 1, 0},
			{"after_graph_commit", contract.FaultAfterGraphCommit, 2, 0, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				clk, fix, graphPath, _, downClaimID, provScope := setupStale(t)
				wakeDB := filepath.Join(fix.dir, "eventum", "prov_vis_wake.db")
				realWake := openTestProvWakePort(t, ctx, wakeDB, defaultProvenanceNamespace, "prov-vis-owner", clk, []string{"provenance."})
				defer realWake.Close()

				recheckSHA := vestigium.DigestString("recheck-vis-" + tc.name)
				recFault, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
					DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
					Faults: faultPointFunc(func(_ context.Context, pt contract.FaultPoint) error {
						if pt == tc.fault {
							return errors.New("simulated fault at " + string(pt))
						}
						return nil
					}),
					Wake: &eventumProvenanceWakeOptions{
						WakePort: realWake, Namespace: defaultProvenanceNamespace,
						Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
						WriterID: "prov-vis-owner", AutoHandoff: true,
					},
					AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
						return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: recheckSHA, CompletedAt: clk.Now(), ReceiptRef: "buildbroker:vis"}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := recFault.ReconcileViaScheduler(ctx, fix.swarmID); err == nil || !strings.Contains(err.Error(), "simulated fault") {
					recFault.Stop()
					t.Fatalf("expected simulated fault at %s, got %v", tc.fault, err)
				}
				wsMid, _, _ := realWake.LookupScopedWake(ctx, provScope)
				if wsMid.AckedThroughSeq != 0 {
					recFault.Stop()
					t.Fatalf("WakePort must NOT ack when graph apply faulted: %+v", wsMid)
				}
				progMid, _, _ := recFault.ConsumerProgressForTest(ctx, fix.swarmID)
				if progMid.PendingAckThroughSeq != 0 {
					recFault.Stop()
					t.Fatalf("must NOT stage PendingScopedAck when graph apply faulted: %+v", progMid)
				}
				unresolvedMid, uErr := recFault.store.UnresolvedApplyIntentCount(ctx, defaultProvenanceNamespace, sanitizeProvenanceGraphID(fix.swarmID))
				recFault.Stop()
				if uErr != nil || unresolvedMid != 1 {
					t.Fatalf("unresolved intents after graph fault=(%d,%v), want 1", unresolvedMid, uErr)
				}

				gMid, _ := vestigium.Load(graphPath)
				cMid, _ := gMid.Get(downClaimID)
				if cMid.Revision != tc.wantPreRev {
					t.Fatalf("pre-recovery rev=%d, want %d", cMid.Revision, tc.wantPreRev)
				}

				recRec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
					DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{
						WakePort: realWake, Namespace: defaultProvenanceNamespace,
						Tenant: defaultEventumReviewTenant, Application: defaultEventumReviewApplication,
						WriterID: "prov-vis-owner", AutoHandoff: true,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer recRec.Stop()
				recRec.DropTransientPendingForTest()

				rep, err := recRec.ReconcileViaScheduler(ctx, fix.swarmID)
				if err != nil || rep.RecoveredApplied != tc.wantRecApplied || rep.RecoveredPostimage != tc.wantRecPostimg || rep.Applied != 0 {
					t.Fatalf("recovery report=%+v err=%v, want recApplied=%d recPostimage=%d applied=0", rep, err, tc.wantRecApplied, tc.wantRecPostimg)
				}
				gFinal, _ := vestigium.Load(graphPath)
				cFinal, _ := gFinal.Get(downClaimID)
				if cFinal.Revision != 2 || cFinal.EvidenceSHA256 != recheckSHA || cFinal.Stale {
					t.Fatalf("recovered claim=(rev=%d sha=%s stale=%t), want (2,%s,false)", cFinal.Revision, cFinal.EvidenceSHA256, cFinal.Stale, recheckSHA)
				}
				wsFinal, _, _ := realWake.LookupScopedWake(ctx, provScope)
				if wsFinal.AckedThroughSeq != wsFinal.HighestFactSeq || wsFinal.Dirty {
					t.Fatalf("expected WakePort acked after recovery, got %+v", wsFinal)
				}
				unresolved, err := recRec.store.UnresolvedApplyIntentCount(ctx, defaultProvenanceNamespace, sanitizeProvenanceGraphID(fix.swarmID))
				if err != nil || unresolved != 0 {
					t.Fatalf("unresolved intents=(%d,%v), want 0", unresolved, err)
				}
			})
		}
	})
}

type deadWakePort struct {
	trigger.WakePort
	failRecord bool
	failDrain  bool
}

func (d *deadWakePort) RecordChange(ctx context.Context, fact trigger.ChangeFact, opts ...trigger.PublishOption) (trigger.ChangeReceipt, error) {
	if d.failRecord {
		return trigger.ChangeReceipt{}, errors.New("wake port record path dead")
	}
	return d.WakePort.RecordChange(ctx, fact, opts...)
}

func (d *deadWakePort) Drain(ctx context.Context) (trigger.DrainOutcome, error) {
	if d.failDrain {
		return trigger.DrainOutcome{}, errors.New("wake port drain path dead")
	}
	return d.WakePort.Drain(ctx)
}

// TestEventumProvenanceWake_DeadWakePathCannotBeMaskedByDirectReconciliation verifies
// that when the WakePort fails (RecordChange or Drain) on an Eventum-owned scope, the
// reconciler fails closed with zero Observe/AutoVerify/Apply fallback, and does not mask
// the dead wake path via direct legacy reconciliation on periodic ticks either.
func TestEventumProvenanceWake_DeadWakePathCannotBeMaskedByDirectReconciliation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failRecord bool
		failDrain  bool
	}{
		{"dead_record_change", true, false},
		{"dead_drain", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			t0 := time.Date(2026, 12, 28, 4, 40, 0, 0, time.UTC)
			clk, fix, graphPath, _, downClaimID, _ := setupStaleProvenanceWakeFixture(t, t0)
			realWake := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "dead_wake.db"), defaultProvenanceNamespace, "dead-owner", clk, []string{"provenance."})
			defer realWake.Close()

			loopClk := newProvLoopTestClock()
			passes := make(chan provLoopPassEvent, 32)
			var observeCalls, verifyCalls atomic.Int32
			rec, err := startEventumProvenanceReconciler(eventumProvenanceConfig{
				DataDir:       fix.dir,
				Clock:         clk,
				LoopClock:     loopClk,
				SweepInterval: defaultProvenanceSweepInterval,
				SwarmMgr:      fix.mgr,
				Mode:          eventumProvenanceModeEventumScheduler,
				OnPassDone: func(cause activity.Cause, remaining int) {
					passes <- provLoopPassEvent{cause: cause, remainingPending: remaining}
				},
				OnObserve: func(_ string) { observeCalls.Add(1) },
				AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
					verifyCalls.Add(1)
					return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString("should-not-apply"), CompletedAt: clk.Now()}, nil
				},
				Wake: &eventumProvenanceWakeOptions{
					WakePort:    &deadWakePort{WakePort: realWake, failRecord: tc.failRecord, failDrain: tc.failDrain},
					Namespace:   defaultProvenanceNamespace,
					WriterID:    "dead-owner",
					AutoHandoff: true,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer rec.Stop()
			waitLoopReady(t, loopClk, passes, defaultProvenanceSweepInterval)

			// Prompt notification and periodic tick must both fail closed without masking via legacy reconcile.
			fix.mgr.NotifyProvenanceEvent(fix.swarmID)
			ev := waitNextPass(t, passes, "dead wake Changed pass")
			if ev.cause != activity.Changed {
				t.Fatalf("expected Changed pass, got %v", ev.cause)
			}
			t30 := clk.Now().Add(30 * time.Second)
			advanceClockTo(t, clk, t30)
			loopClk.waitArmed(t, 1, defaultProvenanceSweepInterval)
			loopClk.fireAt(t, 0, t30)
			waitReconcileAndSettle(t, passes, "dead wake Reconcile pass")

			if observeCalls.Load() != 0 || verifyCalls.Load() != 0 {
				t.Fatalf("dead wake path masked by direct reconciliation: observe=%d verify=%d", observeCalls.Load(), verifyCalls.Load())
			}
			g, _ := vestigium.Load(graphPath)
			c, _ := g.Get(downClaimID)
			if c.Revision != 1 || !c.Stale {
				t.Fatalf("claim mutated despite dead wake path: rev=%d stale=%t", c.Revision, c.Stale)
			}
			if _, err := rec.ReconcileLegacySwarm(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
				t.Fatalf("legacy sweep must remain fenced during dead wake path, got %v", err)
			}
		})
	}
}

// TestEventumProvenanceWake_MultiHopChainAndRecheckCandidateHygiene verifies that
// self-write digest suppression does not break A->B->C multi-hop convergence, that
// settled ProvenanceRecheckCandidate revises in place with zero orphan claims, that
// revoked/manual claims stay untouched and surface attention once, and that
// buildProvenanceChangeFact sanitizes unsafe swarm IDs cleanly.
func TestEventumProvenanceWake_MultiHopChainAndRecheckCandidateHygiene(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 4, 45, 0, 0, time.UTC)

	t.Run("three_hop_chain_converges_via_rescan", func(t *testing.T) {
		clk := newWakeTestClock(t0)
		loopClk := newProvLoopTestClock()
		passes := make(chan provLoopPassEvent, 64)
		fix := setupProvenanceSwarmFixture(t, t0)
		a := fix.settleTask(t, "a", "a-v1", "", "")
		b := fix.settleTask(t, "b", "b-v1", "", "")
		c := fix.settleTask(t, "c", "c-v1", "", "")
		tgt, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
		aID, bID, cID := provenance.ClaimID(a.TaskID), provenance.ClaimID(b.TaskID), provenance.ClaimID(c.TaskID)
		mk := func(rec *swarm.TaskRecord, sha string) string {
			raw, _ := json.Marshal(provenance.HandoffEvidence{TaskID: rec.TaskID, TaskName: rec.Name, ResultHash: sha, Generation: rec.Generation, InputsHash: vestigium.DigestString(rec.Name)})
			return string(raw)
		}
		if err := os.Remove(tgt.GraphPath); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if err := vestigium.Update(tgt.GraphPath, func(g *vestigium.Graph) error {
			for _, ci := range []vestigium.ClaimInput{
				{ID: aID, Statement: mk(a, vestigium.DigestString("a1")), EvidenceSHA256: vestigium.DigestString("a1"), Author: "nectere/nexum", Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: vestigium.DigestString("cap"), VerificationMethod: "provenance"},
				{ID: bID, Statement: mk(b, vestigium.DigestString("b1")), EvidenceSHA256: vestigium.DigestString("b1"), Author: "nectere/nexum", Dependencies: []string{aID}, Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: vestigium.DigestString("cap"), VerificationMethod: "provenance"},
				{ID: cID, Statement: mk(c, vestigium.DigestString("c1")), EvidenceSHA256: vestigium.DigestString("c1"), Author: "nectere/nexum", Dependencies: []string{bID}, Confidence: 1, Expiry: t0.Add(24 * time.Hour), CapsuleSHA256: vestigium.DigestString("cap"), VerificationMethod: "provenance"},
			} {
				if _, err := g.Add(ci, t0); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		rec, err := startEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, LoopClock: loopClk, SwarmMgr: fix.mgr,
			Mode:       eventumProvenanceModeEventumScheduler,
			OnPassDone: func(cause activity.Cause, rem int) { passes <- provLoopPassEvent{cause: cause, remainingPending: rem} },
			Wake:       &eventumProvenanceWakeOptions{AutoHandoff: false},
			AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				return provenanceAutoVerifyResult{Verified: true, EvidenceSHA256: vestigium.DigestString(ref.TaskName + "-v2"), CompletedAt: clk.Now(), ReceiptRef: "buildbroker:" + ref.TaskName}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Stop()
		if _, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "chain-owner"); err != nil {
			t.Fatal(err)
		}
		waitLoopReady(t, loopClk, passes, defaultProvenanceSweepInterval)

		clk.Advance(time.Second)
		a2 := vestigium.DigestString("a-v2")
		if err := vestigium.Update(tgt.GraphPath, func(g *vestigium.Graph) error {
			_, err := g.Revise(vestigium.ClaimRevision{ID: aID, EvidenceSHA256: &a2}, clk.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		fix.mgr.NotifyProvenanceEvent(fix.swarmID)
		deadline := time.NewTimer(provTestWallTimeout)
		defer deadline.Stop()
		for {
			select {
			case ev := <-passes:
				if ev.cause == activity.Changed && ev.remainingPending == 0 {
					g, _ := vestigium.Load(tgt.GraphPath)
					cb, _ := g.Get(bID)
					cc, _ := g.Get(cID)
					if cb.Revision == 2 && !cb.Stale && cc.Revision == 2 && !cc.Stale {
						return
					}
				}
			case <-deadline.C:
				t.Fatal("timed out waiting for A->B->C multi-hop convergence under WakePort")
			}
		}
	})

	t.Run("recheck_candidate_and_revoked_claim_and_fact_hygiene", func(t *testing.T) {
		clk, fix, graphPath, _, downID, _ := setupStaleProvenanceWakeFixture(t, t0)
		rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr,
			Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Stop()

		// Without AutoVerify or candidate, down is manual -> surfaces attention once.
		rep1, err := rec.ReconcileViaScheduler(ctx, fix.swarmID)
		if err != nil || rep1.Applied != 0 || rep1.AttentionSurfaced != 1 {
			t.Fatalf("manual pass: rep=%+v err=%v", rep1, err)
		}
		// Settled rework candidate revises down in place with zero orphan claims.
		reworkSHA := vestigium.DigestString("rework-cand-v2")
		fix.settleTask(t, "rework_task", "rework-v2", downID, reworkSHA)
		rep2, err := rec.ReconcileViaScheduler(ctx, fix.swarmID)
		if err != nil || rep2.Applied != 1 {
			t.Fatalf("candidate pass: rep=%+v err=%v", rep2, err)
		}
		g, _ := vestigium.Load(graphPath)
		if g.Len() != 2 {
			t.Fatalf("expected 2 claims (no orphan), got %d", g.Len())
		}
		cd, _ := g.Get(downID)
		if cd.Revision != 2 || cd.Stale {
			t.Fatalf("candidate did not revise in place: rev=%d stale=%t", cd.Revision, cd.Stale)
		}

		// Revoked claim is never unrevoked or silently rewritten.
		clk.Advance(time.Second)
		revokedID := "task-revoked-e03"
		if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
			_, err := g.Add(vestigium.ClaimInput{
				ID:               revokedID,
				Statement:        "revoked claim",
				EvidenceSHA256:   vestigium.DigestString("revoked-e03"),
				Author:           "nectere/nexum",
				Confidence:       1,
				Expiry:           t0.Add(24 * time.Hour),
				Revoked:          true,
				RevocationReason: "compromised_signer_key",
			}, clk.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		rep3, err := rec.ReconcileViaScheduler(ctx, fix.swarmID)
		if err != nil || rep3.Applied != 0 || rep3.Quarantined == 0 {
			t.Fatalf("revoked pass: rep=%+v err=%v", rep3, err)
		}
		gRev, _ := vestigium.Load(graphPath)
		cu, _ := gRev.Get(revokedID)
		if !cu.Revoked {
			t.Fatal("revoked claim was unrevoked")
		}

		// ChangeFact hygiene on unsafe swarm ID containing traversal/slashes/spaces.
		sd := contract.Digest(vestigium.DigestString("state-hygiene"))
		fact, _, err := buildProvenanceChangeFact(defaultProvenanceNamespace, "t/../1", "app 2", "nectere-provenance", "../weird/swarm id", 1, sd, sd, "drift", clk)
		if err != nil {
			t.Fatalf("buildProvenanceChangeFact hygiene failed: %v", err)
		}
		ev, err := fact.Event()
		if err != nil {
			t.Fatalf("fact.Event: %v", err)
		}
		if err := trigger.ValidateChangeFact(ev); err != nil {
			t.Fatalf("ValidateChangeFact: %v", err)
		}
	})
}
