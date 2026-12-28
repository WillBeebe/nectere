package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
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

// TestEventumProvenanceWake_Deterministic30sLegacyVsEventumComparison compares the 30s
// legacy sweep against Eventum WakePort scheduling using deterministic clocks in separate
// stores across: (1) all-idle, (2) one changed scope, and (3) simultaneous multi-scope changes.
// All evidence digests derive from stable (scenario, scope, role, version) keys (never SwarmID).
// Eventum drains via the real Manager.NotifyProvenanceEvent wake path (never direct ReconcileViaScheduler),
// and ticks fire at exact t0+30s/60s/90s with synchronized loop readiness and OnPassDone barriers.
func TestEventumProvenanceWake_Deterministic30sLegacyVsEventumComparison(t *testing.T) {
	type scopeSpec struct {
		name    string
		changed bool
	}

	scenarios := []struct {
		name   string
		scopes []scopeSpec
	}{
		{
			name: "all_idle",
			scopes: []scopeSpec{
				{name: "s1", changed: false},
				{name: "s2", changed: false},
				{name: "s3", changed: false},
			},
		},
		{
			name: "one_changed_scope",
			scopes: []scopeSpec{
				{name: "changed", changed: true},
				{name: "quiet1", changed: false},
				{name: "quiet2", changed: false},
			},
		},
		{
			name: "simultaneous_multi_scope",
			scopes: []scopeSpec{
				{name: "m1", changed: true},
				{name: "m2", changed: true},
				{name: "m3", changed: true},
			},
		},
	}

	type runStats struct {
		idleScans              int64
		observeCalls           int64
		boundedRecoveryChecks  int64
		journalReads           int64
		journalScannedRows     int64
		factsSubmitted         int64
		verifyCalls            int64
		appliedTotal           int64
		drained                bool
		drainedBeforeFirstTick bool
		timeToDrain            time.Duration
		upHeads                map[string]string
		downHeads              map[string]string
		appliedByScope         map[string]int64
		verifyByScope          map[string]int64
		observeByScope         map[string]int64
		wakeFactsByScope       map[string]int64
		wakeReadsByScope       map[string]int64
	}

	runHarness := func(t *testing.T, scenarioName string, mode eventumProvenanceMode, specs []scopeSpec) runStats {
		t.Helper()
		t.Setenv(swarm.EnvGuidedReview, "")
		ctx := context.Background()
		t0 := time.Date(2026, 12, 28, 4, 20, 0, 0, time.UTC)
		clk := newWakeTestClock(t0)
		loopClk := newProvLoopTestClock()
		passes := make(chan provLoopPassEvent, 256)
		dir := t.TempDir()

		mgr, err := swarm.NewManager(newRecordingWakeLS(), dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
		t.Cleanup(mgr.Close)

		type swarmFixture struct {
			spec        scopeSpec
			swarmID     string
			graphPath   string
			upClaimID   string
			downClaimID string
			wantUpV2    string
			wantDownV1  string
			wantDownV2  string
			baseDownGen uint64
			scope       trigger.ConsumerScope
		}
		fixtures := make([]swarmFixture, 0, len(specs))
		scopeNameBySwarm := make(map[string]string, len(specs))
		scopeNameByGraphID := make(map[string]string, len(specs))

		for _, sp := range specs {
			coordConv := "coord-" + sp.name
			snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
				Title:             "Cmp-" + scenarioName + "-" + sp.name,
				GoalPurpose:       "Compare legacy 30s vs Eventum provenance",
				CoordinatorConvID: coordConv,
				AutoSettle:        true,
			})
			if err != nil {
				t.Fatalf("InitSwarm(%s): %v", sp.name, err)
			}
			wMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "worker",
			})
			if err != nil {
				t.Fatal(err)
			}
			vMem, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "verifier", StartParked: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			subFix := &provTestFixture{dir: dir, mgr: mgr, swarmID: snap.SwarmID, coord: coordConv, worker: wMem.ConversationID, verif: vMem.ConversationID}
			up := subFix.settleTask(t, "up", "up-v1-"+sp.name, "", "")
			down := subFix.settleTask(t, "down", "down-v1-"+sp.name, "", "")
			tgt, _ := mgr.ProvenanceGraphTarget(snap.SwarmID)

			upV1 := stableEvidenceSHA(scenarioName, sp.name, "up", "v1")
			downV1 := stableEvidenceSHA(scenarioName, sp.name, "down", "v1")
			capSHA := stableEvidenceSHA(scenarioName, sp.name, "cap", "v1")
			upID, downID := seedStableProvenanceGraphClaims(t, tgt.GraphPath, t0, up, down, upV1, downV1, scenarioName+"|"+sp.name, capSHA, "provenance")

			fixtures = append(fixtures, swarmFixture{
				spec:        sp,
				swarmID:     snap.SwarmID,
				graphPath:   tgt.GraphPath,
				upClaimID:   upID,
				downClaimID: downID,
				wantUpV2:    stableEvidenceSHA(scenarioName, sp.name, "up", "v2"),
				wantDownV1:  downV1,
				wantDownV2:  stableEvidenceSHA(scenarioName, sp.name, "down", "v2"),
				baseDownGen: down.Generation,
				scope:       provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, snap.SwarmID, trigger.ConsumerProvenance),
			})
			scopeNameBySwarm[snap.SwarmID] = sp.name
			scopeNameByGraphID[sanitizeProvenanceGraphID(snap.SwarmID)] = sp.name
		}

		var (
			mu             sync.Mutex
			verifyByScope  = make(map[string]int64, len(specs))
			appliedByScope = make(map[string]int64, len(specs))
			observeByScope = make(map[string]int64, len(specs))
			verifyTotal    atomic.Int64
			appliedTotal   atomic.Int64
			cw             *countingWakePort
		)
		pageLim := eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 8, MaxBytes: 64 * 1024}

		cfg := eventumProvenanceConfig{
			DataDir:       dir,
			Clock:         clk,
			LoopClock:     loopClk,
			SweepInterval: defaultProvenanceSweepInterval,
			SwarmMgr:      mgr,
			Mode:          mode,
			OnPassDone: func(cause activity.Cause, remainingPending int) {
				passes <- provLoopPassEvent{cause: cause, remainingPending: remainingPending}
			},
			OnObserve: func(sid string) {
				name := scopeNameBySwarm[sid]
				if name == "" {
					name = sid
				}
				mu.Lock()
				observeByScope[name]++
				mu.Unlock()
			},
			AutoVerify: func(_ context.Context, sid string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				scopeName := scopeNameBySwarm[sid]
				if scopeName == "" {
					return provenanceAutoVerifyResult{}, fmt.Errorf("unknown swarmID %q in AutoVerify", sid)
				}
				verifyTotal.Add(1)
				mu.Lock()
				verifyByScope[scopeName]++
				mu.Unlock()
				if ref.TaskName != "down" {
					return provenanceAutoVerifyResult{}, nil
				}
				return provenanceAutoVerifyResult{
					Verified:           true,
					EvidenceSHA256:     stableEvidenceSHA(scenarioName, scopeName, "down", "v2"),
					VerificationMethod: "provenance",
					CompletedAt:        clk.Now(),
					ReceiptRef:         "buildbroker:cmp:" + scenarioName + ":" + scopeName,
				}, nil
			},
			OnRescan: func(graphID string, out contract.ApplyOutcome) {
				if out.Status == contract.ApplyApplied {
					appliedTotal.Add(1)
					name := scopeNameByGraphID[graphID]
					if name == "" {
						name = graphID
					}
					mu.Lock()
					appliedByScope[name]++
					mu.Unlock()
				}
			},
		}
		if mode == eventumProvenanceModeEventumScheduler {
			realWake := openTestProvWakePort(t, ctx, filepath.Join(dir, "eventum", "cmp_wake.db"), defaultProvenanceNamespace, "eventum-cmp-host", clk, []string{"provenance."})
			t.Cleanup(func() { _ = realWake.Close() })
			cw = newCountingWakePort(realWake, pageLim)
			cfg.Wake = &eventumProvenanceWakeOptions{
				WakePort:    cw,
				Namespace:   defaultProvenanceNamespace,
				Tenant:      defaultEventumReviewTenant,
				Application: defaultEventumReviewApplication,
				WriterID:    "", // multi-scope host: each scope binds its own distinct owner via handoff
				PageLimits:  pageLim,
				AutoHandoff: false,
			}
		}

		rec, err := newEventumProvenanceReconciler(cfg)
		if err != nil {
			t.Fatalf("newEventumProvenanceReconciler(%s): %v", mode, err)
		}
		defer rec.Stop()

		if mode == eventumProvenanceModeEventumScheduler {
			for _, fx := range fixtures {
				ownerID := "eventum-cmp-" + fx.spec.name
				if _, err := rec.SchedulerHandoffToEventum(ctx, fx.swarmID, ownerID); err != nil {
					t.Fatalf("SchedulerHandoffToEventum(%s): %v", fx.spec.name, err)
				}
			}
		}

		rec.Start()
		waitLoopReady(t, loopClk, passes, defaultProvenanceSweepInterval)

		baseM := rec.MetricsSnapshot()
		if verifyTotal.Load() != 0 || appliedTotal.Load() != 0 {
			t.Fatalf("[%s] unexpected work during startup/handoff: verify=%d applied=%d", mode, verifyTotal.Load(), appliedTotal.Load())
		}
		mu.Lock()
		observeByScope = make(map[string]int64, len(specs))
		mu.Unlock()

		wantChanged := 0
		for _, fx := range fixtures {
			if fx.spec.changed {
				wantChanged++
			}
		}
		hasChanges := wantChanged > 0

		allChangedDrained := func() bool {
			for _, fx := range fixtures {
				if !fx.spec.changed {
					continue
				}
				g, gErr := vestigium.Load(fx.graphPath)
				if gErr != nil {
					return false
				}
				c, ok := g.Get(fx.downClaimID)
				if !ok || c.Revision != 2 || c.EvidenceSHA256 != fx.wantDownV2 || c.Stale {
					return false
				}
				if mode == eventumProvenanceModeEventumScheduler {
					ws, ok, wErr := cw.LookupScopedWake(ctx, fx.scope)
					wantWriter := scopedEpochWriterID("eventum-cmp-"+fx.spec.name, 2)
					if wErr != nil || !ok || ws.AckedThroughSeq == 0 || ws.AckedThroughSeq != ws.HighestFactSeq || ws.Dirty || ws.WakeActive || ws.PendingFacts != 0 || ws.ActiveWriterID != wantWriter {
						return false
					}
				}
			}
			return true
		}

		injectAt := advanceClockTo(t, clk, t0.Add(time.Second))
		for _, fx := range fixtures {
			if !fx.spec.changed {
				continue
			}
			rev := fx.wantUpV2
			if err := vestigium.Update(fx.graphPath, func(g *vestigium.Graph) error {
				_, err := g.Revise(vestigium.ClaimRevision{ID: fx.upClaimID, EvidenceSHA256: &rev}, injectAt)
				return err
			}); err != nil {
				t.Fatal(err)
			}
		}

		var (
			drained                bool
			drainedBeforeFirstTick bool
			drainedAt              time.Time
			postDrainM             eventumProvenanceMetricsSnapshot
		)

		if mode == eventumProvenanceModeEventumScheduler {
			for _, fx := range fixtures {
				if fx.spec.changed {
					mgr.NotifyProvenanceEvent(fx.swarmID)
				}
			}
			if hasChanges {
				deadline := time.NewTimer(provTestWallTimeout)
				defer deadline.Stop()
				for {
					select {
					case ev := <-passes:
						if ev.cause == activity.Changed && ev.remainingPending == 0 && allChangedDrained() {
							drained = true
							drainedBeforeFirstTick = true
							drainedAt = clk.Now()
							goto eventumDrained
						}
					case <-deadline.C:
						t.Fatalf("eventum wake path failed to drain %d changed scope(s) before first 30s tick", wantChanged)
					}
				}
			}
		eventumDrained:
			postDrainM = rec.MetricsSnapshot()
		} else if hasChanges {
			advanceClockTo(t, clk, t0.Add(29*time.Second))
			if appliedTotal.Load() != 0 {
				t.Fatalf("legacy applied %d scope(s) before first 30s tick", appliedTotal.Load())
			}
			for _, fx := range fixtures {
				if !fx.spec.changed {
					continue
				}
				gPre, _ := vestigium.Load(fx.graphPath)
				cPre, _ := gPre.Get(fx.downClaimID)
				if cPre.Revision != 1 || cPre.EvidenceSHA256 != fx.wantDownV1 || !cPre.Stale {
					t.Fatalf("legacy mutated %s before t0+30s tick: rev=%d sha=%s stale=%t", fx.spec.name, cPre.Revision, cPre.EvidenceSHA256, cPre.Stale)
				}
			}
		}

		for i, offset := range []time.Duration{30 * time.Second, 60 * time.Second, 90 * time.Second} {
			tickTime := t0.Add(offset)
			advanceClockTo(t, clk, tickTime)
			loopClk.waitArmed(t, i+1, defaultProvenanceSweepInterval)
			loopClk.fireAt(t, i, tickTime)
			waitReconcileAndSettle(t, passes, fmt.Sprintf("%s tick t0+%s", mode, offset))
			if hasChanges && !drained && allChangedDrained() {
				drained = true
				drainedAt = clk.Now()
			}
		}

		endM := rec.MetricsSnapshot()
		rec.Stop()
		if mode == eventumProvenanceModeEventumScheduler {
			if endM.WakeReadCalls != postDrainM.WakeReadCalls || endM.ObserveCalls != postDrainM.ObserveCalls || endM.IdleScans != postDrainM.IdleScans {
				t.Fatalf("eventum periodic ticks at t0+30/60/90s caused extra work: postDrain=%+v end=%+v", postDrainM, endM)
			}
		}

		upHeads := make(map[string]string, len(specs))
		downHeads := make(map[string]string, len(specs))
		wakeFactsByScope := make(map[string]int64, len(specs))
		wakeReadsByScope := make(map[string]int64, len(specs))
		for _, fx := range fixtures {
			g, err := vestigium.Load(fx.graphPath)
			if err != nil {
				t.Fatal(err)
			}
			if g.Len() != 2 {
				t.Fatalf("[%s] scope %s graph len=%d, want 2 (no orphan claims)", mode, fx.spec.name, g.Len())
			}
			upC, _ := g.Get(fx.upClaimID)
			downC, _ := g.Get(fx.downClaimID)
			ev, err := provenance.ParseHandoffEvidence(downC.Statement)
			if err != nil {
				t.Fatalf("[%s] scope %s ParseHandoffEvidence: %v", mode, fx.spec.name, err)
			}
			upHeads[fx.spec.name] = fmt.Sprintf("rev=%d:sha=%s:stale=%t:revoked=%t", upC.Revision, upC.EvidenceSHA256, upC.Stale, upC.Revoked)
			downHeads[fx.spec.name] = fmt.Sprintf("rev=%d:sha=%s:stale=%t:revoked=%t:cap=%s:method=%s:task=%s:stmt_sha=%s:gen_delta=%d",
				downC.Revision, downC.EvidenceSHA256, downC.Stale, downC.Revoked,
				downC.CapsuleSHA256, downC.VerificationMethod,
				ev.TaskName, ev.ResultHash, ev.Generation-fx.baseDownGen)
			if cw != nil {
				f, r, _, _, _ := cw.scopeCounts(fx.scope)
				wakeFactsByScope[fx.spec.name] = f
				wakeReadsByScope[fx.spec.name] = r
			}
		}

		if cw != nil {
			_, cwReads, _, _, violations := cw.totalCounts()
			if len(violations) > 0 {
				t.Fatalf("WakePort ReadChanges bound violations: %v", violations)
			}
			if metricReads := endM.WakeReadCalls - baseM.WakeReadCalls; cwReads != metricReads {
				t.Fatalf("WakeReadCalls metric mismatch: WakePort saw %d, metric reported %d", cwReads, metricReads)
			}
		}

		var ttd time.Duration
		if drained {
			ttd = drainedAt.Sub(injectAt)
		}
		return runStats{
			idleScans:              endM.IdleScans - baseM.IdleScans,
			observeCalls:           endM.ObserveCalls - baseM.ObserveCalls,
			boundedRecoveryChecks:  endM.BoundedRecoveryChecks - baseM.BoundedRecoveryChecks,
			journalReads:           endM.WakeReadCalls - baseM.WakeReadCalls,
			journalScannedRows:     endM.WakeScannedRecords - baseM.WakeScannedRecords,
			factsSubmitted:         endM.FactsSubmitted - baseM.FactsSubmitted,
			verifyCalls:            verifyTotal.Load(),
			appliedTotal:           appliedTotal.Load(),
			drained:                drained,
			drainedBeforeFirstTick: drainedBeforeFirstTick,
			timeToDrain:            ttd,
			upHeads:                upHeads,
			downHeads:              downHeads,
			appliedByScope:         appliedByScope,
			verifyByScope:          verifyByScope,
			observeByScope:         observeByScope,
			wakeFactsByScope:       wakeFactsByScope,
			wakeReadsByScope:       wakeReadsByScope,
		}
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			wantChanged := 0
			for _, sp := range sc.scopes {
				if sp.changed {
					wantChanged++
				}
			}
			wantQuiet := len(sc.scopes) - wantChanged

			leg := runHarness(t, sc.name, eventumProvenanceModeLegacy, sc.scopes)
			evt := runHarness(t, sc.name, eventumProvenanceModeEventumScheduler, sc.scopes)

			for _, sp := range sc.scopes {
				capSHA := stableEvidenceSHA(sc.name, sp.name, "cap", "v1")
				wantUp := fmt.Sprintf("rev=1:sha=%s:stale=false:revoked=false", stableEvidenceSHA(sc.name, sp.name, "up", "v1"))
				wantDown := fmt.Sprintf("rev=1:sha=%s:stale=false:revoked=false:cap=%s:method=provenance:task=down:stmt_sha=%s:gen_delta=0",
					stableEvidenceSHA(sc.name, sp.name, "down", "v1"), capSHA, stableEvidenceSHA(sc.name, sp.name, "down", "v1"))
				wantScopeApplies := int64(0)
				if sp.changed {
					wantUp = fmt.Sprintf("rev=2:sha=%s:stale=false:revoked=false", stableEvidenceSHA(sc.name, sp.name, "up", "v2"))
					wantDown = fmt.Sprintf("rev=2:sha=%s:stale=false:revoked=false:cap=%s:method=provenance:task=down:stmt_sha=%s:gen_delta=1",
						stableEvidenceSHA(sc.name, sp.name, "down", "v2"), capSHA, stableEvidenceSHA(sc.name, sp.name, "down", "v2"))
					wantScopeApplies = 1
				}
				if leg.upHeads[sp.name] != wantUp || evt.upHeads[sp.name] != wantUp {
					t.Fatalf("up head mismatch for %s: want=%s legacy=%s eventum=%s", sp.name, wantUp, leg.upHeads[sp.name], evt.upHeads[sp.name])
				}
				if leg.downHeads[sp.name] != wantDown || evt.downHeads[sp.name] != wantDown {
					t.Fatalf("down head mismatch for %s: want=%s legacy=%s eventum=%s", sp.name, wantDown, leg.downHeads[sp.name], evt.downHeads[sp.name])
				}
				if leg.appliedByScope[sp.name] != wantScopeApplies || evt.appliedByScope[sp.name] != wantScopeApplies {
					t.Fatalf("apply count for %s: want=%d legacy=%d eventum=%d", sp.name, wantScopeApplies, leg.appliedByScope[sp.name], evt.appliedByScope[sp.name])
				}
				if leg.verifyByScope[sp.name] != wantScopeApplies || evt.verifyByScope[sp.name] != wantScopeApplies {
					t.Fatalf("verify count for %s: want=%d legacy=%d eventum=%d", sp.name, wantScopeApplies, leg.verifyByScope[sp.name], evt.verifyByScope[sp.name])
				}
				if !sp.changed {
					if evt.wakeFactsByScope[sp.name] != 0 || evt.wakeReadsByScope[sp.name] != 0 || evt.observeByScope[sp.name] != 0 {
						t.Fatalf("quiet scope %s incurred Eventum work: facts=%d reads=%d observes=%d",
							sp.name, evt.wakeFactsByScope[sp.name], evt.wakeReadsByScope[sp.name], evt.observeByScope[sp.name])
					}
				} else {
					if evt.wakeReadsByScope[sp.name] < 1 || evt.wakeReadsByScope[sp.name] > 2 {
						t.Fatalf("changed scope %s Eventum reads=%d, want [1,2]", sp.name, evt.wakeReadsByScope[sp.name])
					}
					if evt.observeByScope[sp.name] < 1 || evt.observeByScope[sp.name] > 2 {
						t.Fatalf("changed scope %s Eventum observes=%d, want [1,2]", sp.name, evt.observeByScope[sp.name])
					}
				}
			}

			if leg.appliedTotal != int64(wantChanged) || evt.appliedTotal != int64(wantChanged) {
				t.Fatalf("total applied mismatch: want=%d legacy=%d eventum=%d", wantChanged, leg.appliedTotal, evt.appliedTotal)
			}
			if leg.verifyCalls != int64(wantChanged) || evt.verifyCalls != int64(wantChanged) {
				t.Fatalf("total verify mismatch: want=%d legacy=%d eventum=%d", wantChanged, leg.verifyCalls, evt.verifyCalls)
			}
			if leg.journalReads != 0 {
				t.Fatalf("legacy unexpectedly performed %d WakePort journal reads", leg.journalReads)
			}

			wantMinLegacyIdle := int64(3*wantQuiet + 2*wantChanged)
			if leg.idleScans < wantMinLegacyIdle {
				t.Fatalf("legacy idleScans=%d, want >= %d", leg.idleScans, wantMinLegacyIdle)
			}
			if evt.idleScans != 0 {
				t.Fatalf("eventum idleScans=%d, want 0 (legacy=%d)", evt.idleScans, leg.idleScans)
			}
			if leg.observeCalls < int64(3*len(sc.scopes)) {
				t.Fatalf("legacy observeCalls=%d, want >= %d", leg.observeCalls, 3*len(sc.scopes))
			}

			if wantChanged == 0 {
				if leg.drained || evt.drained {
					t.Fatalf("all_idle unexpectedly marked drained: legacy=%t eventum=%t", leg.drained, evt.drained)
				}
				if evt.observeCalls != 0 || evt.journalReads != 0 || evt.journalScannedRows != 0 || evt.factsSubmitted != 0 {
					t.Fatalf("all_idle Eventum must do zero work: obs=%d reads=%d scanned=%d facts=%d",
						evt.observeCalls, evt.journalReads, evt.journalScannedRows, evt.factsSubmitted)
				}
			} else {
				if !leg.drained || leg.timeToDrain != 29*time.Second {
					t.Fatalf("legacy drain: drained=%t timeToDrain=%s, want drained=true timeToDrain=29s", leg.drained, leg.timeToDrain)
				}
				if !evt.drained || !evt.drainedBeforeFirstTick || evt.timeToDrain != 0 || evt.timeToDrain >= leg.timeToDrain {
					t.Fatalf("eventum drain: drained=%t beforeFirstTick=%t timeToDrain=%s (legacy=%s)",
						evt.drained, evt.drainedBeforeFirstTick, evt.timeToDrain, leg.timeToDrain)
				}
				if evt.journalReads < int64(wantChanged) || evt.journalReads > int64(2*wantChanged) {
					t.Fatalf("eventum journalReads=%d, want [%d,%d]", evt.journalReads, wantChanged, 2*wantChanged)
				}
				if evt.journalScannedRows < int64(wantChanged) || evt.journalScannedRows > int64(2*wantChanged) {
					t.Fatalf("eventum journalScannedRows=%d, want [%d,%d]", evt.journalScannedRows, wantChanged, 2*wantChanged)
				}
				if evt.observeCalls < int64(wantChanged) || evt.observeCalls > int64(2*wantChanged) {
					t.Fatalf("eventum observeCalls=%d, want [%d,%d]", evt.observeCalls, wantChanged, 2*wantChanged)
				}
			}

			t.Logf("scenario=%s legacy={idle_scans=%d observe=%d journal_reads=%d scanned=%d verify=%d applied=%d drain=%s} eventum={idle_scans=%d observe=%d bounded_checks=%d journal_reads=%d scanned=%d facts=%d verify=%d applied=%d drain=%s}",
				sc.name,
				leg.idleScans, leg.observeCalls, leg.journalReads, leg.journalScannedRows, leg.verifyCalls, leg.appliedTotal, leg.timeToDrain,
				evt.idleScans, evt.observeCalls, evt.boundedRecoveryChecks, evt.journalReads, evt.journalScannedRows, evt.factsSubmitted, evt.verifyCalls, evt.appliedTotal, evt.timeToDrain,
			)
		})
	}
}

// TestEventumProvenanceWake_SingleSchedulerDisablesLegacyBoundedRecoveryAndExplicitFallback
// verifies single active scheduler enforcement, suppression of competing 30s legacy sweeps,
// bounded recovery on missed NotifyProvenanceEvent at t0+30s, quiet tick at t0+60s,
// stale WakePort writer rejection (both legacy and retired Eventum), and explicit rollback
// restoring the 30s legacy sweep at t0+90s.
func TestEventumProvenanceWake_SingleSchedulerDisablesLegacyBoundedRecoveryAndExplicitFallback(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 4, 30, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)
	loopClk := newProvLoopTestClock()
	passes := make(chan provLoopPassEvent, 64)
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "up-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "down-v1", "", "")
	target, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	upClaimID, downClaimID := seedProvenanceGraphClaims(
		t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-sched"), "provenance",
	)
	provScope := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, fix.swarmID, trigger.ConsumerProvenance)
	realWake := openTestProvWakePort(t, ctx, filepath.Join(fix.dir, "eventum", "sched_wake.db"), defaultProvenanceNamespace, "eventum-prov-owner", clk, []string{"provenance."})
	defer realWake.Close()

	var verifyCalls atomic.Int64
	makeCfg := func(lc *provLoopTestClock, passCh chan provLoopPassEvent, legacyOwner string) eventumProvenanceConfig {
		cfg := eventumProvenanceConfig{
			DataDir:       fix.dir,
			Clock:         clk,
			LoopClock:     lc,
			SweepInterval: defaultProvenanceSweepInterval,
			SwarmMgr:      fix.mgr,
			Mode:          eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{
				WakePort:      realWake,
				Namespace:     defaultProvenanceNamespace,
				Tenant:        defaultEventumReviewTenant,
				Application:   defaultEventumReviewApplication,
				WriterID:      "eventum-prov-owner",
				LegacyOwnerID: legacyOwner,
				AutoHandoff:   false,
				PageLimits:    eventumReviewPageLimits{MaxRows: 2, MaxScannedRecords: 8, MaxBytes: 64 * 1024},
			},
			AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
				verifyCalls.Add(1)
				if ref.TaskName != "down_task" {
					return provenanceAutoVerifyResult{}, nil
				}
				return provenanceAutoVerifyResult{
					Verified:           true,
					EvidenceSHA256:     vestigium.DigestString(fmt.Sprintf("recheck-rev-%d", cv.Revision)),
					VerificationMethod: "provenance",
					CompletedAt:        clk.Now(),
					ReceiptRef:         fmt.Sprintf("buildbroker:rev-%d", cv.Revision),
				}, nil
			},
		}
		if passCh != nil {
			cfg.OnPassDone = func(cause activity.Cause, remainingPending int) {
				passCh <- provLoopPassEvent{cause: cause, remainingPending: remainingPending}
			}
		}
		return cfg
	}
	rec, err := startEventumProvenanceReconciler(makeCfg(loopClk, passes, "legacy-prov-owner"))
	if err != nil {
		t.Fatalf("startEventumProvenanceReconciler: %v", err)
	}
	defer rec.Stop()
	waitLoopReady(t, loopClk, passes, defaultProvenanceSweepInterval)

	// Phase 1: Legacy owns scope -> Eventum path is fenced.
	if _, err := rec.ReconcileViaScheduler(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
		t.Fatalf("expected Eventum fenced while legacy owns scope, got %v", err)
	}

	// Phase 2: Explicit handoff freezes legacy admission, fences legacy owner, activates Eventum.
	st, err := rec.SchedulerHandoffToEventum(ctx, fix.swarmID, "eventum-prov-owner")
	if err != nil {
		t.Fatalf("SchedulerHandoffToEventum: %v", err)
	}
	if st.ActiveScheduler != "eventum" || st.AdmissionFrozen {
		t.Fatalf("unexpected handoff state: %+v", st)
	}
	if _, err := rec.ReconcileLegacySwarm(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
		t.Fatalf("competing legacy sweep must be fenced under Eventum ownership, got %v", err)
	}

	// Phase 3: Lost wake -> bounded recovery tick at t0+30s converges.
	advanceClockTo(t, clk, t0.Add(time.Second))
	revUp2 := vestigium.DigestString("up-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp2}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t30 := t0.Add(30 * time.Second)
	advanceClockTo(t, clk, t30)
	loopClk.waitArmed(t, 1, defaultProvenanceSweepInterval)
	loopClk.fireAt(t, 0, t30)
	waitReconcileAndSettle(t, passes, "eventum bounded recovery t0+30s")

	gMid, _ := vestigium.Load(target.GraphPath)
	cMid, _ := gMid.Get(downClaimID)
	if cMid.Revision != 2 || cMid.EvidenceSHA256 != vestigium.DigestString("recheck-rev-1") || cMid.Stale {
		t.Fatalf("bounded recovery failed to converge lost wake: rev=%d sha=%s stale=%t", cMid.Revision, cMid.EvidenceSHA256, cMid.Stale)
	}
	m30 := rec.MetricsSnapshot()
	if m30.LegacySuppressed == 0 || m30.FencedRejections < 2 {
		t.Fatalf("expected LegacySuppressed > 0 and FencedRejections >= 2, got %+v", m30)
	}

	wsMid, _, _ := realWake.LookupScopedWake(ctx, provScope)
	if wsMid.AckedThroughSeq == 0 || wsMid.AckedThroughSeq != wsMid.HighestFactSeq || wsMid.Dirty {
		t.Fatalf("expected WakePort acked after bounded recovery, got %+v", wsMid)
	}
	for _, staleLegacy := range []string{legacyEventumSchedulerOwner, "legacy-prov-owner", scopedEpochWriterID("legacy-prov-owner", 1)} {
		if _, staleErr := realWake.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
			Scope:      provScope,
			Generation: wsMid.ActiveGeneration,
			ThroughSeq: wsMid.HighestFactSeq,
			ReceiptRef: wsMid.LastAckReceipt,
			WriterID:   staleLegacy,
		}); staleErr == nil || contract.ReasonOf(staleErr) != contract.ReasonStaleEpoch {
			t.Fatalf("expected ReasonStaleEpoch for fenced legacy writer %q ack, got %v", staleLegacy, staleErr)
		}
	}

	// Quiet tick at t0+60s performs zero extra reads, observes, or verifies.
	t60 := t0.Add(60 * time.Second)
	advanceClockTo(t, clk, t60)
	loopClk.waitArmed(t, 2, defaultProvenanceSweepInterval)
	loopClk.fireAt(t, 1, t60)
	waitReconcileAndSettle(t, passes, "eventum quiet tick t0+60s")
	m60 := rec.MetricsSnapshot()
	if m60.WakeReadCalls != m30.WakeReadCalls || m60.ObserveCalls != m30.ObserveCalls || verifyCalls.Load() != 1 {
		t.Fatalf("quiet tick under Eventum did extra work: m30=%+v m60=%+v verify=%d", m30, m60, verifyCalls.Load())
	}

	// Phase 4: Explicit legacy fallback fences retired Eventum writer and restores 30s legacy sweep.
	rb, err := rec.RollbackToLegacy(ctx, fix.swarmID, "legacy-prov-owner")
	if err != nil {
		t.Fatalf("RollbackToLegacy: %v", err)
	}
	if rb.ActiveScheduler != "legacy" {
		t.Fatalf("expected active_scheduler=legacy after rollback, got %+v", rb)
	}
	if _, err := rec.ReconcileViaScheduler(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
		t.Fatalf("expected Eventum fenced after rollback, got %v", err)
	}
	for _, staleWriter := range []string{"eventum-prov-owner", scopedEpochWriterID("eventum-prov-owner", st.SchedulerEpoch)} {
		if _, retiredErr := realWake.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
			Scope:      provScope,
			Generation: wsMid.ActiveGeneration,
			ThroughSeq: wsMid.HighestFactSeq,
			ReceiptRef: wsMid.LastAckReceipt,
			WriterID:   staleWriter,
		}); retiredErr == nil || contract.ReasonOf(retiredErr) != contract.ReasonStaleEpoch {
			t.Fatalf("expected ReasonStaleEpoch for retired Eventum writer %q ack after rollback, got %v", staleWriter, retiredErr)
		}
	}

	revUp3 := vestigium.DigestString("up-v3")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp3}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Stop immediately after custom legacy rollback and verify wrong/default owners
	// are rejected while reopening with identical LegacyOwnerID drains on the next 30s tick.
	rec.Stop()

	recWrong, err := newEventumProvenanceReconciler(makeCfg(nil, nil, "legacy-wrong"))
	if err != nil {
		t.Fatalf("open wrong-legacy reconciler: %v", err)
	}
	if _, err := recWrong.ReconcileLegacySwarm(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
		recWrong.Stop()
		t.Fatalf("expected wrong legacy owner fenced after restart, got %v", err)
	}
	if _, err := recWrong.RollbackToLegacy(ctx, fix.swarmID, "legacy-prov-owner"); !errors.Is(err, errProvenanceSchedulerFenced) {
		recWrong.Stop()
		t.Fatalf("expected wrong legacy owner idempotent rollback fenced, got %v", err)
	}
	if _, err := recWrong.BindLegacyScope(ctx, fix.swarmID, "legacy-prov-owner", rb.SchedulerEpoch); !errors.Is(err, errProvenanceSchedulerFenced) {
		recWrong.Stop()
		t.Fatalf("expected wrong legacy owner BindLegacyScope fenced, got %v", err)
	}
	recWrong.Stop()

	recDefault, err := newEventumProvenanceReconciler(makeCfg(nil, nil, ""))
	if err != nil {
		t.Fatalf("open default-legacy reconciler: %v", err)
	}
	if _, err := recDefault.ReconcileLegacySwarm(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
		recDefault.Stop()
		t.Fatalf("expected unbound default legacy owner fenced for custom owner, got %v", err)
	}
	if _, err := recDefault.RollbackToLegacy(ctx, fix.swarmID, "legacy-prov-owner"); !errors.Is(err, errProvenanceSchedulerFenced) {
		recDefault.Stop()
		t.Fatalf("expected unbound default legacy owner idempotent rollback fenced, got %v", err)
	}
	if _, err := recDefault.BindLegacyScope(ctx, fix.swarmID, "legacy-prov-owner", rb.SchedulerEpoch-1); !errors.Is(err, errProvenanceSchedulerFenced) {
		recDefault.Stop()
		t.Fatalf("expected retired epoch BindLegacyScope fenced, got %v", err)
	}
	recDefault.Stop()

	loopClk2 := newProvLoopTestClock()
	passes2 := make(chan provLoopPassEvent, 64)
	rec2, err := startEventumProvenanceReconciler(makeCfg(loopClk2, passes2, "legacy-prov-owner"))
	if err != nil {
		t.Fatalf("reopen identical-config reconciler: %v", err)
	}
	defer rec2.Stop()
	waitLoopReady(t, loopClk2, passes2, defaultProvenanceSweepInterval)
	if verifyCalls.Load() != 1 {
		t.Fatalf("expected no AutoVerify before reopened 30s tick, got %d", verifyCalls.Load())
	}

	t90 := t0.Add(90 * time.Second)
	advanceClockTo(t, clk, t90)
	loopClk2.waitArmed(t, 1, defaultProvenanceSweepInterval)
	loopClk2.fireAt(t, 0, t90)
	waitReconcileAndSettle(t, passes2, "reopened restored legacy tick t0+90s")

	gEnd, _ := vestigium.Load(target.GraphPath)
	cEnd, _ := gEnd.Get(downClaimID)
	if cEnd.Revision != 3 || cEnd.EvidenceSHA256 != vestigium.DigestString("recheck-rev-2") || cEnd.Stale {
		t.Fatalf("reopened restored legacy sweep failed to apply rev 3: rev=%d sha=%s stale=%t", cEnd.Revision, cEnd.EvidenceSHA256, cEnd.Stale)
	}
	if verifyCalls.Load() != 2 {
		t.Fatalf("expected exactly 2 AutoVerify calls (no duplicates), got %d", verifyCalls.Load())
	}
	rbAgain, err := rec2.RollbackToLegacy(ctx, fix.swarmID, "legacy-prov-owner")
	if err != nil || rbAgain.SchedulerEpoch != rb.SchedulerEpoch || rbAgain.OwnerID != "legacy-prov-owner" {
		t.Fatalf("expected idempotent rollback on reopened owner without epoch bump: got st=%+v err=%v want epoch=%d", rbAgain, err, rb.SchedulerEpoch)
	}
	if _, err := rec2.ReconcileViaScheduler(ctx, fix.swarmID); !errors.Is(err, errProvenanceSchedulerFenced) {
		t.Fatalf("expected Eventum still fenced on reopened legacy instance, got %v", err)
	}
}
