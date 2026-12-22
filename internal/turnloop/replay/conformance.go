package replay

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RunFariPolicyChecks verifies all compiled Fari 2 policy digests and replays
// core state-machine, authority, compatibility, and weighting rules.
func RunFariPolicyChecks() ScenarioResult {
	res := ScenarioResult{
		Name:       "fari_policy_digests_and_transitions",
		SectionRef: "Revision 5 §§2, 4, 5",
		Counts:     make(map[string]int64),
	}

	digests := CollectPinnedDigests()
	if digests.ContractPolicySHA == "" || digests.CollectivePolicySA == "" || digests.ElasticPolicySHA == "" || digests.VocabularyDigest == "" {
		res.Error = "missing compiled Fari policy digest"
		return res
	}
	if err := contract.CheckVersionCompatibility(contract.SchemaVersion, contract.VocabularyVersion, digests.VocabularyDigest, true); err != nil {
		res.Error = fmt.Sprintf("version check failed: %v", err)
		return res
	}

	// Verify execution lifecycle state machine and gate_sealed+scope_empty guards.
	if err := contract.ValidateExecutionTransition(contract.ExecQueued, contract.ExecClosed, contract.TransitionEvidence{}); err != nil {
		res.Error = fmt.Sprintf("queued->closed should be valid without reservation: %v", err)
		return res
	}
	if err := contract.ValidateExecutionTransition(contract.ExecRunning, contract.ExecClosed, contract.TransitionEvidence{GateSealed: true, ScopeEmpty: false}); err == nil {
		res.Error = "running->closed without scope_empty must fail"
		return res
	}
	if err := contract.ValidateExecutionTransition(contract.ExecDraining, contract.ExecClosed, contract.TransitionEvidence{GateSealed: true, ScopeEmpty: true}); err != nil {
		res.Error = fmt.Sprintf("draining->closed with sealed gate & empty scope failed: %v", err)
		return res
	}

	// Verify Fari action compatibility and authority boundary.
	if err := contract.CheckActionPairCompatible(contract.ActionExpand, contract.ActionYield); err == nil {
		res.Error = "expand vs yield must fail compatibility"
		return res
	}
	if _, err := contract.CheckActionAuthority(contract.ActionSplitTask, contract.RoleCoordinator, true, true, true); !errors.Is(err, contract.ErrActiveLeaseRewrite) {
		res.Error = fmt.Sprintf("active lease rewrite expected ErrActiveLeaseRewrite, got %v", err)
		return res
	}
	if err := contract.CheckEnforcementAllowed(contract.EnforcementCgroupV2SystemdBwrap, "darwin", false); err == nil {
		res.Error = "non-linux cgroup_v2_systemd_bwrap must fail closed"
		return res
	}

	// Verify Fari-backed priority band weights match Revision 5 contract.
	wantWeights := map[contract.PriorityBand]int{
		contract.PriorityLow:      1,
		contract.PriorityNormal:   2,
		contract.PriorityHigh:     4,
		contract.PriorityCritical: 8,
		contract.PriorityUrgent:   16,
	}
	for band, want := range wantWeights {
		if got, wErr := band.Weight(); wErr != nil || got != want {
			res.Error = fmt.Sprintf("band %s weight=%d want=%d err=%v", band, got, want, wErr)
			return res
		}
	}

	// Verify Collective damping guard and Elastic Fari elasticity mode.
	dampRes, err := collective.CollectivePolicyDampingGuard(collective.CollectivePolicyDampingGuardInput{
		PrevDirection:  "expand",
		NextDirection:  "contract",
		MaterialChange: false,
	})
	if err != nil || dampRes.Ruling == "grant" {
		res.Error = fmt.Sprintf("damping guard must suppress oscillation without material change: %+v err=%v", dampRes, err)
		return res
	}
	elRes, err := elastic.ElasticPolicyElasticityMode(elastic.ElasticPolicyElasticityModeInput{
		HasReadyWork: true,
		HasOpenings:  true,
		AnyFits:      true,
	})
	if err != nil || elRes.Value == "" {
		res.Error = fmt.Sprintf("elasticity policy failed: %v", err)
		return res
	}

	res.Passed = true
	res.Counts["verified_digests"] = 4
	res.Counts["priority_bands_checked"] = int64(len(wantWeights))
	res.Details = fmt.Sprintf("contract=%s collective=%s elastic=%s",
		digests.ContractPolicySHA[:12], digests.CollectivePolicySA[:12], digests.ElasticPolicySHA[:12])
	return res
}

// RunFivePlusSixtyConformance exercises all five Revision 5 §1.1 fixtures
// through both direct Collective/Evidence evaluation and the serialized
// SQLite-backed runtime.Service, including concurrent duplicate/turn racing
// and restart recovery.
func RunFivePlusSixtyConformance(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "five_plus_sixty_conformance",
		SectionRef: "Revision 5 §§1.1, 8.5",
		Counts:     make(map[string]int64),
		Latencies:  make(map[string]LatencySummary),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}
	if len(fixtures.FivePlusSixty.Cases) != 5 {
		res.Error = fmt.Sprintf("expected 5 golden cases, got %d", len(fixtures.FivePlusSixty.Cases))
		return res
	}

	var svcLatencies []time.Duration
	for idx, tc := range fixtures.FivePlusSixty.Cases {
		subDir := filepath.Join(workDir, fmt.Sprintf("case_%d", idx))
		clk := contract.NewFakeClock(tc.Snapshot.ObservedAt, tc.Snapshot.BootID)
		state := NewFakeStateProvider(clk)
		state.SeedFromSnapshot(tc.Snapshot)

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(subDir, "runtime.db"),
			StateProvider: state,
			Actuator:      state,
			Clock:         clk,
		})
		if err != nil {
			res.Error = fmt.Sprintf("OpenService[%s]: %v", tc.Name, err)
			return res
		}

		if tc.SecondConcurrentEvent != nil {
			// Fixture 1e: two concurrent turns see the same 60-opening frontier.
			// Total planned new starts MUST NOT exceed 60.
			var wg sync.WaitGroup
			errs := make([]error, 2)
			results := make([]runtime.TurnCycleResult, 2)
			turnLats := make([]time.Duration, 2)
			start := make(chan struct{})
			events := []contract.TurnEvent{tc.Event, *tc.SecondConcurrentEvent}
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func(slot int) {
					defer wg.Done()
					<-start
					t0 := time.Now()
					out, oErr := svc.ObserveTurnWithResult(ctx, events[slot])
					turnLats[slot] = time.Since(t0)
					results[slot] = out
					errs[slot] = oErr
				}(i)
			}
			close(start)
			wg.Wait()
			svcLatencies = append(svcLatencies, turnLats...)
			for i, e := range errs {
				if e != nil {
					_ = svc.Close()
					res.Error = fmt.Sprintf("concurrent turn %d failed: %v", i, e)
					return res
				}
			}
			appliedStarts := state.TotalPlannedStartsApplied(tc.Snapshot.SwarmID)
			if appliedStarts > tc.MaxTotalNewStarts || appliedStarts != 60 {
				_ = svc.Close()
				res.Error = fmt.Sprintf("%s: total applied new starts=%d, want 60 (<=%d)", tc.Name, appliedStarts, tc.MaxTotalNewStarts)
				return res
			}
			res.Counts["concurrent_turn_starts"] = int64(appliedStarts)
			_ = svc.Close()
			continue
		}

		t0 := time.Now()
		cycle, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		svcLatencies = append(svcLatencies, time.Since(t0))
		if err != nil {
			_ = svc.Close()
			res.Error = fmt.Sprintf("ObserveTurnWithResult[%s]: %v", tc.Name, err)
			return res
		}
		if err := cycle.Batch.Validate(); err != nil {
			_ = svc.Close()
			res.Error = fmt.Sprintf("invalid batch [%s]: %v", tc.Name, err)
			return res
		}

		switch tc.Name {
		case "5+60_full_expansion":
			if cycle.Batch.TargetActive != 65 {
				_ = svc.Close()
				res.Error = fmt.Sprintf("full_expansion TargetActive=%d want 65", cycle.Batch.TargetActive)
				return res
			}
			applied := state.TotalPlannedStartsApplied(tc.Snapshot.SwarmID)
			if applied != 60 {
				_ = svc.Close()
				res.Error = fmt.Sprintf("full_expansion applied starts=%d want 60 in one decision", applied)
				return res
			}
			res.Counts["full_expansion_starts"] = int64(applied)

			// Duplicate delivery + restart idempotency check.
			dupCycle, err := svc.ObserveTurnWithResult(ctx, tc.Event)
			if err != nil || !dupCycle.Duplicate {
				_ = svc.Close()
				res.Error = fmt.Sprintf("expected duplicate suppression on replay, dup=%v err=%v", dupCycle.Duplicate, err)
				return res
			}
			if state.TotalPlannedStartsApplied(tc.Snapshot.SwarmID) != 60 {
				_ = svc.Close()
				res.Error = "duplicate replay caused extra starts"
				return res
			}
			_ = svc.Close()
			svc2, err := runtime.OpenService(ctx, runtime.Config{
				DBPath:        filepath.Join(subDir, "runtime.db"),
				StateProvider: state,
				Actuator:      state,
				Clock:         clk,
			})
			if err != nil {
				res.Error = fmt.Sprintf("reopen full_expansion: %v", err)
				return res
			}
			if _, err := svc2.RecoverAll(ctx); err != nil {
				_ = svc2.Close()
				res.Error = fmt.Sprintf("RecoverAll: %v", err)
				return res
			}
			if dupPostRestart, err := svc2.ObserveTurnWithResult(ctx, tc.Event); err != nil || !dupPostRestart.Duplicate || state.TotalPlannedStartsApplied(tc.Snapshot.SwarmID) != 60 {
				_ = svc2.Close()
				res.Error = fmt.Sprintf("post-restart duplicate violated idempotency: dup=%v starts=%d err=%v", dupPostRestart.Duplicate, state.TotalPlannedStartsApplied(tc.Snapshot.SwarmID), err)
				return res
			}
			svc = svc2

		case "5+60_mixed_work_and_reviews":
			if cycle.Batch.TargetActive != 30 {
				_ = svc.Close()
				res.Error = fmt.Sprintf("mixed_work_and_reviews TargetActive=%d want 30", cycle.Batch.TargetActive)
				return res
			}
			if err := svc.Evidence().AuditAllPublicViews(); err != nil {
				_ = svc.Close()
				res.Error = fmt.Sprintf("AuditAllPublicViews failed: %v", err)
				return res
			}
			detail, ok := svc.Evidence().TurnDetail(cycle.Batch.DecisionID)
			if !ok {
				_ = svc.Close()
				res.Error = "expected TurnDetail projected into Evidence store"
				return res
			}
			if err := detail.Card.ValidatePublicSafe(); err != nil {
				_ = svc.Close()
				res.Error = fmt.Sprintf("DecisionCard failed public safety: %v", err)
				return res
			}
			rendered := evidence.RenderCardText(detail.Card)
			if !strings.Contains(rendered, "COGITAMUS") {
				_ = svc.Close()
				res.Error = "rendered §8.2 card missing COGITAMUS header"
				return res
			}
			res.Counts["mixed_target_active"] = int64(cycle.Batch.TargetActive)

		case "5+60_serial_restraint":
			if cycle.Batch.TargetActive != 5 || len(cycle.Batch.Actions) != 0 {
				_ = svc.Close()
				res.Error = fmt.Sprintf("serial_restraint expected TargetActive=5, Actions=0; got target=%d actions=%d", cycle.Batch.TargetActive, len(cycle.Batch.Actions))
				return res
			}
			res.Counts["serial_restraint_target"] = int64(cycle.Batch.TargetActive)

		case "5+60_profile_bottleneck_12":
			if cycle.Batch.TargetActive != 17 || cycle.Batch.Dispositions.Resources.LimitingDimension != "memory_mib" {
				_ = svc.Close()
				res.Error = fmt.Sprintf("bottleneck_12 expected TargetActive=17 limiting=memory_mib, got target=%d lim=%q", cycle.Batch.TargetActive, cycle.Batch.Dispositions.Resources.LimitingDimension)
				return res
			}
			if applied := state.TotalPlannedStartsApplied(tc.Snapshot.SwarmID); applied != 12 {
				_ = svc.Close()
				res.Error = fmt.Sprintf("bottleneck_12 applied=%d want 12", applied)
				return res
			}
			res.Counts["bottleneck_12_starts"] = 12
		}

		if st := svc.Stats(); st.ExtraInferenceCalls != 0 || st.Collective.ExtraProviderCalls != 0 {
			_ = svc.Close()
			res.Error = fmt.Sprintf("extra inference/provider calls detected: %+v", st)
			return res
		}
		_ = svc.Close()
	}

	res.Passed = true
	res.Counts["cases_passed"] = int64(len(fixtures.FivePlusSixty.Cases))
	res.Latencies["service_turn"] = MeasureLatencies(svcLatencies, 0)
	res.Details = "all 5 Revision 5 §1.1 fixtures verified end-to-end with SQLite WAL restart recovery and zero extra LLM calls"
	return res
}

// RunSixtyFourToTenConformance verifies 64 -> 10 contraction, progressive slot
// reuse, stale older-target rejection, and zero resurrection across both
// elastic.ElasticController and a 64-slot real admission.Coordinator.
func RunSixtyFourToTenConformance(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "sixty_four_to_ten_contraction",
		SectionRef: "Revision 5 §§1.5, 5, 8.5",
		Counts:     make(map[string]int64),
		Latencies:  make(map[string]LatencySummary),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}
	fix := fixtures.SixtyFourToTen

	// Part A: Golden step verification on elastic.ElasticController.
	arb := elastic.NewArbitrator(elastic.Config{})
	ctrl, err := elastic.NewElasticController(fix.PoolEnvelope, fix.SlotProfile, contract.DefaultContentionPolicy(), arb)
	if err != nil {
		res.Error = fmt.Sprintf("NewElasticController: %v", err)
		return res
	}

	swarmBClaimed := 0
	for _, step := range fix.Steps {
		if step.Demand != nil {
			tr, dErr := ctrl.ApplyDemand(*step.Demand)
			if step.ExpectedDemandStatus == contract.DemandStaleRejected {
				if !errors.Is(dErr, contract.ErrStaleDemandRevision) || tr.Outcome.Status != contract.DemandStaleRejected {
					res.Error = fmt.Sprintf("step %s expected ErrStaleDemandRevision, got status=%s err=%v", step.StepName, tr.Outcome.Status, dErr)
					return res
				}
			} else if dErr != nil {
				res.Error = fmt.Sprintf("step %s ApplyDemand: %v", step.StepName, dErr)
				return res
			} else if step.StepName == "fill_pool_64" {
				admitted, _, aErr := ctrl.AdmitAvailableForSwarm("swarm-a", "swarm-a", 64, false)
				if aErr != nil || admitted != 64 {
					res.Error = fmt.Sprintf("fill_pool_64 admitted=%d err=%v", admitted, aErr)
					return res
				}
			}
		}
		if step.ReleasedCount > 0 {
			rel, rErr := ctrl.RecordRelease("swarm-a", step.ReleasedCount)
			if rErr != nil || rel.NewlyAvailable != step.ReleasedCount {
				res.Error = fmt.Sprintf("step %s RecordRelease: rel=%+v err=%v", step.StepName, rel, rErr)
				return res
			}
			// Swarm A must NOT refill above target=10; Swarm B claims all newly freed slots.
			refillA, _, _ := ctrl.AdmitAvailableForSwarm("swarm-a", "swarm-a", 64, false)
			if refillA != 0 {
				res.Error = fmt.Sprintf("step %s Swarm A refilled %d slots while contracted to 10", step.StepName, refillA)
				return res
			}
			claimB, _, bErr := ctrl.AdmitAvailableForSwarm("swarm-b", "swarm-b", 64, false)
			if bErr != nil || claimB != step.ReleasedCount {
				res.Error = fmt.Sprintf("step %s Swarm B claimed %d want %d (err=%v)", step.StepName, claimB, step.ReleasedCount, bErr)
				return res
			}
			swarmBClaimed += claimB
		}
		snap := ctrl.Snapshot()
		swA := snap.Swarms["swarm-a"]
		swB := snap.Swarms["swarm-b"]
		if swA.LiveActive != step.ExpectedLiveActive || swA.Draining != step.ExpectedDraining || swarmBClaimed != step.ExpectedSwarmBClaimed || swB.LiveActive != step.ExpectedSwarmBClaimed {
			res.Error = fmt.Sprintf("step %s mismatch: A(active=%d,drain=%d) B(active=%d,claimed=%d) want A(%d,%d) B(%d)",
				step.StepName, swA.LiveActive, swA.Draining, swB.LiveActive, swarmBClaimed,
				step.ExpectedLiveActive, step.ExpectedDraining, step.ExpectedSwarmBClaimed)
			return res
		}
	}

	// Part B: Real 64-slot admission.Coordinator + commons.Service + TestDoubleBackend.
	prof := fix.SlotProfile
	stack, err := OpenWiredStack(
		ctx,
		filepath.Join(workDir, "pool64"),
		fix.PoolEnvelope.PoolID,
		fix.PoolEnvelope.PoolIncarnation,
		fix.PoolEnvelope.Effective,
		map[string]contract.ResourceProfile{prof.ProfileID: prof},
		false,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	if _, err := stack.Coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID: fix.PoolEnvelope.PoolID, SwarmID: "swarm-a", RootSwarmID: "swarm-a",
		DemandRev: 1, DesiredSlots: 64, ProfileCounts: map[string]int{prof.ProfileID: 64},
		PriorityBand: contract.PriorityNormal, UpdatedAt: stack.Clock.NowUTC(),
	}); err != nil {
		res.Error = fmt.Sprintf("PublishDemand 64: %v", err)
		return res
	}

	grantsA := make([]contract.ComputeGrant, 64)
	var submitLatencies []time.Duration
	for i := 0; i < 64; i++ {
		auth := MakeLeaseAuth(fix.PoolEnvelope.PoolID, fix.PoolEnvelope.PoolIncarnation, "runner-a", "swarm-a", "swarm-a", fmt.Sprintf("t-a-%02d", i), fmt.Sprintf("l-a-%02d", i))
		req, rErr := MakeExecReq(stack.Clock, auth, fmt.Sprintf("inv-a-%02d", i), 1, prof, contract.PriorityNormal, false)
		if rErr != nil {
			res.Error = fmt.Sprintf("MakeExecReq[%d]: %v", i, rErr)
			return res
		}
		t0 := time.Now()
		sub, sErr := stack.Coord.Submit(ctx, req)
		submitLatencies = append(submitLatencies, time.Since(t0))
		if sErr != nil || sub.Grant == nil {
			res.Error = fmt.Sprintf("Submit A[%d]: sub=%+v err=%v", i, sub, sErr)
			return res
		}
		grantsA[i] = *sub.Grant
	}
	stFull, err := stack.Coord.Status(ctx)
	if err != nil || stFull.HeldCount != 64 || !stFull.Capacity.Free.IsZero() {
		res.Error = fmt.Sprintf("expected 64 held and 0 free, got held=%d free=%+v err=%v", stFull.HeldCount, stFull.Capacity.Free, err)
		return res
	}

	// Contract Swarm A target from 64 -> 10.
	contractTime := stack.Clock.NowUTC()
	if _, err := stack.Coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID: fix.PoolEnvelope.PoolID, SwarmID: "swarm-a", RootSwarmID: "swarm-a",
		DemandRev: 2, DesiredSlots: 10, ProfileCounts: map[string]int{prof.ProfileID: 10},
		PriorityBand: contract.PriorityNormal, UpdatedAt: contractTime,
	}); err != nil {
		res.Error = fmt.Sprintf("PublishDemand 10: %v", err)
		return res
	}

	// Release 20 Swarm A holds -> exactly 20 slots free -> Swarm B claims 20.
	var releaseLatencies []time.Duration
	for i := 0; i < 20; i++ {
		t0 := time.Now()
		if _, err := stack.Coord.CleanupAndClose(ctx, grantsA[i], contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose A[%d]: %v", i, err)
			return res
		}
		releaseLatencies = append(releaseLatencies, time.Since(t0))
	}
	if _, err := stack.Coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID: fix.PoolEnvelope.PoolID, SwarmID: "swarm-b", RootSwarmID: "swarm-b",
		DemandRev: 1, DesiredSlots: 54, ProfileCounts: map[string]int{prof.ProfileID: 54},
		PriorityBand: contract.PriorityNormal, UpdatedAt: stack.Clock.NowUTC(),
	}); err != nil {
		res.Error = fmt.Sprintf("PublishDemand B: %v", err)
		return res
	}

	grantsB := make([]contract.ComputeGrant, 0, 54)
	for i := 0; i < 20; i++ {
		auth := MakeLeaseAuth(fix.PoolEnvelope.PoolID, fix.PoolEnvelope.PoolIncarnation, "runner-b", "swarm-b", "swarm-b", fmt.Sprintf("t-b-%02d", i), fmt.Sprintf("l-b-%02d", i))
		req, _ := MakeExecReq(stack.Clock, auth, fmt.Sprintf("inv-b-%02d", i), 1, prof, contract.PriorityNormal, false)
		sub, sErr := stack.Coord.Submit(ctx, req)
		if sErr != nil || sub.Grant == nil {
			res.Error = fmt.Sprintf("Submit B[%d]: sub=%+v err=%v", i, sub, sErr)
			return res
		}
		grantsB = append(grantsB, *sub.Grant)
	}
	// A 21st Swarm B request must queue (0 free).
	authBOverflow := MakeLeaseAuth(fix.PoolEnvelope.PoolID, fix.PoolEnvelope.PoolIncarnation, "runner-b", "swarm-b", "swarm-b", "t-b-20", "l-b-20")
	reqB20, _ := MakeExecReq(stack.Clock, authBOverflow, "inv-b-20", 1, prof, contract.PriorityNormal, false)
	subB20, err := stack.Coord.Submit(ctx, reqB20)
	if err != nil || subB20.State != contract.ExecQueued || subB20.Grant != nil {
		res.Error = fmt.Sprintf("expected 21st B request queued while 64 held, got %+v err=%v", subB20, err)
		return res
	}

	// Replay stale DemandRev=1 (64 slots) for Swarm A -> MUST be rejected.
	outStale, err := stack.Coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID: fix.PoolEnvelope.PoolID, SwarmID: "swarm-a", RootSwarmID: "swarm-a",
		DemandRev: 1, DesiredSlots: 64, ProfileCounts: map[string]int{prof.ProfileID: 64},
		PriorityBand: contract.PriorityNormal, UpdatedAt: stack.Clock.NowUTC(),
	})
	if !errors.Is(err, contract.ErrStaleDemandRevision) || outStale.Status != contract.DemandStaleRejected {
		res.Error = fmt.Sprintf("stale demand replay expected ErrStaleDemandRevision, got %+v err=%v", outStale, err)
		return res
	}

	// Release next 34 Swarm A holds -> queued B[20] auto-admits + B[21..53] fit immediately.
	for i := 20; i < 54; i++ {
		t0 := time.Now()
		if _, err := stack.Coord.CleanupAndClose(ctx, grantsA[i], contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose A[%d]: %v", i, err)
			return res
		}
		releaseLatencies = append(releaseLatencies, time.Since(t0))
	}
	// Submit remaining 33 B jobs (indices 21..53) -> all fit cleanly.
	for i := 21; i < 54; i++ {
		auth := MakeLeaseAuth(fix.PoolEnvelope.PoolID, fix.PoolEnvelope.PoolIncarnation, "runner-b", "swarm-b", "swarm-b", fmt.Sprintf("t-b-%02d", i), fmt.Sprintf("l-b-%02d", i))
		req, _ := MakeExecReq(stack.Clock, auth, fmt.Sprintf("inv-b-%02d", i), 1, prof, contract.PriorityNormal, false)
		sub, sErr := stack.Coord.Submit(ctx, req)
		if sErr != nil || sub.Grant == nil {
			res.Error = fmt.Sprintf("Submit B[%d] after 34 releases: sub=%+v err=%v", i, sub, sErr)
			return res
		}
		grantsB = append(grantsB, *sub.Grant)
	}
	// Close remaining 10 A + B holds so pool returns cleanly to 0 held/0 queued.
	for i := 54; i < 64; i++ {
		if _, err := stack.Coord.CleanupAndClose(ctx, grantsA[i], contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose A[%d]: %v", i, err)
			return res
		}
	}
	// Cancel/close B[20] (which auto-admitted into ExecHeld) + remaining B grants.
	if _, err := stack.Coord.CancelExecution(ctx, reqB20.Key.Authority, reqB20.Key, contract.ReasonNoChange); err != nil {
		res.Error = fmt.Sprintf("CancelExecution B[20]: %v", err)
		return res
	}
	recB20, found, err := stack.Coord.Owner().GetExecution(ctx, reqB20.Key)
	if err != nil || !found {
		res.Error = fmt.Sprintf("GetExecution B[20]: found=%v err=%v", found, err)
		return res
	}
	if recB20.Grant != nil && recB20.State != contract.ExecClosed {
		if _, err := stack.Coord.CleanupAndClose(ctx, *recB20.Grant, contract.TerminationCancelled); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose B[20]: %v", err)
			return res
		}
	}
	for _, g := range grantsB {
		if _, err := stack.Coord.CleanupAndClose(ctx, g, contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose B: %v", err)
			return res
		}
	}

	stEnd, err := stack.Coord.Status(ctx)
	if err != nil || stEnd.HeldCount != 0 || stEnd.QueuedCount != 0 || !stEnd.Capacity.Used.IsZero() {
		res.Error = fmt.Sprintf("expected drained pool at end of 64->10, got %+v err=%v", stEnd, err)
		return res
	}

	res.Passed = true
	res.Counts["swarm_a_initial"] = 64
	res.Counts["swarm_a_contracted_target"] = 10
	res.Counts["swarm_b_progressive_reused"] = 54
	res.Counts["stale_replay_rejected"] = 1
	res.Latencies["submit"] = MeasureLatencies(submitLatencies, 50*time.Millisecond)
	res.Latencies["contract_to_release"] = MeasureLatencies(releaseLatencies, 0)
	res.Details = "64->10 progressive 20+34 reuse and stale DemandRev=1 rejection verified on ElasticController and real PoolOwner"
	return res
}

// RunParkedProgressConformance verifies Revision 5 §3:171 / §5:246 / §8.5:
// a 4c/6g job waits on memory_mib while a parked 2c/4g reviewer runs immediately
// (no future withholding), and a parked waiting swarm wakes via EventBridge and
// PollPoolOnce on capacity_release with zero model turns spent.
func RunParkedProgressConformance(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "parked_progress_and_no_withholding",
		SectionRef: "Revision 5 §§3, 5, 8.5",
		Counts:     make(map[string]int64),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}
	fix := fixtures.ParkedReviewer

	// Part A: Direct Package E arbitration check on parked_reviewer.json.
	arb := elastic.NewArbitrator(elastic.Config{})
	used := contract.ResourceVector{}
	for _, h := range fix.IncumbentHeld {
		used, _ = used.Add(h.Vector)
	}
	poolSnap := contract.PoolCapacitySnapshot{
		PoolID: fix.PoolEnvelope.PoolID, PoolIncarnation: fix.PoolEnvelope.PoolIncarnation, OwnerEpoch: 1,
		Envelope: fix.PoolEnvelope.Effective,
		Used:     used,
		Free:     contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
	}
	ranked, unfit, err := arb.RankCandidatesDetailed(poolSnap, []contract.AdmissionCandidate{
		{Request: fix.WaitingLargeJob, WaitingSinceBoot: 10 * time.Second, EnqueuedSeq: 1},
		{Request: fix.ParkedReviewerJob, WaitingSinceBoot: 12 * time.Second, EnqueuedSeq: 2},
	}, contract.DefaultContentionPolicy(), 15*time.Second, nil)
	if err != nil || len(ranked) != 1 || len(unfit) != 1 {
		res.Error = fmt.Sprintf("RankCandidatesDetailed got ranked=%d unfit=%d err=%v", len(ranked), len(unfit), err)
		return res
	}
	if ranked[0].Candidate.Request.Key.InvocationID != fix.ParkedReviewerJob.Key.InvocationID {
		res.Error = fmt.Sprintf("expected parked reviewer ranked first, got %s", ranked[0].Candidate.Request.Key.InvocationID)
		return res
	}
	if unfit[0].LimitingDimension != fix.ExpectedLargeWhy {
		res.Error = fmt.Sprintf("expected large job limiting dimension %q, got %q", fix.ExpectedLargeWhy, unfit[0].LimitingDimension)
		return res
	}

	// Part B: End-to-end admission.Coordinator + EventBridge + runtime.Service.
	incProf := MakeStdProfile("prof-incumbent-12c28g", 12000, 28672)
	largeProf := MakeStdProfile(fix.WaitingLargeJob.ProfileID, 4000, 6144)
	reviewProf := MakeStdProfile(fix.ParkedReviewerJob.ProfileID, 2000, 4096)
	reviewProf.WorkClass = contract.WorkClassVerification

	stack, err := OpenWiredStack(
		ctx,
		filepath.Join(workDir, "parked"),
		fix.PoolEnvelope.PoolID,
		fix.PoolEnvelope.PoolIncarnation,
		fix.PoolEnvelope.Effective,
		map[string]contract.ResourceProfile{
			incProf.ProfileID:    incProf,
			largeProf.ProfileID:  largeProf,
			reviewProf.ProfileID: reviewProf,
		},
		false,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	// Seed Swarm B (parked) in FakeStateProvider so EventBridge -> runtime.Service evaluates it cleanly.
	parkedSnap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	parkedSnap.SwarmID = "swarm-b"
	parkedSnap.RootSwarmID = "swarm-b"
	parkedSnap.Pool.PoolID = fix.PoolEnvelope.PoolID
	parkedSnap.Pool.PoolIncarnation = fix.PoolEnvelope.PoolIncarnation
	parkedSnap.Pool.Envelope = fix.PoolEnvelope.Effective
	parkedSnap.Pool.Free = contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768}
	parkedSnap.Workforce = contract.WorkforceCounts{Desired: 1, Parked: 1, AdditionalOpenings: 1, MaxMemberSlots: 4}
	parkedSnap.Frontier.ActiveLeases = nil
	parkedSnap.Frontier.ReadyTasks = []contract.ReadyTaskView{{
		TaskName: "review_resume", Generation: 1, RequiredRole: contract.RoleVerifier,
		ProfileID: reviewProf.ProfileID, Vector: reviewProf.Vector,
	}}
	stack.State.SeedFromSnapshot(parkedSnap)
	stack.Coord.EventBridge().RegisterWaitingSwarm("swarm-b", "swarm-b")

	// Occupy 12c/28GiB with incumbent.
	incAuth := MakeLeaseAuth(fix.PoolEnvelope.PoolID, fix.PoolEnvelope.PoolIncarnation, "runner-inc", "swarm-inc", "swarm-inc", "t-inc", "l-inc")
	incReq, err := MakeExecReq(stack.Clock, incAuth, "inv-inc-1", 1, incProf, contract.PriorityNormal, false)
	if err != nil {
		res.Error = fmt.Sprintf("MakeExecReq inc: %v", err)
		return res
	}
	subInc, err := stack.Coord.Submit(ctx, incReq)
	if err != nil || subInc.Grant == nil {
		res.Error = fmt.Sprintf("Submit incumbent: %+v err=%v", subInc, err)
		return res
	}

	// Submit large 4c/6g job -> must queue (only 4c/4g free).
	largeReq := fix.WaitingLargeJob
	largeReq.HardStopUTC = stack.Clock.NowUTC().Add(10 * time.Minute)
	largeReq.BootDeadline = stack.Clock.BootElapsed() + 10*time.Minute
	subLarge, err := stack.Coord.Submit(ctx, largeReq)
	if err != nil || subLarge.State != contract.ExecQueued || subLarge.Grant != nil {
		res.Error = fmt.Sprintf("expected large job queued while 4c/4g free, got %+v err=%v", subLarge, err)
		return res
	}

	// Submit 2c/4g independent reviewer -> MUST immediately admit (no future withholding).
	revReq := fix.ParkedReviewerJob
	revReq.HardStopUTC = stack.Clock.NowUTC().Add(10 * time.Minute)
	revReq.BootDeadline = stack.Clock.BootElapsed() + 10*time.Minute
	subRev, err := stack.Coord.Submit(ctx, revReq)
	if err != nil || subRev.State != contract.ExecHeld || subRev.Grant == nil {
		res.Error = fmt.Sprintf("expected 2c/4g reviewer immediately admitted, got %+v err=%v", subRev, err)
		return res
	}

	// Close reviewer then close incumbent -> EventBridge wakes parked Swarm B with 0 model turns!
	if _, err := stack.Coord.CleanupAndClose(ctx, *subRev.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("close reviewer: %v", err)
		return res
	}
	if _, err := stack.Coord.CleanupAndClose(ctx, *subInc.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("close incumbent: %v", err)
		return res
	}

	// Waiting large job should now be automatically admitted!
	largeRec, found, err := stack.Coord.Owner().GetExecution(ctx, largeReq.Key)
	if err != nil || !found || largeRec.State != contract.ExecHeld || largeRec.Grant == nil {
		res.Error = fmt.Sprintf("expected waiting large job admitted after release, found=%v state=%v err=%v", found, largeRec.State, err)
		return res
	}
	if _, err := stack.Coord.CleanupAndClose(ctx, *largeRec.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("close large job: %v", err)
		return res
	}

	// Pump non-turn PoolEvents through EventBridge -> runtime.Service (TurnObserver).
	emitted, err := stack.Coord.EventBridge().PumpOnce(ctx)
	if err != nil || len(emitted) == 0 {
		res.Error = fmt.Sprintf("EventBridge.PumpOnce failed: emitted=%d err=%v", len(emitted), err)
		return res
	}
	for _, tev := range emitted {
		if !tev.Phase.IsNonTurnTrigger() {
			res.Error = fmt.Sprintf("expected non-turn trigger event, got %s", tev.Phase)
			return res
		}
	}
	st := stack.Runtime.Stats()
	if st.NonTurnTriggers == 0 || st.ExtraInferenceCalls != 0 || st.TurnsProcessed != 0 {
		res.Error = fmt.Sprintf("parked wake must record non-turn triggers with 0 model turns & 0 extra inference calls: %+v", st)
		return res
	}

	res.Passed = true
	res.Counts["emitted_non_turn_events"] = int64(len(emitted))
	res.Counts["non_turn_triggers_processed"] = int64(st.NonTurnTriggers)
	res.Counts["model_turns_spent"] = int64(st.TurnsProcessed)
	res.Counts["extra_inference_calls"] = int64(st.ExtraInferenceCalls)
	res.Details = "4c/6g waited on memory_mib while 2c/4g reviewer ran; EventBridge woke parked swarm-b with 0 model turns"
	return res
}

// RunRuntimeParityConformance replays an identical logical lifecycle across all
// 6 cogito runtime adapters (antigravity, claude, codex, cursor, opencode, exec)
// plus interactive hook mode, asserting 8-disposition accounting, delta/noise
// filtering, IsError->PhaseFailed, PII scrubbing, and honest CoverageGap reporting.
func RunRuntimeParityConformance(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "runtime_adapter_parity_all_6",
		SectionRef: "Revision 5 §§8.5, 8.6",
		Counts:     make(map[string]int64),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	baseSnap.Workforce = contract.WorkforceCounts{Desired: 1, Active: 1, AdditionalOpenings: 0, MaxMemberSlots: 4}
	baseSnap.Frontier.ReadyTasks = nil

	clk := contract.NewFakeClock(baseSnap.ObservedAt, baseSnap.BootID)
	state := NewFakeStateProvider(clk)
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(workDir, "parity.db"),
		StateProvider: state,
		Actuator:      state,
		Clock:         clk,
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenService parity: %v", err)
		return res
	}
	defer svc.Close()

	type adapterTrace struct {
		rt       contract.RuntimeKind
		mode     cogito.AdapterMode
		rawSteps []any
		wantEmit int
		wantGap  bool
	}

	secretMeta := func(turnID string, progress contract.ProgressDelta, cp string) cogito.RawMetadata {
		return cogito.RawMetadata{
			LogicalTurnID:     turnID,
			Progress:          progress,
			CheckpointPayload: cp,
			RawPrompt:         "prompt: confidential user instruction",
			RawTranscript:     "transcript: private dialogue",
			RawFilePaths:      []string{"/var/tmp/sandbox/repo/private.go"},
		}
	}

	traces := []adapterTrace{
		{
			rt: contract.RuntimeAntigravity, mode: cogito.ModeDriver, wantEmit: 5, wantGap: true,
			rawSteps: []any{
				cogito.AntigravityRawEvent{Kind: "session_start", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.AntigravityRawEvent{Kind: "token_delta"},
				cogito.AntigravityRawEvent{Kind: "send_cascade_message", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.AntigravityRawEvent{Kind: "trajectory_checkpoint", VerifiedCheckpoint: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{VerifiedCheckpoints: 1}, "cp-ag-1")},
				cogito.AntigravityRawEvent{Kind: "trajectory_idle", RawMetadata: secretMeta("t1", contract.ProgressDelta{AcceptedOutputs: 1}, "")},
				cogito.AntigravityRawEvent{Kind: "trajectory_error", RawMetadata: cogito.RawMetadata{LogicalTurnID: "t2", RawErrorMessage: "rate limit 429"}},
			},
		},
		{
			rt: contract.RuntimeClaude, mode: cogito.ModeDriver, wantEmit: 5, wantGap: false,
			rawSteps: []any{
				cogito.ClaudeRawEvent{Type: "system", Subtype: "init", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.ClaudeRawEvent{Type: "assistant", IsDelta: true},
				cogito.ClaudeRawEvent{Type: "turn_start", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.ClaudeRawEvent{Type: "tool_result", VerifiedCheckpoint: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{VerifiedCheckpoints: 1}, "cp-cl-1")},
				cogito.ClaudeRawEvent{Type: "result", RawMetadata: secretMeta("t1", contract.ProgressDelta{AcceptedOutputs: 1}, "")},
				cogito.ClaudeRawEvent{Type: "tool_result", IsError: true, RawMetadata: cogito.RawMetadata{LogicalTurnID: "t2", RawErrorMessage: "permission denied"}},
			},
		},
		{
			rt: contract.RuntimeCodex, mode: cogito.ModeDriver, wantEmit: 5, wantGap: false,
			rawSteps: []any{
				cogito.CodexRawEvent{Method: "session/started", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.CodexRawEvent{Method: "item/agentMessage/delta"},
				cogito.CodexRawEvent{Method: "turn/started", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.CodexRawEvent{Method: "item/completed", VerifiedCheckpoint: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{VerifiedCheckpoints: 1}, "cp-cx-1")},
				cogito.CodexRawEvent{Method: "turn/completed", TurnStatus: "completed", RawMetadata: secretMeta("t1", contract.ProgressDelta{AcceptedOutputs: 1}, "")},
				cogito.CodexRawEvent{Method: "turn/completed", TurnStatus: "failed", RawMetadata: cogito.RawMetadata{LogicalTurnID: "t2"}},
			},
		},
		{
			rt: contract.RuntimeCursor, mode: cogito.ModeDriver, wantEmit: 5, wantGap: false,
			rawSteps: []any{
				cogito.CursorRawEvent{Type: "system", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.CursorRawEvent{Type: "assistant", IsDelta: true},
				cogito.CursorRawEvent{Type: "turn_start", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.CursorRawEvent{Type: "checkpoint", VerifiedCheckpoint: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{VerifiedCheckpoints: 1}, "cp-cu-1")},
				cogito.CursorRawEvent{Type: "result", RawMetadata: secretMeta("t1", contract.ProgressDelta{AcceptedOutputs: 1}, "")},
				cogito.CursorRawEvent{Type: "error", RawMetadata: cogito.RawMetadata{LogicalTurnID: "t2"}},
			},
		},
		{
			rt: contract.RuntimeOpenCode, mode: cogito.ModeDriver, wantEmit: 5, wantGap: false,
			rawSteps: []any{
				cogito.OpenCodeRawEvent{Type: "system", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.OpenCodeRawEvent{Type: "assistant", IsDelta: true},
				cogito.OpenCodeRawEvent{Type: "turn_start", RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.OpenCodeRawEvent{Type: "checkpoint", VerifiedCheckpoint: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{VerifiedCheckpoints: 1}, "cp-oc-1")},
				cogito.OpenCodeRawEvent{Type: "result", RawMetadata: secretMeta("t1", contract.ProgressDelta{AcceptedOutputs: 1}, "")},
				cogito.OpenCodeRawEvent{Type: "result", IsError: true, RawMetadata: cogito.RawMetadata{LogicalTurnID: "t2"}},
			},
		},
		{
			rt: contract.RuntimeExec, mode: cogito.ModeDriver, wantEmit: 5, wantGap: false,
			rawSteps: []any{
				cogito.ExecRawEvent{Type: "init", ZeroLLMTokens: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.ExecRawEvent{Type: "ping"},
				cogito.ExecRawEvent{Type: "wake", ZeroLLMTokens: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{}, "")},
				cogito.ExecRawEvent{Type: "checkpoint", ZeroLLMTokens: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{VerifiedCheckpoints: 1}, "cp-ex-1")},
				cogito.ExecRawEvent{Type: "turn_result", OK: true, ZeroLLMTokens: true, RawMetadata: secretMeta("t1", contract.ProgressDelta{AcceptedOutputs: 1}, "")},
				cogito.ExecRawEvent{Type: "turn_result", OK: false, ZeroLLMTokens: true, RawMetadata: cogito.RawMetadata{LogicalTurnID: "t2"}},
			},
		},
		{
			rt: contract.RuntimeClaude, mode: cogito.ModeHookInteractive, wantEmit: 2, wantGap: true,
			rawSteps: []any{
				cogito.ClaudeRawEvent{Type: "hook_user_prompt_submit", RawMetadata: cogito.RawMetadata{LogicalTurnID: "hk1"}},
				cogito.ClaudeRawEvent{Type: "hook_stop", RawMetadata: cogito.RawMetadata{LogicalTurnID: "hk1"}},
			},
		},
	}

	var totalEmitted, totalIgnored int64
	for idx, tr := range traces {
		swarmID := fmt.Sprintf("swarm-parity-%s-%d", tr.rt, idx)
		snap := baseSnap.Clone()
		snap.SwarmID = swarmID
		snap.RootSwarmID = swarmID
		state.SeedFromSnapshot(snap)

		role := contract.RoleWorker
		source := contract.SourceDriver
		if tr.rt == contract.RuntimeExec {
			role = contract.RoleExec
			source = contract.SourceExec
		}
		if tr.mode == cogito.ModeHookInteractive {
			source = contract.SourceHook
		}
		adapter, err := cogito.NewRuntimeAdapter(cogito.StreamIdentity{
			Runtime:            tr.rt,
			Source:             source,
			Mode:               tr.mode,
			SessionIncarnation: fmt.Sprintf("sess-%d", idx),
			SwarmID:            swarmID,
			RootSwarmID:        swarmID,
			MemberName:         fmt.Sprintf("member-%d", idx),
			MemberRole:         role,
		}, clk)
		if err != nil {
			res.Error = fmt.Sprintf("NewRuntimeAdapter[%s]: %v", tr.rt, err)
			return res
		}
		cov := adapter.CoverageStatus()
		if cov.CoverageGap != tr.wantGap {
			res.Error = fmt.Sprintf("runtime %s mode %s CoverageGap=%v want=%v", tr.rt, tr.mode, cov.CoverageGap, tr.wantGap)
			return res
		}

		emitted := 0
		for _, raw := range tr.rawSteps {
			nRes, nErr := adapter.Adapt(raw)
			if nErr != nil {
				res.Error = fmt.Sprintf("Adapt[%s]: %v", tr.rt, nErr)
				return res
			}
			if nRes.Ignored {
				totalIgnored++
				continue
			}
			if nRes.Emitted {
				emitted++
				totalEmitted++
				if err := cogito.ValidateTurnEventPrivacy(nRes.Event); err != nil {
					res.Error = fmt.Sprintf("PII/privacy leak on %s: %v", tr.rt, err)
					return res
				}
				cycle, oErr := svc.ObserveTurnWithResult(ctx, nRes.Event)
				if oErr != nil {
					res.Error = fmt.Sprintf("ObserveTurnWithResult[%s]: %v", tr.rt, oErr)
					return res
				}
				if err := cycle.Batch.Validate(); err != nil {
					res.Error = fmt.Sprintf("Batch.Validate[%s]: %v", tr.rt, err)
					return res
				}
				if tr.mode == cogito.ModeHookInteractive && !nRes.Event.MissingHook {
					res.Error = fmt.Sprintf("hook mode event must mark MissingHook=true")
					return res
				}
			}
		}
		if emitted != tr.wantEmit {
			res.Error = fmt.Sprintf("runtime %s emitted=%d want=%d", tr.rt, emitted, tr.wantEmit)
			return res
		}
	}

	if err := svc.Evidence().AuditAllPublicViews(); err != nil {
		res.Error = fmt.Sprintf("AuditAllPublicViews after parity: %v", err)
		return res
	}
	if svc.Stats().ExtraInferenceCalls != 0 {
		res.Error = "parity suite caused extra inference calls"
		return res
	}

	res.Passed = true
	res.Counts["adapters_tested"] = int64(len(traces))
	res.Counts["emitted_turns"] = totalEmitted
	res.Counts["suppressed_noise_events"] = totalIgnored
	res.Details = "all 6 drivers + interactive hook mode evaluated 100% emitted turns with PII scrub and honest gap flags"
	return res
}

// RunGraphIntegrityConformance tests real Nexum v3 GoalStore split/join
// compilation, rejection of unsafe mutations, concurrent CAS conflict, and
// pre/post-visibility crash recovery via revision.CommitCoordinator.
func RunGraphIntegrityConformance(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "graph_integrity_nexum_split_join",
		SectionRef: "Revision 5 §§1.4, 8.5",
		Counts:     make(map[string]int64),
	}

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		res.Error = fmt.Sprintf("rand key: %v", err)
		return res
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		res.Error = fmt.Sprintf("mkdir %s: %v", workDir, err)
		return res
	}
	goals, err := nex.OpenGoalStore(filepath.Join(workDir, "goals"), key)
	if err != nil {
		res.Error = fmt.Sprintf("OpenGoalStore: %v", err)
		return res
	}
	id, err := nex.NewIdentity()
	if err != nil {
		res.Error = fmt.Sprintf("NewIdentity: %v", err)
		return res
	}
	pub, _ := id.Public()
	signer, err := revision.NewNexumIdentitySigner(id)
	if err != nil {
		res.Error = fmt.Sprintf("NewNexumIdentitySigner: %v", err)
		return res
	}

	goalID, err := goals.Create(nex.GoalSpec{
		Nonce:                "replay-graph-goal-1",
		Purpose:              "Test matrix split/join verification",
		ConstraintsHash:      nex.Hash("c1"),
		CompletionPolicyHash: nex.Hash("p1"),
		Planners:             []nex.Public{pub},
	})
	if err != nil {
		res.Error = fmt.Sprintf("GoalStore.Create: %v", err)
		return res
	}

	mkSpec := func(name, purpose, scope string, deps []nex.PlannedDependency) nex.TaskSpec {
		return nex.TaskSpec{
			GoalID: goalID, Nonce: "task-" + name, Purpose: purpose, Scope: scope,
			SpecificationHash: nex.Hash("spec:" + name), AcceptanceHash: nex.Hash("acc:" + name),
			FailurePolicyHash: nex.Hash("fail:" + name), Authority: pub,
			Outputs: []string{"output"}, FailureOutputs: []string{"failure"},
			PlannedDependencies: deps,
		}
	}
	specUp := mkSpec("upstream", "build", "core", nil)
	specMatrix := mkSpec("matrix", "validate adapters", "adapters", []nex.PlannedDependency{
		{Input: "in_up", TaskID: specUp.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specDown := mkSpec("signoff", "final signoff", "signoff", []nex.PlannedDependency{
		{Input: "in_mat", TaskID: specMatrix.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	initRev := nex.PlanRevision{
		GoalID: goalID, Head: goalID, Planner: pub.ID(), RequestID: "seed-0",
		Tasks: []nex.TaskSpec{specUp, specMatrix, specDown},
	}
	head, err := goals.Apply(initRev, nex.Sign(id, nex.PlanSignatureDomain, initRev))
	if err != nil {
		res.Error = fmt.Sprintf("GoalStore.Apply seed: %v", err)
		return res
	}

	reproHash := nex.Hash("method:repro/v1")
	state := revision.GraphState{
		SwarmID: "swm-graph-1", RootSwarmID: "swm-graph-1", GoalID: goalID,
		PlanHead: head, PlanHeight: 1, SteeringEpoch: 1,
		WorkforceRev: 1, DemandRev: 1, PoolRev: 1, TargetSlots: 8,
		SwarmPathEnvelope: []string{"nectere/internal/turnloop"},
		PlannerAuthority:  pub,
		TaskOrder:         []string{"upstream", "matrix", "signoff"},
		Tasks: map[string]*revision.TaskNode{
			"upstream": {
				Name: "upstream", TaskID: specUp.ID(), SpecRevision: 1, PlanRegistered: true,
				Kind: revision.TaskKindImplementation, Status: revision.StatusAccepted,
				Outputs: []string{"output"}, Generation: 1, AuthorMember: "worker-01",
			},
			"matrix": {
				Name: "matrix", TaskID: specMatrix.ID(), SpecRevision: 1, PlanRegistered: true,
				Kind: revision.TaskKindImplementation, Status: revision.StatusUnclaimed,
				AcceptanceCriteria: []string{"all 4 adapters pass"}, RequiredChecks: []string{"go_test_race"},
				OwnedPaths: []string{"nectere/internal/turnloop/adapters"}, Outputs: []string{"output"},
				Deps: []revision.TaskEdge{{TaskName: "upstream", Slot: "output", Outcome: nex.TaskAccepted, Required: true}},
				Verification: revision.VerificationPolicy{
					MinWitnessCount: 2, RequiredWitnesses: []string{"witness-1", "witness-2"},
					DissentPolicy: revision.DissentPolicyBlockFast, RequireReproduction: true, ReproductionMethodHash: reproHash,
				},
				Generation: 1, EstimatedCostUnits: 400, ProvenanceLinks: []string{"prov:matrix"},
			},
			"signoff": {
				Name: "signoff", TaskID: specDown.ID(), SpecRevision: 1, PlanRegistered: true,
				Kind: revision.TaskKindImplementation, Status: revision.StatusWaitingDeps,
				AcceptanceCriteria: []string{"signoff complete"}, Outputs: []string{"output"},
				Deps: []revision.TaskEdge{{TaskName: "matrix", Slot: "output", Outcome: nex.TaskAccepted, Required: true}},
				Generation: 1,
			},
		},
		Members: map[string]*revision.MemberDescriptor{
			"coordinator": {Name: "coordinator", Role: contract.RoleCoordinator, State: "active", CanAssignWitnesses: true},
			"worker-01":   {Name: "worker-01", Role: contract.RoleWorker, State: "active"},
			"witness-1":   {Name: "witness-1", Role: contract.RoleVerifier, State: "parked"},
			"witness-2":   {Name: "witness-2", Role: contract.RoleVerifier, State: "parked"},
		},
		Budget: revision.BudgetState{TotalUnits: 1000, SpentUnits: 100, MaxSingleRevisionUnits: 250, AllowExpansion: true, ChargedActionIDs: map[string]uint64{}},
	}

	inputPin := nex.Hash("input-pin-v1")
	v := revision.NewValidator(revision.ValidatorConfig{})
	prop, err := revision.ProposeTestMatrixSplit(state, revision.TestMatrixSplitRequest{
		ProposalID:     "split-matrix-4",
		ParentTaskName: "matrix",
		JoinTaskName:   "matrix_join",
		Actor:          revision.ActorContext{MemberName: "coordinator", Role: contract.RoleCoordinator, CanAssignWitnesses: true},
		JoinOwner:      "worker-01",
		Reason:         "parallelize 4 independent runtime adapter suites with isolated outputs and verified join",
		Entries: []revision.TestMatrixEntry{
			{ShardID: "a1", SuiteName: "suite_a1", TargetLabel: "a1", InputPinDigest: inputPin, WritePaths: []string{"nectere/internal/turnloop/adapters/a1"}, RequiredChecks: []string{"go_test_race"}, AcceptanceCriteria: []string{"a1 passes"}, EstimatedCostUnits: 100},
			{ShardID: "a2", SuiteName: "suite_a2", TargetLabel: "a2", InputPinDigest: inputPin, WritePaths: []string{"nectere/internal/turnloop/adapters/a2"}, RequiredChecks: []string{"go_test_race"}, AcceptanceCriteria: []string{"a2 passes"}, EstimatedCostUnits: 100},
			{ShardID: "a3", SuiteName: "suite_a3", TargetLabel: "a3", InputPinDigest: inputPin, WritePaths: []string{"nectere/internal/turnloop/adapters/a3"}, RequiredChecks: []string{"go_test_race"}, AcceptanceCriteria: []string{"a3 passes"}, EstimatedCostUnits: 100},
			{ShardID: "a4", SuiteName: "suite_a4", TargetLabel: "a4", InputPinDigest: inputPin, WritePaths: []string{"nectere/internal/turnloop/adapters/a4"}, RequiredChecks: []string{"go_test_race"}, AcceptanceCriteria: []string{"a4 passes"}, EstimatedCostUnits: 100},
		},
		JoinOverheadUnits:         25,
		CoordinationOverheadUnits: 15,
		EvidenceRefs:              []contract.EvidenceRef{{Kind: "artifact", RefID: inputPin}},
	})
	if err != nil {
		res.Error = fmt.Sprintf("ProposeTestMatrixSplit: %v", err)
		return res
	}

	// Negative check 1: overlapping write paths rejected.
	overlap := prop
	overlap.Children = append([]revision.ProposedChildTask(nil), prop.Children...)
	overlap.Children[1].OwnedPaths = []string{"nectere/internal/turnloop/adapters/a1"}
	if _, err := v.ValidateSplitJoinProposal(state, overlap); !errors.Is(err, contract.ErrIncompatibleActions) {
		res.Error = fmt.Sprintf("overlapping write paths expected contract.ErrIncompatibleActions, got %v", err)
		return res
	}

	// Negative check 2: wider permission outside SwarmPathEnvelope rejected.
	widened := prop
	widened.Children = append([]revision.ProposedChildTask(nil), prop.Children...)
	widened.Children[0].OwnedPaths = []string{"nectere/internal/swarm/engine.go"}
	if _, err := v.ValidateSplitJoinProposal(state, widened); !errors.Is(err, revision.ErrScopeWidened) {
		res.Error = fmt.Sprintf("wider scope expected ErrScopeWidened, got %v", err)
		return res
	}

	// Negative check 3: verifier assigned to child rejected.
	selfWit := prop
	selfWit.Children = append([]revision.ProposedChildTask(nil), prop.Children...)
	selfWit.Children[0].AssignedMember = "witness-1"
	if _, err := v.ValidateSplitJoinProposal(state, selfWit); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
		res.Error = fmt.Sprintf("witness assigned to child expected ErrWitnessIndependenceViolation, got %v", err)
		return res
	}

	// Negative check 4: cycle in graph revision rejected with ErrGraphCycle.
	cycPre := prop.Preconditions
	cycPre.ExpectedTaskGenerations = map[string]uint64{
		"matrix":  state.Tasks["matrix"].Generation,
		"signoff": state.Tasks["signoff"].Generation,
	}
	if _, err := v.ValidateMergeProposal(state, revision.MergeProposal{
		ProposalID:               "merge-cycle-1",
		SwarmID:                  state.SwarmID,
		Actor:                    revision.ActorContext{MemberName: "coordinator", Role: contract.RoleCoordinator, CanAssignWitnesses: true},
		Preconditions:            cycPre,
		SourceTaskNames:          []string{"matrix", "signoff"},
		Reason:                   "cycle check",
		PreservesAllChecks:       true,
		PreservesProvenanceLinks: true,
		MergedTask: revision.ProposedMergedTask{
			Name:               "merged_cycle",
			Kind:               revision.TaskKindImplementation,
			Purpose:            "cycle check",
			Scope:              "cycle",
			AcceptanceCriteria: []string{"all 4 adapters pass", "signoff complete"},
			RequiredChecks:     []string{"go_test_race"},
			ProvenanceLinks:    []string{"prov:matrix"},
			Outputs:            []string{"output"},
			Verification:       state.Tasks["matrix"].Verification,
			Deps: []revision.TaskEdge{
				{TaskName: "matrix", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
			},
		},
	}); !errors.Is(err, revision.ErrGraphCycle) {
		res.Error = fmt.Sprintf("merge cycle expected ErrGraphCycle, got %v", err)
		return res
	}

	// Compile & apply valid split against real signed Nexum GoalStore; race two writers.
	prepared1, err := revision.CompileSplitJoin(state, prop, v)
	if err != nil {
		res.Error = fmt.Sprintf("CompileSplitJoin 1: %v", err)
		return res
	}
	prop2 := prop
	prop2.ProposalID = "split-matrix-4-competing"
	prepared2, err := revision.CompileSplitJoin(state, prop2, v)
	if err != nil {
		res.Error = fmt.Sprintf("CompileSplitJoin 2: %v", err)
		return res
	}

	proj := revision.NewInMemoryProjectionStore(state)
	journal := revision.NewInMemoryCommitJournal()
	coord, err := revision.NewCommitCoordinator(revision.CommitCoordinatorConfig{
		PlanStore: revision.NewNexumGoalStoreAdapter(goals), Signer: signer, ProjectionStore: proj, Journal: journal,
	})
	if err != nil {
		res.Error = fmt.Sprintf("NewCommitCoordinator: %v", err)
		return res
	}

	// Inject pre-visibility crash first -> Recover must roll back cleanly.
	coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, _ int, _ string) error {
		if pt == revision.FaultBeforeVisibility {
			return revision.ErrSimulatedInterruption
		}
		return nil
	})
	if _, err := coord.Apply(ctx, prepared1); !errors.Is(err, revision.ErrSimulatedInterruption) {
		res.Error = fmt.Sprintf("expected FaultBeforeVisibility interruption, got %v", err)
		return res
	}
	coord.SetFaultInjector(nil)
	recPre, err := coord.Recover(ctx, state.SwarmID)
	if err != nil || recPre.Outcome != revision.RecoveryRolledBack {
		res.Error = fmt.Sprintf("pre-visibility recover expected RecoveryRolledBack, got %+v err=%v", recPre, err)
		return res
	}

	// Now race prepared1 vs prepared2 concurrently -> exactly 1 winner, 1 ErrConflictingWriter.
	var wg sync.WaitGroup
	applyErrs := make([]error, 2)
	applyRes := make([]revision.CommitResult, 2)
	commits := []*revision.PreparedPlanCommit{prepared1, prepared2}
	startCh := make(chan struct{})
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			applyRes[idx], applyErrs[idx] = coord.Apply(ctx, commits[idx])
		}(i)
	}
	close(startCh)
	wg.Wait()

	winners := 0
	var winnerHead string
	for i := 0; i < 2; i++ {
		if applyErrs[i] == nil {
			winners++
			winnerHead = applyRes[i].NewPlanHead
		} else if !errors.Is(applyErrs[i], revision.ErrConflictingWriter) {
			res.Error = fmt.Sprintf("stale writer expected ErrConflictingWriter, got %v", applyErrs[i])
			return res
		}
	}
	if winners != 1 {
		res.Error = fmt.Sprintf("expected exactly 1 winning writer, got %d", winners)
		return res
	}

	livePlan, err := goals.View(goalID)
	if err != nil {
		res.Error = fmt.Sprintf("GoalStore.View: %v", err)
		return res
	}
	if err := nex.VerifyGoalPlan(livePlan, goalID, winnerHead); err != nil {
		res.Error = fmt.Sprintf("VerifyGoalPlan failed: %v", err)
		return res
	}

	res.Passed = true
	res.Counts["split_children"] = int64(len(prop.Children))
	res.Counts["negative_guards_passed"] = 4
	res.Counts["stale_writer_rejected"] = 1
	res.Details = "real Nexum GoalStore 4-way split/join verified; overlaps, cycles, wider scopes, witness conflicts, and stale heads rejected"
	return res
}
