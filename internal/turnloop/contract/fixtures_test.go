package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"
)

var updateGolden = flag.Bool("update-golden", false, "regenerate canonical testdata/golden/*.json files")

func TestGoldenFixturesRoundTripAndValidity(t *testing.T) {
	canonical, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}

	files := map[string]any{
		"five_plus_sixty.json":    canonical.FivePlusSixty,
		"sixty_four_to_ten.json":  canonical.SixtyFourToTen,
		"parked_reviewer.json":    canonical.ParkedReviewer,
		"eight_core_trace.json":   canonical.EightCoreTrace,
		"race_and_replay.json":    canonical.RaceAndReplay,
		"missed_parallelism.json": canonical.MissedParallelism,
	}

	if *updateGolden {
		dir := filepath.Join("testdata", "golden")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		for name, val := range files {
			raw, err := marshalPrettyJSON(val)
			if err != nil {
				t.Fatalf("marshal %s: %v", name, err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), raw, 0o644); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}
	}

	loaded, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}

	// Byte-exact canonical JSON comparison between BuildCanonicalGoldenFixtures and checked-in golden files.
	wantJSON, err := marshalPrettyJSON(canonical)
	if err != nil {
		t.Fatalf("marshal canonical: %v", err)
	}
	gotJSON, err := marshalPrettyJSON(loaded)
	if err != nil {
		t.Fatalf("marshal loaded: %v", err)
	}
	if !bytes.Equal(wantJSON, gotJSON) {
		t.Fatalf("embedded testdata/golden/*.json drifted from BuildCanonicalGoldenFixtures (run go test -update-golden)")
	}

	// Validate every object across all fixtures.
	for _, tc := range loaded.FivePlusSixty.Cases {
		if err := tc.Event.Validate(); err != nil {
			t.Errorf("%s event invalid: %v", tc.Name, err)
		}
		if err := tc.Snapshot.Validate(); err != nil {
			t.Errorf("%s snapshot invalid: %v", tc.Name, err)
		}
		if err := tc.ExpectedDecision.Validate(); err != nil {
			t.Errorf("%s expected decision invalid: %v", tc.Name, err)
		}
		if tc.ExpectedCard != nil {
			if err := tc.ExpectedCard.ValidatePublicSafe(); err != nil {
				t.Errorf("%s expected card unsafe: %v", tc.Name, err)
			}
		}
		if tc.SecondConcurrentEvent != nil {
			if err := tc.SecondConcurrentEvent.Validate(); err != nil {
				t.Errorf("%s second concurrent event invalid: %v", tc.Name, err)
			}
		}
	}
	if err := loaded.SixtyFourToTen.SlotProfile.Validate(); err != nil {
		t.Errorf("64->10 slot profile invalid: %v", err)
	}
	if err := loaded.ParkedReviewer.WaitingLargeJob.Validate(); err != nil {
		t.Errorf("parked reviewer waiting large job invalid: %v", err)
	}
	if err := loaded.ParkedReviewer.ParkedReviewerJob.Validate(); err != nil {
		t.Errorf("parked reviewer job invalid: %v", err)
	}
	if err := loaded.ParkedReviewer.ReleaseEvent.Validate(); err != nil {
		t.Errorf("parked reviewer release event invalid: %v", err)
	}
	if err := loaded.RaceAndReplay.RunnerARequest.Validate(); err != nil {
		t.Errorf("race runner-a request invalid: %v", err)
	}
	if err := loaded.RaceAndReplay.RunnerBRequest.Validate(); err != nil {
		t.Errorf("race runner-b request invalid: %v", err)
	}
	if err := loaded.RaceAndReplay.InitialGrantA.Validate(); err != nil {
		t.Errorf("race initial grant invalid: %v", err)
	}
	if err := loaded.RaceAndReplay.ValidClosedReceiptA.Validate(); err != nil {
		t.Errorf("race valid closed receipt invalid: %v", err)
	}
}

func TestFixtureFivePlusSixtyInvariants(t *testing.T) {
	fixtures, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	if len(fixtures.FivePlusSixty.Cases) != 5 {
		t.Fatalf("expected 5 §1.1 fixtures, got %d", len(fixtures.FivePlusSixty.Cases))
	}

	// 1a: 60 ready fitting -> target 65 in ONE decision, reuse 4 idle + spawn 56.
	c1a := fixtures.FivePlusSixty.Cases[0]
	if c1a.ExpectedDecision.TargetActive != 65 {
		t.Fatalf("1a target = %d, want 65", c1a.ExpectedDecision.TargetActive)
	}
	if got := c1a.ExpectedDecision.Actions[1].Params.ReuseIdleCount + c1a.ExpectedDecision.Actions[1].Params.SpawnBatchCount; got != 60 {
		t.Fatalf("1a reuse+spawn = %d, want 60", got)
	}

	// 1b: 19 workers + 6 independent reviews = 30 active, explain 35 unused slots.
	c1b := fixtures.FivePlusSixty.Cases[1]
	if c1b.ExpectedDecision.TargetActive != 30 || c1b.ExpectedDecision.UnusedSlotsExplanation == "" {
		t.Fatalf("1b target=%d explanation=%q", c1b.ExpectedDecision.TargetActive, c1b.ExpectedDecision.UnusedSlotsExplanation)
	}

	// 1c: 5 serial tasks -> stay at 5 with serial_frontier.
	c1c := fixtures.FivePlusSixty.Cases[2]
	if c1c.ExpectedDecision.TargetActive != 5 || len(c1c.ExpectedDecision.Actions) != 0 || c1c.ExpectedDecision.NoChangeReason != ReasonSerialFrontier {
		t.Fatalf("1c unexpected serial restraint: %+v", c1c.ExpectedDecision)
	}

	// 1d: 60 openings, 12 profiles fit -> target 17, resources blocked on memory_mib.
	c1d := fixtures.FivePlusSixty.Cases[3]
	if c1d.ExpectedDecision.TargetActive != 17 || c1d.ExpectedDecision.Dispositions.Resources.Status != DispositionBlocked || c1d.ExpectedDecision.Dispositions.Resources.LimitingDimension != "memory_mib" || !c1d.RequiresNonTurnReeval {
		t.Fatalf("1d unexpected memory bottleneck decision: %+v", c1d.ExpectedDecision)
	}

	// 1e: two concurrent turns observing same snapshot -> second fails stale workforce rev and must rebase.
	c1e := fixtures.FivePlusSixty.Cases[4]
	if c1e.SecondConcurrentEvent == nil {
		t.Fatal("1e missing second concurrent turn event")
	}
	postFirstCommit := LiveRevisionState{
		PlanHead:     c1e.Snapshot.PlanHead,
		WorkforceRev: c1e.Snapshot.WorkforceRev + 1,
		DemandRev:    c1e.Snapshot.DemandRev + 1,
		PoolRev:      c1e.Snapshot.PoolRev + 1,
	}
	if err := CheckActionPreconditions(c1e.ExpectedDecision.Actions[1], postFirstCommit); !errors.Is(err, ErrStaleDemandRevision) && !errors.Is(err, ErrStaleWorkforceRevision) {
		t.Fatalf("1e second concurrent turn must detect stale rev and rebase, got %v", err)
	}
}

func TestFixtureSixtyFourToTenProgressionAndStaleReplay(t *testing.T) {
	fixtures, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	f := fixtures.SixtyFourToTen

	var currentDemand *DemandSpec
	liveActive := 0
	draining := 0
	swarmBClaimed := 0
	totalPoolSlots := 64

	for _, step := range f.Steps {
		availableNow := 0
		if step.Demand != nil {
			out, err := CheckDemandRevision(currentDemand, *step.Demand)
			if out.Status != step.ExpectedDemandStatus {
				t.Fatalf("step %s: demand status=%s want=%s (err=%v)", step.StepName, out.Status, step.ExpectedDemandStatus, err)
			}
			if out.Status == DemandApplied {
				cp := step.Demand.Clone()
				currentDemand = &cp
				if cp.DesiredSlots > liveActive {
					liveActive = cp.DesiredSlots
				} else if cp.DesiredSlots < liveActive {
					draining += liveActive - cp.DesiredSlots
					liveActive = cp.DesiredSlots
				}
			}
		}
		if step.ReleasedCount > 0 {
			draining -= step.ReleasedCount
			availableNow = totalPoolSlots - liveActive - draining - swarmBClaimed
			swarmBClaimed += availableNow
		}
		if liveActive != step.ExpectedLiveActive || draining != step.ExpectedDraining || availableNow != step.ExpectedAvailablePool || swarmBClaimed != step.ExpectedSwarmBClaimed {
			t.Fatalf("step %s mismatch: got active=%d draining=%d avail=%d swarmB=%d, want active=%d draining=%d avail=%d swarmB=%d",
				step.StepName, liveActive, draining, availableNow, swarmBClaimed,
				step.ExpectedLiveActive, step.ExpectedDraining, step.ExpectedAvailablePool, step.ExpectedSwarmBClaimed)
		}
	}
}

func TestFixtureParkedReviewerNoFutureWithholding(t *testing.T) {
	fixtures, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	f := fixtures.ParkedReviewer

	// Release trigger is a non-turn event (parked swarm spends zero tokens).
	if !f.ReleaseEvent.Phase.IsNonTurnTrigger() {
		t.Fatalf("expected non-turn trigger phase, got %q", f.ReleaseEvent.Phase)
	}

	largeFits, largeWhy, _, err := CheckAdmissionFit(f.PoolEnvelope.Effective, f.IncumbentHeld, nil, f.WaitingLargeJob.Vector)
	if err != nil {
		t.Fatalf("CheckAdmissionFit large: %v", err)
	}
	if largeFits != f.ExpectedLargeFit || largeWhy != f.ExpectedLargeWhy {
		t.Fatalf("large job fit=(%v,%q), want (%v,%q)", largeFits, largeWhy, f.ExpectedLargeFit, f.ExpectedLargeWhy)
	}

	revFits, revWhy, _, err := CheckAdmissionFit(f.PoolEnvelope.Effective, f.IncumbentHeld, nil, f.ParkedReviewerJob.Vector)
	if err != nil {
		t.Fatalf("CheckAdmissionFit reviewer: %v", err)
	}
	if revFits != f.ExpectedReviewFit || revWhy != "" {
		t.Fatalf("parked reviewer should fit immediately with no future withholding: fit=(%v,%q)", revFits, revWhy)
	}
}

// TestFixtureEightCoreTraceExactArithmetic reproduces the deterministic
// synthetic trace from Revision 5 §5:290-298 directly from the frozen fixture.
func TestFixtureEightCoreTraceExactArithmetic(t *testing.T) {
	fixtures, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	f := fixtures.EightCoreTrace

	runSim := func(rule string) SyntheticRuleOutcome {
		type running struct {
			job    SyntheticJob
			endSec int
		}
		var active []running
		var waiting []SyntheticJob
		for _, j := range f.Jobs {
			if j.AlreadyRunning {
				active = append(active, running{job: j, endSec: j.DurationSeconds})
			} else {
				waiting = append(waiting, j)
			}
		}

		now := 0
		largeStart := -1
		idleCoreSec := 0

		freeCores := func() int {
			used := 0
			for _, a := range active {
				used += a.job.Cores
			}
			return f.TotalCores - used
		}

		admit := func() {
			for {
				picked := -1
				switch rule {
				case "strict_global_fifo":
					if len(waiting) > 0 && waiting[0].Cores <= freeCores() {
						picked = 0
					}
				case "use_available_capacity_now":
					for i, w := range waiting {
						if w.Cores <= freeCores() {
							picked = i
							break
						}
					}
				case "protected_backfill_rejected":
					if len(waiting) > 0 && waiting[0].Cores <= freeCores() {
						picked = 0
					} else if len(waiting) > 1 {
						// Shadow reservation: head large job starts when current incumbent ends (t=30).
						// Only the head FIFO job of the other root (waiting[1]) may backfill;
						// later jobs from that FIFO root cannot leapfrog it.
						headStart := now
						for _, a := range active {
							if a.endSec > headStart {
								headStart = a.endSec
							}
						}
						if waiting[1].Cores <= freeCores() && now+waiting[1].DurationSeconds <= headStart {
							picked = 1
						}
					}
				}
				if picked < 0 {
					return
				}
				j := waiting[picked]
				waiting = append(waiting[:picked], waiting[picked+1:]...)
				if j.ID == "large-8c" {
					largeStart = now
				}
				active = append(active, running{job: j, endSec: now + j.DurationSeconds})
			}
		}

		admit()
		for len(active) > 0 {
			nextEnd := active[0].endSec
			for _, a := range active[1:] {
				if a.endSec < nextEnd {
					nextEnd = a.endSec
				}
			}
			idleCoreSec += freeCores() * (nextEnd - now)
			now = nextEnd
			// Process all completions before admissions at equal times (§5:290).
			var still []running
			for _, a := range active {
				if a.endSec > now {
					still = append(still, a)
				}
			}
			active = still
			admit()
		}
		return SyntheticRuleOutcome{
			Rule:            rule,
			LargeJobStartS:  largeStart,
			BatchEndS:       now,
			IdleCoreSeconds: idleCoreSec,
		}
	}

	for _, want := range f.Expected {
		got := runSim(want.Rule)
		if got != want {
			t.Errorf("rule %s: got %+v, want %+v", want.Rule, got, want)
		}
	}
}

func TestFixtureMissedParallelismArithmetic(t *testing.T) {
	fixtures, err := LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	for _, tc := range fixtures.MissedParallelism.Cases {
		got, err := tc.Sample.ComputeMissedTaskSeconds()
		if err != nil {
			t.Fatalf("%s: %v", tc.Name, err)
		}
		if got != tc.ExpectedTaskSecs {
			t.Errorf("%s: got %.1f missed task-seconds, want %.1f", tc.Name, got, tc.ExpectedTaskSecs)
		}
	}
}

func marshalPrettyJSON(v any) ([]byte, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}
