package contextelastic

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

type aggressiveShadowScorer struct{}

func (aggressiveShadowScorer) Score(snap ContextSnapshot, ev ReplayEvent) (Candidate, []ReasonCode, ObservedEstimateSplit, error) {
	cand, reasons, split, err := (BaselineDeterministicScorer{}).Score(snap, ev)
	if err != nil {
		return Candidate{}, nil, ObservedEstimateSplit{}, err
	}
	if snap.Arm.AllowsAction(ActionAdmit) {
		cand.Action = ActionAdmit
		cand.IsUnchanged = false
		reasons = []ReasonCode{ReasonShadowOnly}
	}
	return cand, reasons, split, nil
}

func TestReplayDeterministicDecisionIDsAndOffShadowZeroInterference(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	events := syntheticWorkerTraceEvents(t0)

	// Capture pure baseline driver execution (no Context Elasticity at all).
	baselineCaps := NewHostCapabilities(HostDirectBuilder, "worker")
	baselineCaps.ObserveTurn = true
	baselineCaps.ObserveUsage = true
	baseDriver := NewFakeDriver(baselineCaps, "model-tier-a", "lease_alpha_g1", 0)
	for _, ev := range events {
		if len(ev.RequestPayload) > 0 {
			baseDriver.Dispatch(ev.RequestPayload, ev.RequestModel, ev.LeaseToken, ev.DeliveryCursor)
		} else if ev.DeliveryCursor > baseDriver.DeliveryCursor || ev.LeaseToken != "" || ev.RequestModel != "" {
			baseDriver.Dispatch(nil, ev.RequestModel, ev.LeaseToken, ev.DeliveryCursor)
		}
	}
	baselineSnap := baseDriver.Snapshot()

	armA, err := ArmMaskFor(ArmA)
	if err != nil {
		t.Fatal(err)
	}
	armH, err := ArmMaskFor(ArmH)
	if err != nil {
		t.Fatal(err)
	}

	// 1. ModeOff repeated replay -> identical DecisionIDs & ReportDigest, zero driver interference.
	runOff := func() ReplayReport {
		eng, err := NewReplayEngine(ReplayConfig{
			Mode:           ModeOff,
			Arm:            armA,
			PolicyRevision: "pol_baseline_v1",
			Pricing:        goldenPriceSchedule(),
			Clock:          NewFakeClock(t0),
		})
		if err != nil {
			t.Fatal(err)
		}
		drv := NewFakeDriver(baselineCaps, "model-tier-a", "lease_alpha_g1", 0)
		rep, err := eng.Replay(NewEventReader(events), drv)
		if err != nil {
			t.Fatal(err)
		}
		if err := drv.AssertZeroInterference(baselineSnap); err != nil {
			t.Fatal(err)
		}
		if err := rep.VerifyZeroInterference(baselineSnap); err != nil {
			t.Fatal(err)
		}
		return rep
	}

	repOff1 := runOff()
	repOff2 := runOff()
	if repOff1.ReportDigest != repOff2.ReportDigest || len(repOff1.Decisions) != 4 {
		t.Fatalf("off replay determinism mismatch: d1=%s d2=%s len=%d", repOff1.ReportDigest, repOff2.ReportDigest, len(repOff1.Decisions))
	}
	for i := range repOff1.Decisions {
		if repOff1.Decisions[i].DecisionID != repOff2.Decisions[i].DecisionID {
			t.Fatalf("DecisionID instability at %d: %s vs %s", i, repOff1.Decisions[i].DecisionID, repOff2.Decisions[i].DecisionID)
		}
		if !repOff1.Decisions[i].ShadowOnly || repOff1.Receipts[i].State != EffectUnchanged {
			t.Fatalf("ModeOff must stay shadow_only and unchanged: dec=%+v rcpt=%+v", repOff1.Decisions[i], repOff1.Receipts[i])
		}
	}

	// 2. ModeShadow with aggressive candidate scorer still preserves baseline requests verbatim.
	engShadow, err := NewReplayEngine(ReplayConfig{
		Mode:           ModeShadow,
		Arm:            armH,
		PolicyRevision: "pol_baseline_v1",
		Pricing:        goldenPriceSchedule(),
		Clock:          NewFakeClock(t0),
		Scorer:         aggressiveShadowScorer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	shadowDriver := NewFakeDriver(baselineCaps, "model-tier-a", "lease_alpha_g1", 0)
	repShadow, err := engShadow.Replay(NewEventReader(events), shadowDriver)
	if err != nil {
		t.Fatal(err)
	}
	if err := shadowDriver.AssertZeroInterference(baselineSnap); err != nil {
		t.Fatalf("shadow mode mutated driver state: %v", err)
	}
	if repShadow.SkippedNonBoundary != 1 || repShadow.Coverage.ObservedBoundaries != 4 || repShadow.Coverage.ExpectedBoundaries != 4 {
		t.Fatalf("unexpected boundary/coverage accounting: %+v", repShadow.Coverage)
	}
	// Verify absent signals marked unknown (e.g. cache_ttl and turn_decision_digest).
	if !slices.Contains(repShadow.Decisions[0].ReasonCodes, ReasonCoverageGap) && repShadow.Coverage.UnknownSignalEvents == 0 {
		t.Fatalf("expected absent signals to be recorded as unknown: %+v", repShadow.Coverage)
	}
	if !repShadow.AmplificationDefined || repShadow.PeakResidentTokens != 2500 {
		t.Fatalf("expected amplification metrics populated: amp=%.2f def=%v peak=%d", repShadow.AmplificationRatio, repShadow.AmplificationDefined, repShadow.PeakResidentTokens)
	}
}

func TestReplayDuplicatesStreamGapsRestartsAndJSONL(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	base := syntheticWorkerTraceEvents(t0)

	// Inject:
	// 1) exact duplicate of ev_tool_grp_2
	// 2) stream sequence gap on ev_report_3 (StreamSeq jumps from 4 to 7 -> missing 3)
	// 3) session restart event on sess_2 with RestartFromSession="sess_1"
	dup := base[2]
	gapEv := base[3]
	gapEv.StreamSeq = 7

	restartEv := base[4]
	restartEv.EventID = "ev_restart_5"
	restartEv.SessionIncarnation = "sess_2"
	restartEv.RestartFromSession = "sess_1"
	restartEv.StreamSeq = 1
	restartEv.Trigger = TriggerIdleCheckIn
	restartEv.Host = HostDirectBuilder
	restartEv.Role = "worker"
	restartEv.ObservedAt = t0.Add(8 * time.Second)
	restartEv.TurnDecisionDigest = strings.Repeat("a", 64)
	restartEv.Usage = &UsageCounter{
		ScopeID:               "scope_worker_1",
		SessionIncarnation:    "sess_2",
		Model:                 "model-tier-a",
		Metering:              MeteringToken,
		IsCumulative:          true,
		PromptTokens:          Int64Ptr(900),
		CacheReadTokens:       Int64Ptr(300),
		CacheWriteTokens:      Int64Ptr(0),
		CompletionTokens:      Int64Ptr(100),
		ThinkingTokens:        Int64Ptr(25),
		CallCount:             Int64Ptr(1),
		TotalsIncludeCached:   BoolPtr(true),
		TotalsIncludeThinking: BoolPtr(true),
	}

	streamEvents := []ReplayEvent{base[0], base[1], base[2], dup, gapEv, base[4], restartEv}

	// Round-trip through JSONL EventReader.
	var jl bytes.Buffer
	for _, ev := range streamEvents {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		jl.Write(raw)
		jl.WriteByte('\n')
	}
	reader, err := NewEventReaderFromJSONL(strings.NewReader(jl.String()))
	if err != nil {
		t.Fatal(err)
	}

	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	driver := NewFakeDriver(caps, "model-tier-a", "lease_alpha_g1", 0)
	eng, err := NewReplayEngine(ReplayConfig{
		Mode:           ModeShadow,
		PolicyRevision: "pol_baseline_v1",
		Pricing:        goldenPriceSchedule(),
		Clock:          NewFakeClock(t0),
	})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := eng.Replay(reader, driver)
	if err != nil {
		t.Fatal(err)
	}

	if rep.DuplicateEvents != 1 {
		t.Fatalf("expected 1 duplicate event deduplicated, got %d", rep.DuplicateEvents)
	}
	if rep.Restarts != 1 {
		t.Fatalf("expected 1 session restart recorded, got %d", rep.Restarts)
	}
	if len(rep.StreamGaps) != 1 || rep.StreamGaps[0].MissingCount != 3 {
		t.Fatalf("expected stream gap of 3 missing seqs, got %+v", rep.StreamGaps)
	}
	if rep.Coverage.StreamGapMissing != 3 || rep.Coverage.CoveragePct >= 100 {
		t.Fatalf("expected reduced coverage denominator on stream gap: %+v", rep.Coverage)
	}
	// Duplicate ev_tool_grp_2 must NOT double-count usage or decisions.
	// Expected usage calls: 1 (ev_tool_grp_2) + 1 (ev_report_3) + 1 (ev_restart_5) = 3 calls.
	if rep.AggregatedUsage.Calls != 3 || len(rep.Decisions) != 5 {
		t.Fatalf("unexpected usage calls (%d) or decisions (%d)", rep.AggregatedUsage.Calls, len(rep.Decisions))
	}
	// Cleanly restarted session (sess_2) must NOT inherit stream_seq_gap from sess_1.
	lastDec := rep.Decisions[len(rep.Decisions)-1]
	if lastDec.EventID != "ev_restart_5" || slices.Contains(lastDec.ReasonCodes, ReasonCoverageGap) || !slices.Contains(lastDec.ReasonCodes, ReasonShadowOnly) {
		t.Fatalf("restarted session should not inherit prior session stream_seq_gap: %+v", lastDec)
	}
}
