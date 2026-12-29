package swarm

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/memrouting"
)

func surfaceRow(t *testing.T, rec *impact.Recorder, surf impact.Surface) impact.SurfaceReport {
	t.Helper()
	rep := rec.Snapshot(time.Unix(1700000000, 0).UTC())
	for _, row := range rep.Surfaces {
		if row.Surface == surf.String() {
			return row
		}
	}
	t.Fatalf("missing surface %q in report", surf.String())
	return impact.SurfaceReport{}
}

func reasonCountFor(row impact.SurfaceReport, r impact.Reason) uint64 {
	for _, rc := range row.Reasons {
		if rc.Reason == r.String() {
			return rc.Count
		}
	}
	return 0
}

func TestA3_DispatchStatusHelperAndNoDispatchRecord(t *testing.T) {
	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond))
	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}

	fCold := h.initSwarm("conv-a3-disp-cold", "Feature Work", "Real feature dispatch status cold")
	wA := fCold.spawn("wa", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	wB := fCold.spawn("wb", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	wC := fCold.spawn("wc", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	tRec := &TaskRecord{Name: "t_disp", CostTier: CostTierStandard, ReadOnly: false}

	lsCold, err := h.mgr.getLiveShallow(fCold.id)
	noErr(t, err, "getLiveShallow cold")
	lsCold.mu.RLock()

	// Single candidate -> skipped/ineligible.
	scores, st := h.mgr.memroutingDispatchScoresWithStatusLocked(lsCold, tRec, []*dispatchWorker{
		{mem: lsCold.aggregate.Member(wA.Name)},
	})
	if scores != nil || st.Scored || st.Disposition != impact.DispositionSkipped || st.Reason != impact.ReasonIneligible {
		lsCold.mu.RUnlock()
		t.Fatalf("single worker = (%v, %+v), want skipped/ineligible", scores, st)
	}

	// Multiple workers sharing one model -> skipped/ineligible (no viable contest).
	scores, st = h.mgr.memroutingDispatchScoresWithStatusLocked(lsCold, tRec, []*dispatchWorker{
		{mem: lsCold.aggregate.Member(wA.Name)},
		{mem: lsCold.aggregate.Member(wB.Name)},
	})
	if scores != nil || st.Scored || st.Disposition != impact.DispositionSkipped || st.Reason != impact.ReasonIneligible {
		lsCold.mu.RUnlock()
		t.Fatalf("same model workers = (%v, %+v), want skipped/ineligible", scores, st)
	}

	// Cold pinned advisor -> abstained/low_evidence.
	scores, st = h.mgr.memroutingDispatchScoresWithStatusLocked(lsCold, tRec, []*dispatchWorker{
		{mem: lsCold.aggregate.Member(wA.Name)},
		{mem: lsCold.aggregate.Member(wC.Name)},
	})
	if scores != nil || st.Scored || st.Disposition != impact.DispositionAbstained || st.Reason != impact.ReasonLowEvidence {
		lsCold.mu.RUnlock()
		t.Fatalf("cold advisor = (%v, %+v), want abstained/low_evidence", scores, st)
	}
	lsCold.mu.RUnlock()

	// Replay traffic -> skipped/off.
	fRep := h.initSwarm("conv-a3-disp-rep", "Feature Work", "Replay dispatch exclusion")
	h.mgr.SetSwarmDecisionSource(fRep.id, DecisionTrafficSourceReplay)
	wRA := fRep.spawn("wra", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	wRC := fRep.spawn("wrc", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	lsRep, err := h.mgr.getLiveShallow(fRep.id)
	noErr(t, err, "getLiveShallow replay")
	lsRep.mu.RLock()
	scores, st = h.mgr.memroutingDispatchScoresWithStatusLocked(lsRep, tRec, []*dispatchWorker{
		{mem: lsRep.aggregate.Member(wRA.Name)},
		{mem: lsRep.aggregate.Member(wRC.Name)},
	})
	lsRep.mu.RUnlock()
	if scores != nil || st.Scored || st.Disposition != impact.DispositionSkipped || st.Reason != impact.ReasonOff {
		t.Fatalf("replay traffic = (%v, %+v), want skipped/off", scores, st)
	}

	// Missing/tampered pin -> abstained/missing_pin.
	noErr(t, os.MkdirAll(filepath.Join(store.storeDir, memroutingDefaultRoom), 0o755), "mkdir badpin")
	noErr(t, os.WriteFile(filepath.Join(store.storeDir, memroutingDefaultRoom, "badpin.json"), []byte(`{"schema":"tampered"}`), 0o600), "write badpin")
	store.mu.Lock()
	savedVer := store.curVersion
	store.curVersion = "badpin"
	store.mu.Unlock()
	fNoPin := h.initSwarm("conv-a3-disp-nopin", "Feature Work", "Missing pin dispatch status")
	wNA := fNoPin.spawn("wna", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	wNC := fNoPin.spawn("wnc", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	lsNoPin, err := h.mgr.getLiveShallow(fNoPin.id)
	noErr(t, err, "getLiveShallow nopin")
	lsNoPin.mu.RLock()
	scores, st = h.mgr.memroutingDispatchScoresWithStatusLocked(lsNoPin, tRec, []*dispatchWorker{
		{mem: lsNoPin.aggregate.Member(wNA.Name)},
		{mem: lsNoPin.aggregate.Member(wNC.Name)},
	})
	lsNoPin.mu.RUnlock()
	store.mu.Lock()
	store.curVersion = savedVer
	store.mu.Unlock()
	if scores != nil || st.Scored || st.Disposition != impact.DispositionAbstained || st.Reason != impact.ReasonMissingPin {
		t.Fatalf("missing pin = (%v, %+v), want abstained/missing_pin", scores, st)
	}

	// Trained advisor -> Scored=true and matches score-only wrapper.
	for i := 0; i < 12; i++ {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "", false)
	}
	store.sealIfDirty()

	fWarm := h.initSwarm("conv-a3-disp-warm", "Feature Work", "Trained dispatch status")
	wWA := fWarm.spawn("wwa", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	wWC := fWarm.spawn("wwc", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	lsWarm, err := h.mgr.getLiveShallow(fWarm.id)
	noErr(t, err, "getLiveShallow warm")
	cands := []*dispatchWorker{
		{mem: lsWarm.aggregate.Member(wWC.Name)},
		{mem: lsWarm.aggregate.Member(wWA.Name)},
	}
	lsWarm.mu.RLock()
	scores, st = h.mgr.memroutingDispatchScoresWithStatusLocked(lsWarm, tRec, cands)
	wrapped := h.mgr.memroutingDispatchScoresLocked(lsWarm, tRec, cands)
	lsWarm.mu.RUnlock()
	if !st.Scored || len(scores) < 2 || scores["MODEL_GEMINI_PRO"] <= scores["MODEL_CLAUDE_OPUS_HIGH"] {
		t.Fatalf("trained dispatch = (%v, %+v), want Scored=true with GEMINI_PRO lead", scores, st)
	}
	if wrapped["MODEL_GEMINI_PRO"] != scores["MODEL_GEMINI_PRO"] {
		t.Fatalf("wrapper mismatch: wrapped=%v vs scores=%v", wrapped, scores)
	}

	// A3 must NEVER record dispatch itself (only A2 records SurfaceDispatch).
	if row := surfaceRow(t, rec, impact.SurfaceDispatch); row.Evaluated != 0 {
		t.Fatalf("A3 must not record dispatch, got SurfaceDispatch=%+v", row)
	}
}

func TestA3_DurationAttributionBoundariesAndNoMetadata(t *testing.T) {
	t.Run("evidence_23_vs_24_with_starter_mass_24_and_missing_pin_and_gen_and_bounds", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
		t.Setenv(EnvStarterMemoria, "active")

		h := newTestHarness(t)
		rec := impact.New(time.Unix(1700000000, 0).UTC())
		h.mgr.SetImpactRecorder(rec)
		h.mgr.memory.starterOpts.Blend.PriorWeight = 24

		// Batch 1 (12) + Batch 2 (11 in (0,0), 1 in (0,1)) = 23 real local obs in (0,0) + starter mass 24.
		b1 := make([]memoria.Event, 12)
		for i := range b1 {
			b1[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
		}
		noErr(t, h.mgr.memory.store.Learn("dur-b1", b1), "Learn b1")

		b2 := make([]memoria.Event, 12)
		for i := range 11 {
			b2[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
		}
		b2[11] = memoria.Event{A: 0, B: 1, Outcome: 2}
		noErr(t, h.mgr.memory.store.Learn("dur-b2", b2), "Learn b2")

		f23 := h.initSwarm("conv-a3-dur-23", "Feature Duration 23", "Check 23 real evidence gate")
		ls23, err := h.mgr.getLiveShallow(f23.id)
		noErr(t, err, "getLiveShallow 23")

		ls23.mu.Lock()
		opts24 := h.mgr.memory.starterOpts
		opts24.Blend.PriorWeight = 24
		pinned23, _, err := h.mgr.memory.store.PinWithStarter("dur-root-23", opts24)
		noErr(t, err, "PinWithStarter 23")
		ls23.taskMemory = pinned23
		sf23 := h.mgr.taskStarterForecastLocked(ls23, &TaskRecord{ReadOnly: true})
		if sf23.Evidence != 23 || sf23.RequestedPriorWeight != 24 {
			ls23.mu.Unlock()
			t.Fatalf("expected Evidence=23 & RequestedPriorWeight=24, got %+v", sf23)
		}
		if got := h.mgr.durationPriorLocked(ls23, &TaskRecord{ReadOnly: true}, 0); got != 0 {
			ls23.mu.Unlock()
			t.Fatalf("evidence 23 with starter mass 24 must keep prior=0, got %d", got)
		}
		// gen > 0 -> skipped/ineligible.
		if got := h.mgr.durationPriorLocked(ls23, &TaskRecord{ReadOnly: true, Generation: 1}, 0); got != 0 {
			ls23.mu.Unlock()
			t.Fatalf("gen>0 must keep prior=0, got %d", got)
		}
		// Missing pin -> abstained/missing_pin.
		savedTaskMem := ls23.taskMemory
		ls23.taskMemory = nil
		if got := h.mgr.durationPriorLocked(ls23, &TaskRecord{ReadOnly: true}, 0); got != 0 {
			ls23.mu.Unlock()
			t.Fatalf("missing pin must keep prior=0, got %d", got)
		}
		ls23.taskMemory = savedTaskMem

		// Annotation rendering on gen=1 must NOT record SurfaceDuration.
		beforeAnn := surfaceRow(t, rec, impact.SurfaceDuration).Evaluated
		meta := map[string]string{}
		h.mgr.annotateDurationLocked(ls23, &TaskRecord{ReadOnly: true, Generation: 1}, meta)
		ls23.mu.Unlock()
		if afterAnn := surfaceRow(t, rec, impact.SurfaceDuration).Evaluated; afterAnn != beforeAnn {
			t.Fatalf("annotateDurationLocked incremented SurfaceDuration from %d to %d", beforeAnn, afterAnn)
		}

		// Now add 1 more real observation in (0,0) (+11 in (0,1)) -> exact Evidence = 24.
		b3 := make([]memoria.Event, 12)
		b3[0] = memoria.Event{A: 0, B: 0, Outcome: 2}
		for i := 1; i < 12; i++ {
			b3[i] = memoria.Event{A: 0, B: 1, Outcome: 2}
		}
		noErr(t, h.mgr.memory.store.Learn("dur-b3", b3), "Learn b3")

		f24 := h.initSwarm("conv-a3-dur-24", "Feature Duration 24", "Check 24 real evidence actuates")
		ls24, err := h.mgr.getLiveShallow(f24.id)
		noErr(t, err, "getLiveShallow 24")
		ls24.mu.Lock()
		// With bounds headroom (prior=0) -> changed/different.
		if got := h.mgr.durationPriorLocked(ls24, &TaskRecord{ReadOnly: true}, 0); got != 1 {
			ls24.mu.Unlock()
			t.Fatalf("evidence 24 must return prior=1, got %d", got)
		}
		// At upper prior bound (prior=2) -> guarded/guard.
		if got := h.mgr.durationPriorLocked(ls24, &TaskRecord{ReadOnly: true}, 2); got != 2 {
			ls24.mu.Unlock()
			t.Fatalf("prior=2 bound must stay 2, got %d", got)
		}
		ls24.mu.Unlock()

		row := surfaceRow(t, rec, impact.SurfaceDuration)
		if row.Evaluated != 5 || row.Abstained != 2 || row.Skipped != 1 || row.Changed != 1 || row.Guarded != 1 {
			t.Fatalf("unexpected SurfaceDuration counters: %+v", row)
		}
		if reasonCountFor(row, impact.ReasonLowEvidence) != 1 ||
			reasonCountFor(row, impact.ReasonMissingPin) != 1 ||
			reasonCountFor(row, impact.ReasonIneligible) != 1 ||
			reasonCountFor(row, impact.ReasonDifferent) != 1 ||
			reasonCountFor(row, impact.ReasonGuard) != 1 {
			t.Fatalf("unexpected SurfaceDuration reasons: %+v", row.Reasons)
		}

		// Ensure zero impact metadata leaked onto board events or task meta.
		entries, _, err := h.mgr.ReadBoard(f24.id, f24.coordConv, 0, "", "", "", 100)
		noErr(t, err, "ReadBoard")
		for _, e := range entries {
			for k := range e.Meta {
				if strings.Contains(k, "impact") {
					t.Fatalf("forbidden durable impact metadata key %q on board entry", k)
				}
			}
		}
	})

	t.Run("probability_boundaries_below_and_at_0_65", func(t *testing.T) {
		// Exact memoryPrior boundary check immediately below vs at 0.65.
		below := experience.Forecast{Evidence: 24, Probabilities: [3]float64{0.1, 0.250001, 0.649999}}
		at := experience.Forecast{Evidence: 24, Probabilities: [3]float64{0.1, 0.25, 0.65}}
		if got := memoryPrior(below, true, false, 0); got != 0 {
			t.Fatalf("0.649999 triggered prior change: %d", got)
		}
		if got := memoryPrior(at, true, false, 0); got != 1 {
			t.Fatalf("0.65 failed to increment prior: %d", got)
		}

		// Store-backed just-below (<0.65) vs >=0.65 evaluation through durationPriorLocked.
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
		t.Setenv(EnvStarterMemoria, "0")
		h := newTestHarness(t)
		rec := impact.New(time.Unix(1700000000, 0).UTC())
		h.mgr.SetImpactRecorder(rec)

		// 156/240 Outcome=2 + 84/240 Outcome=1 gives P[2] = 0.64981... < 0.65.
		for batch := range 20 {
			rows := make([]memoria.Event, 12)
			for i := range 12 {
				idx := batch*12 + i
				out := 1
				if idx < 156 {
					out = 2
				}
				rows[i] = memoria.Event{A: 0, B: 0, Outcome: out}
			}
			noErr(t, h.mgr.memory.store.Learn(fmt.Sprintf("prob-below-%d", batch), rows), "Learn below")
		}
		fBelow := h.initSwarm("conv-a3-prob-below", "Feature Prob Below", "Probability immediately below 0.65")
		lsBelow, err := h.mgr.getLiveShallow(fBelow.id)
		noErr(t, err, "getLiveShallow below")
		lsBelow.mu.RLock()
		fb := h.mgr.taskForecastLocked(lsBelow, &TaskRecord{ReadOnly: true})
		if fb.Evidence < 24 || fb.Probabilities[2] >= 0.65 || fb.Probabilities[2] < 0.649 {
			lsBelow.mu.RUnlock()
			t.Fatalf("expected P[2] immediately below 0.65, got %.6f (ev=%d)", fb.Probabilities[2], fb.Evidence)
		}
		if got := h.mgr.durationPriorLocked(lsBelow, &TaskRecord{ReadOnly: true}, 0); got != 0 {
			lsBelow.mu.RUnlock()
			t.Fatalf("below-0.65 changed prior to %d", got)
		}
		lsBelow.mu.RUnlock()

		// Add 12 more Outcome=2 observations -> 168/252 => P[2] > 0.65.
		extra := make([]memoria.Event, 12)
		for i := range extra {
			extra[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
		}
		noErr(t, h.mgr.memory.store.Learn("prob-at", extra), "Learn at")
		fAt := h.initSwarm("conv-a3-prob-at", "Feature Prob At", "Probability above 0.65")
		lsAt, err := h.mgr.getLiveShallow(fAt.id)
		noErr(t, err, "getLiveShallow at")
		lsAt.mu.RLock()
		fa := h.mgr.taskForecastLocked(lsAt, &TaskRecord{ReadOnly: true})
		if fa.Probabilities[2] < 0.65 {
			lsAt.mu.RUnlock()
			t.Fatalf("expected P[2] >= 0.65, got %.6f", fa.Probabilities[2])
		}
		if got := h.mgr.durationPriorLocked(lsAt, &TaskRecord{ReadOnly: true}, 0); got != 1 {
			lsAt.mu.RUnlock()
			t.Fatalf(">=0.65 returned prior %d, want 1", got)
		}
		lsAt.mu.RUnlock()

		row := surfaceRow(t, rec, impact.SurfaceDuration)
		if row.Same != 1 || row.Changed != 1 || row.Evaluated != 2 {
			t.Fatalf("unexpected below/at counts: %+v", row)
		}
	})
}

func TestA3_PartnerAttributionAndGuards(t *testing.T) {
	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond))
	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}
	for range 12 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "peer_good", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "peer_bad", false)
	}
	// Mark peer_vetoed_a and peer_vetoed_b archived+vetoed so SelectPartner returns no_eligible_partner.
	store.mu.Lock()
	advLive := store.live
	store.mu.Unlock()
	recs := append(advLive.Partners.ExportPartners(),
		memrouting.PartnerRecord{Domain: "tier:standard:rw", PeerID: "peer_vetoed_a", Archived: true, Vetoed: true, EvidenceMilli: 1000},
		memrouting.PartnerRecord{Domain: "tier:standard:rw", PeerID: "peer_vetoed_b", Archived: true, Vetoed: true, EvidenceMilli: 1000},
	)
	noErr(t, advLive.Partners.LoadPartners(recs), "LoadPartners vetoed")
	store.sealIfDirty()

	f := h.initSwarm("conv-a3-partner", "Feature Partner Routing", "Verify partner attribution")

	// 1. Different selection: res.Peer="peer_bad" -> "peer_good" => changed/different.
	selChanged := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_bad", RankedPeers: []string{"peer_bad", "peer_good"}},
	)
	if selChanged.Peer != "peer_good" {
		t.Fatalf("expected peer_good, got %+v", selChanged)
	}

	// 2. Must compare res.Peer (NOT RankedPeers[0]!) before and after:
	// orig res.Peer == "peer_good" while RankedPeers[0] == "peer_bad" -> Memoria confirms "peer_good" => same/no_effect.
	selSame := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_good", RankedPeers: []string{"peer_bad", "peer_good"}},
	)
	if selSame.Peer != "peer_good" {
		t.Fatalf("expected peer_good kept, got %+v", selSame)
	}

	// 3. Sticky peer & Local -> skipped/ineligible.
	sticky := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, StickyPeer: "peer_bad"},
		RemoteHostProfileSelection{Peer: "peer_bad", RankedPeers: []string{"peer_bad", "peer_good"}, RetainedSticky: true},
	)
	if sticky.Peer != "peer_bad" {
		t.Fatalf("expected sticky peer_bad kept, got %+v", sticky)
	}
	localSel := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id},
		RemoteHostProfileSelection{Local: true, Peer: "local", RankedPeers: []string{"peer_bad", "peer_good"}},
	)
	if !localSel.Local {
		t.Fatalf("expected local selection preserved, got %+v", localSel)
	}

	// 4. Fail-closed guard -> guarded/guard.
	guarded := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{FailClosedError: "policy_guard", Peer: "peer_bad", RankedPeers: []string{"peer_bad", "peer_good"}},
	)
	if guarded.FailClosedError != "policy_guard" {
		t.Fatalf("expected FailClosedError preserved, got %+v", guarded)
	}

	// 5. No eligible partner (empty RankedPeers -> abstained/ineligible; cold peer -> abstained/low_evidence; vetoed peers -> guarded/guard).
	noPeersEmpty := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: ""},
	)
	if noPeersEmpty.Peer != "" {
		t.Fatalf("expected empty peer unchanged, got %+v", noPeersEmpty)
	}
	coldPeers := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_cold_a", RankedPeers: []string{"peer_cold_a", "peer_cold_b"}},
	)
	if coldPeers.Peer != "peer_cold_a" {
		t.Fatalf("expected cold partners to abstain keeping peer_cold_a, got %+v", coldPeers)
	}
	noPeersVeto := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_vetoed_a", RankedPeers: []string{"peer_vetoed_a", "peer_vetoed_b"}},
	)
	if noPeersVeto.Peer != "peer_vetoed_a" {
		t.Fatalf("expected vetoed partners guarded keeping peer_vetoed_a, got %+v", noPeersVeto)
	}

	row := surfaceRow(t, rec, impact.SurfacePartner)
	if row.Evaluated != 8 || row.Changed != 1 || row.Same != 1 || row.Skipped != 2 || row.Guarded != 2 || row.Abstained != 2 {
		t.Fatalf("unexpected SurfacePartner counts: %+v", row)
	}
	if reasonCountFor(row, impact.ReasonDifferent) != 1 ||
		reasonCountFor(row, impact.ReasonNoEffect) != 1 ||
		reasonCountFor(row, impact.ReasonIneligible) != 3 ||
		reasonCountFor(row, impact.ReasonLowEvidence) != 1 ||
		reasonCountFor(row, impact.ReasonGuard) != 2 {
		t.Fatalf("unexpected SurfacePartner reasons: %+v", row.Reasons)
	}
}

func TestA3_StartTaperNoteOnlyAndProtectedWorker(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}

	fAct := h.initSwarm("conv-a3-taper", "Feature Start Taper", "Verify note-only taper and protected worker", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wTap := spawnTaperable(fAct, "w-tap", "pro-next")
	wProt := fAct.spawn("w-prot", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.StrictModelPin = true
		r.AllowSpillover = false
	})
	wVer := spawnParked(fAct, "v-prot", RoleVerifier, "opus-high")

	fAct.task("t_crit", "Critical cost tier stays same (no switch, no shift)", func(r *CreateTaskRequest) {
		r.CostTier = CostTierCritical
		r.OwnedPaths = []string{"a3/crit.go"}
	})
	fAct.task("t_std_shift", "Standard task triggers shift note only", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"a3/std.go"}
	})
	fAct.task("t_prot", "Protected worker check", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"a3/prot.go"}
	})

	// 1. Protected/hard-pinned workers -> guarded/guard without executing start taper.
	if prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fAct.id, "t_prot", wProt.Name); err != nil || prep != nil {
		t.Fatalf("hard-pinned worker EvaluateTaskStart = (%+v, %v), want (nil, nil)", prep, err)
	}
	if prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fAct.id, "t_prot", wVer.Name); err != nil || prep != nil {
		t.Fatalf("verifier EvaluateTaskStart = (%+v, %v), want (nil, nil)", prep, err)
	}

	// 2. Unshifted critical domain -> same/no_effect.
	prepSame, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fAct.id, "t_crit", wTap.Name)
	noErr(t, err, "EvaluateTaskStart t_crit")
	if prepSame == nil || strings.Contains(prepSame.Notes, "memrouting_shift=true") {
		t.Fatalf("unexpected shift note on unshifted domain: %+v", prepSame)
	}

	// 3. Seed strong negative shift on current model in tier:standard:rw so hint.Shifted = true.
	curTok := sanitizeMemroutingToken(nonEmpty(wTap.ModelEnum, wTap.ModelLabel))
	for range 10 {
		store.observeOutcome("", "tier:standard:rw", curTok, "", true)
	}
	for range 16 {
		store.observeOutcome("", "tier:standard:rw", curTok, "", false)
	}
	store.sealIfDirty()
	// Re-pin this swarm to the shifted snapshot cleanly.
	store.unpinSwarm(fAct.id)
	fShift := h.initSwarm("conv-a3-taper-shift", "Feature Start Taper Shifted", "Verify note-only shifted taper", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wShift := spawnTaperable(fShift, "w-shift", "pro-next")
	fShift.task("t_shift", "Standard task note-only hint", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"a3/shift.go"}
	})
	prepShift, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fShift.id, "t_shift", wShift.Name)
	noErr(t, err, "EvaluateTaskStart t_shift")
	if prepShift == nil || !strings.Contains(prepShift.Notes, "memrouting_shift=true") {
		t.Fatalf("expected memrouting_shift=true diagnostic note, got %+v", prepShift)
	}

	row := surfaceRow(t, rec, impact.SurfaceStartTaper)
	if row.Evaluated != 4 || row.Guarded != 2 || row.Same != 1 || row.AdviceOnly != 1 || row.Changed != 0 {
		t.Fatalf("unexpected SurfaceStartTaper counts (advice_only must never count changed): %+v", row)
	}
	if reasonCountFor(row, impact.ReasonGuard) != 2 ||
		reasonCountFor(row, impact.ReasonNoEffect) != 1 ||
		reasonCountFor(row, impact.ReasonHint) != 1 {
		t.Fatalf("unexpected SurfaceStartTaper reasons: %+v", row.Reasons)
	}
}

func TestA3_ReplayTrafficExcludedFromImpact(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
	h := newTestHarness(t)
	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	fRep := h.initSwarm("conv-a3-replay", "Replay Traffic", "Verify replay excluded from impact")
	h.mgr.SetSwarmDecisionSource(fRep.id, DecisionTrafficSourceReplay)
	wRep := fRep.spawn("wrep", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	fRep.task("t_rep", "Replay task", func(r *CreateTaskRequest) { r.ReadOnly = true })

	lsRep, err := h.mgr.getLiveShallow(fRep.id)
	noErr(t, err, "getLiveShallow replay")
	lsRep.mu.RLock()
	_ = h.mgr.durationPriorLocked(lsRep, &TaskRecord{ReadOnly: true}, 0)
	lsRep.mu.RUnlock()

	_ = h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: fRep.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_a", RankedPeers: []string{"peer_a", "peer_b"}},
	)
	_, _ = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fRep.id, "t_rep", wRep.Name)

	rep := rec.Snapshot(time.Unix(1700000010, 0).UTC())
	for _, row := range rep.Surfaces {
		if row.Evaluated != 0 {
			t.Fatalf("replay traffic leaked into surface %q: %+v", row.Surface, row)
		}
	}
	_ = wRep
}
