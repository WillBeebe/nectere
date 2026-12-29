package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/memrouting"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

type e2eTaskSnapshot struct {
	Name        string
	Status      string
	Assignee    string
	HasLease    bool
	LeaseGen    uint64
	DispatchErr string
}

type e2eBoardSnapshot struct {
	Kind     string
	Action   string
	Author   string
	TaskName string
	Text     string
}

type e2eMemberSnapshot struct {
	Name       string
	Role       string
	ModelEnum  string
	ModelLabel string
	State      string
}

type e2eWakeSnapshot struct {
	MemberName string
	ModelEnum  string
	Reason     string
}

type e2eParityState struct {
	Wakes             []e2eWakeSnapshot
	Tasks             []e2eTaskSnapshot
	Members           []e2eMemberSnapshot
	Board             []e2eBoardSnapshot
	DurationPrior     int
	StartTaperTarget  string
	StartTaperSwitch  bool
	StartTaperNotes   string
	PartnerPeer       string
	PartnerReason     string
	PartnerSwitched   bool
	MemroutingPinned  string
	DomainGemProHits  int64
	DomainGemProTotal int64
	DomainOpusHits    int64
	DomainOpusTotal   int64
	PartnersPersisted []memrouting.PartnerRecord
	ExperienceReport  experience.TrialReport
}

func runA5ParityScenario(t *testing.T, attachImpact bool) (e2eParityState, *impact.Recorder) {
	t.Helper()
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
	t.Setenv(EnvStarterMemoria, "active")

	fixedNow := time.Unix(1700000000, 0).UTC()
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	h.mgr.SetLineageClockForTests(func() time.Time { return fixedNow })
	h.mgr.promptSupervisor.Stop()
	h.mgr.waker.Stop()

	var rec *impact.Recorder
	if attachImpact {
		rec = impact.New(fixedNow)
		h.mgr.SetImpactRecorder(rec)
	} else {
		h.mgr.SetImpactRecorder(nil)
	}

	// Seed identical local Memoria experience evidence so duration prior shifts cleanly (+1).
	h.mgr.memory.starterOpts.Blend.PriorWeight = 24
	obs := make([]memoria.Event, 24)
	for i := range obs {
		obs[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
	}
	noErr(t, h.mgr.memory.store.Learn("a5-dur-batch", obs), "Learn duration obs")

	// Seed identical memrouting domain and partner observations.
	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}
	for range 12 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "peer_good", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "peer_bad", false)
	}
	// Seed negative recent shift on pro-next so EvaluateTaskStart triggers a diagnostic hint note.
	for range 10 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO_MAX", "", true)
	}
	for range 16 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO_MAX", "", false)
	}
	store.sealIfDirty()

	f := h.initSwarm("conv-a5-parity", "Feature A5 Parity", "Deterministic E2E instrumented vs uninstrumented parity", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})

	f.spawn("w-gem", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.spawn("w-gem-2", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.spawn("w-opus", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	wTap := spawnTaperable(f, "w-tap", "pro-next")
	f.spawn("v-1", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.task("t_dispatch", "Standard task eligible for memrouting dispatch", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"a5/dispatch.go"}
	})
	f.task("t_taper", "Unclaimed standard task for start-taper evaluation", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"a5/taper.go"}
	})
	f.task("t_nomatch", "Unmatchable capability triggers guarded/skipped", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.CapabilityTags = []string{"cap-none"}
		r.OwnedPaths = []string{"a5/nomatch.go"}
	})

	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")

	// 1. Start-taper hint parity (evaluated while t_taper is claimable).
	prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_taper", wTap.Name)
	noErr(t, err, "EvaluateTaskStart")

	// 2. Dispatch evaluation & claim parity.
	ls.mu.Lock()
	wakes := h.mgr.autoDispatchUnlockedLocked(ls, true)
	ls.mu.Unlock()

	wakeSnaps := make([]e2eWakeSnapshot, 0, len(wakes))
	for _, w := range wakes {
		wakeSnaps = append(wakeSnaps, e2eWakeSnapshot{
			MemberName: w.memberName,
			ModelEnum:  w.modelEnum,
			Reason:     w.reason,
		})
	}
	sort.Slice(wakeSnaps, func(i, j int) bool {
		if wakeSnaps[i].MemberName != wakeSnaps[j].MemberName {
			return wakeSnaps[i].MemberName < wakeSnaps[j].MemberName
		}
		return wakeSnaps[i].Reason < wakeSnaps[j].Reason
	})

	// 3. Duration prior parity.
	ls.mu.RLock()
	durPrior := h.mgr.durationPriorLocked(ls, &TaskRecord{Name: "t_dispatch", ReadOnly: true}, 0)
	ls.mu.RUnlock()

	// 4. Partner selection parity.
	partnerSel := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_bad", RankedPeers: []string{"peer_bad", "peer_good"}},
	)

	// Persist another round-trip observation and seal cleanly.
	store.observeOutcome(f.id, "tier:standard:rw", "MODEL_GEMINI_PRO", partnerSel.Peer, true)
	store.sealIfDirty()

	st := f.state()
	ls.mu.RLock()
	taskSnaps := make([]e2eTaskSnapshot, 0, len(st.Tasks))
	for _, tn := range slices.Sorted(func(yield func(string) bool) {
		for k := range st.Tasks {
			if !yield(k) {
				return
			}
		}
	}) {
		trRec := st.Tasks[tn]
		var leaseGen uint64
		if trRec.Lease != nil {
			leaseGen = trRec.Lease.Generation
		}
		taskSnaps = append(taskSnaps, e2eTaskSnapshot{
			Name:        trRec.Name,
			Status:      trRec.Status,
			Assignee:    trRec.Assignee,
			HasLease:    trRec.Lease != nil,
			LeaseGen:    leaseGen,
			DispatchErr: ls.readyDispatchErr[tn],
		})
	}
	ls.mu.RUnlock()

	boardEntries, _, bErr := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 0)
	noErr(t, bErr, "ReadBoard")
	boardSnaps := make([]e2eBoardSnapshot, 0, len(boardEntries))
	for _, be := range boardEntries {
		boardSnaps = append(boardSnaps, e2eBoardSnapshot{
			Kind:     be.Kind,
			Action:   be.Action,
			Author:   be.Author,
			TaskName: be.TaskName,
			Text:     strings.ReplaceAll(be.Text, f.id, "<SWARM>"),
		})
	}

	memSnaps := make([]e2eMemberSnapshot, 0, len(st.Members))
	for _, mn := range slices.Sorted(func(yield func(string) bool) {
		for k := range st.Members {
			if !yield(k) {
				return
			}
		}
	}) {
		mr := st.Members[mn]
		memSnaps = append(memSnaps, e2eMemberSnapshot{
			Name:       mr.Name,
			Role:       mr.Role,
			ModelEnum:  mr.ModelEnum,
			ModelLabel: mr.ModelLabel,
			State:      mr.State,
		})
	}

	store.mu.Lock()
	adv := store.live
	pinnedVer := store.curVersion
	store.mu.Unlock()

	gemProf, err := adv.Domains.Profile("tier:standard:rw", "MODEL_GEMINI_PRO", 0)
	noErr(t, err, "Profile gemini-pro")
	opusProf, err := adv.Domains.Profile("tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", 0)
	noErr(t, err, "Profile opus")
	partners := adv.Partners.ExportPartners()
	sort.Slice(partners, func(i, j int) bool {
		if partners[i].Domain != partners[j].Domain {
			return partners[i].Domain < partners[j].Domain
		}
		return partners[i].PeerID < partners[j].PeerID
	})

	expRep, err := h.mgr.memory.store.Report(fixedNow)
	noErr(t, err, "experience Report")

	var tapTarget, tapNotes string
	var tapSwitch bool
	if prep != nil {
		tapTarget, tapSwitch, tapNotes = prep.Target.Alias, prep.ShouldSwitch, prep.Notes
	}

	return e2eParityState{
		Wakes:             wakeSnaps,
		Tasks:             taskSnaps,
		Members:           memSnaps,
		Board:             boardSnaps,
		DurationPrior:     durPrior,
		StartTaperTarget:  tapTarget,
		StartTaperSwitch:  tapSwitch,
		StartTaperNotes:   tapNotes,
		PartnerPeer:       partnerSel.Peer,
		PartnerReason:     partnerSel.Reason,
		PartnerSwitched:   partnerSel.Switched,
		MemroutingPinned:  pinnedVer,
		DomainGemProHits:  gemProf.Hits,
		DomainGemProTotal: gemProf.Total,
		DomainOpusHits:    opusProf.Hits,
		DomainOpusTotal:   opusProf.Total,
		PartnersPersisted: partners,
		ExperienceReport:  expRep,
	}, rec
}

func TestA5_E2EParityInstrumentedVsUninstrumented(t *testing.T) {
	offState, offRec := runA5ParityScenario(t, false)
	if offRec != nil {
		t.Fatal("expected nil recorder on uninstrumented run")
	}
	onState, onRec := runA5ParityScenario(t, true)
	if onRec == nil {
		t.Fatal("expected non-nil recorder on instrumented run")
	}

	if !reflect.DeepEqual(offState, onState) {
		t.Fatalf("E2E instrumented vs uninstrumented parity mismatch:\noff=%+v\non =%+v", offState, onState)
	}

	rep := onRec.Snapshot(time.Unix(1700000060, 0).UTC())
	if rep.Schema != impact.Schema || !rep.Complete {
		t.Fatalf("unexpected impact report metadata: %+v", rep)
	}
	for _, row := range rep.Surfaces {
		if row.Evaluated == 0 {
			t.Fatalf("expected non-zero evaluations on E2E surface %q: %+v", row.Surface, row)
		}
		if row.Evaluated != row.Skipped+row.Consulted {
			t.Fatalf("conservation mismatch on %q: %+v", row.Surface, row)
		}
	}
}

func TestA5_SentinelStringsExcludedFromReport(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
	t.Setenv(EnvStarterMemoria, "active")

	fixedNow := time.Unix(1700000000, 0).UTC()
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	h.mgr.SetLineageClockForTests(func() time.Time { return fixedNow })
	h.mgr.promptSupervisor.Stop()
	h.mgr.waker.Stop()

	rec := impact.New(fixedNow)
	h.mgr.SetImpactRecorder(rec)

	const (
		sentinelSwarm  = "SENTINEL_SWARM_SECRET_9A1B"
		sentinelGoal   = "Prompt leak SENTINEL_PROMPT_7C3D path /var/tmp/.nectere/sentinel_secret.db"
		sentinelMember = "worker-SENTINEL-MEM-2F4E"
		sentinelModel  = "custom-model-SENTINEL-MOD-5D6C"
		sentinelTask   = "task_SENTINEL_TASK_8B0A"
		sentinelPeer   = "peer-SENTINEL-PEER-1E9F"
	)

	store := h.mgr.ensureMemroutingStore()
	if store != nil {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", sentinelPeer, true)
		store.sealIfDirty()
	}

	f := h.initSwarm("conv-sentinel", sentinelSwarm, sentinelGoal, func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wSent := f.spawn(sentinelMember, RoleWorker, sentinelModel, func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.AllowSpillover = true
	})
	f.spawn("w-alt", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task(sentinelTask, sentinelGoal, func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"sentinel_dir/sentinel_secret.go"}
	})
	const sentinelTaperTask = "task_SENTINEL_TAPER_3C9D"
	f.task(sentinelTaperTask, sentinelGoal, func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"sentinel_dir/sentinel_taper.go"}
	})

	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	_, _ = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, sentinelTaperTask, wSent.Name)
	ls.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(ls, true)
	_ = h.mgr.durationPriorLocked(ls, &TaskRecord{Name: sentinelTask, ReadOnly: true}, 0)
	ls.mu.Unlock()
	_ = h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: sentinelPeer, RankedPeers: []string{sentinelPeer, "peer_b"}},
	)
	rec.Record(impact.Surface(99), impact.DispositionChanged, impact.ReasonDifferent)

	snap := rec.Snapshot(fixedNow.Add(time.Minute))
	for _, row := range snap.Surfaces {
		if row.Evaluated == 0 {
			t.Fatalf("sentinel test must exercise every surface, got 0 on %q: %+v", row.Surface, row)
		}
	}
	if snap.Diagnostics == nil || snap.Diagnostics.InvalidEnums != 1 {
		t.Fatalf("expected InvalidEnums=1 in sentinel test, got %+v", snap.Diagnostics)
	}
	raw, err := json.Marshal(snap)
	noErr(t, err, "marshal Snapshot")
	low := strings.ToLower(string(raw))
	for _, forbidden := range []string{
		"sentinel",
		"secret",
		"prompt",
		".nectere",
		".db",
		"custom-model",
		strings.ToLower(sentinelSwarm),
		strings.ToLower(sentinelGoal),
		strings.ToLower(sentinelMember),
		strings.ToLower(sentinelModel),
		strings.ToLower(sentinelTask),
		strings.ToLower(sentinelPeer),
	} {
		if strings.Contains(low, forbidden) {
			t.Fatalf("impact JSON leaked forbidden token %q in %s", forbidden, string(raw))
		}
	}
}

func TestA5_DisabledBenchmarkSoakAndReplayExcluded(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
	h := newTestHarness(t, withClock(time.Unix(1700000000, 0).UTC()), withStoppedPromptSupervisor(), withStoppedWaker())

	// 1. Unwired recorder leaves Impact() nil and dispatches without error.
	if h.mgr.Impact() != nil {
		t.Fatalf("expected nil default Impact(), got %v", h.mgr.Impact())
	}

	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	// 2. Replay swarm excluded across all 4 surfaces.
	fRep := h.initSwarm("conv-a5-replay", "Feature Replay Exclusion", "Replay traffic must never record", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	h.mgr.SetSwarmDecisionSource(fRep.id, DecisionTrafficSourceReplay)
	wRep := fRep.spawn("w-rep", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	fRep.spawn("w-rep-2", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	fRep.task("t_rep", "Replay exclusion check", func(r *CreateTaskRequest) { r.ReadOnly = true })

	lsRep, err := h.mgr.getLiveShallow(fRep.id)
	noErr(t, err, "getLiveShallow replay")
	lsRep.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(lsRep, true)
	_ = h.mgr.durationPriorLocked(lsRep, &TaskRecord{Name: "t_rep", ReadOnly: true}, 0)
	lsRep.mu.Unlock()
	_, _ = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fRep.id, "t_rep", wRep.Name)
	_ = h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: fRep.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_a", RankedPeers: []string{"peer_a", "peer_b"}},
	)

	// 3. Benchmark/soak swarm title excluded across all 4 surfaces.
	fSoak := h.initSwarm("conv-a5-soak", "[BENCHMARK-SOAK] Jev Benchmark Soak Trial", "Soak exclusion check", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	wSoakTap := fSoak.spawn("w-soak-1", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.AllowSpillover = true
	})
	fSoak.spawn("w-soak-2", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	fSoak.task("t_soak", "Soak dispatch exclusion", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	_, _ = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fSoak.id, "t_soak", wSoakTap.Name)
	lsSoak, err := h.mgr.getLiveShallow(fSoak.id)
	noErr(t, err, "getLiveShallow soak")
	lsSoak.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(lsSoak, true)
	_ = h.mgr.durationPriorLocked(lsSoak, &TaskRecord{Name: "t_soak", ReadOnly: true}, 0)
	lsSoak.mu.Unlock()
	_ = h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: fSoak.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_a", RankedPeers: []string{"peer_a", "peer_b"}},
	)

	// 4. Clearing recorder stops all subsequent recording cleanly.
	h.mgr.SetImpactRecorder(nil)
	fLive := h.initSwarm("conv-a5-disabled", "Feature Disabled After Clear", "Disabled recorder check", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	fLive.spawn("w-live-1", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	fLive.spawn("w-live-2", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	fLive.task("t_live", "Disabled check", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	lsLive, err := h.mgr.getLiveShallow(fLive.id)
	noErr(t, err, "getLiveShallow live")
	lsLive.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(lsLive, true)
	_ = h.mgr.durationPriorLocked(lsLive, &TaskRecord{Name: "t_live", ReadOnly: true}, 0)
	lsLive.mu.Unlock()

	rep := rec.Snapshot(time.Unix(1700000010, 0).UTC())
	for _, row := range rep.Surfaces {
		if row.Evaluated != 0 {
			t.Fatalf("excluded traffic leaked into surface %q: %+v", row.Surface, row)
		}
	}
}

func TestA5_DefaultGatedShadowComparatorUnknownWhenContested(t *testing.T) {
	if dispatchShadowComparatorEnabled.Load() {
		t.Fatal("expected dispatchShadowComparatorEnabled default false")
	}
	h := newTestHarness(t, withClock(time.Unix(1700000000, 0).UTC()), withStoppedPromptSupervisor(), withStoppedWaker())
	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}
	for range 12 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "", false)
	}
	store.sealIfDirty()

	f := h.initSwarm("conv-a5-gated", "Feature Gated Shadow Compare", "Scored contested dispatch emits unknown/unavailable when comparator disabled", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w-gem", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.spawn("w-gem-2", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.spawn("w-opus", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task("t_contested", "Standard contested task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
	})
	f.task("t_blocked", "Capability blocked task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.CapabilityTags = []string{"nonexistent"}
	})

	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	ls.mu.Lock()
	wakes := h.mgr.autoDispatchUnlockedLocked(ls, true)
	ls.mu.Unlock()
	if len(wakes) != 1 || wakes[0].memberName != "w-gem" {
		t.Fatalf("expected w-gem selected under gated comparator, got %+v", wakes)
	}

	row := surfaceRow(t, rec, impact.SurfaceDispatch)
	if row.Evaluated != 2 || row.Unknown != 1 || row.Guarded != 1 || row.Same != 0 || row.Changed != 0 {
		t.Fatalf("expected unknown=1 guarded=1 (Evaluated=2), got %+v", row)
	}
	if reasonCountFor(row, impact.ReasonUnavailable) != 1 || reasonCountFor(row, impact.ReasonGuard) != 1 {
		t.Fatalf("expected reasons unavailable=1 guard=1, got %+v", row.Reasons)
	}
}

// TestA5_DefaultGatedDispatchSamePlusUnknownEmitsZeroShare pins the default-off
// comparator edge case: equal-bonus same=1 plus contested unknown=1 leaves changed=0
// and changed_share=0, which operators must not read as evidence of no effect.
func TestA5_DefaultGatedDispatchSamePlusUnknownEmitsZeroShare(t *testing.T) {
	if dispatchShadowComparatorEnabled.Load() {
		t.Fatal("expected dispatchShadowComparatorEnabled default false")
	}
	h := newTestHarness(t, withClock(time.Unix(1700000000, 0).UTC()), withStoppedPromptSupervisor(), withStoppedWaker())
	rec := impact.New(time.Unix(1700000000, 0).UTC())
	h.mgr.SetImpactRecorder(rec)

	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}
	for range 12 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "", false)
	}
	store.sealIfDirty()

	f := h.initSwarm("conv-a5-share0", "Feature Gated Share Zero", "Pin same>0 + unknown>0 => changed=0, changed_share=0", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w-same-a", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.CapabilityTags = []string{"cap-same", "uniq-a"}
	})
	f.spawn("w-same-b", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.CapabilityTags = []string{"cap-same", "uniq-b"}
	})
	f.spawn("w-blk-opus", RoleWorker, "opus", func(r *SpawnMemberRequest) {
		r.StartParked = true
	})
	f.task("t_same", "Uniform eligible bonus with blocked distinct-model worker", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.CapabilityTags = []string{"cap-same"}
	})
	f.task("t_contested", "Contested multi-model dispatch", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
	})

	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	ls.mu.Lock()
	wakes := h.mgr.autoDispatchUnlockedLocked(ls, true)
	ls.mu.Unlock()
	if len(wakes) != 2 {
		t.Fatalf("expected 2 claimed dispatches, got %+v", wakes)
	}

	row := surfaceRow(t, rec, impact.SurfaceDispatch)
	if row.Same != 1 || row.Unknown != 1 || row.Changed != 0 || row.Evaluated != 2 {
		t.Fatalf("expected Same=1 Unknown=1 Changed=0 Evaluated=2, got %+v", row)
	}
	if row.ChangedShare == nil || *row.ChangedShare != 0 {
		t.Fatalf("expected ChangedShare=0 when Same=1 Changed=0 Unknown=1, got %v", row.ChangedShare)
	}
	if reasonCountFor(row, impact.ReasonNoEffect) != 1 || reasonCountFor(row, impact.ReasonUnavailable) != 1 {
		t.Fatalf("expected reasons no_effect=1 unavailable=1, got %+v", row.Reasons)
	}
}

func setupFullDispatchBench(b *testing.B, n int, withImpact bool) (*Manager, *liveSwarm, *TaskRecord, *dispatchIndex, map[string]bool, map[string]modelguide.Advice, time.Time) {
	b.Helper()
	lsClient := newTestFakeLS()
	dir := b.TempDir()
	mgr, err := NewManager(lsClient, dir, dir, nil)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	b.Cleanup(mgr.Close)
	mgr.promptSupervisor.Stop()
	mgr.waker.Stop()

	if withImpact {
		mgr.SetImpactRecorder(impact.New(time.Unix(1700000000, 0).UTC()))
	} else {
		mgr.SetImpactRecorder(nil)
	}

	store := mgr.ensureMemroutingStore()
	if store == nil {
		b.Fatal("expected non-nil memroutingStore for dispatch benchmark")
	}
	for range 12 {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "", false)
	}
	store.sealIfDirty()

	ctx := context.Background()
	sw, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Bench Full Dispatch",
		GoalPurpose:       "Realistic dispatch overhead measurement",
		CoordinatorConvID: "conv-bench",
		AutoDispatch:      boolPtr(false),
	})
	if err != nil {
		b.Fatalf("InitSwarm: %v", err)
	}

	reqs := make([]SpawnMemberRequest, n)
	for i := range n {
		model := "gemini-pro"
		if i%2 == 1 {
			model = "opus"
		}
		reqs[i] = SpawnMemberRequest{
			SwarmID:        sw.SwarmID,
			CallerConvID:   "conv-bench",
			Name:           fmt.Sprintf("bw-%04d", i),
			Role:           RoleWorker,
			Model:          model,
			Brief:          "bench worker",
			CapabilityTags: []string{"shared-cap", fmt.Sprintf("uniq-%04d", i)},
			StartParked:    true,
		}
	}
	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-bench",
		Members:      reqs,
	}); err != nil {
		b.Fatalf("SpawnMembersMixed(%d): %v", n, err)
	}

	tRec, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:        sw.SwarmID,
		CallerConvID:   "conv-bench",
		Name:           "t_bench",
		Purpose:        "Realistic candidate normalization and selection",
		CostTier:       CostTierStandard,
		CapabilityTags: []string{"shared-cap"},
	})
	if err != nil {
		b.Fatalf("CreateTask: %v", err)
	}

	ls, err := mgr.getLiveShallow(sw.SwarmID)
	if err != nil {
		b.Fatalf("getLiveShallow: %v", err)
	}
	ls.mu.Lock()
	b.Cleanup(ls.mu.Unlock)
	busy := collectBusyWorkersLocked(ls)
	idx := buildDispatchIndex(mgr, ls, ls.aggregate.Members(), busy)
	guideCache := make(map[string]modelguide.Advice, 8)
	now := time.Unix(1700000000, 0).UTC()
	return mgr, ls, tRec, idx, busy, guideCache, now
}

func benchmarkFullDispatch(b *testing.B, n int, withImpact, rebuildIndex bool) {
	mgr, ls, tRec, idx, busy, guideCache, now := setupFullDispatchBench(b, n, withImpact)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		clear(guideCache)
		curIdx := idx
		if rebuildIndex {
			curIdx = buildDispatchIndex(mgr, ls, ls.aggregate.Members(), busy)
		}
		dw, _ := mgr.selectDispatchWorkerForTaskLocked(ls, tRec, curIdx, busy, guideCache, now)
		if dw == nil {
			b.Fatal("expected selected worker")
		}
	}
}

func BenchmarkA5_DispatchSelect_8_Off(b *testing.B)   { benchmarkFullDispatch(b, 8, false, false) }
func BenchmarkA5_DispatchSelect_8_On(b *testing.B)    { benchmarkFullDispatch(b, 8, true, false) }
func BenchmarkA5_DispatchSelect_64_Off(b *testing.B)  { benchmarkFullDispatch(b, 64, false, false) }
func BenchmarkA5_DispatchSelect_64_On(b *testing.B)   { benchmarkFullDispatch(b, 64, true, false) }
func BenchmarkA5_DispatchSelect_512_Off(b *testing.B) { benchmarkFullDispatch(b, 512, false, false) }
func BenchmarkA5_DispatchSelect_512_On(b *testing.B)  { benchmarkFullDispatch(b, 512, true, false) }

func BenchmarkA5_FullPass_8_Off(b *testing.B)   { benchmarkFullDispatch(b, 8, false, true) }
func BenchmarkA5_FullPass_8_On(b *testing.B)    { benchmarkFullDispatch(b, 8, true, true) }
func BenchmarkA5_FullPass_64_Off(b *testing.B)  { benchmarkFullDispatch(b, 64, false, true) }
func BenchmarkA5_FullPass_64_On(b *testing.B)   { benchmarkFullDispatch(b, 64, true, true) }
func BenchmarkA5_FullPass_512_Off(b *testing.B) { benchmarkFullDispatch(b, 512, false, true) }
func BenchmarkA5_FullPass_512_On(b *testing.B)  { benchmarkFullDispatch(b, 512, true, true) }
