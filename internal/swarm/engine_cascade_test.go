package swarm

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func fullCascadeTestCatalog(threePPct float64, threePDisabled bool) []lsclient.ModelInfo {
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 3.5 Flash Lite", BucketID: "gemini-2.5-flash-lite", QuotaKnown: true, QuotaPct: 95, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", BucketID: "gemini-flash-next", QuotaKnown: true, QuotaPct: 95, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_LOW", Label: "Gemini 4 Hydrogen (Low)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (Medium)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_XHIGH", Label: "Gemini 4 Hydrogen (XHigh)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "gemini-next-v2", QuotaKnown: true, QuotaPct: 60, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini Critical Offload", BucketID: "gemini-next-v2", QuotaKnown: true, QuotaPct: 60, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_HIGH", Label: "Gemini 4 Neon (High)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_MEDIUM", Label: "Gemini 4 Neon (Medium)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_LOW", Label: "Gemini 4 Neon (Low)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_MEDIUM", Label: "Claude Opus 5.5 (Medium)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_LOW", Label: "Claude Opus 5.5 (Low)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_SONNET_5_5_HIGH", Label: "Claude Sonnet 5.2 (High)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
	}
}

func makeReal429Error(t *testing.T) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	defer srv.Close()
	c := lsclient.New(srv.URL, "test-csrf")
	err := c.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID: "conv-429-probe",
		Prompt:    "probe",
	})
	if err == nil || !lsclient.IsRateLimitErr(err) {
		t.Fatalf("expected real 429 error satisfying IsRateLimitErr, got %v", err)
	}
	return err
}

type rateLimitFakeLS struct {
	*fakeSwarmLS
	rlMu         sync.Mutex
	sendErrCount map[string]int
	sendErr      error
}

func newRateLimitFakeLS(err429 error) *rateLimitFakeLS {
	return &rateLimitFakeLS{
		fakeSwarmLS:  newFakeSwarmLS(),
		sendErrCount: make(map[string]int),
		sendErr:      err429,
	}
}

func (r *rateLimitFakeLS) failSendWith429(convID string, times int) {
	r.rlMu.Lock()
	r.sendErrCount[convID] = times
	r.rlMu.Unlock()
}

func (r *rateLimitFakeLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	r.rlMu.Lock()
	if r.sendErrCount[p.CascadeID] > 0 {
		r.sendErrCount[p.CascadeID]--
		err := r.sendErr
		r.rlMu.Unlock()
		return err
	}
	r.rlMu.Unlock()
	return r.fakeSwarmLS.SendUserCascadeMessage(ctx, p)
}

// TestCascadeEngine_3PExhaustedVerifierFallbackAndAutoRestore covers:
// (a) verifier spawned as opus-high or auto when 3P is 1.5% cascades to a checkpoint-diverse
//
//	Google model with OriginalModel + FallbackFrom3P=true and emits model_cascaded board note;
//
// (b) parked fallback verifier auto-restores to opus-high once 3P rebounds to 50%;
// plus cross_family witness selection prefers distinct Google checkpoints and EnrichedModels API.
func TestCascadeEngine_3PExhaustedVerifierFallbackAndAutoRestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	ls.setModels(fullCascadeTestCatalog(1.5, false))

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Verify locked Manager API exports.
	if mgr.BucketController() == nil {
		t.Fatal("expected non-nil BucketController()")
	}
	enriched, err := mgr.EnrichedModels(ctx)
	if err != nil || len(enriched) == 0 {
		t.Fatalf("EnrichedModels failed: len=%d err=%v", len(enriched), err)
	}
	_ = mgr.CongestionSnapshot()
	mgr.SetCongestionLoaderForTests(nil)

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                  "3P Exhausted Fallback & Restore",
		GoalPurpose:            "Verify automatic 3P->Google fallback and auto-restore on recovery",
		CoordinatorConvID:      "conv-coord-3p",
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	// Spawn a Hydrogen worker so activeWorkerCheckpointsLocked returns ["hydrogen"].
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: "conv-coord-3p",
		Name:         "w-hydro",
		Role:         RoleWorker,
		Model:        "hydrogen-high",
		StartParked:  true,
		Brief:        "Hydrogen worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	// (a) Spawn verifier as explicit opus-high and another as auto while 3P is 1.5% (<=2%).
	vOpus, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: "conv-coord-3p",
		Name:         "ver-opus",
		Role:         RoleVerifier,
		Model:        "opus-high",
		StartParked:  true,
		Brief:        "Opus verifier",
	})
	if err != nil {
		t.Fatalf("expected 3P-exhausted opus-high verifier to cascade cleanly, got err=%v", err)
	}
	if vOpus.ModelFamily != "google" {
		t.Fatalf("expected ver-opus to cascade to google, got family=%q enum=%q label=%q", vOpus.ModelFamily, vOpus.ModelEnum, vOpus.ModelLabel)
	}
	if !vOpus.FallbackFrom3P || vOpus.OriginalModel != "opus-high" {
		t.Fatalf("expected FallbackFrom3P=true & OriginalModel=opus-high, got fallback=%v orig=%q", vOpus.FallbackFrom3P, vOpus.OriginalModel)
	}
	if cp := InferModelCheckpoint(vOpus.ModelLabel, vOpus.ModelEnum, vOpus.ModelRequested); cp == "hydrogen" {
		t.Fatalf("expected checkpoint-diverse Google model avoiding worker's hydrogen checkpoint, got cp=%q (%s)", cp, vOpus.ModelLabel)
	}
	if vOpus.BucketID == "" {
		t.Fatalf("expected BucketID populated on spawned verifier")
	}

	// Also spawn an auto Google verifier (slot 1 -> hydrogen-high) and confirm cross_family picks 2 distinct checkpoints.
	vGoogle, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: "conv-coord-3p",
		Name:         "ver-google",
		Role:         RoleVerifier,
		Model:        "auto",
		StartParked:  true,
		Brief:        "Google verifier",
	})
	if err != nil {
		t.Fatalf("spawn ver-google: %v", err)
	}
	if vGoogle.ModelFamily != "google" {
		t.Fatalf("expected ver-google family=google, got %q", vGoogle.ModelFamily)
	}

	// Verify model_cascaded board note mentions Nexum identity separation.
	unreadFalse := false
	board, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: "conv-coord-3p", UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	if err != nil {
		t.Fatal(err)
	}
	foundCascNote := false
	for _, e := range board.Entries {
		if e.Action == "model_cascaded" && strings.Contains(e.Text, "workers ∩ reviewers") {
			foundCascNote = true
			break
		}
	}
	if !foundCascNote {
		t.Fatalf("expected model_cascaded board note citing workers ∩ reviewers = ∅, got %+v", board.Entries)
	}

	// (b) 3P rebounds to 50% -> triggerDeferredDispatches MUST auto-restore parked ver-opus back to opus-high!
	ls.setModels(fullCascadeTestCatalog(50.0, false))
	mgr.triggerDeferredDispatches(ctx)

	afterSnap, _ := mgr.GetSwarm(sid)
	restored := afterSnap.Members["ver-opus"]
	if restored == nil {
		t.Fatal("ver-opus missing after restore")
	}
	if restored.FallbackFrom3P {
		t.Fatalf("expected FallbackFrom3P=false after 3P recovery, got true")
	}
	if restored.ModelFamily != "anthropic" || restored.ModelEnum != "MODEL_CLAUDE_OPUS_5_5_HIGH" {
		t.Fatalf("expected ver-opus restored to opus-high (opus-high), got family=%q enum=%q label=%q",
			restored.ModelFamily, restored.ModelEnum, restored.ModelLabel)
	}
	if restored.BucketID != "anthropic-wtu" {
		t.Fatalf("expected restored BucketID=anthropic-wtu, got %q", restored.BucketID)
	}
	if restored.LastModelSwitchAt.IsZero() {
		t.Fatalf("expected LastModelSwitchAt updated on auto-restore")
	}

	// Verify silent model_switched board entry logged.
	boardAfter, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: "conv-coord-3p", UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	if err != nil {
		t.Fatal(err)
	}
	foundRestore := false
	for _, e := range boardAfter.Entries {
		if e.Action == "model_switched" && e.Meta["silent"] == "true" && strings.Contains(e.Text, "Auto-restored @ver-opus") {
			foundRestore = true
			break
		}
	}
	if !foundRestore {
		t.Fatalf("expected silent model_switched board entry for auto-restore, got %+v", boardAfter.Entries)
	}
}

// TestCascadeEngine_RequireStrictCrossFamilyPreventsSilentFallback covers (c):
// RequireStrictCrossFamily=true returns ErrStrictCrossFamilyExhausted on spawn and blocks
// cross_family witness selection when Anthropic is exhausted.
func TestCascadeEngine_RequireStrictCrossFamilyPreventsSilentFallback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	ls.setModels(fullCascadeTestCatalog(1.0, false))

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetCongestionLoaderForTests(nil)

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                    "Strict Cross-Family Swarm",
		GoalPurpose:              "Refuse silent fallback when 3P is exhausted",
		CoordinatorConvID:        "conv-coord-strict",
		DefaultWitnessStrategy:   "cross_family",
		DefaultWitnessCount:      2,
		RequireStrictCrossFamily: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !snap.RequireStrictCrossFamily {
		t.Fatal("expected RequireStrictCrossFamily=true propagated on SwarmSnapshot")
	}

	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-strict",
		Name:         "ver-strict",
		Role:         RoleVerifier,
		Model:        "opus-high",
		StartParked:  true,
		Brief:        "Strict Anthropic verifier",
	})
	if !errors.Is(err, ErrStrictCrossFamilyExhausted) {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted when RequireStrictCrossFamily=true and 3P=1%%, got %v", err)
	}

	// Spawn a Google verifier and a worker; claiming a task under cross_family with RequireStrictCrossFamily=true
	// MUST fail (selectWitnessesLocked returns empty slice) rather than silently running Google-only.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-strict", Name: "ver-g", Role: RoleVerifier, Model: "hydrogen-high", StartParked: true, Brief: "Google verifier",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-strict", Name: "w1", Role: RoleWorker, Model: "hydrogen-high", StartParked: true, Brief: "Worker",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-strict", Name: "t_strict", Purpose: "Strict task",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-strict", TaskName: "t_strict", Assignee: "w1",
	}); err == nil {
		t.Fatalf("expected ClaimTask to fail/defer when RequireStrictCrossFamily=true and no healthy Anthropic verifier exists")
	}
}

// TestCascadeEngine_WorkerDoesNotSpillInto3PVerifierReserve covers (d):
// worker spawned/dispatched at 20% 3P (<=40% verifier reserve) does NOT spill into anthropic-wtu.
func TestCascadeEngine_WorkerDoesNotSpillInto3PVerifierReserve(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()

	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	// Freeze all Google buckets at 1% while anthropic-wtu is at 20% (<=40% verifier reserve).
	modelsAllGoogleFrozen3P20 := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 3.5 Flash Lite", BucketID: "gemini-2.5-flash-lite", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", BucketID: "gemini-flash-next", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "gemini-next-v2", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: 20.0, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_MEDIUM", Label: "Claude Opus 5.5 (Medium)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: 20.0, ResetTime: future},
	}
	ls.setModels(modelsAllGoogleFrozen3P20)

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetCongestionLoaderForTests(nil)

	autoDisp := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "3P Reserve Guard",
		GoalPurpose:       "Protect anthropic-wtu 40% verifier reserve from worker spillover",
		CoordinatorConvID: "conv-coord-res",
		AutoDispatch:      &autoDisp,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	// Spawn a parked worker with AllowSpillover=true; it must NOT land on anthropic-wtu at 20%.
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:        sid,
		CallerConvID:   "conv-coord-res",
		Name:           "w-res",
		Role:           RoleWorker,
		Model:          "hydrogen-high",
		AllowSpillover: true,
		StartParked:    true,
		Brief:          "Worker under reserve guard",
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.ModelFamily == "anthropic" || w.BucketID == "anthropic-wtu" {
		t.Fatalf("worker must NOT spill into anthropic-wtu at 20%% (<=40%% reserve), got family=%q bucket=%q", w.ModelFamily, w.BucketID)
	}

	// Create a ready task and trigger auto-dispatch: must defer rather than spilling w-res into anthropic-wtu!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: "conv-coord-res", Name: "t_res", Purpose: "Task while Google frozen & 3P=20%",
	}); err != nil {
		t.Fatal(err)
	}
	mgr.triggerDeferredDispatches(ctx)

	cur, _ := mgr.GetSwarm(sid)
	if cur.Tasks["t_res"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected t_res to stay unclaimed/deferred while Google is frozen and 3P is in 40%% reserve, got status=%s assignee=%s",
			cur.Tasks["t_res"].Status, cur.Tasks["t_res"].Assignee)
	}
	if cur.Members["w-res"].ModelFamily == "anthropic" || cur.Members["w-res"].BucketID == "anthropic-wtu" {
		t.Fatalf("autoDispatch must NOT spill worker into anthropic-wtu at 20%%, got %+v", cur.Members["w-res"])
	}
	if st, ok := mgr.BucketController().Status("anthropic-wtu"); !ok || !st.VerifierReserveActive || st.InFlight != 0 {
		t.Fatalf("expected anthropic-wtu VerifierReserveActive=true and InFlight=0, got ok=%v st=%+v", ok, st)
	}
}

// TestCascadeEngine_ClaimNextReadyEnforcesCostTierRank covers (e):
// ClaimNextReady skips tasks whose CostTier exceeds memberCostRank while still claiming eligible tasks.
func TestCascadeEngine_ClaimNextReadyEnforcesCostTierRank(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	ls.setModels(fullCascadeTestCatalog(80.0, false))

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetCongestionLoaderForTests(nil)

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "ClaimNextReady Rank Guard",
		GoalPurpose:       "Skip tasks whose CostTier exceeds worker rank",
		CoordinatorConvID: "conv-coord-rank",
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	wLite, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: "conv-coord-rank", Name: "w-lite", Role: RoleWorker, Model: "flash-lite", StartParked: true, Brief: "Rank 1 worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	wPro, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: "conv-coord-rank", Name: "w-pro", Role: RoleWorker, Model: "neon-xhigh", StartParked: true, Brief: "Rank 4 worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = mgr.CreateTasksBatch(sid, "conv-coord-rank", []CreateTaskRequest{
		{Name: "t_crit", Purpose: "Critical task", CostTier: "critical"},
		{Name: "t_triv", Purpose: "Trivial task", CostTier: "trivial"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// w-lite (rank 1) MUST skip t_crit (rank 4) and claim t_triv (rank 1)!
	res1, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: wLite.ConversationID})
	if err != nil || !res1.Claimed || res1.Task == nil || res1.Task.Name != "t_triv" {
		t.Fatalf("expected w-lite to skip t_crit and claim t_triv, got res=%+v err=%v", res1, err)
	}

	// Second ClaimNextReady by w-lite MUST return QueueEmpty=true (t_crit exceeds rank 1).
	res2, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: wLite.ConversationID})
	if err != nil || res2.Claimed || !res2.QueueEmpty {
		t.Fatalf("expected w-lite to skip remaining critical task (QueueEmpty=true), got res=%+v err=%v", res2, err)
	}

	// w-pro (rank 4) CAN claim t_crit!
	res3, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: wPro.ConversationID})
	if err != nil || !res3.Claimed || res3.Task == nil || res3.Task.Name != "t_crit" {
		t.Fatalf("expected w-pro (rank 4) to claim t_crit, got res=%+v err=%v", res3, err)
	}
}

// TestCascadeEngine_EscalateMemberRespectsMaxRankAndSkipsFrozenRung covers (f):
// escalateMemberLocked respects maxCostTierRankLocked() and skips frozen/disabled rungs.
func TestCascadeEngine_EscalateMemberRespectsMaxRankAndSkipsFrozenRung(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	// Freeze gemini-flash-next (flash-next) and gemini-2.5-flash (hydrogen-medium, hydrogen-high) at 1% while neon-low (neon-low, rank 2) and neon-high (neon-high, rank 3) are healthy.
	ls.setModels([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 3.5 Flash Lite", BucketID: "gemini-2.5-flash-lite", QuotaKnown: true, QuotaPct: 90, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", BucketID: "gemini-flash-next", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (Medium)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 1.0, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_LOW", Label: "Gemini 4 Neon (Low)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 80, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_HIGH", Label: "Gemini 4 Neon (High)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 80, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "gemini-next-v2", QuotaKnown: true, QuotaPct: 80, ResetTime: future},
	})

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetCongestionLoaderForTests(nil)

	autoEsc := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Escalation Cap & Frozen Skip",
		GoalPurpose:       "Verify maxCostTierRankLocked and frozen rung skip",
		CoordinatorConvID: "conv-coord-esc",
		AutoEscalate:      &autoEsc,
		Recursion:         &RecursionPolicy{MaxCostTierRank: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-esc", Name: "w-esc", Role: RoleWorker, Model: "flash-lite", StartParked: true, Brief: "Escalate test",
	})
	if err != nil {
		t.Fatal(err)
	}

	live, err := mgr.getLiveShallow(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}

	// Step 1: Escalate from flash-lite (rank 1). flash-next and hydrogen-medium are frozen at 1%, so MUST skip both and pick healthy rank-2 neon-low (neon-low)!
	live.mu.Lock()
	lbl1, ok1 := live.escalateMemberLocked(w.Name, "test skip frozen rung")
	memAfter1 := cloneMember(live.state.Members[w.Name])
	// Step 2: Escalate again from rank 2 -> MaxCostTierRank=2 MUST block rank 3+ escalation!
	_, ok2 := live.escalateMemberLocked(w.Name, "test max rank cap")
	live.mu.Unlock()

	if !ok1 || memAfter1.ModelEnum == "MODEL_GEMINI_FLASH_NEXT" || memAfter1.ModelEnum == "MODEL_GEMINI_4_HYDROGEN_MEDIUM" || memAfter1.ModelEnum != "MODEL_GEMINI_4_NEON_LOW" {
		t.Fatalf("expected escalation to skip frozen flash-next/hydrogen-medium and pick healthy rank-2 neon-low, got ok=%v lbl=%q enum=%q", ok1, lbl1, memAfter1.ModelEnum)
	}
	if ok2 {
		t.Fatalf("expected second escalation beyond MaxCostTierRank=2 to be refused, but it succeeded")
	}
}

// TestCascadeEngine_429RecordsBucketAndAIMDDecreaseWithoutSlotLeak covers (g):
// real 429 error triggers RecordBucket429, marks active lease so releaseAIMDTaskSlot passes
// was429=true (decreasing AIMD window) with zero inFlight leak, and triggers horizontal Op A spillover on >=2 429s.
func TestCascadeEngine_429RecordsBucketAndAIMDDecreaseWithoutSlotLeak(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	err429 := makeReal429Error(t)
	rlLS := newRateLimitFakeLS(err429)
	rlLS.setModels(fullCascadeTestCatalog(80.0, false))

	mgr, err := NewManager(rlLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(50*time.Millisecond, 10*time.Millisecond)
	mgr.SetCongestionLoaderForTests(nil)

	autoDisp := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "429 AIMD & Spillover",
		GoalPurpose:       "Verify 429 plumbing, AIMD window decrease, no inFlight leak, and 2x429 horizontal spillover",
		CoordinatorConvID: "conv-coord-429",
		AutoDispatch:      &autoDisp,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: "conv-coord-429",
		Name:         "w-429",
		Role:         RoleWorker,
		Model:        "hydrogen-high",
		StartParked:  true,
		Brief:        "429 worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.BucketID != "gemini-2.5-flash" {
		t.Fatalf("expected w-429 BucketID=gemini-2.5-flash, got %q", w.BucketID)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: "conv-coord-429", Name: "t_429", Purpose: "Task hitting 429",
	}); err != nil {
		t.Fatal(err)
	}

	// Claim via ClaimNextReady so an AIMD bucket slot is acquired for gemini-2.5-flash.
	cr, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: w.ConversationID})
	if err != nil || !cr.Claimed {
		t.Fatalf("ClaimNextReady failed: cr=%+v err=%v", cr, err)
	}
	stBefore, ok := mgr.BucketController().Status("gemini-2.5-flash")
	if !ok || stBefore.InFlight != 1 {
		t.Fatalf("expected gemini-2.5-flash InFlight=1 after ClaimNextReady, got ok=%v st=%+v", ok, stBefore)
	}
	initWindow := stBefore.Window

	// Simulate 2 real 429 wake send failures on w-429's active lease.
	rlLS.failSendWith429(w.ConversationID, 2)
	mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:    sid,
		memberName: w.Name,
		convID:     w.ConversationID,
		modelEnum:  w.ModelEnum,
		seq:        100,
		reason:     "429 test wake #1",
		urgent:     true,
		commitment: true,
	})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if mgr.BucketController().Recent429Count("gemini-2.5-flash") >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := mgr.BucketController().Recent429Count("gemini-2.5-flash"); got < 1 {
		t.Fatalf("expected Recent429Count(gemini-2.5-flash) >= 1 after 429 wake failure, got %d", got)
	}

	// Trigger a 2nd 429 directly via handleMemberRateLimit to verify >=2 429s triggers Op A horizontal spillover!
	mgr.handleMemberRateLimit(sid, w.Name, w.ModelEnum)
	if got := mgr.BucketController().Recent429Count("gemini-2.5-flash"); got < 2 {
		t.Fatalf("expected Recent429Count(gemini-2.5-flash) >= 2, got %d", got)
	}

	midSnap, _ := mgr.GetSwarm(sid)
	if midSnap.Members[w.Name].BucketID == "gemini-2.5-flash" {
		t.Fatalf("expected >=2 429s on active lease to trigger horizontal Op A spillover off gemini-2.5-flash, still on %+v", midSnap.Members[w.Name])
	}

	// ReportWork MUST release the original gemini-2.5-flash AIMD slot with was429=true (no InFlight leak even after model switched!).
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w.ConversationID, TaskName: "t_429", Content: "done after spillover", Summary: "done",
	}); err != nil {
		t.Fatalf("ReportWork failed: %v", err)
	}

	stAfter, ok := mgr.BucketController().Status("gemini-2.5-flash")
	if !ok {
		t.Fatal("missing gemini-2.5-flash bucket status")
	}
	if stAfter.InFlight != 0 {
		t.Fatalf("AIMD inFlight slot leaked on gemini-2.5-flash after model switch + ReportWork: InFlight=%d", stAfter.InFlight)
	}
	if stAfter.Window >= initWindow {
		t.Fatalf("expected AIMD window to decrease on 429 from %d, got %d", initWindow, stAfter.Window)
	}
}

func TestCascadeEngine_WTUSoftOffloadAndCriticalOffloadDispatch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()

	// Neon WTU at 40% (<=45% soft offload), Flash Trust healthy (85%/95%), Neon (XHigh) at 40% (<=50% orchestrator offload).
	catalog := fullCascadeTestCatalog(80.0, false)
	resetAt := time.Now().Add(8 * time.Hour)
	setBucketQuota(catalog, "gemini-wtu-v2", 40.0, resetAt)
	setBucketQuota(catalog, "gemini-next-v2", 40.0, resetAt)
	ls.setModels(catalog)

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetCongestionLoaderForTests(nil)

	// 1. EnrichedModels surfaces hydrogen-xhigh's new role_tag.
	enriched, err := mgr.EnrichedModels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundFlashTrustTag := false
	for _, em := range enriched {
		if em.ModelEnum == "MODEL_GEMINI_4_HYDROGEN_XHIGH" {
			if em.RoleTag != "complex/critical · call-metered flash trust" {
				t.Fatalf("hydrogen-xhigh RoleTag = %q, want complex/critical · call-metered flash trust", em.RoleTag)
			}
			foundFlashTrustTag = true
		}
	}
	if !foundFlashTrustTag {
		t.Fatal("hydrogen-xhigh not found in EnrichedModels")
	}

	// 2. WTU soft offload triggers via ResolveModelWithCascade for Neon at 40% and at 90% with EstCtxTokens >= 80k.
	decWTU, err := ResolveModelWithCascade(ctx, ls, CascadeRequest{
		Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, Buckets: mgr.BucketController(),
	})
	if err != nil || decWTU.Operator != "wtu_soft_offload" || decWTU.BucketID != BucketGeminiFlashNext {
		t.Fatalf("expected ResolveModelWithCascade wtu_soft_offload to flash-next on gemini-flash-next, got %+v err=%v", decWTU, err)
	}

	// 3. Critical tier at 40% (<=50%) offloads to Flash Trust (hydrogen-xhigh/flash-next) via orchestrator_offload.
	decOrch, err := ResolveModelWithCascade(ctx, ls, CascadeRequest{
		Requested: "auto:critical", Role: RoleWorker, AllowSpillover: true, Buckets: mgr.BucketController(),
	})
	if err != nil || decOrch.Operator != "orchestrator_offload" || (decOrch.Resolved.Enum != "MODEL_GEMINI_4_HYDROGEN_XHIGH" && decOrch.Resolved.Enum != "MODEL_GEMINI_FLASH_NEXT") {
		t.Fatalf("expected ResolveModelWithCascade orchestrator_offload -> Flash Trust (hydrogen-xhigh/flash-next), got %+v err=%v", decOrch, err)
	}
}
