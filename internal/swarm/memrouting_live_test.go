package swarm

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/memrouting"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

func TestMemroutingLiveSnapshotSealRestartAndBrief(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond), withIdleWait(true))

	f := initWSSwarm(h, "conv-mem-1", "Feature Implementation", "Build API with verified history", wsURI)
	ownFileTask(f, "w1", "v1", "t_mem", "pkg/mem.go")
	f.waitForKickoff("w1")
	f.complete("t_mem", "w1", "v1", "implemented")
	f.finish("completed", false)

	brief, err := h.mgr.WorkspaceBrief(h.ctx, WorkspaceBriefRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-obs"})
	noErr(t, err, "WorkspaceBrief")
	if brief.Memoria == nil || brief.Memoria.VersionPin == "" || brief.Memoria.DomainCells == 0 {
		t.Fatalf("expected pinned Memoria summary in WorkspaceBrief after completed swarm, got %+v", brief.Memoria)
	}
	pin1 := brief.Memoria.VersionPin

	// Restart Manager over the same dataDir: pinned snapshot must reload and verify cleanly.
	mgr2 := h.reopen(withTiming(40*time.Millisecond, 10*time.Millisecond), withIdleWait(true))
	brief2, err := mgr2.WorkspaceBrief(h.ctx, WorkspaceBriefRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-obs"})
	noErr(t, err, "WorkspaceBrief after reopen")
	if brief2.Memoria == nil || brief2.Memoria.VersionPin != pin1 || brief2.Memoria.DomainCells == 0 {
		t.Fatalf("expected persisted Memoria pin %s after reopen, got %+v", pin1, brief2.Memoria)
	}

	// Verify tamper detection fails closed to abstention on OpenPinnedAdvisor.
	tamperFS := fstest.MapFS{
		memroutingDefaultRoom + "/" + pin1 + ".json": {Data: []byte(`{"schema":"tampered"}`)},
		memroutingDefaultRoom + "/current":           {Data: []byte(pin1)},
	}
	tampered, err := memrouting.OpenPinnedAdvisor(tamperFS, memroutingDefaultRoom, pin1, resolveMemroutingCatalog(), memrouting.DefaultProbeConfig())
	if err == nil || tampered.IsPinned() {
		t.Fatalf("expected tampered snapshot rejection, err=%v pinned=%v", err, tampered.IsPinned())
	}
	ch, _, _ := tampered.SuggestDomain("tier:standard:rw", []string{"m1", "m2"}, "", modeltaper.State{
		Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "warm", RemainingBin: "long",
	})
	if !ch.Abstained {
		t.Fatalf("expected tampered advisor to abstain safely, got %+v", ch)
	}
}

func TestMemroutingDispatchTieBreakTaperHintAndComlinkPartner(t *testing.T) {
	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond))
	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}

	// Train distinct outcomes in tier:standard:rw: winner vs loser, plus partner reputation.
	for i := 0; i < 12; i++ {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "peer_good", true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "peer_bad", false)
	}
	store.sealIfDirty()

	// Create a live swarm whose pinned snapshot sees the trained Memoria ledger.
	f := h.initSwarm("conv-route-1", "Feature Work", "Real feature routing")
	wGood := f.spawn("wgood", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	wBad := f.spawn("wbad", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
	tRec := &TaskRecord{Name: "t1", CostTier: CostTierStandard, ReadOnly: false}

	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	ls.mu.RLock()
	scores := h.mgr.memroutingDispatchScoresLocked(ls, tRec, []*dispatchWorker{
		{mem: ls.aggregate.Member(wBad.Name)},
		{mem: ls.aggregate.Member(wGood.Name)},
	})
	ls.mu.RUnlock()

	if scores["MODEL_GEMINI_PRO"] <= scores["MODEL_CLAUDE_OPUS_HIGH"] {
		t.Fatalf("expected Memoria dispatch bonus for MODEL_GEMINI_PRO > MODEL_CLAUDE_OPUS_HIGH, got %+v", scores)
	}

	// Verify shift detection advisory without violating StrictModelPin.
	for i := 0; i < 16; i++ {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "", false)
	}
	strictHint := h.mgr.memroutingTaperHint(f.id, CostTierStandard, false, "MODEL_GEMINI_PRO", "MODEL_FLASH_NEXT", "", true)
	if !strictHint.OverriddenByGuard || !strictHint.RecommendHold {
		t.Fatalf("expected strict_model_pin guard to hold taper hint, got %+v", strictHint)
	}

	// Verify Comlink partner recall selection among eligible RankedPeers honors StickyPeer.
	sel := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: "peer_bad", RankedPeers: []string{"peer_bad", "peer_good"}},
	)
	if sel.Peer != "peer_good" || !strings.Contains(sel.Reason, "memrouting") {
		t.Fatalf("expected memrouting to promote corroborated peer_good, got %+v", sel)
	}
	sticky := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: f.id, StickyPeer: "peer_bad"},
		RemoteHostProfileSelection{Peer: "peer_bad", RankedPeers: []string{"peer_bad", "peer_good"}, RetainedSticky: true},
	)
	if sticky.Peer != "peer_bad" {
		t.Fatalf("expected StickyPeer to override Memoria preference, got %+v", sticky)
	}
	_ = filepath.Clean(os.TempDir())
}

func TestMemrouting128CharPeerIDsAndColdStartAbstain(t *testing.T) {
	// 128-char Comlink peer IDs sharing a 125-char prefix (>96 bytes) must remain distinct.
	peerWorker := "peer" + strings.Repeat("0", 121) + "112"
	peerVF := "peer" + strings.Repeat("0", 121) + "111" // lexicographically smaller than peerWorker
	if len(peerWorker) != 128 || len(peerVF) != 128 {
		t.Fatalf("expected 128-char peer IDs, got %d and %d", len(peerWorker), len(peerVF))
	}
	if gotW, gotV := sanitizeMemroutingToken(peerWorker), sanitizeMemroutingToken(peerVF); gotW != peerWorker || gotV != peerVF || gotW == gotV {
		t.Fatalf("sanitizeMemroutingToken truncated/collided 128-char IDs: gotW=%q gotV=%q", gotW, gotV)
	}

	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond))
	store := h.mgr.ensureMemroutingStore()
	if store == nil {
		t.Skip("benchmark env disabled memrouting")
	}

	// (b) Cold-start zero-credit Explore must abstain so RankedPeers[0] (even when lexicographically > RankedPeers[1]) is preserved.
	fCold := h.initSwarm("conv-route-cold", "Feature Work", "Real feature routing cold start")
	if got, ok := h.mgr.memroutingSelectPartner(fCold.id, "pro", false, []string{peerWorker, peerVF}); ok || got != "" {
		t.Fatalf("expected cold-start memroutingSelectPartner to abstain, got (%q, %t)", got, ok)
	}
	coldSel := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: fCold.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: peerWorker, Reason: "score_host", RankedPeers: []string{peerWorker, peerVF}},
	)
	if coldSel.Peer != peerWorker || coldSel.Reason != "score_host" {
		t.Fatalf("expected cold-start RankedPeers[0] preserved (%q), got %+v", peerWorker, coldSel)
	}

	// (a) With learned/corroborated credit (>0), 128-char Comlink peer recall distinguishes prefix-sharing peers.
	for i := 0; i < 6; i++ {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", peerWorker, true)
		store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", peerVF, false)
	}
	store.sealIfDirty()

	fWarm := h.initSwarm("conv-route-warm", "Feature Work", "Real feature routing learned 128-char peers")
	learnedSel := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: fWarm.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: peerVF, Reason: "score_host", RankedPeers: []string{peerVF, peerWorker}},
	)
	if learnedSel.Peer != peerWorker || !strings.Contains(learnedSel.Reason, "memrouting") {
		t.Fatalf("expected learned 128-char peerWorker (%q) selected cleanly, got %+v", peerWorker, learnedSel)
	}

	// Nearest exception: duplicate sanitized tokens >128 bytes must not overwrite an earlier higher-ranked raw peer ID.
	overFirst := strings.Repeat("p", 128) + "-first"
	overSecond := strings.Repeat("p", 128) + "-second"
	for i := 0; i < 6; i++ {
		store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", overFirst, true)
	}
	store.sealIfDirty()

	fDup := h.initSwarm("conv-route-dup", "Feature Work", "Real feature routing duplicate sanitized tokens")
	dupSel := h.mgr.applyMemroutingHostPartnerSelection(
		RemoteHostProfileRequest{SwarmID: fDup.id, ModelBucket: "pro"},
		RemoteHostProfileSelection{Peer: peerVF, Reason: "score_host", RankedPeers: []string{peerVF, overFirst, overSecond}},
	)
	if dupSel.Peer != overFirst {
		t.Fatalf("expected earlier higher-ranked overFirst (%q) preserved over colliding overSecond (%q), got %+v", overFirst, overSecond, dupSel)
	}
	if got, ok := h.mgr.memroutingSelectPartner(fDup.id, "pro", false, []string{overFirst, overSecond}); ok || got != "" {
		t.Fatalf("expected colliding 1-unique-peer slice to abstain, got (%q, %t)", got, ok)
	}
}
