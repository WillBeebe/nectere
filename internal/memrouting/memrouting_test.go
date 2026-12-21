package memrouting

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/memrouting/internal/rules"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestPinnedPolicySource(t *testing.T) {
	raw, err := os.ReadFile("policy.fari")
	if err != nil {
		t.Fatalf("read policy.fari: %v", err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(raw)); got != rules.SourceSHA256 {
		t.Fatalf("policy.fari sha256 %s != generated %s; regenerate internal/rules", got, rules.SourceSHA256)
	}
}

func TestSnapshotSealOpenAndTamperFallback(t *testing.T) {
	dir := t.TempDir()
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	adv, err := NewAdvisor(cat, DefaultProbeConfig())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		if err := adv.Domains.Observe("go", int64(i), map[string]bool{"m1": true, "m2": i%2 == 0}); err != nil {
			t.Fatal(err)
		}
	}
	if err := adv.Partners.ObservePartner("go", "peer-alpha", true); err != nil {
		t.Fatal(err)
	}

	ver1, err := adv.SealSnapshot(dir, "routing-v1", "", 1)
	if err != nil {
		t.Fatalf("SealSnapshot initial: %v", err)
	}
	if cur, err := CurrentVersion(dir, "routing-v1"); err != nil || cur != ver1 {
		t.Fatalf("CurrentVersion got (%q, %v), want %q", cur, err, ver1)
	}

	// Stale expectedPrev CAS must fail without touching current.
	if _, err := adv.SealSnapshot(dir, "routing-v1", "", 2); err == nil {
		t.Fatal("expected stale base failure")
	}

	loaded, err := OpenPinnedAdvisor(os.DirFS(dir), "routing-v1", ver1, cat, DefaultProbeConfig())
	if err != nil || !loaded.IsPinned() || loaded.VersionPin() != ver1 {
		t.Fatalf("OpenPinnedAdvisor valid failed: %v (pinned=%v)", err, loaded.IsPinned())
	}
	ch, _, err := loaded.SuggestDomain("go", []string{"m1", "m2"}, "", modeltaper.State{
		Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short",
	})
	if err != nil || ch.Abstained || ch.Source != "m1" {
		t.Fatalf("unexpected SuggestDomain on pinned advisor: %+v, %v", ch, err)
	}

	// Tampered snapshot file under ver1 digest must fail and force abstention.
	tamperFS := fstest.MapFS{
		"routing-v1/" + ver1 + ".json": {Data: []byte(`{"schema":"` + SnapshotSchema + `","room":"routing-v1","previous":null,"epoch":99,"records":[],"partners":[],"registry":"0000000000000000000000000000000000000000000000000000000000000000"}`)},
		"routing-v1/current":           {Data: []byte(ver1)},
	}
	tamperedAdv, err := OpenPinnedAdvisor(tamperFS, "routing-v1", ver1, cat, DefaultProbeConfig())
	if err == nil || tamperedAdv.IsPinned() {
		t.Fatalf("expected tamper rejection, got err=%v pinned=%v", err, tamperedAdv.IsPinned())
	}
	ch, _, _ = tamperedAdv.SuggestDomain("go", []string{"m1", "m2"}, "m1", modeltaper.State{
		Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short",
	})
	if !ch.Abstained {
		t.Fatalf("expected abstention on tampered advisor, got %+v", ch)
	}

	// Unpinned (missing pin) must fail even when mutable current exists.
	if _, err := OpenSnapshot(os.DirFS(dir), "routing-v1", ""); err == nil {
		t.Fatal("expected error for empty versionPin")
	}

	// Noncanonical JSON (duplicate/extra whitespace) hashed as its own digest must still be rejected.
	nonCanon := []byte(`{ "schema": "` + SnapshotSchema + `" }`)
	nonCanonPin := fmt.Sprintf("%x", sha256.Sum256(nonCanon))
	ncFS := fstest.MapFS{
		"routing-v1/" + nonCanonPin + ".json": {Data: nonCanon},
	}
	if _, err := OpenSnapshot(ncFS, "routing-v1", nonCanonPin); err == nil {
		t.Fatal("expected noncanonical JSON rejection")
	}

	// Reject transcript/prompt-like token in ObserveSingle.
	if err := adv.Domains.ObserveSingle("go domain prompt", "m1", true); err == nil {
		t.Fatal("expected whitespace prompt token rejection")
	}

	// Verify OpenTellSnapshot opens valid tell-abc-v1 snapshot and rejects tampered bytes.
	batches := []memoria.Batch{{ID: "w1"}}
	for i := range batches[0].Events {
		batches[0].Events[i] = memoria.Event{A: 0, B: 0, Outcome: 0}
	}
	tellDir := t.TempDir()
	tellPin, err := memoria.Publish(tellDir, "tell-room", "", batches)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := OpenTellSnapshot(os.DirFS(tellDir), "tell-room", tellPin)
	if err != nil {
		t.Fatalf("OpenTellSnapshot failed: %v", err)
	}
	f, err := tr.Query(0, 0)
	if err != nil || f.Prediction == nil || *f.Prediction != "A" {
		t.Fatalf("unexpected tell forecast: %+v, %v", f, err)
	}
	if _, err := OpenTellSnapshot(fstest.MapFS{"tell-room/" + tellPin + ".json": {Data: []byte("{}")}}, "tell-room", tellPin); err == nil {
		t.Fatal("expected tampered tell-abc-v1 rejection")
	}

	// Noncanonical tail16 bits outside recent_len must fail validation even under matching SHA-256.
	badRec := Snapshot{
		Schema:  SnapshotSchema,
		Room:    "routing-v1",
		Records: []DomainModelRecord{{Domain: "go", Model: "m1", Hits: 2, Total: 2, Tail16: 0b100, RecentLen: 2}},
	}
	badRec.Partners = []PartnerRecord{}
	badRec.Registry = computeRegistryDigest(badRec.Records, badRec.Partners)
	badRaw, _ := json.Marshal(badRec)
	badPin := sha256Hex(badRaw)
	if _, err := OpenSnapshot(fstest.MapFS{"routing-v1/" + badPin + ".json": {Data: badRaw}}, "routing-v1", badPin); err == nil {
		t.Fatal("expected noncanonical tail16 upper-bit rejection")
	}

	// Unknown JSON field must fail canonical round-trip check even under matching SHA-256.
	extraFieldRaw := []byte(`{"schema":"` + SnapshotSchema + `","room":"routing-v1","previous":null,"epoch":0,"records":[],"partners":[],"registry":"` + computeRegistryDigest(nil, nil) + `","extra":1}`)
	extraPin := sha256Hex(extraFieldRaw)
	if _, err := OpenSnapshot(fstest.MapFS{"routing-v1/" + extraPin + ".json": {Data: extraFieldRaw}}, "routing-v1", extraPin); err == nil {
		t.Fatal("expected unknown JSON field rejection")
	}
}

func TestFariRulesAndBoundaryValidation(t *testing.T) {
	if ok, err := rules.AdviseOk(false, false, false, true); err != nil || ok {
		t.Fatalf("AdviseOk unpinned: (%v, %v)", ok, err)
	}
	if ok, err := rules.GuardAllowsAdvisory(true, false, true, true); err != nil || ok {
		t.Fatalf("GuardAllowsAdvisory strictPin: (%v, %v)", ok, err)
	}
	if _, err := rules.SwitchDomain(true, 17, 1); err == nil {
		t.Fatal("expected Streak16 out-of-range error")
	}
	if _, err := rules.RestartProbe(33, 1); err == nil {
		t.Fatal("expected Debt out-of-range error")
	}
	if st, err := rules.NextStage(2, 12); err != nil || st != 1 {
		t.Fatalf("expected NextStage(2,12)=1, got (%d, %v)", st, err)
	}
}

func TestDomainRoutingAndShiftDetection(t *testing.T) {
	dt := NewDomainTracker()
	cands := []string{"m-alpha", "m-beta"}

	// Cold domain abstains cleanly.
	cold, err := dt.Choose("rust", cands, 16, "", 0)
	if err != nil || !cold.Abstained || cold.Source != "" {
		t.Fatalf("expected cold abstention, got %+v, %v", cold, err)
	}

	// Warm m-alpha as clear leader for 16 rounds.
	for i := 0; i < 16; i++ {
		if err := dt.Observe("rust", int64(i), map[string]bool{"m-alpha": true, "m-beta": i < 4}); err != nil {
			t.Fatal(err)
		}
	}
	// Introduce sudden shift: m-alpha drops to 2/16 while m-beta hits 14/16.
	for i := 0; i < 16; i++ {
		if err := dt.Observe("rust", int64(16+i), map[string]bool{"m-alpha": i < 2, "m-beta": i < 14}); err != nil {
			t.Fatal(err)
		}
	}

	shifted, drop := dt.DetectShift("rust", "m-alpha", 8)
	if !shifted || drop < DefaultShiftDropThreshold {
		t.Fatalf("expected shift detection on m-alpha, got shifted=%v drop=%.3f", shifted, drop)
	}

	// Guarded switch with margin=3 allows displacement (14 vs 2 => lead 12 >= 3).
	switched, err := dt.Choose("rust", cands, 16, "m-alpha", 3)
	if err != nil || switched.Source != "m-beta" || switched.Reason != "switched_on_margin" {
		t.Fatalf("expected switch to m-beta, got %+v, %v", switched, err)
	}

	// Narrow lead (10 vs 9 => lead 1 < margin 3) preserves incumbent.
	dt2 := NewDomainTracker()
	for i := 0; i < 16; i++ {
		if err := dt2.Observe("py", int64(i), map[string]bool{"m-a": i < 9, "m-b": i < 10}); err != nil {
			t.Fatal(err)
		}
	}
	kept, err := dt2.Choose("py", []string{"m-a", "m-b"}, 16, "m-a", 3)
	if err != nil || kept.Source != "m-a" || kept.Reason != "incumbent_retained" {
		t.Fatalf("expected incumbent retention below margin, got %+v, %v", kept, err)
	}

	// Cold domain pools lifetime counts when no incumbent is set, but refuses pooled incumbent.
	pooled, err := dt2.Choose("newdom", []string{"m-a", "m-b"}, 16, "", 0)
	if err != nil || !pooled.Pooled || pooled.Source != "m-b" {
		t.Fatalf("expected pooled fallback to m-b, got %+v, %v", pooled, err)
	}
	if _, err := dt2.Choose("newdom", []string{"m-a", "m-b"}, 16, "m-a", 2); err == nil {
		t.Fatal("expected error when pooled incumbent lacks local history")
	}
	if err := dt2.Observe("py", 15, map[string]bool{"m-a": true, "m-b": true}); err == nil {
		t.Fatal("expected stale row count rejection")
	}
}

func TestCuriosityBudgetCapAndRenewal(t *testing.T) {
	cfg := ProbeConfig{
		MaxDomains:         4,
		WarmupPerCandidate: 2,
		BudgetWindowTurns:  20,
		MaxProbesPerWindow: 3,
		BurstSize:          2,
		CooldownTurns:      4,
	}
	ps, err := NewProbeScheduler(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := ps.RegisterDomain("dom1", []string{"arm-a", "arm-b"}); err != nil {
		t.Fatal(err)
	}
	if err := ps.RegisterDomain("dom2", []string{"arm-x", "arm-y"}); err != nil {
		t.Fatal(err)
	}

	// Warmup = 4 turns (2 per candidate * 2 arms).
	for turn := 0; turn < 4; turn++ {
		q, err := ps.OpenProbeRound()
		if err != nil {
			t.Fatalf("warmup open %d: %v", turn, err)
		}
		if _, err := ps.OpenProbeRound(); err == nil {
			t.Fatal("expected double OpenProbeRound to fail")
		}
		// Altering Choices or incomplete hits must fail without advancing turn.
		badQ := q
		badQ.Turn++
		if err := ps.ResolveProbe(badQ, map[string]bool{"dom1": true, "dom2": true}); err == nil {
			t.Fatal("expected bad ticket rejection")
		}
		if err := ps.ResolveProbe(q, map[string]bool{"dom1": true}); err == nil {
			t.Fatal("expected incomplete outcome map rejection")
		}
		hits := map[string]bool{"dom1": q.Choices["dom1"] == "arm-a", "dom2": q.Choices["dom2"] == "arm-x"}
		if err := ps.ResolveProbe(q, hits); err != nil {
			t.Fatalf("warmup resolve %d: %v", turn, err)
		}
	}

	probesInWindow := 0
	sawBudgetExhausted := false
	// Run 14 rounds within the same 20-turn window, forcing repeated misses on dom1
	// so error debt accumulates >= 18 and triggers renewal bursts up to budget cap.
	for i := 0; i < 14; i++ {
		q, err := ps.OpenProbeRound()
		if err != nil {
			t.Fatalf("open round %d: %v", i, err)
		}
		if q.ProbeDomain != "" {
			probesInWindow++
		}
		if q.ProbeReason == "budget_exhausted" {
			sawBudgetExhausted = true
			if q.ProbeDomain != "" {
				t.Fatalf("expected no probe when budget_exhausted, got %+v", q)
			}
		}
		if err := ps.ResolveProbe(q, map[string]bool{"dom1": false, "dom2": true}); err != nil {
			t.Fatalf("resolve %d: %v", i, err)
		}
	}
	if probesInWindow > cfg.MaxProbesPerWindow {
		t.Fatalf("curiosity probes %d exceeded cap %d", probesInWindow, cfg.MaxProbesPerWindow)
	}
	if !sawBudgetExhausted {
		t.Fatal("expected budget_exhausted state once 3 probes consumed")
	}
	if ps.BudgetRemaining() != 0 {
		t.Fatalf("expected 0 budget remaining at turn 18, got %d", ps.BudgetRemaining())
	}

	// Advancing to turn 20 resets the 20-turn budget window.
	for ps.turn < 20 {
		q, err := ps.OpenProbeRound()
		if err != nil {
			t.Fatal(err)
		}
		if err := ps.ResolveProbe(q, map[string]bool{"dom1": false, "dom2": true}); err != nil {
			t.Fatal(err)
		}
	}
	if ps.BudgetRemaining() != cfg.MaxProbesPerWindow {
		t.Fatalf("expected budget reset to %d at new window, got %d", cfg.MaxProbesPerWindow, ps.BudgetRemaining())
	}
}

func TestModelTaperBridgeAndNonAuthorityInvariants(t *testing.T) {
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	adv, err := NewAdvisor(cat, DefaultProbeConfig())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		if err := adv.Domains.Observe("code", int64(i), map[string]bool{
			"pro-max":    false,
			"flash":      true,
			"opus-high":  true,
			"gpu-worker": true,
		}); err != nil {
			t.Fatal(err)
		}
	}

	cands := []CandidateSpec{
		{Model: "pro-max", Family: "google", NodeLabels: map[string]string{"zone": "us", "gpu": "false"}, Healthy: true},
		{Model: "flash", Family: "google", NodeLabels: map[string]string{"zone": "us", "gpu": "false"}, Healthy: true},
		{Model: "opus-high", Family: "anthropic", NodeLabels: map[string]string{"zone": "us", "gpu": "true"}, Healthy: true},
		{Model: "gpu-worker", Family: "openai", NodeLabels: map[string]string{"zone": "us", "gpu": "true"}, Healthy: true},
	}
	st := modeltaper.State{
		Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short",
	}

	// 1. strict_model_pin must NEVER be overridden even when pro-max has 0/16 hits.
	strictPol := CallerPolicy{
		PinnedModel:    "pro-max",
		StrictModelPin: true,
		HasActiveLease: true,
		LeaseID:        "lease-1",
	}
	strictRank := adv.RankRoutes("code", cands, "pro-max", st, strictPol)
	if strictRank.PreferredModel != "pro-max" || !strictRank.OverriddenByGuard || strictRank.GuardReason != "strict_model_pin" {
		t.Fatalf("strict_model_pin violated: %+v", strictRank)
	}
	hintStrict := adv.BuildTaperHint("code", "pro-max", "flash", st, strictPol)
	if !hintStrict.OverriddenByGuard || !hintStrict.RecommendHold || hintStrict.SuggestedModel != "pro-max" {
		t.Fatalf("BuildTaperHint violated strict_model_pin: %+v", hintStrict)
	}

	// 2. Cross-family witness separation + node_selector must filter out disallowed candidates.
	guardPol := CallerPolicy{
		ExcludedFamilies: []string{"google", "openai"},
		NodeSelector:     map[string]string{"zone": "us", "gpu": "true"},
	}
	guardedRank := adv.RankRoutes("code", cands, "", st, guardPol)
	if guardedRank.PreferredModel != "opus-high" || !guardedRank.OverriddenByGuard {
		t.Fatalf("expected only opus-high after cross-family + node_selector guards, got %+v", guardedRank)
	}
	hintWitness := adv.BuildTaperHint("code", "opus-high", "flash", st, CallerPolicy{
		WitnessFamily:    "google",
		ExcludedFamilies: []string{"google"},
	})
	if !hintWitness.OverriddenByGuard || hintWitness.GuardReason != "cross_family_witness_separation" || hintWitness.RecommendStep {
		t.Fatalf("expected witness separation guard on taper hint, got %+v", hintWitness)
	}

	// 3. Normal advisory taper hint when no authoritative guard forbids it.
	normalHint := adv.BuildTaperHint("code", "pro-max", "flash", st, CallerPolicy{})
	if normalHint.OverriddenByGuard || normalHint.Abstained || normalHint.TaperAdvice.Action == "" {
		t.Fatalf("expected valid advisory taper hint, got %+v", normalHint)
	}
	// Upward escalation is never blocked by BuildTaperHint.
	upState := modeltaper.State{
		Direction: "up", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short",
	}
	upHint := adv.BuildTaperHint("code", "flash", "pro-max", upState, CallerPolicy{})
	if upHint.RecommendHold || !upHint.RecommendStep {
		t.Fatalf("upward taper hint unexpectedly held: %+v", upHint)
	}
}

func TestMultiHostComlinkPartnerRecallAndFariFrames(t *testing.T) {
	pt := NewPartnerTracker()
	peerA := PartnerPeer{
		PeerID:        "peer-a",
		HostKind:      "linux",
		Online:        true,
		HelloVerified: true,
		FreeSlots:     4,
		NodeLabels:    map[string]string{"region": "west", "role": "worker"},
	}

	// Unarchived partner cannot reopen a recall trial.
	if dec, err := pt.ReopenRecallTrial("go", "peer-a", peerA, nil); err != nil || !dec.Abstained || dec.Reopened {
		t.Fatalf("expected unarchived abstention, got %+v, %v", dec, err)
	}

	// 8 consecutive corroborations archive peer-a and build evidence >= OpenThreshold.
	for i := 0; i < DefaultArchiveThreshold; i++ {
		if err := pt.ObservePartner("go", "peer-a", true); err != nil {
			t.Fatal(err)
		}
	}
	dec, err := pt.ReopenRecallTrial("go", "peer-a", peerA, map[string]string{"region": "west"})
	if err != nil || !dec.Archived || !dec.Reopened || dec.Action != "recall" {
		t.Fatalf("expected archived partner reopen, got %+v, %v", dec, err)
	}

	// node_selector mismatch blocks recall trial regardless of archived evidence.
	blocked, err := pt.ReopenRecallTrial("go", "peer-a", peerA, map[string]string{"region": "east"})
	if err != nil || !blocked.OverriddenByGuard || blocked.GuardReason != "node_selector" || blocked.Reopened {
		t.Fatalf("expected node_selector guard block, got %+v, %v", blocked, err)
	}

	// Offline / quarantined peer cannot be selected by SelectPartner.
	offlinePeer := peerA
	offlinePeer.Online = false
	selBlocked := pt.SelectPartner("go", []PartnerPeer{offlinePeer}, "", nil)
	if !selBlocked.Abstained || !selBlocked.OverriddenByGuard {
		t.Fatalf("expected offline peer rejection, got %+v", selBlocked)
	}

	// Continuous contradiction veto: 7 misses drop evidence below CloseThreshold and veto.
	for i := 0; i < 7; i++ {
		if err := pt.ObservePartner("go", "peer-a", false); err != nil {
			t.Fatal(err)
		}
	}
	vetoedDec, err := pt.ReopenRecallTrial("go", "peer-a", peerA, nil)
	if err != nil || !vetoedDec.Vetoed || vetoedDec.Reopened || !vetoedDec.Abstained {
		t.Fatalf("expected veto after repeated misses, got %+v, %v", vetoedDec, err)
	}

	// Pinned tell-abc-v1 RecallWithBank + Fari frame signing round-trip.
	batches := []memoria.Batch{{ID: "w1"}}
	for i := range batches[0].Events {
		batches[0].Events[i] = memoria.Event{A: 1, B: 2, Outcome: 1}
	}
	tellDir := t.TempDir()
	pin, err := memoria.Publish(tellDir, "partner-room", "", batches)
	if err != nil {
		t.Fatal(err)
	}

	idA, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	idB, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pubA, _ := idA.Public()
	pubB, _ := idB.Public()
	tx, err := fari.NewV1("call-partner-1", nex.Hash("memrouting/partner-hint/v1"), pubA, pubB)
	if err != nil {
		t.Fatal(err)
	}
	rx, err := fari.NewV1("call-partner-1", nex.Hash("memrouting/partner-hint/v1"), pubA, pubB)
	if err != nil {
		t.Fatal(err)
	}
	hint := PartnerHint{
		PeerID:     pubA.ID(),
		Room:       "partner-room",
		VersionPin: pin,
		Agreement:  Counts{Hits: 6, Misses: 2},
	}
	pkt, err := SignPartnerHint(tx, idA, hint)
	if err != nil {
		t.Fatalf("SignPartnerHint failed: %v", err)
	}
	gotHint, err := OpenPartnerHint(rx, pubA.ID(), pkt)
	if err != nil {
		t.Fatalf("OpenPartnerHint failed: %v", err)
	}
	if gotHint.Room != hint.Room || gotHint.VersionPin != hint.VersionPin || gotHint.Agreement != hint.Agreement {
		t.Fatalf("partner hint round-trip mismatch: got %+v want %+v", gotHint, hint)
	}

	// Peer can promote "m2" inside shortlist, but NEVER inject an outside "m9".
	pick, err := RecallWithBank(os.DirFS(tellDir), pubB.ID(), []string{"m1", "m2"}, gotHint, "m2")
	if err != nil || pick != "m2" {
		t.Fatalf("expected shortlist promotion to m2, got %q, %v", pick, err)
	}
	noInject, err := RecallWithBank(os.DirFS(tellDir), pubB.ID(), []string{"m1", "m2"}, gotHint, "m9")
	if err != nil || noInject != "m1" {
		t.Fatalf("expected outside choice m9 rejected back to m1, got %q, %v", noInject, err)
	}
	// Self-promotion blocked.
	noSelf, err := RecallWithBank(os.DirFS(tellDir), pubA.ID(), []string{"m1", "m2"}, gotHint, "m2")
	if err != nil || noSelf != "m1" {
		t.Fatalf("expected self-promotion blocked, got %q, %v", noSelf, err)
	}
}

func TestConcurrentAdvisorRace(t *testing.T) {
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	adv, err := NewAdvisor(cat, DefaultProbeConfig())
	if err != nil {
		t.Fatal(err)
	}
	st := modeltaper.State{
		Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "warm", RemainingBin: "short",
	}
	cands := []CandidateSpec{
		{Model: "pro-max", Family: "google", Healthy: true},
		{Model: "flash", Family: "google", Healthy: true},
	}
	peers := []PartnerPeer{
		{PeerID: "peer-1", Online: true, HelloVerified: true, FreeSlots: 2},
		{PeerID: "peer-2", Online: true, HelloVerified: true, FreeSlots: 2},
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_ = adv.Domains.ObserveSingle("go", "flash", i%2 == 0)
				_ = adv.Domains.ObserveSingle("go", "pro-max", i%3 == 0)
				_, _, _ = adv.SuggestDomain("go", []string{"pro-max", "flash"}, "", st)
				_ = adv.RankRoutes("go", cands, "pro-max", st, CallerPolicy{})
				_ = adv.BuildTaperHint("go", "pro-max", "flash", st, CallerPolicy{})
				_ = adv.Partners.ObservePartner("go", "peer-1", id%2 == 0)
				_ = adv.Partners.SelectPartner("go", peers, "peer-1", nil)
			}
		}(g)
	}
	wg.Wait()

	// Ensure Snapshot round-trip still marshals cleanly after concurrent writes.
	recs := adv.Domains.ExportRecords()
	parts := adv.Partners.ExportPartners()
	_, ver, err := PreviewSnapshot("race-room", "", 1, recs, parts)
	if err != nil || len(ver) != 64 {
		t.Fatalf("PreviewSnapshot after race failed: ver=%q err=%v", ver, err)
	}
	if _, err := json.Marshal(recs); err != nil {
		t.Fatal(err)
	}
}

func TestSealSnapshotRecoverLockAndCrashSafety(t *testing.T) {
	dir := t.TempDir()
	room := "crash-room"

	// 1. Recovering a nonexistent dir or clean empty room returns "".
	if cur, err := RecoverLock(filepath.Join(dir, "missing"), room); err != nil || cur != "" {
		t.Fatalf("RecoverLock on missing dir: cur=%q err=%v", cur, err)
	}

	// 2. Simulate abandoned .publishing lock + staged temp file before any current snapshot.
	lockDir := filepath.Join(dir, room, ".publishing")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockDir, "next"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	recs1 := []DomainModelRecord{{
		Domain:    "go",
		Model:     "flash",
		Hits:      10,
		Total:     12,
		Tail16:    0x03ff,
		RecentLen: 12,
	}}
	// Lock blocks SealSnapshot until RecoverLock clears it.
	if _, err := SealSnapshot(dir, room, "", 1, recs1, nil); err == nil {
		t.Fatal("expected SealSnapshot to fail while abandoned .publishing lock exists")
	}
	if cur, err := RecoverLock(dir, room); err != nil || cur != "" {
		t.Fatalf("RecoverLock before initial publish: cur=%q err=%v", cur, err)
	}
	v1, err := SealSnapshot(dir, room, "", 1, recs1, nil)
	if err != nil {
		t.Fatalf("SealSnapshot after initial RecoverLock failed: %v", err)
	}

	// 3. Simulate crash mid-publish after v1 is visible (abandoned .publishing + next).
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockDir, "next"), []byte("abandoned-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	recs2 := []DomainModelRecord{{
		Domain:    "go",
		Model:     "flash",
		Hits:      14,
		Total:     16,
		Tail16:    0x3fff,
		RecentLen: 16,
	}}
	if _, err := SealSnapshot(dir, room, v1, 2, recs2, nil); err == nil {
		t.Fatal("expected SealSnapshot v2 to fail while abandoned lock exists")
	}
	cur, err := RecoverLock(dir, room)
	if err != nil || cur != v1 {
		t.Fatalf("RecoverLock should verify and return v1=%q, got cur=%q err=%v", v1, cur, err)
	}
	v2, err := SealSnapshot(dir, room, cur, 2, recs2, nil)
	if err != nil {
		t.Fatalf("SealSnapshot v2 after RecoverLock failed: %v", err)
	}
	if _, err := OpenSnapshot(os.DirFS(dir), room, v2); err != nil {
		t.Fatalf("OpenSnapshot(v2) failed: %v", err)
	}
	// Stale base v1 must still fail closed after v2 is published.
	if _, err := SealSnapshot(dir, room, v1, 3, recs2, nil); err == nil {
		t.Fatal("expected stale base v1 rejection after v2 publish")
	}
	// Corrupting v2 must cause RecoverLock to fail verification loudly.
	if err := os.WriteFile(filepath.Join(dir, room, v2+".json"), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RecoverLock(dir, room); err == nil {
		t.Fatal("expected RecoverLock to reject tampered current snapshot")
	}
}
