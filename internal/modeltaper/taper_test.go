package modeltaper

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nexum/v3/nex"
)

type testSigner struct{ id nex.Identity }

func (s testSigner) SignDomain(domain string, v any) ([]byte, error) {
	return nex.Sign(s.id, domain, v), nil
}

func TestCatalogParity(t *testing.T) {
	rawBuiltin := Builtin()
	catalog, err := Load(rawBuiltin)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.MarshalIndent(catalog.Bundle(), "", "  ")
	if err != nil {
		t.Fatalf("marshal catalog bundle: %v", err)
	}
	encoded = append(encoded, '\n')
	if !bytes.Equal(encoded, rawBuiltin) {
		t.Fatal("stale internal/modeltaper/bundle.json (re-marshaled catalog.Bundle() differs from Builtin()); regenerate model tapers")
	}
	var aliases map[string][]string
	data, err := os.ReadFile("tapers/catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &aliases); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob("tapers/*.fari")
	if err != nil || len(files) != len(aliases) || len(files) != len(catalog.IDs()) {
		t.Fatalf("catalog (%d), source (%d) and bundle (%d) counts differ: %v", len(aliases), len(files), len(catalog.IDs()), err)
	}
	for _, id := range catalog.IDs() {
		src, names := catalog.Source(id)
		file, err := os.ReadFile("tapers/" + id + ".fari")
		if err != nil || string(file) != src {
			t.Fatalf("stale %s, regenerate model tapers", id)
		}
		want, ok := aliases[id]
		slices.Sort(want)
		if !ok || !slices.Equal(names, want) {
			t.Fatalf("stale aliases for %s", id)
		}
		for _, name := range append(slices.Clone(names), id) {
			if got := catalog.Match(name); got != id {
				t.Errorf("%q resolved to %q, want %q", name, got, id)
			}
		}
		for _, s := range policy.Cases() {
			a := catalog.Evaluate(id, s)
			if a.Digest != policy.Digest(src) || a.Model != id || !a.State.Valid() {
				t.Fatalf("invalid advice for %s %v: %+v", id, s, a)
			}
			if s.Direction == "up" && !a.Allowed {
				t.Fatalf("%s denied upward escalation for %v", id, s)
			}
		}
	}
	for _, m := range modelprofile.PublicDefault().Models {
		for _, n := range append(slices.Clone(m.Aliases), m.Code, m.Label, m.Alias) {
			if n != "" && catalog.Match(n) == "default" {
				t.Errorf("uncovered public model %q", n)
			}
		}
	}
	// Verify documented empirical findings on starter catalog.
	if got := catalog.ParamsFor("opus-high").CacheTTLSec; got != 1800 {
		t.Errorf("opus CacheTTLSec = %d, want 1800", got)
	}
	if status, _, ok := catalog.PairKV("opus-high", "opus-medium"); !ok || status != policy.KVBust {
		t.Errorf("opus-high->opus-medium PairKV = (%q, %v), want bust", status, ok)
	}
	adv := catalog.Evaluate("pro-max", State{Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short"})
	if !adv.Allowed || adv.Action != policy.ActionSingleJump {
		t.Errorf("pro-max warm model_tier down = %+v, want single_jump", adv)
	}
}

func TestEscalationCannotBeDenied(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	b := c.Bundle()
	tp := b.Tapers["pro"]
	tp.Rules["up/*/*/*/*"] = Rule{Deny: "blocked"}
	b.Tapers["pro"] = tp
	if _, err := b.Index(); err == nil {
		t.Fatal("expected upward escalation deny to be rejected")
	}
	if _, err := policy.RenderFari("test", tp.Params, tp.Rules, tp.Pairs); err == nil {
		t.Fatal("expected RenderFari to reject upward escalation deny")
	}
}

func TestEvidenceProposeOverlayAndRollback(t *testing.T) {
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	signer := testSigner{id: id}
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	proTaper, ok := c.Get("pro")
	if !ok {
		t.Fatal("missing pro taper")
	}
	st := State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "warm", RemainingBin: "medium"}
	// 12 warm switches where gen1 acceptance collapses (6/12 = 50% < 80%) and 3 consistent KV preserves on a new pair.
	busted := false
	preserved := true
	for i := 0; i < 12; i++ {
		obs := Observation{
			CachePreserved:  &busted,
			Head:            fmt.Sprintf("head-trial-%d", i),
			Profile:         "pro",
			Revision:        proTaper.Digest,
			Action:          policy.ActionSingleJump,
			Pair:            "pro->flash",
			Outcome:         "accept",
			State:           st,
			Generation:      1,
			Accepted:        i < 10,
			Gen1Accepted:    i < 6,
			Completed:       true,
			EscalationCount: 1,
		}
		if i >= 10 {
			obs.Outcome = "reject"
		}
		if err := Record(dir, obs, pub, signer); err != nil {
			t.Fatalf("Record trial %d: %v", i, err)
		}
	}
	for i := 0; i < 3; i++ {
		obs := Observation{
			CachePreserved: &preserved,
			Head:           fmt.Sprintf("head-kv-%d", i),
			Profile:        "pro",
			Revision:       proTaper.Digest,
			Action:         "kv_probe",
			Pair:           "pro->pro-alias",
			Outcome:        "kv_observed",
			State:          st,
			Generation:     1,
			Completed:      true,
		}
		if err := Record(dir, obs, pub, signer); err != nil {
			t.Fatalf("Record kv %d: %v", i, err)
		}
	}
	// Duplicate identical record is idempotent.
	dup := Observation{
		CachePreserved: &preserved,
		Head:           "head-kv-0",
		Profile:        "pro",
		Revision:       proTaper.Digest,
		Action:         "kv_probe",
		Pair:           "pro->pro-alias",
		Outcome:        "kv_observed",
		State:          st,
		Generation:     1,
		Completed:      true,
	}
	if err := Record(dir, dup, pub, signer); err != nil {
		t.Fatalf("duplicate Record failed: %v", err)
	}

	// Wrong pin must fail.
	if _, _, err := c.ReplayDir(dir, "0000000000000000000000000000000000000000000000000000000000000000"); err == nil {
		t.Fatal("expected pin mismatch error")
	}

	var obs []Observation
	if err := WalkEvidence(dir, pub.ID(), func(o Observation) error {
		obs = append(obs, o)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ps := c.Propose(obs, MinimumSamples, MinimumKVSamples)
	if !ps.HasChanges() || len(ps.Rules) == 0 || len(ps.Pairs) == 0 || len(ps.Params) == 0 {
		t.Fatalf("expected rules, pairs, and params proposals, got %+v", ps)
	}
	ov, changed, err := c.BuildOverlay(nil, ps)
	if err != nil {
		t.Fatalf("BuildOverlay: %v", err)
	}
	if !slices.Equal(changed, []string{"pro"}) {
		t.Fatalf("changed = %v, want [pro]", changed)
	}
	ovPath := filepath.Join(dir, "overlay", "bundle.json")
	e1, merged, err := ApplyOverlay(ovPath, ov, changed, "test", "learned pro guardrails")
	if err != nil {
		t.Fatalf("ApplyOverlay: %v", err)
	}
	if e1.Seq != 1 || e1.PrevSHA256 != overlayHistoryGenesis {
		t.Fatalf("unexpected entry 1: %+v", e1)
	}
	if adv := merged.Evaluate("pro", st); adv.Action != policy.ActionKeep {
		t.Errorf("merged pro action = %q, want keep", adv.Action)
	}
	if stKV, _, ok := merged.PairKV("pro", "pro-alias"); !ok || stKV != policy.KVPreserve {
		t.Errorf("merged PairKV(pro->pro-alias) = (%q, %v), want preserve", stKV, ok)
	}
	// Spoken .fari file was exported alongside overlay bundle.
	fariPath := filepath.Join(dir, "overlay", "tapers", "pro.fari")
	fariBytes, err := os.ReadFile(fariPath)
	if err != nil || !strings.Contains(string(fariBytes), "pro->pro-alias") {
		t.Fatalf("expected exported pro.fari with learned pair rule: %v", err)
	}
	// If FARIC is provided, verify the rendered Fari 2 file compiles cleanly and matches tapergen!
	if faric := os.Getenv("FARIC"); faric != "" {
		cmd := exec.Command(faric, "check", fariPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("faric check rendered pro.fari failed: %v\n%s", err, out)
		}
		checkDir := filepath.Join(dir, "overlay", "tapers")
		outBundle := filepath.Join(dir, "overlay", "recompiled.json")
		gen := exec.Command("go", "run", "./cmd/tapergen", "-dir", checkDir, "-out", outBundle, "-faric", faric)
		gen.Env = append(os.Environ(), "GOWORK=off")
		if out, err := gen.CombinedOutput(); err != nil {
			t.Fatalf("tapergen on rendered overlay failed: %v\n%s", err, out)
		}
		recomp, err := Load(mustRead(t, outBundle))
		if err != nil {
			t.Fatal(err)
		}
		for _, cs := range policy.Cases() {
			if a, b := merged.Evaluate("pro", cs), recomp.Evaluate("pro", cs); a.Action != b.Action {
				t.Fatalf("mismatch vs faric for %v: rendered=%q faric=%q", cs, a.Action, b.Action)
			}
		}
	}

	// Second apply then rollback to seq 1, then verify hash chain.
	ov2 := CloneBundle(ov)
	tp2 := ov2.Tapers["pro"]
	tp2.Params.CacheMarginPct = 120
	src2, err := policy.RenderFari("Pro tier", tp2.Params, tp2.Rules, tp2.Pairs)
	if err != nil {
		t.Fatal(err)
	}
	tp2.Source = src2
	tp2.Digest = policy.Digest(src2)
	ov2.Tapers["pro"] = tp2
	e2, _, err := ApplyOverlay(ovPath, ov2, []string{"pro"}, "test", "raise margin")
	if err != nil || e2.Seq != 2 || e2.PrevSHA256 != e1.EntrySHA256 {
		t.Fatalf("second apply failed: %+v err=%v", e2, err)
	}
	e3, rolled, err := RollbackOverlay(ovPath, 1, "test", "undo margin bump")
	if err != nil || e3.Seq != 3 || e3.Kind != "rollback" || e3.RollbackToSeq != 1 {
		t.Fatalf("rollback failed: %+v err=%v", e3, err)
	}
	if rolled.ParamsFor("pro").CacheMarginPct != merged.ParamsFor("pro").CacheMarginPct {
		t.Fatalf("rollback did not restore margin: got %d want %d", rolled.ParamsFor("pro").CacheMarginPct, merged.ParamsFor("pro").CacheMarginPct)
	}
	hist, err := VerifyHistory(ovPath)
	if err != nil || len(hist) != 3 {
		t.Fatalf("VerifyHistory = (%d, %v), want 3 entries", len(hist), err)
	}

	// Tampering with snapshot must be caught.
	snap1 := filepath.Join(filepath.Dir(ovPath), e1.SnapshotFile)
	orig := mustRead(t, snap1)
	if err := os.WriteFile(snap1, append(orig, ' '), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyHistory(ovPath); err == nil {
		t.Fatal("expected VerifyHistory to detect tampered snapshot")
	}
}

func TestOverlayRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real.json")
	if err := os.WriteFile(target, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "bundle.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	c, _ := BuiltinCatalog()
	if _, _, err := ApplyOverlay(link, c.Bundle(), nil, "test", "symlink"); err == nil {
		t.Fatal("expected symlink overlay target to be rejected")
	}
}

func TestMatchCheckpointFallback(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	SetCheckpointFallback(func(names ...string) string {
		joined := strings.ToLower(strings.Join(names, " "))
		if strings.Contains(joined, "nova-pro") {
			return "pro"
		}
		return "other"
	})
	t.Cleanup(func() { SetCheckpointFallback(nil) })

	if got := c.Match("MODEL_GEMINI_5_NOVA_PRO_HIGH", "Gemini 5 Nova-Pro (High)"); got != "pro" {
		t.Fatalf("Match newer model via checkpoint fallback = %q, want pro", got)
	}
	// Exact alias still takes precedence over checkpoint fallback.
	if got := c.Match("flash-next", "MODEL_GEMINI_5_NOVA_PRO_HIGH"); got != "flash" {
		t.Fatalf("exact match overrode expected flash, got %q", got)
	}
	// Unrecognized fallback ("other") keeps "default".
	if got := c.Match("MODEL_MYSTERY"); got != "default" {
		t.Fatalf("unknown model matched %q, want default", got)
	}
}

func TestPairKVAliasCanonicalization(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}

	// Alias -> Alias resolves canonical pair "flash->pro-max".
	if st, _, ok := c.PairKV("flash-next", "pro-next"); !ok || st != policy.KVBust {
		t.Fatalf("PairKV(flash-next, pro-next) = (%q, %v), want (bust, true)", st, ok)
	}
	if st, _, ok := c.PairKV("google/gemini-3.0-flash", "Gemini Pro Max (High)"); !ok || st != policy.KVBust {
		t.Fatalf("PairKV(google/gemini-3.0-flash, Gemini Pro Max (High)) = (%q, %v), want (bust, true)", st, ok)
	}
	// Exact alias + canonicalized target resolves "pro-next->flash".
	if st, _, ok := c.PairKV("pro-next", "gemini-3-flash"); !ok || st != policy.KVBust {
		t.Fatalf("PairKV(pro-next, gemini-3-flash) = (%q, %v), want (bust, true)", st, ok)
	}
	// Sub-profile exact pair rules still match before canonical ID fallback.
	if st, _, ok := c.PairKV("opus-high", "opus-medium"); !ok || st != policy.KVBust {
		t.Fatalf("PairKV(opus-high, opus-medium) = (%q, %v), want (bust, true)", st, ok)
	}
	// Empty or nil inputs fail safely without matching default.
	if st, _, ok := c.PairKV("", "pro-next"); ok || st != policy.KVUnknown {
		t.Fatalf("PairKV(\"\", pro-next) = (%q, %v), want (unknown, false)", st, ok)
	}
	if st, _, ok := c.PairKV("unknown-model", "unknown-other"); ok || st != policy.KVUnknown {
		t.Fatalf("PairKV(unknown-model, unknown-other) = (%q, %v), want (unknown, false)", st, ok)
	}
	var nilCat *Catalog
	if st, _, ok := nilCat.PairKV("flash", "pro-max"); ok || st != policy.KVUnknown {
		t.Fatalf("nil Catalog.PairKV = (%q, %v), want (unknown, false)", st, ok)
	}
}

func mustRead(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPartitionObservationsReplaySwitchesAndSavingsGuard(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	signer := testSigner{id: id}
	dir := t.TempDir()

	busted := false
	preserved := true
	proTaper, _ := c.Get("pro")

	// Signed switch observation with Direction="unknown" must verify cleanly.
	unkSwitch := Observation{
		CachePreserved:  &busted,
		Head:            "sw-unknown-1",
		Profile:         "pro",
		Revision:        proTaper.Digest,
		ObservationKind: ObservationKindSwitch,
		SwitchKind:      SwitchKindColdStartUnknown,
		Action:          policy.ActionKeep,
		Pair:            "custom-a->custom-b",
		Outcome:         "accept",
		State:           State{Direction: "unknown", Category: "model_tier", ContextBin: "medium", CacheState: "warm", RemainingBin: "medium"},
		Generation:      1,
		Accepted:        true,
		Gen1Accepted:    true,
		Completed:       true,
	}
	if err := Record(dir, unkSwitch, pub, signer); err != nil {
		t.Fatalf("Record unknown-direction switch failed: %v", err)
	}

	// Task outcome with Direction="unknown" must be rejected by Verify().
	badTask := unkSwitch
	badTask.Head = "task-unknown-bad"
	badTask.ObservationKind = ObservationKindTaskOutcome
	if err := Record(dir, badTask, pub, signer); err == nil {
		t.Fatal("expected Verification error for task_outcome with Direction=unknown")
	}

	obs := []Observation{
		// 1. Task outcome with missing counterfactual savings (SavingsValid=false) and bogus SavedUSD=-99.
		{
			Head:            "task-1",
			Profile:         "flash",
			ObservationKind: ObservationKindTaskOutcome,
			Action:          policy.ActionKeep,
			Outcome:         "accept",
			State:           State{Direction: "down", Category: "model_tier", ContextBin: "small", CacheState: "cold", RemainingBin: "short"},
			CostUSD:         1.50,
			SavedUSD:        -99.0,
			CostValid:       true,
			SavingsValid:    false,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			Completed:       true,
		},
		// 2. Task outcome with measured zero savings (SavingsValid=true, SavedUSD=0).
		{
			Head:            "task-2",
			Profile:         "flash",
			ObservationKind: ObservationKindTaskOutcome,
			Action:          policy.ActionKeep,
			Outcome:         "accept",
			State:           State{Direction: "down", Category: "model_tier", ContextBin: "small", CacheState: "cold", RemainingBin: "short"},
			CostUSD:         2.00,
			SavedUSD:        0.0,
			CostValid:       true,
			SavingsValid:    true,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			Completed:       true,
		},
		// 3. Separate switch observation (must NOT inflate task outcome counts or duplicate costs).
		{
			CachePreserved:  &preserved,
			Head:            "sw-up-1",
			Profile:         "flash",
			ObservationKind: ObservationKindSwitch,
			SwitchKind:      SwitchKindColdStartUpgrade,
			Action:          policy.ActionEscalate,
			Pair:            "flash-next->pro-next",
			Outcome:         "accept",
			State:           State{Direction: "up", Category: "model_tier", ContextBin: "small", CacheState: "cold", RemainingBin: "long"},
			CostUSD:         999.0, // ignored on ReplaySwitches & ReplayObservationsWithMin
			SavedUSD:        999.0,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			Completed:       true,
		},
		unkSwitch,
		// 4. Pure KV probe.
		{
			CachePreserved:  &preserved,
			Head:            "kv-1",
			Profile:         "flash",
			ObservationKind: ObservationKindKV,
			Action:          "kv_probe",
			Pair:            "flash->pro",
			Outcome:         ObservationKindKV,
			State:           State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "warm", RemainingBin: "medium"},
			Completed:       true,
		},
	}

	tasks, switches, kvProbes := PartitionObservations(obs)
	if len(tasks) != 2 || len(switches) != 2 || len(kvProbes) != 1 {
		t.Fatalf("PartitionObservations = (%d, %d, %d), want (2, 2, 1)", len(tasks), len(switches), len(kvProbes))
	}

	rows := c.ReplayObservationsWithMin(obs, 1)
	if len(rows) != 1 {
		t.Fatalf("expected 1 Replay row from 2 identical-bucket task outcomes, got %d (%+v)", len(rows), rows)
	}
	r := rows[0]
	if r.Accepted != 2 || r.Rejected != 0 || r.CostValidN != 2 || r.SavingsValidN != 1 {
		t.Fatalf("unexpected Replay counts: %+v", r)
	}
	if r.TotalCostUSD != 3.50 || r.TotalSavedUSD != 0.0 {
		t.Fatalf("TotalCostUSD=%.2f TotalSavedUSD=%.2f, want 3.50 and 0.00 (bogus SavedUSD leaked!)", r.TotalCostUSD, r.TotalSavedUSD)
	}

	swRows := c.ReplaySwitches(obs)
	if len(swRows) != 2 {
		t.Fatalf("expected 2 SwitchReplay rows, got %d (%+v)", len(swRows), swRows)
	}
	for _, sr := range swRows {
		if sr.TotalCostUSD != 0 || sr.TotalSavedUSD != 0 {
			t.Fatalf("SwitchReplay must never carry duplicated task costs: %+v", sr)
		}
	}
}
