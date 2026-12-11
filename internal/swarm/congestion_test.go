package swarm

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func writeCongFile(t *testing.T, path, body string, mtime ...time.Time) os.FileInfo {
	t.Helper()
	noErr(t, os.WriteFile(path, []byte(body), 0o600), "WriteFile", path)
	if len(mtime) > 0 {
		noErr(t, os.Chtimes(path, mtime[0], mtime[0]), "Chtimes", path)
	}
	st, err := os.Stat(path)
	noErr(t, err, "Stat", path)
	return st
}

func congDoc(genAt any, extra map[string]any, pools map[string]any) string {
	doc := map[string]any{"generated_at": genAt, "pools": pools}
	for k, v := range extra {
		doc[k] = v
	}
	b, _ := json.Marshal(doc)
	return string(b)
}

func mkCongPool(name, enumShort, bucket, reroll string, shared []string, recipe string) map[string]any {
	return map[string]any{"name": name, "enum_short": enumShort, "bucket": bucket, "reroll_mode": reroll, "shared_pool_models": shared, "recipe_used": recipe}
}

func mkCompPool(name, enumShort string, arms ...map[string]any) map[string]any {
	return map[string]any{"name": name, "enum_short": enumShort, "bucket": "fast", "reroll_mode": "healthy", "is_composite": true, "arms": arms}
}

func mkArm(name, bucket, pool string, share, weight float64) map[string]any {
	m := map[string]any{"name": name, "bucket": bucket}
	for k, v := range map[string]any{"pool": pool, "share_pct": share, "weight": weight} {
		if s, ok := v.(string); (ok && s != "") || (!ok && v.(float64) > 0) {
			m[k] = v
		}
	}
	return m
}

func newSnapLoader(ro, rw string, now *time.Time) *CongestionLoader {
	l := NewCongestionLoader(ro, rw)
	l.nowFn = func() time.Time { return *now }
	return l
}

func TestCongestionSanitizeNonFiniteJSON(t *testing.T) {
	input := `{"str_nan":"NaN Infinity -Infinity +Infinity","escaped_quote":"inside \"NaN\" and \"-Infinity\" stay","escaped_backslash_end":"trail \\","bare_nan":NaN,"odd_slashes":"keep \\\" Infinity","bare_inf":Infinity,"bare_neg_inf":-Infinity,"bare_pos_inf":+Infinity,"arr":[NaN,Infinity,-Infinity,+Infinity],"compact":NaN,"Infinity":"key_preserved"}`
	var parsed map[string]any
	if err := json.Unmarshal(sanitizeJSONNonFinite([]byte(input)), &parsed); err != nil {
		t.Fatalf("Unmarshal sanitized failed: %v", err)
	}
	for k, want := range map[string]string{"str_nan": "NaN Infinity -Infinity +Infinity", "escaped_quote": `inside "NaN" and "-Infinity" stay`, "escaped_backslash_end": `trail \`, "odd_slashes": `keep \" Infinity`, "Infinity": "key_preserved"} {
		if parsed[k] != want {
			t.Fatalf("%s = %#v, want %q", k, parsed[k], want)
		}
	}
	for _, k := range []string{"bare_nan", "bare_inf", "bare_neg_inf", "bare_pos_inf", "compact"} {
		if parsed[k] != nil {
			t.Fatalf("%s = %#v, want nil", k, parsed[k])
		}
	}
	arr, ok := parsed["arr"].([]any)
	if !ok || len(arr) != 4 {
		t.Fatalf("arr = %#v", parsed["arr"])
	}
	for i, v := range arr {
		if v != nil {
			t.Fatalf("arr[%d] = %#v, want nil", i, v)
		}
	}
}

func TestCongestionCacheHitAndInvalidation(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	p1 := congDoc(now.Add(-2*time.Minute).Unix(), nil, map[string]any{"Pool A": mkCongPool("Pool A", "M100", "fast", "healthy", nil, "")})
	st1 := writeCongFile(t, roPath, p1)
	loader := newSnapLoader(roPath, "", &now)
	if s := loader.Snapshot(); !s.Available || s.Stale || s.IsDegraded("M100", "") {
		t.Fatalf("initial snapshot unexpected: %+v", s)
	}
	pSame := congDoc(now.Add(-2*time.Minute).Unix(), nil, map[string]any{"Pool A": mkCongPool("Pool A", "M100", "degraded", "fast", nil, "")})
	if len(pSame) < len(p1) {
		pSame += strings.Repeat(" ", len(p1)-len(pSame))
	} else {
		pSame = strings.Replace(pSame, " ", "", len(pSame)-len(p1))
	}
	writeCongFile(t, roPath, pSame, st1.ModTime())
	wantTrue(t, !loader.Snapshot().IsDegraded("M100", ""), "expected cache hit with unchanged (mtime, size)")
	nextMtime := st1.ModTime().Add(2 * time.Second)
	noErr(t, os.Chtimes(roPath, nextMtime, nextMtime), "Chtimes")
	wantTrue(t, loader.Snapshot().IsDegraded("M100", ""), "expected cache invalidation on mtime bump")
	writeCongFile(t, roPath, p1+"   ", nextMtime)
	wantTrue(t, !loader.Snapshot().IsDegraded("M100", ""), "expected cache invalidation on size change")
	now = now.Add(20 * time.Minute)
	if snapStale := loader.Snapshot(); !snapStale.Available || !snapStale.Stale || len(snapStale.Pools) != 0 {
		t.Fatalf("expected stale fail-open, got %+v", snapStale)
	} else if _, ok := snapStale.Lookup("M100", ""); ok {
		t.Fatalf("expected Lookup false when stale")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { _ = loader.Snapshot() })
	}
	wg.Wait()
}

func TestCongestionRORWFreshestFallbackAndStale(t *testing.T) {
	dir := t.TempDir()
	roPath, rwPath := filepath.Join(dir, "ro.json"), filepath.Join(dir, "rw.json")
	now := time.Unix(1796656500, 0).UTC()
	loader := newSnapLoader(roPath, rwPath, &now)
	if s := loader.Snapshot(); s.Available || s.Stale || s.Penalty("M483", "") != 0 || s.IsDegraded("M483", "") || s.PoolOverlap("M483", "", "M483", "") != 0 {
		t.Fatalf("missing files should fail open: %+v", s)
	}
	mk := func(age time.Duration, frac float64, bucket, mode string) string {
		return congDoc(float64(now.Add(-age).Unix())+frac, nil, map[string]any{"P": mkCongPool("P", "M200", bucket, mode, nil, "")})
	}
	for _, tc := range []struct {
		name, ro, rw, wantSrc               string
		rmRW, wantAvail, wantStale, wantDeg bool
		wantNano                            int
	}{
		{"ro_corrupt_rw_fresh", `{bad`, mk(3*time.Minute, 0.5, "degraded", "switch"), rwPath, false, true, false, true, 500000000},
		{"ro_stale_rw_fresh", mk(20*time.Minute, 0, "fast", "healthy"), mk(3*time.Minute, 0.5, "degraded", "switch"), rwPath, false, true, false, true, -1},
		{"both_stale_freshest_rw", mk(18*time.Minute, 0, "fast", "healthy"), mk(16*time.Minute, 0, "degraded", "switch"), rwPath, false, true, true, false, -1},
		{"ro_fresh_wins_over_newer_rw", mk(5*time.Minute, 0, "fast", "healthy"), mk(1*time.Minute, 0, "degraded", "switch"), roPath, false, true, false, false, -1},
		{"null_generated_at", `{"generated_at":null,"pools":{}}`, "", "", true, false, false, false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeCongFile(t, roPath, tc.ro)
			if tc.rmRW {
				_ = os.Remove(rwPath)
			} else {
				writeCongFile(t, rwPath, tc.rw)
			}
			s := loader.Snapshot()
			if s.Available != tc.wantAvail || s.Stale != tc.wantStale || (tc.wantSrc != "" && s.SourcePath != tc.wantSrc) || s.IsDegraded(mp("M200"), "") != tc.wantDeg {
				t.Fatalf("got %+v", s)
			}
			if tc.wantNano >= 0 && s.GeneratedAt.Nanosecond() != tc.wantNano {
				t.Fatalf("GeneratedAt.Nanosecond = %d, want %d", s.GeneratedAt.Nanosecond(), tc.wantNano)
			}
			if tc.wantStale && (len(s.Pools) != 0 || len(s.ByEnum) != 0 || len(s.ByLabel) != 0 || s.Penalty("M200", "") != 0 || s.PoolOverlap("M200", "", "M200", "") != 0) {
				t.Fatalf("stale snapshot must fail open cleanly: %+v", s)
			}
		})
	}
}

func TestCongestionOversizedFailOpen(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	base := congDoc(now.Unix(), nil, map[string]any{"Pool": mkCongPool("Pool", "M198", "fast", "healthy", nil, "")})
	exact := base + strings.Repeat(" ", MaxCongestionPickerBytes-len(base))
	loader := newSnapLoader(roPath, "", &now)
	writeCongFile(t, roPath, exact)
	if s := loader.Snapshot(); !s.Available || s.Stale {
		t.Fatalf("exact MaxCongestionPickerBytes should succeed: %+v", s)
	}
	writeCongFile(t, roPath, exact+" ")
	if s := loader.Snapshot(); s.Available {
		t.Fatalf("oversized should fail open: %+v", s)
	}
}

func TestCongestionServingPoolEquivalenceAndRecipeStrip(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	writeCongFile(t, roPath, congDoc(now.Unix(), nil, map[string]any{
		"Zebra Pool":          mkCongPool("Zebra Pool", "M101", "fast", "healthy", []string{"", "Zebra Pool", "Middle Pool"}, "models/zebra"),
		"Middle Pool":         mkCongPool("Middle Pool", "M102", "fast", "healthy", []string{"Middle Pool", "Alpha Pool", "  "}, "models/middle"),
		"Alpha Pool":          mkCongPool("Alpha Pool", "M103", "degraded", "healthy", []string{"Alpha Pool"}, "models/alpha"),
		"Gallium Launch Prep": mkCongPool("Gallium Launch Prep", "M231", "fast", "healthy", []string{"Gallium Launch Prep"}, "models/gemini-v5s-gallium-f-antigravity-approved-launch-prep-only"),
		"Gallium Prod":        mkCongPool("Gallium Prod", "M232", "fast", "healthy", []string{}, "models/gemini-v5s-gallium-f-antigravity"),
		"Plain Pool":          mkCongPool("Plain Pool", "M233", "slow", "switch", []string{""}, ""),
	}))
	snap := newSnapLoader(roPath, "", &now).Snapshot()
	wantTrue(t, snap.Available, "expected snapshot available")
	for _, enum := range []string{"M101", "M102", "M103"} {
		if p, ok := snap.Lookup(enum, ""); !ok || p.ServingPool != "alpha pool" {
			t.Fatalf("%s = %+v (ok=%v), want alpha pool", enum, p, ok)
		}
	}
	if snap.PoolOverlap("M101", "", "M103", "") != 1.0 || !snap.IsDegraded("M103", "") || snap.IsDegraded("M101", "") || snap.PoolOverlap(mp("M231"), "", mp("M232"), "") != 1.0 {
		t.Fatalf("unexpected equivalence/overlap states")
	}
	if p231, ok := snap.Lookup("M231", ""); !ok || p231.ServingPool != "models/gemini-v5s-gallium-f-antigravity" {
		t.Fatalf("M231 ServingPool = %+v", p231)
	}
	if p233, ok := snap.Lookup("M233", ""); !ok || p233.ServingPool != "plain pool" || p233.DegradedArmShare != 1.0 {
		t.Fatalf("M233 = %+v", p233)
	}
}

func TestCongestionCompositeArmsAndOverlap(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	co, hy := []string{"Gemini 4 Neon", "Gemini Next: Math Discovery (Cobalt-C 1P)"}, []string{"Gemini 4 Hydrogen", "Gemini Next: Gemini Flash Next (Hydrogen-L 1P)", "Gemini Next: Gemini 4 Hydrogen (Hydrogen-L 1P)"}
	writeCongFile(t, roPath, congDoc(now.Unix(), map[string]any{
		"dropdown_label_map": map[string]string{"auto": "Gemini Pro Next", "gemini 4 neon (xhigh)": "Gemini 4 Neon", "gemini 4 hydrogen (xhigh)": "Gemini 4 Hydrogen"},
		"raw_model_map":      map[string]string{"auto": "Gemini Next: Math Discovery (Cobalt-C 1P)"},
	}, map[string]any{
		"Gemini 4 Neon": mkCongPool("Gemini 4 Neon", "M685", "degraded", "switch", co, "models/gemini-v5s-cobalt-c-antigravity"),
		"Gemini Next: Math Discovery (Cobalt-C 1P)":      mkCongPool("Gemini Next: Math Discovery (Cobalt-C 1P)", "M236", "fast", "healthy", co, "models/gemini-v5s-cobalt-c-antigravity-approved-launch-prep-only"),
		"Gemini 4 Hydrogen":                              mkCongPool("Gemini 4 Hydrogen", "M483", "fast", "healthy", hy, "models/gemini-v5s-hydrogen-l-antigravity"),
		"Gemini Next: Gemini 4 Hydrogen (Hydrogen-L 1P)": mkCongPool("Gemini Next: Gemini 4 Hydrogen (Hydrogen-L 1P)", "M483", "fast", "healthy", hy, "models/gemini-v5s-hydrogen-l-antigravity"),
		"Gemini Next: Gemini Flash Next (Hydrogen-L 1P)": mkCongPool("Gemini Next: Gemini Flash Next (Hydrogen-L 1P)", "M239", "fast", "healthy", hy, "models/gemini-v5s-hydrogen-l-antigravity-approved-launch-prep-only"),
		"Gemini Flash Next":                              mkCompPool("Gemini Flash Next", "M381", mkArm("Gemini Next: Gemini 4 Hydrogen (Hydrogen-L 1P)", "fast", "", 70, 0), mkArm("Gemini Next: Gemini Flash Next (Hydrogen-L 1P)", "fast", "", 30, 0)),
		"Orchestrator":                                   mkCompPool("Orchestrator", "M415", mkArm("Gemini 4 Neon", "degraded", "", 70, 0), mkArm("Gemini 4 Hydrogen", "fast", "", 30, 0)),
		"Gemini Pro Next":                                mkCompPool("Gemini Pro Next", "auto", mkArm("Gemini Next: Math Discovery (Cobalt-C 1P)", "degraded", "", 0, 0.60), mkArm("Unlisted Fallback Pool", "fast", "custom-pool", 0, 0.40)),
	}))
	snap := newSnapLoader(roPath, "", &now).Snapshot()
	if p483, ok := snap.Lookup(mp("M483"), ""); !snap.Available || !ok || p483.Name != "Gemini 4 Hydrogen" {
		t.Fatalf("M483 = %+v (ok=%v)", p483, ok)
	}
	if p381, ok := snap.Lookup(mp("M381"), ""); !ok || p381.DegradedArmShare != 0 || math.Abs(p381.ArmWeights["gemini 4 hydrogen"]-1.0) > 1e-9 || !snap.IsDegraded(mp("M415"), "") {
		t.Fatalf("M381/M415 unexpected: %+v", p381)
	}
	for _, ov := range []struct {
		a, al, b, bl string
		want         float64
	}{{mp("M381"), "", mp("M483"), "", 1.0}, {mp("M415"), "", mp("M684"), "Gemini 4 Neon (XHigh)", 0.70}, {mp("M415"), "", mp("M674"), "Gemini 4 Hydrogen (XHigh)", 0.30}} {
		if got := snap.PoolOverlap(ov.a, ov.al, ov.b, ov.bl); math.Abs(got-ov.want) > 1e-9 {
			t.Fatalf("PoolOverlap(%s, %s) = %v, want %v", ov.a, ov.b, got, ov.want)
		}
	}
	if pAuto, ok := snap.Lookup("auto", ""); !ok || !pAuto.IsComposite || math.Abs(pAuto.DegradedArmShare-0.60) > 1e-9 || math.Abs(pAuto.ArmWeights["custom-pool"]-0.40) > 1e-9 {
		t.Fatalf("auto = %+v (ok=%v)", pAuto, ok)
	}
	if _, exists := snap.ByEnum["MODEL_PLACEHOLDER_AUTO"]; exists {
		t.Fatalf("non-M enum_short 'auto' must not populate MODEL_PLACEHOLDER_AUTO")
	}
}

func TestCongestion3PNullSafeAndPenalty(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	payload := fmt.Sprintf(`{"generated_at":%d,"pools":{
		"Claude Opus 5.5":{"name":"Claude Opus 5.5","enum_short":"M370","is_3p":true,"bucket":"fast","reroll_mode":"healthy","wait_mean_s":null,"stall_pct":NaN,"turn_mean_s":6.60,"err_pct":0.0,"eff_pct":91.6},
		"Claude Fable Slow":{"name":"Claude Fable Slow","enum_short":"M502","is_3p":true,"bucket":"fast","reroll_mode":"healthy","wait_mean_s":null,"stall_pct":null,"turn_mean_s":60.0,"err_pct":10.0},
		"Gemini 4 Hydrogen":{"name":"Gemini 4 Hydrogen","enum_short":"M483","is_3p":false,"bucket":"fast","reroll_mode":"healthy","wait_mean_s":0.58,"stall_pct":9.3,"turn_mean_s":4.63,"err_pct":200.0},
		"Gemini 4 Neon":{"name":"Gemini 4 Neon","enum_short":"M685","is_3p":false,"bucket":"degraded","reroll_mode":"switch","wait_mean_s":2.3,"stall_pct":35.0,"turn_mean_s":13.5,"err_pct":5.0}
	}}`, now.Unix())
	writeCongFile(t, roPath, payload)
	snap := newSnapLoader(roPath, "", &now).Snapshot()
	if opus, ok := snap.Lookup(mp("M370"), ""); !snap.Available || !ok || opus.WaitMeanS != nil || opus.StallPct != nil || snap.IsDegraded("M370", "") || opus.DegradedArmShare != 0 {
		t.Fatalf("M370 3P null/NaN handling unexpected: %+v", opus)
	}
	for _, tc := range []struct {
		enum string
		want float64
	}{{"M370", 0.066}, {"M502", 0.35}, {"M483", 1.0}, {"M685", 1.55}} {
		if got := snap.Penalty(tc.enum, ""); math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("Penalty(%s) = %v, want %v", tc.enum, got, tc.want)
		}
	}
}

func TestCongestionDefaultLoaderEnvOverride(t *testing.T) {
	custom := filepath.Join(t.TempDir(), "custom.json")
	t.Setenv(EnvCongestionPickerPath, custom)
	if l := DefaultCongestionLoader(); l.roPath != custom || l.rwPath != "" {
		t.Fatalf("env override: got ro=%q rw=%q", l.roPath, l.rwPath)
	}
	t.Setenv(EnvCongestionPickerPath, "")
	if l := DefaultCongestionLoader(); l.roPath != DefaultCongestionROPath || l.rwPath != DefaultCongestionRWPath {
		t.Fatalf("default paths: got ro=%q rw=%q", l.roPath, l.rwPath)
	}
}
