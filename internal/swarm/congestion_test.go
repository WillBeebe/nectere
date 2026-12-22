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

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func testPlaceholderEnum(code string) string {
	return "MODEL_PLACEHOLDER_" + code
}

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
	p1 := congDoc(now.Add(-2*time.Minute).Unix(), nil, map[string]any{"Pool A": mkCongPool("Pool A", "M10", "fast", "healthy", nil, "")})
	st1 := writeCongFile(t, roPath, p1)
	loader := newSnapLoader(roPath, "", &now)
	if s := loader.Snapshot(); !s.Available || s.Stale || s.IsDegraded("M10", "") {
		t.Fatalf("initial snapshot unexpected: %+v", s)
	}
	pSame := congDoc(now.Add(-2*time.Minute).Unix(), nil, map[string]any{"Pool A": mkCongPool("Pool A", "M10", "degraded", "fast", nil, "")})
	if len(pSame) < len(p1) {
		pSame += strings.Repeat(" ", len(p1)-len(pSame))
	} else {
		pSame = strings.Replace(pSame, " ", "", len(pSame)-len(p1))
	}
	writeCongFile(t, roPath, pSame, st1.ModTime())
	wantTrue(t, !loader.Snapshot().IsDegraded("M10", ""), "expected cache hit with unchanged (mtime, size)")
	nextMtime := st1.ModTime().Add(2 * time.Second)
	noErr(t, os.Chtimes(roPath, nextMtime, nextMtime), "Chtimes")
	wantTrue(t, loader.Snapshot().IsDegraded("M10", ""), "expected cache invalidation on mtime bump")
	writeCongFile(t, roPath, p1+"   ", nextMtime)
	wantTrue(t, !loader.Snapshot().IsDegraded("M10", ""), "expected cache invalidation on size change")
	now = now.Add(20 * time.Minute)
	if snapStale := loader.Snapshot(); !snapStale.Available || !snapStale.Stale || len(snapStale.Pools) != 0 {
		t.Fatalf("expected stale fail-open, got %+v", snapStale)
	} else if _, ok := snapStale.Lookup("M10", ""); ok {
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
	if s := loader.Snapshot(); s.Available || s.Stale || s.Penalty("M20", "") != 0 || s.IsDegraded("M20", "") || s.PoolOverlap("M20", "", "M20", "") != 0 {
		t.Fatalf("missing files should fail open: %+v", s)
	}
	mk := func(age time.Duration, frac float64, bucket, mode string) string {
		return congDoc(float64(now.Add(-age).Unix())+frac, nil, map[string]any{"P": mkCongPool("P", "M20", bucket, mode, nil, "")})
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
			if s.Available != tc.wantAvail || s.Stale != tc.wantStale || (tc.wantSrc != "" && s.SourcePath != tc.wantSrc) || s.IsDegraded(testPlaceholderEnum("M20"), "") != tc.wantDeg {
				t.Fatalf("got %+v", s)
			}
			if tc.wantNano >= 0 && s.GeneratedAt.Nanosecond() != tc.wantNano {
				t.Fatalf("GeneratedAt.Nanosecond = %d, want %d", s.GeneratedAt.Nanosecond(), tc.wantNano)
			}
			if tc.wantStale && (len(s.Pools) != 0 || len(s.ByEnum) != 0 || len(s.ByLabel) != 0 || s.Penalty("M20", "") != 0 || s.PoolOverlap("M20", "", "M20", "") != 0) {
				t.Fatalf("stale snapshot must fail open cleanly: %+v", s)
			}
		})
	}
}

func TestCongestionOversizedFailOpen(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	base := congDoc(now.Unix(), nil, map[string]any{"Pool": mkCongPool("Pool", "M11", "fast", "healthy", nil, "")})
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
		"Zebra Pool":       mkCongPool("Zebra Pool", "M31", "fast", "healthy", []string{"", "Zebra Pool", "Middle Pool"}, "models/zebra"),
		"Middle Pool":      mkCongPool("Middle Pool", "M32", "fast", "healthy", []string{"Middle Pool", "Alpha Pool", "  "}, "models/middle"),
		"Alpha Pool":       mkCongPool("Alpha Pool", "M33", "degraded", "healthy", []string{"Alpha Pool"}, "models/alpha"),
		"Beta Launch Prep": mkCongPool("Beta Launch Prep", "M34", "fast", "healthy", []string{"Beta Launch Prep"}, "models/pool-beta-antigravity-approved-launch-prep-only"),
		"Beta Prod":        mkCongPool("Beta Prod", "M35", "fast", "healthy", []string{}, "models/pool-beta-antigravity"),
		"Plain Pool":       mkCongPool("Plain Pool", "M36", "slow", "switch", []string{""}, ""),
	}))
	snap := newSnapLoader(roPath, "", &now).Snapshot()
	wantTrue(t, snap.Available, "expected snapshot available")
	for _, enum := range []string{"M31", "M32", "M33"} {
		if p, ok := snap.Lookup(enum, ""); !ok || p.ServingPool != "alpha pool" {
			t.Fatalf("%s = %+v (ok=%v), want alpha pool", enum, p, ok)
		}
	}
	if snap.PoolOverlap("M31", "", "M33", "") != 1.0 || !snap.IsDegraded("M33", "") || snap.IsDegraded("M31", "") || snap.PoolOverlap(testPlaceholderEnum("M34"), "", testPlaceholderEnum("M35"), "") != 1.0 {
		t.Fatalf("unexpected equivalence/overlap states")
	}
	if p34, ok := snap.Lookup("M34", ""); !ok || p34.ServingPool != "models/pool-beta-antigravity" {
		t.Fatalf("M34 ServingPool = %+v", p34)
	}
	if p36, ok := snap.Lookup("M36", ""); !ok || p36.ServingPool != "plain pool" || p36.DegradedArmShare != 1.0 {
		t.Fatalf("M36 = %+v", p36)
	}
}

func TestCongestionCompositeArmsAndOverlap(t *testing.T) {
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	proShared := []string{"Gemini Pro", "Gemini Next: Pro Discovery (Pool-A 1P)"}
	flashShared := []string{"Gemini Flash", "Gemini Next: Gemini Flash (Pool-B 1P)", "Gemini Next: Gemini Flash Alt (Pool-B 1P)"}
	writeCongFile(t, roPath, congDoc(now.Unix(), map[string]any{
		"dropdown_label_map": map[string]string{
			"auto":                "Gemini Pro Max",
			"gemini pro (max)":    "Gemini Pro",
			"gemini flash (high)": "Gemini Flash",
		},
		"raw_model_map": map[string]string{"auto": "Gemini Next: Pro Discovery (Pool-A 1P)"},
	}, map[string]any{
		"Gemini Pro":                                mkCongPool("Gemini Pro", "M41", "degraded", "switch", proShared, "models/pool-pro-a"),
		"Gemini Next: Pro Discovery (Pool-A 1P)":    mkCongPool("Gemini Next: Pro Discovery (Pool-A 1P)", "M42", "fast", "healthy", proShared, "models/pool-pro-a-approved-launch-prep-only"),
		"Gemini Flash":                              mkCongPool("Gemini Flash", "M43", "fast", "healthy", flashShared, "models/pool-flash-b"),
		"Gemini Next: Gemini Flash (Pool-B 1P)":     mkCongPool("Gemini Next: Gemini Flash (Pool-B 1P)", "M43", "fast", "healthy", flashShared, "models/pool-flash-b"),
		"Gemini Next: Gemini Flash Alt (Pool-B 1P)": mkCongPool("Gemini Next: Gemini Flash Alt (Pool-B 1P)", "M44", "fast", "healthy", flashShared, "models/pool-flash-b-approved-launch-prep-only"),
		"Gemini Flash Composite":                    mkCompPool("Gemini Flash Composite", "M45", mkArm("Gemini Next: Gemini Flash (Pool-B 1P)", "fast", "", 70, 0), mkArm("Gemini Next: Gemini Flash Alt (Pool-B 1P)", "fast", "", 30, 0)),
		"Pro Router":                                mkCompPool("Pro Router", "M46", mkArm("Gemini Pro", "degraded", "", 70, 0), mkArm("Gemini Flash", "fast", "", 30, 0)),
		"Gemini Pro Max":                            mkCompPool("Gemini Pro Max", "auto", mkArm("Gemini Next: Pro Discovery (Pool-A 1P)", "degraded", "", 0, 0.60), mkArm("Unlisted Fallback Pool", "fast", "custom-pool", 0, 0.40)),
	}))
	snap := newSnapLoader(roPath, "", &now).Snapshot()
	if p43, ok := snap.Lookup(testPlaceholderEnum("M43"), ""); !snap.Available || !ok || p43.Name != "Gemini Flash" {
		t.Fatalf("M43 = %+v (ok=%v)", p43, ok)
	}
	if p45, ok := snap.Lookup(testPlaceholderEnum("M45"), ""); !ok || p45.DegradedArmShare != 0 || math.Abs(p45.ArmWeights["gemini flash"]-1.0) > 1e-9 || !snap.IsDegraded(testPlaceholderEnum("M46"), "") {
		t.Fatalf("M45/M46 unexpected: %+v", p45)
	}
	for _, ov := range []struct {
		a, al, b, bl string
		want         float64
	}{
		{testPlaceholderEnum("M45"), "", testPlaceholderEnum("M43"), "", 1.0},
		{testPlaceholderEnum("M46"), "", testPlaceholderEnum("M47"), "Gemini Pro (Max)", 0.70},
		{testPlaceholderEnum("M46"), "", testPlaceholderEnum("M48"), "Gemini Flash (High)", 0.30},
	} {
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
		"Claude Opus":{"name":"Claude Opus","enum_short":"M51","is_3p":true,"bucket":"fast","reroll_mode":"healthy","wait_mean_s":null,"stall_pct":NaN,"turn_mean_s":6.60,"err_pct":0.0,"eff_pct":91.6},
		"Claude Sonnet Slow":{"name":"Claude Sonnet Slow","enum_short":"M52","is_3p":true,"bucket":"fast","reroll_mode":"healthy","wait_mean_s":null,"stall_pct":null,"turn_mean_s":60.0,"err_pct":10.0},
		"Gemini Flash":{"name":"Gemini Flash","enum_short":"M53","is_3p":false,"bucket":"fast","reroll_mode":"healthy","wait_mean_s":0.58,"stall_pct":9.3,"turn_mean_s":4.63,"err_pct":200.0},
		"Gemini Pro":{"name":"Gemini Pro","enum_short":"M54","is_3p":false,"bucket":"degraded","reroll_mode":"switch","wait_mean_s":2.3,"stall_pct":35.0,"turn_mean_s":13.5,"err_pct":5.0}
	}}`, now.Unix())
	writeCongFile(t, roPath, payload)
	snap := newSnapLoader(roPath, "", &now).Snapshot()
	if opus, ok := snap.Lookup(testPlaceholderEnum("M51"), ""); !snap.Available || !ok || opus.WaitMeanS != nil || opus.StallPct != nil || snap.IsDegraded("M51", "") || opus.DegradedArmShare != 0 {
		t.Fatalf("M51 3P null/NaN handling unexpected: %+v", opus)
	}
	for _, tc := range []struct {
		enum string
		want float64
	}{{"M51", 0.066}, {"M52", 0.35}, {"M53", 1.0}, {"M54", 1.55}} {
		if got := snap.Penalty(tc.enum, ""); math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("Penalty(%s) = %v, want %v", tc.enum, got, tc.want)
		}
	}
}

func TestDefaultCongestionLoaderResolutionPrecedence(t *testing.T) {
	dir := t.TempDir()
	singlePath := filepath.Join(dir, "single.json")
	roPath := filepath.Join(dir, "ro.json")
	rwPath := filepath.Join(dir, "rw.json")
	profRO := filepath.Join(dir, "prof-ro.json")
	profRW := filepath.Join(dir, "prof-rw.json")

	clearCongEnv := func(t *testing.T) {
		t.Helper()
		t.Setenv(EnvCongestionPickerPath, "")
		t.Setenv(EnvCongestionROPath, "")
		t.Setenv(EnvCongestionRWPath, "")
		t.Setenv(EnvCongestionAsyncSWR, "")
	}

	t.Run("public_default_disabled_fail_open", func(t *testing.T) {
		clearCongEnv(t)
		restore := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
		defer restore()

		l := DefaultCongestionLoader()
		if l.roPath != "" || l.rwPath != "" || l.asyncSWR {
			t.Fatalf("expected disabled loader from public default, got ro=%q rw=%q asyncSWR=%v", l.roPath, l.rwPath, l.asyncSWR)
		}
		if s := l.Snapshot(); s.Available || s.Stale {
			t.Fatalf("disabled loader should fail open: %+v", s)
		}
	})

	t.Run("modelprofile_active_fallback_and_async_swr", func(t *testing.T) {
		clearCongEnv(t)
		now := time.Now().UTC()
		writeCongFile(t, profRO, congDoc(now.Unix(), nil, map[string]any{
			"Gemini Flash": mkCongPool("Gemini Flash", "flash", "degraded", "switch", nil, ""),
		}))
		restore := modelprofile.SetActiveForTest(modelprofile.Profile{
			Name:               "overlay-test",
			CongestionROPath:   profRO,
			CongestionRWPath:   profRW,
			CongestionAsyncSWR: true,
		})
		defer restore()

		l := DefaultCongestionLoader()
		if l.roPath != profRO || l.rwPath != profRW || !l.asyncSWR {
			t.Fatalf("profile fallback: got ro=%q rw=%q asyncSWR=%v", l.roPath, l.rwPath, l.asyncSWR)
		}
		if s := l.Snapshot(); !s.Available || !s.IsDegraded("flash", "") {
			t.Fatalf("profile-backed snapshot unexpected: %+v", s)
		}

		// Env async SWR override disables async SWR even when profile sets true.
		t.Setenv(EnvCongestionAsyncSWR, "false")
		lSync := DefaultCongestionLoader()
		if lSync.roPath != profRO || lSync.rwPath != profRW || lSync.asyncSWR {
			t.Fatalf("asyncSWR=false override: got ro=%q rw=%q asyncSWR=%v", lSync.roPath, lSync.rwPath, lSync.asyncSWR)
		}
	})

	t.Run("ro_rw_env_overrides_profile", func(t *testing.T) {
		clearCongEnv(t)
		restore := modelprofile.SetActiveForTest(modelprofile.Profile{
			Name:               "overlay-test",
			CongestionROPath:   profRO,
			CongestionRWPath:   profRW,
			CongestionAsyncSWR: false,
		})
		defer restore()

		t.Setenv(EnvCongestionROPath, roPath)
		t.Setenv(EnvCongestionRWPath, rwPath)
		t.Setenv(EnvCongestionAsyncSWR, "true")
		l := DefaultCongestionLoader()
		if l.roPath != roPath || l.rwPath != rwPath || !l.asyncSWR {
			t.Fatalf("ro/rw env override: got ro=%q rw=%q asyncSWR=%v", l.roPath, l.rwPath, l.asyncSWR)
		}
	})

	t.Run("picker_path_single_and_ro_rw_pair_override_all", func(t *testing.T) {
		clearCongEnv(t)
		t.Setenv(EnvCongestionROPath, profRO)
		t.Setenv(EnvCongestionRWPath, profRW)

		t.Setenv(EnvCongestionPickerPath, singlePath)
		if l := DefaultCongestionLoader(); l.roPath != singlePath || l.rwPath != "" || !l.asyncSWR {
			t.Fatalf("picker single override: got ro=%q rw=%q asyncSWR=%v", l.roPath, l.rwPath, l.asyncSWR)
		}

		t.Setenv(EnvCongestionPickerPath, roPath+":"+rwPath)
		t.Setenv(EnvCongestionAsyncSWR, "0")
		if l := DefaultCongestionLoader(); l.roPath != roPath || l.rwPath != rwPath || l.asyncSWR {
			t.Fatalf("picker ro:rw override: got ro=%q rw=%q asyncSWR=%v", l.roPath, l.rwPath, l.asyncSWR)
		}
	})
}
