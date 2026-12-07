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

func TestCongestionSanitizeNonFiniteJSON(t *testing.T) {
	input := `{
		"str_nan": "NaN Infinity -Infinity +Infinity",
		"escaped_quote": "inside \"NaN\" and \"-Infinity\" stay",
		"escaped_backslash_end": "trail \\",
		"bare_nan": NaN,
		"odd_slashes": "keep \\\" Infinity",
		"bare_inf": Infinity,
		"bare_neg_inf": -Infinity,
		"bare_pos_inf": +Infinity,
		"arr": [NaN,Infinity,-Infinity,+Infinity],
		"compact":NaN,
		"Infinity": "key_preserved"
	}`

	sanitized := sanitizeJSONNonFinite([]byte(input))
	var parsed map[string]any
	if err := json.Unmarshal(sanitized, &parsed); err != nil {
		t.Fatalf("json.Unmarshal failed after sanitization: %v\nsanitized=%s", err, string(sanitized))
	}

	if got := parsed["str_nan"]; got != "NaN Infinity -Infinity +Infinity" {
		t.Fatalf("str_nan mutated: %v", got)
	}
	if got := parsed["escaped_quote"]; got != `inside "NaN" and "-Infinity" stay` {
		t.Fatalf("escaped_quote mutated: %v", got)
	}
	if got := parsed["escaped_backslash_end"]; got != `trail \` {
		t.Fatalf("escaped_backslash_end mutated: %v", got)
	}
	if got := parsed["odd_slashes"]; got != `keep \" Infinity` {
		t.Fatalf("odd_slashes mutated: %v", got)
	}
	for _, k := range []string{"bare_nan", "bare_inf", "bare_neg_inf", "bare_pos_inf", "compact"} {
		if parsed[k] != nil {
			t.Fatalf("%s expected nil (null), got %#v", k, parsed[k])
		}
	}
	arr, ok := parsed["arr"].([]any)
	if !ok || len(arr) != 4 {
		t.Fatalf("arr unexpected: %#v", parsed["arr"])
	}
	for i, v := range arr {
		if v != nil {
			t.Fatalf("arr[%d] expected nil, got %#v", i, v)
		}
	}
	if got := parsed["Infinity"]; got != "key_preserved" {
		t.Fatalf("Infinity key expected key_preserved, got %v", got)
	}
}

func TestCongestionCacheHitAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "picker.json")

	now := time.Unix(1796656500, 0).UTC()
	payload1 := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-fast": {"name": "pool-fast", "enum_short": "MODEL_TEST_FAST", "bucket": "fast", "reroll_mode": "healthy"}}}`, now.Add(-2*time.Minute).Unix())
	if err := os.WriteFile(primaryPath, []byte(payload1), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	st1, err := os.Stat(primaryPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	loader := NewCongestionLoader(primaryPath, "")
	loader.nowFn = func() time.Time { return now }

	snap1 := loader.Snapshot()
	if !snap1.Available || snap1.Stale {
		t.Fatalf("expected fresh available snapshot, got %+v", snap1)
	}
	if snap1.IsDegraded("MODEL_TEST_FAST", "") {
		t.Fatalf("expected MODEL_TEST_FAST healthy on initial read")
	}

	// Overwrite with identical byte length AND restore exact mtime -> cache hit must return old state.
	payloadSameLen := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-fast": {"name": "pool-fast", "enum_short": "MODEL_TEST_FAST", "bucket": "degraded", "reroll_mode": "fast"}}}`, now.Add(-2*time.Minute).Unix())
	diff := len(payloadSameLen) - len(payload1)
	if diff > 0 {
		payloadSameLen = strings.Replace(payloadSameLen, `"pool-fast": {`, `"pool-fast":{`, 1)
		for len(payloadSameLen) > len(payload1) {
			payloadSameLen = strings.Replace(payloadSameLen, ": ", ":", 1)
		}
	}
	for len(payloadSameLen) < len(payload1) {
		payloadSameLen += " "
	}
	if len(payloadSameLen) != len(payload1) {
		t.Fatalf("test setup length mismatch: %d vs %d", len(payloadSameLen), len(payload1))
	}
	if err := os.WriteFile(primaryPath, []byte(payloadSameLen), 0o600); err != nil {
		t.Fatalf("WriteFile same len: %v", err)
	}
	if err := os.Chtimes(primaryPath, st1.ModTime(), st1.ModTime()); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	snapHit := loader.Snapshot()
	if snapHit.IsDegraded("MODEL_TEST_FAST", "") {
		t.Fatalf("expected cache hit returning previous healthy state when (mtime_ns, size) unchanged")
	}

	// Bump mtime (keeping same size) -> must invalidate cache and observe degraded.
	nextMtime := st1.ModTime().Add(2 * time.Second)
	if err := os.Chtimes(primaryPath, nextMtime, nextMtime); err != nil {
		t.Fatalf("Chtimes bump: %v", err)
	}
	snapMtimeMiss := loader.Snapshot()
	if !snapMtimeMiss.IsDegraded("MODEL_TEST_FAST", "") {
		t.Fatalf("expected cache invalidation on mtime change")
	}

	// Change size (restoring old mtime) -> must invalidate cache.
	payloadDiffSize := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-fast": {"name": "pool-fast", "enum_short": "MODEL_TEST_FAST", "bucket": "fast", "reroll_mode": "healthy"}}}   `, now.Add(-1*time.Minute).Unix())
	if err := os.WriteFile(primaryPath, []byte(payloadDiffSize), 0o600); err != nil {
		t.Fatalf("WriteFile diff size: %v", err)
	}
	if err := os.Chtimes(primaryPath, nextMtime, nextMtime); err != nil {
		t.Fatalf("Chtimes restore: %v", err)
	}
	snapSizeMiss := loader.Snapshot()
	if snapSizeMiss.IsDegraded("MODEL_TEST_FAST", "") {
		t.Fatalf("expected cache invalidation on size change")
	}

	// Advance clock past 15m without modifying file -> cached snapshot becomes stale & fails open.
	now = now.Add(20 * time.Minute)
	snapStale := loader.Snapshot()
	if !snapStale.Available || !snapStale.Stale {
		t.Fatalf("expected Available=true Stale=true after clock advance, got %+v", snapStale)
	}
	if len(snapStale.Pools) != 0 {
		t.Fatalf("expected empty Pools when stale, got %d", len(snapStale.Pools))
	}
	if _, ok := snapStale.Lookup("MODEL_TEST_FAST", ""); ok {
		t.Fatalf("expected Lookup false when stale")
	}

	// Concurrent reads under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = loader.Snapshot()
		}()
	}
	wg.Wait()
}

func TestCongestionPrimaryFallbackFreshnessAndStale(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "primary_picker.json")
	fallbackPath := filepath.Join(dir, "fallback_picker.json")

	now := time.Unix(1796656500, 0).UTC()
	loader := NewCongestionLoader(primaryPath, fallbackPath)
	loader.nowFn = func() time.Time { return now }

	// 1. Neither exists -> fail open Available=false.
	if s := loader.Snapshot(); s.Available || s.Stale || s.Penalty("MODEL_TEST_HYDROGEN_HIGH", "") != 0 || s.IsDegraded("MODEL_TEST_HYDROGEN_HIGH", "") || s.PoolOverlap("MODEL_TEST_HYDROGEN_HIGH", "", "MODEL_TEST_HYDROGEN_HIGH", "") != 0 {
		t.Fatalf("expected fail-open Available=false when both missing, got %+v", s)
	}

	// 2. Primary corrupt JSON, fallback fresh with float generated_at -> fallback wins.
	if err := os.WriteFile(primaryPath, []byte(`{not valid json`), 0o600); err != nil {
		t.Fatalf("write primary: %v", err)
	}
	fallbackFresh := fmt.Sprintf(`{"generated_at": %d.5, "pools": {"pool-frontier": {"name": "pool-frontier", "enum_short": "MODEL_TEST_FRONTIER", "bucket": "degraded", "reroll_mode": "switch"}}}`, now.Add(-3*time.Minute).Unix())
	if err := os.WriteFile(fallbackPath, []byte(fallbackFresh), 0o600); err != nil {
		t.Fatalf("write fallback: %v", err)
	}
	s := loader.Snapshot()
	if !s.Available || s.Stale || s.SourcePath != fallbackPath {
		t.Fatalf("expected fresh fallback snapshot, got %+v", s)
	}
	if s.GeneratedAt.Nanosecond() != 500000000 {
		t.Fatalf("expected fractional generated_at 500ms, got %v", s.GeneratedAt)
	}
	if !s.IsDegraded("MODEL_TEST_FRONTIER", "") {
		t.Fatalf("expected MODEL_TEST_FRONTIER degraded from fallback")
	}

	// 3. Primary stale (20m), fallback fresh (2m) -> fallback wins.
	primaryStale := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-primary": {"name": "pool-primary", "enum_short": "MODEL_TEST_FRONTIER", "bucket": "fast", "reroll_mode": "healthy"}}}`, now.Add(-20*time.Minute).Unix())
	if err := os.WriteFile(primaryPath, []byte(primaryStale), 0o600); err != nil {
		t.Fatalf("write primary stale: %v", err)
	}
	s = loader.Snapshot()
	if !s.Available || s.Stale || s.SourcePath != fallbackPath {
		t.Fatalf("expected fallback when primary is stale, got %+v", s)
	}

	// 4. Both stale: primary is 18m old, fallback is 16m old -> picks fallback (freshest), returns Stale=true, no pools populated.
	fallbackOlderStale := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-frontier": {"name": "pool-frontier", "enum_short": "MODEL_TEST_FRONTIER", "bucket": "degraded", "reroll_mode": "switch"}}}`, now.Add(-16*time.Minute).Unix())
	if err := os.WriteFile(fallbackPath, []byte(fallbackOlderStale), 0o600); err != nil {
		t.Fatalf("write fallback stale: %v", err)
	}
	primaryLessStale := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-primary": {"name": "pool-primary", "enum_short": "MODEL_TEST_FRONTIER", "bucket": "fast", "reroll_mode": "healthy"}}}`, now.Add(-18*time.Minute).Unix())
	if err := os.WriteFile(primaryPath, []byte(primaryLessStale), 0o600); err != nil {
		t.Fatalf("write primary stale 2: %v", err)
	}
	s = loader.Snapshot()
	if !s.Available || !s.Stale || s.SourcePath != fallbackPath {
		t.Fatalf("expected freshest stale snapshot from fallbackPath, got %+v", s)
	}
	if len(s.Pools) != 0 || len(s.ByEnum) != 0 || len(s.ByLabel) != 0 {
		t.Fatalf("expected empty maps on stale snapshot, got pools=%d", len(s.Pools))
	}
	if s.IsDegraded("MODEL_TEST_FRONTIER", "") || s.Penalty("MODEL_TEST_FRONTIER", "") != 0 || s.PoolOverlap("MODEL_TEST_FRONTIER", "", "MODEL_TEST_FRONTIER", "") != 0 {
		t.Fatalf("expected stale snapshot methods to fail open")
	}

	// 5. Primary fresh (5m) takes precedence over fallback even if fallback is newer (1m).
	primaryFresh := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-primary": {"name": "pool-primary", "enum_short": "MODEL_TEST_FRONTIER", "bucket": "fast", "reroll_mode": "healthy"}}}`, now.Add(-5*time.Minute).Unix())
	fallbackNewer := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-frontier": {"name": "pool-frontier", "enum_short": "MODEL_TEST_FRONTIER", "bucket": "degraded", "reroll_mode": "switch"}}}`, now.Add(-1*time.Minute).Unix())
	if err := os.WriteFile(primaryPath, []byte(primaryFresh), 0o600); err != nil {
		t.Fatalf("write primary fresh: %v", err)
	}
	if err := os.WriteFile(fallbackPath, []byte(fallbackNewer), 0o600); err != nil {
		t.Fatalf("write fallback newer: %v", err)
	}
	s = loader.Snapshot()
	if !s.Available || s.Stale || s.SourcePath != primaryPath || s.IsDegraded("MODEL_TEST_FRONTIER", "") {
		t.Fatalf("expected fresh primary to win without reading fallback, got %+v", s)
	}

	// 6. Missing or null generated_at fails open.
	if err := os.WriteFile(primaryPath, []byte(`{"generated_at": null, "pools": {}}`), 0o600); err != nil {
		t.Fatalf("write primary null gen: %v", err)
	}
	if err := os.Remove(fallbackPath); err != nil {
		t.Fatalf("remove fallback: %v", err)
	}
	if s := loader.Snapshot(); s.Available {
		t.Fatalf("expected Available=false when generated_at is null, got %+v", s)
	}

	// 7. Nil loader fails open cleanly.
	var nilLoader *CongestionLoader
	if s := nilLoader.Snapshot(); s.Available || s.Stale {
		t.Fatalf("expected nil loader Snapshot() to fail open, got %+v", s)
	}
}

func TestCongestionOversizedFailOpen(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "picker.json")
	now := time.Unix(1796656500, 0).UTC()

	base := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-fast": {"name": "pool-fast", "enum_short": "MODEL_TEST_FAST", "bucket": "fast", "reroll_mode": "healthy"}}}`, now.Unix())
	// Exactly MaxCongestionPickerBytes must succeed.
	exact := base + strings.Repeat(" ", MaxCongestionPickerBytes-len(base))
	if err := os.WriteFile(primaryPath, []byte(exact), 0o600); err != nil {
		t.Fatalf("write exact: %v", err)
	}
	loader := NewCongestionLoader(primaryPath, "")
	loader.nowFn = func() time.Time { return now }
	if s := loader.Snapshot(); !s.Available || s.Stale {
		t.Fatalf("expected snapshot at exact MaxCongestionPickerBytes to succeed, got %+v", s)
	}

	// MaxCongestionPickerBytes + 1 must fail open.
	oversized := exact + " "
	if err := os.WriteFile(primaryPath, []byte(oversized), 0o600); err != nil {
		t.Fatalf("write oversized: %v", err)
	}
	if s := loader.Snapshot(); s.Available {
		t.Fatalf("expected oversized (>%d bytes) picker.json to fail open Available=false, got %+v", MaxCongestionPickerBytes, s)
	}
}

func TestCongestionServingPoolEquivalenceAndRecipeAsIs(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "picker.json")
	now := time.Unix(1796656500, 0).UTC()

	// Transitive connected component: Zebra <-> Middle <-> Alpha (skipping empty strings).
	// Single-node pools use normalized recipe_used verbatim without suffix stripping.
	// Single-node Plain Pool has no recipe_used and uses normalized pool name.
	payload := fmt.Sprintf(`{
		"generated_at": %d,
		"pools": {
			"Zebra Pool": {
				"name": "Zebra Pool",
				"enum_short": "MODEL_TEST_ZEBRA",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"shared_pool_models": ["", "Zebra Pool", "Middle Pool"],
				"recipe_used": "recipes/zebra"
			},
			"Middle Pool": {
				"name": "Middle Pool",
				"enum_short": "MODEL_TEST_MIDDLE",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"shared_pool_models": ["Middle Pool", "Alpha Pool", "  "],
				"recipe_used": "recipes/middle"
			},
			"Alpha Pool": {
				"name": "Alpha Pool",
				"enum_short": "MODEL_TEST_ALPHA",
				"bucket": "degraded",
				"reroll_mode": "healthy",
				"shared_pool_models": ["Alpha Pool"],
				"recipe_used": "recipes/alpha"
			},
			"Recipe Variant": {
				"name": "Recipe Variant",
				"enum_short": "MODEL_TEST_RECIPE_VARIANT",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"shared_pool_models": ["Recipe Variant"],
				"recipe_used": "recipes/pool-alpha-variant"
			},
			"Recipe Primary": {
				"name": "Recipe Primary",
				"enum_short": "MODEL_TEST_RECIPE_PRIMARY",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"shared_pool_models": [],
				"recipe_used": "recipes/pool-alpha"
			},
			"Recipe Mirror": {
				"name": "Recipe Mirror",
				"enum_short": "MODEL_TEST_RECIPE_MIRROR",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"shared_pool_models": [],
				"recipe_used": "  RECIPES/POOL-ALPHA  "
			},
			"Plain Pool": {
				"name": "Plain Pool",
				"enum_short": "MODEL_TEST_PLAIN",
				"bucket": "slow",
				"reroll_mode": "switch",
				"shared_pool_models": [""],
				"recipe_used": ""
			}
		}
	}`, now.Unix())
	if err := os.WriteFile(primaryPath, []byte(payload), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	loader := NewCongestionLoader(primaryPath, "")
	loader.nowFn = func() time.Time { return now }
	snap := loader.Snapshot()
	if !snap.Available {
		t.Fatalf("expected snapshot available")
	}

	for _, enum := range []string{"MODEL_TEST_ZEBRA", "MODEL_TEST_MIDDLE", "MODEL_TEST_ALPHA"} {
		p, ok := snap.Lookup(enum, "")
		if !ok {
			t.Fatalf("missing %s", enum)
		}
		if p.ServingPool != "alpha pool" {
			t.Fatalf("%s ServingPool = %q, want %q", enum, p.ServingPool, "alpha pool")
		}
	}
	if ov := snap.PoolOverlap("MODEL_TEST_ZEBRA", "", "MODEL_TEST_ALPHA", ""); ov != 1.0 {
		t.Fatalf("expected 1.0 overlap across transitive shared_pool_models component, got %v", ov)
	}

	// MODEL_TEST_ALPHA has bucket="degraded" -> DegradedArmShare=1.0; MODEL_TEST_ZEBRA has bucket="fast" -> 0.0.
	if !snap.IsDegraded("MODEL_TEST_ALPHA", "") || snap.IsDegraded("MODEL_TEST_ZEBRA", "") {
		t.Fatalf("unexpected non-composite degraded states")
	}

	// Normalized recipe_used is used verbatim with no suffix stripping.
	pVar, ok := snap.Lookup("MODEL_TEST_RECIPE_VARIANT", "")
	if !ok || pVar.ServingPool != "recipes/pool-alpha-variant" {
		t.Fatalf("expected verbatim recipe_used ServingPool for MODEL_TEST_RECIPE_VARIANT, got %+v (ok=%v)", pVar, ok)
	}
	if ov := snap.PoolOverlap("MODEL_TEST_RECIPE_VARIANT", "", "MODEL_TEST_RECIPE_PRIMARY", ""); ov != 0.0 {
		t.Fatalf("expected distinct recipe_used overlap 0.0 between variant and primary, got %v", ov)
	}
	if ov := snap.PoolOverlap("MODEL_TEST_RECIPE_PRIMARY", "", "MODEL_TEST_RECIPE_MIRROR", ""); ov != 1.0 {
		t.Fatalf("expected normalized recipe-matched overlap 1.0 between primary and mirror, got %v", ov)
	}

	pPlain, ok := snap.Lookup("MODEL_TEST_PLAIN", "")
	if !ok || pPlain.ServingPool != "plain pool" || pPlain.DegradedArmShare != 1.0 {
		t.Fatalf("expected plain pool fallback & reroll_mode=switch degraded=1.0, got %+v", pPlain)
	}
}

func TestCongestionCompositeArmsAndOverlap(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "picker.json")
	now := time.Unix(1796656500, 0).UTC()

	payload := fmt.Sprintf(`{
		"generated_at": %d,
		"dropdown_label_map": {
			"auto": "Auto Router",
			"gemini 4 neon (xhigh)": "Gemini 4 Neon (High)",
			"gemini 4 hydrogen (xhigh)": "Gemini 4 Hydrogen (High)"
		},
		"raw_model_map": {
			"auto": "pool-frontier-alias"
		},
		"pools": {
			"Gemini 4 Neon (High)": {
				"name": "Gemini 4 Neon (High)",
				"enum_short": "MODEL_TEST_NEON_HIGH",
				"bucket": "degraded",
				"reroll_mode": "switch",
				"is_composite": false,
				"shared_pool_models": ["Gemini 4 Neon (High)", "pool-frontier-alias"],
				"recipe_used": "recipes/pool-frontier"
			},
			"pool-frontier-alias": {
				"name": "pool-frontier-alias",
				"enum_short": "MODEL_TEST_FRONTIER_ALIAS",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": false,
				"shared_pool_models": ["Gemini 4 Neon (High)", "pool-frontier-alias"],
				"recipe_used": "recipes/pool-frontier"
			},
			"Gemini 4 Hydrogen (High)": {
				"name": "Gemini 4 Hydrogen (High)",
				"enum_short": "MODEL_TEST_HYDROGEN_HIGH",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": false,
				"shared_pool_models": ["Gemini 4 Hydrogen (High)", "pool-fast-arm-a", "pool-fast-arm-b"],
				"recipe_used": "recipes/pool-fast"
			},
			"pool-fast-arm-a": {
				"name": "pool-fast-arm-a",
				"enum_short": "MODEL_TEST_HYDROGEN_HIGH",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": false,
				"is_sub_arm": true,
				"shared_pool_models": ["Gemini 4 Hydrogen (High)", "pool-fast-arm-a", "pool-fast-arm-b"],
				"recipe_used": "recipes/pool-fast"
			},
			"pool-fast-arm-b": {
				"name": "pool-fast-arm-b",
				"enum_short": "MODEL_TEST_FAST_SHADOW",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": false,
				"shared_pool_models": ["Gemini 4 Hydrogen (High)", "pool-fast-arm-a", "pool-fast-arm-b"],
				"recipe_used": "recipes/pool-fast"
			},
			"Composite Fast": {
				"name": "Composite Fast",
				"enum_short": "MODEL_TEST_COMPOSITE_FAST",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": true,
				"arms": [
					{"name": "pool-fast-arm-a", "share_pct": 70.0, "bucket": "fast"},
					{"name": "pool-fast-arm-b", "share_pct": 30.0, "bucket": "fast"}
				]
			},
			"Composite Blend": {
				"name": "Composite Blend",
				"enum_short": "MODEL_TEST_COMPOSITE_BLEND",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": true,
				"arms": [
					{"name": "Gemini 4 Neon (High)", "share_pct": 70.0, "bucket": "degraded"},
					{"name": "Gemini 4 Hydrogen (High)", "share_pct": 30.0, "bucket": "fast"}
				]
			},
			"Auto Router": {
				"name": "Auto Router",
				"enum_short": "auto",
				"bucket": "fast",
				"reroll_mode": "healthy",
				"is_composite": true,
				"arms": [
					{"name": "pool-frontier-alias", "weight": 0.60, "bucket": "degraded"},
					{"name": "Unlisted Fallback Pool", "pool": "custom-pool", "weight": 0.40, "bucket": "fast"}
				]
			}
		}
	}`, now.Unix())
	if err := os.WriteFile(primaryPath, []byte(payload), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	loader := NewCongestionLoader(primaryPath, "")
	loader.nowFn = func() time.Time { return now }
	snap := loader.Snapshot()
	if !snap.Available {
		t.Fatalf("expected snapshot available")
	}

	// ByEnum collision for MODEL_TEST_HYDROGEN_HIGH must deterministically prefer non-sub-arm "Gemini 4 Hydrogen (High)".
	pHydro, ok := snap.Lookup("model_test_hydrogen_high", "")
	if !ok || pHydro.Name != "Gemini 4 Hydrogen (High)" {
		t.Fatalf("expected MODEL_TEST_HYDROGEN_HIGH to resolve deterministically to Gemini 4 Hydrogen (High), got %+v (ok=%v)", pHydro, ok)
	}

	// Generic ByEnum stores exact uppercased enum_short without fabricating prefix variants.
	if _, ok := snap.ByEnum["AUTO"]; !ok {
		t.Fatalf("expected exact uppercased enum_short AUTO in ByEnum")
	}
	if _, ok := snap.ByEnum["MODEL_TEST_HYDROGEN_HIGH"]; !ok {
		t.Fatalf("expected exact uppercased MODEL_TEST_HYDROGEN_HIGH in ByEnum")
	}

	// Composite Fast arms (70% + 30%) both map to "gemini 4 hydrogen (high)" -> overlap with MODEL_TEST_HYDROGEN_HIGH = 1.0.
	pCompFast, ok := snap.Lookup("MODEL_TEST_COMPOSITE_FAST", "")
	if !ok || pCompFast.DegradedArmShare != 0 || math.Abs(pCompFast.ArmWeights["gemini 4 hydrogen (high)"]-1.0) > 1e-9 {
		t.Fatalf("unexpected Composite Fast resolution: %+v", pCompFast)
	}
	if ov := snap.PoolOverlap("MODEL_TEST_COMPOSITE_FAST", "", "MODEL_TEST_HYDROGEN_HIGH", ""); math.Abs(ov-1.0) > 1e-9 {
		t.Fatalf("expected Composite Fast / Hydrogen overlap 1.0, got %v", ov)
	}

	// Composite Blend: 0.70 degraded Neon + 0.30 fast Hydrogen.
	if !snap.IsDegraded("MODEL_TEST_COMPOSITE_BLEND", "") {
		t.Fatalf("expected Composite Blend degraded (0.70 >= 0.50)")
	}
	if ov := snap.PoolOverlap("MODEL_TEST_COMPOSITE_BLEND", "", "MODEL_UNKNOWN", "Gemini 4 Neon (XHigh)"); math.Abs(ov-0.70) > 1e-9 {
		t.Fatalf("expected Composite Blend / Neon overlap 0.70, got %v", ov)
	}
	if ov := snap.PoolOverlap("MODEL_TEST_COMPOSITE_BLEND", "", "MODEL_UNKNOWN", "Gemini 4 Hydrogen (XHigh)"); math.Abs(ov-0.30) > 1e-9 {
		t.Fatalf("expected Composite Blend / Hydrogen overlap 0.30, got %v", ov)
	}

	// dropdown_label_map must win over raw_model_map for "auto" (resolving to composite Auto Router, not single arm).
	pAuto, ok := snap.Lookup("auto", "")
	if !ok || !pAuto.IsComposite || math.Abs(pAuto.DegradedArmShare-0.60) > 1e-9 {
		t.Fatalf("expected auto to resolve to composite Auto Router (0.60 degraded), got %+v", pAuto)
	}
	if math.Abs(pAuto.ArmWeights["custom-pool"]-0.40) > 1e-9 {
		t.Fatalf("expected unlisted arm to map to normalized arm.pool 'custom-pool' at 0.40, got %+v", pAuto.ArmWeights)
	}
}

func TestCongestion3PNullSafeAndPenalty(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "picker.json")
	now := time.Unix(1796656500, 0).UTC()

	payload := fmt.Sprintf(`{
		"generated_at": %d,
		"pools": {
			"Claude Opus 5.5 (High)": {
				"name": "Claude Opus 5.5 (High)",
				"enum_short": "MODEL_TEST_OPUS_HIGH",
				"is_3p": true,
				"is_composite": false,
				"bucket": "fast",
				"reroll_mode": "healthy",
				"wait_mean_s": null,
				"stall_pct": NaN,
				"turn_mean_s": 6.60,
				"err_pct": 0.0,
				"eff_pct": 91.6
			},
			"Claude Sonnet 5.5 (High)": {
				"name": "Claude Sonnet 5.5 (High)",
				"enum_short": "MODEL_TEST_SONNET_HIGH",
				"is_3p": true,
				"is_composite": false,
				"bucket": "fast",
				"reroll_mode": "healthy",
				"wait_mean_s": null,
				"stall_pct": null,
				"turn_mean_s": 60.0,
				"err_pct": 10.0
			},
			"Gemini 4 Hydrogen (High)": {
				"name": "Gemini 4 Hydrogen (High)",
				"enum_short": "MODEL_TEST_HYDROGEN_HIGH",
				"is_3p": false,
				"is_composite": false,
				"bucket": "fast",
				"reroll_mode": "healthy",
				"wait_mean_s": 0.58,
				"stall_pct": 9.3,
				"turn_mean_s": 4.63,
				"err_pct": 200.0
			},
			"Gemini 4 Neon (High)": {
				"name": "Gemini 4 Neon (High)",
				"enum_short": "MODEL_TEST_NEON_HIGH",
				"is_3p": false,
				"is_composite": false,
				"bucket": "degraded",
				"reroll_mode": "switch",
				"wait_mean_s": 2.3,
				"stall_pct": 35.0,
				"turn_mean_s": 13.5,
				"err_pct": 5.0
			}
		}
	}`, now.Unix())
	if err := os.WriteFile(primaryPath, []byte(payload), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	loader := NewCongestionLoader(primaryPath, "")
	loader.nowFn = func() time.Time { return now }
	snap := loader.Snapshot()
	if !snap.Available {
		t.Fatalf("expected snapshot available")
	}

	opus, ok := snap.Lookup("MODEL_TEST_OPUS_HIGH", "")
	if !ok {
		t.Fatalf("missing MODEL_TEST_OPUS_HIGH")
	}
	if opus.WaitMeanS != nil || opus.StallPct != nil {
		t.Fatalf("3P null/NaN wait_mean_s and stall_pct must remain nil, got wait=%v stall=%v", opus.WaitMeanS, opus.StallPct)
	}
	if snap.IsDegraded("MODEL_TEST_OPUS_HIGH", "") || opus.DegradedArmShare != 0 {
		t.Fatalf("3P null wait/stall must never coerce to degraded")
	}
	if got := snap.Penalty("MODEL_TEST_OPUS_HIGH", ""); math.Abs(got-0.066) > 1e-9 {
		t.Fatalf("MODEL_TEST_OPUS_HIGH penalty = %v, want 0.066", got)
	}

	// Sonnet (3P): err_pct 10 -> 0.10 + capped turn tie-break min(60/100, 0.25) = 0.25 => 0.35.
	if got := snap.Penalty("MODEL_TEST_SONNET_HIGH", ""); math.Abs(got-0.35) > 1e-9 {
		t.Fatalf("MODEL_TEST_SONNET_HIGH penalty = %v, want 0.35", got)
	}

	// Hydrogen (1P): turn_mean_s ignored, err_pct=200 clamped to 1.0 => 1.0.
	if got := snap.Penalty("MODEL_TEST_HYDROGEN_HIGH", ""); math.Abs(got-1.0) > 1e-9 {
		t.Fatalf("MODEL_TEST_HYDROGEN_HIGH penalty = %v, want 1.0", got)
	}

	// Neon (1P degraded): 1.0*1.5 + 0.05 = 1.55.
	if got := snap.Penalty("MODEL_TEST_NEON_HIGH", ""); math.Abs(got-1.55) > 1e-9 {
		t.Fatalf("MODEL_TEST_NEON_HIGH penalty = %v, want 1.55", got)
	}
}

func TestCongestionDefaultLoaderOptInOnly(t *testing.T) {
	dir := t.TempDir()
	custom := filepath.Join(dir, "custom.json")
	t.Setenv(EnvCongestionPickerPath, "  "+custom+"  ")
	l := DefaultCongestionLoader()
	if l.primaryPath != custom || l.fallbackPath != "" {
		t.Fatalf("expected env override primaryPath=%q fallbackPath=\"\", got primary=%q fallback=%q", custom, l.primaryPath, l.fallbackPath)
	}
	now := time.Unix(1796656500, 0).UTC()
	l.nowFn = func() time.Time { return now }
	payload := fmt.Sprintf(`{"generated_at": %d, "pools": {"pool-fast": {"name": "pool-fast", "enum_short": "MODEL_TEST_FAST", "bucket": "fast", "reroll_mode": "healthy"}}}`, now.Unix())
	if err := os.WriteFile(custom, []byte(payload), 0o600); err != nil {
		t.Fatalf("write custom: %v", err)
	}
	if s := l.Snapshot(); !s.Available || s.Stale || s.SourcePath != custom {
		t.Fatalf("expected opt-in env snapshot available, got %+v", s)
	}

	// Unset / empty env must NOT fall back to any hardcoded disk path and must
	// perform zero filesystem syscalls (verified by asserting nowFn is never called).
	t.Setenv(EnvCongestionPickerPath, "   ")
	lDef := DefaultCongestionLoader()
	if lDef.primaryPath != "" || lDef.fallbackPath != "" {
		t.Fatalf("expected empty paths when env unset, got primary=%q fallback=%q", lDef.primaryPath, lDef.fallbackPath)
	}
	lDef.nowFn = func() time.Time {
		t.Fatalf("Snapshot() should short-circuit before calling nowFn or syscalls when both paths are empty")
		return time.Time{}
	}
	if s := lDef.Snapshot(); s.Available || s.Stale || s.SourcePath != "" {
		t.Fatalf("expected Available=false when env unset, got %+v", s)
	}
}
