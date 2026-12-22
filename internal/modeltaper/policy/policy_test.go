package policy

import (
	"encoding/json"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestLookupOrderCoversFull16LatticeAndMatchesRenderFari(t *testing.T) {
	if len(wildcardMasks) != 16 {
		t.Fatalf("expected 16 wildcard masks, got %d", len(wildcardMasks))
	}
	seenMasks := make(map[uint8]bool, 16)
	for _, m := range wildcardMasks {
		if m >= 16 || seenMasks[m] {
			t.Fatalf("invalid or duplicate wildcard mask %04b", m)
		}
		seenMasks[m] = true
	}

	valid := allowedRuleKeys()
	if len(valid) != 2*180 {
		t.Fatalf("expected 360 allowed keys across 2 directions * 180 cubes, got %d", len(valid))
	}

	// Verify lookupOrder matches RenderFari's (wildcardCount asc, lex key asc)
	// ordering for every single one of the 96 states.
	for _, s := range Cases() {
		order := lookupOrder(s)
		if len(order) != 16 {
			t.Fatalf("state %s produced %d lookup keys, want 16", s.Key(), len(order))
		}
		for i, k := range order {
			if !valid[k] {
				t.Fatalf("lookup key %q missing from allowedRuleKeys", k)
			}
			if i > 0 {
				prev := order[i-1]
				wp, wk := strings.Count(prev, "*"), strings.Count(k, "*")
				if wp > wk || (wp == wk && prev >= k) {
					t.Fatalf("lookupOrder for %s out of RenderFari order: %q before %q", s.Key(), prev, k)
				}
			}
		}
	}
}

func assertExact96Equivalence(t *testing.T, exact, compact map[string]Rule) {
	t.Helper()
	valid := allowedRuleKeys()
	for k, r := range compact {
		if !valid[k] {
			t.Fatalf("CompactRules emitted invalid key %q", k)
		}
		if !r.Valid() {
			t.Fatalf("CompactRules emitted invalid rule for %q: %+v", k, r)
		}
	}
	tp := Taper{Rules: compact}
	for _, s := range Cases() {
		want, ok := exact[s.Key()]
		got := tp.Rule(s)
		if !ok {
			if got != (Rule{}) {
				t.Fatalf("state %s absent in exact but matched %+v in compact", s.Key(), got)
			}
			continue
		}
		if got != want {
			t.Fatalf("state %s mismatch: got %+v, want %+v (compact=%v)", s.Key(), got, want, compact)
		}
	}
}

func TestCompactRulesAll16WildcardPatterns(t *testing.T) {
	base := Rule{Action: ActionKeep, Reason: "default keep"}
	special := Rule{Action: ActionStep, Reason: "matched cube"}
	esc := Rule{Action: ActionEscalate, Reason: "always escalate"}

	// Target concrete coordinate used to construct a single-cube rule for each
	// of the 16 wildcard masks in the 2^4 lattice.
	target := State{
		Direction:    "down",
		Category:     "model_tier",
		ContextBin:   "large",
		CacheState:   "cold",
		RemainingBin: "long",
	}

	for _, mask := range wildcardMasks {
		wantKey := formatRuleKey(target.Direction, target.Category, target.ContextBin, target.CacheState, target.RemainingBin, mask)
		exact := make(map[string]Rule, 96)
		for _, s := range Cases() {
			if s.Direction == "up" {
				exact[s.Key()] = esc
				continue
			}
			match := (mask&0b1000 != 0 || s.Category == target.Category) &&
				(mask&0b0100 != 0 || s.ContextBin == target.ContextBin) &&
				(mask&0b0010 != 0 || s.CacheState == target.CacheState) &&
				(mask&0b0001 != 0 || s.RemainingBin == target.RemainingBin)
			if match {
				exact[s.Key()] = special
			} else {
				exact[s.Key()] = base
			}
		}

		compact := CompactRules(exact)
		assertExact96Equivalence(t, exact, compact)

		if got, ok := compact[wantKey]; !ok || got != special {
			t.Fatalf("mask %04b: expected single cube key %q -> %+v, got map %v", mask, wantKey, special, compact)
		}
		// With full 2^4 lattice + strict specificity override, every single-cube
		// pattern over down + constant up collapses to <= 3 rules total!
		wantMax := 3
		if mask == 0b1111 {
			wantMax = 2
		}
		if len(compact) > wantMax {
			t.Fatalf("mask %04b (%s): got %d rules, want <= %d (%v)", mask, wantKey, len(compact), wantMax, compact)
		}

		// Verify Bundle.Index() and RenderFari() accept the compacted rules.
		src, err := RenderFari("mask test", DefaultParams(), compact, nil)
		if err != nil {
			t.Fatalf("mask %04b RenderFari: %v", mask, err)
		}
		b := Bundle{
			Schema: Schema,
			Tapers: map[string]Taper{
				"test-profile": {
					Aliases: []string{"tp"},
					Digest:  Digest(src),
					Source:  src,
					Rules:   compact,
					Params:  DefaultParams(),
				},
			},
		}
		if _, err := b.Index(); err != nil {
			t.Fatalf("mask %04b Bundle.Index: %v", mask, err)
		}
	}
}

func TestCompactRulesProAndSingleLearnedException(t *testing.T) {
	esc := Rule{Action: ActionEscalate, Reason: "upward"}
	coldStep := Rule{Action: ActionStep, Reason: "cold step"}
	warmShortKeep := Rule{Action: ActionKeep, Reason: "warm short keep"}
	warmJump := Rule{Action: ActionSingleJump, Reason: "warm jump"}
	thinkLongJump := Rule{Action: ActionSingleJump, Reason: "think long jump"}
	thinkKeep := Rule{Action: ActionKeep, Reason: "think keep"}

	exact := make(map[string]Rule, 96)
	for _, s := range Cases() {
		switch {
		case s.Direction == "up":
			exact[s.Key()] = esc
		case s.CacheState == "cold":
			exact[s.Key()] = coldStep
		case s.Category == "model_tier" && s.RemainingBin == "short":
			exact[s.Key()] = warmShortKeep
		case s.Category == "model_tier":
			exact[s.Key()] = warmJump
		case s.Category == "thinking_effort" && s.RemainingBin == "long":
			exact[s.Key()] = thinkLongJump
		default:
			exact[s.Key()] = thinkKeep
		}
	}

	compact := CompactRules(exact)
	assertExact96Equivalence(t, exact, compact)
	// Shared cold rule across both categories collapses to down/*/*/cold/* (6 rules total vs 9 in legacy 6/16).
	if _, ok := compact["down/*/*/cold/*"]; !ok {
		t.Fatalf("expected cross-category cube down/*/*/cold/*, got %v", compact)
	}
	if len(compact) > 6 {
		t.Fatalf("expected <= 6 rules, got %d: %v", len(compact), compact)
	}

	// Mutate a single learned exception cell and verify compact stays tiny (<= 7 rules).
	learned := Rule{Action: ActionKeep, Reason: "learned guardrail"}
	exact["down/model_tier/medium/warm/medium"] = learned
	compact2 := CompactRules(exact)
	assertExact96Equivalence(t, exact, compact2)
	if len(compact2) > 7 {
		t.Fatalf("single learned exception blew up compact rules to %d: %v", len(compact2), compact2)
	}
}

func TestCompactRulesFuzzEquivalenceAndDeterminism(t *testing.T) {
	palette := []Rule{
		{Action: ActionStep, Reason: "step"},
		{Action: ActionSingleJump, Reason: "jump"},
		{Action: ActionPreserveKV, Reason: "preserve"},
		{Action: ActionKeep, Reason: "keep"},
	}
	esc := Rule{Action: ActionEscalate, Reason: "escalate"}
	rng := rand.New(rand.NewPCG(42, 1337))

	for trial := range 60 {
		exact := make(map[string]Rule, 96)
		// Mix structured blocks, checkerboards, and random overrides to exercise
		// prime implicants, dominance reduction, cyclic cores, and override folding.
		nColors := 2 + trial%3
		for _, s := range Cases() {
			if s.Direction == "up" {
				if trial%5 == 0 && s.ContextBin == "xlarge" {
					exact[s.Key()] = Rule{Action: ActionEscalate, Reason: "xlarge escalate"}
				} else {
					exact[s.Key()] = esc
				}
				continue
			}
			switch trial % 4 {
			case 0: // Fully random per state
				exact[s.Key()] = palette[rng.IntN(nColors)]
			case 1: // Sparse exceptions over a default
				if rng.IntN(8) == 0 {
					exact[s.Key()] = palette[1+rng.IntN(nColors-1)]
				} else {
					exact[s.Key()] = palette[0]
				}
			case 2: // Checkerboard / parity across dims (cyclic core stress)
				ci := slices.Index(Categories, s.Category)
				xi := slices.Index(ContextBins, s.ContextBin)
				ki := slices.Index(CacheStates, s.CacheState)
				ri := slices.Index(RemainingBins, s.RemainingBin)
				exact[s.Key()] = palette[(ci+xi+ki+ri)%nColors]
			case 3: // Non-legacy axis dependencies (ctx + rem only)
				if s.ContextBin == "large" || s.RemainingBin == "short" {
					exact[s.Key()] = palette[1]
				} else {
					exact[s.Key()] = palette[0]
				}
			}
		}

		c1 := CompactRules(exact)
		assertExact96Equivalence(t, exact, c1)
		if len(c1) > 96 {
			t.Fatalf("trial %d expanded rules beyond 96: %d", trial, len(c1))
		}
		// Must be deterministic across repeated runs.
		c2 := CompactRules(exact)
		if len(c1) != len(c2) {
			t.Fatalf("trial %d nondeterministic size: %d vs %d", trial, len(c1), len(c2))
		}
		for k, v := range c1 {
			if c2[k] != v {
				t.Fatalf("trial %d nondeterministic rule for %q: %+v vs %+v", trial, k, v, c2[k])
			}
		}
		// Also verify ExpandRules round-trip matches exact 100%.
		expanded := (Taper{Rules: c1}).ExpandRules()
		for k, want := range exact {
			if expanded[k] != want {
				t.Fatalf("trial %d ExpandRules mismatch for %q", trial, k)
			}
		}
	}
}

func TestCompactRulesPartialMapSafety(t *testing.T) {
	exact := map[string]Rule{
		"down/model_tier/small/warm/short":  {Action: ActionKeep, Reason: "r1"},
		"down/model_tier/medium/warm/short": {Action: ActionKeep, Reason: "r1"},
		"up/model_tier/small/cold/long":     {Action: ActionEscalate, Reason: "r2"},
	}
	compact := CompactRules(exact)
	assertExact96Equivalence(t, exact, compact)
	if len(compact) != 3 {
		t.Fatalf("partial map should not fabricate rules for missing states, got %v", compact)
	}
}

var renderedParamArmRe = regexp.MustCompile(`^"([^"]+)"\s*->\s*grant\s+"([^"]*)"\s+because\s+"`)

func parseAndEvalRenderedParams(t *testing.T, fariSrc string) (Params, map[string]string) {
	t.Helper()
	lines := strings.Split(fariSrc, "\n")
	inParam := false
	inMatch := false
	seenDefaultDeny := false
	out := DefaultParams()
	evaluated := make(map[string]string)
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "decision param" {
			inParam = true
			continue
		}
		if !inParam {
			continue
		}
		if line == "match key" {
			inMatch = true
			continue
		}
		if line == "end" {
			if inMatch {
				inMatch = false
				continue
			}
			break
		}
		if !inMatch {
			continue
		}
		if strings.HasPrefix(line, "_") && strings.Contains(line, "-> deny") {
			seenDefaultDeny = true
			continue
		}
		if m := renderedParamArmRe.FindStringSubmatch(line); m != nil {
			key, err := strconv.Unquote(`"` + m[1] + `"`)
			if err != nil {
				t.Fatalf("unquote param key %q: %v", m[1], err)
			}
			val, err := strconv.Unquote(`"` + m[2] + `"`)
			if err != nil {
				t.Fatalf("unquote param val %q: %v", m[2], err)
			}
			if _, dup := evaluated[key]; dup {
				t.Fatalf("duplicate rendered param key %q", key)
			}
			evaluated[key] = val
			if err := out.Set(key, val); err != nil {
				t.Fatalf("Params.Set(%q, %q): %v", key, val, err)
			}
		}
	}
	if !seenDefaultDeny {
		t.Fatal("rendered decision param missing wildcard deny arm")
	}
	return out, evaluated
}

func TestCogitoOverlayParamsDefaultsAndLegacyUnmarshalJSON(t *testing.T) {
	def := DefaultParams()
	if err := def.Validate(); err != nil {
		t.Fatalf("DefaultParams().Validate(): %v", err)
	}
	wantOptional := []string{
		"replacement",
		"deliberation_mode",
		"starter_memoria_mode",
		"rework_v2_mode",
		"evidence_critic_mode",
		"starter_prior_weight",
		"rework_v2_checklist_bps",
		"rework_v2_effort_bps",
		"critic_check_bps",
		"max_deliberation_depth",
		"cogito_trust_pubkey_hex",
		"cogito_trust_key_id",
		"cogito_overlay_pin_sha256",
	}
	if !slices.Equal(OptionalParamKeys, wantOptional) {
		t.Fatalf("OptionalParamKeys = %v, want %v", OptionalParamKeys, wantOptional)
	}
	if def.DeliberationMode != ModelModeActive ||
		def.StarterMemoriaMode != ModelModeActive ||
		def.ReworkV2Mode != ModelModeActive ||
		def.EvidenceCriticMode != ModelModeActive ||
		def.StarterPriorWeight != 12 ||
		def.ReworkV2ChecklistBps != 4200 ||
		def.ReworkV2EffortBps != 6800 ||
		def.CriticCheckBps != 4500 ||
		def.MaxDeliberationDepth != 2 ||
		def.CogitoTrustPubkeyHex != "" ||
		def.CogitoTrustKeyID != "" ||
		def.CogitoOverlayPinSHA256 != "" {
		t.Fatalf("unexpected DefaultParams Cogito fields: %+v", def)
	}

	// Legacy JSON missing all 12 new fields must unmarshal with DefaultParams defaults.
	legacyJSON := `{
		"kv_cache_preserved": "bust",
		"taper_model_mode": "shadow",
		"cost_model_mode": "active",
		"start_model_mode": "active",
		"arbiter_mode": "off",
		"min_conf_thinking": 70,
		"min_conf_model": 78,
		"min_conf_escalate": 74,
		"cache_margin_pct": 120,
		"cache_ttl_sec": 600,
		"max_switches_per_gen": 3,
		"min_model_calls": 2,
		"min_steps": 8,
		"switch_cooldown_sec": 45,
		"base_rank": 3,
		"budget_tight_pct": 35,
		"budget_critical_pct": 12,
		"quota_tight_pct": 30,
		"quota_critical_pct": 10,
		"single_jump_on_bust": true,
		"allow_lite_tail": false
	}`
	var parsed Params
	if err := json.Unmarshal([]byte(legacyJSON), &parsed); err != nil {
		t.Fatalf("unmarshal legacy JSON: %v", err)
	}
	if err := parsed.Validate(); err != nil {
		t.Fatalf("legacy unmarshaled Params.Validate(): %v", err)
	}
	if parsed.TaperModelMode != ModelModeShadow || parsed.ArbiterMode != ModelModeOff {
		t.Fatalf("legacy modes overwritten: %+v", parsed)
	}
	if parsed.DeliberationMode != ModelModeActive ||
		parsed.StarterMemoriaMode != ModelModeActive ||
		parsed.ReworkV2Mode != ModelModeActive ||
		parsed.EvidenceCriticMode != ModelModeActive ||
		parsed.StarterPriorWeight != 12 ||
		parsed.ReworkV2ChecklistBps != 4200 ||
		parsed.ReworkV2EffortBps != 6800 ||
		parsed.CriticCheckBps != 4500 ||
		parsed.MaxDeliberationDepth != 2 {
		t.Fatalf("legacy unmarshal did not backfill Cogito defaults: %+v", parsed)
	}

	// Non-default Cogito fields round-trip cleanly through JSON.
	custom := def
	custom.DeliberationMode = ModelModeShadow
	custom.StarterMemoriaMode = ModelModeOff
	custom.ReworkV2Mode = ModelModeShadow
	custom.EvidenceCriticMode = ModelModeOff
	custom.StarterPriorWeight = 20
	custom.ReworkV2ChecklistBps = 3500
	custom.ReworkV2EffortBps = 7200
	custom.CriticCheckBps = 5100
	custom.MaxDeliberationDepth = 1
	custom.CogitoTrustPubkeyHex = strings.Repeat("ab", 32)
	custom.CogitoTrustKeyID = "ops-signer-v1"
	custom.CogitoOverlayPinSHA256 = strings.Repeat("cd", 32)
	rawCustom, err := json.Marshal(custom)
	if err != nil {
		t.Fatalf("marshal custom Params: %v", err)
	}
	var roundTripped Params
	if err := json.Unmarshal(rawCustom, &roundTripped); err != nil {
		t.Fatalf("unmarshal custom Params: %v", err)
	}
	if roundTripped != custom {
		t.Fatalf("JSON round-trip mismatch: got %+v want %+v", roundTripped, custom)
	}
}

func TestCogitoOverlayParamsRenderFariRoundTrip(t *testing.T) {
	rules := map[string]Rule{
		"up/*/*/*/*":   {Action: ActionEscalate, Reason: "upward escalation allowed"},
		"down/*/*/*/*": {Action: ActionKeep, Reason: "hold baseline"},
	}

	// 1. Custom Params with all 12 new fields set, including optional anchors.
	custom := DefaultParams()
	custom.DeliberationMode = ModelModeShadow
	custom.StarterMemoriaMode = ModelModeOff
	custom.ReworkV2Mode = ModelModeShadow
	custom.EvidenceCriticMode = ModelModeActive
	custom.StarterPriorWeight = 18
	custom.ReworkV2ChecklistBps = 3200
	custom.ReworkV2EffortBps = 7500
	custom.CriticCheckBps = 5250
	custom.MaxDeliberationDepth = 1
	custom.CogitoTrustPubkeyHex = strings.Repeat("0f", 32)
	custom.CogitoTrustKeyID = "team-cogito_key.v2"
	custom.CogitoOverlayPinSHA256 = strings.Repeat("9a", 32)

	src, err := RenderFari("Cogito round-trip test", custom, rules, nil)
	if err != nil {
		t.Fatalf("RenderFari(custom): %v", err)
	}
	parsed, evaluated := parseAndEvalRenderedParams(t, src)
	if parsed != custom {
		t.Fatalf("RenderFari round-trip mismatch:\n got: %+v\nwant: %+v", parsed, custom)
	}
	for _, k := range OptionalParamKeys {
		wantV, wantOK := custom.Get(k)
		gotV, gotOK := parsed.Get(k)
		if gotOK != wantOK || gotV != wantV {
			t.Fatalf("Get(%q) mismatch: got (%q, %t) want (%q, %t)", k, gotV, gotOK, wantV, wantOK)
		}
		if k != "replacement" && evaluated[k] != wantV {
			t.Fatalf("evaluated rendered arm %q = %q, want %q", k, evaluated[k], wantV)
		}
	}
	b := Bundle{
		Schema: Schema,
		Tapers: map[string]Taper{
			"default": {
				Digest: Digest(src),
				Source: src,
				Params: parsed,
				Rules:  rules,
			},
		},
	}
	if _, err := b.Index(); err != nil {
		t.Fatalf("Bundle.Index() on rendered Cogito bundle failed: %v", err)
	}

	// 2. DefaultParams omits unset optional strings (replacement, trust anchors) cleanly.
	def := DefaultParams()
	defSrc, err := RenderFari("Default Cogito params", def, rules, nil)
	if err != nil {
		t.Fatalf("RenderFari(default): %v", err)
	}
	for _, omitted := range []string{"replacement", "cogito_trust_pubkey_hex", "cogito_trust_key_id", "cogito_overlay_pin_sha256"} {
		if _, ok := def.Get(omitted); ok {
			t.Fatalf("expected DefaultParams().Get(%q) ok=false", omitted)
		}
		if strings.Contains(defSrc, strconv.Quote(omitted)) {
			t.Fatalf("expected DefaultParams RenderFari to omit %q", omitted)
		}
	}
	defParsed, _ := parseAndEvalRenderedParams(t, defSrc)
	if defParsed != def {
		t.Fatalf("default RenderFari round-trip mismatch: got %+v want %+v", defParsed, def)
	}
}

func TestCogitoOverlayParamsValidateBoundsAndSetNormalization(t *testing.T) {
	pubHex := strings.Repeat("a1", 32)
	pinHex := strings.Repeat("b2", 32)

	// Valid boundary endpoints must pass.
	minBoundary := DefaultParams()
	minBoundary.StarterPriorWeight = 1
	minBoundary.ReworkV2ChecklistBps = 500
	minBoundary.ReworkV2EffortBps = 1000
	minBoundary.CriticCheckBps = 500
	minBoundary.MaxDeliberationDepth = 1
	minBoundary.CogitoTrustPubkeyHex = pubHex
	minBoundary.CogitoTrustKeyID = "key-1.a_b"
	minBoundary.CogitoOverlayPinSHA256 = pinHex
	if err := minBoundary.Validate(); err != nil {
		t.Fatalf("minBoundary.Validate(): %v", err)
	}

	maxBoundary := DefaultParams()
	maxBoundary.StarterPriorWeight = 24
	maxBoundary.ReworkV2ChecklistBps = 9000
	maxBoundary.ReworkV2EffortBps = 9500
	maxBoundary.CriticCheckBps = 9000
	maxBoundary.MaxDeliberationDepth = 2
	maxBoundary.DeliberationMode = ModelModeOff
	maxBoundary.StarterMemoriaMode = ModelModeShadow
	maxBoundary.ReworkV2Mode = ModelModeOff
	maxBoundary.EvidenceCriticMode = ModelModeShadow
	if err := maxBoundary.Validate(); err != nil {
		t.Fatalf("maxBoundary.Validate(): %v", err)
	}

	// Out-of-bounds and malformed trust anchor cases must fail closed.
	invalidCases := []struct {
		name   string
		mutate func(*Params)
	}{
		{"invalid_deliberation_mode", func(p *Params) { p.DeliberationMode = "bogus" }},
		{"empty_starter_memoria_mode", func(p *Params) { p.StarterMemoriaMode = "" }},
		{"invalid_rework_v2_mode", func(p *Params) { p.ReworkV2Mode = "enabled" }},
		{"invalid_evidence_critic_mode", func(p *Params) { p.EvidenceCriticMode = "1" }},
		{"starter_prior_weight_low", func(p *Params) { p.StarterPriorWeight = 0 }},
		{"starter_prior_weight_high", func(p *Params) { p.StarterPriorWeight = 25 }},
		{"rework_checklist_low", func(p *Params) { p.ReworkV2ChecklistBps = 499 }},
		{"rework_checklist_high", func(p *Params) {
			p.ReworkV2ChecklistBps = 9001
			p.ReworkV2EffortBps = 9500
		}},
		{"rework_effort_low", func(p *Params) {
			p.ReworkV2ChecklistBps = 500
			p.ReworkV2EffortBps = 999
		}},
		{"rework_effort_high", func(p *Params) { p.ReworkV2EffortBps = 9501 }},
		{"rework_effort_equal_checklist", func(p *Params) {
			p.ReworkV2ChecklistBps = 5000
			p.ReworkV2EffortBps = 5000
		}},
		{"rework_effort_below_checklist", func(p *Params) {
			p.ReworkV2ChecklistBps = 5000
			p.ReworkV2EffortBps = 4999
		}},
		{"critic_check_low", func(p *Params) { p.CriticCheckBps = 499 }},
		{"critic_check_high", func(p *Params) { p.CriticCheckBps = 9001 }},
		{"deliberation_depth_low", func(p *Params) { p.MaxDeliberationDepth = 0 }},
		{"deliberation_depth_high", func(p *Params) { p.MaxDeliberationDepth = 3 }},
		{"pubkey_too_short", func(p *Params) { p.CogitoTrustPubkeyHex = strings.Repeat("a", 63) }},
		{"pubkey_too_long", func(p *Params) { p.CogitoTrustPubkeyHex = strings.Repeat("a", 65) }},
		{"pubkey_non_hex", func(p *Params) { p.CogitoTrustPubkeyHex = strings.Repeat("g", 64) }},
		{"pin_prefixed", func(p *Params) { p.CogitoOverlayPinSHA256 = "sha256:" + strings.Repeat("a", 57) }},
		{"pin_non_hex", func(p *Params) { p.CogitoOverlayPinSHA256 = strings.Repeat("z", 64) }},
		{"key_id_path_traversal", func(p *Params) { p.CogitoTrustKeyID = "../escape" }},
		{"key_id_double_dot", func(p *Params) { p.CogitoTrustKeyID = "ops..v1" }},
		{"key_id_slash", func(p *Params) { p.CogitoTrustKeyID = "ops/v1" }},
		{"key_id_space", func(p *Params) { p.CogitoTrustKeyID = "ops v1" }},
		{"key_id_leading_dash", func(p *Params) { p.CogitoTrustKeyID = "-ops" }},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			p := DefaultParams()
			tc.mutate(&p)
			if err := p.Validate(); err == nil {
				t.Fatalf("%s: expected Validate() error", tc.name)
			}
			if _, err := RenderFari("invalid", p, nil, nil); err == nil {
				t.Fatalf("%s: expected RenderFari() to reject invalid params", tc.name)
			}
		})
	}

	// Set() canonicalizes uppercase hex and mode strings, and "none" clears anchors.
	p := DefaultParams()
	if err := p.Set("deliberation_mode", "SHADOW"); err != nil || p.DeliberationMode != ModelModeShadow {
		t.Fatalf("Set mode uppercase failed: mode=%q err=%v", p.DeliberationMode, err)
	}
	if err := p.Set("cogito_trust_pubkey_hex", strings.ToUpper(pubHex)); err != nil || p.CogitoTrustPubkeyHex != pubHex {
		t.Fatalf("Set pubkey uppercase normalization failed: got=%q err=%v", p.CogitoTrustPubkeyHex, err)
	}
	if err := p.Set("cogito_overlay_pin_sha256", strings.ToUpper(pinHex)); err != nil || p.CogitoOverlayPinSHA256 != pinHex {
		t.Fatalf("Set pin uppercase normalization failed: got=%q err=%v", p.CogitoOverlayPinSHA256, err)
	}
	if err := p.Set("cogito_trust_pubkey_hex", "none"); err != nil || p.CogitoTrustPubkeyHex != "" {
		t.Fatalf("Set pubkey none clear failed: got=%q err=%v", p.CogitoTrustPubkeyHex, err)
	}
	if err := p.Set("cogito_overlay_pin_sha256", ""); err != nil || p.CogitoOverlayPinSHA256 != "" {
		t.Fatalf("Set pin empty clear failed: got=%q err=%v", p.CogitoOverlayPinSHA256, err)
	}
	if err := p.Set("cogito_trust_key_id", "none"); err != nil || p.CogitoTrustKeyID != "" {
		t.Fatalf("Set key_id none clear failed: got=%q err=%v", p.CogitoTrustKeyID, err)
	}
	if err := p.Set("cogito_trust_pubkey_hex", "bad-hex"); err == nil {
		t.Fatal("expected Set invalid pubkey to fail")
	}
	if err := p.Set("cogito_trust_key_id", "ops/bad"); err == nil {
		t.Fatal("expected Set invalid key_id to fail")
	}
}
