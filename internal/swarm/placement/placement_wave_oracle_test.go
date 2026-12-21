package placement

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const placementWaveOraclePath = "testdata/placement_wave_oracle.json"

type placementWaveOracleFixture struct {
	Version          int                     `json:"version"`
	TierStrings      []tierStringOracleCase  `json:"tier_strings"`
	TierRanks        []tierRankOracleCase    `json:"tier_ranks"`
	QuotaClasses     []stringStringOracle    `json:"quota_classes"`
	AnnealingModes   []stringStringOracle    `json:"annealing_modes"`
	LiteCascade      []stringBoolOracle      `json:"lite_cascade"`
	StrictPin        []strictPinOracleCase   `json:"strict_pin"`
	CrossFamily      []crossFamilyOracleCase `json:"cross_family"`
	LocalPressure    []pressureOracleCase    `json:"local_pressure"`
	NormalizePolicy  []stringStringOracle    `json:"normalize_policy"`
	ResolvePolicy    []resolvePolicyOracle   `json:"resolve_policy"`
	CandidateHealthy []candidateHealthOracle `json:"candidate_healthy"`
}

type encodedOracleText struct {
	Text    string `json:"text,omitempty"`
	TextB64 string `json:"text_b64,omitempty"`
}

func encodeOracleText(s string) encodedOracleText {
	if utf8.ValidString(s) {
		return encodedOracleText{Text: s}
	}
	return encodedOracleText{TextB64: base64.StdEncoding.EncodeToString([]byte(s))}
}

func (e encodedOracleText) decode(t *testing.T) string {
	t.Helper()
	if e.TextB64 != "" {
		b, err := base64.StdEncoding.DecodeString(e.TextB64)
		if err != nil {
			t.Fatalf("decode text_b64 %q: %v", e.TextB64, err)
		}
		return string(b)
	}
	return e.Text
}

type tierStringOracleCase struct {
	encodedOracleText
	WantRank   int    `json:"want_rank"`
	WantWeight uint64 `json:"want_weight"`
}

type tierRankOracleCase struct {
	Rank          int64  `json:"rank"`
	WantClampRank int    `json:"want_clamp_rank"`
	WantTier      string `json:"want_tier"`
}

type stringStringOracle struct {
	encodedOracleText
	Want string `json:"want"`
}

type stringBoolOracle struct {
	encodedOracleText
	Want bool `json:"want"`
}

type strictPinOracleCase struct {
	encodedOracleText
	IsAuto         bool `json:"is_auto"`
	StrictPin      bool `json:"strict_pin"`
	AllowSpillover bool `json:"allow_spillover"`
	Want           bool `json:"want"`
}

type crossFamilyOracleCase struct {
	encodedOracleText
	WantNormalized string `json:"want_normalized"`
	WantOpposite   string `json:"want_opposite"`
}

type pressureOracleCase struct {
	LocalActive           int64 `json:"local_active"`
	LocalLimit            int64 `json:"local_limit"`
	TreeActive            int64 `json:"tree_active"`
	TreeLimit             int64 `json:"tree_limit"`
	FamilyFrozen          bool  `json:"family_frozen"`
	FamilyWaiters         bool  `json:"family_waiters"`
	BucketFamilyExhausted bool  `json:"bucket_family_exhausted"`
	BucketFamilyFrozen    bool  `json:"bucket_family_frozen"`
	BucketFrozen          bool  `json:"bucket_frozen"`
	BucketDegraded        bool  `json:"bucket_degraded"`
	BucketWaiters         bool  `json:"bucket_waiters"`
	Want                  bool  `json:"want"`
}

type resolvePolicyOracle struct {
	Requested encodedOracleText `json:"requested"`
	Swarm     encodedOracleText `json:"swarm"`
	Fallback  encodedOracleText `json:"fallback"`
	Want      string            `json:"want"`
}

type candidateHealthOracle struct {
	Disabled      bool  `json:"disabled"`
	BucketFrozen  bool  `json:"bucket_frozen"`
	Recent429s    int64 `json:"recent_429s"`
	Degraded      bool  `json:"degraded"`
	AllowDegraded bool  `json:"allow_degraded"`
	Want          bool  `json:"want"`
}

func waveInt64FitsInt(v int64) bool {
	return v >= math.MinInt && v <= math.MaxInt
}

func commonEdgeStrings(validTokens ...string) []string {
	out := make([]string, 0, len(validTokens)*3+16)
	out = append(out,
		"",
		"   ",
		"\t\r\n ",
		"\u00a0",
		"unknown",
		"customtier",
		"auto",
		"  AUTO  ",
		"__non_fari_text__",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2049),
		strings.Repeat("x", 3000),
		"cheap"+"\n",
		"off\x00",
		"local_only\x7f",
		"\u212a", // Kelvin sign
		"é"+"\x00",
		"éclair",
		"\xff",
		"\xff\xfe",
		"\x80\x81",
		"local\xff",
		"\xc3\x28",
	)
	for _, tok := range validTokens {
		out = append(out, tok, "  "+strings.ToUpper(tok)+"  ", "\t"+tok+"\n")
	}
	return out
}

func capturePlacementWaveOracle() placementWaveOracleFixture {
	fix := placementWaveOracleFixture{Version: 1}

	tierInputs := commonEdgeStrings(
		"trivial", "cheap", "low", "lite", "mechanical", "t0", "tier1",
		"explore", "exploratory", "scout", "summary", "summarize", "extract",
		"triage", "fast", "simple", "boilerplate", "lint",
		"standard", "medium", "normal", "med", "t1", "tier2",
		"complex", "high", "hard", "t2", "tier3",
		"critical", "big", "pro", "max", "top", "frontier", "t3", "tier4",
	)
	tierInputs = append(tierInputs, "trivial"+strings.Repeat(" ", 2050), strings.Repeat(" ", 2050)+"critical"+strings.Repeat(" ", 10))
	for _, s := range tierInputs {
		fix.TierStrings = append(fix.TierStrings, tierStringOracleCase{
			encodedOracleText: encodeOracleText(s),
			WantRank:          CostTierRank(s),
			WantWeight:        CostTierWeight(s),
		})
	}

	for _, r := range []int64{math.MinInt64, -100, -2, -1, 0, 1, 2, 3, 4, 5, 6, 99, math.MaxInt64} {
		if !waveInt64FitsInt(r) {
			continue
		}
		fix.TierRanks = append(fix.TierRanks, tierRankOracleCase{
			Rank:          r,
			WantClampRank: ClampCostTierRank(int(r)),
			WantTier:      CostTierFromRank(int(r)),
		})
	}

	qcInputs := commonEdgeStrings(
		model.QuotaClassZeroToken, model.QuotaClassTrivial, model.QuotaClassStandard,
		model.QuotaClassComplex, model.QuotaClassCritical, model.QuotaClassVerifier,
		model.QuotaClassWorker, "cheap", "high", "pro",
	)
	for _, s := range qcInputs {
		fix.QuotaClasses = append(fix.QuotaClasses, stringStringOracle{
			encodedOracleText: encodeOracleText(s),
			Want:              QuotaClassDefaultTier(s),
		})
	}

	annealInputs := commonEdgeStrings(
		"off", "disabled", "none", "false", "0",
		"balanced", "default", "normal", "standard",
		"aggressive", "fast",
		"slow", "medium",
	)
	for _, s := range annealInputs {
		fix.AnnealingModes = append(fix.AnnealingModes, stringStringOracle{
			encodedOracleText: encodeOracleText(s),
			Want:              NormalizeAnnealingMode(s),
		})
	}

	liteInputs := commonEdgeStrings(
		"flash-lite", "flash-lite-highest", "flash-lite-high", "lite",
		"gemini-3.5-flash-lite", "flash-lite-medium", "flash-next", "pro-next",
	)
	for _, s := range liteInputs {
		fix.LiteCascade = append(fix.LiteCascade, stringBoolOracle{
			encodedOracleText: encodeOracleText(s),
			Want:              IsLiteCascadeQuery(s),
		})
	}

	strictStrings := []string{
		"", "  ", "auto", "flash-lite", "  FLASH-LITE-HIGHEST ", "flash-lite-high",
		"lite", "pro-next", "claude-opus", strings.Repeat("x", 2100), "\xff\xfe",
	}
	for _, req := range strictStrings {
		for _, isAuto := range []bool{false, true} {
			for _, strictPin := range []bool{false, true} {
				for _, allowSpill := range []bool{false, true} {
					fix.StrictPin = append(fix.StrictPin, strictPinOracleCase{
						encodedOracleText: encodeOracleText(req),
						IsAuto:            isAuto,
						StrictPin:         strictPin,
						AllowSpillover:    allowSpill,
						Want:              ShouldUseStrictPin(req, isAuto, strictPin, allowSpill),
					})
				}
			}
		}
	}

	cfInputs := commonEdgeStrings(
		"google", "gemini", "anthropic", "claude", "xai", "grok", "openai", "gpt", "codex",
		"vertex", "bedrock",
	)
	for _, s := range cfInputs {
		fix.CrossFamily = append(fix.CrossFamily, crossFamilyOracleCase{
			encodedOracleText: encodeOracleText(s),
			WantNormalized:    NormalizeCrossFamily(s),
			WantOpposite:      CrossFamilyOpposite(s),
		})
	}

	numPairs := [][2]int{
		{math.MinInt, math.MinInt},
		{-1, -1},
		{-1, 0},
		{-1, 1},
		{0, -1},
		{0, 0},
		{0, 1},
		{1, 1},
		{1, 2},
		{2, 2},
		{3, 2},
		{math.MaxInt, math.MaxInt},
		{math.MaxInt - 1, math.MaxInt},
	}
	for _, lp := range numPairs {
		for _, tp := range numPairs[:7] {
			f := PressureFacts{
				LocalActive: lp[0], LocalLimit: lp[1],
				TreeActive: tp[0], TreeLimit: tp[1],
			}
			fix.LocalPressure = append(fix.LocalPressure, pressureOracleCase{
				LocalActive: int64(f.LocalActive), LocalLimit: int64(f.LocalLimit),
				TreeActive: int64(f.TreeActive), TreeLimit: int64(f.TreeLimit),
				Want: LocalUnderPressure(f),
			})
		}
	}
	for mask := 0; mask < (1 << 7); mask++ {
		f := PressureFacts{
			LocalActive: 1, LocalLimit: 2, TreeActive: 1, TreeLimit: 2,
			FamilyFrozen:          mask&(1<<0) != 0,
			FamilyWaiters:         mask&(1<<1) != 0,
			BucketFamilyExhausted: mask&(1<<2) != 0,
			BucketFamilyFrozen:    mask&(1<<3) != 0,
			BucketFrozen:          mask&(1<<4) != 0,
			BucketDegraded:        mask&(1<<5) != 0,
			BucketWaiters:         mask&(1<<6) != 0,
		}
		fix.LocalPressure = append(fix.LocalPressure, pressureOracleCase{
			LocalActive: int64(f.LocalActive), LocalLimit: int64(f.LocalLimit),
			TreeActive: int64(f.TreeActive), TreeLimit: int64(f.TreeLimit),
			FamilyFrozen:          f.FamilyFrozen,
			FamilyWaiters:         f.FamilyWaiters,
			BucketFamilyExhausted: f.BucketFamilyExhausted,
			BucketFamilyFrozen:    f.BucketFamilyFrozen,
			BucketFrozen:          f.BucketFrozen,
			BucketDegraded:        f.BucketDegraded,
			BucketWaiters:         f.BucketWaiters,
			Want:                  LocalUnderPressure(f),
		})
	}

	polInputs := commonEdgeStrings(
		"local", model.PlacementPolicyLocalOnly, model.PlacementPolicyPreferMesh,
		"mesh", model.PlacementPolicyMeshOnly, model.PlacementPolicyAutoResource,
	)
	for _, s := range polInputs {
		fix.NormalizePolicy = append(fix.NormalizePolicy, stringStringOracle{
			encodedOracleText: encodeOracleText(s),
			Want:              NormalizePolicy(s),
		})
	}

	resolveVals := []string{
		"", "  \t\u00a0 ", "local", "local_only", "prefer_mesh", "mesh", "MESH_ONLY",
		"auto_resource", "custom", strings.Repeat("z", 2100), "\xff\xfe",
	}
	for _, req := range resolveVals {
		for _, sw := range resolveVals {
			for _, fb := range []string{"", "prefer_mesh", "local", "custom"} {
				fix.ResolvePolicy = append(fix.ResolvePolicy, resolvePolicyOracle{
					Requested: encodeOracleText(req),
					Swarm:     encodeOracleText(sw),
					Fallback:  encodeOracleText(fb),
					Want:      ResolvePolicy(req, sw, fb),
				})
			}
		}
	}

	for _, dis := range []bool{false, true} {
		for _, bf := range []bool{false, true} {
			for _, deg := range []bool{false, true} {
				for _, allow := range []bool{false, true} {
					for _, r429 := range []int{math.MinInt, -1, 0, 1, 2, 3, math.MaxInt} {
						c := ModelCandidate{Disabled: dis, BucketFrozen: bf, Recent429s: r429, Degraded: deg}
						fix.CandidateHealthy = append(fix.CandidateHealthy, candidateHealthOracle{
							Disabled:      dis,
							BucketFrozen:  bf,
							Recent429s:    int64(r429),
							Degraded:      deg,
							AllowDegraded: allow,
							Want:          CandidateHealthy(c, allow),
						})
					}
				}
			}
		}
	}

	return fix
}

func TestPlacementWaveOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := capturePlacementWaveOracle()
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(fix); err != nil {
			t.Fatalf("encode oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(placementWaveOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(placementWaveOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
		t.Logf("generated %s (%d bytes)", placementWaveOraclePath, buf.Len())
	}

	raw, err := os.ReadFile(placementWaveOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", placementWaveOraclePath, err)
	}
	var fix placementWaveOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle %s: %v", placementWaveOraclePath, err)
	}

	if len(fix.TierStrings) == 0 || len(fix.TierRanks) == 0 || len(fix.QuotaClasses) == 0 ||
		len(fix.AnnealingModes) == 0 || len(fix.LiteCascade) == 0 || len(fix.StrictPin) == 0 ||
		len(fix.CrossFamily) == 0 || len(fix.LocalPressure) == 0 || len(fix.NormalizePolicy) == 0 ||
		len(fix.ResolvePolicy) == 0 || len(fix.CandidateHealthy) == 0 {
		t.Fatalf("oracle fixture incomplete")
	}

	for i, tc := range fix.TierStrings {
		s := tc.decode(t)
		if got := CostTierRank(s); got != tc.WantRank {
			t.Fatalf("TierStrings[%d] (%q): CostTierRank=%d, want %d", i, s, got, tc.WantRank)
		}
		if got := CostTierWeight(s); got != tc.WantWeight {
			t.Fatalf("TierStrings[%d] (%q): CostTierWeight=%d, want %d", i, s, got, tc.WantWeight)
		}
	}
	for i, tc := range fix.TierRanks {
		if !waveInt64FitsInt(tc.Rank) {
			continue
		}
		r := int(tc.Rank)
		if got := ClampCostTierRank(r); got != tc.WantClampRank {
			t.Fatalf("TierRanks[%d] (%d): ClampCostTierRank=%d, want %d", i, r, got, tc.WantClampRank)
		}
		if got := CostTierFromRank(r); got != tc.WantTier {
			t.Fatalf("TierRanks[%d] (%d): CostTierFromRank=%q, want %q", i, r, got, tc.WantTier)
		}
	}
	for i, tc := range fix.QuotaClasses {
		s := tc.decode(t)
		if got := QuotaClassDefaultTier(s); got != tc.Want {
			t.Fatalf("QuotaClasses[%d] (%q): got %q, want %q", i, s, got, tc.Want)
		}
	}
	for i, tc := range fix.AnnealingModes {
		s := tc.decode(t)
		if got := NormalizeAnnealingMode(s); got != tc.Want {
			t.Fatalf("AnnealingModes[%d] (%q): got %q, want %q", i, s, got, tc.Want)
		}
	}
	for i, tc := range fix.LiteCascade {
		s := tc.decode(t)
		if got := IsLiteCascadeQuery(s); got != tc.Want {
			t.Fatalf("LiteCascade[%d] (%q): got %v, want %v", i, s, got, tc.Want)
		}
	}
	for i, tc := range fix.StrictPin {
		s := tc.decode(t)
		if got := ShouldUseStrictPin(s, tc.IsAuto, tc.StrictPin, tc.AllowSpillover); got != tc.Want {
			t.Fatalf("StrictPin[%d] (%q,auto=%v,strict=%v,spill=%v): got %v, want %v",
				i, s, tc.IsAuto, tc.StrictPin, tc.AllowSpillover, got, tc.Want)
		}
	}
	for i, tc := range fix.CrossFamily {
		s := tc.decode(t)
		if got := NormalizeCrossFamily(s); got != tc.WantNormalized {
			t.Fatalf("CrossFamily[%d] (%q): NormalizeCrossFamily=%q, want %q", i, s, got, tc.WantNormalized)
		}
		if got := CrossFamilyOpposite(s); got != tc.WantOpposite {
			t.Fatalf("CrossFamily[%d] (%q): CrossFamilyOpposite=%q, want %q", i, s, got, tc.WantOpposite)
		}
	}
	for i, tc := range fix.LocalPressure {
		if !waveInt64FitsInt(tc.LocalActive) || !waveInt64FitsInt(tc.LocalLimit) ||
			!waveInt64FitsInt(tc.TreeActive) || !waveInt64FitsInt(tc.TreeLimit) {
			continue
		}
		f := PressureFacts{
			LocalActive: int(tc.LocalActive), LocalLimit: int(tc.LocalLimit),
			TreeActive: int(tc.TreeActive), TreeLimit: int(tc.TreeLimit),
			FamilyFrozen:          tc.FamilyFrozen,
			FamilyWaiters:         tc.FamilyWaiters,
			BucketFamilyExhausted: tc.BucketFamilyExhausted,
			BucketFamilyFrozen:    tc.BucketFamilyFrozen,
			BucketFrozen:          tc.BucketFrozen,
			BucketDegraded:        tc.BucketDegraded,
			BucketWaiters:         tc.BucketWaiters,
		}
		if got := LocalUnderPressure(f); got != tc.Want {
			t.Fatalf("LocalPressure[%d] (%+v): got %v, want %v", i, f, got, tc.Want)
		}
	}
	for i, tc := range fix.NormalizePolicy {
		s := tc.decode(t)
		if got := NormalizePolicy(s); got != tc.Want {
			t.Fatalf("NormalizePolicy[%d] (%q): got %q, want %q", i, s, got, tc.Want)
		}
	}
	for i, tc := range fix.ResolvePolicy {
		req, sw, fb := tc.Requested.decode(t), tc.Swarm.decode(t), tc.Fallback.decode(t)
		if got := ResolvePolicy(req, sw, fb); got != tc.Want {
			t.Fatalf("ResolvePolicy[%d] (%q,%q,%q): got %q, want %q", i, req, sw, fb, got, tc.Want)
		}
	}
	for i, tc := range fix.CandidateHealthy {
		if !waveInt64FitsInt(tc.Recent429s) {
			continue
		}
		c := ModelCandidate{
			Disabled:     tc.Disabled,
			BucketFrozen: tc.BucketFrozen,
			Recent429s:   int(tc.Recent429s),
			Degraded:     tc.Degraded,
		}
		if got := CandidateHealthy(c, tc.AllowDegraded); got != tc.Want {
			t.Fatalf("CandidateHealthy[%d] (%+v, allow=%v): got %v, want %v", i, c, tc.AllowDegraded, got, tc.Want)
		}
	}
}
