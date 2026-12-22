package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

const (
	synthBucketLite      = "synth-flash-lite"
	synthBucketFlashNext = "synth-flash-next"
	synthBucketAlpha     = "synth-alpha-flash"
	synthBucketProNext   = "synth-pro-next"
	synthBucketBetaWTU   = "synth-beta-wtu"
	synthBucket3P        = "synth-3p-wtu"

	synthCodeLite       = "MODEL_SYNTH_LITE"
	synthCodeFlashNext  = "MODEL_SYNTH_FLASH_NEXT"
	synthCodeAlphaLow   = "MODEL_SYNTH_ALPHA_LOW"
	synthCodeAlphaMed   = "MODEL_SYNTH_ALPHA_MED"
	synthCodeAlphaHigh  = "MODEL_SYNTH_ALPHA_HIGH"
	synthCodeAlphaXHigh = "MODEL_SYNTH_ALPHA_XHIGH"
	synthCodeBetaLow    = "MODEL_SYNTH_BETA_LOW"
	synthCodeBetaMed    = "MODEL_SYNTH_BETA_MED"
	synthCodeBetaHigh   = "MODEL_SYNTH_BETA_HIGH"
	synthCodeBetaXHigh  = "MODEL_SYNTH_BETA_XHIGH"
	synthCodeProNext    = "MODEL_SYNTH_PRO_NEXT"
	synthCodeProOrch    = "MODEL_SYNTH_PRO_ORCH"
	synthCodeOpusLow    = "MODEL_SYNTH_OPUS_LOW"
	synthCodeOpusMed    = "MODEL_SYNTH_OPUS_MED"
	synthCodeOpusHigh   = "MODEL_SYNTH_OPUS_HIGH"
	synthCodeOpusMax    = "MODEL_SYNTH_OPUS_MAX"
	synthCodePeer2Low   = "MODEL_SYNTH_PEER2_LOW"
	synthCodePeer2Med   = "MODEL_SYNTH_PEER2_MED"
	synthCodePeer2High  = "MODEL_SYNTH_PEER2_HIGH"
	synthCodePeer2XHigh = "MODEL_SYNTH_PEER2_XHIGH"
	synthCodePeer2Max   = "MODEL_SYNTH_PEER2_MAX"
	synthCodePeer1Low   = "MODEL_SYNTH_PEER1_LOW"
	synthCodePeer1Med   = "MODEL_SYNTH_PEER1_MED"
	synthCodePeer1High  = "MODEL_SYNTH_PEER1_HIGH"
	synthCodePeer1Max   = "MODEL_SYNTH_PEER1_MAX"
)

func syntheticMultiBucketProfile() modelprofile.Profile {
	return modelprofile.Profile{
		Name:                    "synth-multi-bucket",
		HostBrand:               "antigravity",
		DefaultEscalationLadder: []string{"flash-lite", "flash-next", "alpha-high", "pro-next"},
		TierDefaults: map[string]string{
			CostTierTrivial:  "flash-lite",
			CostTierStandard: "flash-next",
			CostTierComplex:  "alpha-high",
			CostTierCritical: "pro-next",
		},
		LiteMatchers: []string{
			"flash-lite", "flash lite", "nova-lite", "pulse-lite",
			"4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite",
		},
		NextGenLiteMatchers: []string{
			"nova-lite", "pulse-lite", "4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite",
		},
		Models: []modelprofile.ModelSpec{
			{
				Code: synthCodeLite, Alias: "flash-lite",
				Aliases: []string{"lite", "flash-lite-high", "flash-lite-highest", "gemini-3.5-flash-lite", "flash-3.5-lite"},
				Label:   "Gemini 3.5 Flash Lite", Family: "google", Checkpoint: "flash-lite", Rank: 1, BucketID: synthBucketLite,
				OpA: []string{synthCodeLite, synthCodeFlashNext, synthCodeAlphaLow},
				OpC: []string{synthCodeFlashNext, synthCodeAlphaLow},
			},
			{
				Code: synthCodeFlashNext, Alias: "flash-next", Aliases: []string{"flash", "gemini-flash-next"},
				Label: "Gemini Flash Next", Family: "google", Checkpoint: "alpha", Rank: 2, BucketID: synthBucketFlashNext,
				OpA: []string{synthCodeFlashNext, synthCodeAlphaMed, synthCodeBetaLow, "!" + synthCodeOpusLow},
				OpC: []string{synthCodeBetaLow, synthCodeFlashNext, synthCodeAlphaMed, "!" + synthCodeOpusLow, "!" + synthCodePeer2Low, "!" + synthCodePeer1Low},
			},
			{Code: synthCodeAlphaLow, Alias: "alpha-low", Label: "Gemini Alpha (Low)", Family: "google", Checkpoint: "alpha", Rank: 2, BucketID: synthBucketAlpha, OpD: []string{synthCodeAlphaMed, synthCodeAlphaHigh}},
			{Code: synthCodeAlphaMed, Alias: "alpha-medium", Label: "Gemini Alpha (Medium)", Family: "google", Checkpoint: "alpha", Rank: 2, BucketID: synthBucketAlpha, OpD: []string{synthCodeAlphaHigh, synthCodeAlphaLow}},
			{Code: synthCodeAlphaHigh, Alias: "alpha-high", Aliases: []string{"pro"}, Label: "Gemini Alpha (High)", Family: "google", Checkpoint: "alpha", Rank: 3, BucketID: synthBucketAlpha, OpD: []string{synthCodeAlphaMed, synthCodeAlphaXHigh, synthCodeAlphaLow}},
			{Code: synthCodeAlphaXHigh, Alias: "alpha-xhigh", Label: "Gemini Alpha (XHigh)", Family: "google", Checkpoint: "alpha", Rank: 4, BucketID: synthBucketAlpha, OpD: []string{synthCodeAlphaHigh, synthCodeAlphaMed}},
			{Code: synthCodeBetaLow, Alias: "beta-low", Label: "Gemini Beta (Low)", Family: "google", Checkpoint: "beta", Rank: 2, BucketID: synthBucketBetaWTU, OpD: []string{synthCodeBetaMed, synthCodeBetaHigh}},
			{Code: synthCodeBetaMed, Alias: "beta-medium", Label: "Gemini Beta (Medium)", Family: "google", Checkpoint: "beta", Rank: 3, BucketID: synthBucketBetaWTU, OpB: []string{synthCodeBetaLow}, OpD: []string{synthCodeBetaLow, synthCodeBetaHigh}},
			{Code: synthCodeBetaHigh, Alias: "beta-high", Label: "Gemini Beta (High)", Family: "google", Checkpoint: "beta", Rank: 3, BucketID: synthBucketBetaWTU, OpB: []string{synthCodeBetaMed, synthCodeBetaLow}, OpD: []string{synthCodeBetaMed, synthCodeBetaLow, synthCodeBetaXHigh}},
			{Code: synthCodeBetaXHigh, Alias: "beta-xhigh", Label: "Gemini Beta (XHigh)", Family: "google", Checkpoint: "beta", Rank: 4, BucketID: synthBucketBetaWTU, OpB: []string{synthCodeBetaHigh, synthCodeBetaMed, synthCodeBetaLow}, OpD: []string{synthCodeBetaHigh, synthCodeBetaMed, synthCodeBetaLow}},
			{Code: synthCodeProNext, Alias: "pro-next", Aliases: []string{"pro-max", "gemini-pro-next"}, Label: "Gemini Pro Next", Family: "google", Checkpoint: "pro-next", Rank: 4, BucketID: synthBucketProNext, OpD: []string{synthCodeProOrch}},
			{Code: synthCodeProOrch, Alias: "pro-orchestrator", Aliases: []string{"gemini-pro-orchestrator"}, Label: "Gemini Pro Orchestrator", Family: "google", Checkpoint: "pro-next", Rank: 4, BucketID: synthBucketProNext, OpD: []string{synthCodeProNext}},
			{
				Code: synthCodeOpusLow, Alias: "opus-low", Label: "Claude Opus (Low)", Family: "anthropic", Checkpoint: "opus", Rank: 2, BucketID: synthBucket3P, WTUWeight: 1.0,
				OpC: []string{synthCodePeer2Low, synthCodePeer1Low}, OpD: []string{synthCodeOpusMed, synthCodeOpusHigh},
				OutageFallbacks: []string{synthCodePeer2Low, synthCodePeer2Med, synthCodePeer2High, synthCodePeer1Low, synthCodePeer1Med, synthCodePeer1High},
			},
			{
				Code: synthCodeOpusMed, Alias: "opus-medium", Label: "Claude Opus (Medium)", Family: "anthropic", Checkpoint: "opus", Rank: 3, BucketID: synthBucket3P, WTUWeight: 1.0,
				OpB: []string{synthCodeOpusLow}, OpC: []string{synthCodePeer2Med, synthCodePeer1Med}, OpD: []string{synthCodeOpusLow, synthCodeOpusHigh},
				OutageFallbacks: []string{synthCodePeer2Med, synthCodePeer2Low, synthCodePeer2High, synthCodePeer1Med, synthCodePeer1Low, synthCodePeer1High},
			},
			{
				Code: synthCodeOpusHigh, Alias: "opus-high", Label: "Claude Opus (High)", Family: "anthropic", Checkpoint: "opus", Rank: 4, BucketID: synthBucket3P, WTUWeight: 1.0,
				OpB: []string{synthCodeOpusMed, synthCodeOpusLow}, OpC: []string{synthCodePeer2High, synthCodePeer1High}, OpD: []string{synthCodeOpusMed, synthCodeOpusLow},
				OutageFallbacks: []string{synthCodePeer2High, synthCodePeer2Med, synthCodePeer2Low, synthCodePeer2XHigh, synthCodePeer2Max, synthCodePeer1High, synthCodePeer1Med, synthCodePeer1Low, synthCodePeer1Max},
			},
			{
				Code: synthCodeOpusMax, Alias: "opus-max", Label: "Claude Opus (Max)", Family: "anthropic", Checkpoint: "opus", Rank: 4, BucketID: synthBucket3P, WTUWeight: 1.0,
				OpB: []string{synthCodeOpusHigh, synthCodeOpusMed, synthCodeOpusLow}, OpC: []string{synthCodePeer2XHigh, synthCodePeer2Max, synthCodePeer1Max}, OpD: []string{synthCodeOpusHigh, synthCodeOpusMed, synthCodeOpusLow},
				OutageFallbacks: []string{synthCodePeer2High, synthCodePeer2Med, synthCodePeer2Low, synthCodePeer2XHigh, synthCodePeer2Max, synthCodePeer1High, synthCodePeer1Med, synthCodePeer1Low, synthCodePeer1Max},
			},
			{Code: synthCodePeer2Low, Alias: "peer2-low", Label: "Claude Peer2 (Low)", Family: "anthropic", Checkpoint: "peer-v2", Rank: 2, BucketID: synthBucket3P, WTUWeight: 2.0, OpB: []string{synthCodeOpusLow, synthCodeOpusMed}, OpD: []string{synthCodeOpusLow, synthCodePeer2Med, synthCodePeer2High}},
			{Code: synthCodePeer2Med, Alias: "peer2-medium", Label: "Claude Peer2 (Medium)", Family: "anthropic", Checkpoint: "peer-v2", Rank: 3, BucketID: synthBucket3P, WTUWeight: 2.0, OpB: []string{synthCodeOpusMed, synthCodeOpusLow, synthCodeOpusHigh}, OpD: []string{synthCodePeer2Low, synthCodeOpusMed, synthCodeOpusLow}},
			{Code: synthCodePeer2High, Alias: "peer2-high", Label: "Claude Peer2 (High)", Family: "anthropic", Checkpoint: "peer-v2", Rank: 3, BucketID: synthBucket3P, WTUWeight: 2.0, OpB: []string{synthCodeOpusMed, synthCodeOpusLow, synthCodeOpusHigh}, OpD: []string{synthCodePeer2Med, synthCodePeer2Low, synthCodeOpusHigh, synthCodeOpusMed}},
			{Code: synthCodePeer2XHigh, Alias: "peer2-xhigh", Label: "Claude Peer2 (XHigh)", Family: "anthropic", Checkpoint: "peer-v2", Rank: 4, BucketID: synthBucket3P, WTUWeight: 2.0, OpB: []string{synthCodeOpusHigh, synthCodeOpusMed, synthCodeOpusLow}, OpD: []string{synthCodePeer2High, synthCodePeer2Med, synthCodePeer2Low, synthCodeOpusHigh}},
			{Code: synthCodePeer2Max, Alias: "peer2-max", Label: "Claude Peer2 (Max)", Family: "anthropic", Checkpoint: "peer-v2", Rank: 4, BucketID: synthBucket3P, WTUWeight: 2.0, OpB: []string{synthCodeOpusHigh, synthCodeOpusMed, synthCodeOpusLow}, OpD: []string{synthCodePeer2XHigh, synthCodePeer2High, synthCodePeer2Med, synthCodePeer2Low, synthCodeOpusMax, synthCodeOpusHigh}},
			{Code: synthCodePeer1Low, Alias: "peer1-low", Label: "Claude Peer1 (Low)", Family: "anthropic", Checkpoint: "peer-v1", Rank: 2, BucketID: synthBucket3P, WTUWeight: 2.5, OpB: []string{synthCodeOpusLow, synthCodeOpusMed}, OpD: []string{synthCodePeer2Low, synthCodeOpusLow, synthCodePeer1Med, synthCodePeer1High}},
			{Code: synthCodePeer1Med, Alias: "peer1-medium", Label: "Claude Peer1 (Medium)", Family: "anthropic", Checkpoint: "peer-v1", Rank: 3, BucketID: synthBucket3P, WTUWeight: 2.5, OpB: []string{synthCodeOpusMed, synthCodeOpusLow, synthCodeOpusHigh}, OpD: []string{synthCodePeer1Low, synthCodePeer2Med, synthCodePeer2Low, synthCodeOpusMed, synthCodeOpusLow}},
			{Code: synthCodePeer1High, Alias: "peer1-high", Label: "Claude Peer1 (High)", Family: "anthropic", Checkpoint: "peer-v1", Rank: 3, BucketID: synthBucket3P, WTUWeight: 2.5, OpB: []string{synthCodeOpusMed, synthCodeOpusLow, synthCodeOpusHigh}, OpD: []string{synthCodePeer1Med, synthCodePeer1Low, synthCodePeer2High, synthCodePeer2Med, synthCodeOpusHigh, synthCodeOpusMed}},
			{Code: synthCodePeer1Max, Alias: "peer1-max", Label: "Claude Peer1 (Max)", Family: "anthropic", Checkpoint: "peer-v1", Rank: 4, BucketID: synthBucket3P, WTUWeight: 2.5, OpB: []string{synthCodeOpusHigh, synthCodeOpusMed, synthCodeOpusLow}, OpD: []string{synthCodePeer1High, synthCodePeer1Med, synthCodePeer1Low, synthCodePeer2XHigh, synthCodePeer2High, synthCodeOpusHigh}},
		},
		Buckets: []modelprofile.BucketSpec{
			{BucketID: synthBucketLite, Family: "google", Unit: "calls", Window: "20h", Capacity: 100000, Roles: []string{"lite"}},
			{BucketID: synthBucketFlashNext, Family: "google", Unit: "calls", Window: "20h", Capacity: 20000, Roles: []string{"next", "flash_trust"}},
			{BucketID: synthBucketAlpha, Family: "google", Unit: "calls", Window: "20h", Capacity: 20000, Roles: []string{"flash_trust", "secondary"}},
			{BucketID: synthBucketProNext, Family: "google", Unit: "calls", Window: "20h", Capacity: 5000, Roles: []string{"next"}},
			{BucketID: synthBucketBetaWTU, Family: "google", Unit: "WTU", Window: "20h", Capacity: 50000000, Roles: []string{"secondary", "wtu_offload"}},
			{BucketID: synthBucket3P, Family: "anthropic", Unit: "WTU", Window: "20h", Capacity: 100000000, Roles: []string{"3p_reserve"}},
		},
		CascadeProfiles: map[string]modelprofile.CascadeProfileSpec{
			"google-verifier": {
				DefaultPrimary: synthCodeFlashNext,
				OpA:            []string{synthCodeFlashNext, synthCodeProNext, synthCodeProOrch, synthCodeAlphaHigh, synthCodeAlphaXHigh, synthCodeBetaHigh},
				OpC:            []string{synthCodeProNext, synthCodeProOrch, synthCodeAlphaXHigh, synthCodeBetaHigh},
				ScoreEligible:  true,
			},
			"anthropic-verifier": {DefaultPrimary: synthCodeOpusHigh, IsAnthropic: true},
			"3p-worker":          {DefaultPrimary: synthCodeOpusHigh, IsAnthropic: true},
			"critical": {
				DefaultPrimary: synthCodeProNext,
				OpA:            []string{synthCodeFlashNext, synthCodeAlphaXHigh, synthCodeBetaXHigh, "!" + synthCodeOpusHigh},
				OpC:            []string{synthCodeFlashNext, synthCodeAlphaXHigh, synthCodeBetaXHigh, synthCodeProNext, synthCodeProOrch, "!" + synthCodeOpusHigh, "!" + synthCodePeer2XHigh, "!" + synthCodePeer2Max, "!" + synthCodePeer1Max},
				ScoreEligible:  true,
			},
			"standard": {
				DefaultPrimary: synthCodeFlashNext,
				OpA:            []string{synthCodeFlashNext, synthCodeAlphaMed, synthCodeBetaLow, "!" + synthCodeOpusLow},
				OpC:            []string{synthCodeBetaLow, synthCodeFlashNext, synthCodeAlphaMed, "!" + synthCodeOpusLow, "!" + synthCodePeer2Low, "!" + synthCodePeer1Low},
				ScoreEligible:  true,
			},
			"complex-wide": {
				DefaultPrimary: synthCodeFlashNext,
				OpA:            []string{synthCodeFlashNext, synthCodeProNext, synthCodeAlphaHigh, synthCodeAlphaXHigh, synthCodeBetaMed, "!" + synthCodeOpusMed},
				OpC:            []string{synthCodeProNext, synthCodeBetaMed, synthCodeFlashNext, synthCodeAlphaHigh, "!" + synthCodeOpusMed, "!" + synthCodePeer2Med, "!" + synthCodePeer1Med},
				ScoreEligible:  true,
			},
			"complex-deep": {
				DefaultPrimary: synthCodeProNext,
				OpA:            []string{synthCodeProNext, synthCodeFlashNext, synthCodeAlphaXHigh, synthCodeBetaXHigh, "!" + synthCodeOpusHigh},
				OpC:            []string{synthCodeFlashNext, synthCodeAlphaXHigh, synthCodeProNext, synthCodeProOrch, "!" + synthCodeOpusHigh, "!" + synthCodePeer2High, "!" + synthCodePeer2XHigh},
				ScoreEligible:  true,
			},
		},
	}
}

func withSyntheticMultiBucketProfile(t *testing.T) {
	t.Helper()
	t.Setenv(Env3PVerifierFloorPct, "")
	t.Setenv(EnvWTUOpBFloorPct, "")
	t.Cleanup(modelprofile.SetActiveForTest(syntheticMultiBucketProfile()))
}

func makePublicDefaultTestCatalog(now time.Time) []lsclient.ModelInfo {
	r10 := now.Add(10 * time.Hour).UTC().Format(time.RFC3339)
	dq := map[string]float64{"google-flash-lite": 95, "google-flash": 100, "google-pro": 70, "anthropic-3p": 50}
	prof := modelprofile.PublicDefault()
	out := make([]lsclient.ModelInfo, 0, len(prof.Models))
	for _, s := range prof.Models {
		if strings.EqualFold(s.Family, "openai") {
			continue
		}
		pct := dq[s.BucketID]
		if pct == 0 {
			pct = 80
		}
		out = append(out, lsclient.ModelInfo{Label: s.Label, ModelEnum: specEnum(s), BucketID: s.BucketID, QuotaKnown: true, QuotaPct: pct, ResetTime: r10})
	}
	return out
}

func makeFullCascadeTestCatalog(now time.Time) []lsclient.ModelInfo {
	r10 := now.Add(10 * time.Hour).UTC().Format(time.RFC3339)
	dq := map[string]float64{
		synthBucketLite:      95,
		synthBucketFlashNext: 100,
		synthBucketAlpha:     85,
		synthBucketProNext:   70,
		synthBucketBetaWTU:   60,
		synthBucket3P:        50,
	}
	prof := syntheticMultiBucketProfile()
	out := make([]lsclient.ModelInfo, 0, len(prof.Models))
	for _, s := range prof.Models {
		out = append(out, lsclient.ModelInfo{Label: s.Label, ModelEnum: s.Code, BucketID: s.BucketID, QuotaKnown: true, QuotaPct: dq[s.BucketID], ResetTime: r10})
	}
	return out
}

func setBucketQuota(models []lsclient.ModelInfo, bucketID string, pct float64, resetAt time.Time) {
	rs := ""
	if !resetAt.IsZero() {
		rs = resetAt.UTC().Format(time.RFC3339)
	}
	for i := range models {
		if models[i].BucketID == bucketID {
			models[i].QuotaKnown, models[i].QuotaPct = true, pct
			if rs != "" {
				models[i].ResetTime = rs
			}
		}
	}
}

func disableEnums(models []lsclient.ModelInfo, enums ...string) {
	for i := range models {
		if slices.Contains(enums, models[i].ModelEnum) {
			models[i].Disabled = true
		}
	}
}

func makeCatalogWith(now time.Time, quotas map[string]float64, disabled ...string) []lsclient.ModelInfo {
	m := makeFullCascadeTestCatalog(now)
	reset := now.Add(10 * time.Hour)
	for b, pct := range quotas {
		setBucketQuota(m, b, pct, reset)
	}
	disableEnums(m, disabled...)
	return m
}

func newBucketCtrlAt(now time.Time, models []lsclient.ModelInfo) *BucketQuotaController {
	bc := NewBucketQuotaController(64)
	bc.SetClockForTests(func() time.Time { return now })
	if len(models) > 0 {
		bc.UpdateFromModels(models)
	}
	return bc
}

func mustCascade(t *testing.T, name string, models []lsclient.ModelInfo, req CascadeRequest, wantEnum, wantOp string) CascadeDecision {
	t.Helper()
	dec, err := ResolveModelWithCascadeFromModels(models, req)
	if err != nil {
		t.Fatalf("%s: unexpected err: %v", name, err)
	}
	if (wantEnum != "" && dec.Resolved.Enum != wantEnum) || (wantOp != "" && dec.Operator != wantOp) {
		t.Fatalf("%s: got (enum=%q op=%q), want (enum=%q op=%q) dec=%+v", name, dec.Resolved.Enum, dec.Operator, wantEnum, wantOp, dec)
	}
	return dec
}

func cascAuto(tier string, width int, now time.Time) CascadeRequest {
	return CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tier, WorkerWidth: width, Now: now}
}

func cascSpill(model, role string, now time.Time) CascadeRequest {
	return CascadeRequest{Requested: model, Role: role, AllowSpillover: true, Now: now}
}

func cascWarm(req, curEnum string, switchAgo time.Duration, switches int, now time.Time) CascadeRequest {
	r := CascadeRequest{Requested: req, Role: RoleWorker, WarmLease: true, CurrentEnum: curEnum, HorizontalSwitches: switches, Now: now}
	if switchAgo > 0 {
		r.LastSwitchAt = now.Add(-switchAgo)
	}
	if req == "auto" || strings.HasPrefix(req, "auto:") {
		r.Requested, r.IsAuto, r.CostTier = "auto", true, strings.TrimPrefix(req, "auto:")
		if req == "auto" {
			r.CostTier = CostTierStandard
		}
	} else {
		r.AllowSpillover = true
	}
	return r
}

type poolRow struct {
	enum, pool, bucket string
	deg                float64
	is3p               bool
	weights            map[string]float64
}

func w1(k string, v float64) map[string]float64 { return map[string]float64{k: v} }

func mkCong(stale bool, rows ...poolRow) CongestionSnapshot {
	byEnum := make(map[string]PoolCongestion, len(rows))
	for _, r := range rows {
		byEnum[strings.ToUpper(r.enum)] = PoolCongestion{ServingPool: r.pool, Bucket: r.bucket, DegradedArmShare: r.deg, Is3P: r.is3p, ArmWeights: r.weights}
	}
	return CongestionSnapshot{Available: true, Stale: stale, ByEnum: byEnum}
}

func TestPublicDefaultProfile_EndToEndCascadeAndAnnealing(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	if got := strings.Join(DefaultEscalationLadder, ","); got != "flash-lite,flash,pro,pro-max" {
		t.Fatalf("DefaultEscalationLadder = %q, want flash-lite,flash,pro,pro-max", got)
	}
	for tier, want := range map[string]string{
		CostTierTrivial: "flash-lite", CostTierStandard: "flash", CostTierComplex: "pro", CostTierCritical: "pro-max",
	} {
		if got := ModelForCostTier(tier); got != want {
			t.Fatalf("PublicDefault ModelForCostTier(%q) = %q, want %q", tier, got, want)
		}
	}
	cat := makePublicDefaultTestCatalog(now)
	mustCascade(t, "pub_trivial", cat, cascAuto(CostTierTrivial, 0, now), "flash-lite", "primary")
	mustCascade(t, "pub_standard", cat, cascAuto(CostTierStandard, 0, now), "flash", "primary")
	mustCascade(t, "pub_complex_deep", cat, cascAuto(CostTierComplex, 2, now), "pro", "primary")
	mustCascade(t, "pub_complex_wide", cat, cascAuto(CostTierComplex, 8, now), "flash", "primary")
	mustCascade(t, "pub_critical", cat, cascAuto(CostTierCritical, 0, now), "pro-max", "primary")

	lowPro := slices.Clone(cat)
	setBucketQuota(lowPro, "google-pro", 0, now.Add(8*time.Hour))
	mustCascade(t, "pub_crit_zero_op_a", lowPro, cascAuto(CostTierCritical, 0, now), "flash", "op_a")

	t.Setenv(EnvCriticalOffloadPct, "3")
	lowPro3 := slices.Clone(cat)
	setBucketQuota(lowPro3, "google-pro", 3, now.Add(8*time.Hour))
	mustCascade(t, "pub_crit_offload", lowPro3, cascAuto(CostTierCritical, 0, now), "flash", "orchestrator_offload")
	t.Setenv(EnvCriticalOffloadPct, "")

	exh3P := slices.Clone(cat)
	setBucketQuota(exh3P, "anthropic-3p", 1.0, now.Add(8*time.Hour))
	dec3P := mustCascade(t, "pub_3p_fallback", exh3P, cascSpill("opus-high", RoleVerifier, now), "", "3p_google_fallback")
	if !dec3P.FallbackFrom3P || dec3P.Family != "google" {
		t.Fatalf("pub_3p_fallback unexpected: %+v", dec3P)
	}

	bc := newBucketCtrlAt(now, cat)
	if al, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{CurrentEnum: "pro-max", Role: RoleWorker, WarmLease: true, Models: cat, Buckets: bc}); !ok || en != "flash" || al != "flash" || fam != "google" {
		t.Fatalf("pub_anneal pro-max -> (%q,%q,%q,%v)", al, en, fam, ok)
	}
}

func TestCostCatalogAutoEnrollAndWeights(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	for _, tc := range []struct {
		alias, wantEnum, wantFam, wantCP string
		wantRank                         int
		wantWeight                       float64
	}{
		{"pro-orchestrator", synthCodeProOrch, "google", "pro-next", 4, 1.0}, {"peer1-low", synthCodePeer1Low, "anthropic", "peer-v1", 2, 2.5},
		{"peer1-medium", synthCodePeer1Med, "anthropic", "peer-v1", 3, 2.5}, {"peer1-high", synthCodePeer1High, "anthropic", "peer-v1", 3, 2.5},
		{"peer1-max", synthCodePeer1Max, "anthropic", "peer-v1", 4, 2.5}, {"peer2-high", synthCodePeer2High, "anthropic", "peer-v2", 3, 2.0},
		{"opus-high", synthCodeOpusHigh, "anthropic", "opus", 4, 1.0}, {"flash-lite", synthCodeLite, "google", "flash-lite", 1, 1.0},
		{"flash-next", synthCodeFlashNext, "google", "alpha", 2, 1.0}, {"alpha-high", synthCodeAlphaHigh, "google", "alpha", 3, 1.0},
		{"beta-xhigh", synthCodeBetaXHigh, "google", "beta", 4, 1.0},
	} {
		enum, label, fam, rank, ok := CanonicalModelSpec(tc.alias)
		if !ok || enum != tc.wantEnum || fam != tc.wantFam || rank != tc.wantRank || InferModelCostRank(label, enum, tc.alias) != tc.wantRank || InferModelCheckpoint(label, enum, tc.alias) != tc.wantCP || ModelWTUWeight(label, enum, tc.alias) != tc.wantWeight {
			t.Fatalf("spec mismatch for %q: (%q,%q,%d,%v) rank=%d cp=%q wtu=%v", tc.alias, enum, fam, rank, ok, InferModelCostRank(label, enum, tc.alias), InferModelCheckpoint(label, enum, tc.alias), ModelWTUWeight(label, enum, tc.alias))
		}
	}
	for _, tc := range []struct {
		lbl, enum, fam string
		rank           int
	}{
		{"Gemini Nova-Lite (High)", "MODEL_SYNTH_UNK_1", "google", 1}, {"GPT-5 (Low)", "MODEL_SYNTH_UNK_2", "openai", 2},
		{"o3-codex (Max)", "MODEL_SYNTH_UNK_3", "openai", 4}, {"Mystery Gamma", "MODEL_SYNTH_UNK_4", "other", 3},
	} {
		if got := AutoEnrollModel(lsclient.ModelInfo{Label: tc.lbl, ModelEnum: tc.enum}); got.family != tc.fam || got.rank != tc.rank {
			t.Fatalf("AutoEnrollModel(%q) = %+v, want (%q,%d)", tc.lbl, got, tc.fam, tc.rank)
		}
	}
	if cp := InferModelCheckpoint("Mystery Gamma", "MODEL_SYNTH_UNK_4", ""); cp != "other" {
		t.Fatalf("InferModelCheckpoint(Mystery) = %q", cp)
	}
	for _, tc := range []struct {
		env  string
		want float64
	}{{"", DefaultVerifierReservePct}, {"bogus", DefaultVerifierReservePct}, {"-10", 0}, {"120", 100}, {"35", 35}} {
		t.Setenv(EnvVerifierReservePct, tc.env)
		if got := VerifierReservePct(); got != tc.want {
			t.Fatalf("VerifierReservePct(%q) = %v, want %v", tc.env, got, tc.want)
		}
	}
}

func TestBucketResolverThreeTierAndUntouched100Isolation(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t0 := time.Date(2026, 12, 7, 20, 0, 0, 0, time.UTC)
	models := []lsclient.ModelInfo{
		{Label: "Gemini Beta (High)", ModelEnum: synthCodeBetaHigh, BucketID: synthBucketBetaWTU, QuotaKnown: true, QuotaPct: 42.0},
		{Label: "Gemini Future A", ModelEnum: "MODEL_FUTURE_A", QuotaKnown: true, QuotaPct: 73.124, ResetTime: t0.Add(time.Second).Format(time.RFC3339)},
		{Label: "Gemini Future B", ModelEnum: "MODEL_FUTURE_B", QuotaKnown: true, QuotaPct: 73.121, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini Future C", ModelEnum: "MODEL_FUTURE_C", QuotaKnown: true, QuotaPct: 73.121, ResetTime: t0.Add(5 * time.Second).Format(time.RFC3339)},
		{Label: "Gemini Alpha (Medium)", ModelEnum: synthCodeAlphaMed, QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini Flash Next", ModelEnum: synthCodeFlashNext, QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini Nova-Lite (High)", ModelEnum: "MODEL_NOVA_LITE_1", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "GPT-5 (High)", ModelEnum: "MODEL_GPT5_1", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Custom Model Z", ModelEnum: "MODEL_CUSTOM_Z", QuotaKnown: false},
	}
	got := ResolveVirtualBuckets(models)
	if beta := got[synthCodeBetaHigh]; beta.BucketID != synthBucketBetaWTU || beta.Unit != "WTU" || beta.Capacity != 50000000 || beta.IsStaticHint {
		t.Fatalf("Tier 1 beta mismatch: %+v", beta)
	}
	fa, fb, fc := got["MODEL_FUTURE_A"], got["MODEL_FUTURE_B"], got["MODEL_FUTURE_C"]
	if fa.BucketID == "" || fa.BucketID != fb.BucketID || fa.IsStaticHint || fc.BucketID == fa.BucketID {
		t.Fatalf("Tier 2 clustering mismatch: A=%+v B=%+v C=%+v", fa, fb, fc)
	}
	rev := slices.Clone(models)
	slices.Reverse(rev)
	if gotRev := ResolveVirtualBuckets(rev); gotRev["MODEL_FUTURE_A"].BucketID != fa.BucketID || gotRev["MODEL_FUTURE_B"].BucketID != fb.BucketID {
		t.Fatalf("Tier 2 clustering not order-independent")
	}
	for enum, want := range map[string]struct {
		bid  string
		hint bool
	}{
		synthCodeAlphaMed:   {synthBucketAlpha, true},
		synthCodeFlashNext:  {synthBucketFlashNext, true},
		"MODEL_NOVA_LITE_1": {"unmapped:google:MODEL_NOVA_LITE_1", false},
		"MODEL_GPT5_1":      {"unmapped:openai:MODEL_GPT5_1", false},
		"MODEL_CUSTOM_Z":    {"unmapped:other:MODEL_CUSTOM_Z", false},
	} {
		if g := got[enum]; g.BucketID != want.bid || g.IsStaticHint != want.hint {
			t.Fatalf("%s = %+v, want bid=%q hint=%v", enum, g, want.bid, want.hint)
		}
	}
}

func TestBucketQuotaControllerReserveAIMDAndExpiry(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	bc := newBucketCtrlAt(now, nil)
	bc.SetClockForTests(func() time.Time { return now })
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, synthBucketBetaWTU, 0.0, now.Add(30*time.Second))
	setBucketQuota(models, synthBucket3P, 25.0, now.Add(20*time.Second))
	bc.UpdateFromModels(models)

	if !bc.IsBucketFrozen(synthBucketBetaWTU) || bc.IsBucketFrozen(synthBucketAlpha) || bc.IsFamilyExhausted("google") || bc.BucketForModel("beta-xhigh", "") != synthBucketBetaWTU {
		t.Fatal("unexpected bucket/family freeze or BucketForModel state")
	}
	if !bc.IsVerifierReserveActive(synthBucket3P) || bc.TryAcquireForRole(synthBucket3P, RoleWorker) || !bc.TryAcquireForRole(synthBucket3P, RoleVerifier) {
		t.Fatal("single-bucket verifier reserve gate mismatch")
	}
	bc.ReleaseBucket(synthBucket3P, false)
	if !bc.IsFamilyFrozenForRole("anthropic", RoleWorker) || bc.IsFamilyFrozenForRole("anthropic", RoleVerifier) || bc.IsFamilyExhausted("anthropic") {
		t.Fatal("unexpected anthropic role freeze state")
	}
	st, ok := bc.Status(synthBucket3P)
	if !ok || !st.VerifierReserveActive || st.VerifierReservePct != 40.0 || st.Unit != "WTU" {
		t.Fatalf("%s status: ok=%v %+v", synthBucket3P, ok, st)
	}
	raw, _ := json.Marshal(st)
	for _, key := range []string{`"bucket_id"`, `"family"`, `"unit"`, `"capacity"`, `"quota_pct"`, `"quota_known"`, `"in_flight"`, `"window"`, `"frozen"`, `"disabled_all"`, `"verifier_reserve_pct"`, `"verifier_reserve_active"`} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("BucketStatus JSON missing %s", key)
		}
	}
	twoAnth := append(slices.Clone(models), lsclient.ModelInfo{Label: "Claude Dropdown Extra", ModelEnum: "MODEL_CLAUDE_DROPDOWN", BucketID: "claude-dropdown", QuotaKnown: true, QuotaPct: 25})
	bc.UpdateFromModels(twoAnth)
	if !bc.IsVerifierReserveActive(synthBucket3P) || bc.TryAcquireForRole(synthBucket3P, RoleWorker) {
		t.Fatal("multi-bucket 3P split must keep 3p_reserve verifier reserve active")
	}
	if bc.IsVerifierReserveActive("claude-dropdown") || !bc.TryAcquireForRole("claude-dropdown", RoleWorker) {
		t.Fatal("non-3p_reserve bucket must not activate verifier reserve")
	}
	bc.ReleaseBucket("claude-dropdown", false)

	setBucketQuota(models, synthBucket3P, 1.5, now.Add(20*time.Second))
	bc.UpdateFromModels(models)
	if !bc.IsBucketFrozen(synthBucket3P) || !bc.IsBucketDegradedQuota(synthBucket3P) || bc.TryAcquireForRole(synthBucket3P, RoleVerifier) || !bc.IsFamilyExhausted("anthropic") || bc.ResetAt(synthBucket3P).IsZero() {
		t.Fatal("unexpected hard freeze state at 1.5%")
	}
	now = now.Add(25 * time.Second)
	if bc.IsBucketFrozen(synthBucket3P) || bc.IsVerifierReserveActive(synthBucket3P) || !bc.TryAcquireForRole(synthBucket3P, RoleWorker) {
		t.Fatal("expected reset expiry to clear freeze and reserve")
	}
	bc.ReleaseBucket(synthBucket3P, false)
	if bc.RecordBucket429(synthBucketAlpha) != 1 || bc.RecordBucket429(synthBucketAlpha) != 2 || bc.Recent429Count(synthBucketAlpha) != 2 {
		t.Fatal("rolling 429 count mismatch")
	}
	now = now.Add(61 * time.Second)
	if bc.Recent429Count(synthBucketAlpha) != 0 {
		t.Fatal("expected 429 window expiry after 61s")
	}
	bc.MarkDeferredBucket(synthBucketAlpha)
	if !bc.HasWaiters() {
		t.Fatal("expected HasWaiters=true")
	}
	bc.ClearDeferredBucket(synthBucketAlpha)
	if bc.HasWaiters() || len(bc.ModelsSnapshot()) != len(models) || len(bc.AllStatuses()) == 0 {
		t.Fatal("unexpected waiters/snapshot state")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				if bc.TryAcquireForRole(synthBucketAlpha, RoleWorker) {
					bc.ReleaseBucket(synthBucketAlpha, j%5 == 0)
				}
				_ = bc.AllStatuses()
				_ = bc.ModelsSnapshot()
			}
		}()
	}
	wg.Wait()
}

func TestCascadeExplicitPinBypassAnd3PWarning(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeCatalogWith(now, map[string]float64{synthBucketLite: 0, synthBucketFlashNext: 0, synthBucket3P: 20})
	for _, tc := range []struct {
		req, enum string
		warn      bool
	}{
		{"gemini-3.5-flash-lite", synthCodeLite, false}, {"flash-3.5-lite", synthCodeLite, false}, {synthCodeLite, synthCodeLite, false},
		{"opus-high", synthCodeOpusHigh, true}, {"flash-next", synthCodeFlashNext, false}, {"gemini-flash-next", synthCodeFlashNext, false}, {synthCodeFlashNext, synthCodeFlashNext, false},
	} {
		dec := mustCascade(t, tc.req, models, CascadeRequest{Requested: tc.req, Role: RoleWorker, Now: now}, tc.enum, "pinned")
		if dec.Cascaded || (tc.warn && dec.Warning == "") {
			t.Fatalf("%s: cascaded=%v warn=%q", tc.req, dec.Cascaded, dec.Warning)
		}
	}
	if IsLiteCascadeQuery("flash-next") || IsLiteCascadeQuery(synthCodeFlashNext) {
		t.Fatal("explicit flash-next must have IsLiteCascadeQuery=false")
	}
	if decLite := mustCascade(t, "logical-flash-lite", makeCatalogWith(now, map[string]float64{synthBucketLite: 0}), CascadeRequest{Requested: "flash-lite", Role: RoleWorker, Now: now}, synthCodeFlashNext, "op_a"); !decLite.Cascaded {
		t.Fatal("expected Cascaded=true for logical flash-lite")
	}
}

func TestCascadeOpAAnd3PWorkerOverflowOnly(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, role, tier, wantEnum, wantOp string
		quotas                             map[string]float64
		noAnth                             bool
	}{
		{"flash_next_frozen_to_alpha_med", RoleWorker, CostTierStandard, synthCodeAlphaMed, "op_a", map[string]float64{synthBucketFlashNext: 0}, false},
		{"call_frozen_to_beta_low", RoleWorker, CostTierStandard, synthCodeBetaLow, "op_a", map[string]float64{synthBucketFlashNext: 0, synthBucketAlpha: 0}, false},
		{"all_google_frozen_3p_35_blocked", RoleWorker, CostTierStandard, "", "", map[string]float64{synthBucketFlashNext: 0, synthBucketAlpha: 0, synthBucketBetaWTU: 0, synthBucket3P: 35}, true},
		{"all_google_frozen_3p_60_overflow", RoleWorker, CostTierStandard, synthCodeOpusLow, "op_a", map[string]float64{synthBucketFlashNext: 0, synthBucketAlpha: 0, synthBucketBetaWTU: 0, synthBucket3P: 60}, false},
		{"orchestrator_default_orch", "orchestrator", "", synthCodeProOrch, "primary", nil, false},
	} {
		dec := mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), CascadeRequest{Requested: "auto", IsAuto: true, Role: tc.role, CostTier: tc.tier, Now: now}, tc.wantEnum, tc.wantOp)
		if tc.noAnth && dec.Family == "anthropic" {
			t.Fatalf("%s: worker illegally entered anthropic: %+v", tc.name, dec)
		}
	}
	shared := makeFullCascadeTestCatalog(now)
	for i := range shared {
		if shared[i].ModelEnum == synthCodeAlphaMed {
			shared[i].BucketID = synthBucketFlashNext
		}
	}
	setBucketQuota(shared, synthBucketFlashNext, 0.0, now.Add(10*time.Hour))
	mustCascade(t, "1_rung_per_bucket", shared, cascAuto(CostTierStandard, 0, now), synthCodeBetaLow, "op_a")

	healthy := makeFullCascadeTestCatalog(now)
	bc := newBucketCtrlAt(now, healthy)
	bc.RecordBucket429(synthBucketFlashNext)
	bc.RecordBucket429(synthBucketFlashNext)
	mustCascade(t, "2x429_op_a", healthy, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Buckets: bc, Now: now}, synthCodeAlphaMed, "op_a")
}

func TestCascade3PExhaustedGoogleFallbackAndStrictCrossFamily(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	exhModels := makeCatalogWith(now, map[string]float64{synthBucket3P: 1.0})

	decW := mustCascade(t, "worker_r3_fallback", exhModels, cascSpill("opus-medium", RoleWorker, now), "", "3p_google_fallback")
	if !decW.FallbackFrom3P || !decW.Cascaded || decW.Family != "google" || InferModelCostRank(decW.Resolved.Label, decW.Resolved.Enum, decW.Alias) != 3 {
		t.Fatalf("worker_r3_fallback unexpected: %+v", decW)
	}
	mustCascade(t, "worker_r2_fallback", exhModels, cascSpill("opus-low", RoleWorker, now), synthCodeFlashNext, "3p_google_fallback")
	if decV1 := mustCascade(t, "ver_avoid_alpha", exhModels, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"alpha"}, Now: now}, "", "3p_google_fallback"); !decV1.FallbackFrom3P || decV1.Family != "google" || decV1.Checkpoint == "alpha" {
		t.Fatalf("ver_avoid_alpha unexpected: %+v", decV1)
	}
	cong := mkCong(false,
		poolRow{synthCodeProNext, "pool-c", "degraded", 0.59, false, nil},
		poolRow{synthCodeProOrch, "pool-c", "degraded", 0.693, false, nil},
		poolRow{synthCodeBetaXHigh, "pool-c", "degraded", 1.0, false, nil},
		poolRow{synthCodeAlphaXHigh, "pool-a", "fast", 0, false, nil},
	)
	if decV2 := mustCascade(t, "ver_avoid_beta_degraded", exhModels, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"beta"}, Congestion: cong, Now: now}, synthCodeAlphaXHigh, "3p_google_fallback"); !decV2.FallbackFrom3P {
		t.Fatal("expected FallbackFrom3P=true")
	}
	if _, err := ResolveModelWithCascadeFromModels(exhModels, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, RequireStrictCrossFamily: true, Now: now}); !errors.Is(err, ErrStrictCrossFamilyExhausted) {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted, got %v", err)
	}
	if decRest := mustCascade(t, "ver_auto_restore", makeCatalogWith(now, map[string]float64{synthBucket3P: 45.0}), cascSpill("opus-high", RoleVerifier, now), synthCodeOpusHigh, "primary"); decRest.FallbackFrom3P || decRest.Cascaded {
		t.Fatalf("expected clean restore: %+v", decRest)
	}
}

func TestCascadeOpBWTUSoftThrottleAndNoUpweight(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvWTUSoftOffloadPct, "10")
	t.Setenv(EnvWTUOpBFloorPct, "35")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	if d := mustCascade(t, "beta_soft_offload", makeCatalogWith(now, map[string]float64{synthBucketBetaWTU: 10}), cascSpill("beta-xhigh", RoleWorker, now), "", "wtu_soft_offload"); !d.Cascaded || (d.Resolved.Enum != synthCodeFlashNext && d.Resolved.Enum != synthCodeAlphaXHigh) {
		t.Fatalf("beta_soft_offload unexpected: %+v", d)
	}
	mustCascade(t, "beta_soft_offload_pro_next", makeCatalogWith(now, map[string]float64{synthBucketBetaWTU: 10, synthBucketAlpha: 0, synthBucketFlashNext: 0}), cascSpill("beta-xhigh", RoleWorker, now), synthCodeProNext, "wtu_soft_offload")
	mustCascade(t, "beta_op_b", makeCatalogWith(now, map[string]float64{synthBucketBetaWTU: 10, synthBucketAlpha: 0, synthBucketFlashNext: 0, synthBucketProNext: 0}), cascSpill("beta-xhigh", RoleWorker, now), synthCodeBetaHigh, "op_b")
	if d := mustCascade(t, "call_no_op_b", makeCatalogWith(now, map[string]float64{synthBucketAlpha: 10, synthBucketFlashNext: 10, synthBucketBetaWTU: 10}), cascSpill("alpha-high", RoleWorker, now), "", ""); d.Operator == "op_b" {
		t.Fatalf("call bucket triggered op_b: %+v", d)
	}
	tpModels := makeCatalogWith(now, map[string]float64{synthBucket3P: 20})
	if d := mustCascade(t, "peer2_downweights_opus", tpModels, cascSpill("peer2-high", RoleVerifier, now), "", "op_b"); d.Checkpoint != "opus" {
		t.Fatalf("expected opus, got %+v", d)
	}
	mustCascade(t, "opus_high_downshifts", tpModels, cascSpill("opus-high", RoleVerifier, now), synthCodeOpusMed, "op_b")
	if d := mustCascade(t, "opus_low_no_upweight", tpModels, cascSpill("opus-low", RoleVerifier, now), "", ""); d.Checkpoint != "opus" || ModelWTUWeight(d.Resolved.Label, d.Resolved.Enum, "") > 1.0 {
		t.Fatalf("Op B must never up-weight Opus->Peer: %+v", d)
	}
}

func TestCascadeOpDDisabledAndFullOpusOutage(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	single := makeCatalogWith(now, nil, synthCodeProNext, synthCodeOpusHigh)
	mustCascade(t, "opd_pro_next_to_orch", single, cascSpill("pro-next", RoleWorker, now), synthCodeProOrch, "op_d")
	mustCascade(t, "opd_opus_high_to_med", single, cascSpill("opus-high", RoleVerifier, now), synthCodeOpusMed, "op_d")

	outage := makeCatalogWith(now, map[string]float64{synthBucket3P: 25}, synthCodeOpusLow, synthCodeOpusMed, synthCodeOpusHigh, synthCodeOpusMax)
	if d := mustCascade(t, "opus_outage_peer2", outage, cascSpill("opus-high", RoleVerifier, now), "", "op_d"); d.Checkpoint != "peer-v2" {
		t.Fatalf("expected peer-v2, got %+v", d)
	}
	if d := mustCascade(t, "opus_outage_worker_google", outage, cascSpill("opus-high", RoleWorker, now), "", ""); !d.FallbackFrom3P || d.Family != "google" {
		t.Fatalf("expected worker Google fallback: %+v", d)
	}
	disableEnums(outage, synthCodePeer2Low, synthCodePeer2Med, synthCodePeer2High, synthCodePeer2XHigh, synthCodePeer2Max)
	if d := mustCascade(t, "opus_outage_peer1", outage, cascSpill("opus-high", RoleVerifier, now), "", "op_d"); d.Checkpoint != "peer-v1" {
		t.Fatalf("expected peer-v1, got %+v", d)
	}
	disableEnums(outage, synthCodePeer1Low, synthCodePeer1Med, synthCodePeer1High, synthCodePeer1Max)
	if d := mustCascade(t, "all_3p_disabled_google", outage, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"alpha"}, Now: now}, "", "3p_google_fallback"); !d.FallbackFrom3P || d.Checkpoint == "alpha" {
		t.Fatalf("expected non-alpha Google fallback: %+v", d)
	}
}

func TestCascadeOpCCongestionAndOverlapRejection(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	w := func(k string, v float64) map[string]float64 { return map[string]float64{k: v} }
	congAlpha := mkCong(false,
		poolRow{synthCodeAlphaHigh, "pool-a", "degraded", 1, false, w("pool-a", 1)},
		poolRow{synthCodeFlashNext, "pool-a", "fast", 0, false, w("pool-a", 1)},
		poolRow{synthCodeProNext, "pool-a", "fast", 0, false, w("pool-a", 1)},
		poolRow{synthCodeBetaMed, "pool-c", "fast", 0, false, w("pool-c", 1)},
	)
	if ov := congAlpha.PoolOverlap(synthCodeAlphaHigh, "", synthCodeFlashNext, ""); ov != 1.0 {
		t.Fatalf("alpha/flash-next overlap = %v, want 1.0", ov)
	}
	congPoolC := mkCong(false,
		poolRow{synthCodeBetaXHigh, "pool-c", "degraded", 1, false, w("pool-c", 1)},
		poolRow{synthCodeProOrch, "pool-c", "degraded", 0.693, false, map[string]float64{"pool-c": 0.693, "pool-a": 0.307}},
		poolRow{synthCodeProNext, "pool-c", "degraded", 0.59, false, map[string]float64{"pool-c": 0.59, "pool-d": 0.41}},
		poolRow{synthCodeFlashNext, "pool-a", "fast", 0, false, w("pool-a", 1)},
		poolRow{synthCodeAlphaXHigh, "pool-a", "fast", 0, false, w("pool-a", 1)},
	)
	staleCong := congPoolC
	staleCong.Stale = true
	congOpus := mkCong(false,
		poolRow{synthCodeOpusHigh, "3p:opus", "degraded", 1, true, w("3p:opus", 1)},
		poolRow{synthCodePeer2High, "3p:peer-v2", "fast", 0, true, w("3p:peer-v2", 1)},
	)

	for _, tc := range []struct {
		name, enum, wantOp, notOp string
		quotas                    map[string]float64
		req                       CascadeRequest
	}{
		{"reject_alpha_overlap", synthCodeBetaMed, "op_c", "", nil, CascadeRequest{Requested: "alpha-high", Role: RoleWorker, AllowSpillover: true, Congestion: congAlpha, Now: now}},
		{"skip_pro_pick_flash_next", synthCodeFlashNext, "op_c", "", nil, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, WorkerWidth: 3, Congestion: congPoolC, Now: now}},
		{"stale_fails_open", "", "", "op_c", nil, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, Congestion: staleCong, Now: now}},
		{"opus_upweight_3p_60", synthCodePeer2High, "op_c", "", map[string]float64{synthBucket3P: 60}, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congOpus, Now: now}},
		{"opus_no_upweight_3p_38", synthCodeOpusHigh, "", "op_c", map[string]float64{synthBucket3P: 38}, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congOpus, Now: now}},
		{"opus_no_upweight_default_3p_30", synthCodeOpusHigh, "primary", "op_c", map[string]float64{synthBucket3P: 30}, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congOpus, Now: now}},
	} {
		if d := mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, tc.enum, tc.wantOp); tc.notOp != "" && d.Operator == tc.notOp {
			t.Fatalf("%s: unexpected operator %q", tc.name, d.Operator)
		}
	}
	t.Setenv(EnvWTUOpBFloorPct, "35")
	if d := mustCascade(t, "opus_no_upweight_op_b_3p_30", makeCatalogWith(now, map[string]float64{synthBucket3P: 30}), CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congOpus, Now: now}, synthCodeOpusMed, "op_b"); d.Operator == "op_c" {
		t.Fatalf("opus_no_upweight_op_b_3p_30: unexpected operator %q", d.Operator)
	}
	t.Setenv(EnvWTUOpBFloorPct, "")
}

func TestCascadeHeadroomTTRScoring(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, tier, enum, op string
		quotas               map[string]float64
		disabled             []string
	}{
		{"healthy_primary_90_vs_100", CostTierStandard, synthCodeFlashNext, "primary", map[string]float64{synthBucketFlashNext: 90, synthBucketAlpha: 100}, nil},
		{"next_holds_at_80_vs_100", CostTierStandard, synthCodeFlashNext, "primary", map[string]float64{synthBucketFlashNext: 80, synthBucketAlpha: 100}, nil},
		{"next_paces_sec_at_35_vs_100", CostTierStandard, synthCodeAlphaMed, "score", map[string]float64{synthBucketFlashNext: 35, synthBucketAlpha: 100}, nil},
		{"next_reclaims_at_12_vs_20", CostTierStandard, synthCodeFlashNext, "primary", map[string]float64{synthBucketFlashNext: 12, synthBucketAlpha: 20, synthBucketBetaWTU: 20}, nil},
		{"next_paces_beta_at_12_vs_60", CostTierStandard, synthCodeBetaLow, "score", map[string]float64{synthBucketFlashNext: 12, synthBucketAlpha: 20, synthBucketBetaWTU: 60}, nil},
		{"drain_18_promotes_alpha_med", CostTierStandard, synthCodeAlphaMed, "score", map[string]float64{synthBucketFlashNext: 18, synthBucketAlpha: 100}, nil},
		{"crit_6_ft_disabled_promotes_beta_xhigh", CostTierCritical, synthCodeBetaXHigh, "score", map[string]float64{synthBucketProNext: 6, synthBucketAlpha: 90, synthBucketFlashNext: 100}, []string{synthCodeProOrch, synthCodeAlphaXHigh, synthCodeFlashNext}},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas, tc.disabled...), cascAuto(tc.tier, 0, now), tc.enum, tc.op)
	}
	t.Setenv(EnvCriticalOffloadPct, "3")
	mustCascade(t, "crit_3_offloads_flash_next", makeCatalogWith(now, map[string]float64{synthBucketProNext: 3, synthBucketAlpha: 90, synthBucketFlashNext: 100}), cascAuto(CostTierCritical, 0, now), synthCodeFlashNext, "orchestrator_offload")
	mustCascade(t, "crit_3_skewed_offloads_alpha_xhigh", makeCatalogWith(now, map[string]float64{synthBucketProNext: 3, synthBucketAlpha: 100, synthBucketFlashNext: 25}), cascAuto(CostTierCritical, 0, now), synthCodeAlphaXHigh, "orchestrator_offload")
	t.Setenv(EnvCriticalOffloadPct, "")
}

func TestCascadeMidLeaseStickinessAndBypass(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, enum, op string
		quotas         map[string]float64
		req            CascadeRequest
		fb             bool
	}{
		{"cooldown_lt_90s", synthCodeFlashNext, "sticky_keep", map[string]float64{synthBucketFlashNext: 18, synthBucketAlpha: 100}, cascWarm("auto", synthCodeFlashNext, 30*time.Second, 0, now), false},
		{"switch_cap_blocks", synthCodeFlashNext, "sticky_keep", map[string]float64{synthBucketFlashNext: 18, synthBucketAlpha: 100}, cascWarm("auto", synthCodeFlashNext, 5*time.Minute, MaxHorizontalSwitchesPerLease, now), false},
		{"hard_freeze_bypasses", synthCodeAlphaMed, "op_a", map[string]float64{synthBucketFlashNext: 0.0, synthBucketAlpha: 100}, cascWarm("auto", synthCodeFlashNext, 5*time.Second, MaxHorizontalSwitchesPerLease, now), false},
		{"warm_3p_25_keeps", synthCodeOpusHigh, "sticky_keep", map[string]float64{synthBucket3P: 25}, cascWarm("opus-high", synthCodeOpusHigh, 0, 0, now), false},
		{"warm_3p_1_bypasses", "", "3p_google_fallback", map[string]float64{synthBucket3P: 1}, cascWarm("opus-high", synthCodeOpusHigh, 5*time.Second, MaxHorizontalSwitchesPerLease, now), true},
	} {
		if d := mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, tc.enum, tc.op); tc.fb && !d.FallbackFrom3P {
			t.Fatalf("%s: expected FallbackFrom3P=true", tc.name)
		}
	}
	models429 := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 80, synthBucketAlpha: 100})
	bc := newBucketCtrlAt(now, models429)
	bc.RecordBucket429(synthBucketFlashNext)
	bc.RecordBucket429(synthBucketFlashNext)
	r429 := cascWarm("auto", synthCodeFlashNext, 5*time.Second, MaxHorizontalSwitchesPerLease, now)
	r429.Buckets = bc
	mustCascade(t, "2x429_bypasses_stickiness", models429, r429, synthCodeAlphaMed, "op_a")
}

func TestEscalationSelectNextVerticalRungAndMaxRankCap(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, curEnum, role, wantEnum, wantFam string
		maxRank                                int
		strict, wantOK, wantFB, noAlpha        bool
		avoid, disabled                        []string
		quotas                                 map[string]float64
	}{
		{"r1_to_r2_flash_next", synthCodeLite, RoleWorker, synthCodeFlashNext, "google", 2, false, true, false, false, nil, nil, nil},
		{"max_rank_2_cap", synthCodeFlashNext, RoleWorker, "", "", 2, false, false, false, false, nil, nil, nil},
		{"skip_disabled_alpha_high", synthCodeFlashNext, RoleWorker, synthCodeBetaHigh, "google", 3, false, true, false, false, nil, []string{synthCodeAlphaHigh}, nil},
		{"worker_no_3p_at_30", synthCodeFlashNext, RoleWorker, "", "", 3, false, false, false, false, nil, nil, map[string]float64{synthBucketAlpha: 0, synthBucketBetaWTU: 0, synthBucket3P: 30}},
		{"worker_3p_overflow_at_60", synthCodeFlashNext, RoleWorker, synthCodeOpusMed, "anthropic", 3, false, true, false, false, nil, nil, map[string]float64{synthBucketAlpha: 0, synthBucketBetaWTU: 0, synthBucket3P: 60}},
		{"exhausted_ver_google_fallback", synthCodeOpusHigh, RoleVerifier, "", "google", 0, false, true, true, true, []string{"alpha"}, nil, map[string]float64{synthBucket3P: 1}},
		{"strict_cross_family_refuses", synthCodeOpusHigh, RoleVerifier, "", "", 0, true, false, false, false, nil, nil, map[string]float64{synthBucket3P: 1}},
	} {
		m := makeCatalogWith(now, tc.quotas, tc.disabled...)
		alias, enum, _, fam, _, fb, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: tc.curEnum, Role: tc.role, MaxRank: tc.maxRank, RequireStrictCrossFamily: tc.strict,
			AvoidCheckpoints: tc.avoid, Models: m, Buckets: newBucketCtrlAt(now, m),
		})
		if ok != tc.wantOK || (tc.wantEnum != "" && enum != tc.wantEnum) || (tc.wantFam != "" && fam != tc.wantFam) || fb != tc.wantFB || (tc.noAlpha && InferModelCheckpoint("", enum, alias) == "alpha") {
			t.Fatalf("%s: got alias=%q enum=%q fam=%q fb=%v ok=%v", tc.name, alias, enum, fam, fb, ok)
		}
	}
}

func TestEnrichedModelInfoJSONAndMetadataForAPI(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := []lsclient.ModelInfo{
		{Label: "Claude Opus (High)", ModelEnum: synthCodeOpusHigh, QuotaKnown: true, QuotaPct: 25, ResetTime: now.Add(6 * time.Hour).Format(time.RFC3339)},
		{Label: "Gemini Beta (XHigh)", ModelEnum: synthCodeBetaXHigh, BucketID: synthBucketBetaWTU, QuotaKnown: true, QuotaPct: 0.0, ResetTime: now.Add(2 * time.Hour).Format(time.RFC3339)},
	}
	bc := newBucketCtrlAt(now, models)
	enriched := ModelMetadataForAPI(models, bc, mkCong(false, poolRow{synthCodeBetaXHigh, "pool-c", "degraded", 1, false, nil}))
	if len(enriched) != 2 {
		t.Fatalf("len(enriched) = %d, want 2", len(enriched))
	}
	for idx, want := range []map[string]any{
		{"family": "anthropic", "checkpoint": "opus", "unit": "WTU", "verifier_reserve_active": true},
		{"bucket_id": synthBucketBetaWTU, "frozen": true, "serving_pool": "pool-c", "congestion_bucket": "degraded", "degraded_arm_share": float64(1), "cost_rank": float64(4)},
	} {
		raw, _ := json.Marshal(enriched[idx])
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		if bid, _ := m["bucket_id"].(string); bid == "" {
			t.Fatalf("missing bucket_id in %s", raw)
		}
		for k, v := range want {
			if m[k] != v {
				t.Fatalf("idx=%d key %q = %#v, want %#v", idx, k, m[k], v)
			}
		}
	}
	ls := newFakeSwarmLS()
	ls.setModels(makeFullCascadeTestCatalog(now))
	if dec, err := ResolveModelWithCascade(context.Background(), ls, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Buckets: bc, Now: now}); err != nil || dec.Resolved.Enum != synthCodeFlashNext {
		t.Fatalf("ResolveModelWithCascade = %+v err=%v", dec, err)
	}
}

func TestEscalationAnthropicVerifierNoDowngradeFromRank4Peer(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeCatalogWith(now, map[string]float64{synthBucket3P: 60})
	bc := newBucketCtrlAt(now, models)
	for _, tc := range []struct {
		cur, want string
		wantOK    bool
	}{
		{synthCodePeer2XHigh, "", false},
		{synthCodePeer2Max, "", false},
		{synthCodePeer1Max, "", false},
		{synthCodePeer2Low, synthCodeOpusMed, true},
		{synthCodePeer2High, synthCodeOpusHigh, true},
	} {
		_, enum, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{CurrentEnum: tc.cur, Role: RoleVerifier, Models: models, Buckets: bc})
		if ok != tc.wantOK || enum != tc.want {
			t.Fatalf("%s: got enum=%q ok=%v, want enum=%q ok=%v", tc.cur, enum, ok, tc.want, tc.wantOK)
		}
	}
}

func TestCascadeExpiredResetClearsFreezeThrottleAndReserve(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	past, future := now.Add(-5*time.Second), now.Add(5*time.Hour)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, synthBucketLite, 0, past)
	setBucketQuota(models, synthBucketFlashNext, 1, past)
	setBucketQuota(models, synthBucketBetaWTU, 10, past)
	mustCascade(t, "expired_lite", models, CascadeRequest{Requested: "flash-lite", Role: RoleWorker, Now: now}, synthCodeLite, "primary")
	mustCascade(t, "expired_std", models, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")
	mustCascade(t, "expired_wtu", models, cascSpill("beta-xhigh", RoleWorker, now), synthCodeBetaXHigh, "primary")

	w := func(k string) map[string]float64 { return w1(k, 1) }
	cong := mkCong(false, poolRow{synthCodeAlphaHigh, "pool-a", "degraded", 1, false, w("pool-a")}, poolRow{synthCodeProNext, "pool-c", "fast", 0, false, w("pool-c")})
	mustCascade(t, "expired_opc", models, CascadeRequest{Requested: "alpha-high", Role: RoleWorker, AllowSpillover: true, Congestion: cong, Now: now}, synthCodeProNext, "op_c")
	for _, b := range []string{synthBucketAlpha, synthBucketFlashNext, synthBucketBetaWTU} {
		setBucketQuota(models, b, 0, future)
	}
	setBucketQuota(models, synthBucket3P, 1, past)
	mustCascade(t, "expired_3p_overflow", models, cascAuto(CostTierStandard, 0, now), synthCodeOpusLow, "op_a")
}

func TestFlashTrustPeerLoadSpreadAndCriticalOffload(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if DefaultFlashTrustPeerPenalty != 0.15 {
		t.Fatalf("DefaultFlashTrustPeerPenalty = %v, want 0.15", DefaultFlashTrustPeerPenalty)
	}
	for bid, want := range map[string]bool{
		synthBucketAlpha: true, synthBucketFlashNext: true, "  SYNTH-ALPHA-FLASH  ": true,
		"": false, synthBucketLite: false, synthBucketProNext: false, synthBucketBetaWTU: false, synthBucket3P: false,
	} {
		if isFlashTrustBucket(bid) != want {
			t.Fatalf("isFlashTrustBucket(%q) = %v", bid, !want)
		}
	}

	ftSkew := makeCatalogWith(now, map[string]float64{synthBucketAlpha: 80, synthBucketFlashNext: 100})
	mustCascade(t, "complex_wide_primary_flash_next", ftSkew, cascAuto(CostTierComplex, 8, now), synthCodeFlashNext, "primary")
	mustCascade(t, "gver_alpha_high_spread", ftSkew, cascSpill("alpha-high", RoleVerifier, now), synthCodeFlashNext, "score")
	mustCascade(t, "gver_alpha_xhigh_spread", ftSkew, cascSpill("alpha-xhigh", RoleVerifier, now), synthCodeFlashNext, "score")

	alphaXModels := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 0, synthBucketProNext: 0}, synthCodeAlphaHigh, synthCodeAlphaMed, synthCodeAlphaLow)
	mustCascade(t, "gver_flash_next_frozen_alpha_xhigh", alphaXModels, cascSpill("flash-next", RoleVerifier, now), synthCodeAlphaXHigh, "op_a")
	mustCascade(t, "wide_flash_next_frozen_alpha_xhigh", alphaXModels, cascAuto(CostTierComplex, 8, now), synthCodeAlphaXHigh, "")

	congOrch := mkCong(false,
		poolRow{synthCodeProNext, "pool-c", "degraded", 0.59, false, w1("pool-c", 0.59)},
		poolRow{synthCodeProOrch, "pool-c", "degraded", 0.69, false, w1("pool-c", 0.69)},
		poolRow{synthCodeFlashNext, "pool-a", "fast", 0, false, w1("pool-a", 1)},
		poolRow{synthCodeAlphaXHigh, "pool-a", "fast", 0, false, w1("pool-a", 1)},
		poolRow{synthCodeBetaXHigh, "pool-c", "degraded", 1, false, w1("pool-c", 1)},
	)
	congAlphaX := mkCong(false,
		poolRow{synthCodeProNext, "pool-c", "degraded", 0.59, false, w1("pool-c", 0.59)},
		poolRow{synthCodeAlphaXHigh, "pool-a", "degraded", 0.80, false, w1("pool-a", 1)},
		poolRow{synthCodeFlashNext, "pool-fn", "fast", 0, false, w1("pool-fn", 1)},
	)

	t.Setenv(EnvCriticalOffloadPct, "3")
	for _, tc := range []struct {
		name, enum, op string
		quotas         map[string]float64
		req            CascadeRequest
	}{
		{"crit_60_stays_primary", synthCodeProNext, "primary", map[string]float64{synthBucketProNext: 60, synthBucketAlpha: 100}, cascAuto(CostTierCritical, 0, now)},
		{"crit_30_stays_primary_no_50_cliff", synthCodeProNext, "primary", map[string]float64{synthBucketProNext: 30, synthBucketAlpha: 40, synthBucketFlashNext: 40}, cascAuto(CostTierCritical, 0, now)},
		{"crit_3_auto_offload", synthCodeFlashNext, "orchestrator_offload", map[string]float64{synthBucketProNext: 3, synthBucketAlpha: 85, synthBucketFlashNext: 100}, cascAuto(CostTierCritical, 0, now)},
		{"crit_3_spill_offload", synthCodeFlashNext, "orchestrator_offload", map[string]float64{synthBucketProNext: 3, synthBucketAlpha: 85, synthBucketFlashNext: 100}, cascSpill("pro-next", RoleWorker, now)},
		{"crit_3_skewed_alpha_xhigh", synthCodeAlphaXHigh, "orchestrator_offload", map[string]float64{synthBucketProNext: 3, synthBucketAlpha: 100, synthBucketFlashNext: 25}, cascAuto(CostTierCritical, 0, now)},
		{"crit_3_pinned", synthCodeProNext, "pinned", map[string]float64{synthBucketProNext: 3}, CascadeRequest{Requested: "pro-next", Role: RoleWorker, Now: now}},
		{"crit_3_warm_cool", synthCodeProNext, "sticky_keep", map[string]float64{synthBucketProNext: 3}, cascWarm("auto:critical", synthCodeProNext, 30*time.Second, 0, now)},
		{"crit_3_warm_ready", synthCodeFlashNext, "orchestrator_offload", map[string]float64{synthBucketProNext: 3}, cascWarm("auto:critical", synthCodeProNext, 120*time.Second, 0, now)},
		{"crit_3_cong_orch", synthCodeFlashNext, "orchestrator_offload", map[string]float64{synthBucketProNext: 3}, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Congestion: congOrch, Now: now}},
		{"crit_3_cong_alpha_x", synthCodeFlashNext, "orchestrator_offload", map[string]float64{synthBucketProNext: 3}, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Congestion: congAlphaX, Now: now}},
		{"crit_70_cong_opc_flash_next", synthCodeFlashNext, "op_c", map[string]float64{synthBucketProNext: 70}, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Congestion: congOrch, Now: now}},
		{"crit_0_freeze_flash_next", synthCodeFlashNext, "op_a", map[string]float64{synthBucketProNext: 0}, cascAuto(CostTierCritical, 0, now)},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, tc.enum, tc.op)
	}
	t.Setenv(EnvCriticalOffloadPct, "")
}

func TestFlashTrustAlphaXHighWorkerSpreadsToFlashNextBeforeBetaWTU(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, enum, op string
		quotas         map[string]float64
	}{
		{"alpha_xhigh_90_promotes_flash_next_when_next_full", synthCodeFlashNext, "score", map[string]float64{synthBucketAlpha: 90, synthBucketFlashNext: 100, synthBucketProNext: 70, synthBucketBetaWTU: 100}},
		{"alpha_xhigh_90_holds_when_next_ahead", synthCodeAlphaXHigh, "primary", map[string]float64{synthBucketAlpha: 90, synthBucketFlashNext: 50, synthBucketProNext: 50, synthBucketBetaWTU: 90}},
		{"alpha_xhigh_80_spread_flash_next", synthCodeFlashNext, "score", map[string]float64{synthBucketAlpha: 80, synthBucketFlashNext: 100, synthBucketBetaWTU: 100}},
		{"alpha_xhigh_0_op_a_pro_next_first", synthCodeProNext, "op_a", map[string]float64{synthBucketAlpha: 0, synthBucketProNext: 80, synthBucketFlashNext: 100, synthBucketBetaWTU: 100}},
		{"alpha_xhigh_pro_frozen_op_a_flash_next", synthCodeFlashNext, "op_a", map[string]float64{synthBucketAlpha: 0, synthBucketProNext: 0, synthBucketFlashNext: 100, synthBucketBetaWTU: 100}},
		{"all_call_frozen_beta_xhigh", synthCodeBetaXHigh, "op_a", map[string]float64{synthBucketAlpha: 0, synthBucketProNext: 0, synthBucketFlashNext: 0, synthBucketBetaWTU: 100}},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), cascSpill("alpha-xhigh", RoleWorker, now), tc.enum, tc.op)
	}
}

func TestWTUSoftOffload_QuotaAndContextGate(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		env  string
		want float64
	}{{"", DefaultWTUSoftOffloadPct}, {"bad-float", DefaultWTUSoftOffloadPct}, {"-5", 0}, {"125", 100}, {"10", 10}, {"45", 45}} {
		t.Setenv(EnvWTUSoftOffloadPct, tc.env)
		if got := WTUSoftOffloadPct(); got != tc.want {
			t.Fatalf("WTUSoftOffloadPct(%q) = %v, want %v", tc.env, got, tc.want)
		}
	}
	t.Setenv(EnvWTUSoftOffloadPct, "10")
	t.Setenv(EnvWTUOpBFloorPct, "35")
	for _, tc := range []struct {
		name, enum, op string
		quotas         map[string]float64
		req            CascadeRequest
	}{
		{"above_10_promotes_next_when_next_healthy", synthCodeFlashNext, "score", map[string]float64{synthBucketBetaWTU: 40, synthBucketAlpha: 85, synthBucketFlashNext: 90}, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"quota_40_40k_primary_when_next_ahead", synthCodeBetaXHigh, "primary", map[string]float64{synthBucketBetaWTU: 40, synthBucketProNext: 10, synthBucketFlashNext: 10, synthBucketAlpha: 15}, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"quota_36_40k_primary_when_next_ahead", synthCodeBetaXHigh, "primary", map[string]float64{synthBucketBetaWTU: 36, synthBucketProNext: 5, synthBucketFlashNext: 5, synthBucketAlpha: 5}, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"quota_35_intra_bucket_op_b_no_offload", synthCodeBetaHigh, "op_b", map[string]float64{synthBucketBetaWTU: 35, synthBucketProNext: 5, synthBucketFlashNext: 5, synthBucketAlpha: 5}, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"quota_15_low_primary_no_offload", synthCodeBetaLow, "primary", map[string]float64{synthBucketBetaWTU: 15, synthBucketProNext: 5, synthBucketFlashNext: 5, synthBucketAlpha: 5}, CascadeRequest{Requested: "beta-low", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"quota_10_offload_flash_next", synthCodeFlashNext, "wtu_soft_offload", map[string]float64{synthBucketBetaWTU: 10, synthBucketAlpha: 85, synthBucketFlashNext: 90}, cascSpill("beta-xhigh", RoleWorker, now)},
		{"quota_10_skewed_alpha_xhigh", synthCodeAlphaXHigh, "wtu_soft_offload", map[string]float64{synthBucketBetaWTU: 10, synthBucketProNext: 20, synthBucketAlpha: 95, synthBucketFlashNext: 40}, cascSpill("beta-xhigh", RoleWorker, now)},
		{"quota_10_call_frozen_op_b", synthCodeBetaHigh, "op_b", map[string]float64{synthBucketBetaWTU: 10, synthBucketProNext: 0, synthBucketAlpha: 0, synthBucketFlashNext: 0}, cascSpill("beta-xhigh", RoleWorker, now)},
		{"quota_5_call_frozen_op_b", synthCodeBetaHigh, "op_b", map[string]float64{synthBucketBetaWTU: 5, synthBucketProNext: 0, synthBucketAlpha: 0, synthBucketFlashNext: 0}, cascSpill("beta-xhigh", RoleWorker, now)},
		{"ctx_80k_offload_flash_next", synthCodeFlashNext, "wtu_soft_offload", map[string]float64{synthBucketBetaWTU: 95, synthBucketAlpha: 90, synthBucketFlashNext: 95}, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: DefaultWTUOffloadCtxTokens, Now: now}},
		{"warm_cooldown_holds", synthCodeBetaXHigh, "sticky_keep", map[string]float64{synthBucketBetaWTU: 8, synthBucketAlpha: 90, synthBucketFlashNext: 95}, cascWarm("beta-xhigh", synthCodeBetaXHigh, 30*time.Second, 0, now)},
		{"warm_post_cooldown_offloads", synthCodeFlashNext, "wtu_soft_offload", map[string]float64{synthBucketBetaWTU: 8, synthBucketAlpha: 90, synthBucketFlashNext: 95}, cascWarm("beta-xhigh", synthCodeBetaXHigh, 120*time.Second, 0, now)},
		{"hard_freeze_bypasses_next_first", synthCodeProNext, "op_a", map[string]float64{synthBucketBetaWTU: 0, synthBucketProNext: 70, synthBucketAlpha: 90, synthBucketFlashNext: 95}, cascWarm("beta-xhigh", synthCodeBetaXHigh, 10*time.Second, 0, now)},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, tc.enum, tc.op)
	}
}

func TestAnnealing_SelectNextAnnealRungAndHardWarmFloor(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if DefaultWTUOffloadCtxTokens != 80000 || AggressiveWTUOffloadCtxTokens != 48000 || DefaultAnnealStepThreshold != 12 {
		t.Fatal("unexpected annealing threshold constants")
	}
	for in, want := range map[string]string{"": "", "off": AnnealingModeOff, "DISABLED": AnnealingModeOff, "Balanced": AnnealingModeBalanced, "aggressive": AnnealingModeAggressive, "unknown": ""} {
		if got := NormalizeAnnealingMode(in); got != want {
			t.Fatalf("NormalizeAnnealingMode(%q) = %q, want %q", in, got, want)
		}
	}
	models := makeCatalogWith(now, map[string]float64{synthBucketAlpha: 85, synthBucketFlashNext: 90})
	bc := newBucketCtrlAt(now, models)
	skewed := makeCatalogWith(now, map[string]float64{synthBucketAlpha: 100, synthBucketFlashNext: 25})
	bcSkew := newBucketCtrlAt(now, skewed)
	withNextLite := append(slices.Clone(models), lsclient.ModelInfo{Label: "Gemini Nova-Lite (High)", ModelEnum: "MODEL_NOVA_LITE_NEXT", QuotaKnown: true, QuotaPct: 90})
	ann := func(cur, role, qc string, warm, lite bool, step, maxStep int, cat []lsclient.ModelInfo, ctrl *BucketQuotaController) AnnealingRequest {
		return AnnealingRequest{CurrentEnum: cur, InitialModel: "pro-next", Role: role, QuotaClass: qc, WarmLease: warm, AllowLiteFloor: lite, AnnealStep: step, MaxAnnealSteps: maxStep, Models: cat, Buckets: ctrl}
	}
	for _, tc := range []struct {
		name, wantEnum, wantAl string
		req                    AnnealingRequest
		wantOK                 bool
	}{
		{"ver_opus", "", "", ann(synthCodeOpusHigh, RoleVerifier, "", false, false, 0, 0, models, bc), false},
		{"ver_qc", "", "", ann(synthCodeOpusMed, RoleWorker, QuotaClassVerifier, false, false, 0, 0, models, bc), false},
		{"ver_google", "", "", ann(synthCodeAlphaHigh, RoleVerifier, "", false, false, 0, 0, models, bc), false},
		{"zero_token", "", "", ann(synthCodeFlashNext, RoleHealer, QuotaClassZeroToken, false, false, 0, 0, models, bc), false},
		{"max_steps", "", "", ann(synthCodeBetaXHigh, RoleWorker, "", false, false, 2, 2, models, bc), false},
		{"r4_pro_next", synthCodeFlashNext, "flash-next", ann(synthCodeProNext, RoleWorker, "", true, false, 0, 0, models, bc), true},
		{"r4_pro_orch", synthCodeFlashNext, "flash-next", ann(synthCodeProOrch, RoleWorker, "", true, false, 0, 0, models, bc), true},
		{"r4_beta_xhigh", synthCodeFlashNext, "flash-next", ann(synthCodeBetaXHigh, RoleWorker, "", true, false, 0, 0, models, bc), true},
		{"r4_skewed", synthCodeAlphaXHigh, "alpha-xhigh", ann(synthCodeBetaXHigh, RoleWorker, "", true, false, 0, 0, skewed, bcSkew), true},
		{"r3_beta_high", synthCodeFlashNext, "flash-next", ann(synthCodeBetaHigh, RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"r3_beta_med", synthCodeFlashNext, "flash-next", ann(synthCodeBetaMed, RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"r3_alpha_high", synthCodeFlashNext, "flash-next", ann(synthCodeAlphaHigh, RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"alpha_xhigh_r2", synthCodeFlashNext, "flash-next", ann(synthCodeAlphaXHigh, RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"alpha_xhigh_skewed", synthCodeAlphaMed, "alpha-medium", ann(synthCodeAlphaXHigh, RoleWorker, "", true, false, 1, 0, skewed, bcSkew), true},
		{"warm_flash_next_no_lite", "", "", ann(synthCodeFlashNext, RoleWorker, "", true, false, 0, 0, models, bc), false},
		{"warm_flash_next_no_base_lite", "", "", ann(synthCodeFlashNext, RoleWorker, "", true, true, 0, 0, models, bc), false},
		{"warm_alpha_med_no_lite", "", "", ann(synthCodeAlphaMed, RoleWorker, "", true, false, 0, 0, models, bc), false},
		{"warm_alpha_med_no_base_lite", "", "", ann(synthCodeAlphaMed, RoleWorker, "", true, true, 0, 0, models, bc), false},
		{"cold_lite", synthCodeLite, "", ann(synthCodeFlashNext, RoleWorker, "", false, true, 0, 0, models, bc), true},
		{"warm_next_gen_lite", "MODEL_NOVA_LITE_NEXT", "", ann(synthCodeFlashNext, RoleWorker, "", true, true, 0, 0, withNextLite, bc), true},
	} {
		al, en, _, _, _, ok := SelectNextAnnealRung(tc.req)
		if ok != tc.wantOK || (tc.wantEnum != "" && en != tc.wantEnum) || (tc.wantAl != "" && al != tc.wantAl) {
			t.Fatalf("%s: got al=%q en=%q ok=%v, want al=%q en=%q ok=%v", tc.name, al, en, ok, tc.wantAl, tc.wantEnum, tc.wantOK)
		}
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 25 {
				if _, _, _, _, _, ok := SelectNextAnnealRung(AnnealingRequest{CurrentEnum: synthCodeBetaXHigh, Role: RoleWorker, WarmLease: true, Models: models, Buckets: bc}); !ok {
					t.Errorf("goroutine %d anneal failed", id)
				}
				if _, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, Buckets: bc, Now: now}); err != nil {
					t.Errorf("goroutine %d cascade failed: %v", id, err)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestAsymmetricResetWindow_FlashNextNotStarved(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)
	if DefaultUrgencyHorizonHours != 20.0 {
		t.Fatalf("DefaultUrgencyHorizonHours = %v, want 20.0", DefaultUrgencyHorizonHours)
	}
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, synthBucketFlashNext, 97, now.Add(17*time.Hour+48*time.Minute))
	setBucketQuota(models, synthBucketAlpha, 76, now.Add(9*time.Hour))
	setBucketQuota(models, synthBucketBetaWTU, 10, now.Add(5*time.Hour))
	setBucketQuota(models, synthBucketProNext, 3, now.Add(5*time.Hour))
	t.Setenv(EnvWTUSoftOffloadPct, "10")
	t.Setenv(EnvCriticalOffloadPct, "3")
	for _, tc := range []struct {
		name, enum, op string
		req            CascadeRequest
	}{
		{"std_primary", synthCodeFlashNext, "primary", cascAuto(CostTierStandard, 0, now)},
		{"wide_score", synthCodeFlashNext, "score", CascadeRequest{Requested: "alpha-high", Role: RoleWorker, WorkerWidth: 8, AllowSpillover: true, Now: now}},
		{"alpha_xhigh_holds_faster_pace", synthCodeAlphaXHigh, "primary", cascSpill("alpha-xhigh", RoleWorker, now)},
		{"gver_score", synthCodeFlashNext, "score", cascSpill("alpha-high", RoleVerifier, now)},
		{"wtu_offload", synthCodeFlashNext, "wtu_soft_offload", cascSpill("beta-xhigh", RoleWorker, now)},
		{"orch_offload", synthCodeFlashNext, "orchestrator_offload", cascAuto(CostTierCritical, 0, now)},
	} {
		mustCascade(t, tc.name, models, tc.req, tc.enum, tc.op)
	}
	t.Setenv(EnvWTUSoftOffloadPct, "")
	t.Setenv(EnvCriticalOffloadPct, "")
	if al, en, _, _, _, ok := SelectNextAnnealRung(AnnealingRequest{CurrentEnum: synthCodeBetaXHigh, Role: RoleWorker, WarmLease: true, Models: models, Buckets: newBucketCtrlAt(now, models)}); !ok || en != synthCodeFlashNext || al != "flash-next" {
		t.Fatalf("anneal beta-xhigh: al=%q en=%q ok=%v", al, en, ok)
	}
	// Guard case 1: secondary bucket expiring in 1h (<= 6h) at 76% bypasses Guard 1
	// and drains ahead of Flash Next at 97% (17.8h TTR), while 76% at 9h stays on Flash Next.
	guard := makeFullCascadeTestCatalog(now)
	setBucketQuota(guard, synthBucketFlashNext, 97, now.Add(17*time.Hour+48*time.Minute))
	setBucketQuota(guard, synthBucketAlpha, 76, now.Add(1*time.Hour))
	mustCascade(t, "expiring_secondary_drains", guard, cascAuto(CostTierStandard, 0, now), synthCodeAlphaMed, "score")
	setBucketQuota(guard, synthBucketAlpha, 76, now.Add(9*time.Hour))
	mustCascade(t, "non_expiring_secondary_blocked", guard, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")

	// Guard case 2: secondary just reset to 97.5% (19h TTR) while Flash Next is at 77.6% (7.8h TTR).
	// Full 20h TTR normalization must NOT hijack Flash Next or Pro Next.
	snap2 := makeFullCascadeTestCatalog(now)
	setBucketQuota(snap2, synthBucketProNext, 95.9, now.Add(18*time.Hour+54*time.Minute))
	setBucketQuota(snap2, synthBucketFlashNext, 77.6, now.Add(7*time.Hour+48*time.Minute))
	setBucketQuota(snap2, synthBucketAlpha, 97.5, now.Add(19*time.Hour))
	setBucketQuota(snap2, synthBucketBetaWTU, 41.7, now.Add(5*time.Hour+12*time.Minute))
	mustCascade(t, "snap2_std_stays_flash_next", snap2, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")
	mustCascade(t, "snap2_wide_stays_flash_next", snap2, cascAuto(CostTierComplex, 8, now), synthCodeFlashNext, "primary")
	mustCascade(t, "snap2_gver_stays_flash_next", snap2, cascSpill("flash-next", RoleVerifier, now), synthCodeFlashNext, "primary")
	mustCascade(t, "snap2_deep_stays_pro_next", snap2, cascAuto(CostTierComplex, 3, now), synthCodeProNext, "primary")
	mustCascade(t, "snap2_crit_stays_pro_next", snap2, cascAuto(CostTierCritical, 0, now), synthCodeProNext, "primary")
}

func TestNextFirstBurndownExhaustsNextWithSecondaryResidual(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	caps := map[string]float64{
		synthBucketProNext:   5000.0,
		synthBucketFlashNext: 20000.0,
		synthBucketAlpha:     20000.0,
		synthBucketBetaWTU:   50_000_000.0,
	}
	rem := map[string]float64{
		synthBucketProNext:   5000.0,
		synthBucketFlashNext: 20000.0,
		synthBucketAlpha:     20000.0,
		synthBucketBetaWTU:   50_000_000.0,
	}
	pctOf := func(bid string) float64 {
		return 100.0 * max(0.0, rem[bid]) / caps[bid]
	}
	resetAt := now.Add(20 * time.Hour)
	models := makeFullCascadeTestCatalog(now)

	totalTasks := 2200
	dt := (20 * time.Hour) / time.Duration(totalTasks)
	var hitBothNext bool
	var alphaAtExh, betaAtExh float64

	for i := range totalTasks {
		curNow := now.Add(time.Duration(i) * dt)
		// Realistic mild external burn (user direct chat Pro Next + Beta WTU).
		rem[synthBucketBetaWTU] = max(0.0, rem[synthBucketBetaWTU]-300_000.0*(20.0/float64(totalTasks)))
		rem[synthBucketProNext] = max(0.0, rem[synthBucketProNext]-25.0*(20.0/float64(totalTasks)))

		for bid := range caps {
			setBucketQuota(models, bid, pctOf(bid), resetAt)
		}

		var wReq, vReq CascadeRequest
		var calls, wtu float64
		r := i % 100
		switch {
		case r < 2:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, WorkerWidth: 2, EstCtxTokens: 45000, Now: curNow}
			vReq = CascadeRequest{Requested: "pro-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 25, 700_000
		case r < 37:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 3, EstCtxTokens: 45000, Now: curNow}
			vReq = CascadeRequest{Requested: "flash-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 22, 600_000
		case r < 57:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, EstCtxTokens: 40000, Now: curNow}
			vReq = CascadeRequest{Requested: "flash-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 16, 450_000
		case r < 97:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, WorkerWidth: 4, EstCtxTokens: 30000, Now: curNow}
			vReq = CascadeRequest{Requested: "flash-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 12, 300_000
		default:
			continue
		}

		decW, err := ResolveModelWithCascadeFromModels(models, wReq)
		if err != nil {
			t.Fatalf("task %d worker cascade error: %v", i, err)
		}
		if _, tracked := rem[decW.BucketID]; tracked {
			debit := calls
			if decW.BucketID == synthBucketBetaWTU {
				debit = wtu
			}
			rem[decW.BucketID] = max(0.0, rem[decW.BucketID]-debit)
		}

		for bid := range caps {
			setBucketQuota(models, bid, pctOf(bid), resetAt)
		}
		decV, err := ResolveModelWithCascadeFromModels(models, vReq)
		if err != nil {
			t.Fatalf("task %d verifier cascade error: %v", i, err)
		}
		if _, tracked := rem[decV.BucketID]; tracked {
			debit := 6.0
			if decV.BucketID == synthBucketBetaWTU {
				debit = 180_000
			}
			rem[decV.BucketID] = max(0.0, rem[decV.BucketID]-debit)
		}

		if !hitBothNext && pctOf(synthBucketProNext) <= 0.5 && pctOf(synthBucketFlashNext) <= 0.5 {
			hitBothNext = true
			alphaAtExh = pctOf(synthBucketAlpha)
			betaAtExh = pctOf(synthBucketBetaWTU)
		}
	}

	if !hitBothNext {
		t.Fatalf("expected BOTH Pro Next (%.1f%%) and Flash Next (%.1f%%) to exhaust <=0.5%%; alpha=%.1f%% beta=%.1f%%",
			pctOf(synthBucketProNext), pctOf(synthBucketFlashNext), pctOf(synthBucketAlpha), pctOf(synthBucketBetaWTU))
	}
	// With 0% Gemini hard floor and 0% default critical/WTU offloads, Next buckets drain all the way to <=0.5% first,
	// leaving healthy positive secondary headroom on Alpha (~7-8%) and Beta (~11-12%) before secondary takes over.
	if alphaAtExh < 1.0 || alphaAtExh > 10.0 {
		t.Fatalf("expected Alpha residual in [1%%, 10%%] when Next exhausted, got %.1f%% (beta=%.1f%%)", alphaAtExh, betaAtExh)
	}
	if betaAtExh < 1.0 || betaAtExh > 15.0 {
		t.Fatalf("expected Beta residual in [1%%, 15%%] when Next exhausted, got %.1f%% (alpha=%.1f%%)", betaAtExh, alphaAtExh)
	}
	t.Logf("20h burndown residuals at Next exhaustion: alpha=%.2f%% beta=%.2f%%", alphaAtExh, betaAtExh)
}

func TestQuotaDrainRouting_EnvExpiringAndStaggeredGuard1(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	if DefaultSoftQuotaFloorPct != 4.0 || Default3PSoftQuotaFloorPct != 4.0 || DefaultNon3PSoftQuotaFloorPct != 0.0 ||
		DefaultWTUOpBFloorPct != 0.0 || Default3PVerifierFloorPct != 15.0 || DefaultCriticalOrchestratorOffloadPct != 0.0 ||
		DefaultNextLeadMarginPct != 2.0 || DefaultSecondaryScoreFloorPct != 0.0 || DefaultWTUSoftOffloadPct != 0.0 ||
		DefaultProToFlashNextPenalty != 0.55 || DefaultFlashNextToProPenalty != 0.35 ||
		DefaultExpiringUrgencyHours != 6.0 || DefaultExpiringPrimaryProtectHours != 3.0 {
		t.Fatal("unexpected quota-drain default constant values")
	}
	for _, tc := range []struct {
		env      string
		wantSoft float64
		wantCrit float64
	}{
		{"", DefaultSoftQuotaFloorPct, DefaultCriticalOrchestratorOffloadPct},
		{"  ", DefaultSoftQuotaFloorPct, DefaultCriticalOrchestratorOffloadPct},
		{"not-a-float", DefaultSoftQuotaFloorPct, DefaultCriticalOrchestratorOffloadPct},
		{"NaN", DefaultSoftQuotaFloorPct, DefaultCriticalOrchestratorOffloadPct},
		{"Inf", DefaultSoftQuotaFloorPct, DefaultCriticalOrchestratorOffloadPct},
		{"-Inf", DefaultSoftQuotaFloorPct, DefaultCriticalOrchestratorOffloadPct},
		{"-3", 0, 0},
		{"150", 100, 100},
		{"6.5", 6.5, 6.5},
	} {
		t.Setenv(EnvSoftQuotaFloorPct, tc.env)
		t.Setenv(EnvCriticalOffloadPct, tc.env)
		if got := SoftQuotaFloorPct(); got != tc.wantSoft {
			t.Fatalf("SoftQuotaFloorPct(%q) = %v, want %v", tc.env, got, tc.wantSoft)
		}
		if got := CriticalOffloadPct(); got != tc.wantCrit {
			t.Fatalf("CriticalOffloadPct(%q) = %v, want %v", tc.env, got, tc.wantCrit)
		}
	}
	t.Setenv(EnvSoftQuotaFloorPct, "")
	t.Setenv(EnvCriticalOffloadPct, "")

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	// Under default 0% critical offload, expiring Pro Next (<3h TTR) drains cleanly through 12.7%/3.0%/0.5%.
	for _, pct := range []float64{12.7, 10.0, 8.0, 5.0, 3.5, 3.0, 0.5} {
		m := makeFullCascadeTestCatalog(now)
		setBucketQuota(m, synthBucketProNext, pct, now.Add(108*time.Minute)) // 1.8h
		setBucketQuota(m, synthBucketFlashNext, 94.8, now.Add(14*time.Hour))
		setBucketQuota(m, synthBucketAlpha, 50.3, now.Add(114*time.Minute)) // 1.9h
		mustCascade(t, "expiring_pro_next_critical", m, cascAuto(CostTierCritical, 0, now), synthCodeProNext, "primary")
		mustCascade(t, "expiring_pro_next_complex_deep", m, cascAuto(CostTierComplex, 2, now), synthCodeProNext, "primary")
	}
	// With explicit NECTERE_CRITICAL_OFFLOAD_PCT=3, expiring Pro Next offloads at <=3%.
	t.Setenv(EnvCriticalOffloadPct, "3")
	for _, pct := range []float64{3.0, 2.5} {
		m := makeFullCascadeTestCatalog(now)
		setBucketQuota(m, synthBucketProNext, pct, now.Add(108*time.Minute))
		setBucketQuota(m, synthBucketFlashNext, 94.8, now.Add(14*time.Hour))
		dec := mustCascade(t, "expiring_pro_next_offload", m, cascAuto(CostTierCritical, 0, now), synthCodeFlashNext, "orchestrator_offload")
		if !strings.Contains(dec.Note, "<= 3%") {
			t.Fatalf("expected critical offload note to report <= 3%%, got %q", dec.Note)
		}
		mustCascade(t, "expiring_pro_next_deep_offload", m, cascAuto(CostTierComplex, 2, now), synthCodeFlashNext, "orchestrator_offload")
	}
	t.Setenv(EnvCriticalOffloadPct, "")
	// Non-expiring Pro Next (>3h TTR) is still paced via Step-7 scoring, and degraded expiring Pro Next is not pinned.
	nonExp := makeFullCascadeTestCatalog(now)
	setBucketQuota(nonExp, synthBucketProNext, 8.0, now.Add(5*time.Hour))
	setBucketQuota(nonExp, synthBucketFlashNext, 94.8, now.Add(14*time.Hour))
	setBucketQuota(nonExp, synthBucketAlpha, 50.0, now.Add(14*time.Hour))
	mustCascade(t, "non_expiring_pro_next_paces", nonExp, cascAuto(CostTierCritical, 0, now), synthCodeFlashNext, "score")

	expDeg := makeFullCascadeTestCatalog(now)
	setBucketQuota(expDeg, synthBucketProNext, 4.0, now.Add(108*time.Minute))
	setBucketQuota(expDeg, synthBucketFlashNext, 94.8, now.Add(14*time.Hour))
	setBucketQuota(expDeg, synthBucketAlpha, 50.0, now.Add(14*time.Hour))
	mustCascade(t, "expiring_pro_next_healthy_protected", expDeg, cascAuto(CostTierCritical, 0, now), synthCodeProNext, "primary")
	bcDeg := newBucketCtrlAt(now, expDeg)
	bcDeg.RecordBucket429(synthBucketProNext)
	reqDeg := cascAuto(CostTierCritical, 0, now)
	reqDeg.Buckets = bcDeg
	mustCascade(t, "expiring_pro_next_degraded_demotes", expDeg, reqDeg, synthCodeFlashNext, "score")

	// CriticalOffloadPct env override drives threshold and note string.
	t.Setenv(EnvCriticalOffloadPct, "6")
	envCrit := makeFullCascadeTestCatalog(now)
	setBucketQuota(envCrit, synthBucketProNext, 5.5, now.Add(108*time.Minute))
	setBucketQuota(envCrit, synthBucketFlashNext, 94.8, now.Add(14*time.Hour))
	decEnv := mustCascade(t, "crit_env_override_offload", envCrit, cascAuto(CostTierCritical, 0, now), synthCodeFlashNext, "orchestrator_offload")
	if !strings.Contains(decEnv.Note, "<= 6%") {
		t.Fatalf("expected critical offload note to report <= 6%%, got %q", decEnv.Note)
	}
	t.Setenv(EnvCriticalOffloadPct, "")

	// Staggered-reset Guard 1: 50.3% @ 1.9h beats 94.8% @ 14h on standard/complex-wide;
	// 76% @ 9h stays on Flash Next; expiring Pro Next 12.7% @ 1.8h stays on Pro Next for critical/complex-deep.
	stagger := makeFullCascadeTestCatalog(now)
	setBucketQuota(stagger, synthBucketFlashNext, 94.8, now.Add(14*time.Hour))
	setBucketQuota(stagger, synthBucketAlpha, 50.3, now.Add(114*time.Minute))
	setBucketQuota(stagger, synthBucketProNext, 12.7, now.Add(108*time.Minute))
	setBucketQuota(stagger, synthBucketBetaWTU, 40.0, now.Add(10*time.Hour))
	mustCascade(t, "stagger_standard_drains_alpha", stagger, cascAuto(CostTierStandard, 0, now), synthCodeAlphaMed, "score")
	mustCascade(t, "stagger_complex_wide_drains_alpha", stagger, cascAuto(CostTierComplex, 8, now), synthCodeAlphaHigh, "score")
	mustCascade(t, "stagger_critical_keeps_expiring_pro", stagger, cascAuto(CostTierCritical, 0, now), synthCodeProNext, "primary")
	mustCascade(t, "stagger_complex_deep_keeps_expiring_pro", stagger, cascAuto(CostTierComplex, 2, now), synthCodeProNext, "primary")

	notUrgent := slices.Clone(stagger)
	setBucketQuota(notUrgent, synthBucketAlpha, 76.0, now.Add(9*time.Hour))
	mustCascade(t, "stagger_9h_standard_keeps_flash", notUrgent, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")
	mustCascade(t, "stagger_9h_wide_keeps_flash", notUrgent, cascAuto(CostTierComplex, 8, now), synthCodeFlashNext, "primary")

	atSoftFloor := slices.Clone(stagger)
	setBucketQuota(atSoftFloor, synthBucketAlpha, 4.0, now.Add(30*time.Minute))
	t.Setenv(EnvSoftQuotaFloorPct, "4")
	mustCascade(t, "stagger_at_soft_floor_blocked", atSoftFloor, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")
	t.Setenv(EnvSoftQuotaFloorPct, "")

	slowPace := slices.Clone(stagger)
	setBucketQuota(slowPace, synthBucketAlpha, 50.3, now.Add(330*time.Minute)) // 5.5h: pace 8.78 < 6.77*1.5
	mustCascade(t, "stagger_slow_pace_blocked", slowPace, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")

	// SoftQuotaFloorPct env override controls Guard 1 soft-floor gate and Guard 3 NoWidthDowngrade.
	t.Setenv(EnvSoftQuotaFloorPct, "55")
	mustCascade(t, "stagger_soft_floor_env_blocks", stagger, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")
	t.Setenv(EnvSoftQuotaFloorPct, "")

	nwdModels := makeCatalogWith(now, map[string]float64{synthBucketProNext: 10, synthBucketFlashNext: 100, synthBucketAlpha: 10, synthBucketBetaWTU: 10})
	nwdReq := CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, NoWidthDowngrade: true, Now: now}
	mustCascade(t, "guard3_holds_above_floor", nwdModels, nwdReq, synthCodeProNext, "primary")
	t.Setenv(EnvSoftQuotaFloorPct, "12")
	mustCascade(t, "guard3_env_override_allows_demote", nwdModels, nwdReq, synthCodeFlashNext, "score")
	t.Setenv(EnvSoftQuotaFloorPct, "")

	// Tightened reserveRamp: expiring (<=3h) uses rampWidth=1.0 (full weight at 1% above 0% Gemini floor), non-expiring uses rampWidth=3.0.
	mExp := makeFullCascadeTestCatalog(now)
	setBucketQuota(mExp, synthBucketProNext, 1.0, now.Add(3*time.Hour))
	mNonExp := makeFullCascadeTestCatalog(now)
	setBucketQuota(mNonExp, synthBucketProNext, 1.0, now.Add(3*time.Hour+time.Minute))
	evalExp := buildCascadeEvalContext(mExp, nil, CongestionSnapshot{}, now)
	evalNonExp := buildCascadeEvalContext(mNonExp, nil, CongestionSnapshot{}, now)
	pmExp, _ := evalExp.modelByEnum(synthCodeProNext)
	pmNonExp, _ := evalNonExp.modelByEnum(synthCodeProNext)
	sExp := scoreCascadeCandidate(evalExp, pmExp, 0, CascadeRequest{Now: now}, 0, synthBucketProNext)
	sNonExp := scoreCascadeCandidate(evalNonExp, pmNonExp, 0, CascadeRequest{Now: now}, 0, synthBucketProNext)
	if sExp <= sNonExp*2.5 {
		t.Fatalf("expected expiring rampWidth=1.0 score (%v) >> non-expiring rampWidth=3.0 score (%v) at 1%%", sExp, sNonExp)
	}
}

func TestCascade_PaceShedUsesResolveWindowHours(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	runWithWindow := func(windowStr string, remPct float64, ttr time.Duration) CascadeDecision {
		t.Helper()
		prof := syntheticMultiBucketProfile()
		for i := range prof.Buckets {
			if prof.Buckets[i].BucketID == synthBucket3P {
				prof.Buckets[i].Window = windowStr
			}
		}
		cleanup := modelprofile.SetActiveForTest(prof)
		defer cleanup()

		models := makeFullCascadeTestCatalog(now)
		setBucketQuota(models, synthBucket3P, remPct, now.Add(ttr))
		setBucketQuota(models, synthBucketFlashNext, 90.0, now.Add(12*time.Hour))
		setBucketQuota(models, synthBucketProNext, 90.0, now.Add(12*time.Hour))

		dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested:           "opus-low",
			Role:                RoleVerifier,
			QuotaClass:          QuotaClassVerifier,
			CostTier:            CostTierStandard,
			AllowSpillover:      true,
			PaceEnvelopeEnabled: true,
			Now:                 now,
		})
		noErr(t, err, "ResolveModelWithCascadeFromModels("+windowStr+")")
		return dec
	}

	// 24h window with 22h remaining: targetPace = floor + (100-floor)*(22/24) - 10.
	// With default 15% 3P verifier floor: 15 + 85*(22/24) - 10 = 82.917%.
	// (Hardcoded 20h window would clamp to 20h -> targetPace = 90.0% and falsely shed at 85%!)
	dec24Keep := runWithWindow("24h", 85.0, 22*time.Hour)
	wantEq(t, dec24Keep.Family, "anthropic", "24h window at 85%% (above 82.92%% target) must keep 3P")
	wantEq(t, dec24Keep.Operator, "primary", "24h window at 85%% must not pace_shed")
	floor3P := Verifier3PFloorPct()
	wantTarget24 := floor3P + (100.0-floor3P)*(22.0/24.0) - 10.0
	if diff := dec24Keep.TargetPacePct - wantTarget24; diff < -1e-6 || diff > 1e-6 {
		t.Fatalf("24h decision TargetPacePct = %.6f, want %.6f", dec24Keep.TargetPacePct, wantTarget24)
	}

	// 24h window at 75% (< 82.917% target) MUST trigger pace_shed.
	dec24Shed := runWithWindow("24h", 75.0, 22*time.Hour)
	wantEq(t, dec24Shed.Operator, "pace_shed", "24h window at 75%% (< 82.92%% target) must pace_shed")
	wantEq(t, dec24Shed.Family, "google", "pace_shed falls back to google")

	// 12h window with 10h remaining: targetPace = 15 + 85*(10/12) - 10 = 75.833%.
	// (Hardcoded 20h window would compute targetPace = 47.5% and fail to shed at 60%!)
	dec12Shed := runWithWindow("12h", 60.0, 10*time.Hour)
	wantEq(t, dec12Shed.Operator, "pace_shed", "12h window at 60%% (< 75.83%% target) must pace_shed")
	wantEq(t, dec12Shed.Family, "google", "12h pace_shed falls back to google")
}

func TestCostCascade_Phase2E1SurplusGrantRespectsGuards(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)
	models := makePhase2SurplusCatalog(now, 85.0, 90*time.Minute, 90.0, 10*time.Hour)
	bc := newBucketCtrlAt(now, models)

	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeCanary)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")

	baseReq := CascadeRequest{
		Requested:        "auto",
		IsAuto:           true,
		Role:             RoleWorker,
		CostTier:         CostTierStandard,
		DeclaredCostTier: CostTierStandard,
		SwarmID:          "swm-cc-e1",
		TaskName:         "t-cc-e1",
		StartV2Profile:   "fast_standard",
		OwnedPaths:       []string{"p1/a.go", "p2/b.go", "p3/c.go"},
		DistinctPkgs:     3,
		Generation:       1,
		WorkerWidth:      2,
		AllowSpillover:   true,
		Buckets:          bc,
		Now:              now,
	}

	ctrlReq := baseReq
	ctrlReq.Phase2Arm = placement.Phase2WindowArmControl
	mustCascade(t, "e1_control_keeps_pro", models, ctrlReq, synthCodeProNext, "primary")

	treatReq := baseReq
	treatReq.Phase2Arm = placement.Phase2WindowArmTreatment
	mustCascade(t, "e1_treatment_promotes_flash", models, treatReq, synthCodeFlashNext, "phase2_e1_flash_surplus")

	// Pro Next near reset (2h <= 3h) blocks E1 grant cleanly.
	nearModels := makePhase2SurplusCatalog(now, 85.0, 90*time.Minute, 90.0, 2*time.Hour)
	nearReq := treatReq
	nearReq.Buckets = newBucketCtrlAt(now, nearModels)
	mustCascade(t, "e1_pro_near_reset_blocked", nearModels, nearReq, synthCodeProNext, "primary")
}
