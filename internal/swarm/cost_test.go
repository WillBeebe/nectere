package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestBucketQuotaController_RoleBased3PReserveMultiBucketSplit(t *testing.T) {
	now := time.Date(2026, 12, 18, 15, 0, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)

	splitProf := modelprofile.Profile{
		Name: "multi-3p-reserve-split",
		Buckets: []modelprofile.BucketSpec{
			{BucketID: "google-flash", Family: "google", Unit: "calls", Capacity: 1},
			{BucketID: "anth-reserve-a", Family: "anthropic", Unit: "WTU", Capacity: 1, Roles: []string{"3p_reserve"}},
			{BucketID: "anth-reserve-b", Family: "anthropic", Unit: "WTU", Capacity: 1, Role: "3p_reserve"},
			{BucketID: "anth-no-reserve", Family: "anthropic", Unit: "WTU", Capacity: 1},
		},
		Models: []modelprofile.ModelSpec{
			{Code: "MODEL_G_FLASH", Alias: "flash", Label: "Gemini Flash", Family: "google", Rank: 2, BucketID: "google-flash"},
			{Code: "MODEL_A_RES_A", Alias: "res-a", Label: "3P Reserve A", Family: "anthropic", Rank: 4, BucketID: "anth-reserve-a"},
			{Code: "MODEL_A_RES_B", Alias: "res-b", Label: "3P Reserve B", Family: "anthropic", Rank: 3, BucketID: "anth-reserve-b"},
			{Code: "MODEL_A_UNRES", Alias: "unres", Label: "3P Unreserved", Family: "anthropic", Rank: 3, BucketID: "anth-no-reserve"},
		},
	}

	restore := modelprofile.SetActiveForTest(splitProf)
	t.Cleanup(restore)

	// Three live anthropic buckets (liveEnabledByFamily["anthropic"] == 3 != 1):
	// both 3p_reserve-role buckets MUST keep 40% VerifierReserveActive active when quota <= 40%,
	// while the non-role anthropic bucket stays inactive.
	models := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_G_FLASH", Label: "Gemini Flash", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
		{ModelEnum: "MODEL_A_RES_A", Label: "3P Reserve A", BucketID: "anth-reserve-a", QuotaKnown: true, QuotaPct: 35, ResetTime: reset},
		{ModelEnum: "MODEL_A_RES_B", Label: "3P Reserve B", BucketID: "anth-reserve-b", QuotaKnown: true, QuotaPct: 40, ResetTime: reset},
		{ModelEnum: "MODEL_A_UNRES", Label: "3P Unreserved", BucketID: "anth-no-reserve", QuotaKnown: true, QuotaPct: 35, ResetTime: reset},
	}
	bc := newBucketCtrlAt(now, models)

	for _, bid := range []string{"anth-reserve-a", "anth-reserve-b"} {
		st, ok := bc.Status(bid)
		if !ok || !st.VerifierReserveActive || st.VerifierReservePct != VerifierReservePct() || !bc.IsVerifierReserveActive(bid) {
			t.Fatalf("multi-bucket split 3p_reserve bucket %q = %+v (active=%v), want VerifierReserveActive=true at 40%%", bid, st, bc.IsVerifierReserveActive(bid))
		}
	}
	if stUnres, ok := bc.Status("anth-no-reserve"); !ok || stUnres.VerifierReserveActive || bc.IsVerifierReserveActive("anth-no-reserve") {
		t.Fatalf("non-3p_reserve bucket anth-no-reserve should NOT activate reserve: %+v", stUnres)
	}

	// Tier-2 virtual cluster (wire BucketID omitted) of a 3p_reserve model must also
	// keep 40% VerifierReserveActive active.
	tier2Split := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_G_FLASH", Label: "Gemini Flash", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
		{ModelEnum: "MODEL_A_RES_A", Label: "3P Reserve A", QuotaKnown: true, QuotaPct: 35, ResetTime: reset},
	}
	bcTier2 := newBucketCtrlAt(now, tier2Split)
	tier2Bid := bcTier2.BucketForModel("MODEL_A_RES_A", "3P Reserve A")
	if !bcTier2.IsVerifierReserveActive(tier2Bid) {
		t.Fatalf("expected Tier-2 virtual cluster %q for 3p_reserve model to activate reserve", tier2Bid)
	}

	// Above 40% quota, reserve stays disarmed even with the 3p_reserve role.
	aboveReserve := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_G_FLASH", Label: "Gemini Flash", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
		{ModelEnum: "MODEL_A_RES_A", Label: "3P Reserve A", BucketID: "anth-reserve-a", QuotaKnown: true, QuotaPct: 55, ResetTime: reset},
		{ModelEnum: "MODEL_A_RES_B", Label: "3P Reserve B", BucketID: "anth-reserve-b", QuotaKnown: true, QuotaPct: 55, ResetTime: reset},
	}
	bc.UpdateFromModels(aboveReserve)
	if bc.IsVerifierReserveActive("anth-reserve-a") || bc.IsVerifierReserveActive("anth-reserve-b") {
		t.Fatal("expected VerifierReserveActive=false when quota > 40%%")
	}

	// Backwards-compatible fallback when a profile defines no 3p_reserve roles:
	// single live anthropic bucket activates reserve, multi-bucket without role does not.
	noRoleProf := splitProf
	noRoleProf.Buckets = []modelprofile.BucketSpec{
		{BucketID: "google-flash", Family: "google", Unit: "calls", Capacity: 1},
		{BucketID: "anth-reserve-a", Family: "anthropic", Unit: "WTU", Capacity: 1},
		{BucketID: "anth-reserve-b", Family: "anthropic", Unit: "WTU", Capacity: 1},
	}
	restoreNoRole := modelprofile.SetActiveForTest(noRoleProf)
	defer restoreNoRole()

	singleAnthropic := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_G_FLASH", Label: "Gemini Flash", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
		{ModelEnum: "MODEL_A_RES_A", Label: "3P Reserve A", BucketID: "anth-reserve-a", QuotaKnown: true, QuotaPct: 35, ResetTime: reset},
	}
	bcSingle := newBucketCtrlAt(now, singleAnthropic)
	if !bcSingle.IsVerifierReserveActive("anth-reserve-a") {
		t.Fatal("expected fallback single-bucket reserve activation when profile defines no 3p_reserve role")
	}
	twoNoRole := append(singleAnthropic, lsclient.ModelInfo{
		ModelEnum: "MODEL_A_RES_B", Label: "3P Reserve B", BucketID: "anth-reserve-b", QuotaKnown: true, QuotaPct: 35, ResetTime: reset,
	})
	bcTwo := newBucketCtrlAt(now, twoNoRole)
	if bcTwo.IsVerifierReserveActive("anth-reserve-a") || bcTwo.IsVerifierReserveActive("anth-reserve-b") {
		t.Fatal("expected fallback reserve to stay false when >1 anthropic buckets have no 3p_reserve role")
	}
}

func TestModelMetadataForAPI_AutoEnrolledBucketAndRank(t *testing.T) {
	restore := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
	t.Cleanup(restore)

	now := time.Date(2026, 12, 18, 15, 30, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)
	models := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_SYNTH_NOVA_HIGH", Label: "Gemini 5 Nova (High)", BucketID: "wire-nova-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{ModelEnum: "MODEL_SYNTH_QUARTZ_LOW", Label: "Gemini 5 Quartz (Low)", BucketID: "wire-quartz-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{ModelEnum: "MODEL_SYNTH_QUARTZ_MED", Label: "Gemini 5 Quartz (Medium)", BucketID: "wire-quartz-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{ModelEnum: "MODEL_SYNTH_QUARTZ_HIGH", Label: "Gemini 5 Quartz (High)", BucketID: "wire-quartz-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{ModelEnum: "MODEL_SYNTH_QUARTZ_XHIGH", Label: "Gemini 5 Quartz (XHigh)", BucketID: "wire-quartz-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{ModelEnum: "MODEL_SYNTH_PRO5_HIGH", Label: "Gemini 5 Pro (High)", BucketID: "wire-pro5-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{ModelEnum: "MODEL_SYNTH_PRO5_XHIGH", Label: "Gemini 5 Pro (XHigh)", BucketID: "wire-pro5-bucket", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
	}
	bc := newBucketCtrlAt(now, models)
	enriched := ModelMetadataForAPI(models, bc, CongestionSnapshot{})
	byEnum := make(map[string]EnrichedModelInfo, len(enriched))
	for _, item := range enriched {
		byEnum[item.ModelEnum] = item
	}

	if got := byEnum["MODEL_SYNTH_NOVA_HIGH"]; got.BucketID != "wire-nova-bucket" || got.CostRank != 4 || got.RoleTag != "critical" || got.Family != "google" {
		t.Fatalf("Nova High enriched = %+v, want bucket=wire-nova-bucket rank=4 roleTag=critical family=google", got)
	}
	if tag := ModelRoleTag(models[0]); tag != "critical" {
		t.Fatalf("ModelRoleTag(Nova High) = %q, want critical", tag)
	}
	if got := byEnum["MODEL_SYNTH_QUARTZ_HIGH"]; got.BucketID != "wire-quartz-bucket" || got.CostRank != 3 || got.RoleTag != "complex" {
		t.Fatalf("4-level Quartz High enriched = %+v, want bucket=wire-quartz-bucket rank=3 roleTag=complex", got)
	}
	if got := byEnum["MODEL_SYNTH_QUARTZ_XHIGH"]; got.BucketID != "wire-quartz-bucket" || got.CostRank != 4 || got.RoleTag != "critical" {
		t.Fatalf("4-level Quartz XHigh enriched = %+v, want bucket=wire-quartz-bucket rank=4 roleTag=critical", got)
	}
	if got := byEnum["MODEL_SYNTH_PRO5_HIGH"]; got.BucketID != "wire-pro5-bucket" || got.CostRank != 3 || got.RoleTag != "complex" {
		t.Fatalf("4-level Pro5 High enriched = %+v, want bucket=wire-pro5-bucket rank=3 roleTag=complex", got)
	}
	if got := byEnum["MODEL_SYNTH_PRO5_XHIGH"]; got.BucketID != "wire-pro5-bucket" || got.CostRank != 4 || got.RoleTag != "critical" {
		t.Fatalf("4-level Pro5 XHigh enriched = %+v, want bucket=wire-pro5-bucket rank=4 roleTag=critical", got)
	}
}

func TestModelRoleTagAndMetadataForAPI_OverlayProHighParity(t *testing.T) {
	restore := modelprofile.SetActiveForTest(syntheticMultiBucketProfile())
	t.Cleanup(restore)

	now := time.Date(2026, 12, 18, 15, 45, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)
	models := []lsclient.ModelInfo{
		{Label: "Gemini Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaKnown: true, QuotaPct: 92, ResetTime: reset, AliasHints: []string{"flash-lite"}},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT", QuotaKnown: true, QuotaPct: 80, ResetTime: reset, AliasHints: []string{"flash-next"}},
		{Label: "Gemini Pro (High)", ModelEnum: "MODEL_GEMINI_PRO_HIGH", QuotaKnown: true, QuotaPct: 75, ResetTime: reset, AliasHints: []string{"pro"}},
		{Label: "Gemini Pro Next", ModelEnum: "MODEL_GEMINI_PRO_NEXT", QuotaKnown: true, QuotaPct: 88, ResetTime: reset, AliasHints: []string{"pro-next"}},
	}

	wantTags := []string{
		"trivial · primary lite",
		"standard · primary flash",
		"complex",
		"complex/critical · primary pro next",
	}
	for i, m := range models {
		if got := ModelRoleTag(m); got != wantTags[i] {
			t.Fatalf("overlay ModelRoleTag(%s) = %q, want %q", m.ModelEnum, got, wantTags[i])
		}
	}

	bc := newBucketCtrlAt(now, models)
	enriched := ModelMetadataForAPI(models, bc, CongestionSnapshot{})
	byEnum := make(map[string]EnrichedModelInfo, len(enriched))
	for _, item := range enriched {
		byEnum[item.ModelEnum] = item
	}
	pro := byEnum["MODEL_GEMINI_PRO_HIGH"]
	if pro.CostRank != 3 || pro.RoleTag != "complex" {
		t.Fatalf("overlay ModelMetadataForAPI(Gemini Pro High) = (rank=%d, roleTag=%q), want (3, complex)", pro.CostRank, pro.RoleTag)
	}
	// Also verify without AliasHints so inferCostRank and autoEnroll stay aligned.
	proNoAlias := lsclient.ModelInfo{Label: "Gemini Pro (High)", ModelEnum: "MODEL_GEMINI_PRO_HIGH"}
	if got := ModelRoleTag(proNoAlias); got != "complex" {
		t.Fatalf("overlay ModelRoleTag(Gemini Pro High without AliasHints) = %q, want complex", got)
	}
}

func TestBucketQuotaController_CustomWireBucketWith3PReserveProfile(t *testing.T) {
	now := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)

	// Active profile uses custom bucket ID "custom-3p-reserve" for "3p_reserve",
	// while live LS advertises standard wire bucket ID "anthropic-3p" (not in profile).
	prof := modelprofile.Profile{
		Name: "custom-overlay",
		Buckets: []modelprofile.BucketSpec{
			{BucketID: "google-pro", Family: "google", Unit: "calls", Capacity: 1},
			{BucketID: "custom-3p-reserve", Family: "anthropic", Unit: "WTU", Capacity: 1, Roles: []string{"3p_reserve"}},
			{BucketID: "custom-3p-unres", Family: "anthropic", Unit: "WTU", Capacity: 1},
		},
		Models: []modelprofile.ModelSpec{
			{Code: "MODEL_GEMINI_PRO_HIGH", Alias: "pro-high", Label: "Gemini Pro (High)", Family: "google", Rank: 3, BucketID: "google-pro"},
			{Code: "MODEL_CLAUDE_OPUS_HIGH", Alias: "opus-high", Label: "Claude Opus (High)", Family: "anthropic", Rank: 4, BucketID: "custom-3p-reserve"},
		},
	}
	restore := modelprofile.SetActiveForTest(prof)
	t.Cleanup(restore)

	// Case 1: mapped model with wire BucketID "anthropic-3p" (!inProfile) + single live 3P bucket -> reserve active.
	models := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO_HIGH", Label: "Gemini Pro (High)", AliasHints: []string{"pro-high"}, BucketID: "google-pro", QuotaKnown: true, QuotaPct: 80, ResetTime: reset},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", AliasHints: []string{"opus-high"}, BucketID: "anthropic-3p", QuotaKnown: true, QuotaPct: 1.5, ResetTime: reset},
	}
	bc := newBucketCtrlAt(now, models)
	if !bc.IsVerifierReserveActive("anthropic-3p") {
		t.Fatalf("expected VerifierReserveActive=true for non-profile wire BucketID anthropic-3p mapped via profile/single-bucket fallback")
	}

	// Case 2: unmapped unseen 3P model in single live anthropic bucket -> reserve active.
	unseenSingle := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO_HIGH", Label: "Gemini Pro (High)", BucketID: "google-pro", QuotaKnown: true, QuotaPct: 80, ResetTime: reset},
		{ModelEnum: "MODEL_NEW_3P_HIGH", Label: "Claude New (High)", BucketID: "wire-new-3p", QuotaKnown: true, QuotaPct: 15, ResetTime: reset},
	}
	if bcUnseen := newBucketCtrlAt(now, unseenSingle); !bcUnseen.IsVerifierReserveActive("wire-new-3p") {
		t.Fatalf("expected VerifierReserveActive=true for unseen single-bucket wire-new-3p")
	}

	// Case 3: explicit non-reserve profile bucket ("custom-3p-unres") alongside "anthropic-3p" stays inactive while "anthropic-3p" stays active.
	split := append(models, lsclient.ModelInfo{
		ModelEnum: "MODEL_CUSTOM_UNRES", Label: "3P Unreserved", BucketID: "custom-3p-unres", QuotaKnown: true, QuotaPct: 20, ResetTime: reset,
	})
	bcSplit := newBucketCtrlAt(now, split)
	if !bcSplit.IsVerifierReserveActive("anthropic-3p") {
		t.Fatalf("expected mapped 3p_reserve model in anthropic-3p to stay VerifierReserveActive=true in multi-bucket split")
	}
	if bcSplit.IsVerifierReserveActive("custom-3p-unres") {
		t.Fatalf("expected explicit non-reserve profile bucket custom-3p-unres to keep VerifierReserveActive=false")
	}
}
