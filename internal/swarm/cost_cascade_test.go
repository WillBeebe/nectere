package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func makeFullCascadeTestCatalog(now time.Time) []lsclient.ModelInfo {
	r10 := now.Add(10 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", BucketID: "bucket-lite", QuotaUnit: "calls", QuotaCapacity: 100000, QuotaKnown: true, QuotaPct: 95, ResetTime: r10},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: r10},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: r10},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: r10},
		{Label: "Gemini 4 Hydrogen (XHigh)", ModelEnum: "MODEL_TEST_HYDROGEN_XHIGH", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: r10},
		{Label: "Gemini 4 Neon (Low)", ModelEnum: "MODEL_TEST_NEON_LOW", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 60, ResetTime: r10},
		{Label: "Gemini 4 Neon (Medium)", ModelEnum: "MODEL_TEST_NEON_MED", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 60, ResetTime: r10},
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_NEON_HIGH", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 60, ResetTime: r10},
		{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_TEST_NEON_XHIGH", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 60, ResetTime: r10},
		{Label: "Gemini 4 Argon (High)", ModelEnum: "MODEL_TEST_ARGON_HIGH", BucketID: "bucket-argon", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 80, ResetTime: r10},
		{Label: "Gemini 4 Carbon (Low)", ModelEnum: "MODEL_TEST_CARBON_LOW", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: r10},
		{Label: "Gemini 4 Carbon (Medium)", ModelEnum: "MODEL_TEST_CARBON_MED", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: r10},
		{Label: "Gemini 4 Carbon (High)", ModelEnum: "MODEL_TEST_CARBON_HIGH", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: r10},
		{Label: "Gemini 4 Carbon (XHigh)", ModelEnum: "MODEL_TEST_CARBON_XHIGH", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: r10},
		{Label: "Claude Opus 5.5 (Low)", ModelEnum: "MODEL_TEST_OPUS_LOW", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Opus 5.5 (Medium)", ModelEnum: "MODEL_TEST_OPUS_MED", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Opus 5.5 (Max)", ModelEnum: "MODEL_TEST_OPUS_MAX", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Sonnet 5.5 (Low)", ModelEnum: "MODEL_TEST_SONNET_LOW", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Sonnet 5.5 (Medium)", ModelEnum: "MODEL_TEST_SONNET_MED", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Sonnet 5.5 (High)", ModelEnum: "MODEL_TEST_SONNET_HIGH", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
		{Label: "Claude Sonnet 5.5 (Max)", ModelEnum: "MODEL_TEST_SONNET_MAX", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: 50, ResetTime: r10},
	}
}

func setBucketQuota(models []lsclient.ModelInfo, bucketID string, pct float64, resetAt time.Time) {
	rs := ""
	if !resetAt.IsZero() {
		rs = resetAt.UTC().Format(time.RFC3339)
	}
	for i := range models {
		if models[i].BucketID == bucketID {
			models[i].QuotaKnown = true
			models[i].QuotaPct = pct
			if rs != "" {
				models[i].ResetTime = rs
			}
		}
	}
}

func disableEnums(models []lsclient.ModelInfo, enums ...string) {
	set := make(map[string]bool, len(enums))
	for _, e := range enums {
		set[e] = true
	}
	for i := range models {
		if set[models[i].ModelEnum] {
			models[i].Disabled = true
		}
	}
}

func TestCostCatalogAutoEnrollAndCheckpoints(t *testing.T) {
	catalogChecks := []struct {
		alias    string
		wantFam  string
		wantRank int
		wantCP   string
	}{
		{"flash-lite", "google", 1, "flash-lite"},
		{"lite", "google", 1, "flash-lite"},
		{"hydrogen-low", "google", 2, "hydrogen"},
		{"hydrogen-medium", "google", 2, "hydrogen"},
		{"neon-low", "google", 2, "neon"},
		{"carbon-low", "google", 2, "carbon"},
		{"opus-low", "anthropic", 2, "opus-5.5"},
		{"sonnet-low", "anthropic", 2, "sonnet-5.5"},
		{"hydrogen-high", "google", 3, "hydrogen"},
		{"neon-medium", "google", 3, "neon"},
		{"neon-high", "google", 3, "neon"},
		{"argon-high", "google", 3, "argon"},
		{"carbon-medium", "google", 3, "carbon"},
		{"carbon-high", "google", 3, "carbon"},
		{"opus-medium", "anthropic", 3, "opus-5.5"},
		{"sonnet-medium", "anthropic", 3, "sonnet-5.5"},
		{"sonnet-high", "anthropic", 3, "sonnet-5.5"},
		{"hydrogen-xhigh", "google", 4, "hydrogen"},
		{"neon-xhigh", "google", 4, "neon"},
		{"carbon-xhigh", "google", 4, "carbon"},
		{"opus-high", "anthropic", 4, "opus-5.5"},
		{"opus-max", "anthropic", 4, "opus-5.5"},
		{"sonnet-max", "anthropic", 4, "sonnet-5.5"},
	}
	for _, tc := range catalogChecks {
		enum, label, fam, rank, ok := CanonicalModelSpec(tc.alias)
		if !ok || enum != "" || fam != tc.wantFam || rank != tc.wantRank || label == "" {
			t.Fatalf("CanonicalModelSpec(%q) = (%q,%q,%q,%d,%v), want empty enum, fam=%q rank=%d ok=true",
				tc.alias, enum, label, fam, rank, ok, tc.wantFam, tc.wantRank)
		}
		if gotRank := InferModelCostRank(label, enum, tc.alias); gotRank != tc.wantRank {
			t.Fatalf("InferModelCostRank(%q) = %d, want %d", tc.alias, gotRank, tc.wantRank)
		}
		if gotCP := InferModelCheckpoint(label, enum, tc.alias); gotCP != tc.wantCP {
			t.Fatalf("InferModelCheckpoint(%q) = %q, want %q", tc.alias, gotCP, tc.wantCP)
		}
	}

	// AutoEnrollModel for Google, Anthropic, OpenAI, and unknown models.
	gptLow := AutoEnrollModel(lsclient.ModelInfo{Label: "GPT-5 (Low)", ModelEnum: "MODEL_TEST_GPT5_LOW"})
	if gptLow.family != "openai" || gptLow.rank != 2 {
		t.Fatalf("AutoEnrollModel(GPT-5 Low) = %+v, want openai rank 2", gptLow)
	}
	codexMax := AutoEnrollModel(lsclient.ModelInfo{Label: "o3-codex (Max)", ModelEnum: "MODEL_TEST_O3_CODEX"})
	if codexMax.family != "openai" || codexMax.rank != 4 {
		t.Fatalf("AutoEnrollModel(o3-codex Max) = %+v, want openai rank 4", codexMax)
	}
	o4Med := AutoEnrollModel(lsclient.ModelInfo{Label: "o4-mini (Medium)", ModelEnum: "MODEL_TEST_O4_MINI"})
	if o4Med.family != "openai" || o4Med.rank != 3 {
		t.Fatalf("AutoEnrollModel(o4-mini) = %+v, want openai rank 3", o4Med)
	}
	other := AutoEnrollModel(lsclient.ModelInfo{Label: "Mystery Alpha", ModelEnum: "MODEL_TEST_MYSTERY"})
	if other.family != "other" || other.rank != 3 || other.checkpoint != "other" {
		t.Fatalf("AutoEnrollModel(Mystery) = %+v, want other rank 3", other)
	}

	// VerifierReservePct env parsing & clamping.
	t.Setenv(EnvVerifierReservePct, "")
	if got := VerifierReservePct(); got != DefaultVerifierReservePct {
		t.Fatalf("empty env: got %v, want %v", got, DefaultVerifierReservePct)
	}
	t.Setenv(EnvVerifierReservePct, "bogus")
	if got := VerifierReservePct(); got != DefaultVerifierReservePct {
		t.Fatalf("invalid env: got %v, want %v", got, DefaultVerifierReservePct)
	}
	t.Setenv(EnvVerifierReservePct, "-10")
	if got := VerifierReservePct(); got != 0 {
		t.Fatalf("negative clamp: got %v, want 0", got)
	}
	t.Setenv(EnvVerifierReservePct, "120")
	if got := VerifierReservePct(); got != 100 {
		t.Fatalf("high clamp: got %v, want 100", got)
	}
	t.Setenv(EnvVerifierReservePct, "35")
	if got := VerifierReservePct(); got != 35 {
		t.Fatalf("valid env: got %v, want 35", got)
	}
}

func TestBucketResolverThreeTierAndUntouched100Isolation(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 20, 0, 0, 0, time.UTC)

	models := []lsclient.ModelInfo{
		// Tier 1: Authoritative LS RPC BucketID with unit inferred from "wtu" when QuotaUnit omitted.
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_NEON_HIGH", BucketID: "bucket-neon-wtu", QuotaWindow: "20h", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 42.0},
		// Tier 2: Partially consumed (<100%) without BucketID, within +/-1s anchor -> deterministic cluster.
		{Label: "Gemini Future A", ModelEnum: "MODEL_TEST_FUTURE_A", QuotaKnown: true, QuotaPct: 73.124, ResetTime: t0.Add(1 * time.Second).Format(time.RFC3339)},
		{Label: "Gemini Future B", ModelEnum: "MODEL_TEST_FUTURE_B", QuotaKnown: true, QuotaPct: 73.121, ResetTime: t0.Format(time.RFC3339)},
		// Tier 2: >1s away -> distinct cluster.
		{Label: "Gemini Future C", ModelEnum: "MODEL_TEST_FUTURE_C", QuotaKnown: true, QuotaPct: 73.121, ResetTime: t0.Add(5 * time.Second).Format(time.RFC3339)},
		// Tier 3: Untouched 100% models with identical ResetTime MUST NEVER cluster!
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini 4 Carbon (High)", ModelEnum: "MODEL_TEST_CARBON_HIGH", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "GPT-5 (High)", ModelEnum: "MODEL_TEST_GPT5_HIGH", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		// Tier 3: QuotaKnown=false model -> isolated unmapped bucket.
		{Label: "Custom Model Z", ModelEnum: "MODEL_TEST_CUSTOM_Z", QuotaKnown: false, QuotaPct: 0},
	}

	got := ResolveVirtualBuckets(models)

	// Tier 1 check.
	neon := got["MODEL_TEST_NEON_HIGH"]
	if neon.BucketID != "bucket-neon-wtu" || neon.Unit != "WTU" || neon.Window != "20h" || neon.Capacity != 50000000 || neon.IsStaticHint {
		t.Fatalf("Tier 1 mismatch: %+v", neon)
	}

	// Tier 2 deterministic clustering check (+/-1s merges A and B, separates C).
	fa, fb, fc := got["MODEL_TEST_FUTURE_A"], got["MODEL_TEST_FUTURE_B"], got["MODEL_TEST_FUTURE_C"]
	if !strings.HasPrefix(fa.BucketID, "cluster:google:") || fa.BucketID != fb.BucketID || fa.IsStaticHint {
		t.Fatalf("expected Tier 2 +/-1s merge for Future A & B, got A=%+v B=%+v", fa, fb)
	}
	if fc.BucketID == fa.BucketID {
		t.Fatalf("expected Tier 2 >1s separation for Future C, got same %q", fc.BucketID)
	}

	// Reversed input order must yield identical Tier 2 BucketIDs.
	rev := make([]lsclient.ModelInfo, len(models))
	for i := range models {
		rev[len(models)-1-i] = models[i]
	}
	gotRev := ResolveVirtualBuckets(rev)
	if gotRev["MODEL_TEST_FUTURE_A"].BucketID != fa.BucketID || gotRev["MODEL_TEST_FUTURE_B"].BucketID != fb.BucketID {
		t.Fatalf("Tier 2 clustering not order-independent: fwd=%q rev=%q", fa.BucketID, gotRev["MODEL_TEST_FUTURE_A"].BucketID)
	}

	// Tier 3 untouched 100% & !QuotaKnown isolation check (zero static hints!).
	hMed, cHigh, gpt5, cust := got["MODEL_TEST_HYDROGEN_MED"], got["MODEL_TEST_CARBON_HIGH"], got["MODEL_TEST_GPT5_HIGH"], got["MODEL_TEST_CUSTOM_Z"]
	if hMed.BucketID != "unmapped:google:MODEL_TEST_HYDROGEN_MED" || hMed.IsStaticHint {
		t.Fatalf("expected isolated unmapped google bucket for Hydrogen Med, got %+v", hMed)
	}
	if cHigh.BucketID != "unmapped:google:MODEL_TEST_CARBON_HIGH" || cHigh.BucketID == hMed.BucketID {
		t.Fatalf("untouched 100%% models must never cluster: H=%+v C=%+v", hMed, cHigh)
	}
	if gpt5.BucketID != "unmapped:openai:MODEL_TEST_GPT5_HIGH" {
		t.Fatalf("expected isolated unmapped openai bucket, got %+v", gpt5)
	}
	if cust.BucketID != "unmapped:other:MODEL_TEST_CUSTOM_Z" {
		t.Fatalf("expected isolated unmapped other bucket, got %+v", cust)
	}
}

func TestBucketQuotaControllerReserveAIMDAndExpiry(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	bc := NewBucketQuotaController(64)
	bc.nowFn = func() time.Time { return now }

	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-neon-wtu", 0.0, now.Add(30*time.Second))
	setBucketQuota(models, "bucket-anthropic-wtu", 25.0, now.Add(20*time.Second))
	bc.UpdateFromModels(models)

	// 1. Per-bucket isolation: Neon frozen while Hydrogen healthy.
	if !bc.IsBucketFrozen("bucket-neon-wtu") {
		t.Fatalf("expected bucket-neon-wtu frozen at 0%%")
	}
	if bc.IsBucketFrozen("bucket-hydrogen") {
		t.Fatalf("expected bucket-hydrogen NOT frozen at 85%%")
	}
	if bc.IsFamilyExhausted("google") {
		t.Fatalf("expected google family NOT exhausted when bucket-hydrogen is 85%%")
	}
	if got := bc.BucketForModel("neon-xhigh", ""); got != "bucket-neon-wtu" {
		t.Fatalf("BucketForModel(neon-xhigh) = %q, want bucket-neon-wtu", got)
	}

	// 2. Single-bucket 40% verifier reserve on bucket-anthropic-wtu: blocks workers, allows verifiers.
	if !bc.IsVerifierReserveActive("bucket-anthropic-wtu") {
		t.Fatalf("expected verifier reserve active on single-bucket Anthropic at 25%% <= 40%%")
	}
	if bc.TryAcquireForRole("bucket-anthropic-wtu", RoleWorker) {
		t.Fatalf("worker must be blocked when verifier reserve is active")
	}
	if !bc.TryAcquireForRole("bucket-anthropic-wtu", RoleVerifier) {
		t.Fatalf("verifier must be allowed down to 2%% freeze floor")
	}
	bc.ReleaseBucket("bucket-anthropic-wtu", false)
	if !bc.IsFamilyFrozenForRole("anthropic", RoleWorker) {
		t.Fatalf("expected IsFamilyFrozenForRole(anthropic, worker)=true under 40%% reserve")
	}
	if bc.IsFamilyFrozenForRole("anthropic", RoleVerifier) {
		t.Fatalf("expected IsFamilyFrozenForRole(anthropic, verifier)=false at 25%%")
	}
	if bc.IsFamilyExhausted("anthropic") {
		t.Fatalf("expected IsFamilyExhausted(anthropic)=false at 25%%")
	}

	// Verify BucketStatus JSON tags.
	st, ok := bc.Status("bucket-anthropic-wtu")
	if !ok || !st.VerifierReserveActive || st.VerifierReservePct != 40.0 || st.Unit != "WTU" {
		t.Fatalf("unexpected Anthropic bucket status: ok=%v %+v", ok, st)
	}
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"bucket_id"`, `"family"`, `"unit"`, `"capacity"`, `"quota_pct"`, `"quota_known"`, `"in_flight"`, `"window"`, `"frozen"`, `"disabled_all"`, `"verifier_reserve_pct"`, `"verifier_reserve_active"`} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("BucketStatus JSON missing key %s: %s", key, string(raw))
		}
	}

	// 3. Adding a 2nd live Anthropic bucket clears single-bucket verifier reserve automatically.
	twoAnth := append(append([]lsclient.ModelInfo(nil), models...), lsclient.ModelInfo{
		Label: "Claude Extra (High)", ModelEnum: "MODEL_TEST_CLAUDE_EXTRA", BucketID: "bucket-anthropic-secondary", QuotaKnown: true, QuotaPct: 90,
	})
	bc.UpdateFromModels(twoAnth)
	if bc.IsVerifierReserveActive("bucket-anthropic-wtu") {
		t.Fatalf("expected verifier reserve inactive when Anthropic has 2 live enabled buckets")
	}
	if !bc.TryAcquireForRole("bucket-anthropic-wtu", RoleWorker) {
		t.Fatalf("worker should acquire bucket-anthropic-wtu when 2 live Anthropic buckets exist")
	}
	bc.ReleaseBucket("bucket-anthropic-wtu", false)

	// Restore single-bucket Anthropic at 1.5% (hard freeze) -> blocks verifier too, then reset expiry unfreezes.
	setBucketQuota(models, "bucket-anthropic-wtu", 1.5, now.Add(20*time.Second))
	bc.UpdateFromModels(models)
	if !bc.IsBucketFrozen("bucket-anthropic-wtu") || !bc.IsBucketDegradedQuota("bucket-anthropic-wtu") {
		t.Fatalf("expected bucket-anthropic-wtu frozen & degraded at 1.5%%")
	}
	if bc.TryAcquireForRole("bucket-anthropic-wtu", RoleVerifier) {
		t.Fatalf("verifier must be blocked when bucket <= 2%%")
	}
	if !bc.IsFamilyExhausted("anthropic") {
		t.Fatalf("expected anthropic family exhausted at 1.5%%")
	}
	if bc.ResetAt("bucket-anthropic-wtu").IsZero() {
		t.Fatalf("expected non-zero ResetAt before expiry")
	}

	// Advance clock past ResetAt -> both freeze AND verifier reserve clear.
	now = now.Add(25 * time.Second)
	if bc.IsBucketFrozen("bucket-anthropic-wtu") || bc.IsVerifierReserveActive("bucket-anthropic-wtu") {
		t.Fatalf("expected reset expiry to clear freeze and verifier reserve")
	}
	if !bc.TryAcquireForRole("bucket-anthropic-wtu", RoleWorker) {
		t.Fatalf("expected worker acquire to succeed after reset expiry")
	}
	bc.ReleaseBucket("bucket-anthropic-wtu", false)

	// 4. Rolling 60s 429 tracking, deferred waiters, and concurrent -race access.
	if n := bc.RecordBucket429("bucket-hydrogen"); n != 1 {
		t.Fatalf("first 429 count = %d, want 1", n)
	}
	if n := bc.RecordBucket429("bucket-hydrogen"); n != 2 {
		t.Fatalf("second 429 count = %d, want 2", n)
	}
	if got := bc.Recent429Count("bucket-hydrogen"); got != 2 {
		t.Fatalf("Recent429Count = %d, want 2", got)
	}
	now = now.Add(61 * time.Second)
	if got := bc.Recent429Count("bucket-hydrogen"); got != 0 {
		t.Fatalf("expected 429 window to expire after 61s, got %d", got)
	}

	bc.MarkDeferredBucket("bucket-hydrogen")
	if !bc.HasWaiters() {
		t.Fatalf("expected HasWaiters=true")
	}
	bc.ClearDeferredBucket("bucket-hydrogen")
	if bc.HasWaiters() {
		t.Fatalf("expected HasWaiters=false")
	}
	if len(bc.ModelsSnapshot()) != len(models) || len(bc.AllStatuses()) == 0 {
		t.Fatalf("expected populated ModelsSnapshot and AllStatuses")
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if bc.TryAcquireForRole("bucket-hydrogen", RoleWorker) {
					bc.ReleaseBucket("bucket-hydrogen", j%5 == 0)
				}
				_ = bc.AllStatuses()
				_ = bc.ModelsSnapshot()
			}
		}()
	}
	wg.Wait()
}

func TestCascadeExplicitPinBypassAnd3PWarning(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-lite", 0.0, now.Add(10*time.Hour))
	setBucketQuota(models, "bucket-anthropic-wtu", 20.0, now.Add(10*time.Hour))

	// Explicit lite pins bypass cascade when AllowSpillover=false even at 0%.
	for _, pin := range []string{"gemini-4-flash-lite", "MODEL_TEST_FLASH_LITE"} {
		dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: pin, Role: RoleWorker, AllowSpillover: false, Now: now,
		})
		if err != nil {
			t.Fatalf("pin %q error: %v", pin, err)
		}
		if dec.Resolved.Enum != "MODEL_TEST_FLASH_LITE" || dec.Operator != "pinned" || dec.Cascaded {
			t.Fatalf("expected explicit pin %q to bypass cascade, got %+v", pin, dec)
		}
	}

	// Explicit worker pin targeting Anthropic <= 40% bypasses cascade AND emits verifier-reserve warning.
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleWorker, AllowSpillover: false, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if dec.Resolved.Enum != "MODEL_TEST_OPUS_HIGH" || dec.Operator != "pinned" || dec.Warning == "" {
		t.Fatalf("expected pinned opus-high with verifier-reserve warning, got %+v", dec)
	}

	// Logical flash-lite (IsLiteCascadeQuery==true) cascades at <=5% to hydrogen-low.
	decLite, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "flash-lite", Role: RoleWorker, AllowSpillover: false, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if decLite.Resolved.Enum != "MODEL_TEST_HYDROGEN_LOW" || decLite.Operator != "op_a" || !decLite.Cascaded {
		t.Fatalf("expected logical flash-lite at 0%% to Op A spill to hydrogen-low, got %+v", decLite)
	}

	// Trivial with AllowWTUForTrivial spills to neon-low when both lite and hydrogen are frozen.
	setBucketQuota(models, "bucket-hydrogen", 1.0, now.Add(10*time.Hour))
	decWTU, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "flash-lite", Role: RoleWorker, AllowWTUForTrivial: true, Now: now,
	})
	if err != nil || decWTU.Resolved.Enum != "MODEL_TEST_NEON_LOW" || decWTU.Operator != "op_a" {
		t.Fatalf("expected AllowWTUForTrivial spillover to neon-low, got %+v err=%v", decWTU, err)
	}
}

func TestCascadeOpAAnd3PWorkerOverflowOnly(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	// 1. Standard worker: hydrogen-medium -> neon-low -> carbon-low -> [3p-overflow: opus-low (>40%)].
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-hydrogen", 1.0, now.Add(10*time.Hour))
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_NEON_LOW" || dec.Operator != "op_a" {
		t.Fatalf("standard hydrogen frozen -> neon-low: got %+v err=%v", dec, err)
	}

	setBucketQuota(models, "bucket-neon-wtu", 1.0, now.Add(10*time.Hour))
	dec, err = ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_CARBON_LOW" || dec.Operator != "op_a" {
		t.Fatalf("standard hydrogen+neon frozen -> carbon-low: got %+v err=%v", dec, err)
	}

	// All 3 Google buckets frozen, Anthropic=35% (<=40%) -> MUST NOT enter Anthropic!
	setBucketQuota(models, "bucket-carbon", 1.0, now.Add(10*time.Hour))
	setBucketQuota(models, "bucket-anthropic-wtu", 35.0, now.Add(10*time.Hour))
	dec, err = ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if dec.Family == "anthropic" {
		t.Fatalf("worker must NEVER enter Anthropic at 35%% <= 40%% verifier reserve, got %+v", dec)
	}

	// All 3 Google buckets frozen, Anthropic=60% (>40%) -> enters 3p-overflow opus-low!
	setBucketQuota(models, "bucket-anthropic-wtu", 60.0, now.Add(10*time.Hour))
	dec, err = ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_OPUS_LOW" || dec.Operator != "op_a" {
		t.Fatalf("expected 3p-overflow opus-low when all Google buckets frozen and Anthropic=60%%, got %+v err=%v", dec, err)
	}

	// 2. Strictly 1 rung per bucketId: if hydrogen-medium and neon-low share a frozen bucket, Op A jumps to carbon-low!
	shared := makeFullCascadeTestCatalog(now)
	for i := range shared {
		if shared[i].ModelEnum == "MODEL_TEST_NEON_LOW" {
			shared[i].BucketID = "bucket-hydrogen"
		}
	}
	setBucketQuota(shared, "bucket-hydrogen", 1.0, now.Add(10*time.Hour))
	dec, err = ResolveModelWithCascadeFromModels(shared, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_CARBON_LOW" {
		t.Fatalf("expected strictly 1 rung per bucketId to skip neon-low and pick carbon-low, got %+v err=%v", dec, err)
	}

	// 3. >= 2 recent 429s triggers Op A horizontal spillover even with healthy quota.
	healthy := makeFullCascadeTestCatalog(now)
	bc := NewBucketQuotaController(64)
	bc.nowFn = func() time.Time { return now }
	bc.UpdateFromModels(healthy)
	bc.RecordBucket429("bucket-hydrogen")
	bc.RecordBucket429("bucket-hydrogen")
	dec, err = ResolveModelWithCascadeFromModels(healthy, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Buckets: bc, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_NEON_LOW" || dec.Operator != "op_a" {
		t.Fatalf("expected >=2 recent 429s to trigger Op A spillover to neon-low, got %+v err=%v", dec, err)
	}

	// 4. Critical/orchestrator defaults to neon-xhigh and spills to carbon-xhigh -> hydrogen-xhigh -> argon-high.
	crit := makeFullCascadeTestCatalog(now)
	setBucketQuota(crit, "bucket-neon-wtu", 1.0, now.Add(10*time.Hour))
	decOrch, err := ResolveModelWithCascadeFromModels(crit, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: "orchestrator", Now: now,
	})
	if err != nil || decOrch.Resolved.Enum != "MODEL_TEST_CARBON_XHIGH" || decOrch.Operator != "op_a" {
		t.Fatalf("expected orchestrator Op A neon-xhigh -> carbon-xhigh, got %+v err=%v", decOrch, err)
	}
}

func TestCascade3PExhaustedGoogleFallbackAndStrictCrossFamily(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	// 1. 3P worker (AllowSpillover=true) at 1% -> equivalent-rank Google fallback (R3).
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-anthropic-wtu", 1.0, now.Add(4*time.Hour))
	decW, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-medium", Role: RoleWorker, AllowSpillover: true, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !decW.FallbackFrom3P || !decW.Cascaded || decW.Operator != "3p_google_fallback" || decW.Family != "google" {
		t.Fatalf("expected 3p-worker Google fallback, got %+v", decW)
	}
	if gotRank := InferModelCostRank(decW.Resolved.Label, decW.Resolved.Enum, decW.Alias); gotRank != 3 {
		t.Fatalf("expected equivalent R3 Google fallback for opus-medium, got rank=%d (%+v)", gotRank, decW)
	}

	// 2. Anthropic verifier (R4 opus-high) at 1%, AvoidCheckpoints=["hydrogen"] -> non-hydrogen R4 Google fallback.
	decV1, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"hydrogen"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !decV1.FallbackFrom3P || decV1.Operator != "3p_google_fallback" || decV1.Family != "google" || decV1.Checkpoint == "hydrogen" {
		t.Fatalf("expected non-hydrogen R4 Google fallback for verifier, got %+v", decV1)
	}

	// 3. Anthropic verifier at 1%, AvoidCheckpoints=["neon"] with carbon degraded -> picks hydrogen-xhigh!
	cong := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"MODEL_TEST_NEON_XHIGH":     {ServingPool: "pool-a", Bucket: "degraded", DegradedArmShare: 1.0},
			"MODEL_TEST_CARBON_XHIGH":   {ServingPool: "pool-b", Bucket: "degraded", DegradedArmShare: 0.8},
			"MODEL_TEST_HYDROGEN_XHIGH": {ServingPool: "pool-c", Bucket: "fast", DegradedArmShare: 0.0},
		},
	}
	decV2, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"neon"}, Congestion: cong, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if decV2.Resolved.Enum != "MODEL_TEST_HYDROGEN_XHIGH" || !decV2.FallbackFrom3P || decV2.Operator != "3p_google_fallback" {
		t.Fatalf("expected hydrogen-xhigh fallback avoiding neon + degraded carbon, got %+v", decV2)
	}

	// 4. RequireStrictCrossFamily=true on exhausted verifier -> returns ErrStrictCrossFamilyExhausted.
	_, err = ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, RequireStrictCrossFamily: true, Now: now,
	})
	if !errors.Is(err, ErrStrictCrossFamilyExhausted) {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted, got %v", err)
	}

	// 5. Auto-restore once Anthropic recovers above 2% (e.g. 25%, fine for verifier).
	setBucketQuota(models, "bucket-anthropic-wtu", 25.0, now.Add(20*time.Hour))
	decRestored, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if decRestored.Resolved.Enum != "MODEL_TEST_OPUS_HIGH" || decRestored.FallbackFrom3P || decRestored.Cascaded {
		t.Fatalf("expected verifier auto-restore to opus-high at 25%%, got %+v", decRestored)
	}
}

func TestCascadeOpBWTUSoftThrottleAndCallBucketSkip(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)

	// 1. Neon WTU in (2%, 15%] -> Op B downshifts neon-xhigh -> neon-high.
	setBucketQuota(models, "bucket-neon-wtu", 10.0, now.Add(5*time.Hour))
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_NEON_HIGH" || dec.Operator != "op_b" || !dec.Cascaded {
		t.Fatalf("expected Op B neon-xhigh->neon-high at 10%% WTU, got %+v err=%v", dec, err)
	}

	// 2. Call bucket at 10% (bucket-hydrogen) MUST NOT trigger Op B!
	callModels := makeFullCascadeTestCatalog(now)
	setBucketQuota(callModels, "bucket-hydrogen", 10.0, now.Add(10*time.Hour))
	setBucketQuota(callModels, "bucket-neon-wtu", 10.0, now.Add(10*time.Hour))
	setBucketQuota(callModels, "bucket-argon", 10.0, now.Add(10*time.Hour))
	setBucketQuota(callModels, "bucket-carbon", 10.0, now.Add(10*time.Hour))
	decCall, err := ResolveModelWithCascadeFromModels(callModels, CascadeRequest{
		Requested: "hydrogen-high", Role: RoleWorker, AllowSpillover: true, Now: now,
	})
	if err != nil || decCall.Operator == "op_b" {
		t.Fatalf("call bucket must NEVER trigger Op B, got %+v err=%v", decCall, err)
	}

	// 3. Anthropic WTU at 10% for verifier: steps down within same canonical model (opus-high -> opus-medium, sonnet-max -> sonnet-high).
	setBucketQuota(models, "bucket-anthropic-wtu", 10.0, now.Add(5*time.Hour))
	decOpus, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Now: now,
	})
	if err != nil || decOpus.Resolved.Enum != "MODEL_TEST_OPUS_MED" || decOpus.Operator != "op_b" {
		t.Fatalf("expected Op B opus-high->opus-medium at 10%%, got %+v err=%v", decOpus, err)
	}
	decSonnet, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "sonnet-max", Role: RoleVerifier, AllowSpillover: true, Now: now,
	})
	if err != nil || decSonnet.Resolved.Enum != "MODEL_TEST_SONNET_HIGH" || decSonnet.Operator != "op_b" {
		t.Fatalf("expected Op B sonnet-max->sonnet-high at 10%%, got %+v err=%v", decSonnet, err)
	}
}

func TestCascadeOpDDisabledAndCrossModelOutage(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	// 1. Single variant disabled: neon-xhigh -> neon-high, opus-high -> opus-medium.
	models := makeFullCascadeTestCatalog(now)
	disableEnums(models, "MODEL_TEST_NEON_XHIGH", "MODEL_TEST_OPUS_HIGH")

	decNeon, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, Now: now,
	})
	if err != nil || decNeon.Resolved.Enum != "MODEL_TEST_NEON_HIGH" || decNeon.Operator != "op_d" {
		t.Fatalf("expected Op D neon-xhigh->neon-high, got %+v err=%v", decNeon, err)
	}
	decOpus, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Now: now,
	})
	if err != nil || decOpus.Resolved.Enum != "MODEL_TEST_OPUS_MED" || decOpus.Operator != "op_d" {
		t.Fatalf("expected Op D opus-high->opus-medium, got %+v err=%v", decOpus, err)
	}

	// 2. Full Opus outage (all Opus disabled) with Anthropic=25% (>2%):
	//    verifier falls back to Sonnet (op_d); worker blocked by 40% reserve falls back to Google!
	outage := makeFullCascadeTestCatalog(now)
	setBucketQuota(outage, "bucket-anthropic-wtu", 25.0, now.Add(10*time.Hour))
	disableEnums(outage, "MODEL_TEST_OPUS_LOW", "MODEL_TEST_OPUS_MED", "MODEL_TEST_OPUS_HIGH", "MODEL_TEST_OPUS_MAX")

	decSonnet, err := ResolveModelWithCascadeFromModels(outage, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Now: now,
	})
	if err != nil || decSonnet.Checkpoint != "sonnet-5.5" || decSonnet.Operator != "op_d" {
		t.Fatalf("expected full Opus outage verifier -> Sonnet (op_d), got %+v err=%v", decSonnet, err)
	}

	decWorkerReserve, err := ResolveModelWithCascadeFromModels(outage, CascadeRequest{
		Requested: "opus-high", Role: RoleWorker, AllowSpillover: true, Now: now,
	})
	if err != nil || !decWorkerReserve.FallbackFrom3P || decWorkerReserve.Family != "google" {
		t.Fatalf("expected worker during full Opus outage at 25%% <= 40%% to fallback to Google, got %+v err=%v", decWorkerReserve, err)
	}

	// 3. Disable all Sonnet too (ALL 3P disabled) -> automatic 3P-to-Google fallback!
	disableEnums(outage, "MODEL_TEST_SONNET_LOW", "MODEL_TEST_SONNET_MED", "MODEL_TEST_SONNET_HIGH", "MODEL_TEST_SONNET_MAX")
	decAll3P, err := ResolveModelWithCascadeFromModels(outage, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"hydrogen"}, Now: now,
	})
	if err != nil || !decAll3P.FallbackFrom3P || decAll3P.Operator != "3p_google_fallback" || decAll3P.Checkpoint == "hydrogen" {
		t.Fatalf("expected ALL 3P disabled -> checkpoint-diverse Google fallback, got %+v err=%v", decAll3P, err)
	}
}

func TestCascadeOpCCongestionAndOverlapRejection(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)

	// 1. hydrogen-high degraded on pool-alpha; neon-medium shares pool-alpha (overlap=1.0 -> rejected);
	//    argon-high has DegradedArmShare=0.65 (>=0.50 -> rejected); carbon-medium is clean on pool-gamma -> picked!
	cong := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"MODEL_TEST_HYDROGEN_HIGH": {ServingPool: "pool-alpha", Bucket: "degraded", DegradedArmShare: 1.0, ArmWeights: map[string]float64{"pool-alpha": 1.0}},
			"MODEL_TEST_NEON_MED":      {ServingPool: "pool-alpha", Bucket: "fast", DegradedArmShare: 0.0, ArmWeights: map[string]float64{"pool-alpha": 1.0}},
			"MODEL_TEST_ARGON_HIGH":    {ServingPool: "pool-beta", Bucket: "degraded", DegradedArmShare: 0.65, ArmWeights: map[string]float64{"pool-beta": 0.65, "pool-gamma": 0.35}},
			"MODEL_TEST_CARBON_MED":    {ServingPool: "pool-gamma", Bucket: "fast", DegradedArmShare: 0.0, ArmWeights: map[string]float64{"pool-gamma": 1.0}},
		},
	}
	if ov := cong.PoolOverlap("MODEL_TEST_HYDROGEN_HIGH", "", "MODEL_TEST_NEON_MED", ""); ov != 1.0 {
		t.Fatalf("expected overlap=1.0, got %v", ov)
	}
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, Congestion: cong, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_CARBON_MED" || dec.Operator != "op_c" {
		t.Fatalf("expected Op C to skip overlap & degraded arms and reroute to carbon-medium, got %+v err=%v", dec, err)
	}

	// 2. Target bucket <= 15% is rejected for Op C.
	lowTarget := makeFullCascadeTestCatalog(now)
	setBucketQuota(lowTarget, "bucket-carbon", 12.0, now.Add(10*time.Hour))
	decLow, err := ResolveModelWithCascadeFromModels(lowTarget, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, Congestion: cong, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if decLow.Resolved.Enum == "MODEL_TEST_CARBON_MED" {
		t.Fatalf("Op C must reject target bucket <=15%%, got %+v", decLow)
	}

	// 3. Stale congestion fails open (no Op C!).
	staleCong := cong
	staleCong.Stale = true
	decStale, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "hydrogen-high", Role: RoleWorker, AllowSpillover: true, Congestion: staleCong, Now: now,
	})
	if err != nil || decStale.Operator == "op_c" {
		t.Fatalf("stale congestion must fail open (no Op C), got %+v err=%v", decStale, err)
	}

	// 4. Anthropic Op C reroutes degraded opus-high to distinct clean sonnet-high.
	congAnth := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"MODEL_TEST_OPUS_HIGH":   {ServingPool: "pool-opus", Bucket: "degraded", Is3P: true, DegradedArmShare: 1.0, ArmWeights: map[string]float64{"pool-opus": 1.0}},
			"MODEL_TEST_SONNET_HIGH": {ServingPool: "pool-sonnet", Bucket: "fast", Is3P: true, DegradedArmShare: 0.0, ArmWeights: map[string]float64{"pool-sonnet": 1.0}},
		},
	}
	decAnth, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congAnth, Now: now,
	})
	if err != nil || decAnth.Resolved.Enum != "MODEL_TEST_SONNET_HIGH" || decAnth.Operator != "op_c" {
		t.Fatalf("expected Op C opus-high -> sonnet-high, got %+v err=%v", decAnth, err)
	}
}

func TestCascadeHeadroomTTRScoring(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	// 1. Primary comfortably healthy (80%) -> rank-0 primary (hydrogen-medium) stays selected.
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-hydrogen", 80.0, now.Add(10*time.Hour))
	setBucketQuota(models, "bucket-neon-wtu", 100.0, now.Add(10*time.Hour))
	setBucketQuota(models, "bucket-carbon", 100.0, now.Add(10*time.Hour))
	decHealthy, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || decHealthy.Resolved.Enum != "MODEL_TEST_HYDROGEN_MED" || decHealthy.Cascaded {
		t.Fatalf("expected healthy primary hydrogen-medium to stay selected, got %+v err=%v", decHealthy, err)
	}

	// 2. Explicit-capacity TTR urgency: primary drains to 18% (10h reset) while peer resets in 1h (100%) -> promotes neon-low!
	setBucketQuota(models, "bucket-hydrogen", 18.0, now.Add(10*time.Hour))
	setBucketQuota(models, "bucket-neon-wtu", 100.0, now.Add(1*time.Hour))
	decPromote, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || decPromote.Resolved.Enum != "MODEL_TEST_NEON_LOW" || decPromote.Operator != "score" || !decPromote.Cascaded {
		t.Fatalf("expected Headroom x TTR scoring to promote fast-resetting neon-low as hydrogen drains to 18%%, got %+v err=%v", decPromote, err)
	}

	// 3. Capacity-optional scoring: zero QuotaCapacity still compares quota headroom cleanly on equal reset windows.
	capOpt := makeFullCascadeTestCatalog(now)
	for i := range capOpt {
		capOpt[i].QuotaCapacity = 0
	}
	setBucketQuota(capOpt, "bucket-hydrogen", 18.0, now.Add(10*time.Hour))
	setBucketQuota(capOpt, "bucket-neon-wtu", 100.0, now.Add(10*time.Hour))
	decCapOpt, err := ResolveModelWithCascadeFromModels(capOpt, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || decCapOpt.Resolved.Enum != "MODEL_TEST_NEON_LOW" || decCapOpt.Operator != "score" {
		t.Fatalf("expected capacity-optional scoring to promote neon-low, got %+v err=%v", decCapOpt, err)
	}

	// 4. Reserve factor cushions a small explicit-capacity bucket (5k at 6% -> ~25 tasks -> reserveFactor=0 -> promotes abundant peer!).
	smallCap := makeFullCascadeTestCatalog(now)
	for i := range smallCap {
		if smallCap[i].BucketID == "bucket-hydrogen" {
			smallCap[i].QuotaCapacity = 5000
		}
	}
	setBucketQuota(smallCap, "bucket-hydrogen", 6.0, now.Add(10*time.Hour))
	setBucketQuota(smallCap, "bucket-neon-wtu", 90.0, now.Add(10*time.Hour))
	decReserve, err := ResolveModelWithCascadeFromModels(smallCap, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || decReserve.Resolved.Enum == "MODEL_TEST_HYDROGEN_MED" || decReserve.Operator != "score" || decReserve.Family != "google" {
		t.Fatalf("expected reserveFactor to cushion small 5k bucket at 6%% and promote a healthy Google peer, got %+v err=%v", decReserve, err)
	}
}

func TestCascadeMidLeaseStickinessAndBypass(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-hydrogen", 18.0, now.Add(10*time.Hour))
	setBucketQuota(models, "bucket-neon-wtu", 100.0, now.Add(1*time.Hour))

	// 1. Cooldown < 90s blocks soft score switch on warm lease.
	decCool, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard,
		WarmLease: true, CurrentEnum: "MODEL_TEST_HYDROGEN_MED", LastSwitchAt: now.Add(-30 * time.Second), Now: now,
	})
	if err != nil || decCool.Resolved.Enum != "MODEL_TEST_HYDROGEN_MED" || decCool.Operator != "sticky_keep" {
		t.Fatalf("expected <90s cooldown to keep hydrogen-medium, got %+v err=%v", decCool, err)
	}

	// 2. MaxHorizontalSwitchesPerLease (2) blocks soft switch even after cooldown.
	decCap, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard,
		WarmLease: true, CurrentEnum: "MODEL_TEST_HYDROGEN_MED", LastSwitchAt: now.Add(-5 * time.Minute),
		HorizontalSwitches: MaxHorizontalSwitchesPerLease, Now: now,
	})
	if err != nil || decCap.Resolved.Enum != "MODEL_TEST_HYDROGEN_MED" || decCap.Operator != "sticky_keep" {
		t.Fatalf("expected switch cap to keep hydrogen-medium, got %+v err=%v", decCap, err)
	}

	// 3. Hard freeze (<=2%) BYPASSES both cooldown and switch cap!
	setBucketQuota(models, "bucket-hydrogen", 1.5, now.Add(10*time.Hour))
	decBypass, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard,
		WarmLease: true, CurrentEnum: "MODEL_TEST_HYDROGEN_MED", LastSwitchAt: now.Add(-5 * time.Second),
		HorizontalSwitches: MaxHorizontalSwitchesPerLease, Now: now,
	})
	if err != nil || decBypass.Resolved.Enum != "MODEL_TEST_NEON_LOW" || decBypass.Operator != "op_a" {
		t.Fatalf("expected hard freeze <=2%% to bypass stickiness and switch to neon-low, got %+v err=%v", decBypass, err)
	}

	// 4. >=2 recent 429s BYPASSES stickiness too!
	setBucketQuota(models, "bucket-hydrogen", 80.0, now.Add(10*time.Hour))
	bc := NewBucketQuotaController(64)
	bc.nowFn = func() time.Time { return now }
	bc.UpdateFromModels(models)
	bc.RecordBucket429("bucket-hydrogen")
	bc.RecordBucket429("bucket-hydrogen")
	dec429, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard,
		WarmLease: true, CurrentEnum: "MODEL_TEST_HYDROGEN_MED", LastSwitchAt: now.Add(-5 * time.Second),
		HorizontalSwitches: MaxHorizontalSwitchesPerLease, Buckets: bc, Now: now,
	})
	if err != nil || dec429.Resolved.Enum != "MODEL_TEST_NEON_LOW" || dec429.Operator != "op_a" {
		t.Fatalf("expected >=2 429s to bypass stickiness, got %+v err=%v", dec429, err)
	}

	// 5. Warm 3P worker lease crossing <=40% (at 25%) finishes active lease; at <=2% bypasses to Google fallback.
	models3P := makeFullCascadeTestCatalog(now)
	setBucketQuota(models3P, "bucket-anthropic-wtu", 25.0, now.Add(10*time.Hour))
	decWarm3P, err := ResolveModelWithCascadeFromModels(models3P, CascadeRequest{
		Requested: "opus-high", Role: RoleWorker, AllowSpillover: true,
		WarmLease: true, CurrentEnum: "MODEL_TEST_OPUS_HIGH", Now: now,
	})
	if err != nil || decWarm3P.Resolved.Enum != "MODEL_TEST_OPUS_HIGH" || decWarm3P.Operator != "sticky_keep" {
		t.Fatalf("expected warm 3P worker lease at 25%% to finish active lease, got %+v err=%v", decWarm3P, err)
	}
	setBucketQuota(models3P, "bucket-anthropic-wtu", 1.0, now.Add(10*time.Hour))
	decHard3P, err := ResolveModelWithCascadeFromModels(models3P, CascadeRequest{
		Requested: "opus-high", Role: RoleWorker, AllowSpillover: true,
		WarmLease: true, CurrentEnum: "MODEL_TEST_OPUS_HIGH", LastSwitchAt: now.Add(-5 * time.Second),
		HorizontalSwitches: MaxHorizontalSwitchesPerLease, Now: now,
	})
	if err != nil || !decHard3P.FallbackFrom3P || decHard3P.Operator != "3p_google_fallback" {
		t.Fatalf("expected warm 3P worker lease at 1%% to bypass stickiness to Google fallback, got %+v err=%v", decHard3P, err)
	}
}

func TestEscalationSelectNextVerticalRungAndMaxRankCap(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	newTestBuckets := func(m []lsclient.ModelInfo) *BucketQuotaController {
		bc := NewBucketQuotaController(64)
		bc.nowFn = func() time.Time { return now }
		bc.UpdateFromModels(m)
		return bc
	}
	models := makeFullCascadeTestCatalog(now)

	// 1. MaxRank cap prevents climbing above R2.
	alias, enum, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_HYDROGEN_MED", Role: RoleWorker, MaxRank: 2, Models: models, Buckets: newTestBuckets(models),
	})
	if ok {
		t.Fatalf("expected MaxRank=2 to cap escalation from R2 hydrogen-medium, got alias=%q enum=%q", alias, enum)
	}

	// 2. Skips disabled/frozen/degraded rungs when healthy same-rank peer exists.
	skipModels := makeFullCascadeTestCatalog(now)
	disableEnums(skipModels, "MODEL_TEST_HYDROGEN_HIGH")
	alias, enum, _, fam, _, fb3P, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_HYDROGEN_MED", Role: RoleWorker, MaxRank: 3, Models: skipModels, Buckets: newTestBuckets(skipModels),
	})
	if !ok || enum != "MODEL_TEST_NEON_HIGH" || fam != "google" || fb3P {
		t.Fatalf("expected R2->R3 skipping disabled hydrogen-high to pick neon-high, got alias=%q enum=%q fam=%q fb=%v ok=%v", alias, enum, fam, fb3P, ok)
	}

	// 3. Worker 3P overflow-only: enters opus-medium ONLY if all Google R3 unavailable AND Anthropic > 40%!
	ovModels := makeFullCascadeTestCatalog(now)
	setBucketQuota(ovModels, "bucket-hydrogen", 1.0, now.Add(10*time.Hour))
	setBucketQuota(ovModels, "bucket-neon-wtu", 1.0, now.Add(10*time.Hour))
	setBucketQuota(ovModels, "bucket-carbon", 1.0, now.Add(10*time.Hour))
	setBucketQuota(ovModels, "bucket-argon", 1.0, now.Add(10*time.Hour))
	setBucketQuota(ovModels, "bucket-anthropic-wtu", 30.0, now.Add(10*time.Hour))
	_, enumNoOv, _, famNoOv, _, _, okNoOv := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_HYDROGEN_MED", Role: RoleWorker, MaxRank: 3, Models: ovModels, Buckets: newTestBuckets(ovModels),
	})
	if okNoOv && famNoOv == "anthropic" {
		t.Fatalf("worker escalation must NOT enter 3P at 30%% <= 40%%, got %q", enumNoOv)
	}
	setBucketQuota(ovModels, "bucket-anthropic-wtu", 60.0, now.Add(10*time.Hour))
	aliasOv, enumOv, _, famOv, _, _, okOv := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_HYDROGEN_MED", Role: RoleWorker, MaxRank: 3, Models: ovModels, Buckets: newTestBuckets(ovModels),
	})
	if !okOv || enumOv != "MODEL_TEST_OPUS_MED" || famOv != "anthropic" {
		t.Fatalf("expected 3P overflow opus-medium at 60%% when all Google R3 frozen, got alias=%q enum=%q fam=%q ok=%v", aliasOv, enumOv, famOv, okOv)
	}

	// 4. Exhausted Anthropic verifier cascades to equivalent-rank checkpoint-diverse Google rung.
	exModels := makeFullCascadeTestCatalog(now)
	setBucketQuota(exModels, "bucket-anthropic-wtu", 1.0, now.Add(10*time.Hour))
	exBuckets := newTestBuckets(exModels)
	aliasV, enumV, _, famV, _, fbV, okV := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_OPUS_HIGH", Role: RoleVerifier, AvoidCheckpoints: []string{"hydrogen"}, Models: exModels, Buckets: exBuckets,
	})
	if !okV || !fbV || famV != "google" || InferModelCheckpoint("", enumV, aliasV) == "hydrogen" {
		t.Fatalf("expected exhausted Anthropic verifier -> non-hydrogen R4 Google fallback, got alias=%q enum=%q fam=%q fb=%v ok=%v", aliasV, enumV, famV, fbV, okV)
	}

	// Strict cross-family rejects Google fallback on exhausted Anthropic verifier.
	_, _, _, _, _, _, okStrict := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_OPUS_HIGH", Role: RoleVerifier, RequireStrictCrossFamily: true, Models: exModels, Buckets: exBuckets,
	})
	if okStrict {
		t.Fatalf("expected RequireStrictCrossFamily=true to refuse Google fallback when 3P exhausted")
	}
}

func TestEscalationAnthropicVerifierNoDowngradeFromRank4Sonnet(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-anthropic-wtu", 60.0, now.Add(10*time.Hour))
	bc := NewBucketQuotaController(64)
	bc.nowFn = func() time.Time { return now }
	bc.UpdateFromModels(models)

	// Rank-4 non-Opus Anthropic model (sonnet-max) MUST NOT downgrade to R2 opus-low.
	alias, enum, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_SONNET_MAX", Role: RoleVerifier, Models: models, Buckets: bc,
	})
	if ok {
		t.Fatalf("expected no downgrade from R4 sonnet-max verifier, got alias=%q enum=%q fam=%q", alias, enum, fam)
	}

	// Lower-rank Sonnet verifiers still escalate strictly upward on anthLadder.
	alias2, enum2, _, _, _, _, ok2 := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_SONNET_LOW", Role: RoleVerifier, Models: models, Buckets: bc, // R2 -> R3 opus-medium
	})
	if !ok2 || enum2 != "MODEL_TEST_OPUS_MED" {
		t.Fatalf("expected R2 sonnet-low verifier to escalate to opus-medium, got alias=%q enum=%q ok=%v", alias2, enum2, ok2)
	}
	alias3, enum3, _, _, _, _, ok3 := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "MODEL_TEST_SONNET_HIGH", Role: RoleVerifier, Models: models, Buckets: bc, // R3 -> R4 opus-high
	})
	if !ok3 || enum3 != "MODEL_TEST_OPUS_HIGH" {
		t.Fatalf("expected R3 sonnet-high verifier to escalate to opus-high, got alias=%q enum=%q ok=%v", alias3, enum3, ok3)
	}
}

func TestCascadeExpiredResetClearsFreezeThrottleAndReserve(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	pastReset := now.Add(-5 * time.Second)

	// 1. Expired trivial Flash Lite at 0% (resetTime <= now) must stay on primary flash-lite.
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "bucket-lite", 0.0, pastReset)
	decLite, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "flash-lite", Role: RoleWorker, Now: now,
	})
	if err != nil || decLite.Resolved.Enum != "MODEL_TEST_FLASH_LITE" || decLite.Operator != "primary" || decLite.Cascaded {
		t.Fatalf("expected expired flash-lite reset to stay on primary, got %+v err=%v", decLite, err)
	}

	// 2. Expired hard-frozen standard bucket (1.0%, past reset) must NOT trigger Op A spillover.
	setBucketQuota(models, "bucket-hydrogen", 1.0, pastReset)
	decStd, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || decStd.Resolved.Enum != "MODEL_TEST_HYDROGEN_MED" || decStd.Operator != "primary" || decStd.Cascaded {
		t.Fatalf("expected expired bucket-hydrogen reset to stay on primary hydrogen-medium, got %+v err=%v", decStd, err)
	}

	// 3. Expired WTU bucket at 10% (in 2%..15%, past reset) must NOT trigger Op B soft throttle.
	setBucketQuota(models, "bucket-neon-wtu", 10.0, pastReset)
	decWTU, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, Now: now,
	})
	if err != nil || decWTU.Resolved.Enum != "MODEL_TEST_NEON_XHIGH" || decWTU.Operator != "primary" || decWTU.Cascaded {
		t.Fatalf("expected expired Neon WTU reset to skip Op B and stay on neon-xhigh, got %+v err=%v", decWTU, err)
	}

	// 4. Expired Op C target bucket (10% stale quota, past reset) is admitted cleanly.
	cong := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"MODEL_TEST_HYDROGEN_HIGH": {ServingPool: "pool-h", Bucket: "degraded", DegradedArmShare: 1.0, ArmWeights: map[string]float64{"pool-h": 1.0}},
			"MODEL_TEST_NEON_MED":      {ServingPool: "pool-n", Bucket: "fast", DegradedArmShare: 0.0, ArmWeights: map[string]float64{"pool-n": 1.0}},
		},
	}
	decOpC, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "hydrogen-high", Role: RoleWorker, AllowSpillover: true, Congestion: cong, Now: now,
	})
	if err != nil || decOpC.Resolved.Enum != "MODEL_TEST_NEON_MED" || decOpC.Operator != "op_c" {
		t.Fatalf("expected expired Neon bucket (past reset) admitted as Op C target neon-medium, got %+v err=%v", decOpC, err)
	}

	// 5. Expired Anthropic bucket (1.0% stale quota, past reset) unfreezes worker 3P overflow when all Google rungs are frozen.
	futureReset := now.Add(5 * time.Hour)
	setBucketQuota(models, "bucket-hydrogen", 1.0, futureReset)
	setBucketQuota(models, "bucket-neon-wtu", 1.0, futureReset)
	setBucketQuota(models, "bucket-carbon", 1.0, futureReset)
	setBucketQuota(models, "bucket-anthropic-wtu", 1.0, pastReset)
	decOv, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	})
	if err != nil || decOv.Resolved.Enum != "MODEL_TEST_OPUS_LOW" || decOv.Operator != "op_a" {
		t.Fatalf("expected expired Anthropic bucket reset to unblock overflow opus-low, got %+v err=%v", decOv, err)
	}
}

func TestEnrichedModelInfoJSONAndMetadataForAPI(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := []lsclient.ModelInfo{
		{
			Label:      "Claude Opus 5.5 (High)",
			ModelEnum:  "MODEL_TEST_OPUS_HIGH",
			QuotaUnit:  "WTU",
			QuotaKnown: true,
			QuotaPct:   25.0,
			ResetTime:  now.Add(6 * time.Hour).Format(time.RFC3339),
			// Intentionally omit BucketID to verify Tier 2 resolution populates bucket_id cleanly without shadowing!
		},
		{
			Label:         "Gemini 4 Neon (XHigh)",
			ModelEnum:     "MODEL_TEST_NEON_XHIGH",
			BucketID:      "bucket-neon-wtu",
			QuotaUnit:     "WTU",
			QuotaCapacity: 50000000,
			QuotaKnown:    true,
			QuotaPct:      1.5,
			ResetTime:     now.Add(2 * time.Hour).Format(time.RFC3339),
		},
	}

	bc := NewBucketQuotaController(64)
	bc.nowFn = func() time.Time { return now }
	bc.UpdateFromModels(models)

	snap := CongestionSnapshot{
		Available: true,
		Stale:     false,
		ByEnum: map[string]PoolCongestion{
			"MODEL_TEST_NEON_XHIGH": {
				ServingPool:      "pool-neon",
				Bucket:           "degraded",
				DegradedArmShare: 1.0,
			},
		},
	}

	enriched := ModelMetadataForAPI(models, bc, snap)
	if len(enriched) != 2 {
		t.Fatalf("expected 2 enriched models, got %d", len(enriched))
	}

	// Verify Opus (verifier_reserve_active=true, bucket_id populated & unshadowed in JSON).
	raw0, err := json.Marshal(enriched[0])
	if err != nil {
		t.Fatal(err)
	}
	var m0 map[string]any
	if err := json.Unmarshal(raw0, &m0); err != nil {
		t.Fatal(err)
	}
	if bid, _ := m0["bucket_id"].(string); !strings.HasPrefix(bid, "cluster:anthropic:") {
		t.Fatalf("expected Tier 2 cluster bucket_id in marshaled JSON (no shadowing!), got %s", string(raw0))
	}
	if m0["family"] != "anthropic" || m0["checkpoint"] != "opus-5.5" || m0["unit"] != "WTU" || m0["verifier_reserve_active"] != true {
		t.Fatalf("unexpected Opus enriched JSON: %s", string(raw0))
	}

	// Verify Neon (frozen=true, serving_pool=pool-neon, congestion_bucket=degraded, degraded_arm_share=1).
	raw1, err := json.Marshal(enriched[1])
	if err != nil {
		t.Fatal(err)
	}
	var m1 map[string]any
	if err := json.Unmarshal(raw1, &m1); err != nil {
		t.Fatal(err)
	}
	if m1["bucket_id"] != "bucket-neon-wtu" || m1["frozen"] != true ||
		m1["serving_pool"] != "pool-neon" || m1["congestion_bucket"] != "degraded" ||
		m1["degraded_arm_share"] != float64(1) || m1["cost_rank"] != float64(4) {
		t.Fatalf("unexpected Neon enriched JSON: %s", string(raw1))
	}

	// Also test ResolveModelWithCascade via fake LS client.
	ls := newFakeSwarmLS()
	ls.setModels(makeFullCascadeTestCatalog(now))
	dec, err := ResolveModelWithCascade(context.Background(), ls, CascadeRequest{
		Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Buckets: bc, Now: now,
	})
	if err != nil || dec.Resolved.Enum != "MODEL_TEST_HYDROGEN_MED" {
		t.Fatalf("ResolveModelWithCascade via fake LS failed: dec=%+v err=%v", dec, err)
	}
}
