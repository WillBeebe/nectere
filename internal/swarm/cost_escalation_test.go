package swarm

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestSelectNextAnnealRung_CongestionIsDegradedAndAutoEnrolled(t *testing.T) {
	now := time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC)

	t.Run("google_anneal_skips_degraded_target_and_falls_back_when_only_degraded", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		models := makeCatalogWith(now, map[string]float64{
			synthBucketAlpha:     90,
			synthBucketFlashNext: 90,
			synthBucketProNext:   90,
			synthBucketBetaWTU:   90,
		})
		bc := newBucketCtrlAt(now, models)

		// Both flash-next and alpha-low are healthy R2 candidates; marking flash-next
		// degraded via CongestionSnapshot routes SelectNextAnnealRung to healthy alpha-low.
		congFlashDeg := mkCong(false,
			poolRow{enum: synthCodeFlashNext, pool: "pool-deg", bucket: "b-deg", deg: 1.0, weights: w1("pool-deg", 1)},
			poolRow{enum: synthCodeAlphaLow, pool: "pool-ok", bucket: "b-ok", deg: 0.0, weights: w1("pool-ok", 1)},
		)
		_, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum: synthCodeProNext,
			Role:        RoleWorker,
			QuotaClass:  QuotaClassCritical,
			WarmLease:   true,
			Models:      models,
			Buckets:     bc,
			Congestion:  congFlashDeg,
		})
		if !ok || fam != "google" || en == synthCodeFlashNext {
			t.Fatalf("expected non-degraded R2 target instead of %s, got en=%q fam=%q ok=%v", synthCodeFlashNext, en, fam, ok)
		}
		if en != synthCodeAlphaLow && en != synthCodeAlphaMed {
			t.Fatalf("expected healthy alpha R2 rung, got %q", en)
		}

		// Step-0 R4->R4 WTU->FlashTrust offload respects !cong.IsDegraded too.
		_, wtuOff, _, _, _, okWTU := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum:  synthCodeBetaXHigh,
			Role:         RoleWorker,
			QuotaClass:   QuotaClassCritical,
			WarmLease:    true,
			AnnealStep:   0,
			EstCtxTokens: 50_000,
			Models:       models,
			Buckets:      bc,
			Congestion:   congFlashDeg,
		})
		if !okWTU || wtuOff == synthCodeFlashNext {
			t.Fatalf("step-0 WTU offload should skip degraded %s, got %q ok=%v", synthCodeFlashNext, wtuOff, okWTU)
		}

		// When all non-degraded R2/R3 alternatives are unavailable, SelectNextAnnealRung
		// still falls back to degraded flash-next instead of stranding the worker.
		onlyFlashDeg := makeCatalogWith(now, map[string]float64{
			synthBucketAlpha:     0,
			synthBucketFlashNext: 90,
			synthBucketProNext:   90,
			synthBucketBetaWTU:   0,
		})
		bcOnlyDeg := newBucketCtrlAt(now, onlyFlashDeg)
		_, fallbackEn, _, _, note, okFB := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum: synthCodeProNext,
			Role:        RoleWorker,
			QuotaClass:  QuotaClassCritical,
			WarmLease:   true,
			Models:      onlyFlashDeg,
			Buckets:     bcOnlyDeg,
			Congestion:  congFlashDeg,
		})
		if !okFB || fallbackEn != synthCodeFlashNext || !strings.Contains(note, "degraded fallback") {
			t.Fatalf("expected degraded fallback to %s with note, got en=%q note=%q ok=%v", synthCodeFlashNext, fallbackEn, note, okFB)
		}
	})

	t.Run("exposes_auto_enrolled_newer_google_models_to_annealing", func(t *testing.T) {
		restore := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
		t.Cleanup(restore)

		reset := now.Add(6 * time.Hour).Format(time.RFC3339)
		models := []lsclient.ModelInfo{
			{ModelEnum: "MODEL_SYNTH_NOVA_HIGH", Label: "Gemini 5 Nova (High)", BucketID: "google-nova", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
			{ModelEnum: "MODEL_SYNTH_PRISM_LOW", Label: "Gemini 5 Prism (Low)", BucketID: "google-prism", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
			{ModelEnum: "pro", Label: "Gemini Pro", BucketID: "google-pro", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
			{ModelEnum: "flash", Label: "Gemini Flash", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		}
		bc := newBucketCtrlAt(now, models)

		// Unseen rank-4 Nova (High) must anneal downward rather than failing rank lookup.
		// When static "flash" is degraded by congestion, annealing selects unseen auto-enrolled
		// rank-2 Prism (Low)!
		congFlashDeg := mkCong(false, poolRow{enum: "flash", pool: "pool-deg", bucket: "b-deg", deg: 1.0, weights: w1("pool-deg", 1)})
		_, target, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum:  "MODEL_SYNTH_NOVA_HIGH",
			CurrentLabel: "Gemini 5 Nova (High)",
			Role:         RoleWorker,
			QuotaClass:   QuotaClassCritical,
			WarmLease:    true,
			Models:       models,
			Buckets:      bc,
			Congestion:   congFlashDeg,
		})
		if !ok || fam != "google" || target != "MODEL_SYNTH_PRISM_LOW" {
			t.Fatalf("expected auto-enrolled Nova (High) -> auto-enrolled Prism (Low), got target=%q fam=%q ok=%v", target, fam, ok)
		}

		// Direct anneal from PublicDefault pro-max with only auto-enrolled Prism (Low) healthy.
		onlyPrism := []lsclient.ModelInfo{
			{ModelEnum: "pro-max", Label: "Gemini Pro (Max)", BucketID: "google-pro", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
			{ModelEnum: "MODEL_SYNTH_PRISM_LOW", Label: "Gemini 5 Prism (Low)", BucketID: "google-prism", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		}
		bcH := newBucketCtrlAt(now, onlyPrism)
		_, hTarget, _, hFam, _, hOk := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum:  "pro-max",
			CurrentLabel: "Gemini Pro (Max)",
			Role:         RoleWorker,
			QuotaClass:   QuotaClassCritical,
			WarmLease:    true,
			Models:       onlyPrism,
			Buckets:      bcH,
		})
		if !hOk || hFam != "google" || hTarget != "MODEL_SYNTH_PRISM_LOW" {
			t.Fatalf("expected pro-max -> auto-enrolled Prism (Low), got target=%q fam=%q ok=%v", hTarget, hFam, hOk)
		}
	})
}
