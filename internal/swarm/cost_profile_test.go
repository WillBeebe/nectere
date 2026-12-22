package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestAutoEnrollModel_BucketIDAndNewerModelRanks(t *testing.T) {
	restore := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
	t.Cleanup(restore)

	cp := currentCompiledProfile()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)

	t.Run("populates_bucketID_from_wire_BucketID", func(t *testing.T) {
		unseen := lsclient.ModelInfo{
			ModelEnum: "MODEL_SYNTH_PRISM_HIGH",
			Label:     "Gemini 5 Prism (High)",
			BucketID:  "google-prism-wire",
			QuotaPct:  92,
			ResetTime: reset,
		}
		gotUnseen := AutoEnrollModel(unseen)
		if gotUnseen.bucketID != "google-prism-wire" {
			t.Fatalf("unseen AutoEnrollModel.bucketID = %q, want google-prism-wire", gotUnseen.bucketID)
		}
		if gotUnseen.family != "google" || gotUnseen.rank != 4 {
			t.Fatalf("unseen Prism (High) = %+v, want family=google rank=4", gotUnseen)
		}

		mapped := lsclient.ModelInfo{
			ModelEnum: "pro",
			Label:     "Gemini Pro",
			BucketID:  "wire-override-pro",
		}
		gotMapped := AutoEnrollModel(mapped)
		if gotMapped.bucketID != "wire-override-pro" {
			t.Fatalf("mapped AutoEnrollModel.bucketID = %q, want wire-override-pro", gotMapped.bucketID)
		}
		if gotMapped.rank != 3 {
			t.Fatalf("PublicDefault mapped pro rank = %d, want 3", gotMapped.rank)
		}
	})

	t.Run("four_level_ladder_preserves_high_3_xhigh_4", func(t *testing.T) {
		quartzCatalog := []lsclient.ModelInfo{
			{ModelEnum: "MODEL_SYNTH_QUARTZ_LOW", Label: "Gemini 5 Quartz (Low)", BucketID: "google-quartz"},
			{ModelEnum: "MODEL_SYNTH_QUARTZ_MED", Label: "Gemini 5 Quartz (Medium)", BucketID: "google-quartz"},
			{ModelEnum: "MODEL_SYNTH_QUARTZ_HIGH", Label: "Gemini 5 Quartz (High)", BucketID: "google-quartz"},
			{ModelEnum: "MODEL_SYNTH_QUARTZ_XHIGH", Label: "Gemini 5 Quartz (XHigh)", BucketID: "google-quartz"},
		}
		wantRanks := map[string]int{
			"MODEL_SYNTH_QUARTZ_LOW":   2,
			"MODEL_SYNTH_QUARTZ_MED":   3,
			"MODEL_SYNTH_QUARTZ_HIGH":  3,
			"MODEL_SYNTH_QUARTZ_XHIGH": 4,
		}
		for _, m := range quartzCatalog {
			got := cp.autoEnrollModelWithCatalog(m, quartzCatalog)
			if got.rank != wantRanks[m.ModelEnum] {
				t.Fatalf("4-level catalog autoEnroll(%s) rank = %d, want %d", m.ModelEnum, got.rank, wantRanks[m.ModelEnum])
			}
			if got.bucketID != "google-quartz" {
				t.Fatalf("4-level catalog autoEnroll(%s) bucketID = %q, want google-quartz", m.ModelEnum, got.bucketID)
			}
		}

		effortHigh := lsclient.ModelInfo{
			ModelEnum:                 "MODEL_SYNTH_QUARTZ_HIGH",
			Label:                     "Gemini 5 Quartz (High)",
			BucketID:                  "google-quartz",
			SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"},
		}
		if got := cp.autoEnrollModelWithCatalog(effortHigh, nil); got.rank != 3 {
			t.Fatalf("SupportedReasoningEfforts with xhigh rank = %d, want 3", got.rank)
		}

		// 4-level unseen Pro and Opus ladders also preserve high=3 and xhigh=4 uniformly.
		for _, tc := range []struct {
			name    string
			catalog []lsclient.ModelInfo
			high    string
			xhigh   string
		}{
			{
				name: "unseen_4level_pro",
				catalog: []lsclient.ModelInfo{
					{ModelEnum: "MODEL_SYNTH_PRO5_LOW", Label: "Gemini 5 Pro (Low)", BucketID: "google-pro5"},
					{ModelEnum: "MODEL_SYNTH_PRO5_MED", Label: "Gemini 5 Pro (Medium)", BucketID: "google-pro5"},
					{ModelEnum: "MODEL_SYNTH_PRO5_HIGH", Label: "Gemini 5 Pro (High)", BucketID: "google-pro5"},
					{ModelEnum: "MODEL_SYNTH_PRO5_XHIGH", Label: "Gemini 5 Pro (XHigh)", BucketID: "google-pro5"},
				},
				high:  "MODEL_SYNTH_PRO5_HIGH",
				xhigh: "MODEL_SYNTH_PRO5_XHIGH",
			},
			{
				name: "unseen_4level_opus",
				catalog: []lsclient.ModelInfo{
					{ModelEnum: "MODEL_SYNTH_OPUS5_LOW", Label: "Custom Synth Opus (Low)", BucketID: "anth-opus5"},
					{ModelEnum: "MODEL_SYNTH_OPUS5_MED", Label: "Custom Synth Opus (Medium)", BucketID: "anth-opus5"},
					{ModelEnum: "MODEL_SYNTH_OPUS5_HIGH", Label: "Custom Synth Opus (High)", BucketID: "anth-opus5"},
					{ModelEnum: "MODEL_SYNTH_OPUS5_XHIGH", Label: "Custom Synth Opus (XHigh)", BucketID: "anth-opus5"},
				},
				high:  "MODEL_SYNTH_OPUS5_HIGH",
				xhigh: "MODEL_SYNTH_OPUS5_XHIGH",
			},
		} {
			for _, m := range tc.catalog {
				got := cp.autoEnrollModelWithCatalog(m, tc.catalog)
				want := 3
				if m.ModelEnum == tc.xhigh {
					want = 4
				} else if m.ModelEnum == tc.catalog[0].ModelEnum {
					want = 2
				}
				if got.rank != want {
					t.Fatalf("%s autoEnroll(%s) rank = %d, want %d", tc.name, m.ModelEnum, got.rank, want)
				}
			}
		}

		effortProHigh := lsclient.ModelInfo{
			ModelEnum:                 "MODEL_SYNTH_PRO5_HIGH",
			Label:                     "Gemini 5 Pro (High)",
			BucketID:                  "google-pro5",
			SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"},
		}
		if got := cp.autoEnrollModelWithCatalog(effortProHigh, nil); got.rank != 3 {
			t.Fatalf("4-level Pro SupportedReasoningEfforts rank = %d, want 3", got.rank)
		}
		effortPro3Level := lsclient.ModelInfo{
			ModelEnum:                 "MODEL_SYNTH_PRO5_HIGH",
			Label:                     "Gemini 5 Pro (High)",
			BucketID:                  "google-pro5",
			SupportedReasoningEfforts: []string{"low", "medium", "high"},
		}
		if got := cp.autoEnrollModelWithCatalog(effortPro3Level, nil); got.rank != 4 {
			t.Fatalf("3-level Pro SupportedReasoningEfforts without xhigh rank = %d, want 4", got.rank)
		}
	})

	t.Run("non_lite_high_without_xhigh_and_pro_opus_high_infer_rank_4", func(t *testing.T) {
		for _, m := range []lsclient.ModelInfo{
			{ModelEnum: "MODEL_SYNTH_NOVA_HIGH", Label: "Gemini 5 Nova (High)", BucketID: "google-nova"},
			{ModelEnum: "MODEL_SYNTH_COMET_HIGH", Label: "Gemini 5 Comet (High)", BucketID: "google-comet"},
			{ModelEnum: "MODEL_SYNTH_PRISM_HIGH", Label: "Gemini 5 Prism (High)", BucketID: "google-prism"},
			{ModelEnum: "MODEL_SYNTH_CUSTOM_PRO_HIGH", Label: "Custom Synth Pro (High)", BucketID: "google-custom"},
			{ModelEnum: "MODEL_SYNTH_CUSTOM_OPUS_HIGH", Label: "Custom Synth Opus (High)", BucketID: "anth-custom"},
		} {
			if got := AutoEnrollModel(m); got.rank != 4 {
				t.Fatalf("non-lite solo high %s rank = %d, want 4", m.ModelEnum, got.rank)
			}
		}

		// 3-level ladder (low/medium/high without xhigh) gives high=4, medium=3, low=2, lite=1.
		cometCatalog := []lsclient.ModelInfo{
			{ModelEnum: "MODEL_SYNTH_COMET_LITE", Label: "Gemini 5 Comet (Flash Lite)", BucketID: "google-lite"},
			{ModelEnum: "MODEL_SYNTH_COMET_LOW", Label: "Gemini 5 Comet (Low)", BucketID: "google-comet"},
			{ModelEnum: "MODEL_SYNTH_COMET_MED", Label: "Gemini 5 Comet (Medium)", BucketID: "google-comet"},
			{ModelEnum: "MODEL_SYNTH_COMET_HIGH", Label: "Gemini 5 Comet (High)", BucketID: "google-comet"},
		}
		want := map[string]int{
			"MODEL_SYNTH_COMET_LITE": 1,
			"MODEL_SYNTH_COMET_LOW":  2,
			"MODEL_SYNTH_COMET_MED":  3,
			"MODEL_SYNTH_COMET_HIGH": 4,
		}
		for _, m := range cometCatalog {
			if got := cp.autoEnrollModelWithCatalog(m, cometCatalog); got.rank != want[m.ModelEnum] {
				t.Fatalf("3-level catalog %s rank = %d, want %d", m.ModelEnum, got.rank, want[m.ModelEnum])
			}
		}

		// Existing catalog rank semantics remain intact on PublicDefault & InferModelCostRank.
		if got := InferModelCostRank("Gemini Pro", "pro", "pro-high"); got != 3 {
			t.Fatalf("PublicDefault pro-high rank = %d, want 3", got)
		}
		if got := InferModelCostRank("Gemini Pro (Max)", "pro-max", "pro-max"); got != 4 {
			t.Fatalf("PublicDefault pro-max rank = %d, want 4", got)
		}
		if got := InferModelCostRank("Custom Pro High", "MODEL_UNMAPPED_PRO_HIGH", ""); got != 4 {
			t.Fatalf("unmapped Custom Pro High rank = %d, want 4", got)
		}
		if got := InferModelCostRank("Custom Opus High", "MODEL_UNMAPPED_OPUS_HIGH", ""); got != 4 {
			t.Fatalf("unmapped Custom Opus High rank = %d, want 4", got)
		}
		if got := InferModelCostRank("Unseen Synth Model", "MODEL_UNKNOWN", ""); got != 3 {
			t.Fatalf("unknown default InferModelCostRank = %d, want 3", got)
		}
	})

	t.Run("overlay_profile_pro_high_and_known_opus_high_semantics", func(t *testing.T) {
		restoreSynth := modelprofile.SetActiveForTest(syntheticMultiBucketProfile())
		defer restoreSynth()

		synthCP := currentCompiledProfile()
		if got := InferModelCostRank("Gemini Pro (High)", "MODEL_GEMINI_PRO_HIGH", ""); got != 3 {
			t.Fatalf("overlay Gemini Pro (High) rank = %d, want 3", got)
		}
		if got := InferModelCostRank("", "MODEL_GEMINI_PRO_HIGH", ""); got != 3 {
			t.Fatalf("overlay MODEL_GEMINI_PRO_HIGH rank = %d, want 3", got)
		}
		if got := InferModelCostRank("", "", "pro-high"); got != 3 {
			t.Fatalf("overlay pro-high rank = %d, want 3", got)
		}
		if got := InferModelCostRank("Custom Pro High", "MODEL_UNMAPPED_PRO_HIGH", ""); got != 4 {
			t.Fatalf("overlay unmapped Custom Pro High rank = %d, want 4", got)
		}
		if got := InferModelCostRank("Custom Opus High", "MODEL_UNMAPPED_OPUS_HIGH", ""); got != 4 {
			t.Fatalf("overlay unmapped Custom Opus High rank = %d, want 4", got)
		}

		// Known opus-high rank 4 from profile stays rank 4 even when opus-max is in catalog.
		opusCatalog := []lsclient.ModelInfo{
			{ModelEnum: synthCodeOpusHigh, Label: "Claude Opus (High)", BucketID: synthBucket3P},
			{ModelEnum: synthCodeOpusMax, Label: "Claude Opus (Max)", BucketID: synthBucket3P},
		}
		if got := synthCP.autoEnrollModelWithCatalog(opusCatalog[0], opusCatalog); got.rank != 4 {
			t.Fatalf("known profile opus-high rank = %d, want 4", got.rank)
		}
	})
}

func TestInferCheckpointWiredIntoTaperAndGuideMatch(t *testing.T) {
	if baseGuide, err := modelguide.BuiltinCatalog(); err == nil {
		prevGuide := modelguide.Active()
		modelguide.SetActive(baseGuide)
		t.Cleanup(func() { modelguide.SetActive(prevGuide) })
	}
	if baseTaper, err := modeltaper.BuiltinCatalog(); err == nil {
		prevTaper := modeltaper.Active()
		modeltaper.SetActive(baseTaper)
		t.Cleanup(func() { modeltaper.SetActive(prevTaper) })
	}

	prof := modelprofile.PublicDefault()
	prof.Models = append(prof.Models, modelprofile.ModelSpec{
		Code:       "MODEL_SYNTH_NOVA_PRO",
		Alias:      "nova-pro",
		Label:      "Gemini 5 Nova (Pro)",
		Family:     "google",
		Checkpoint: "pro-max",
		Rank:       4,
		BucketID:   "google-pro",
	})
	restore := modelprofile.SetActiveForTest(prof)
	t.Cleanup(restore)

	if got := modeltaper.Match("MODEL_SYNTH_NOVA_PRO", "Gemini 5 Nova (Pro)"); got != "pro-max" {
		t.Fatalf("modeltaper.Match(nova-pro) = %q, want pro-max via inferCheckpoint", got)
	}
	if got := modelguide.Match("MODEL_SYNTH_NOVA_PRO", "Gemini 5 Nova (Pro)"); got != "pro-max" {
		t.Fatalf("modelguide.Match(nova-pro) = %q, want pro-max via inferCheckpoint", got)
	}
	if got := modeltaper.Match("MODEL_SYNTH_PRISM_PRO", "Gemini 5 Prism Pro High"); got != "pro" {
		t.Fatalf("modeltaper.Match(prism pro high) = %q, want pro via inferCheckpoint", got)
	}
	if got := modelguide.Match("MODEL_SYNTH_PRISM_PRO", "Gemini 5 Prism Pro High"); got != "pro" {
		t.Fatalf("modelguide.Match(prism pro high) = %q, want pro via inferCheckpoint", got)
	}
	if got := modeltaper.Match("MODEL_COMPLETELY_UNRECOGNIZED", "Unrecognized Custom"); got != "default" {
		t.Fatalf("modeltaper.Match(unknown) = %q, want default", got)
	}
	if got := modelguide.Match("MODEL_COMPLETELY_UNRECOGNIZED", "Unrecognized Custom"); got != "default" {
		t.Fatalf("modelguide.Match(unknown) = %q, want default", got)
	}
}
