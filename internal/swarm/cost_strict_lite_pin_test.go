package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestResolveModelWithCascade_StrictLitePin(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	zeroLite := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      0,
		synthBucketFlashNext: 80,
	})
	for _, alias := range []string{"flash-lite", "lite", "flash-lite-high", "flash-lite-highest"} {
		decStrict, err := ResolveModelWithCascadeFromModels(zeroLite, CascadeRequest{
			Requested: alias,
			Role:      RoleWorker,
			StrictPin: true,
			Now:       now,
		})
		noErr(t, err, "strict "+alias)
		if decStrict.Resolved.Enum != synthCodeLite || decStrict.Alias != "flash-lite" || decStrict.Operator != "pinned" || decStrict.Cascaded {
			t.Fatalf("strict %q at 0%% lite quota = %+v, want pinned %s", alias, decStrict, synthCodeLite)
		}

		for _, allowSpill := range []bool{false, true} {
			decDefault, err := ResolveModelWithCascadeFromModels(zeroLite, CascadeRequest{
				Requested:      alias,
				Role:           RoleWorker,
				AllowSpillover: allowSpill,
				Now:            now,
			})
			noErr(t, err, "default "+alias)
			if decDefault.Resolved.Enum != synthCodeFlashNext || !decDefault.Cascaded || decDefault.Operator != "op_a" {
				t.Fatalf("non-strict %q (allowSpill=%v) at 0%% lite quota = %+v, want op_a cascade to %s", alias, allowSpill, decDefault, synthCodeFlashNext)
			}
		}

		decConflict, err := ResolveModelWithCascadeFromModels(zeroLite, CascadeRequest{
			Requested:      alias,
			Role:           RoleWorker,
			StrictPin:      true,
			AllowSpillover: true,
			Now:            now,
		})
		noErr(t, err, "strict+spill "+alias)
		if decConflict.Resolved.Enum != synthCodeFlashNext || !decConflict.Cascaded {
			t.Fatalf("strict+allowSpill %q = %+v, want cascade to %s", alias, decConflict, synthCodeFlashNext)
		}
	}

	disabledLite := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      50,
		synthBucketFlashNext: 80,
	}, synthCodeLite)
	decDisStrict, err := ResolveModelWithCascadeFromModels(disabledLite, CascadeRequest{
		Requested: "flash-lite",
		Role:      RoleWorker,
		StrictPin: true,
		Now:       now,
	})
	noErr(t, err, "strict disabled flash-lite")
	if decDisStrict.Resolved.Enum != synthCodeLite || decDisStrict.Operator != "pinned" || decDisStrict.Cascaded {
		t.Fatalf("strict disabled flash-lite = %+v, want pinned %s", decDisStrict, synthCodeLite)
	}
	decDisDefault, err := ResolveModelWithCascadeFromModels(disabledLite, CascadeRequest{
		Requested: "flash-lite",
		Role:      RoleWorker,
		Now:       now,
	})
	noErr(t, err, "default disabled flash-lite")
	if decDisDefault.Resolved.Enum != synthCodeFlashNext || !decDisDefault.Cascaded {
		t.Fatalf("default disabled flash-lite = %+v, want cascade to %s", decDisDefault, synthCodeFlashNext)
	}

	noLite := []lsclient.ModelInfo{mkInfo("Gemini Flash Next", synthCodeFlashNext, 80)}
	decAbsentStrict, err := ResolveModelWithCascadeFromModels(noLite, CascadeRequest{
		Requested: "flash-lite",
		Role:      RoleWorker,
		StrictPin: true,
		Now:       now,
	})
	noErr(t, err, "strict absent flash-lite")
	if decAbsentStrict.Resolved.Enum != synthCodeLite || decAbsentStrict.Operator != "pinned" || decAbsentStrict.Cascaded {
		t.Fatalf("strict absent flash-lite = %+v, want profile-pinned %s", decAbsentStrict, synthCodeLite)
	}

	for _, autoReq := range []CascadeRequest{
		{Requested: "auto", CostTier: CostTierTrivial, Role: RoleWorker, StrictPin: true, Now: now},
		{Requested: "auto:trivial", Role: RoleWorker, StrictPin: true, Now: now},
		{Requested: "flash-lite", IsAuto: true, Role: RoleWorker, StrictPin: true, Now: now},
	} {
		decAuto, err := ResolveModelWithCascadeFromModels(zeroLite, autoReq)
		noErr(t, err, "auto with StrictPin")
		if decAuto.Operator == "pinned" || decAuto.Resolved.Enum != synthCodeFlashNext {
			t.Fatalf("auto req %+v = %+v, want cascade to %s", autoReq, decAuto, synthCodeFlashNext)
		}
	}

	// Default StrictPin=false preserves existing non-lite concrete pin semantics.
	decConcretePin, err := ResolveModelWithCascadeFromModels(zeroLite, CascadeRequest{
		Requested: "gemini-3.5-flash-lite",
		Role:      RoleWorker,
		Now:       now,
	})
	noErr(t, err, "concrete pin")
	if decConcretePin.Resolved.Enum != synthCodeLite || decConcretePin.Operator != "pinned" {
		t.Fatalf("concrete pin = %+v, want pinned %s", decConcretePin, synthCodeLite)
	}
	decConcreteSpill, err := ResolveModelWithCascadeFromModels(zeroLite, CascadeRequest{
		Requested:      "gemini-3.5-flash-lite",
		Role:           RoleWorker,
		AllowSpillover: true,
		Now:            now,
	})
	noErr(t, err, "concrete spill")
	if decConcreteSpill.Resolved.Enum == synthCodeLite || !decConcreteSpill.Cascaded || decConcreteSpill.Operator != "op_a" {
		t.Fatalf("concrete spill = %+v, want op_a cascade off %s", decConcreteSpill, synthCodeLite)
	}
}

func TestHostCascadeResolvers_StrictLitePin(t *testing.T) {
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	reset := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)

	cases := []struct {
		name           string
		profile        string
		resolve        func([]lsclient.ModelInfo, CascadeRequest) (CascadeDecision, error)
		matchedCatalog []lsclient.ModelInfo
		stdCatalog     func() []lsclient.ModelInfo
		disableRank1   []string
		wantLiteEnum   string
		wantSpillEnum  string
		wantErrSub     string
	}{
		{
			name:    "codex",
			resolve: resolveCodexCascade,
			matchedCatalog: []lsclient.ModelInfo{
				{ModelEnum: "gpt-5.1-codex-mini", Label: "GPT-5.1 Codex Mini", BucketID: "codex-lite", QuotaKnown: true, QuotaPct: 0, ResetTime: reset, AliasHints: []string{"flash-lite", "lite"}},
				{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", BucketID: "codex-std", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
			},
			stdCatalog:    func() []lsclient.ModelInfo { return makeCodexTestCatalog(now) },
			disableRank1:  []string{"gpt-5.1-codex-mini", "o4-mini"},
			wantLiteEnum:  "gpt-5.1-codex-mini",
			wantSpillEnum: "gpt-5.2-codex",
			wantErrSub:    "not found in live Codex catalog",
		},
		{
			name:    "claude",
			profile: "claude",
			resolve: resolveClaudeCascade,
			matchedCatalog: []lsclient.ModelInfo{
				{ModelEnum: "haiku", Label: "Claude Haiku 4.5", BucketID: "claude-lite", QuotaKnown: true, QuotaPct: 0, ResetTime: reset, AliasHints: []string{"flash-lite", "lite"}},
				{ModelEnum: "sonnet", Label: "Claude Sonnet 4.6", BucketID: "claude-std", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
			},
			stdCatalog:    func() []lsclient.ModelInfo { return makeClaudeTestCatalog(now) },
			disableRank1:  []string{"haiku"},
			wantLiteEnum:  "haiku",
			wantSpillEnum: "sonnet",
			wantErrSub:    "not found in live Claude catalog",
		},
		{
			name:    "opencode",
			profile: "opencode",
			resolve: resolveOpenCodeCascade,
			matchedCatalog: []lsclient.ModelInfo{
				{ModelEnum: "anthropic/claude-haiku-5-5", Label: "Claude Haiku 5.5", BucketID: "oc-lite", QuotaKnown: true, QuotaPct: 0, ResetTime: reset, AliasHints: []string{"flash-lite", "lite"}},
				{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "oc-std", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
			},
			stdCatalog:    func() []lsclient.ModelInfo { return makeOpenCodeTestCatalog(now) },
			disableRank1:  []string{"anthropic/claude-haiku-5-5"},
			wantLiteEnum:  "anthropic/claude-haiku-5-5",
			wantSpillEnum: "google/gemini-3-flash",
			wantErrSub:    "not found in live OpenCode catalog",
		},
		{
			name:    "cursor",
			profile: "cursor",
			resolve: resolveCursorCascade,
			matchedCatalog: []lsclient.ModelInfo{
				{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", BucketID: "cursor-lite", QuotaKnown: true, QuotaPct: 0, ResetTime: reset, AliasHints: []string{"flash-lite", "lite"}},
				{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "cursor-std", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
			},
			stdCatalog:    func() []lsclient.ModelInfo { return makeCursorTestCatalog(now) },
			disableRank1:  []string{"composer-2-fast"},
			wantLiteEnum:  "composer-2-fast",
			wantSpillEnum: "gemini-3-flash",
			wantErrSub:    "not found in live Cursor catalog",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, alias := range []string{"flash-lite", "lite"} {
				decStrict, err := tc.resolve(tc.matchedCatalog, CascadeRequest{
					Requested:    alias,
					Role:         RoleWorker,
					ModelProfile: tc.profile,
					StrictPin:    true,
					Now:          now,
				})
				noErr(t, err, tc.name+" strict "+alias)
				if decStrict.Resolved.Enum != tc.wantLiteEnum || decStrict.Operator != "pinned" || decStrict.Cascaded {
					t.Fatalf("%s strict %q at 0%% = %+v, want pinned %s", tc.name, alias, decStrict, tc.wantLiteEnum)
				}

				decDefault, err := tc.resolve(tc.matchedCatalog, CascadeRequest{
					Requested:    alias,
					Role:         RoleWorker,
					ModelProfile: tc.profile,
					Now:          now,
				})
				noErr(t, err, tc.name+" default "+alias)
				gotBase := stripCodexEffortSuffix(decDefault.Resolved.Enum)
				if gotBase != tc.wantSpillEnum || decDefault.Operator == "pinned" {
					t.Fatalf("%s default %q at 0%% = %+v, want cascade to %s", tc.name, alias, decDefault, tc.wantSpillEnum)
				}
			}

			// Standard host catalog via top-level ResolveModelWithCascadeFromModels:
			// StrictPin propagates and fails closed instead of cascading; default still cascades.
			std := slices.Clone(tc.stdCatalog())
			disableEnums(std, tc.disableRank1...)
			if dec, err := ResolveModelWithCascadeFromModels(std, CascadeRequest{
				Requested:    "flash-lite",
				Role:         RoleWorker,
				ModelProfile: tc.profile,
				StrictPin:    true,
				Now:          now,
			}); err == nil || !strings.Contains(err.Error(), tc.wantErrSub) {
				t.Fatalf("%s strict unmatched = (%+v, %v), want error containing %q", tc.name, dec, err, tc.wantErrSub)
			}
			decStdDefault, err := ResolveModelWithCascadeFromModels(std, CascadeRequest{
				Requested:    "flash-lite",
				Role:         RoleWorker,
				ModelProfile: tc.profile,
				Now:          now,
			})
			noErr(t, err, tc.name+" default unmatched")
			if gotBase := stripCodexEffortSuffix(decStdDefault.Resolved.Enum); gotBase != tc.wantSpillEnum {
				t.Fatalf("%s default unmatched = %+v, want cascade to %s", tc.name, decStdDefault, tc.wantSpillEnum)
			}
		})
	}
}

func TestResolveModelWithCascade_ConcreteLiteSoftHintStaysOnHealthyLite(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	models := []lsclient.ModelInfo{
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
		{Label: "Gemini Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaKnown: true, QuotaPct: 95},
	}
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:      "MODEL_GEMINI_FLASH_LITE",
		Role:           RoleWorker,
		AllowSpillover: true,
		Now:            now,
	})
	noErr(t, err, "concrete healthy lite with AllowSpillover")
	if dec.Resolved.Enum != "MODEL_GEMINI_FLASH_LITE" || dec.Cascaded {
		t.Fatalf("healthy concrete lite unexpectedly cascaded/upgraded: %+v", dec)
	}
}
