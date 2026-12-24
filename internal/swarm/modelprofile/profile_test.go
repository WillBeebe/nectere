package modelprofile

import (
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestPublicDefaultProfile(t *testing.T) {
	p := PublicDefault()
	if p.Name != "public-default" {
		t.Fatalf("Name = %q, want public-default", p.Name)
	}
	if p.CongestionROPath != "" || p.CongestionRWPath != "" || p.CongestionAsyncSWR {
		t.Fatalf("public default congestion must be disabled by default: ro=%q rw=%q swr=%v", p.CongestionROPath, p.CongestionRWPath, p.CongestionAsyncSWR)
	}
	wantLadder := []string{"flash-lite", "flash", "pro", "pro-max"}
	if !slices.Equal(p.DefaultEscalationLadder, wantLadder) {
		t.Fatalf("DefaultEscalationLadder = %v, want %v", p.DefaultEscalationLadder, wantLadder)
	}
	for tier, want := range map[string]string{
		"trivial":  "flash-lite",
		"standard": "flash",
		"complex":  "pro",
		"critical": "pro-max",
	} {
		if got := p.ModelForTier(tier); got != want {
			t.Fatalf("ModelForTier(%q) = %q, want %q", tier, got, want)
		}
	}
	if canon, ok := p.ResolveHostAlias("agy"); !ok || canon != "antigravity" {
		t.Fatalf("ResolveHostAlias(agy) = %q, %v; want antigravity, true", canon, ok)
	}
	if p.MCPServerName != "nectere_nectere" {
		t.Fatalf("MCPServerName = %q, want nectere_nectere", p.MCPServerName)
	}

	requiredQueries := []struct {
		query  string
		alias  string
		family string
		rank   int
		bucket string
	}{
		{"flash-lite", "flash-lite", "google", 1, "google-flash-lite"},
		{"flash", "flash", "google", 2, "google-flash"},
		{"flash-next", "flash", "google", 2, "google-flash"},
		{"pro", "pro", "google", 3, "google-pro"},
		{"pro-high", "pro", "google", 3, "google-pro"},
		{"pro-max", "pro-max", "google", 4, "google-pro"},
		{"pro-next", "pro-max", "google", 4, "google-pro"},
		{"opus-low", "opus-low", "anthropic", 2, "anthropic-3p"},
		{"opus-medium", "opus-medium", "anthropic", 3, "anthropic-3p"},
		{"opus-high", "opus-high", "anthropic", 4, "anthropic-3p"},
		{"opus-max", "opus-max", "anthropic", 4, "anthropic-3p"},
		{"sonnet", "sonnet", "anthropic", 3, "anthropic-3p"},
		{"codex", "codex", "openai", 3, "openai-codex"},
	}
	for _, tc := range requiredQueries {
		m, ok := p.FindModel(tc.query)
		if !ok {
			t.Fatalf("FindModel(%q) not found", tc.query)
		}
		if m.Alias != tc.alias || m.Family != tc.family || m.Rank != tc.rank || m.BucketID != tc.bucket {
			t.Fatalf("FindModel(%q) = %+v, want alias=%q family=%q rank=%d bucket=%q", tc.query, m, tc.alias, tc.family, tc.rank, tc.bucket)
		}
		if _, ok := p.BucketForID(tc.bucket); !ok {
			t.Fatalf("BucketForID(%q) not found in public default", tc.bucket)
		}
	}

	if b, ok := p.BucketForID("google-flash"); !ok || !b.HasRole("flash_trust") || !b.HasRole("next") || b.HasRole("lite") {
		t.Fatalf("BucketForID(google-flash) roles unexpected: %+v, %v", b, ok)
	}
	if spec, overflow, ok := p.ResolveModelRef("!opus-high"); !ok || !overflow || spec.Alias != "opus-high" {
		t.Fatalf("ResolveModelRef(!opus-high) = (%+v, %v, %v)", spec, overflow, ok)
	}
	if spec, overflow, ok := p.ResolveModelRef("flash-next"); !ok || overflow || spec.Alias != "flash" {
		t.Fatalf("ResolveModelRef(flash-next) = (%+v, %v, %v)", spec, overflow, ok)
	}

	rawLower := strings.ToLower(string(publicDefaultJSON))
	for _, bad := range []string{"model_placeholder_", "/google/"} {
		if strings.Contains(rawLower, bad) {
			t.Fatalf("embedded public_default.json must not contain %q", bad)
		}
	}
}

func TestPublicDefaultCloneIsolation(t *testing.T) {
	p1 := PublicDefault()
	p1.DefaultEscalationLadder[0] = "mutated"
	p1.TierDefaults["trivial"] = "mutated"
	p1.HostAliases["agy"] = "mutated"
	p1.Models[0].Alias = "mutated"
	p1.Models[0].Aliases[0] = "mutated"
	p1.Models[0].OpA[0] = "mutated"
	p1.LiteMatchers[0] = "mutated"

	p2 := PublicDefault()
	if p2.DefaultEscalationLadder[0] != "flash-lite" {
		t.Fatalf("DefaultEscalationLadder mutated: %v", p2.DefaultEscalationLadder)
	}
	if p2.TierDefaults["trivial"] != "flash-lite" {
		t.Fatalf("TierDefaults mutated: %v", p2.TierDefaults)
	}
	if p2.HostAliases["agy"] != "antigravity" {
		t.Fatalf("HostAliases mutated: %v", p2.HostAliases)
	}
	if p2.Models[0].Alias != "flash-lite" || p2.Models[0].Aliases[0] != "lite" || p2.Models[0].OpA[0] != "flash-lite" {
		t.Fatalf("Models[0] mutated: %+v", p2.Models[0])
	}
	if p2.LiteMatchers[0] != "flash-lite" {
		t.Fatalf("LiteMatchers mutated: %v", p2.LiteMatchers)
	}
}

func TestLoadFileAndRoundTripAllFields(t *testing.T) {
	want := Profile{
		Name:               "custom-overlay",
		HostBrand:          "custom-host",
		HostAliases:        map[string]string{"ch": "custom-host"},
		HostDataDirs:       map[string]string{"ch": ".custom-host"},
		CongestionROPath:   "/var/cache/picker/ro.json",
		CongestionRWPath:   "/var/cache/picker/rw.json",
		CongestionAsyncSWR: true,
		DefaultEscalationLadder: []string{
			"tier1-lite", "tier2-std", "tier3-pro", "tier4-max",
		},
		TierDefaults: map[string]string{
			"trivial":  "tier1-lite",
			"standard": "tier2-std",
			"complex":  "tier3-pro",
			"critical": "tier4-max",
		},
		Models: []ModelSpec{
			{
				Code:            "T1",
				Alias:           "tier1-lite",
				Aliases:         []string{"fast-lite"},
				Label:           "Tier 1 Lite",
				Family:          "google",
				Checkpoint:      "lite-v1",
				Icon:            "  Lancet ",
				Rank:            1,
				BucketID:        "bucket-lite",
				OpA:             []string{"T1", "T2"},
				OpB:             []string{"T1"},
				OpC:             []string{"T2"},
				OpD:             []string{"T2"},
				OutageFallbacks: []string{"T2"},
				WTUWeight:       1.5,
			},
		},
		Buckets: []BucketSpec{
			{BucketID: "bucket-lite", Family: "google", Unit: "calls", Window: "20h", Capacity: 50000, Role: "flash_trust"},
		},
		CascadeProfiles: map[string]CascadeProfileSpec{
			"standard": {DefaultPrimary: "T2", OpA: []string{"T2", "T3"}, OpC: []string{"T3", "!T4"}, ScoreEligible: true},
		},
		LiteMatchers:        []string{"tier1-lite", "fast-lite"},
		NextGenLiteMatchers: []string{"next-lite"},
		PromptMixins:        []string{"identity_mixin", "infra_mixin"},
		ExtraBuiltinTools:   []string{"custom_search", "custom_docs"},
		MCPServerName:       "custom_nectere",
		MCPSchemaDir:        "~/.custom/mcp/custom_nectere",
		AgentModelOverrides: map[string]string{"nexum-worker": "tier3-pro", "nexum-verifier": "tier2-std"},
		IconAliases:         map[string]string{" SynthAlpha ": " Lancet ", "synthomega": "OCTAGRAM", " ": "opus", "empty": "  "},
	}

	raw, err := json.MarshalIndent(want, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	path := filepath.Join(t.TempDir(), "profile.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := LoadFile(path)
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if got.Name != want.Name || got.HostBrand != want.HostBrand || got.MCPServerName != want.MCPServerName || got.MCPSchemaDir != want.MCPSchemaDir {
		t.Fatalf("top-level mismatch: got %+v", got)
	}
	ro, rw, swr := got.CongestionPaths()
	if ro != want.CongestionROPath || rw != want.CongestionRWPath || !swr {
		t.Fatalf("CongestionPaths = (%q, %q, %v)", ro, rw, swr)
	}
	if !slices.Equal(got.PromptMixins, want.PromptMixins) || !slices.Equal(got.ExtraBuiltinTools, want.ExtraBuiltinTools) {
		t.Fatalf("overlay mixins/tools mismatch: %+v", got)
	}
	if got.AgentModelOverrides["nexum-worker"] != "tier3-pro" {
		t.Fatalf("AgentModelOverrides = %v", got.AgentModelOverrides)
	}
	if len(got.IconAliases) != 2 || got.IconAliases["synthalpha"] != "lancet" || got.IconAliases["synthomega"] != "octagram" {
		t.Fatalf("IconAliases = %v, want normalized 2 entries", got.IconAliases)
	}
	cloned := got.Clone()
	cloned.IconAliases["synthalpha"] = "mutated"
	if got.IconAliases["synthalpha"] != "lancet" {
		t.Fatalf("Clone did not isolate IconAliases: %v", got.IconAliases)
	}
	if m, ok := got.FindModel("fast-lite"); !ok || m.Code != "T1" || m.Icon != "lancet" || m.WTUWeight != 1.5 || !slices.Equal(m.OpA, want.Models[0].OpA) || !slices.Equal(m.OpD, want.Models[0].OpD) {
		t.Fatalf("FindModel(fast-lite) = %+v, %v", m, ok)
	}
	if cp, ok := got.CascadeProfiles["standard"]; !ok || !cp.ScoreEligible || cp.DefaultPrimary != "T2" {
		t.Fatalf("CascadeProfiles[standard] = %+v, %v", cp, ok)
	}
}

func TestParseAndLoadFileErrors(t *testing.T) {
	if _, err := LoadFile(""); err == nil {
		t.Fatal("expected error for empty path")
	}
	if _, err := LoadFile(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("expected error for missing file")
	}
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"empty", "   "},
		{"null", "null"},
		{"array", "[]"},
		{"bad_json", "{bad"},
		{"missing_name", `{}`},
		{"model_missing_id", `{"name":"x","models":[{"label":"No ID","rank":1}]}`},
		{"model_rank_high", `{"name":"x","models":[{"alias":"a","rank":5}]}`},
		{"model_rank_neg", `{"name":"x","models":[{"alias":"a","rank":-1}]}`},
		{"model_neg_wtu", `{"name":"x","models":[{"alias":"a","rank":1,"wtu_weight":-0.5}]}`},
		{"bucket_missing_id", `{"name":"x","buckets":[{"family":"google"}]}`},
		{"bucket_neg_cap", `{"name":"x","buckets":[{"bucket_id":"b","capacity":-1}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.raw)); err == nil {
				t.Fatalf("expected Parse error for %s (%s)", tc.name, tc.raw)
			}
		})
	}
}

func TestActivePrecedenceAndRegisterDefault(t *testing.T) {
	t.Cleanup(resetStateForTest)

	// 1. No env, no RegisterDefault -> public default.
	resetStateForTest()
	t.Setenv(EnvModelProfileFile, "")
	if got := Active(); got.Name != "public-default" {
		t.Fatalf("default Active() = %q, want public-default", got.Name)
	}

	// 2. RegisterDefault after Active() upgrades public default when no env file is active.
	regJSON := []byte(`{"name":"registered-overlay","congestion_ro_path":"/tmp/reg-ro.json","congestion_async_swr":true}`)
	if err := RegisterDefault(regJSON); err != nil {
		t.Fatalf("RegisterDefault: %v", err)
	}
	if got := Active(); got.Name != "registered-overlay" || got.CongestionROPath != "/tmp/reg-ro.json" || !got.CongestionAsyncSWR {
		t.Fatalf("Active after RegisterDefault = %+v", got)
	}

	// 3. RegisterDefault before first Active() takes effect on first Active().
	resetStateForTest()
	t.Setenv(EnvModelProfileFile, "")
	if err := RegisterDefault(regJSON); err != nil {
		t.Fatalf("RegisterDefault before Active: %v", err)
	}
	if got := Active(); got.Name != "registered-overlay" {
		t.Fatalf("Active = %q, want registered-overlay", got.Name)
	}

	// 4. NECTERE_MODEL_PROFILE_FILE overrides RegisterDefault and resists later RegisterDefault.
	resetStateForTest()
	envPath := filepath.Join(t.TempDir(), "env-profile.json")
	if err := os.WriteFile(envPath, []byte(`{"name":"env-profile","congestion_ro_path":"/tmp/env-ro.json"}`), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Setenv(EnvModelProfileFile, envPath)
	if err := RegisterDefault(regJSON); err != nil {
		t.Fatalf("RegisterDefault: %v", err)
	}
	if got := Active(); got.Name != "env-profile" || got.CongestionROPath != "/tmp/env-ro.json" {
		t.Fatalf("Active with env file = %+v", got)
	}
	if err := ActiveLoadError(); err != nil {
		t.Fatalf("unexpected ActiveLoadError: %v", err)
	}
	if err := RegisterDefault([]byte(`{"name":"late-registered"}`)); err != nil {
		t.Fatalf("late RegisterDefault: %v", err)
	}
	if got := Active(); got.Name != "env-profile" {
		t.Fatalf("late RegisterDefault must not override env file, got %q", got.Name)
	}

	// 5. Invalid NECTERE_MODEL_PROFILE_FILE fails open to RegisterDefault and records ActiveLoadError.
	resetStateForTest()
	t.Setenv(EnvModelProfileFile, filepath.Join(t.TempDir(), "nonexistent.json"))
	if err := RegisterDefault(regJSON); err != nil {
		t.Fatalf("RegisterDefault: %v", err)
	}
	if got := Active(); got.Name != "registered-overlay" {
		t.Fatalf("expected fail-open to registered-overlay, got %q", got.Name)
	}
	if err := ActiveLoadError(); err == nil {
		t.Fatal("expected non-nil ActiveLoadError for missing env profile")
	}

	// 6. SetActiveForTest overrides everything and supports nested idempotent restores.
	restoreOuter := SetActiveForTest(Profile{Name: "outer-test", CongestionROPath: "/tmp/outer.json"})
	if got := Active(); got.Name != "outer-test" {
		t.Fatalf("outer SetActiveForTest = %q", got.Name)
	}
	restoreInner := SetActiveForTest(Profile{Name: "inner-test"})
	if got := Active(); got.Name != "inner-test" {
		t.Fatalf("inner SetActiveForTest = %q", got.Name)
	}
	restoreInner()
	restoreInner() // idempotent
	if got := Active(); got.Name != "outer-test" {
		t.Fatalf("after inner restore = %q, want outer-test", got.Name)
	}
	restoreOuter()
	restoreOuter() // idempotent
	if got := Active(); got.Name != "registered-overlay" {
		t.Fatalf("after outer restore = %q, want registered-overlay", got.Name)
	}
}

func TestActiveConcurrency(t *testing.T) {
	t.Cleanup(resetStateForTest)
	resetStateForTest()
	t.Setenv(EnvModelProfileFile, "")

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 25 {
				_ = PublicDefault()
				p := Active()
				if p.Name == "" {
					t.Errorf("goroutine %d got empty profile name", id)
				}
				if id%2 == 0 {
					restore := SetActiveForTest(Profile{Name: "race-override"})
					_ = Active()
					restore()
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestModelProfileHasZeroInternalSwarmDependency(t *testing.T) {
	const allowedProfW5 = "github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile/internal/profw5"
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, entry.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", entry.Name(), err)
		}
		for _, spec := range file.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("Unquote(%s): %v", spec.Path.Value, err)
			}
			if imp == allowedProfW5 {
				continue
			}
			if strings.Contains(imp, "internal/swarm") || strings.Contains(imp, "github.com/WillBeebe/nectere/v2") {
				t.Fatalf("%s imports %q; modelprofile must remain a pure zero-internal-dependency value/loader package", entry.Name(), imp)
			}
		}
	}
	subEntries, err := os.ReadDir(filepath.Join("internal", "profw5"))
	if err != nil {
		t.Fatalf("ReadDir(internal/profw5): %v", err)
	}
	for _, entry := range subEntries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join("internal", "profw5", entry.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(internal/profw5/%s): %v", entry.Name(), err)
		}
		for _, spec := range file.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("Unquote(internal/profw5/%s): %v", entry.Name(), err)
			}
			if strings.Contains(imp, ".") || imp == "unsafe" || imp == "C" {
				t.Fatalf("internal/profw5/%s imports non-stdlib package %q", entry.Name(), imp)
			}
		}
	}
}
