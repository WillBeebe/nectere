package codexmodel

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestSplitEffort(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantModel  string
		wantEffort string
	}{
		{name: "empty", query: "", wantModel: "", wantEffort: ""},
		{name: "plain model", query: "  gpt-5.4  ", wantModel: "gpt-5.4", wantEffort: ""},
		{name: "auto prefix lowercase", query: "auto:high", wantModel: "auto:high", wantEffort: ""},
		{name: "auto prefix uppercase", query: "  AUTO:low ", wantModel: "AUTO:low", wantEffort: ""},
		{name: "colon effort", query: "gpt-5.4:HIGH", wantModel: "gpt-5.4", wantEffort: "high"},
		{name: "at effort", query: "gpt-5.4@xhigh", wantModel: "gpt-5.4", wantEffort: "xhigh"},
		{name: "paren effort", query: "gpt-5.4 (low)", wantModel: "gpt-5.4", wantEffort: "low"},
		{name: "med alias", query: "gpt-5.4:med", wantModel: "gpt-5.4", wantEffort: "medium"},
		{name: "leading delimiter", query: ":high", wantModel: ":high", wantEffort: ""},
		{name: "empty effort", query: "gpt-5.4:", wantModel: "gpt-5.4:", wantEffort: ""},
		{name: "empty paren effort", query: "gpt-5.4 ()", wantModel: "gpt-5.4 ()", wantEffort: ""},
		{name: "effort with space", query: "gpt-5.4 (very high)", wantModel: "gpt-5.4 (very high)", wantEffort: ""},
		{name: "effort with colon", query: "gpt-5.4 (a:b)", wantModel: "gpt-5.4 (a:b)", wantEffort: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotModel, gotEffort := SplitEffort(tc.query)
			if gotModel != tc.wantModel || gotEffort != tc.wantEffort {
				t.Fatalf("SplitEffort(%q) = (%q, %q), want (%q, %q)", tc.query, gotModel, gotEffort, tc.wantModel, tc.wantEffort)
			}
		})
	}
}

func TestSupportsEffort(t *testing.T) {
	model := lsclient.ModelInfo{
		DefaultReasoningEffort:    "medium",
		SupportedReasoningEfforts: []string{"low", "high"},
	}
	if !SupportsEffort(model, "") {
		t.Fatal("expected empty effort to be supported")
	}
	if !SupportsEffort(model, "medium") {
		t.Fatal("expected default effort to be supported")
	}
	if !SupportsEffort(model, "high") {
		t.Fatal("expected listed effort to be supported")
	}
	if SupportsEffort(model, "xhigh") {
		t.Fatal("expected unlisted effort not to be supported")
	}
}

func TestTierEffort(t *testing.T) {
	tests := []struct {
		name  string
		tier  string
		model lsclient.ModelInfo
		want  string
	}{
		{
			name:  "trivial exact",
			tier:  "trivial",
			model: lsclient.ModelInfo{SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"}},
			want:  "low",
		},
		{
			name:  "standard exact",
			tier:  "standard",
			model: lsclient.ModelInfo{SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"}},
			want:  "medium",
		},
		{
			name:  "complex exact",
			tier:  "complex",
			model: lsclient.ModelInfo{SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"}},
			want:  "high",
		},
		{
			name:  "critical exact",
			tier:  "critical",
			model: lsclient.ModelInfo{SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"}},
			want:  "xhigh",
		},
		{
			name:  "tie prefers lower level",
			tier:  "standard",
			model: lsclient.ModelInfo{SupportedReasoningEfforts: []string{"low", "high"}},
			want:  "low",
		},
		{
			name:  "fallback to default when no known levels match",
			tier:  "complex",
			model: lsclient.ModelInfo{DefaultReasoningEffort: "custom", SupportedReasoningEfforts: []string{"other"}},
			want:  "custom",
		},
		{
			name:  "fallback to first supported when default empty",
			tier:  "complex",
			model: lsclient.ModelInfo{SupportedReasoningEfforts: []string{"custom1", "custom2"}},
			want:  "custom1",
		},
		{
			name:  "fallback when supported empty",
			tier:  "complex",
			model: lsclient.ModelInfo{DefaultReasoningEffort: ""},
			want:  "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := TierEffort(tc.tier, tc.model); got != tc.want {
				t.Fatalf("TierEffort(%q, %+v) = %q, want %q", tc.tier, tc.model, got, tc.want)
			}
		})
	}
}

func TestRank(t *testing.T) {
	tests := []struct {
		id    string
		label string
		want  int
	}{
		{id: "gpt-5.4-mini", label: "", want: 1},
		{id: "custom", label: "Spark", want: 1},
		{id: "gpt-5.4-terra", label: "", want: 2},
		{id: "gpt-5.4-sol", label: "", want: 3},
		{id: "gpt-5.4-pro", label: "", want: 4},
		{id: "gpt-5.4-astra", label: "", want: 4},
		{id: "gpt-5.4-max", label: "", want: 4},
		{id: "gpt-5.4", label: "", want: 4},
		{id: "gpt-6.0", label: "", want: 4},
		{id: "gpt-5.2-codex", label: "", want: 2},
		{id: "gpt-5.1-codex", label: "", want: 2},
		{id: "gpt-5.3", label: "", want: 3},
		{id: "gpt-5.2", label: "", want: 3},
		{id: "gpt-5", label: "", want: 2},
		{id: "gpt-4o", label: "", want: 2},
		{id: "o3", label: "", want: 3},
	}
	for _, tc := range tests {
		t.Run(tc.id+"_"+tc.label, func(t *testing.T) {
			if got := Rank(tc.id, tc.label); got != tc.want {
				t.Fatalf("Rank(%q, %q) = %d, want %d", tc.id, tc.label, got, tc.want)
			}
		})
	}
}

func TestLatestFamily(t *testing.T) {
	models := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.5-mini", Disabled: true},
		{ModelEnum: "gpt-5.4-mini", QuotaKnown: true, QuotaPct: 0},
		{ModelEnum: "claude-sonnet", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "gpt-bad-mini"},
		{ModelEnum: "gpt-5.2-mini", IsDefault: true},
		{ModelEnum: "gpt-5.3-mini", QuotaKnown: true, QuotaPct: 50},
		{ModelEnum: "gpt-5.3-codex"},
	}

	got, ok := LatestFamily(models, "MINI")
	if !ok {
		t.Fatal("expected LatestFamily to find a match")
	}
	if got.ModelEnum != "gpt-5.3-mini" {
		t.Fatalf("LatestFamily(..., MINI) = %q, want gpt-5.3-mini", got.ModelEnum)
	}

	if _, ok := LatestFamily(models, "pro"); ok {
		t.Fatal("expected LatestFamily(..., pro) to return false")
	}
}

func TestRankOrder(t *testing.T) {
	tests := []struct {
		tier string
		want []int
	}{
		{tier: "trivial", want: []int{1, 2, 3, 4}},
		{tier: "standard", want: []int{2, 3, 1, 4}},
		{tier: "complex", want: []int{3, 4, 2, 1}},
		{tier: "critical", want: []int{4, 3, 2, 1}},
		{tier: "other", want: []int{2, 3, 1, 4}},
	}
	for _, tc := range tests {
		if got := RankOrder(tc.tier); !slices.Equal(got, tc.want) {
			t.Fatalf("RankOrder(%q) = %v, want %v", tc.tier, got, tc.want)
		}
	}
}

func TestCompare(t *testing.T) {
	a := lsclient.ModelInfo{ModelEnum: "gpt-5.4", IsDefault: false}
	b := lsclient.ModelInfo{ModelEnum: "gpt-5.3", IsDefault: true}
	if Compare(a, b) <= 0 || Compare(b, a) >= 0 {
		t.Fatalf("expected %q > %q", a.ModelEnum, b.ModelEnum)
	}

	def := lsclient.ModelInfo{ModelEnum: "gpt-5.4", IsDefault: true}
	nonDef := lsclient.ModelInfo{ModelEnum: "gpt-5.4", IsDefault: false}
	if Compare(def, nonDef) != 1 || Compare(nonDef, def) != -1 {
		t.Fatal("expected IsDefault=true to beat IsDefault=false on equal generation")
	}
	if Compare(def, def) != 0 {
		t.Fatal("expected identical models to compare equal")
	}
	if Compare(lsclient.ModelInfo{ModelEnum: "o4-mini"}, lsclient.ModelInfo{ModelEnum: "o3-mini"}) <= 0 {
		t.Fatal("expected o4-mini > o3-mini")
	}
	if Compare(lsclient.ModelInfo{ModelEnum: "gpt-5.1-codex-mini"}, lsclient.ModelInfo{ModelEnum: "o4-mini"}) <= 0 {
		t.Fatal("expected GPT generation to beat o-series within the same rank")
	}
}

func TestGeneration(t *testing.T) {
	tests := []struct {
		id        string
		wantMajor int
		wantMinor int
	}{
		{id: "o3", wantMajor: 0, wantMinor: 0},
		{id: "gpt-5.4", wantMajor: 5, wantMinor: 4},
		{id: "openai/gpt-5.5", wantMajor: 5, wantMinor: 5},
		{id: "gpt-5-5", wantMajor: 5, wantMinor: 5},
		{id: "GPT-5.2-codex", wantMajor: 5, wantMinor: 2},
		{id: "gpt-6-luna", wantMajor: 6, wantMinor: 0},
		{id: "gpt-5a", wantMajor: 5, wantMinor: 0},
		{id: "gpt-invalid", wantMajor: 0, wantMinor: 0},
	}
	for _, tc := range tests {
		major, minor := Generation(tc.id)
		if major != tc.wantMajor || minor != tc.wantMinor {
			t.Fatalf("Generation(%q) = (%d, %d), want (%d, %d)", tc.id, major, minor, tc.wantMajor, tc.wantMinor)
		}
	}
}
