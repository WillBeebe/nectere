package modelguide

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestCatalogParity(t *testing.T) {
	catalog, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	var aliases map[string][]string
	data, err := os.ReadFile("guides/catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &aliases); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob("guides/*.fari")
	if err != nil || len(files) != len(aliases) || len(files) != len(catalog.IDs()) {
		t.Fatal("catalog, source and bundle counts differ", err)
	}
	for _, id := range catalog.IDs() {
		src, names := catalog.Source(id)
		file, err := os.ReadFile("guides/" + id + ".fari")
		if err != nil || string(file) != src {
			t.Fatalf("stale %s, regenerate model guides", id)
		}
		want, ok := aliases[id]
		slices.Sort(want)
		if !ok || !slices.Equal(names, want) {
			t.Fatalf("stale aliases for %s", id)
		}
		for _, name := range append(names, id) {
			if catalog.Match(name) != id {
				t.Errorf("%s did not resolve to %s", name, id)
			}
		}
		for _, w := range policy.Cases() {
			a := catalog.Evaluate(id, w)
			if a.Digest != policy.Digest(src) || a.Model != id || a.Allowed != (a.Prompt() != "") || a.Allowed == (a.Reason != "") {
				t.Fatalf("invalid case %v: %+v", w, a)
			}
		}
	}
	for _, m := range modelprofile.PublicDefault().Models {
		for _, n := range append(slices.Clone(m.Aliases), m.Code, m.Label, m.Alias) {
			if n != "" && catalog.Match(n) == "default" {
				t.Errorf("uncovered model %q", n)
			}
		}
	}
}

func TestHintsAndRestrictions(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"review-specialist", "provider/review-specialist:high", "MODEL_REVIEW_SPECIALIST", "review-specialist@max",
		"review-specialist:persistent", "review-specialist@ultra", "Review Specialist (High)", "MODEL_REVIEW_SPECIALIST:med",
	} {
		for _, w := range policy.Cases() {
			want := w.ReadOnly && (w.Role == "review" || w.Role == "plan")
			if a := c.Evaluate(name, w); a.Allowed != want {
				t.Errorf("%s %+v", name, a)
			}
		}
	}
	if Classify("worker", "standard", false, "review plan").ReadOnly {
		t.Error("prompt widened read-only status")
	}
	if a := c.Evaluate("gpt-6.3-astra", Classify("worker", "complex", true, "design architecture")); a.Score != 90 {
		t.Errorf("design %+v", a)
	}
	if a := c.Evaluate("unknown", Classify("worker", "", false)); !a.Allowed || a.Score != 50 || a.Model != "default" {
		t.Errorf("fallback %+v", a)
	}
	if _, err = c.WithOverlay([]byte(`{"schema":"fari/model-guides/v1","guides":{"oops":{"source":"bad"}}}`)); err == nil {
		t.Fatal("invalid overlay accepted")
	}
}

func TestEffortWrapperPrecedence(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	for _, enum := range []string{"gpt-6.3-astra:persistent", "openai/gpt-6.3-astra@none", "GPT-6.3-Astra (new-effort)"} {
		if got := c.Match(enum, "implementation-specialist"); got != "gpt-6-3-astra" {
			t.Errorf("resolved ID %q fell back to %q", enum, got)
		}
	}
	for _, name := range []string{"review-specialist-extra", "review-specialist:", "review-specialist (two words)", "unrelated-review-specialist:high"} {
		if got := c.Match(name); got != "default" {
			t.Errorf("unrecognized variant %q matched %q", name, got)
		}
	}
	index := map[string]string{"vendor/model": "vendor-model", "vendor/model:high": "exact", "model": "generic"}
	if policy.Match(index, "vendor/model:high") != "exact" || policy.Match(index, "vendor/model:low") != "vendor-model" {
		t.Error("explicit aliases must take precedence over stripped wrappers")
	}
}

type testSigner struct{ nex.Identity }

func (s testSigner) SignDomain(d string, v any) ([]byte, error) {
	return nex.Sign(s.Identity, d, v), nil
}

func TestReplayAuthenticatesAndProposesWithoutChangingTheGuide(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	w := Work{Role: "implement", Tier: "standard"}
	a := c.Evaluate("implementation-specialist", w)
	key, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for i := 0; i < MinimumSamples+2; i++ {
		o := Observation{Head: fmt.Sprint(i), Generation: 1, Guide: a.Model, Revision: a.Digest, Work: w, Score: a.Score, BriefDigest: policy.Digest(a.Brief), Completed: i != MinimumSamples, Mixed: i > MinimumSamples, Outcome: "reject"}
		for range 2 {
			if err := Record(dir, o, pub, testSigner{key}); err != nil {
				t.Fatal(err)
			}
		}
		if i == MinimumSamples-2 {
			rows, err := c.Replay(dir, pub.ID())
			if err != nil || len(rows) != 1 || rows[0].SuggestedScore != nil {
				t.Fatal("premature recommendation", err)
			}
		}
	}
	if _, err := c.Replay(dir, "other"); err == nil {
		t.Fatal("accepted unpinned coordinator")
	}
	rows, err := c.Replay(dir, pub.ID())
	if err != nil || len(rows) != 1 || rows[0].Rejected != MinimumSamples || rows[0].Excluded != 2 || rows[0].SuggestedScore == nil || *rows[0].SuggestedScore != 85 {
		t.Fatal("invalid summary", rows, err)
	}
	src, err := c.Proposal(a.Model, rows)
	if err != nil || strings.Count(src, `"implement" | "standard" | false`) != 1 || !strings.Contains(src, `"implement" | "standard" | false -> grant "85"`) || c.Evaluate(a.Model, w) != a {
		t.Fatal("missing proposal or active policy mutated", src, err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "model-guides", "*.guide.json"))
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(files[0], []byte(strings.Replace(string(data), "reject", "accept", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replay(dir, pub.ID()); err == nil {
		t.Fatal("accepted tampered evidence")
	}
}

func TestProposalSpecializesOnceAndPreservesOtherCases(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	const id = "astra"
	w := Work{Role: "design", Tier: "complex"}
	g := c.bundle.Guides[id]
	header := extractHeaderComment(g.Source)
	baseline := make(map[string]policy.Rule, len(policy.Cases()))
	for _, tc := range policy.Cases() {
		baseline[tc.Key()] = g.Rule(tc)
	}
	// Replace source with non-standard formatting that would have broken string splicing.
	g.Source = "fari 2\n# " + header + "\ndecision assignment\nmatch role|tier|read_only\nend\nend\n"
	g.Digest = policy.Digest(g.Source)
	c.bundle.Guides[id] = g

	for _, score := range []int{95, 100} {
		src, err := c.Proposal(id, []Replay{{Guide: id, Revision: g.Digest, Work: w, SuggestedScore: &score}})
		if err != nil {
			t.Fatal(err)
		}
		rule := g.Rule(w)
		rule.Score = score
		line := fmt.Sprintf("        \"design\" | \"complex\" | false -> grant \"%d\" because %q\n", score, rule.Brief)
		if strings.Count(src, `"design" | "complex" | false ->`) != 1 || !strings.Contains(src, line) {
			t.Fatalf("unexpected canonical proposal for score %d:\n%s", score, src)
		}
		if !strings.Contains(src, "# "+header) {
			t.Fatalf("header comment lost in proposal:\n%s", src)
		}
		// Ensure every other case's rule is preserved cleanly.
		exact := make(map[string]policy.Rule, len(policy.Cases()))
		for _, tc := range policy.Cases() {
			exact[tc.Key()] = g.Rule(tc)
		}
		exact[w.Key()] = rule
		compact := CompactRules(exact)
		wantSrc, err := RenderFari(header, compact)
		if err != nil {
			t.Fatal(err)
		}
		if src != wantSrc {
			t.Fatalf("proposal differs from canonical RenderFari for score %d", score)
		}
		g.Source, g.Digest, g.Rules = src, policy.Digest(src), compact
		c.bundle.Guides[id] = g
		for _, tc := range policy.Cases() {
			if tc == w {
				if got := g.Rule(tc); got.Score != score || got.Brief != baseline[tc.Key()].Brief {
					t.Fatalf("target case %v = %+v, want score %d", tc, got, score)
				}
				continue
			}
			if got := g.Rule(tc); got != baseline[tc.Key()] {
				t.Fatalf("other case %v mutated: got %+v want %+v", tc, got, baseline[tc.Key()])
			}
		}
	}
	// Restoring original score re-compacts design/write/* back to a wildcard arm.
	restore := baseline[w.Key()].Score
	src, err := c.Proposal(id, []Replay{{Guide: id, Revision: g.Digest, Work: w, SuggestedScore: &restore}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(src, `"design" | _ | false -> grant "90"`) || strings.Contains(src, `"design" | "complex" | false`) {
		t.Fatalf("expected restored score to re-compact into wildcard:\n%s", src)
	}
}

func TestCompactRulesAndRenderFari(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	base := c.bundle.Guides["review-specialist"]
	exact := make(map[string]policy.Rule, len(policy.Cases()))
	for _, w := range policy.Cases() {
		exact[w.Key()] = base.Rule(w)
	}
	origLen := len(exact)
	compact := CompactRules(exact)
	if len(exact) != origLen {
		t.Fatalf("CompactRules mutated caller map: len %d -> %d", origLen, len(exact))
	}
	if len(compact) != len(policy.Roles)*2 {
		t.Fatalf("expected uniform tiers to compact to %d wildcards, got %d", len(policy.Roles)*2, len(compact))
	}
	src1, err := RenderFari("Canonical header", compact)
	if err != nil {
		t.Fatalf("RenderFari failed: %v", err)
	}
	src2, err := RenderFari("Canonical header", compact)
	if err != nil || src1 != src2 {
		t.Fatalf("RenderFari not deterministic: err=%v", err)
	}
	if !strings.HasPrefix(src1, "fari 2\n# Canonical header\n") {
		t.Fatalf("unexpected header:\n%s", src1)
	}
	if _, err := RenderFari("", nil); err == nil {
		t.Fatal("expected error for empty rules")
	}
	delete(compact, "review/read/*")
	if _, err := RenderFari("", compact); err == nil {
		t.Fatal("expected error for incomplete rules")
	}
}

func TestBuildScoreOverlaySurfacesErrorsAndClampsSource(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	revGuide := c.bundle.Guides["review-specialist"]
	astraGuide := c.bundle.Guides["astra"]

	// 1. Denied case must surface an error instead of being silently skipped.
	s80 := 80
	if _, _, err := c.BuildScoreOverlay(nil, []Replay{{
		Guide:          "review-specialist",
		Revision:       revGuide.Digest,
		Work:           Work{Role: "implement", Tier: "standard", ReadOnly: false},
		SuggestedScore: &s80,
	}}); err == nil {
		t.Fatal("expected error when proposing score on a denied rule")
	}

	// 2. Out-of-range score must surface an error.
	sOver := 105
	if _, _, err := c.BuildScoreOverlay(nil, []Replay{{
		Guide:          "astra",
		Revision:       astraGuide.Digest,
		Work:           Work{Role: "design", Tier: "complex", ReadOnly: false},
		SuggestedScore: &sOver,
	}}); err == nil {
		t.Fatal("expected error for out-of-range score")
	}

	// 3. Protected "default" and unknown guide must surface an error.
	defGuide := c.bundle.Guides["default"]
	if _, _, err := c.BuildScoreOverlay(nil, []Replay{{
		Guide:          "default",
		Revision:       defGuide.Digest,
		Work:           Work{Role: "implement", Tier: "standard"},
		SuggestedScore: &s80,
	}}); err == nil {
		t.Fatal("expected error when targeting shared default guide")
	}
	if _, _, err := c.BuildScoreOverlay(nil, []Replay{{
		Guide:          "nonexistent-model",
		Revision:       astraGuide.Digest,
		Work:           Work{Role: "design", Tier: "complex"},
		SuggestedScore: &s80,
	}}); err == nil {
		t.Fatal("expected error when targeting unknown guide")
	}

	// 4. Valid suggestion jumping >5 points clamps to +/-5 in BOTH Rules and rendered Source.
	s100 := 100
	w := Work{Role: "design", Tier: "complex", ReadOnly: false}
	ov, changed, err := c.BuildScoreOverlay(nil, []Replay{{
		Guide:          "astra",
		Revision:       astraGuide.Digest,
		Work:           w,
		SuggestedScore: &s100,
	}})
	if err != nil {
		t.Fatalf("BuildScoreOverlay valid: %v", err)
	}
	if !slices.Equal(changed, []string{"astra"}) {
		t.Fatalf("changed = %v, want [astra]", changed)
	}
	got := ov.Guides["astra"]
	if got.Rule(w).Score != 95 {
		t.Fatalf("clamped rule score = %d, want 95", got.Rule(w).Score)
	}
	if !strings.Contains(got.Source, `"design" | "complex" | false -> grant "95"`) {
		t.Fatalf("rendered source not aligned with clamped score 95:\n%s", got.Source)
	}
	if got.Digest != policy.Digest(got.Source) {
		t.Fatal("overlay digest mismatch")
	}
}

func TestWithOverlayClonesInheritedRules(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	g := c.bundle.Guides["review-specialist"]
	g.Aliases = []string{"custom-review-alias"}
	data, err := json.Marshal(policy.Bundle{
		Schema: policy.Schema,
		Guides: map[string]policy.Guide{"local-review": g},
	})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := c.WithOverlay(data)
	if err != nil {
		t.Fatal(err)
	}
	w := Work{Role: "design", Tier: "complex"}
	origBefore := c.Evaluate("astra", w).Score

	// Mutating an inherited guide's Rules map in the overlaid catalog must not affect base c.
	ovAstra := updated.bundle.Guides["astra"]
	for k, r := range ovAstra.Rules {
		r.Score = 1
		ovAstra.Rules[k] = r
	}
	if got := c.Evaluate("astra", w).Score; got != origBefore {
		t.Fatalf("base catalog Rules aliased by WithOverlay: score mutated from %d to %d", origBefore, got)
	}
}

func TestClassifyDeterministicRolePrecedence(t *testing.T) {
	tests := []struct {
		name     string
		role     string
		tier     string
		readOnly bool
		hints    []string
		wantRole string
		wantRO   bool
	}{
		{"ro design+review", "worker", "complex", true, []string{"design review"}, "review", true},
		{"ro review+design", "worker", "complex", true, []string{"review design"}, "review", true},
		{"ro architecture+audit", "worker", "complex", true, []string{"architecture", "audit"}, "review", true},
		{"ro design+plan", "worker", "complex", true, []string{"design plan"}, "plan", true},
		{"ro plan+design", "worker", "complex", true, []string{"plan design"}, "plan", true},
		{"ro architecture+roadmap", "worker", "complex", true, []string{"architecture roadmap"}, "plan", true},
		{"ro plan+review", "worker", "complex", true, []string{"plan review"}, "review", true},
		{"ro review+plan", "worker", "complex", true, []string{"review plan"}, "review", true},
		{"ro design only", "worker", "complex", true, []string{"design architecture"}, "design", true},
		{"ro no hints", "worker", "standard", true, []string{"inspect metrics"}, "research", true},
		{"rw design+review stays design", "worker", "complex", false, []string{"design review"}, "design", false},
		{"rw review+plan stays implement", "worker", "standard", false, []string{"review plan"}, "implement", false},
		{"rw plan+roadmap stays implement", "worker", "standard", false, []string{"planning roadmap"}, "implement", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Classify(tc.role, tc.tier, tc.readOnly, tc.hints...)
			if got.Role != tc.wantRole || got.ReadOnly != tc.wantRO {
				t.Fatalf("Classify(%q, %q, %t, %v) = {Role:%q ReadOnly:%t}, want {Role:%q ReadOnly:%t}",
					tc.role, tc.tier, tc.readOnly, tc.hints, got.Role, got.ReadOnly, tc.wantRole, tc.wantRO)
			}
		})
	}
}

func TestOverlaySpecializesAliasesWithoutRedirectingCanonicalNames(t *testing.T) {
	c, err := Load(Builtin())
	if err != nil {
		t.Fatal(err)
	}
	g := c.bundle.Guides["review-specialist"]
	g.Aliases = []string{"pro-next"}
	encode := func() []byte {
		data, _ := json.Marshal(policy.Bundle{Schema: policy.Schema, Guides: map[string]policy.Guide{"local-review": g}})
		return data
	}
	updated, err := c.WithOverlay(encode())
	if err != nil {
		t.Fatal(err)
	}
	if updated.Match("pro-next") != "local-review" || c.Match("pro-next") != "pro-max" || updated.Match("gemini-pro-max") != "pro-max" {
		t.Fatal("unexpected alias changes")
	}
	g.Aliases = []string{"pro-max"}
	if _, err := c.WithOverlay(encode()); err == nil {
		t.Fatal("primary model ID redirected")
	}
}

func TestMatchCheckpointFallback(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	SetCheckpointFallback(func(names ...string) string {
		joined := strings.ToLower(strings.Join(names, " "))
		switch {
		case strings.Contains(joined, "nova-pro"):
			return "pro"
		case strings.Contains(joined, "opus-next"):
			return "opus"
		default:
			return "other"
		}
	})
	t.Cleanup(func() { SetCheckpointFallback(nil) })

	if got := c.Match("MODEL_GEMINI_5_NOVA_PRO", "Gemini 5 Nova-Pro"); got != "pro" {
		t.Fatalf("Match newer model via checkpoint fallback = %q, want pro", got)
	}
	if got := c.Match("claude-opus-next-custom"); got != "opus" {
		t.Fatalf("Match newer opus via checkpoint fallback = %q, want opus", got)
	}
	// Explicit alias keeps precedence over checkpoint fallback.
	if got := c.Match("claude-sonnet-4-6", "MODEL_GEMINI_5_NOVA_PRO"); got != "claude-sonnet-4-6" {
		t.Fatalf("explicit alias match = %q, want claude-sonnet-4-6", got)
	}
	if got := c.Match("MODEL_MYSTERY"); got != "default" {
		t.Fatalf("unknown model matched %q, want default", got)
	}
}

func TestClaude56DoesNotFoldInto55(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		notID string
	}{
		{"anthropic/claude-opus-5-6", "claude-opus-5-5"},
		{"claude-5.6-opus", "claude-opus-5-5"},
		{"claude-opus-5-6", "claude-opus-5-5"},
		{"claude-opus-5.6", "claude-opus-5-5"},
		{"anthropic/claude-sonnet-5-6", "claude-sonnet-5-5"},
		{"claude-5.6-sonnet", "claude-sonnet-5-5"},
		{"claude-sonnet-5-6", "claude-sonnet-5-5"},
		{"claude-sonnet-5.6", "claude-sonnet-5-5"},
	} {
		if got := c.Match(tc.name); got == tc.notID {
			t.Errorf("Match(%q) = %q, must not fold into %s", tc.name, got, tc.notID)
		} else if got != "default" {
			t.Errorf("Match(%q) = %q, want default without dedicated 5.6 guide", tc.name, got)
		}
	}
	// Existing 5.5 aliases remain intact.
	for name, want := range map[string]string{
		"anthropic/claude-opus-5-5":   "claude-opus-5-5",
		"claude-opus-5.5":             "claude-opus-5-5",
		"anthropic/claude-sonnet-5-5": "claude-sonnet-5-5",
		"claude-sonnet-5.5":           "claude-sonnet-5-5",
	} {
		if got := c.Match(name); got != want {
			t.Errorf("Match(%q) = %q, want %q", name, got, want)
		}
	}
}
