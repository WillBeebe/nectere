package modelguide

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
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
	original := g.Source
	for _, score := range []int{95, 100} {
		src, err := c.Proposal(id, []Replay{{Guide: id, Revision: g.Digest, Work: w, SuggestedScore: &score}})
		if err != nil {
			t.Fatal(err)
		}
		rule := g.Rule(w)
		rule.Score = score
		line := fmt.Sprintf("        \"design\" | \"complex\" | false -> grant \"%d\" because %q\n", score, rule.Brief)
		if !strings.Contains(src, line) || strings.Replace(src, line, "", 1) != original {
			t.Fatalf("unexpected edits for score %d", score)
		}
		g.Source, g.Digest, g.Rules[w.Key()] = src, policy.Digest(src), rule
		c.bundle.Guides[id] = g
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
