package hoverfixture

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/uicontract/export"
)

var updateFixtures = flag.Bool("update", false, "regenerate hover_focus.fari and hover_focus.fari.spec from hover-focus.intent.json")

func TestEightIndependentObservations(t *testing.T) {
	trace := []struct {
		ms                         int32
		verb, target, owner, focus string
	}{
		{0, "reset", "none", "none", "none"},
		{0, "pointer_enter", "B", "none", "none"},
		{249, "observe", "none", "none", "none"},
		{250, "observe", "none", "B", "none"},
		{260, "pointer_leave", "B", "B", "none"},
		{340, "keyboard_focus", "A", "A", "A"},
		{540, "observe", "none", "A", "A"},
		{550, "keyboard_blur", "A", "none", "none"},
	}
	n, err := TryActionCount()
	if err != nil || int(n) != len(trace) {
		t.Fatalf("count: %d %v", n, err)
	}
	for i, step := range trace {
		a, err := TryActionAt(int32(i))
		if err != nil || a.AtMs != step.ms || a.Verb != step.verb || a.Target != step.target {
			t.Fatalf("action %d: %#v %v", i, a, err)
		}
		o := Observation{Owner: step.owner, Chain: step.owner, Focus: step.focus}
		if step.owner != "none" {
			o.Sheets = 1
		}
		ok, err := TryAccepts(int32(i), o)
		if err != nil || !ok {
			t.Fatalf("step %d: %v", i, err)
		}
		o.CameraMoved = true
		if ok, err := TryAccepts(int32(i), o); ok || err != nil {
			t.Fatalf("camera mutation %d: %v %v", i, ok, err)
		}
	}
}

func TestCommittedFariMatchesIntent(t *testing.T) {
	raw, err := os.ReadFile("hover-focus.intent.json")
	if err != nil {
		t.Fatalf("read intent: %v", err)
	}
	intent, err := export.ParseIntent(raw, export.ParseOptions{})
	if err != nil {
		t.Fatalf("parse intent (strict): %v", err)
	}
	if intent.ApprovalProof == nil || intent.Revision != 2 {
		t.Fatalf("expected bound approval proof at revision 2, got rev=%d proof=%+v", intent.Revision, intent.ApprovalProof)
	}
	proposed := intent
	proposed.ApprovalProof = nil
	proposed.ApprovalMode = export.ApprovalProposedFixture
	if _, err := export.EmitFari(proposed, export.EmitOptions{ModuleName: "hover_focus", Seed: 42}); err == nil {
		t.Fatal("expected strict EmitFari without AllowProposedFixture to reject proposed_fixture intent")
	}
	tampered := intent
	badProof := *intent.ApprovalProof
	badProof.Digest = strings.Repeat("0", 64)
	tampered.ApprovalProof = &badProof
	if _, err := export.EmitFari(tampered, export.EmitOptions{ModuleName: "hover_focus", Seed: 42}); err == nil {
		t.Fatal("expected strict EmitFari to reject approval proof with mismatched digest")
	}
	emitted, err := export.EmitFari(intent, export.EmitOptions{ModuleName: "hover_focus", Seed: 42})
	if err != nil {
		t.Fatalf("emit fari (strict): %v", err)
	}

	if *updateFixtures {
		if err := os.WriteFile("hover_focus.fari", []byte(emitted.FariSource), 0o644); err != nil {
			t.Fatalf("write hover_focus.fari: %v", err)
		}
		if err := os.WriteFile("hover_focus.fari.spec", []byte(emitted.SpecSource), 0o644); err != nil {
			t.Fatalf("write hover_focus.fari.spec: %v", err)
		}
	}

	gotFari, err := os.ReadFile("hover_focus.fari")
	if err != nil {
		t.Fatalf("read hover_focus.fari: %v", err)
	}
	if !bytes.Equal(gotFari, []byte(emitted.FariSource)) {
		t.Fatal("hover_focus.fari does not match deterministic EmitFari output")
	}

	gotSpec, err := os.ReadFile("hover_focus.fari.spec")
	if err != nil {
		t.Fatalf("read hover_focus.fari.spec: %v", err)
	}
	if !bytes.Equal(gotSpec, []byte(emitted.SpecSource)) {
		t.Fatal("hover_focus.fari.spec does not match deterministic EmitFari output")
	}
}

func TestOppositeOrderingFixtureChangesBehavior(t *testing.T) {
	oppositeJSON := `{
  "schema": "design-intent/v1",
  "id": "opposite_hover_a_focus_b",
  "revision": 1,
  "approval": "proposed_fixture",
  "scene": "two-disjoint-chains-v1",
  "clock": "virtual-ms",
  "steps": [
    {"at_ms":0,   "verb":"reset",          "target":"none", "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":10,  "verb":"pointer_enter",  "target":"A",    "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":270, "verb":"observe",        "target":"none", "expect":{"owner":"A","chain":"A","focus":"none","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":280, "verb":"pointer_leave",  "target":"A",    "expect":{"owner":"A","chain":"A","focus":"none","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":360, "verb":"keyboard_focus", "target":"B",    "expect":{"owner":"B","chain":"B","focus":"B","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":560, "verb":"keyboard_blur",  "target":"B",    "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}}
  ]
}`
	oppIntent, err := export.ParseIntent([]byte(oppositeJSON), export.ParseOptions{AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("parse opposite intent: %v", err)
	}
	oppEmitted, err := export.EmitFari(oppIntent, export.EmitOptions{ModuleName: "hover_focus", Seed: 42, AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("emit opposite fari: %v", err)
	}

	origFari, err := os.ReadFile("hover_focus.fari")
	if err != nil {
		t.Fatalf("read hover_focus.fari: %v", err)
	}
	if string(origFari) == oppEmitted.FariSource {
		t.Fatal("expected opposite-ordering fixture to produce different .fari source")
	}

	// Verify shifted timestamps and opposite target/owner expectations in emitted Fari and spec.
	if !strings.Contains(oppEmitted.FariSource, `Action { at_ms: 10i32, verb: "pointer_enter", target: "A" }`) {
		t.Fatalf("missing shifted pointer_enter A in emitted fari:\n%s", oppEmitted.FariSource)
	}
	if !strings.Contains(oppEmitted.FariSource, `4i32 -> o.owner == "B" && o.chain == "B" && o.focus == "B"`) {
		t.Fatalf("missing opposite focus B expectation in emitted fari:\n%s", oppEmitted.FariSource)
	}
	if !strings.Contains(oppEmitted.SpecSource, "event at 360ms call 4") {
		t.Fatalf("missing shifted timestamp in emitted spec:\n%s", oppEmitted.SpecSource)
	}

	// Verify the current exported hoverfixture rejects the opposite-ordering step 4 observation.
	if ok, err := TryAccepts(4, Observation{Owner: "B", Chain: "B", Focus: "B", Sheets: 1}); err != nil || ok {
		t.Fatalf("expected current hoverfixture to reject opposite step 4 observation, got ok=%v err=%v", ok, err)
	}

	// When FARIC is available in the environment, compile and test the regenerated opposite fixture end-to-end.
	t.Run("faric_test", func(t *testing.T) {
		faric := os.Getenv("FARIC")
		if faric == "" {
			t.Skip("FARIC not set; skipping live faric test on opposite fixture")
		}
		dir := t.TempDir()
		fariPath := filepath.Join(dir, "opposite.fari")
		specPath := filepath.Join(dir, "opposite.fari.spec")
		if err := os.WriteFile(fariPath, []byte(oppEmitted.FariSource), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(specPath, []byte(oppEmitted.SpecSource), 0o644); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command(faric, "test", "-experimental-app", "-seed", "42", "-targets", "eval,go,js", "-json", "-spec", specPath, fariPath).CombinedOutput()
		if err != nil {
			t.Fatalf("faric test failed on opposite fixture: %v\n%s", err, out)
		}
		var res struct {
			Passed    bool `json:"passed"`
			Scenarios []struct {
				TargetOutcomes []struct {
					Target          string `json:"target"`
					Status          string `json:"status"`
					Passed          bool   `json:"passed"`
					CanonicalDigest string `json:"canonical_digest"`
				} `json:"target_outcomes"`
			} `json:"scenarios"`
		}
		if err := json.Unmarshal(out, &res); err != nil || !res.Passed {
			t.Fatalf("expected faric test passed=true, got err=%v out=%s", err, out)
		}
		got := make(map[string]string, 3)
		for _, sc := range res.Scenarios {
			for _, to := range sc.TargetOutcomes {
				if !to.Passed || to.Status != "ok" {
					t.Fatalf("opposite fixture target %s failed: %+v", to.Target, to)
				}
				got[to.Target] = to.CanonicalDigest
			}
		}
		for _, want := range []string{"eval", "go", "js"} {
			if _, ok := got[want]; !ok {
				t.Fatalf("opposite fixture missing target outcome %q in %v", want, got)
			}
		}
		if got["eval"] != got["go"] || got["go"] != got["js"] {
			t.Fatalf("opposite fixture target digests diverged: %v", got)
		}
		t.Logf("opposite fixture faric test passed: eval=%s go=%s js=%s", got["eval"], got["go"], got["js"])
	})
}
