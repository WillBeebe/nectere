package export

import (
	"fmt"
	"strings"
	"testing"
)

const sampleFixtureJSON = `{
  "schema": "design-intent/v1",
  "id": "focus_during_hover_gap",
  "revision": 1,
  "approval": "proposed_fixture",
  "scene": "two-disjoint-chains-v1",
  "clock": "virtual-ms",
  "steps": [
    {"at_ms":0,   "verb":"reset",          "target":"none", "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":0,   "verb":"pointer_enter",  "target":"B",    "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":249, "verb":"observe",        "target":"none", "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}},
    {"at_ms":250, "verb":"observe",        "target":"none", "expect":{"owner":"B","chain":"B","focus":"none","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":260, "verb":"pointer_leave",  "target":"B",    "expect":{"owner":"B","chain":"B","focus":"none","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":340, "verb":"keyboard_focus", "target":"A",    "expect":{"owner":"A","chain":"A","focus":"A","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":540, "verb":"observe",        "target":"none", "expect":{"owner":"A","chain":"A","focus":"A","sheets":1,"dimmed":false,"camera_moved":false}},
    {"at_ms":550, "verb":"keyboard_blur",  "target":"A",    "expect":{"owner":"none","chain":"none","focus":"none","sheets":0,"dimmed":false,"camera_moved":false}}
  ]
}`

func TestParseAndApprovalGuard(t *testing.T) {
	// Fixture mode allows proposed_fixture.
	intent, err := ParseIntent([]byte(sampleFixtureJSON), ParseOptions{AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("fixture mode failed: %v", err)
	}
	if len(intent.Steps) != 8 || intent.Steps[0].AtMs != 0 || intent.Steps[1].AtMs != 0 {
		t.Fatalf("unexpected steps: %+v", intent.Steps)
	}

	// Strict mode rejects proposed_fixture and bare "approved".
	if _, err := ParseIntent([]byte(sampleFixtureJSON), ParseOptions{}); err == nil {
		t.Fatal("expected strict mode to reject proposed_fixture")
	}
	bareApproved := strings.Replace(sampleFixtureJSON, `"proposed_fixture"`, `"approved"`, 1)
	if _, err := ParseIntent([]byte(bareApproved), ParseOptions{AllowProposedFixture: true}); err == nil {
		t.Fatal("expected bare approved string to be rejected")
	}

	// Strict mode accepts independent approval object with matching digest/revision/fixture.
	digest := CanonicalDigest(intent)
	withProof := strings.Replace(sampleFixtureJSON, `"proposed_fixture"`,
		fmt.Sprintf(`{"status":"approved","digest":%q,"revision":1,"fixture":"focus_during_hover_gap"}`, digest), 1)
	if _, err := ParseIntent([]byte(withProof), ParseOptions{}); err != nil {
		t.Fatalf("expected valid approval object to pass strict mode: %v", err)
	}

	// Mismatched digest or revision fails.
	badDigest := strings.Replace(withProof, digest, strings.Repeat("0", 64), 1)
	if _, err := ParseIntent([]byte(badDigest), ParseOptions{}); err == nil {
		t.Fatal("expected mismatched digest to fail")
	}
	badRev := strings.Replace(withProof, `"revision":1,"fixture"`, `"revision":2,"fixture"`, 1)
	if _, err := ParseIntent([]byte(badRev), ParseOptions{}); err == nil {
		t.Fatal("expected mismatched revision to fail")
	}
}

func TestStrictValidationRejections(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"trailing_token", sampleFixtureJSON + " {}"},
		{"oversized", strings.Repeat(" ", MaxPayloadBytes+1)},
		{"duplicate_key", strings.Replace(sampleFixtureJSON, `"clock": "virtual-ms",`, `"clock": "virtual-ms", "clock": "virtual-ms",`, 1)},
		{"unknown_field", strings.Replace(sampleFixtureJSON, `"clock": "virtual-ms",`, `"clock": "virtual-ms", "extra": 1,`, 1)},
		{"absent_field", strings.Replace(sampleFixtureJSON, `"clock": "virtual-ms",`, ``, 1)},
		{"null_field", strings.Replace(sampleFixtureJSON, `"virtual-ms"`, `null`, 1)},
		{"float_at_ms", strings.Replace(sampleFixtureJSON, `"at_ms":249`, `"at_ms":249.0`, 1)},
		{"decreasing_at_ms", strings.Replace(sampleFixtureJSON, `"at_ms":260`, `"at_ms":240`, 1)},
		{"at_ms_over_max", strings.Replace(sampleFixtureJSON, `"at_ms":550`, `"at_ms":60001`, 1)},
		{"invalid_verb", strings.Replace(sampleFixtureJSON, `"observe"`, `"hover"`, 1)},
		{"invalid_pairing", strings.Replace(sampleFixtureJSON, `"verb":"observe",        "target":"none"`, `"verb":"observe", "target":"A"`, 1)},
		{"invalid_expect_chain", strings.Replace(sampleFixtureJSON, `"chain":"B"`, `"chain":"bogus"`, 1)},
		{"negative_sheets", strings.Replace(sampleFixtureJSON, `"sheets":1`, `"sheets":-1`, 1)},
		{"bad_id", strings.Replace(sampleFixtureJSON, `"focus_during_hover_gap"`, `"bad-id!"`, 1)},
		{"bad_schema", strings.Replace(sampleFixtureJSON, `"design-intent/v1"`, `"design-intent/v2"`, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseIntent([]byte(tc.raw), ParseOptions{AllowProposedFixture: true}); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestBatchDuplicateIDRejected(t *testing.T) {
	_, err := ParseIntentBatch([][]byte{[]byte(sampleFixtureJSON), []byte(sampleFixtureJSON)}, ParseOptions{AllowProposedFixture: true})
	if err == nil || !strings.Contains(err.Error(), "duplicate intent id") {
		t.Fatalf("expected duplicate intent id error, got %v", err)
	}
}

func TestEmitFariIndependentExpectAndDeterministic(t *testing.T) {
	// Custom 2-step intent where chain != owner and sheets == 2 to prove no hardcoding.
	custom := `{
  "schema": "design-intent/v1",
  "id": "custom_independent_expect",
  "revision": 2,
  "approval": "proposed_fixture",
  "scene": "two-disjoint-chains-v1",
  "clock": "virtual-ms",
  "steps": [
    {"at_ms":0, "verb":"reset", "target":"none", "expect":{"owner":"multi","chain":"mixed","focus":"B","sheets":2,"dimmed":true,"camera_moved":true}},
    {"at_ms":10, "verb":"pointer_enter", "target":"A", "expect":{"owner":"A","chain":"partial","focus":"none","sheets":3,"dimmed":false,"camera_moved":true}}
  ]
}`
	intent, err := ParseIntent([]byte(custom), ParseOptions{AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("parse custom: %v", err)
	}
	out1, err := EmitFari(intent, EmitOptions{ModuleName: "custom_mod", Seed: 42})
	if err == nil {
		t.Fatal("expected strict EmitFari without AllowProposedFixture to reject proposed_fixture intent")
	}

	out1, err = EmitFari(intent, EmitOptions{ModuleName: "custom_mod", Seed: 42, AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("emit 1: %v", err)
	}
	out2, err := EmitFari(intent, EmitOptions{ModuleName: "custom_mod", Seed: 42, AllowProposedFixture: true})
	if err != nil {
		t.Fatalf("emit 2: %v", err)
	}
	if out1 != out2 {
		t.Fatal("EmitFari output is not deterministic")
	}

	strictIntent := intent
	strictIntent.ApprovalMode = ""
	strictIntent.ApprovalProof = &ApprovalProof{
		Status:   "approved",
		Digest:   CanonicalDigest(intent),
		Revision: intent.Revision,
		Fixture:  intent.ID,
	}
	outStrict, err := EmitFari(strictIntent, EmitOptions{ModuleName: "custom_mod", Seed: 42})
	if err != nil {
		t.Fatalf("strict approved EmitFari failed: %v", err)
	}
	if outStrict != out1 {
		t.Fatal("strict approved EmitFari output differs from fixture-mode output")
	}
	if !strings.Contains(out1.FariSource, `o.owner == "multi" && o.chain == "mixed" && o.focus == "B" && o.sheets == 2i32 && o.dimmed == true && o.camera_moved == true`) {
		t.Fatalf("accepts did not encode independent expect fields:\n%s", out1.FariSource)
	}
	if !strings.Contains(out1.SpecSource, "scenario custom_independent_expect") {
		t.Fatalf("spec missing scenario name:\n%s", out1.SpecSource)
	}
}

func TestSemanticDiff(t *testing.T) {
	a, err := ParseIntent([]byte(sampleFixtureJSON), ParseOptions{AllowProposedFixture: true})
	if err != nil {
		t.Fatal(err)
	}
	b := a
	b.Steps = append([]Step(nil), a.Steps...)
	b.Revision = 2
	b.Steps[3].Expect.Owner = "A"

	diff := SemanticDiff(a, b)
	if !strings.Contains(diff, "revision: 1 -> 2") || !strings.Contains(diff, "step[3]:") {
		t.Fatalf("unexpected diff:\n%s", diff)
	}
	if got := SemanticDiff(a, a); got != "no semantic differences" {
		t.Fatalf("expected no differences, got %q", got)
	}
}
