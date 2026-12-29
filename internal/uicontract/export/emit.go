package export

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
)

type canonicalPayload struct {
	Schema   string `json:"schema"`
	ID       string `json:"id"`
	Revision int32  `json:"revision"`
	Scene    string `json:"scene"`
	Clock    string `json:"clock"`
	Steps    []Step `json:"steps"`
}

// CanonicalDigest returns the deterministic SHA-256 hex digest of the intent's
// canonical payload (excluding approval metadata so an approval proof can bind to it).
func CanonicalDigest(intent Intent) string {
	payload := canonicalPayload{
		Schema:   intent.Schema,
		ID:       intent.ID,
		Revision: intent.Revision,
		Scene:    intent.Scene,
		Clock:    intent.Clock,
		Steps:    intent.Steps,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// EmitFari deterministically emits a Fari 5 application module and separate external
// .fari.spec file from an intent, encoding each step's independent expect fields.
// Fixture-mode emission requires opts.AllowProposedFixture=true; otherwise strict
// approval provenance is enforced.
func EmitFari(intent Intent, opts EmitOptions) (EmittedFari, error) {
	if err := ValidateIntent(intent, ParseOptions{AllowProposedFixture: opts.AllowProposedFixture}); err != nil {
		return EmittedFari{}, err
	}

	modName := opts.ModuleName
	if modName == "" {
		modName = intent.ID
	}
	if !isSafeIdentifier(modName) {
		return EmittedFari{}, fmt.Errorf("invalid module name %q", modName)
	}
	seed := opts.Seed
	if seed == 0 {
		seed = 42
	}

	var fari strings.Builder
	fari.WriteString("fari 5\n")
	fmt.Fprintf(&fari, "export application %s\n\n", modName)
	fari.WriteString("export record Action\n")
	fari.WriteString("    at_ms: Int32\n")
	fari.WriteString("    verb: Utf8<0, 20>\n")
	fari.WriteString("    target: Utf8<0, 8>\n")
	fari.WriteString("end\n\n")

	fari.WriteString("export record Observation\n")
	fari.WriteString("    owner: Utf8<0, 8>\n")
	fari.WriteString("    chain: Utf8<0, 8>\n")
	fari.WriteString("    focus: Utf8<0, 8>\n")
	fari.WriteString("    sheets: Int32\n")
	fari.WriteString("    dimmed: Bool\n")
	fari.WriteString("    camera_moved: Bool\n")
	fari.WriteString("end\n\n")

	fari.WriteString("export pure fn action_count() -> Int32\n")
	fmt.Fprintf(&fari, "    %di32\n", len(intent.Steps))
	fari.WriteString("end\n\n")

	fari.WriteString("export pure fn action_at(i: Int32) -> Action\n")
	fari.WriteString("    match i\n")
	for i, st := range intent.Steps {
		fmt.Fprintf(&fari, "        %di32 -> Action { at_ms: %di32, verb: %s, target: %s }\n",
			i, st.AtMs, fariString(st.Verb), fariString(st.Target))
	}
	fari.WriteString("        _ -> Action { at_ms: -1i32, verb: \"invalid\", target: \"none\" }\n")
	fari.WriteString("    end\n")
	fari.WriteString("end\n\n")

	fari.WriteString("export pure fn scenario_event(index: Int64) -> Action\n")
	fari.WriteString("    if index < 0i64 || index >= (action_count() as Int64) then\n")
	fari.WriteString("        return action_at(-1i32)\n")
	fari.WriteString("    end\n")
	fari.WriteString("    action_at(index as Int32)\n")
	fari.WriteString("end\n\n")

	fari.WriteString("export pure fn accepts(i: Int32, o: Observation) -> Bool\n")
	fari.WriteString("    match i\n")
	for i, st := range intent.Steps {
		ex := st.Expect
		fmt.Fprintf(&fari,
			"        %di32 -> o.owner == %s && o.chain == %s && o.focus == %s && o.sheets == %di32 && o.dimmed == %t && o.camera_moved == %t\n",
			i, fariString(ex.Owner), fariString(ex.Chain), fariString(ex.Focus), ex.Sheets, ex.Dimmed, ex.CameraMoved)
	}
	fari.WriteString("        _ -> false\n")
	fari.WriteString("    end\n")
	fari.WriteString("end\n\n")

	fari.WriteString("export pure fn oracle_examples() -> Bool\n")
	for i, st := range intent.Steps {
		ex := st.Expect
		fmt.Fprintf(&fari,
			"    let s%d: Observation = Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t }\n",
			i, fariString(ex.Owner), fariString(ex.Chain), fariString(ex.Focus), ex.Sheets, ex.Dimmed, ex.CameraMoved)
	}

	// Build positive and negative assertions from the actual steps without hardcoding.
	var checks []string
	for i := range intent.Steps {
		checks = append(checks, fmt.Sprintf("accepts(%di32, s%d)", i, i))
	}
	ex0 := intent.Steps[0].Expect
	altOwner := alternateToken(ex0.Owner, "A", "B")
	altChain := alternateToken(ex0.Chain, "A", "B")
	altFocus := alternateToken(ex0.Focus, "A", "B")
	altSheets := ex0.Sheets + 1
	if ex0.Sheets == math.MaxInt32 {
		altSheets = ex0.Sheets - 1
	}
	checks = append(checks,
		fmt.Sprintf("!accepts(0i32, Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t })",
			fariString(altOwner), fariString(ex0.Chain), fariString(ex0.Focus), ex0.Sheets, ex0.Dimmed, ex0.CameraMoved),
		fmt.Sprintf("!accepts(0i32, Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t })",
			fariString(ex0.Owner), fariString(altChain), fariString(ex0.Focus), ex0.Sheets, ex0.Dimmed, ex0.CameraMoved),
		fmt.Sprintf("!accepts(0i32, Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t })",
			fariString(ex0.Owner), fariString(ex0.Chain), fariString(altFocus), ex0.Sheets, ex0.Dimmed, ex0.CameraMoved),
		fmt.Sprintf("!accepts(0i32, Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t })",
			fariString(ex0.Owner), fariString(ex0.Chain), fariString(ex0.Focus), altSheets, ex0.Dimmed, ex0.CameraMoved),
		fmt.Sprintf("!accepts(0i32, Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t })",
			fariString(ex0.Owner), fariString(ex0.Chain), fariString(ex0.Focus), ex0.Sheets, !ex0.Dimmed, ex0.CameraMoved),
		fmt.Sprintf("!accepts(0i32, Observation { owner: %s, chain: %s, focus: %s, sheets: %di32, dimmed: %t, camera_moved: %t })",
			fariString(ex0.Owner), fariString(ex0.Chain), fariString(ex0.Focus), ex0.Sheets, ex0.Dimmed, !ex0.CameraMoved),
		fmt.Sprintf("!accepts(%di32, s0)", len(intent.Steps)),
		"!accepts(-1i32, s0)",
	)

	fari.WriteString("    ")
	fari.WriteString(strings.Join(checks, " && "))
	fari.WriteString("\nend\n")

	var spec strings.Builder
	fmt.Fprintf(&spec, "scenario %s\n", intent.ID)
	spec.WriteString("    entry scenario_event\n")
	fmt.Fprintf(&spec, "    seed %d\n", seed)
	for i, st := range intent.Steps {
		fmt.Fprintf(&spec, "    event at %dms call %d\n", st.AtMs, i)
	}
	spec.WriteString("    assert approved_trace oracle_examples() == true \"every step matches its independent expected observation and rejects mutations\"\n")
	spec.WriteString("end\n")

	return EmittedFari{
		FariSource:      fari.String(),
		SpecSource:      spec.String(),
		CanonicalDigest: CanonicalDigest(intent),
	}, nil
}

// SemanticDiff returns a deterministic human-readable diff between two intents.
func SemanticDiff(before, after Intent) string {
	var diffs []string
	if before.Schema != after.Schema {
		diffs = append(diffs, fmt.Sprintf("schema: %q -> %q", before.Schema, after.Schema))
	}
	if before.ID != after.ID {
		diffs = append(diffs, fmt.Sprintf("id: %q -> %q", before.ID, after.ID))
	}
	if before.Revision != after.Revision {
		diffs = append(diffs, fmt.Sprintf("revision: %d -> %d", before.Revision, after.Revision))
	}
	if before.Scene != after.Scene {
		diffs = append(diffs, fmt.Sprintf("scene: %q -> %q", before.Scene, after.Scene))
	}
	if before.Clock != after.Clock {
		diffs = append(diffs, fmt.Sprintf("clock: %q -> %q", before.Clock, after.Clock))
	}
	if len(before.Steps) != len(after.Steps) {
		diffs = append(diffs, fmt.Sprintf("steps.len: %d -> %d", len(before.Steps), len(after.Steps)))
	}

	maxLen := len(before.Steps)
	if len(after.Steps) > maxLen {
		maxLen = len(after.Steps)
	}
	for i := 0; i < maxLen; i++ {
		if i >= len(before.Steps) {
			s := after.Steps[i]
			diffs = append(diffs, fmt.Sprintf("step[%d]: + at_ms=%d verb=%q target=%q expect=%+v", i, s.AtMs, s.Verb, s.Target, s.Expect))
			continue
		}
		if i >= len(after.Steps) {
			s := before.Steps[i]
			diffs = append(diffs, fmt.Sprintf("step[%d]: - at_ms=%d verb=%q target=%q expect=%+v", i, s.AtMs, s.Verb, s.Target, s.Expect))
			continue
		}
		b, a := before.Steps[i], after.Steps[i]
		if b != a {
			diffs = append(diffs, fmt.Sprintf("step[%d]: at_ms=%d->%d verb=%q->%q target=%q->%q expect=%+v->%+v",
				i, b.AtMs, a.AtMs, b.Verb, a.Verb, b.Target, a.Target, b.Expect, a.Expect))
		}
	}

	if len(diffs) == 0 {
		return "no semantic differences"
	}
	return strings.Join(diffs, "\n")
}

func fariString(s string) string {
	return `"` + s + `"`
}

func alternateToken(current, first, second string) string {
	if current == first {
		return second
	}
	return first
}
