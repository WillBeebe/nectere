package mcp

import (
	"errors"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
)

func TestDispatchNormalize_FariCoercionValidationAndPreservation(t *testing.T) {
	rawText := "  Change \u0394 to 250?  \n"
	rawTokens := []any{float64(0), float64(65535)}
	args := map[string]any{
		"SwarmID":  "  swm-fari-1 ",
		"Action":   " send ",
		"Peer":     " @w1 ",
		"AfterSeq": "42",
		"Limit":    "10",
		"text":     rawText,
		"tokens":   rawTokens,
	}
	notes, err := normalizeToolArgs("nex_fari", args)
	if err != nil {
		t.Fatalf("unexpected error normalizing valid nex_fari: %v", err)
	}
	if len(notes) == 0 {
		t.Fatalf("expected coercion/case notes for nex_fari")
	}
	if args["swarm_id"] != "swm-fari-1" || args["action"] != "send" || args["peer"] != "@w1" {
		t.Fatalf("expected identifier trimming on non-signed fields, got %+v", args)
	}
	if args["after_seq"] != int64(42) || args["limit"] != int64(10) {
		t.Fatalf("expected string integers coerced to int64, got after_seq=%#v limit=%#v", args["after_seq"], args["limit"])
	}
	if args["text"] != rawText {
		t.Fatalf("signed text was mutated/trimmed: got %q want %q", args["text"], rawText)
	}
	gotTokens, ok := args["tokens"].([]any)
	if !ok || len(gotTokens) != 2 {
		t.Fatalf("unexpected tokens slice: %#v", args["tokens"])
	}
	if _, ok := gotTokens[0].(float64); !ok {
		t.Fatalf("token[0] float64 type mutated to %T", gotTokens[0])
	}
	if _, ok := gotTokens[1].(float64); !ok {
		t.Fatalf("token[1] float64 type mutated to %T", gotTokens[1])
	}

	// Typed Go integer slices preserve their exact concrete slice type.
	uintArgs := map[string]any{"swarm_id": "swm-fari-1", "tokens": []uint16{1, 42}}
	if _, err := normalizeToolArgs("nex_fari", uintArgs); err != nil {
		t.Fatalf("unexpected error for []uint16 tokens: %v", err)
	}
	if _, ok := uintArgs["tokens"].([]uint16); !ok {
		t.Fatalf("expected []uint16 slice type preserved, got %T", uintArgs["tokens"])
	}

	// Unknown key rejected with Levenshtein hint.
	badKeyArgs := map[string]any{"swarm_id": "swm-fari-1", "acton": "inbox"}
	if _, err := normalizeToolArgs("nex_fari", badKeyArgs); err == nil || !strings.Contains(err.Error(), `did you mean "action"?`) {
		t.Fatalf("expected unknown key hint for nex_fari acton->action, got: %v", err)
	}

	// Non-string text must not be coerced to string.
	for _, badText := range []any{42, []any{"hello"}} {
		_, err := normalizeToolArgs("nex_fari", map[string]any{"swarm_id": "swm-fari-1", "text": badText})
		var ce *ArgCoercionError
		if !errors.As(err, &ce) || !strings.Contains(err.Error(), ".text") {
			t.Fatalf("expected strict .text rejection for %#v, got %v", badText, err)
		}
	}

	// Malformed or out-of-range tokens must fail with "tokens" in error.
	for _, badToks := range []any{
		"[1]",
		[]any{"1"},
		[]any{false},
		[]any{1.5},
		[]any{nil},
		[]int{-1},
		[]int{65536},
	} {
		_, err := normalizeToolArgs("nex_fari", map[string]any{"swarm_id": "swm-fari-1", "tokens": badToks})
		if err == nil || !strings.Contains(err.Error(), "tokens") {
			t.Fatalf("expected tokens error for %#v, got %v", badToks, err)
		}
	}

	// Missing swarm_id still returns required error.
	if _, err := normalizeToolArgs("nex_fari", map[string]any{"action": "inbox"}); err == nil || !strings.Contains(err.Error(), "requires swarm_id") {
		t.Fatalf("expected missing swarm_id error, got %v", err)
	}
}

func TestDispatchNormalize_CodexCoercionValidationAndPreservation(t *testing.T) {
	rawVal := " " + strings.Repeat("π", 12) + "\n"
	args := map[string]any{
		"swarm_id": "  swm-codex-1  ",
		"action":   " put ",
		"session":  "  sess-1 ",
		"value":    rawVal,
	}
	if _, err := normalizeToolArgs("nex_codex", args); err != nil {
		t.Fatalf("unexpected error normalizing valid nex_codex: %v", err)
	}
	if args["swarm_id"] != "swm-codex-1" || args["action"] != "put" || args["session"] != "sess-1" {
		t.Fatalf("expected identifier trimming on nex_codex metadata keys, got %+v", args)
	}
	if args["value"] != rawVal {
		t.Fatalf("signed value was trimmed/mutated: got %q want %q", args["value"], rawVal)
	}

	// Non-string value rejected with UTF-8 hint instead of numeric/scalar coercion.
	for _, badVal := range []any{42, []any{"private"}} {
		_, err := normalizeToolArgs("nex_codex", map[string]any{"swarm_id": "swm-codex-1", "value": badVal})
		if err == nil || !strings.Contains(err.Error(), "UTF-8") {
			t.Fatalf("expected UTF-8 error for non-string nex_codex.value %#v, got %v", badVal, err)
		}
	}

	// Unknown key rejected with Levenshtein hint.
	if _, err := normalizeToolArgs("nex_codex", map[string]any{"swarm_id": "swm-codex-1", "writr": "@w1"}); err == nil || !strings.Contains(err.Error(), `did you mean "writer"?`) {
		t.Fatalf("expected writer Levenshtein hint on nex_codex, got %v", err)
	}

	// Missing swarm_id returns required error.
	if _, err := normalizeToolArgs("nex_codex", map[string]any{"action": "status"}); err == nil || !strings.Contains(err.Error(), "requires swarm_id") {
		t.Fatalf("expected missing swarm_id error, got %v", err)
	}
}

func TestSchemaArrayContainerKeys_DerivedFromToolDefinitions(t *testing.T) {
	got := schemaArrayContainerKeys()
	if !sort.StringsAreSorted(got) {
		t.Fatalf("schemaArrayContainerKeys must be sorted: %v", got)
	}
	wantSet := make(map[string]struct{})
	for _, def := range ToolDefinitions() {
		collectArrayPropertyKeys(def.InputSchema, wantSet)
	}
	want := make([]string, 0, len(wantSet))
	for k := range wantSet {
		want = append(want, k)
	}
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("schemaArrayContainerKeys mismatch:\ngot:  %v\nwant: %v", got, want)
	}
	for _, expected := range []string{"tasks", "subtasks", "members", "pools", "reviews", "claims", "depends_on", "gate_dependencies", "options", "delivery_targets", "swaps", "writers"} {
		if !slices.Contains(got, expected) {
			t.Fatalf("expected array key %q derived from ToolDefinitions()", expected)
		}
	}
}

func TestDispatchNormalize_AliasAndCrossToolCompatibility(t *testing.T) {
	// nex_task_create description aliases/drops cleanly into purpose.
	argsCreate := map[string]any{
		"swarm_id":    "swm-1",
		"name":        "t1",
		"purpose":     "Occupy slot",
		"description": "redundant description",
	}
	if _, err := normalizeToolArgs("nex_task_create", argsCreate); err != nil {
		t.Fatalf("unexpected error normalizing nex_task_create description: %v", err)
	}
	if _, hasDesc := argsCreate["description"]; hasDesc || argsCreate["purpose"] != "Occupy slot" {
		t.Fatalf("expected redundant description folded cleanly, got %+v", argsCreate)
	}

	// nex_compute allows top-level swarm_id (passed by routing/executor tests).
	argsCompute := map[string]any{"swarm_id": "swm-1", "action": "paired"}
	if _, err := normalizeToolArgs("nex_compute", argsCompute); err != nil {
		t.Fatalf("unexpected error for nex_compute swarm_id: %v", err)
	}
}
