package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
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

func TestSignedWireIngress_ExecuteRawAndFailClosedMap(t *testing.T) {
	t.Parallel()
	accordID := nex.Hash("accord-signed-ingress")
	specDigest := nex.Hash("spec-signed-ingress")
	freezeDigest := nex.Hash("freeze-signed-ingress")
	aggDigest := nex.Hash("agg-signed-ingress")

	validPartial := fmt.Sprintf(`{
		"accord_id": %q,
		"spec_digest": %q,
		"freeze_commitment_digest": %q,
		"aggregate_digest": %q,
		"authority_index": 1,
		"authority_actor": "auth-1",
		"created_at": 1700000001,
		"options": [],
		"signature": "AAECAw=="
	}`, accordID, specDigest, freezeDigest, aggDigest)

	validStreaming := `{
		"task_id": "task-stream-1",
		"generation": 2,
		"worker_id": "worker-1",
		"checkpoints": [{"task_id": "task-stream-1", "generation": 2, "seq": 1, "prev_checkpoint_hash": "0000000000000000000000000000000000000000000000000000000000000000", "chunk_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "chunk_bytes": "c29tZS1wYXlsb2Fk", "summary": "chunk 1", "timestamp_utc": "2026-12-20T00:00:00Z", "worker_id": "worker-1", "signature": "AAECAw=="}],
		"sealed": false
	}`
	_ = bytes.TrimSpace // keep bytes import active if trimmed below

	// 1. Direct Go map[string]any MUST fail closed on signed strict V3 fields (never remarshaled).
	for _, tc := range []struct {
		name string
		tool string
		key  string
	}{
		{"threshold_partial_map", "nex_accord_resolve", "threshold_partial"},
		{"threshold_public_bundle_map", "nex_accord_open", "threshold_public_bundle"},
		{"streaming_report_map", "nex_work_report", "streaming_report"},
		{"handoff_v3_map", "nex_accord_attest", "handoff_v3"},
		{"protocol_v3_map", "nex_accord_open", "protocol_v3"},
		{"accord_bundle_map", "nex_accord_resolve", "accord_bundle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := map[string]any{
				"swarm_id": "swm-test",
				tc.key:     map[string]any{"threshold": 2},
			}
			_, err := normalizeToolArgs(tc.tool, args)
			if err == nil || !strings.Contains(err.Error(), "requires byte-preserving raw JSON") {
				t.Fatalf("expected fail-closed raw JSON requirement for %s map[string]any, got err=%v", tc.key, err)
			}
		})
	}

	// 2. ExecuteRaw preserves json.RawMessage and rejects duplicate keys, >2^53 ints, BOM, unknown fields, and dotted/case collisions.
	for _, tc := range []struct {
		name    string
		tool    string
		rawArgs map[string]json.RawMessage
		wantErr string
	}{
		{
			name: "duplicate_key_threshold_partial",
			tool: "nex_accord_resolve",
			rawArgs: map[string]json.RawMessage{
				"swarm_id":          json.RawMessage(`"swm-1"`),
				"gate_id":           json.RawMessage(`"g1"`),
				"threshold_partial": json.RawMessage(fmt.Sprintf(`{"accord_id":%q,"accord_id":%q}`, accordID, accordID)),
			},
			wantErr: "duplicate",
		},
		{
			name: "unsafe_int_over_2_pow_53",
			tool: "nex_accord_resolve",
			rawArgs: map[string]json.RawMessage{
				"swarm_id":          json.RawMessage(`"swm-1"`),
				"gate_id":           json.RawMessage(`"g1"`),
				"threshold_partial": json.RawMessage(fmt.Sprintf(`{"accord_id":%q,"spec_digest":%q,"freeze_commitment_digest":%q,"aggregate_digest":%q,"authority_index":1,"authority_actor":"a1","created_at":9007199254740993,"options":[],"signature":"AAEC"}`, accordID, specDigest, freezeDigest, aggDigest)),
			},
			wantErr: "2^53",
		},
		{
			name: "unknown_field_streaming_report",
			tool: "nex_work_report",
			rawArgs: map[string]json.RawMessage{
				"swarm_id":         json.RawMessage(`"swm-1"`),
				"task_name":        json.RawMessage(`"t1"`),
				"content":          json.RawMessage(`"ok"`),
				"streaming_report": json.RawMessage(`{"task_id":"t1","generation":1,"worker_id":"w1","checkpoints":[],"sealed":false,"bogus_extra":1}`),
			},
			wantErr: "unknown",
		},
		{
			name: "bom_prefix_threshold_public_bundle",
			tool: "nex_accord_open",
			rawArgs: map[string]json.RawMessage{
				"swarm_id":                json.RawMessage(`"swm-1"`),
				"gate_id":                 json.RawMessage(`"g1"`),
				"threshold_public_bundle": append([]byte{0xef, 0xbb, 0xbf}, []byte(`{"threshold":2,"total":3}`)...),
			},
			wantErr: "invalid",
		},
		{
			name: "case_variant_collision_threshold_partial",
			tool: "nex_accord_resolve",
			rawArgs: map[string]json.RawMessage{
				"threshold_partial": json.RawMessage(validPartial),
				"ThresholdPartial":  json.RawMessage(validPartial),
			},
			wantErr: "conflicting argument keys",
		},
		{
			name: "dotted_path_mutation_signed_field",
			tool: "nex_accord_resolve",
			rawArgs: map[string]json.RawMessage{
				"threshold_partial.authority_index": json.RawMessage(`2`),
			},
			wantErr: "dotted path",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &Executor{AllowUnverified: true}
			res := exec.ExecuteRaw(context.Background(), tc.tool, tc.rawArgs)
			if !res.IsError {
				t.Fatalf("expected ExecuteRaw failure for %s, succeeded: %+v", tc.name, res)
			}
			gotTxt := strings.ToLower(firstTextBlock(res.Content))
			if tc.wantErr != "" && !strings.Contains(gotTxt, strings.ToLower(tc.wantErr)) {
				t.Fatalf("ExecuteRaw error = %q, want substring %q", gotTxt, tc.wantErr)
			}
		})
	}

	// 3. Valid raw JSON payloads decode cleanly into concrete V3 structs via decodeRawMCPArgs + normalizeToolArgs,
	// and non-signed integers preserve exact json.Number tokens (including intArg support).
	rawStatusDecoded, err := decodeRawMCPArgs(map[string]json.RawMessage{
		"swarm_id":  json.RawMessage(`"swm-1"`),
		"after_seq": json.RawMessage(`3`),
	})
	if err != nil {
		t.Fatalf("decodeRawMCPArgs(status): %v", err)
	}
	if num, ok := rawStatusDecoded["after_seq"].(json.Number); !ok || num.String() != "3" || intArg(rawStatusDecoded, "after_seq") != 3 {
		t.Fatalf("expected exact json.Number(3) and intArg==3, got %#v", rawStatusDecoded["after_seq"])
	}
	if _, err := normalizeToolArgs("nex_swarm_status", rawStatusDecoded); err != nil {
		t.Fatalf("normalizeToolArgs(nex_swarm_status): %v", err)
	}

	rawDecoded, err := decodeRawMCPArgs(map[string]json.RawMessage{
		"swarm_id":          json.RawMessage(`"swm-1"`),
		"gate_id":           json.RawMessage(`"g1"`),
		"threshold_partial": json.RawMessage(validPartial),
	})
	if err != nil {
		t.Fatalf("decodeRawMCPArgs(validPartial): %v", err)
	}
	if _, ok := rawDecoded["threshold_partial"].(json.RawMessage); !ok {
		t.Fatalf("expected json.RawMessage preserved before normalizeToolArgs, got %T", rawDecoded["threshold_partial"])
	}
	if _, err := normalizeToolArgs("nex_accord_resolve", rawDecoded); err != nil {
		t.Fatalf("normalizeToolArgs(valid threshold_partial json.RawMessage): %v", err)
	}
	if gotPartial, ok := rawDecoded["threshold_partial"].(nex.TwoPhaseThresholdPartialDecryption); !ok || gotPartial.AccordID != accordID || gotPartial.AuthorityIndex != 1 {
		t.Fatalf("expected decoded nex.TwoPhaseThresholdPartialDecryption, got %T (%+v)", rawDecoded["threshold_partial"], rawDecoded["threshold_partial"])
	}

	rawStreamDecoded, err := decodeRawMCPArgs(map[string]json.RawMessage{
		"swarm_id":         json.RawMessage(`"swm-1"`),
		"task_name":        json.RawMessage(`"t1"`),
		"content":          json.RawMessage(`"delivered"`),
		"streaming_report": json.RawMessage(validStreaming),
	})
	if err != nil {
		t.Fatalf("decodeRawMCPArgs(validStreaming): %v", err)
	}
	if _, err := normalizeToolArgs("nex_work_report", rawStreamDecoded); err != nil {
		t.Fatalf("normalizeToolArgs(valid streaming_report json.RawMessage): %v", err)
	}
	if gotSR, ok := rawStreamDecoded["streaming_report"].(*nex.StreamingWorkReport); !ok || gotSR == nil || gotSR.TaskID != "task-stream-1" || gotSR.Generation != 2 {
		t.Fatalf("expected decoded *nex.StreamingWorkReport, got %T (%+v)", rawStreamDecoded["streaming_report"], rawStreamDecoded["streaming_report"])
	}

	// Concrete struct pointers remain valid and untouched by coerceOneOfTracked/coerceObjectTracked.
	rawWithBundlePtr := map[string]any{
		"swarm_id": "swm-1",
		"gate_id":  "g_thresh",
		"purpose":  "Test concrete struct ptr",
		"voters":   []string{"v1"},
		"threshold_public_bundle": &swarm.ThresholdPublicBundle{
			Threshold: 2,
			Total:     3,
		},
	}
	if _, err := normalizeToolArgs("nex_accord_open", rawWithBundlePtr); err != nil {
		t.Fatalf("expected *swarm.ThresholdPublicBundle to pass normalizeToolArgs+coerceToolArgs, got %v", err)
	}

	// Legacy sealed_paillier is rejected fail-closed in V3 dispatchers.
	execOnly := &Executor{AllowUnverified: true}
	if _, _, err := execOnly.dispatchAccordOpen("swm-1", "coord", map[string]any{"privacy": "sealed_paillier"}); err == nil || !strings.Contains(err.Error(), "retired") {
		t.Fatalf("expected sealed_paillier dispatchAccordOpen rejection, got %v", err)
	}
	if _, _, err := execOnly.dispatchAccordPromote(context.Background(), "swm-1", "coord", map[string]any{"privacy": "sealed_paillier"}); err == nil || !strings.Contains(err.Error(), "retired") {
		t.Fatalf("expected sealed_paillier dispatchAccordPromote rejection, got %v", err)
	}
}
