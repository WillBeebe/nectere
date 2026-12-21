package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func vhFirstText(res CallResult) string {
	for _, b := range res.Content {
		if b.Type == "text" {
			return b.Text
		}
	}
	return ""
}

func TestValidationError_MCPStructuredHintsAndRemediationText(t *testing.T) {
	t.Parallel()

	// 1. Direct unit check of applyValidationErrorMetadata with a wrapped *nex.ValidationError.
	wrappedErr := fmt.Errorf("spec rejected: %w", &nex.ValidationError{
		Sentinel: nex.ErrProtocolV3Spec,
		Field:    "stages[0].max_speculative_attempts",
		Actual:   99,
		Limit:    8,
		Reason:   "exceeds max speculative attempts per stage",
		Hint:     "set max_speculative_attempts between 0 and 8",
	})

	res := errResult(wrappedErr)
	res.StructuredContent = &swarm.ResolveBatchResult{Errors: []string{"item1"}}
	applyValidationErrorMetadata(&res, wrappedErr)

	scMap, ok := res.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected merged map[string]any StructuredContent, got %T", res.StructuredContent)
	}
	veAny, exists := scMap["validation_error"]
	if !exists {
		t.Fatalf("missing StructuredContent['validation_error']: %#v", scMap)
	}
	veMap, ok := veAny.(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any for validation_error, got %T", veAny)
	}
	if veMap["sentinel"] != nex.ErrProtocolV3Spec.Error() {
		t.Fatalf("sentinel = %v, want %q", veMap["sentinel"], nex.ErrProtocolV3Spec.Error())
	}
	if veMap["field"] != "stages[0].max_speculative_attempts" {
		t.Fatalf("field = %v", veMap["field"])
	}
	if veMap["actual"] != int64(99) || veMap["limit"] != int64(8) {
		t.Fatalf("bounds = actual=%v limit=%v", veMap["actual"], veMap["limit"])
	}
	if veMap["reason"] != "exceeds max speculative attempts per stage" {
		t.Fatalf("reason = %v", veMap["reason"])
	}
	if veMap["hint"] != "set max_speculative_attempts between 0 and 8" {
		t.Fatalf("hint = %v", veMap["hint"])
	}
	text := vhFirstText(res)
	if !strings.Contains(text, "Remediation hint: set max_speculative_attempts between 0 and 8") {
		t.Fatalf("error text missing remediation hint suffix: %q", text)
	}

	// Idempotent call does not duplicate the remediation hint line.
	applyValidationErrorMetadata(&res, wrappedErr)
	if strings.Count(vhFirstText(res), "Remediation hint: ") != 1 {
		t.Fatalf("expected single Remediation hint line, got %q", vhFirstText(res))
	}

	// 2. Wire-format JSON marshaling preserves StructuredContent['validation_error'].
	wireBytes, mErr := json.Marshal(res)
	if mErr != nil {
		t.Fatalf("json.Marshal CallResult: %v", mErr)
	}
	var wireObj map[string]any
	if err := json.Unmarshal(wireBytes, &wireObj); err != nil {
		t.Fatalf("json.Unmarshal CallResult: %v", err)
	}
	wireSC, _ := wireObj["structuredContent"].(map[string]any)
	if wireSC == nil || wireSC["validation_error"] == nil {
		t.Fatalf("wire JSON missing structuredContent.validation_error: %s", string(wireBytes))
	}

	// Non-ValidationError errors leave StructuredContent untouched.
	plain := errResult(errors.New("plain failure"))
	applyValidationErrorMetadata(&plain, errors.New("plain failure"))
	if plain.StructuredContent != nil {
		t.Fatalf("expected nil StructuredContent for non-ValidationError, got %#v", plain.StructuredContent)
	}

	// 3. Live Executor.Execute end-to-end returning a genuine nexum/v3 *nex.ValidationError
	// (nex_witness_review on a v3 task with oversized assessment triggers nex.SignGradedReview ValidationError).
	h, coordConv := newMCPTestHarness(t), "conv-val-coord"
	sid, convs := h.initWithMembers(t, coordConv, "Validation Hint Swarm", "Live ValidationError surface test", map[string]any{
		"protocol_version": 3,
	}, []map[string]any{
		{"name": "w1", "role": "worker", "brief": "Worker 1"},
		{"name": "v1", "role": "verifier", "brief": "Verifier 1"},
	})
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{
			"tasks": []map[string]any{{"name": "t_val", "purpose": "Validation test", "witnesses": []string{"v1"}}},
		}},
		stepMCP{convs["w1"], "nex_task_claim", map[string]any{"task_name": "t_val"}},
		stepMCP{convs["w1"], "nex_work_report", map[string]any{
			"swarm_id":  sid,
			"task_name": "t_val",
			"content":   "deliverable ready for v3 review validation",
			"summary":   "ready",
		}},
	)

	liveRes := h.call(convs["v1"], "nex_witness_review", map[string]any{
		"swarm_id":        sid,
		"task_name":       "t_val",
		"dissent":         false,
		"review_severity": "advisory",
		"review_score":    0.9,
		"assessment":      strings.Repeat("a", 20000),
	})
	if !liveRes.IsError {
		t.Fatalf("expected error from oversized v3 witness assessment")
	}
	liveMap, ok := liveRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected StructuredContent map on live ValidationError, got %T (%v)", liveRes.StructuredContent, vhFirstText(liveRes))
	}
	liveVE, ok := liveMap["validation_error"].(map[string]any)
	if !ok {
		t.Fatalf("expected validation_error sub-object on live error, got %#v (text=%q)", liveMap, vhFirstText(liveRes))
	}
	if liveVE["field"] == "" || liveVE["hint"] == "" {
		t.Fatalf("expected populated field & hint on live ValidationError, got %#v", liveVE)
	}
	if !strings.Contains(vhFirstText(liveRes), "Remediation hint: ") {
		t.Fatalf("expected remediation hint in live error text: %q", vhFirstText(liveRes))
	}
}
