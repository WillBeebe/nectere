package mcp

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNexScriptum_DirectAndLegacyBackwardCompat(t *testing.T) {
	const coord, task, relPath = "scriptum-direct-coord", "patch_task", "cfg.go"
	const base = "package cfg\n\nconst retries = 1\n"
	const updated = "package cfg\n\nconst retries = 3\n"

	dir := t.TempDir()
	t.Setenv(swarm.EnvScriptumRoot, dir)
	fullPath := filepath.Join(dir, relPath)
	if err := os.WriteFile(fullPath, []byte(base), 0o644); err != nil {
		t.Fatal(err)
	}

	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Dedicated Scriptum", "Verify nex_scriptum and legacy nex_workspace compat", map[string]any{"workspace_uris": []string{dir}}, []map[string]any{
		{"name": "owner", "role": "worker", "brief": "Edit cfg.go"},
		{"name": "reviewer", "role": "verifier", "brief": "Review cfg.go"},
	})
	owner, reviewer := convs["owner"], convs["reviewer"]

	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{
			"name":        task,
			"purpose":     "Increase retry count",
			"owned_paths": []string{relPath},
			"outputs":     []string{"patch", "scriptum"},
			"witnesses":   []string{"reviewer"},
		}},
		stepMCP{owner, "nex_task_claim", map[string]any{"task_name": task}},
	)

	// LocalMemberOnly & unverified caller guard on dedicated nex_scriptum.
	if !LocalMemberOnly("nex_scriptum", map[string]any{"action": "open"}) {
		t.Fatal("nex_scriptum must be LocalMemberOnly")
	}
	h.Exec.AllowUnverified = true
	if res := h.unverified(coord, "nex_scriptum", map[string]any{"swarm_id": sid, "task_name": task, "action": "read"}); !res.IsError || !strings.Contains(firstTextBlock(res.Content), "unverified") {
		t.Fatalf("expected unverified nex_scriptum rejected, got %+v", res)
	}
	h.Exec.AllowUnverified = false

	// Open via dedicated nex_scriptum with short action "open".
	opened := h.mustCall(t, coord, "nex_scriptum", map[string]any{
		"swarm_id":  sid,
		"task_name": task,
		"action":    "open",
		"path":      relPath,
	}).StructuredContent.(*swarm.ScriptumResponse)
	if opened.Draft == nil || opened.Draft.Revision == "" {
		t.Fatalf("expected open draft revision, got %+v", opened)
	}

	// Edit via dedicated nex_scriptum.
	off := strings.Index(base, "1")
	edited := h.mustCall(t, owner, "nex_scriptum", map[string]any{
		"swarm_id":  sid,
		"task_name": task,
		"action":    "edit",
		"revision":  opened.Draft.Revision,
		"offset":    off,
		"before":    "1",
		"after":     "3",
		"reason":    "bump retries to 3",
	}).StructuredContent.(*swarm.ScriptumResponse)
	if edited.Revision == "" || edited.Revision == opened.Draft.Revision {
		t.Fatalf("expected new revision after edit, got %+v", edited)
	}

	// Read via legacy nex_workspace(action="scriptum_read") backward-compatibility path.
	legacyRead := h.mustCall(t, owner, "nex_workspace", map[string]any{
		"swarm_id":  sid,
		"task_name": task,
		"action":    "scriptum_read",
	}).StructuredContent.(*swarm.ScriptumResponse)
	if legacyRead.Draft == nil || legacyRead.Draft.Revision != edited.Revision {
		t.Fatalf("legacy nex_workspace(scriptum_read) revision mismatch: %+v", legacyRead)
	}

	// Report via dedicated nex_scriptum (also accepting scriptum_report alias).
	h.mustCall(t, owner, "nex_scriptum", map[string]any{
		"swarm_id":  sid,
		"task_name": task,
		"action":    "scriptum_report",
		"revision":  edited.Revision,
	})
	h.mustCall(t, reviewer, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  task,
		"dissent":    false,
		"assessment": "verified retries=3",
	})
	h.mustCall(t, coord, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": task,
		"outcome":   "accept",
		"reason":    "approved",
	})

	// Apply via dedicated nex_scriptum.
	h.mustCall(t, coord, "nex_scriptum", map[string]any{
		"swarm_id":  sid,
		"task_name": task,
		"action":    "apply",
		"revision":  edited.Revision,
	})
	gotBytes, err := os.ReadFile(fullPath)
	if err != nil || string(gotBytes) != updated {
		t.Fatalf("applied file = %q (err=%v), want %q", string(gotBytes), err, updated)
	}
}

func TestNexTaskClaim_IncludeUpstreamArtifacts(t *testing.T) {
	t.Parallel()

	h := newMCPTestHarness(t)
	coord := "conv-upstream-coord"
	sid, convs := h.initWithMembers(t, coord, "Upstream Artifacts Claim", "Verify include_upstream_artifacts on nex_task_claim", nil, []map[string]any{
		{"name": "w1", "role": "worker", "brief": "Execute tasks"},
		{"name": "v1", "role": "verifier", "brief": "Verify tasks"},
	})
	w1, v1 := convs["w1"], convs["v1"]

	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid,
		"tasks": []any{
			map[string]any{"name": "t_up", "purpose": "Produce spec", "witnesses": []string{"v1"}},
			map[string]any{"name": "t_down_single", "purpose": "Consume spec single", "depends_on": []string{"t_up"}, "witnesses": []string{"v1"}},
			map[string]any{"name": "t_down_next", "purpose": "Consume spec next_ready", "depends_on": []string{"t_up"}, "witnesses": []string{"v1"}},
			map[string]any{"name": "t_down_batch", "purpose": "Consume spec batch", "depends_on": []string{"t_up"}, "witnesses": []string{"v1"}},
			map[string]any{"name": "t_no_deps", "purpose": "No dependencies", "witnesses": []string{"v1"}},
		},
	})

	// Complete & accept t_up so downstream tasks unlock with pinned upstream digest.
	const upstreamPayload = "# Verified Upstream Spec\nAPI_VERSION=v2\n"
	h.mustCall(t, w1, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_up"})
	h.mustCall(t, w1, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_up",
		"content":   upstreamPayload,
		"summary":   "spec ready",
	})
	h.mustCall(t, v1, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  "t_up",
		"dissent":    false,
		"assessment": "spec verified",
	})
	h.mustCall(t, coord, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_up",
		"outcome":   "accept",
		"reason":    "done",
	})

	// 1. Default (include_upstream_artifacts omitted) preserves concrete *swarm.TaskRecord.
	plainClaim := h.mustCall(t, w1, "nex_task_claim", map[string]any{
		"swarm_id":          sid,
		"task_name":         "t_no_deps",
		"allow_multi_lease": true,
	})
	if _, ok := plainClaim.StructuredContent.(*swarm.TaskRecord); !ok {
		t.Fatalf("expected concrete *swarm.TaskRecord when include_upstream_artifacts omitted, got %T", plainClaim.StructuredContent)
	}

	// 2. Single claim with include_upstream_artifacts=true attaches verified upstream artifact.
	singleClaim := h.mustCall(t, w1, "nex_task_claim", map[string]any{
		"swarm_id":                   sid,
		"task_name":                  "t_down_single",
		"allow_multi_lease":          true,
		"include_upstream_artifacts": true,
	})
	scMap, ok := singleClaim.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent with include_upstream_artifacts=true, got %T", singleClaim.StructuredContent)
	}
	items, ok := scMap["upstream_artifacts"].([]ArtifactReadItem)
	if !ok || len(items) != 1 || items[0].TaskName != "t_up" || items[0].Content != upstreamPayload || items[0].Digest == "" {
		t.Fatalf("unexpected single-claim upstream_artifacts: %+v", scMap["upstream_artifacts"])
	}
	if !strings.Contains(firstTextBlock(singleClaim.Content), "API_VERSION=v2") {
		t.Fatalf("expected upstream artifact payload in claim text:\n%s", firstTextBlock(singleClaim.Content))
	}

	// 3. next_ready=true with include_upstream_artifacts=true attaches verified upstream artifact.
	nextClaim := h.mustCall(t, w1, "nex_task_claim", map[string]any{
		"swarm_id":                   sid,
		"next_ready":                 true,
		"task_prefix":                "t_down_next",
		"allow_multi_lease":          true,
		"include_upstream_artifacts": true,
	})
	nextMap, ok := nextClaim.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent on next_ready with include_upstream_artifacts=true, got %T", nextClaim.StructuredContent)
	}
	nextItems, ok := nextMap["upstream_artifacts"].([]ArtifactReadItem)
	if !ok || len(nextItems) != 1 || nextItems[0].Content != upstreamPayload {
		t.Fatalf("unexpected next_ready upstream_artifacts: %+v", nextMap["upstream_artifacts"])
	}

	// 4. Batch claims[] with include_upstream_artifacts=true attaches per-task upstream artifacts.
	batchClaim := h.mustCall(t, w1, "nex_task_claim", map[string]any{
		"swarm_id":                   sid,
		"allow_multi_lease":          true,
		"include_upstream_artifacts": true,
		"claims": []any{
			map[string]any{"task_name": "t_down_batch"},
		},
	})
	batchMap, ok := batchClaim.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent on batch claims with include_upstream_artifacts=true, got %T", batchClaim.StructuredContent)
	}
	byTask, ok := batchMap["upstream_artifacts"].(map[string][]ArtifactReadItem)
	if !ok || len(byTask["t_down_batch"]) != 1 || byTask["t_down_batch"][0].Content != upstreamPayload {
		t.Fatalf("unexpected batch upstream_artifacts: %+v", batchMap["upstream_artifacts"])
	}
}

func TestMCPRecoveryError_StructuredClassification(t *testing.T) {
	t.Parallel()

	// 1. Direct *MCPRecoveryError preserves fields and Unwrap().
	cause := errors.New("root failure")
	custom := &MCPRecoveryError{
		Code:            "custom_retry",
		Tool:            "nex_task_claim",
		Message:         "try again",
		Retryable:       true,
		SuggestedAction: "retry later",
		NextTool:        "nex_wait",
		Cause:           cause,
	}
	if !errors.Is(custom, cause) || custom.Error() != "try again" {
		t.Fatalf("MCPRecoveryError Error/Unwrap broken: %v", custom)
	}
	if got := ClassifyMCPRecoveryError("nex_task_claim", nil, custom); got.Code != "custom_retry" || got.NextTool != "nex_wait" {
		t.Fatalf("ClassifyMCPRecoveryError did not preserve custom error: %+v", got)
	}

	// 2. *nex.ValidationError classifies as validation_error with hint.
	valErr := &nex.ValidationError{Field: "title", Reason: "empty", Hint: "provide a non-empty title"}
	if got := ClassifyMCPRecoveryError("nex_swarm_init", nil, valErr); got.Code != "validation_error" || !got.Retryable || got.SuggestedAction != "provide a non-empty title" {
		t.Fatalf("unexpected ValidationError recovery: %+v", got)
	}

	// 3. End-to-end Executor.Execute error paths populate StructuredContent["recovery"].
	h := newMCPTestHarness(t)
	coord := "conv-rec-coord"
	sid, convs := h.initWithMembers(t, coord, "Recovery Test", "Test MCPRecoveryError across error paths", nil, []map[string]any{
		{"name": "w1", "role": "worker", "brief": "worker"},
		{"name": "w2", "role": "worker", "brief": "worker 2"},
	})

	getRecovery := func(res CallResult) *MCPRecoveryError {
		t.Helper()
		if !res.IsError {
			t.Fatalf("expected error result, got success: %+v", res)
		}
		sc, ok := res.StructuredContent.(map[string]any)
		if !ok {
			t.Fatalf("expected StructuredContent map, got %T (%+v)", res.StructuredContent, res.StructuredContent)
		}
		rec, ok := sc["recovery"].(*MCPRecoveryError)
		if !ok || rec == nil {
			t.Fatalf("missing *MCPRecoveryError in StructuredContent: %#v", sc)
		}
		return rec
	}

	// 3a. Unverified auth failure -> auth_required.
	unvRes := h.Exec.Execute(context.Background(), "nex_task_create", map[string]any{"swarm_id": sid, "name": "t1", "purpose": "p"})
	if rec := getRecovery(unvRes); rec.Code != "auth_required" || rec.Retryable {
		t.Fatalf("expected auth_required non-retryable, got %+v", rec)
	}

	// 3b. Schema coercion failure -> invalid_arguments (preserves schema_hints).
	coerceRes := h.call(coord, "nex_task_create", map[string]any{"swarm_id": sid, "name": "t1", "purpose": "p", "read_only": "not-a-bool"})
	recCoerce := getRecovery(coerceRes)
	if recCoerce.Code != "invalid_arguments" || !recCoerce.Retryable {
		t.Fatalf("expected invalid_arguments retryable, got %+v", recCoerce)
	}
	if coerceRes.StructuredContent.(map[string]any)["schema_hints"] == nil {
		t.Fatalf("expected schema_hints preserved alongside recovery")
	}

	// 3c. Unknown tool -> unknown_tool.
	unkRes := h.call(coord, "nex_does_not_exist", map[string]any{"swarm_id": sid})
	if rec := getRecovery(unkRes); rec.Code != "unknown_tool" || rec.Retryable {
		t.Fatalf("expected unknown_tool non-retryable, got %+v", rec)
	}

	// 3d. Double-claim lease conflict -> lease_conflict + next_tool=nex_wait.
	h.mustCall(t, coord, "nex_task_create", map[string]any{"swarm_id": sid, "name": "t_busy", "purpose": "busy task"})
	h.mustCall(t, convs["w1"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_busy"})
	conflictRes := h.call(convs["w2"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_busy"})
	if rec := getRecovery(conflictRes); rec.Code != "lease_conflict" || !rec.Retryable || rec.NextTool != "nex_wait" {
		t.Fatalf("expected lease_conflict retryable with next_tool=nex_wait, got %+v", rec)
	}
}
