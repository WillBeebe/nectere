package mcp

import (
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	_ "modernc.org/sqlite"
)

func TestDagSurgery_NexTaskResolve_SkipCancelSupersedeAndCascade(t *testing.T) {
	t.Parallel()
	h, coordConv := newMCPTestHarness(t), "conv-ds-resolve-coord"
	sid, convs := h.initWithMembers(t, coordConv, "DAG Surgery Resolve Swarm", "Test skip, cancel, supersede, and cascade via nex_task_resolve", nil, []map[string]any{
		{"name": "w1", "role": "worker", "brief": "Worker 1"},
		{"name": "w2", "role": "worker", "brief": "Worker 2"},
		{"name": "v1", "role": "verifier", "brief": "Verifier 1"},
	})

	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{
			"tasks": []map[string]any{
				{"name": "t_root", "purpose": "Root task to skip", "owned_paths": []string{"pkg/root.go"}, "witnesses": []string{"v1"}},
				{"name": "t_hard_child", "purpose": "Hard downstream child", "owned_paths": []string{"pkg/child.go"}, "witnesses": []string{"v1"}, "depends_on": []string{"t_root"}},
				{"name": "t_old", "purpose": "Old task to supersede", "owned_paths": []string{"pkg/old.go"}, "witnesses": []string{"v1"}},
				{"name": "t_new", "purpose": "Replacement task", "owned_paths": []string{"pkg/new.go"}, "witnesses": []string{"v1"}},
				{"name": "t_active", "purpose": "Active task holding shared path", "owned_paths": []string{"pkg/shared.go"}, "witnesses": []string{"v1"}},
				{"name": "t_contender", "purpose": "Waiting on shared path lease", "owned_paths": []string{"pkg/shared.go"}, "witnesses": []string{"v1"}},
				{"name": "t_batch_a", "purpose": "Batch skip A", "owned_paths": []string{"pkg/ba.go"}, "witnesses": []string{"v1"}},
				{"name": "t_batch_child", "purpose": "Batch child", "owned_paths": []string{"pkg/bc.go"}, "witnesses": []string{"v1"}, "depends_on": []string{"t_batch_a"}},
			},
		}},
		stepMCP{convs["w1"], "nex_task_claim", map[string]any{"task_name": "t_active"}},
	)

	// Contending claim fails while t_active holds write lease on pkg/shared.go.
	h.assertErr(t, convs["w2"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_contender"}, "lease conflict")

	// 1. Single nex_task_resolve(outcome="skip", cascade=true) skips t_root and auto-bypasses t_hard_child.
	h.mustText(t, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_root",
		"outcome":   "skip",
		"cascade":   true,
		"reason":    "Not needed after architecture review",
	}, "skipped", "signed lifecycle receipt")

	// 2. Single nex_task_resolve(outcome="supersede", superseded_by=["t_new"]).
	h.mustText(t, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":      sid,
		"task_name":     "t_old",
		"outcome":       "supersede",
		"superseded_by": []string{"t_new"},
		"reason":        "Replaced by t_new",
	}, "superseded", "t_new")

	// 3. Single nex_task_resolve(outcome="cancel") on active task releases path lease immediately.
	h.mustText(t, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_active",
		"outcome":   "cancel",
		"reason":    "Reallocating pkg/shared.go",
	}, "cancelled")

	// Contender can now claim immediately after cancel freed pkg/shared.go.
	h.mustCall(t, convs["w2"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_contender"})

	// 4. Batch nex_task_resolve with top-level cascade=true propagates to items.
	h.mustText(t, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id": sid,
		"cascade":  true,
		"reason":   "Batch trim obsolete lane",
		"tasks": []map[string]any{
			{"task_name": "t_batch_a", "outcome": "skip"},
		},
	}, "t_batch_a", "skipped")

	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok {
		t.Fatal("swarm not found")
	}
	if snap.Tasks["t_root"].Status != swarm.TaskStatusSkipped || snap.Tasks["t_root"].LifecycleReceipt == nil {
		t.Fatalf("expected t_root skipped with signed receipt: %+v", snap.Tasks["t_root"])
	}
	if snap.Tasks["t_hard_child"].Status != swarm.TaskStatusBypassed || snap.Tasks["t_hard_child"].BypassedByTask != "t_root" {
		t.Fatalf("expected t_hard_child bypassed by t_root: %+v", snap.Tasks["t_hard_child"])
	}
	if snap.Tasks["t_old"].Status != swarm.TaskStatusSuperseded || !slices.Equal(snap.Tasks["t_old"].SupersededBy, []string{"t_new"}) {
		t.Fatalf("expected t_old superseded by [t_new]: %+v", snap.Tasks["t_old"])
	}
	if snap.Tasks["t_active"].Status != swarm.TaskStatusCancelled || snap.Tasks["t_active"].LifecycleReceipt == nil {
		t.Fatalf("expected t_active cancelled with signed receipt: %+v", snap.Tasks["t_active"])
	}
	if snap.Tasks["t_batch_a"].Status != swarm.TaskStatusSkipped || snap.Tasks["t_batch_child"].Status != swarm.TaskStatusBypassed {
		t.Fatalf("expected batch cascade skip/bypass, got a=%s child=%s", snap.Tasks["t_batch_a"].Status, snap.Tasks["t_batch_child"].Status)
	}
}

func TestDagSurgery_OnSkipContinue_AndSwarmStatusEffectiveStatsOrphanHints(t *testing.T) {
	t.Parallel()
	h, coordConv := newMCPTestHarness(t), "conv-ds-status-coord"
	sid, convs := h.initWithMembers(t, coordConv, "Effective Stats & Orphan Hints Swarm", "Verify on_skip=continue, effective_stats, and orphan_hints", nil, []map[string]any{
		{"name": "w1", "role": "worker", "brief": "Worker"},
		{"name": "v1", "role": "verifier", "brief": "Verifier"},
	})

	// Declare tasks with on_skip="continue" soft dependency and overlapping orphan coverage.
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{
			"tasks": []map[string]any{
				{"name": "t_cover_a", "purpose": "Cover file A", "owned_paths": []string{"pkg/a.go"}, "witnesses": []string{"v1"}},
				{"name": "t_cover_b", "purpose": "Cover file B", "owned_paths": []string{"pkg/b.go"}, "witnesses": []string{"v1"}},
				{"name": "t_orphan", "purpose": "Legacy combined task", "owned_paths": []string{"pkg/a.go", "pkg/b.go"}, "witnesses": []string{"v1"}},
				{"name": "t_optional", "purpose": "Optional preflight", "owned_paths": []string{"pkg/opt.go"}, "witnesses": []string{"v1"}},
				{
					"name":        "t_soft_down",
					"purpose":     "Downstream with soft dep",
					"owned_paths": []string{"pkg/down.go"},
					"witnesses":   []string{"v1"},
					"depends_on": []map[string]any{
						{"task_name": "t_optional", "on_skip": "continue"},
					},
				},
			},
		}},
		// Complete and accept t_cover_a and t_cover_b so t_orphan's paths are 100% covered.
		stepMCP{convs["w1"], "nex_task_claim", map[string]any{"task_name": "t_cover_a"}},
		stepMCP{convs["w1"], "nex_work_report", map[string]any{"task_name": "t_cover_a", "content": "done A", "summary": "A done"}},
		stepMCP{convs["v1"], "nex_witness_review", map[string]any{"task_name": "t_cover_a", "dissent": false, "assessment": "verified A"}},
		stepMCP{coordConv, "nex_task_resolve", map[string]any{"task_name": "t_cover_a", "outcome": "accept", "reason": "ok"}},
		stepMCP{convs["w1"], "nex_task_claim", map[string]any{"task_name": "t_cover_b"}},
		stepMCP{convs["w1"], "nex_work_report", map[string]any{"task_name": "t_cover_b", "content": "done B", "summary": "B done"}},
		stepMCP{convs["v1"], "nex_witness_review", map[string]any{"task_name": "t_cover_b", "dissent": false, "assessment": "verified B"}},
		stepMCP{coordConv, "nex_task_resolve", map[string]any{"task_name": "t_cover_b", "outcome": "accept", "reason": "ok"}},
	)

	// Skip t_optional with cascade=true: t_soft_down MUST unlock (NOT bypass) because on_skip="continue"!
	h.mustCall(t, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_optional",
		"outcome":   "skip",
		"cascade":   true,
		"reason":    "Skip optional preflight",
	})

	snap, _ := h.Mgr.GetSwarm(sid)
	if snap.Tasks["t_soft_down"].Status != swarm.TaskStatusUnclaimed {
		t.Fatalf("expected t_soft_down unlocked to unclaimed on soft dep skip, got %s", snap.Tasks["t_soft_down"].Status)
	}

	// Verify nex_swarm_status attaches effective_stats and orphan_hints (both StructuredContent and Markdown text).
	stRes := h.mustText(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid},
		"Effective Progress", "Orphan Task Hints", "t_orphan", "t_cover_a", "t_cover_b")
	sc := stRes.StructuredContent.(map[string]any)
	eff, ok := sc["effective_stats"].(swarm.EffectiveTaskStats)
	if !ok {
		t.Fatalf("expected effective_stats in nex_swarm_status, got %T (%+v)", sc["effective_stats"], sc["effective_stats"])
	}
	if eff.TotalTasks != 5 || eff.Skipped != 1 || eff.EffectiveTotal != 4 || eff.Accepted != 2 || eff.IssueCount != 0 {
		t.Fatalf("unexpected effective_stats: %+v", eff)
	}
	hints, ok := sc["orphan_hints"].([]swarm.OrphanTaskHint)
	if !ok || len(hints) != 1 || hints[0].TaskName != "t_orphan" {
		t.Fatalf("expected 1 orphan_hint for t_orphan, got %#v", sc["orphan_hints"])
	}
}

func TestTaskMutate_SplitRewireUpdateHoldResume_AndGoalPlanVerified(t *testing.T) {
	t.Parallel()
	h, coordConv := newMCPTestHarness(t), "conv-ds-mutate-coord"
	sid, convs := h.initWithMembers(t, coordConv, "Task Mutate Swarm", "Verify nex_task_mutate actions and offline GoalPlanVerified", nil, []map[string]any{
		{"name": "w1", "role": "worker", "brief": "Worker"},
		{"name": "v1", "role": "verifier", "brief": "Verifier"},
		{"name": "v2", "role": "verifier", "brief": "Verifier 2"},
	})

	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{
			"tasks": []map[string]any{
				{"name": "t_mono", "purpose": "Monolith to split", "owned_paths": []string{"pkg/a.go", "pkg/b.go"}, "witnesses": []string{"v1"}},
				{"name": "t_after", "purpose": "Depends on t_mono", "owned_paths": []string{"pkg/c.go"}, "witnesses": []string{"v1"}, "depends_on": []string{"t_mono"}},
				{"name": "t_edit", "purpose": "Original purpose", "acceptance_criteria": "Original AC", "owned_paths": []string{"pkg/d.go"}, "witnesses": []string{"v1"}},
			},
		}},
		stepMCP{coordConv, "nex_accord_open", map[string]any{
			"gate_id": "g_route",
			"purpose": "Select route",
			"options": []map[string]any{{"id": "opt_a", "title": "A"}, {"id": "opt_b", "title": "B"}},
			"voters":  []string{"w1", "v1"},
		}},
	)

	// 1. split: decompose t_mono into t_part_a + t_part_b, auto-rewiring t_after to t_part_b.
	splitRes := h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":  sid,
		"action":    "split",
		"task_name": "t_mono",
		"reason":    "Parallelize monolith",
		"subtasks": []map[string]any{
			{"name": "t_part_a", "purpose": "Part A", "owned_paths": []string{"pkg/a.go"}, "witnesses": []string{"v1"}},
			{"name": "t_part_b", "purpose": "Part B", "owned_paths": []string{"pkg/b.go"}, "witnesses": []string{"v1"}, "depends_on": []string{"t_part_a"}},
		},
		"rewire_downstream": true,
	}, "Split task", "t_part_a", "t_part_b", "t_after")
	sr := splitRes.StructuredContent.(*swarm.SplitTaskResult)
	if sr.Superseded.Status != swarm.TaskStatusSuperseded || !slices.Equal(sr.RewiredDownstream, []string{"t_after"}) {
		t.Fatalf("unexpected SplitTaskResult: %+v", sr)
	}

	// 2. rewire: update t_after using gate_deps alias and on_skip="continue", then verify cycle detection fails closed.
	h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":  sid,
		"action":    "rewire",
		"task_name": "t_after",
		"depends_on": []map[string]any{
			{"task_name": "t_part_b", "on_skip": "continue"},
		},
		"gate_deps": []map[string]any{
			{"gate_id": "g_route", "required_phase": "decided", "option_id": "opt_a"},
		},
		"reason": "Add soft dep and accord gate",
	}, "Rewired task", "gates=1")

	h.assertErr(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":   sid,
		"action":     "rewire",
		"task_name":  "t_part_a",
		"depends_on": []string{"t_after"},
	}, "cycle")

	// Clear deps and gates on t_after with empty slices -> transitions directly to unclaimed.
	h.mustCall(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":   sid,
		"action":     "rewire",
		"task_name":  "t_after",
		"depends_on": []any{},
		"gate_deps":  []any{},
		"reason":     "Detach for direct claim",
	})
	snap, _ := h.Mgr.GetSwarm(sid)
	if snap.Tasks["t_after"].Status != swarm.TaskStatusUnclaimed {
		t.Fatalf("expected t_after unclaimed after clearing deps/gates, got %s", snap.Tasks["t_after"].Status)
	}

	// 3. update: modify owned_paths, read_paths, purpose, acceptance_criteria, witnesses alias, cost_tier, heavy_compute.
	updRes := h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":            sid,
		"action":              "update",
		"task_name":           "t_edit",
		"owned_paths":         []string{"pkg/d_v2.go"},
		"read_paths":          []string{"pkg/a.go"},
		"purpose":             "Refined purpose v2",
		"acceptance_criteria": "Refined AC v2",
		"witnesses":           []string{"v1", "v2"},
		"cost_tier":           "complex",
		"heavy_compute":       true,
		"reason":              "Tighten scope before claim",
	}, "Updated task", "spec_rev=1")
	updTask := updRes.StructuredContent.(*swarm.TaskRecord)
	if updTask.SpecRevision < 1 || updTask.Purpose != "Refined purpose v2" || !updTask.HeavyCompute || len(updTask.RequiredWitnesses) != 2 {
		t.Fatalf("unexpected updated task: %+v", updTask)
	}

	// 4. hold & resume (per-task): held task is skipped by next_ready claim and cannot be claimed directly.
	h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":  sid,
		"action":    "hold",
		"task_name": "t_edit",
		"reason":    "Await design confirmation",
	}, "waiting_hold")
	h.assertErr(t, convs["w1"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_edit"}, "hold")

	h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":  sid,
		"action":    "resume",
		"task_name": "t_edit",
	}, "unclaimed")

	// 5. hold & resume (swarm_wide): blocks claiming while paused, re-enables on resume.
	h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":   sid,
		"action":     "hold",
		"swarm_wide": true,
		"reason":     "Pause swarm briefly",
	}, "paused=true")
	h.assertErr(t, convs["w1"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_edit"}, "paused")

	h.mustText(t, coordConv, "nex_task_mutate", map[string]any{
		"swarm_id":   sid,
		"action":     "resume",
		"swarm_wide": true,
	}, "paused=false")
	h.mustCall(t, convs["w1"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_edit"})

	// 6. Non-coordinator worker is rejected fail-closed on nex_task_mutate.
	h.assertErr(t, convs["w1"], "nex_task_mutate", map[string]any{
		"swarm_id":  sid,
		"action":    "hold",
		"task_name": "t_after",
	}, "coordinator")

	// 7. Offline cryptographic proof verification: GoalPlanVerified and AllVerified (including TaskLifecycleReceipts) MUST pass!
	rep, err := h.Mgr.VerifySwarmProofs(sid, false)
	if err != nil {
		t.Fatalf("VerifySwarmProofs: %v", err)
	}
	if !rep.GoalPlanVerified || !rep.AllVerified {
		t.Fatalf("expected GoalPlanVerified=true and AllVerified=true after DAG surgery mutations, got %+v", rep)
	}
	hasLifecycleItem := false
	for _, it := range rep.Items {
		if it.Kind == "task_lifecycle" && it.Name == "t_mono" && it.Verified && strings.EqualFold(it.Outcome, swarm.TaskStatusSuperseded) {
			hasLifecycleItem = true
		}
	}
	if !hasLifecycleItem {
		t.Fatalf("expected verified task_lifecycle proof item for superseded t_mono, got %+v", rep.Items)
	}
}
