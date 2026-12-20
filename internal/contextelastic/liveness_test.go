package contextelastic

import (
	"testing"
	"time"
)

func testLivenessBlock(id, srcKey string, ver uint64, pinned bool, now time.Time) BlockMeta {
	tier := TierL1
	live := LivenessLive
	var pins []string
	if pinned {
		tier = TierL0
		live = LivenessPinned
		pins = []string{"active_goal"}
	}
	return BlockMeta{
		BlockID: id,
		Scope: ScopeHandle{
			HandleID:      "hdl_" + id,
			ScopeID:       "scope_main",
			SourceKind:    "artifact",
			SourceVersion: ver,
			OriginRole:    "worker",
			Purpose:       "implementation",
			Trust:         TrustObserved,
			ExpiresAt:     now.Add(time.Hour),
		},
		SourceKind:       "artifact",
		SourceVersion:    ver,
		Role:             "tool",
		OriginalPosition: 1,
		TokenEstimate:    800,
		TokenProvenance:  TokenProvExactProvider,
		FirstSeenTurn:    1,
		LastSeenTurn:     2,
		LastExplicitUse:  2,
		Tier:             tier,
		Liveness:         live,
		Freshness:        ver,
		RestoreAvailable: true,
		Trust:            TrustObserved,
		PinReasons:       pins,
	}
}

func TestLivenessDiamondNestedSwarmAndMultiConsumer(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	idx := NewLivenessIndex()

	// Root block shared in diamond graph: root -> left, right -> join, plus nested child swarm consumer.
	rootBlk := testLivenessBlock("blk_root", "src_spec", 1, false, now)
	unrelatedBlk := testLivenessBlock("blk_unrelated", "src_other", 1, false, now)
	if err := idx.UpsertBlock(rootBlk, "src_spec", "task_root", 1); err != nil {
		t.Fatalf("UpsertBlock root: %v", err)
	}
	if err := idx.UpsertBlock(unrelatedBlk, "src_other", "task_other", 1); err != nil {
		t.Fatalf("UpsertBlock unrelated: %v", err)
	}

	for _, edge := range []ConsumerEdge{
		{BlockID: "blk_root", TaskID: "task_left", TaskGeneration: 1, Active: true, ParallelLeaseActive: true},
		{BlockID: "blk_root", TaskID: "task_right", TaskGeneration: 1, Active: true, ParallelLeaseActive: true},
		{BlockID: "blk_root", TaskID: "task_join", TaskGeneration: 1, Active: true},
		{BlockID: "blk_root", TaskID: "task_child_swarm", TaskGeneration: 1, SwarmScopeID: "child_scope_1", Active: true},
	} {
		if err := idx.AddConsumerEdge(edge); err != nil {
			t.Fatalf("AddConsumerEdge(%s): %v", edge.TaskID, err)
		}
	}

	// Finishing task_left alone MUST NOT make blk_root dormant; task_right/join/child still live.
	rescored := idx.FinishConsumer("task_left", 1)
	if len(rescored) != 1 || rescored[0] != "blk_root" {
		t.Fatalf("expected incremental rescore of blk_root only, got %v", rescored)
	}
	e, _ := idx.Entry("blk_root")
	if e.Liveness != LivenessLive || e.LiveConsumerCount != 3 || idx.CanDemote("blk_root") {
		t.Fatalf("shared diamond root must stay live after 1 sibling finishes: %+v", e)
	}

	// Finish remaining consumers -> now zero consumers & zero challenges => dormant & demotable.
	idx.FinishConsumer("task_right", 1)
	idx.FinishConsumer("task_join", 1)
	idx.FinishConsumer("task_child_swarm", 1)
	e, _ = idx.Entry("blk_root")
	if e.Liveness != LivenessDormant || e.LiveConsumerCount != 0 || !idx.CanDemote("blk_root") {
		t.Fatalf("expected dormant demotable root after all consumers finish, got %+v", e)
	}
}

func TestLivenessFileUpdateTwiceGraphEditDissentReworkAndGaps(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	idx := NewLivenessIndex()

	bV1 := testLivenessBlock("blk_cfg_v1", "src_cfg", 1, false, now)
	bV2 := testLivenessBlock("blk_cfg_v2", "src_cfg", 2, false, now)
	bTask := testLivenessBlock("blk_diag", "src_diag", 1, false, now)
	_ = idx.UpsertBlock(bV1, "src_cfg", "task_impl", 1)
	_ = idx.UpsertBlock(bV2, "src_cfg", "task_impl", 1)
	_ = idx.UpsertBlock(bTask, "src_diag", "task_impl", 1)

	_ = idx.AddConsumerEdge(ConsumerEdge{BlockID: "blk_diag", TaskID: "task_impl", TaskGeneration: 1, Active: true})
	_ = idx.RegisterSummary(SummaryNode{
		SummaryID:         "sum_cfg_v1",
		SourceKey:         "src_cfg",
		SourceVersion:     1,
		DependentBlockIDs: []string{"blk_cfg_v1"},
		DependentTasks:    []string{"task_impl"},
		Valid:             true,
	})
	_ = idx.RegisterSummary(SummaryNode{
		SummaryID:         "sum_diag_1",
		SourceKey:         "src_diag",
		SourceVersion:     1,
		DependentBlockIDs: []string{"blk_diag"},
		DependentTasks:    []string{"task_impl"},
		Valid:             true,
	})

	// File updated twice (v1 -> v2 -> v3): v1 & v2 marked superseded and sum_cfg_v1 invalidated.
	sup, invSums := idx.OnFileUpdated("src_cfg", 3)
	if len(sup) != 2 || len(invSums) != 1 || invSums[0] != "sum_cfg_v1" {
		t.Fatalf("unexpected OnFileUpdated(3): sup=%v invSums=%v", sup, invSums)
	}
	ev1, _ := idx.Entry("blk_cfg_v1")
	ev2, _ := idx.Entry("blk_cfg_v2")
	if ev1.Liveness != LivenessSuperseded || ev2.Liveness != LivenessSuperseded {
		t.Fatalf("expected v1 and v2 superseded, got %s and %s", ev1.Liveness, ev2.Liveness)
	}

	// Finish Gen-1 consumer -> blk_diag becomes dormant.
	idx.FinishConsumer("task_impl", 1)
	ed, _ := idx.Entry("blk_diag")
	if ed.Liveness != LivenessDormant {
		t.Fatalf("expected blk_diag dormant after Gen-1 finish, got %s", ed.Liveness)
	}

	// Dissent reopens dormant evidence to LivenessLive and invalidates dependent summaries.
	reopened, invDissent := idx.OnDissent("task_impl", 1)
	ed, _ = idx.Entry("blk_diag")
	sumDiag, _ := idx.SummaryStatus("sum_diag_1")
	if len(reopened) == 0 || ed.Liveness != LivenessLive || sumDiag.Valid || sumDiag.InvalidReason != ReasonDissentReopened || len(invDissent) == 0 {
		t.Fatalf("dissent failed to reopen blk_diag or invalidate sum_diag_1: ed=%+v sum=%+v inv=%v", ed, sumDiag, invDissent)
	}

	// Clear dissent/finish, then test Gen-2 rework reopening dormant evidence + invalidating new summary.
	idx2 := NewLivenessIndex()
	_ = idx2.UpsertBlock(bTask, "src_diag", "task_impl", 1)
	_ = idx2.AddConsumerEdge(ConsumerEdge{BlockID: "blk_diag", TaskID: "task_impl", TaskGeneration: 1, Finished: true})
	_ = idx2.RegisterSummary(SummaryNode{
		SummaryID:         "sum_diag_gen1",
		SourceKey:         "src_diag",
		SourceVersion:     1,
		DependentBlockIDs: []string{"blk_diag"},
		DependentTasks:    []string{"task_impl"},
		Valid:             true,
	})
	if e, _ := idx2.Entry("blk_diag"); e.Liveness != LivenessDormant {
		t.Fatalf("pre-rework should be dormant, got %s", e.Liveness)
	}
	reopenedRework, invRework := idx2.OnRework("task_impl", 1, 2)
	if len(reopenedRework) != 1 || len(invRework) != 1 {
		t.Fatalf("Gen-2 rework expected 1 reopened and 1 invalidated summary, got %v / %v", reopenedRework, invRework)
	}
	if e, _ := idx2.Entry("blk_diag"); e.Liveness != LivenessLive || e.LiveConsumerCount != 1 {
		t.Fatalf("Gen-2 rework must restore blk_diag to LivenessLive, got %+v", e)
	}

	// Graph edit invalidates valid summary and rescores affected blocks.
	_ = idx2.RegisterSummary(SummaryNode{
		SummaryID:      "sum_graph_2",
		SourceKey:      "src_diag",
		SourceVersion:  1,
		DependentTasks: []string{"task_impl"},
		Valid:          true,
	})
	_, invGraph := idx2.OnGraphEdit([]string{"task_impl"})
	if len(invGraph) != 1 || invGraph[0] != "sum_graph_2" {
		t.Fatalf("expected sum_graph_2 invalidated by graph edit, got %v", invGraph)
	}

	// Coverage gap marks blocks unknown (forbidding demotion) until Rebuild restores authoritative state.
	idx2.MarkCoverageGap(ReasonCoverageGap)
	if idx2.CoverageComplete() || idx2.CanDemote("blk_diag") {
		t.Fatal("coverage gap must forbid demotion")
	}
	if e, _ := idx2.Entry("blk_diag"); e.Liveness != LivenessUnknown {
		t.Fatalf("expected LivenessUnknown under gap, got %s", e.Liveness)
	}
	err := idx2.Rebuild(
		[]LivenessEntry{{BlockID: "blk_diag", SourceKey: "src_diag", SourceVersion: 1, ProducerTask: "task_impl", ProducerGen: 1, RestoreAvailable: true}},
		[]ConsumerEdge{{BlockID: "blk_diag", TaskID: "task_impl", TaskGeneration: 2, Finished: true}},
		nil,
	)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if !idx2.CoverageComplete() || !idx2.CanDemote("blk_diag") {
		t.Fatal("Rebuild should restore complete coverage and dormant demotability")
	}
}
