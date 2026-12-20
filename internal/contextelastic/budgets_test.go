package contextelastic

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func buildTestBudgetHierarchy(t *testing.T) *BudgetLedger {
	t.Helper()
	headroom := HeadroomReservation{
		OutputTokens:     4000,
		ReasoningTokens:  2000,
		ToolSchemaTokens: 2000,
		PinnedTokens:     4000,
		RecoveryTokens:   2000,
	}
	ledger, err := NewBudgetLedger(BudgetNodeConfig{
		NodeID:              "root_01",
		ScopeID:             "scope_root",
		Level:               BudgetLevelRoot,
		Metering:            MeteringToken,
		AllocatedUnits:      10000,
		HardWindowTokens:    128000,
		ElasticTargetTokens: 64000,
		Headroom:            headroom,
	})
	if err != nil {
		t.Fatalf("NewBudgetLedger: %v", err)
	}
	mustChild := func(cfg BudgetNodeConfig) {
		t.Helper()
		if _, err := ledger.AllocateChild(cfg); err != nil {
			t.Fatalf("AllocateChild(%s): %v", cfg.NodeID, err)
		}
	}
	mustChild(BudgetNodeConfig{
		NodeID:         "coord_01",
		ParentID:       "root_01",
		ScopeID:        "scope_coord",
		Level:          BudgetLevelCoordinator,
		Metering:       MeteringToken,
		AllocatedUnits: 1500,
		AllowLend:      true,
		Headroom:       headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:          "wpool_01",
		ParentID:        "root_01",
		ScopeID:         "scope_wpool",
		Level:           BudgetLevelWorkerPool,
		Metering:        MeteringToken,
		AllocatedUnits:  6000,
		MinReserveUnits: 500,
		AllowLend:       true,
		Headroom:        headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:         "vres_01",
		ParentID:       "root_01",
		ScopeID:        "scope_verifier",
		Level:          BudgetLevelVerifierReserve,
		Metering:       MeteringToken,
		AllocatedUnits: 2500,
		AllowLend:      true, // Must be forcefully suppressed for verifier lane.
		Headroom:       headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:          "mem_w1",
		ParentID:        "wpool_01",
		ScopeID:         "scope_mem_w1",
		Level:           BudgetLevelMember,
		Metering:        MeteringToken,
		AllocatedUnits:  2000,
		SoftBorrowLimit: 1000,
		AllowLend:       true,
		Headroom:        headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:          "mem_w2",
		ParentID:        "wpool_01",
		ScopeID:         "scope_mem_w2",
		Level:           BudgetLevelMember,
		Metering:        MeteringToken,
		AllocatedUnits:  2000,
		SoftBorrowLimit: 1000,
		AllowLend:       true,
		Headroom:        headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:          "gen_w1_1",
		ParentID:        "mem_w1",
		ScopeID:         "scope_gen_w1_1",
		Level:           BudgetLevelTaskGen,
		Metering:        MeteringToken,
		AllocatedUnits:  1500,
		SoftBorrowLimit: 500,
		Headroom:        headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:              "phase_w1_1",
		ParentID:            "gen_w1_1",
		ScopeID:             "scope_phase_w1_1",
		Level:               BudgetLevelPhase,
		Metering:            MeteringToken,
		AllocatedUnits:      1000,
		HardWindowTokens:    64000,
		ElasticTargetTokens: 32000,
		Headroom:            headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:         "tool_w1_1",
		ParentID:       "phase_w1_1",
		ScopeID:        "scope_tool_w1_1",
		Level:          BudgetLevelToolResult,
		Metering:       MeteringToken,
		AllocatedUnits: 800,
		Headroom:       headroom,
	})
	mustChild(BudgetNodeConfig{
		NodeID:         "mem_v1",
		ParentID:       "vres_01",
		ScopeID:        "scope_mem_v1",
		Level:          BudgetLevelMember,
		Metering:       MeteringToken,
		AllocatedUnits: 1200,
		Headroom:       headroom,
	})
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation initial: %v", err)
	}
	return ledger
}

func TestBudgetChildCannotExceedParentAllowanceOrWindows(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)

	// Child allocation exceeds parent's total allocation.
	_, err := ledger.AllocateChild(BudgetNodeConfig{
		NodeID:         "bad_mem_alloc",
		ParentID:       "wpool_01",
		ScopeID:        "scope_bad",
		Level:          BudgetLevelMember,
		AllocatedUnits: 6500,
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when child > parent, got %v", err)
	}

	// Child allocation exceeds remaining unallocated parent allowance (6000 - 4000 = 2000 remaining).
	_, err = ledger.AllocateChild(BudgetNodeConfig{
		NodeID:         "bad_mem_rem",
		ParentID:       "wpool_01",
		ScopeID:        "scope_bad",
		Level:          BudgetLevelMember,
		AllocatedUnits: 2500,
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when child > parent remaining, got %v", err)
	}

	// Child hard window cannot exceed parent hard window.
	_, err = ledger.AllocateChild(BudgetNodeConfig{
		NodeID:           "bad_window",
		ParentID:         "phase_w1_1",
		ScopeID:          "scope_bad",
		Level:            BudgetLevelToolResult,
		AllocatedUnits:   100,
		HardWindowTokens: 128000, // parent phase_w1_1 is 64000
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when child window > parent window, got %v", err)
	}

	// Child elastic target cannot exceed parent elastic target.
	_, err = ledger.AllocateChild(BudgetNodeConfig{
		NodeID:              "bad_elastic",
		ParentID:            "phase_w1_1",
		ScopeID:             "scope_bad",
		Level:               BudgetLevelToolResult,
		AllocatedUnits:      100,
		ElasticTargetTokens: 48000, // parent phase_w1_1 is 32000
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when child elastic > parent elastic, got %v", err)
	}

	// Hierarchy skip root -> member is invalid.
	_, err = ledger.AllocateChild(BudgetNodeConfig{
		NodeID:         "bad_skip",
		ParentID:       "root_01",
		ScopeID:        "scope_bad",
		Level:          BudgetLevelMember,
		AllocatedUnits: 100,
	})
	if !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("expected ErrInvalidRecord for invalid hierarchy level, got %v", err)
	}
}

func TestBudgetVerifierReserveNeverBorrowableForImplementation(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)

	// Verifier reserve node and its child must never allow cross-lane lending.
	vres, _ := ledger.Node("vres_01")
	if vres.Lane != BudgetLaneVerifier || vres.AllowLend || vres.SpareSoftCapacity() != 0 {
		t.Fatalf("verifier reserve must stay isolated with AllowLend=false and SpareSoftCapacity=0, got %+v", vres)
	}

	for _, donor := range []string{"vres_01", "mem_v1"} {
		for _, borrower := range []string{"mem_w1", "gen_w1_1", "coord_01"} {
			_, err := ledger.BorrowSoft(borrower, donor, "borrow_illegal_"+donor+"_"+borrower, 100)
			if !errors.Is(err, ErrAuthorityDenied) {
				t.Fatalf("expected ErrAuthorityDenied borrowing %s -> %s, got %v", donor, borrower, err)
			}
		}
	}

	// Verifier member cannot borrow from worker pool either.
	_, err := ledger.BorrowSoft("mem_v1", "wpool_01", "borrow_cross_rev", 100)
	if !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied for verifier borrowing from worker pool, got %v", err)
	}

	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation: %v", err)
	}
}

func TestBudgetSingleCountAggregationWithoutDoubleDebit(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)

	// TotalsIncludeCached=true & TotalsIncludeThinking=true must NOT add cached or thinking twice.
	r1, err := ledger.RecordSpend(SpendInput{
		RequestID: "req_01",
		NodeID:    "tool_w1_1",
		Usage: UsageCounters{
			InputTokens:           300, // 100 uncached + 200 cache read
			UncachedInputTokens:   100,
			CacheReadTokens:       200,
			OutputTokens:          100, // 60 visible + 40 thinking
			ThinkingTokens:        40,
			ProviderCacheObserved: true,
			TotalsIncludeCached:   true,
			TotalsIncludeThinking: true,
		},
	})
	if err != nil {
		t.Fatalf("RecordSpend req_01: %v", err)
	}
	if r1.DebitedUnits != 400 || r1.InputTokens != 300 || r1.OutputTokens != 100 || r1.Duplicate {
		t.Fatalf("unexpected r1 receipt (must not double-count cache/thinking): %+v", r1)
	}

	// Replay identical RequestID -> idempotent duplicate, ZERO second debit.
	dup, err := ledger.RecordSpend(SpendInput{
		RequestID: "req_01",
		NodeID:    "tool_w1_1",
		Usage: UsageCounters{
			InputTokens:           300,
			UncachedInputTokens:   100,
			CacheReadTokens:       200,
			OutputTokens:          100,
			ThinkingTokens:        40,
			ProviderCacheObserved: true,
			TotalsIncludeCached:   true,
			TotalsIncludeThinking: true,
		},
	})
	if err != nil || !dup.Duplicate || dup.DebitedUnits != 400 {
		t.Fatalf("expected idempotent duplicate receipt, got %+v err=%v", dup, err)
	}

	// Conflicting replay for same RequestID must fail without modifying totals.
	_, err = ledger.RecordSpend(SpendInput{
		RequestID: "req_01",
		NodeID:    "tool_w1_1",
		Usage:     UsageCounters{InputTokens: 500, OutputTokens: 50, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	})
	if !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("expected ErrInvalidRecord on conflicting replay, got %v", err)
	}

	// Second request at phase_w1_1 with TotalsIncludeCached=false, TotalsIncludeThinking=false.
	r2, err := ledger.RecordSpend(SpendInput{
		RequestID: "req_02",
		NodeID:    "phase_w1_1",
		Usage: UsageCounters{
			InputTokens:           80,
			CacheReadTokens:       40,
			CacheWriteTokens:      30,
			OutputTokens:          30,
			ThinkingTokens:        20,
			TotalsIncludeCached:   false,
			TotalsIncludeThinking: false,
		},
	})
	if err != nil {
		t.Fatalf("RecordSpend req_02: %v", err)
	}
	if r2.InputTokens != 150 || r2.OutputTokens != 50 || r2.DebitedUnits != 200 {
		t.Fatalf("unexpected r2 normalized totals: %+v", r2)
	}

	// Verify single-count subtree aggregation at every ancestor without double-debit.
	toolSnap, _ := ledger.Node("tool_w1_1")
	phaseSnap, _ := ledger.Node("phase_w1_1")
	genSnap, _ := ledger.Node("gen_w1_1")
	memSnap, _ := ledger.Node("mem_w1")
	wpoolSnap, _ := ledger.Node("wpool_01")
	rootSnap := ledger.Root()

	if toolSnap.DirectSpentUnits != 400 || toolSnap.SubtreeSpentUnits != 400 {
		t.Fatalf("tool_w1_1 spend mismatch: %+v", toolSnap)
	}
	if phaseSnap.DirectSpentUnits != 200 || phaseSnap.SubtreeSpentUnits != 600 {
		t.Fatalf("phase_w1_1 spend mismatch: direct=%d subtree=%d", phaseSnap.DirectSpentUnits, phaseSnap.SubtreeSpentUnits)
	}
	for _, anc := range []BudgetNodeSnapshot{genSnap, memSnap, wpoolSnap, rootSnap} {
		if anc.DirectSpentUnits != 0 || anc.SubtreeSpentUnits != 600 {
			t.Fatalf("ancestor %s double-counted or lost spend: direct=%d subtree=%d", anc.NodeID, anc.DirectSpentUnits, anc.SubtreeSpentUnits)
		}
	}
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation: %v", err)
	}
}

func TestBudgetSoftBorrowReturnOnCompletionCancelRestart(t *testing.T) {
	// 1. Completion with consumed borrowed units from pool.
	ledger := buildTestBudgetHierarchy(t)
	if _, err := ledger.BorrowSoft("mem_w1", "wpool_01", "b_pool_01", 600); err != nil {
		t.Fatalf("BorrowSoft pool->mem_w1: %v", err)
	}
	if err := ledger.Reserve("mem_w1", "res_01", 800); err != nil {
		t.Fatalf("Reserve mem_w1: %v", err)
	}
	// Release phase/tool children first so mem_w1 can spend directly and complete cleanly.
	if err := ledger.CompleteNode("tool_w1_1"); err != nil {
		t.Fatalf("CompleteNode tool_w1_1: %v", err)
	}
	if err := ledger.CompleteNode("phase_w1_1"); err != nil {
		t.Fatalf("CompleteNode phase_w1_1: %v", err)
	}
	if err := ledger.CompleteNode("gen_w1_1"); err != nil {
		t.Fatalf("CompleteNode gen_w1_1: %v", err)
	}
	// mem_w1 base is 2000 + 600 borrowed = 2600; spend 2300 (consumes 300 of borrowed 600) settling res_01.
	if _, err := ledger.RecordSpend(SpendInput{
		RequestID:     "req_borrow_complete",
		NodeID:        "mem_w1",
		ReservationID: "res_01",
		Usage:         UsageCounters{InputTokens: 2000, OutputTokens: 300, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend mem_w1: %v", err)
	}
	if err := ledger.CompleteNode("mem_w1"); err != nil {
		t.Fatalf("CompleteNode mem_w1: %v", err)
	}
	m1After, _ := ledger.Node("mem_w1")
	wpAfter, _ := ledger.Node("wpool_01")
	if m1After.BorrowedUnits != 0 || m1After.ReservedUnits != 0 || wpAfter.LentUnits != 0 {
		t.Fatalf("borrows/reserves not returned on completion: mem_w1=%+v wpool=%+v", m1After, wpAfter)
	}
	// wpool had 6000; mem_w1 spent 2300, mem_w2 holds 2000 -> wpool remaining must be 1700.
	if wpAfter.RemainingAvailable() != 1700 || wpAfter.SubtreeSpentUnits != 2300 {
		t.Fatalf("expected wpool remaining=1700 subtree=2300, got rem=%d sub=%d", wpAfter.RemainingAvailable(), wpAfter.SubtreeSpentUnits)
	}
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after completion: %v", err)
	}

	// 2. CancelNode cascades and returns reservations + sibling borrows while retaining spend.
	l2 := buildTestBudgetHierarchy(t)
	if _, err := ledger.BorrowSoft("mem_w2", "wpool_01", "b_noop", 10); err != nil {
		t.Fatalf("BorrowSoft on l1 mem_w2: %v", err)
	}
	if _, err := l2.BorrowSoft("mem_w1", "mem_w2", "b_sib_01", 400); err != nil {
		t.Fatalf("BorrowSoft sibling: %v", err)
	}
	if err := l2.Reserve("tool_w1_1", "res_tool", 300); err != nil {
		t.Fatalf("Reserve tool_w1_1: %v", err)
	}
	if _, err := l2.RecordSpend(SpendInput{
		RequestID: "req_before_cancel",
		NodeID:    "tool_w1_1",
		Usage:     UsageCounters{InputTokens: 150, OutputTokens: 50, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend before cancel: %v", err)
	}
	if err := l2.CancelNode("mem_w1"); err != nil {
		t.Fatalf("CancelNode mem_w1: %v", err)
	}
	m2, _ := l2.Node("mem_w2")
	m1c, _ := l2.Node("mem_w1")
	t1c, _ := l2.Node("tool_w1_1")
	wpc, _ := l2.Node("wpool_01")
	if m2.LentUnits != 0 || m1c.BorrowedUnits != 0 || t1c.ReservedUnits != 0 {
		t.Fatalf("cancel failed to return borrow/reserve: m2.lent=%d m1.bor=%d t1.res=%d", m2.LentUnits, m1c.BorrowedUnits, t1c.ReservedUnits)
	}
	if wpc.SubtreeSpentUnits != 200 || wpc.RemainingAvailable() != 3800 {
		t.Fatalf("expected wpool spent=200 remaining=3800 after mem_w1 cancel, got spent=%d rem=%d", wpc.SubtreeSpentUnits, wpc.RemainingAvailable())
	}
	if err := l2.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after cancel: %v", err)
	}

	// 3. RestartNode returns reservations + borrows, preserves historical spend, and allows new generation.
	l3 := buildTestBudgetHierarchy(t)
	if _, err := l3.BorrowSoft("gen_w1_1", "wpool_01", "b_gen_01", 500); err != nil {
		t.Fatalf("BorrowSoft gen_w1_1: %v", err)
	}
	if err := l3.Reserve("phase_w1_1", "res_phase", 200); err != nil {
		t.Fatalf("Reserve phase_w1_1: %v", err)
	}
	if _, err := l3.RecordSpend(SpendInput{
		RequestID: "req_before_restart",
		NodeID:    "tool_w1_1",
		Usage:     UsageCounters{InputTokens: 250, OutputTokens: 50, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend before restart: %v", err)
	}
	if err := l3.RestartNode("gen_w1_1"); err != nil {
		t.Fatalf("RestartNode gen_w1_1: %v", err)
	}
	g1, _ := l3.Node("gen_w1_1")
	wp3, _ := l3.Node("wpool_01")
	mem3, _ := l3.Node("mem_w1")
	if g1.State != BudgetNodeRestarted || g1.RestartCount != 1 || g1.BorrowedUnits != 0 || wp3.LentUnits != 0 {
		t.Fatalf("restart state mismatch: gen=%+v wp=%+v", g1, wp3)
	}
	if mem3.SubtreeSpentUnits != 300 || mem3.RemainingAvailable() != 1700 {
		t.Fatalf("expected mem_w1 subtreeSpent=300 remaining=1700 after gen_w1_1 restart, got spent=%d rem=%d", mem3.SubtreeSpentUnits, mem3.RemainingAvailable())
	}
	// Allocate replacement gen_w1_2 cleanly from reclaimed capacity.
	if _, err := l3.AllocateChild(BudgetNodeConfig{
		NodeID:         "gen_w1_2",
		ParentID:       "mem_w1",
		ScopeID:        "scope_gen_w1_2",
		Level:          BudgetLevelTaskGen,
		AllocatedUnits: 1200,
	}); err != nil {
		t.Fatalf("AllocateChild gen_w1_2 after restart: %v", err)
	}
	if err := l3.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after restart: %v", err)
	}
}

func TestBudgetLocalResourceCapsSeparateFromTokenLedger(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)
	if err := ledger.SetLocalCaps(LocalResourceCaps{
		MaxCPUMillis:         2000,
		MaxMemoryBytes:       64 * 1024 * 1024,
		MaxBackingStoreBytes: 10 * 1024 * 1024,
	}); err != nil {
		t.Fatalf("SetLocalCaps: %v", err)
	}

	if err := ledger.ReserveLocalResources(LocalResourceUsage{
		CPUMillis:         1000,
		MemoryBytes:       32 * 1024 * 1024,
		BackingStoreBytes: 6 * 1024 * 1024,
	}); err != nil {
		t.Fatalf("ReserveLocalResources: %v", err)
	}
	// Exceeding backing store cap fails closed without touching token budgets.
	err := ledger.ReserveLocalResources(LocalResourceUsage{
		BackingStoreBytes: 5 * 1024 * 1024,
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded for backing store cap, got %v", err)
	}
	if err := ledger.ReleaseLocalResources(LocalResourceUsage{BackingStoreBytes: 4 * 1024 * 1024}); err != nil {
		t.Fatalf("ReleaseLocalResources: %v", err)
	}
	_, usage := ledger.LocalResourceStatus()
	if usage.BackingStoreBytes != 2*1024*1024 {
		t.Fatalf("unexpected backing store usage: %d", usage.BackingStoreBytes)
	}
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation: %v", err)
	}
}

func TestBudgetPreviewSyntheticBurstAndLargeFanIn(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)
	revBefore := ledger.Revision()

	// phase_w1_1 has HardWindowTokens=64000, ElasticTargetTokens=32000,
	// Headroom={Output:4000, Reasoning:2000, ToolSchema:2000, Pinned:4000, Recovery:2000} (14000 total, 8000 provReserve, 6000 pinnedMin).
	// Elastic working set available after provReserve = 32000 - 8000 = 24000.
	// Subtract pinnedMin (6000) and activeOptional (10000) => 8000 optional elastic tokens remaining.
	// Across a 32-way synthetic fan-in burst of 2000 tokens each, PerResultTargetTokens must clamp to 8000 / 32 = 250!
	prev, err := ledger.PreviewBudget("phase_w1_1", BudgetPreviewRequest{
		ActiveOptionalTokens:   10000,
		ActiveMandatoryTokens:  4000,
		IncomingOptionalTokens: 2000,
		FanInCount:             32,
	})
	if err != nil {
		t.Fatalf("PreviewBudget burst: %v", err)
	}
	if prev.ShouldBlock || prev.HardLimitExceeded || !prev.PreferShorten {
		t.Fatalf("expected non-blocking shortened preference on burst, got %+v", prev)
	}
	if prev.PerResultTargetTokens != 250 || prev.PhaseAvailableOptionalTokens != 8000 {
		t.Fatalf("unexpected fan-in share: per_result=%d phase_avail=%d", prev.PerResultTargetTokens, prev.PhaseAvailableOptionalTokens)
	}
	if ledger.Revision() != revBefore {
		t.Fatalf("PreviewBudget must not mutate ledger revision (%d vs %d)", ledger.Revision(), revBefore)
	}

	// Mandatory burst exceeding HardWindowTokens - ProviderReserve (64000 - 8000 = 56000) must emit BlockHardLimit.
	overflowPrev, err := ledger.PreviewBudget("phase_w1_1", BudgetPreviewRequest{
		ActiveMandatoryTokens:   30000,
		IncomingMandatoryTokens: 28000,
		FanInCount:              1,
	})
	if err != nil {
		t.Fatalf("PreviewBudget mandatory overflow: %v", err)
	}
	if !overflowPrev.ShouldBlock || !overflowPrev.HardLimitExceeded || overflowPrev.CursorAdvanceAllowed || overflowPrev.BlockHardLimit == nil {
		t.Fatalf("expected BlockHardLimit on mandatory window overflow, got %+v", overflowPrev)
	}
}

func TestBudgetLedgerConcurrentRaceSafety(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			reqID := fmt.Sprintf("req_conc_%02d", idx)
			_, _ = ledger.PreviewBudget("phase_w1_1", BudgetPreviewRequest{
				ActiveOptionalTokens:   1000,
				IncomingOptionalTokens: 500,
				FanInCount:             4,
			})
			_, err := ledger.RecordSpend(SpendInput{
				RequestID: reqID,
				NodeID:    "tool_w1_1",
				Usage: UsageCounters{
					InputTokens:           20,
					OutputTokens:          5,
					TotalsIncludeCached:   true,
					TotalsIncludeThinking: true,
				},
			})
			if err != nil {
				t.Errorf("concurrent spend %s failed: %v", reqID, err)
			}
		}()
	}
	wg.Wait()
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after concurrent spend: %v", err)
	}
	if root := ledger.Root(); root.SubtreeSpentUnits != 200 {
		t.Fatalf("expected exact 200 subtree spent across 8 concurrent requests, got %d", root.SubtreeSpentUnits)
	}
}

func TestBudgetReturnBorrowAndCallMetering(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)

	// Manual ReturnBorrow fails closed while active reservation depends on borrowed capacity, then succeeds.
	if _, err := ledger.BorrowSoft("mem_w2", "wpool_01", "b_manual", 500); err != nil {
		t.Fatalf("BorrowSoft manual: %v", err)
	}
	if err := ledger.Reserve("mem_w2", "res_manual", 2200); err != nil {
		t.Fatalf("Reserve manual: %v", err)
	}
	if err := ledger.ReturnBorrow("b_manual"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded returning borrow while active reservation needs it, got %v", err)
	}
	if err := ledger.ReleaseReservation("mem_w2", "res_manual"); err != nil {
		t.Fatalf("ReleaseReservation: %v", err)
	}
	if err := ledger.ReturnBorrow("b_manual"); err != nil {
		t.Fatalf("ReturnBorrow after release: %v", err)
	}

	// Call-metered node debits 1 call unit per request while preserving token tree telemetry.
	if _, err := ledger.AllocateChild(BudgetNodeConfig{
		NodeID:         "mem_call",
		ParentID:       "wpool_01",
		ScopeID:        "scope_call",
		Level:          BudgetLevelMember,
		Metering:       MeteringCall,
		AllocatedUnits: 10,
	}); err != nil {
		t.Fatalf("AllocateChild call node: %v", err)
	}
	rc, err := ledger.RecordSpend(SpendInput{
		RequestID: "req_call_01",
		NodeID:    "mem_call",
		Metering:  MeteringCall,
		Usage:     UsageCounters{InputTokens: 1200, OutputTokens: 300, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	})
	if err != nil {
		t.Fatalf("RecordSpend call: %v", err)
	}
	if rc.DebitedUnits != 1 || rc.TotalTokens != 1500 {
		t.Fatalf("expected 1 call unit and 1500 tokens, got %+v", rc)
	}
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation: %v", err)
	}
}

func TestBudgetDonorCancelAndRestartSettlesBorrowerSpendAndReservations(t *testing.T) {
	// 1. Donor CancelNode when active borrower has children + reservation relying on the borrow.
	l1 := buildTestBudgetHierarchy(t)
	if _, err := l1.BorrowSoft("mem_w1", "mem_w2", "b_res_01", 400); err != nil {
		t.Fatalf("BorrowSoft mem_w2->mem_w1: %v", err)
	}
	// mem_w1 already has childAllocatedSum=1500 (gen_w1_1); reserve 700 (2200 > base 2000).
	if err := l1.Reserve("mem_w1", "res_w1", 700); err != nil {
		t.Fatalf("Reserve mem_w1: %v", err)
	}
	if err := l1.CancelNode("mem_w2"); err != nil {
		t.Fatalf("CancelNode donor mem_w2: %v", err)
	}
	m1, _ := l1.Node("mem_w1")
	m2, _ := l1.Node("mem_w2")
	wp1, _ := l1.Node("wpool_01")
	if m1.BorrowedUnits != 0 || m2.LentUnits != 0 || m1.EffectiveAllowance() != 2200 {
		t.Fatalf("donor cancel did not settle reservation-backed borrow cleanly: m1=%+v m2=%+v", m1, m2)
	}
	if wp1.RemainingAvailable() != 3800 {
		t.Fatalf("expected wpool_01 remaining=3800 after settling 200 of mem_w2, got %d", wp1.RemainingAvailable())
	}
	if err := l1.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after donor cancel with reservations: %v", err)
	}

	// 2. Donor CancelNode when borrower already spent borrowed capacity prevents parent overrun.
	l2 := buildTestBudgetHierarchy(t)
	if _, err := l2.BorrowSoft("mem_w1", "mem_w2", "b_spend_01", 400); err != nil {
		t.Fatalf("BorrowSoft mem_w2->mem_w1: %v", err)
	}
	for _, cid := range []string{"tool_w1_1", "phase_w1_1", "gen_w1_1"} {
		if err := l2.CompleteNode(cid); err != nil {
			t.Fatalf("CompleteNode(%s): %v", cid, err)
		}
	}
	if _, err := l2.RecordSpend(SpendInput{
		RequestID: "req_donor_cancel_spend",
		NodeID:    "mem_w1",
		Usage:     UsageCounters{InputTokens: 2000, OutputTokens: 300, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend mem_w1: %v", err)
	}
	if err := l2.CancelNode("mem_w2"); err != nil {
		t.Fatalf("CancelNode donor mem_w2: %v", err)
	}
	wp2, _ := l2.Node("wpool_01")
	if wp2.RemainingAvailable() != 3700 || wp2.SubtreeSpentUnits != 2300 {
		t.Fatalf("expected wpool_01 remaining=3700 subtree=2300, got rem=%d sub=%d", wp2.RemainingAvailable(), wp2.SubtreeSpentUnits)
	}
	if _, err := l2.AllocateChild(BudgetNodeConfig{
		NodeID:         "mem_overrun_attempt",
		ParentID:       "wpool_01",
		ScopeID:        "scope_overrun",
		Level:          BudgetLevelMember,
		AllocatedUnits: 4000,
	}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded attempting to reallocate 4000 (>3700 remaining), got %v", err)
	}
	if err := l2.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after donor cancel with spend: %v", err)
	}

	// 3. Donor RestartNode settles borrower spend and reservations identically.
	l3 := buildTestBudgetHierarchy(t)
	if _, err := l3.BorrowSoft("mem_w1", "mem_w2", "b_restart_01", 400); err != nil {
		t.Fatalf("BorrowSoft mem_w2->mem_w1: %v", err)
	}
	for _, cid := range []string{"tool_w1_1", "phase_w1_1", "gen_w1_1"} {
		if err := l3.CompleteNode(cid); err != nil {
			t.Fatalf("CompleteNode(%s): %v", cid, err)
		}
	}
	if _, err := l3.RecordSpend(SpendInput{
		RequestID: "req_donor_restart_spend",
		NodeID:    "mem_w1",
		Usage:     UsageCounters{InputTokens: 2000, OutputTokens: 300, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend mem_w1: %v", err)
	}
	if err := l3.RestartNode("mem_w2"); err != nil {
		t.Fatalf("RestartNode donor mem_w2: %v", err)
	}
	m2r, _ := l3.Node("mem_w2")
	wp3, _ := l3.Node("wpool_01")
	if m2r.State != BudgetNodeRestarted || m2r.RestartCount != 1 || m2r.LentUnits != 0 || wp3.RemainingAvailable() != 3700 {
		t.Fatalf("unexpected state after donor RestartNode: m2=%+v wp=%+v", m2r, wp3)
	}
	if err := l3.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after donor restart: %v", err)
	}
}

func buildMultiHopSiblingLedger(t *testing.T, rootAlloc int64, includeM4 bool) *BudgetLedger {
	t.Helper()
	ledger, err := NewBudgetLedger(BudgetNodeConfig{
		NodeID:         "root_mh",
		ScopeID:        "scope_mh",
		Level:          BudgetLevelRoot,
		Metering:       MeteringToken,
		AllocatedUnits: rootAlloc,
	})
	if err != nil {
		t.Fatalf("NewBudgetLedger: %v", err)
	}
	if _, err := ledger.AllocateChild(BudgetNodeConfig{
		NodeID:         "pool_mh",
		ParentID:       "root_mh",
		ScopeID:        "scope_pool_mh",
		Level:          BudgetLevelWorkerPool,
		Metering:       MeteringToken,
		AllocatedUnits: rootAlloc,
		AllowLend:      true,
	}); err != nil {
		t.Fatalf("AllocateChild pool_mh: %v", err)
	}
	for _, m := range []BudgetNodeConfig{
		{NodeID: "m1", ParentID: "pool_mh", ScopeID: "scope_m1", Level: BudgetLevelMember, Metering: MeteringToken, AllocatedUnits: 0, SoftBorrowLimit: 500, AllowLend: true},
		{NodeID: "m2", ParentID: "pool_mh", ScopeID: "scope_m2", Level: BudgetLevelMember, Metering: MeteringToken, AllocatedUnits: 500, SoftBorrowLimit: 500, AllowLend: true},
		{NodeID: "m3", ParentID: "pool_mh", ScopeID: "scope_m3", Level: BudgetLevelMember, Metering: MeteringToken, AllocatedUnits: 500, SoftBorrowLimit: 500, AllowLend: true},
	} {
		if _, err := ledger.AllocateChild(m); err != nil {
			t.Fatalf("AllocateChild(%s): %v", m.NodeID, err)
		}
	}
	if includeM4 {
		if _, err := ledger.AllocateChild(BudgetNodeConfig{
			NodeID:         "m4",
			ParentID:       "pool_mh",
			ScopeID:        "scope_m4",
			Level:          BudgetLevelMember,
			Metering:       MeteringToken,
			AllocatedUnits: 500,
			AllowLend:      true,
		}); err != nil {
			t.Fatalf("AllocateChild m4: %v", err)
		}
	}
	return ledger
}

func TestBudgetSimultaneousBorrowAndLendReturnAndDualLegClose(t *testing.T) {
	// Subcase A: exact repro where m2 lends 400 to m1 and borrows 300 from m3, then returns l2.
	l1 := buildMultiHopSiblingLedger(t, 1000, false)
	if _, err := l1.BorrowSoft("m1", "m2", "l1", 400); err != nil {
		t.Fatalf("BorrowSoft l1: %v", err)
	}
	if _, err := l1.BorrowSoft("m2", "m3", "l2", 300); err != nil {
		t.Fatalf("BorrowSoft l2: %v", err)
	}
	// Cycle prevention: m3 cannot borrow back from m1 while m1 <- m2 <- m3 is active.
	if _, err := l1.BorrowSoft("m3", "m1", "l_cycle", 50); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expected ErrPolicyDenied on circular soft borrow, got %v", err)
	}
	if _, err := l1.RecordSpend(SpendInput{
		RequestID: "req_m1",
		NodeID:    "m1",
		Usage:     UsageCounters{InputTokens: 400, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend m1: %v", err)
	}
	if _, err := l1.RecordSpend(SpendInput{
		RequestID: "req_m2",
		NodeID:    "m2",
		Usage:     UsageCounters{InputTokens: 400, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend m2: %v", err)
	}
	if err := l1.ReturnBorrow("l2"); err != nil {
		t.Fatalf("ReturnBorrow l2: %v", err)
	}
	m2Snap, _ := l1.Node("m2")
	m3Snap, _ := l1.Node("m3")
	if m2Snap.RemainingAvailable() != 0 || m2Snap.AllocatedUnits != 800 || m3Snap.RemainingAvailable() != 200 {
		t.Fatalf("unexpected balances after ReturnBorrow l2: m2=%+v m3=%+v", m2Snap, m3Snap)
	}
	// m3 cannot spend 500 (root cap 1000 must stay conserved, only 200 left).
	if _, err := l1.RecordSpend(SpendInput{
		RequestID: "req_m3_over",
		NodeID:    "m3",
		Usage:     UsageCounters{InputTokens: 500, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded on m3 overrun past 200 remaining, got %v", err)
	}
	if err := l1.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation subcase A: %v", err)
	}

	// Subcase B: ReturnBorrow rejects when borrower holds active reservedUnits backed by borrowed funds + lentUnits.
	l2 := buildMultiHopSiblingLedger(t, 1000, false)
	if _, err := l2.BorrowSoft("m1", "m2", "l1", 200); err != nil {
		t.Fatalf("BorrowSoft l1: %v", err)
	}
	if _, err := l2.BorrowSoft("m2", "m3", "l2", 300); err != nil {
		t.Fatalf("BorrowSoft l2: %v", err)
	}
	if _, err := l2.RecordSpend(SpendInput{
		RequestID: "req_m2_b",
		NodeID:    "m2",
		Usage:     UsageCounters{InputTokens: 200, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend m2: %v", err)
	}
	if err := l2.Reserve("m2", "res_m2_b", 200); err != nil {
		t.Fatalf("Reserve m2: %v", err)
	}
	if err := l2.ReturnBorrow("l2"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded returning l2 while res_m2_b depends on it, got %v", err)
	}
	if err := l2.ReleaseReservation("m2", "res_m2_b"); err != nil {
		t.Fatalf("ReleaseReservation: %v", err)
	}
	if err := l2.ReturnBorrow("l2"); err != nil {
		t.Fatalf("ReturnBorrow l2 after release: %v", err)
	}
	if err := l2.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation subcase B: %v", err)
	}

	// Subcase C & D: CancelNode("m2") and RestartNode("m2") settle incoming l2 BEFORE outgoing l1 cleanly.
	for _, isRestart := range []bool{false, true} {
		lc := buildMultiHopSiblingLedger(t, 1000, false)
		if _, err := lc.BorrowSoft("m1", "m2", "l1", 400); err != nil {
			t.Fatalf("BorrowSoft l1: %v", err)
		}
		if _, err := lc.BorrowSoft("m2", "m3", "l2", 300); err != nil {
			t.Fatalf("BorrowSoft l2: %v", err)
		}
		if _, err := lc.RecordSpend(SpendInput{
			RequestID: "req_m1_c",
			NodeID:    "m1",
			Usage:     UsageCounters{InputTokens: 400, TotalsIncludeCached: true, TotalsIncludeThinking: true},
		}); err != nil {
			t.Fatalf("RecordSpend m1: %v", err)
		}
		if _, err := lc.RecordSpend(SpendInput{
			RequestID: "req_m2_c",
			NodeID:    "m2",
			Usage:     UsageCounters{InputTokens: 400, TotalsIncludeCached: true, TotalsIncludeThinking: true},
		}); err != nil {
			t.Fatalf("RecordSpend m2: %v", err)
		}
		if isRestart {
			if err := lc.RestartNode("m2"); err != nil {
				t.Fatalf("RestartNode m2 dual-leg: %v", err)
			}
		} else {
			if err := lc.CancelNode("m2"); err != nil {
				t.Fatalf("CancelNode m2 dual-leg: %v", err)
			}
		}
		m1c, _ := lc.Node("m1")
		m2c, _ := lc.Node("m2")
		m3c, _ := lc.Node("m3")
		if m1c.AllocatedUnits != 400 || m1c.BorrowedUnits != 0 ||
			m2c.AllocatedUnits != 400 || m2c.BorrowedUnits != 0 || m2c.LentUnits != 0 ||
			m3c.AllocatedUnits != 200 || m3c.LentUnits != 0 {
			t.Fatalf("dual-leg close mismatch (restart=%v): m1=%+v m2=%+v m3=%+v", isRestart, m1c, m2c, m3c)
		}
		if isRestart && (m2c.State != BudgetNodeRestarted || m2c.RestartCount != 1) {
			t.Fatalf("expected Restarted with RestartCount=1, got %+v", m2c)
		}
		if err := lc.VerifyConservation(); err != nil {
			t.Fatalf("VerifyConservation dual-leg (restart=%v): %v", isRestart, err)
		}
	}

	// Subcase E: 3-hop chain m1 <- m2 <- m3 <- m4 settles across hops on CancelNode("m2").
	lmh := buildMultiHopSiblingLedger(t, 1500, true)
	if _, err := lmh.BorrowSoft("m1", "m2", "lh1", 400); err != nil {
		t.Fatalf("BorrowSoft lh1: %v", err)
	}
	if _, err := lmh.BorrowSoft("m2", "m3", "lh2", 300); err != nil {
		t.Fatalf("BorrowSoft lh2: %v", err)
	}
	if _, err := lmh.BorrowSoft("m3", "m4", "lh3", 300); err != nil {
		t.Fatalf("BorrowSoft lh3: %v", err)
	}
	for _, id := range []string{"m1", "m2", "m3"} {
		if _, err := lmh.RecordSpend(SpendInput{
			RequestID: "req_3hop_" + id,
			NodeID:    id,
			Usage:     UsageCounters{InputTokens: 400, TotalsIncludeCached: true, TotalsIncludeThinking: true},
		}); err != nil {
			t.Fatalf("RecordSpend(%s): %v", id, err)
		}
	}
	if err := lmh.CancelNode("m2"); err != nil {
		t.Fatalf("CancelNode m2 3-hop: %v", err)
	}
	if err := lmh.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation 3-hop: %v", err)
	}

	// Subcase F: Cycle prevention even when donor has ample spare soft capacity.
	lcyc := buildTestBudgetHierarchy(t)
	if _, err := lcyc.BorrowSoft("mem_w1", "mem_w2", "b_fwd", 200); err != nil {
		t.Fatalf("BorrowSoft b_fwd: %v", err)
	}
	if _, err := lcyc.BorrowSoft("mem_w2", "mem_w1", "b_cyc", 100); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expected ErrPolicyDenied on circular borrow even with spare capacity, got %v", err)
	}
}

func TestBudgetBorrowingParentChildLendingConservation(t *testing.T) {
	// Case 1: Exact Gen-3 witness counterexample must fail closed in AllocateChild
	// when a parent tries to sub-allocate temporary borrowedUnits above its base AllocatedUnits.
	setupPools := func() *BudgetLedger {
		l, err := NewBudgetLedger(BudgetNodeConfig{
			NodeID:         "root_bp",
			ScopeID:        "scope_bp",
			Level:          BudgetLevelRoot,
			Metering:       MeteringToken,
			AllocatedUnits: 1000,
		})
		if err != nil {
			t.Fatalf("NewBudgetLedger: %v", err)
		}
		for _, p := range []BudgetNodeConfig{
			{NodeID: "pool1", ParentID: "root_bp", ScopeID: "scope_p1", Level: BudgetLevelWorkerPool, Metering: MeteringToken, AllocatedUnits: 500, SoftBorrowLimit: 500, AllowLend: true},
			{NodeID: "pool2", ParentID: "root_bp", ScopeID: "scope_p2", Level: BudgetLevelWorkerPool, Metering: MeteringToken, AllocatedUnits: 200, SoftBorrowLimit: 800, AllowLend: true},
			{NodeID: "pool3", ParentID: "root_bp", ScopeID: "scope_p3", Level: BudgetLevelWorkerPool, Metering: MeteringToken, AllocatedUnits: 300, AllowLend: true},
		} {
			if _, err := l.AllocateChild(p); err != nil {
				t.Fatalf("AllocateChild(%s): %v", p.NodeID, err)
			}
		}
		return l
	}

	l1 := setupPools()
	if _, err := l1.AllocateChild(BudgetNodeConfig{
		NodeID:         "child1",
		ParentID:       "pool1",
		ScopeID:        "scope_c1",
		Level:          BudgetLevelMember,
		Metering:       MeteringToken,
		AllocatedUnits: 500,
		AllowLend:      true,
	}); err != nil {
		t.Fatalf("AllocateChild child1: %v", err)
	}
	if _, err := l1.BorrowSoft("pool1", "pool3", "l_in", 300); err != nil {
		t.Fatalf("BorrowSoft pool1<-pool3: %v", err)
	}
	// Attempting to sub-allocate temporary borrowedUnits (300) into child1b when
	// pool1.AllocatedUnits (500) is already fully allocated to child1 (500) must fail closed.
	if _, err := l1.AllocateChild(BudgetNodeConfig{
		NodeID:         "child1b",
		ParentID:       "pool1",
		ScopeID:        "scope_c1b",
		Level:          BudgetLevelMember,
		Metering:       MeteringToken,
		AllocatedUnits: 300,
		AllowLend:      true,
	}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded sub-allocating temporary borrowedUnits into child1b, got %v", err)
	}
	if err := l1.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation l1: %v", err)
	}

	// Case 2: Valid borrowing parent with two base-backed sibling children (300 + 200 <= 500)
	// where pool1 borrows 300 and spends 300 directly while children soft-lend to pool2 and
	// settle via ReturnBorrow and CancelNode — preserves child<=parent and AllocatedUnits>=0.
	for _, useCancel := range []bool{false, true} {
		l2 := setupPools()
		for _, c := range []BudgetNodeConfig{
			{NodeID: "child_a", ParentID: "pool1", ScopeID: "scope_ca", Level: BudgetLevelMember, Metering: MeteringToken, AllocatedUnits: 300, AllowLend: true},
			{NodeID: "child_b", ParentID: "pool1", ScopeID: "scope_cb", Level: BudgetLevelMember, Metering: MeteringToken, AllocatedUnits: 200, AllowLend: true},
		} {
			if _, err := l2.AllocateChild(c); err != nil {
				t.Fatalf("AllocateChild(%s): %v", c.NodeID, err)
			}
		}
		if _, err := l2.BorrowSoft("pool1", "pool3", "l_in_p1", 300); err != nil {
			t.Fatalf("BorrowSoft pool1<-pool3: %v", err)
		}
		if _, err := l2.RecordSpend(SpendInput{
			RequestID: "req_p1_direct",
			NodeID:    "pool1",
			Usage:     UsageCounters{InputTokens: 300, TotalsIncludeCached: true, TotalsIncludeThinking: true},
		}); err != nil {
			t.Fatalf("RecordSpend pool1: %v", err)
		}
		if _, err := l2.BorrowSoft("pool2", "child_a", "l_ca", 300); err != nil {
			t.Fatalf("BorrowSoft pool2<-child_a: %v", err)
		}
		if _, err := l2.BorrowSoft("pool2", "child_b", "l_cb", 200); err != nil {
			t.Fatalf("BorrowSoft pool2<-child_b: %v", err)
		}
		if _, err := l2.RecordSpend(SpendInput{
			RequestID: "req_p2_spend",
			NodeID:    "pool2",
			Usage:     UsageCounters{InputTokens: 700, TotalsIncludeCached: true, TotalsIncludeThinking: true},
		}); err != nil {
			t.Fatalf("RecordSpend pool2: %v", err)
		}

		if useCancel {
			if err := l2.CancelNode("child_a"); err != nil {
				t.Fatalf("CancelNode child_a: %v", err)
			}
		} else {
			if err := l2.ReturnBorrow("l_ca"); err != nil {
				t.Fatalf("ReturnBorrow l_ca: %v", err)
			}
		}
		p1AfterA, _ := l2.Node("pool1")
		cbAfterA, _ := l2.Node("child_b")
		if p1AfterA.AllocatedUnits < 0 || cbAfterA.AllocatedUnits > p1AfterA.AllocatedUnits || p1AfterA.AllocatedUnits != 200 {
			t.Fatalf("parent invariant broken after first child settle (cancel=%v): pool1=%+v child_b=%+v", useCancel, p1AfterA, cbAfterA)
		}
		if err := l2.VerifyConservation(); err != nil {
			t.Fatalf("VerifyConservation after child_a settle (cancel=%v): %v", useCancel, err)
		}

		if useCancel {
			if err := l2.CancelNode("child_b"); err != nil {
				t.Fatalf("CancelNode child_b: %v", err)
			}
		} else {
			if err := l2.ReturnBorrow("l_cb"); err != nil {
				t.Fatalf("ReturnBorrow l_cb: %v", err)
			}
		}
		p1AfterB, _ := l2.Node("pool1")
		if p1AfterB.AllocatedUnits < 0 || p1AfterB.AllocatedUnits != 0 {
			t.Fatalf("expected pool1 AllocatedUnits==0 (never negative) after child_b settle, got %d", p1AfterB.AllocatedUnits)
		}
		if err := l2.VerifyConservation(); err != nil {
			t.Fatalf("VerifyConservation after child_b settle (cancel=%v): %v", useCancel, err)
		}

		if err := l2.CancelNode("pool1"); err != nil {
			t.Fatalf("CancelNode pool1: %v", err)
		}
		p1Closed, _ := l2.Node("pool1")
		p3Closed, _ := l2.Node("pool3")
		if p1Closed.AllocatedUnits != 300 || p3Closed.AllocatedUnits != 0 {
			t.Fatalf("expected pool1=300 pool3=0 after pool1 close, got pool1=%+v pool3=%+v", p1Closed, p3Closed)
		}
		if err := l2.VerifyConservation(); err != nil {
			t.Fatalf("VerifyConservation final (cancel=%v): %v", useCancel, err)
		}
	}
}

func TestBudgetAtomicCancelRestartOnFailure(t *testing.T) {
	ledger := buildTestBudgetHierarchy(t)
	// Give mem_w2 an active child generation holding 1000 units and spending 900.
	if _, err := ledger.AllocateChild(BudgetNodeConfig{
		NodeID:         "gen_w2_1",
		ParentID:       "mem_w2",
		ScopeID:        "scope_gen_w2_1",
		Level:          BudgetLevelTaskGen,
		Metering:       MeteringToken,
		AllocatedUnits: 1000,
	}); err != nil {
		t.Fatalf("AllocateChild gen_w2_1: %v", err)
	}
	if _, err := ledger.RecordSpend(SpendInput{
		RequestID: "req_gen_w2_1",
		NodeID:    "gen_w2_1",
		Usage:     UsageCounters{InputTokens: 900, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend gen_w2_1: %v", err)
	}

	// mem_w2 lends 400 to mem_w1; mem_w1 spends 2300 (consumes 300 from mem_w2).
	if _, err := ledger.BorrowSoft("mem_w1", "mem_w2", "b_atomic", 400); err != nil {
		t.Fatalf("BorrowSoft: %v", err)
	}
	for _, cid := range []string{"tool_w1_1", "phase_w1_1", "gen_w1_1"} {
		if err := ledger.CompleteNode(cid); err != nil {
			t.Fatalf("CompleteNode(%s): %v", cid, err)
		}
	}
	if _, err := ledger.RecordSpend(SpendInput{
		RequestID: "req_m1_atomic",
		NodeID:    "mem_w1",
		Usage:     UsageCounters{InputTokens: 2300, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend mem_w1: %v", err)
	}

	// Simulate an AllowOverrun spend on mem_w2 leaving only 200 < 300 available to settle mem_w1.
	if _, err := ledger.RecordSpend(SpendInput{
		RequestID:    "req_m2_overrun",
		NodeID:       "mem_w2",
		AllowOverrun: true,
		Usage:        UsageCounters{InputTokens: 900, TotalsIncludeCached: true, TotalsIncludeThinking: true},
	}); err != nil {
		t.Fatalf("RecordSpend AllowOverrun: %v", err)
	}
	revBefore := ledger.Revision()

	// CancelNode("mem_w2") and RestartNode("mem_w2") must fail atomically with ZERO partial mutation.
	if err := ledger.CancelNode("mem_w2"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded on overrun donor CancelNode, got %v", err)
	}
	if err := ledger.RestartNode("mem_w2"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded on overrun donor RestartNode, got %v", err)
	}

	genSnap, _ := ledger.Node("gen_w2_1")
	m2Snap, _ := ledger.Node("mem_w2")
	m1Snap, _ := ledger.Node("mem_w1")
	if ledger.Revision() != revBefore ||
		genSnap.State != BudgetNodeActive || genSnap.AllocatedUnits != 1000 ||
		m2Snap.State != BudgetNodeActive || m2Snap.RestartCount != 0 || m2Snap.LentUnits != 400 ||
		m1Snap.BorrowedUnits != 400 {
		t.Fatalf("failed Cancel/Restart leaked partial state mutation: rev=%d/%d gen=%+v m2=%+v m1=%+v",
			ledger.Revision(), revBefore, genSnap, m2Snap, m1Snap)
	}
	if err := ledger.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after rolled-back closes: %v", err)
	}
}
