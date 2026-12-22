package contextelastic

import (
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"slices"
	"strings"
	"testing"
	"time"
)

func testAdmissionSnapshot(now time.Time, role string) ContextSnapshot {
	arm, err := ArmMaskFor(ArmD)
	if err != nil {
		panic(err)
	}
	return ContextSnapshot{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     VocabularyDigest(),
		SnapshotID:           "snap_adm_01",
		TriggerPoint:         TriggerPreInclusion,
		EventID:              "evt_adm_01",
		StreamSeq:            1,
		SessionIncarnation:   "sess_adm_01",
		ScopeID:              "scope_worker_01",
		TaskID:               "task_adm_01",
		TaskGeneration:       1,
		LogicalTurn:          3,
		ToolRound:            1,
		NodePhase:            "implement",
		PlanHead:             "plan_head_01",
		AuthorityEpoch:       1,
		PolicyRevision:       "pol_v1",
		ModelRevision:        "cat_v1",
		PriceRevision:        "price_v1",
		CapabilityRevision:   1,
		WorkingSetRevision:   7,
		BudgetRevision:       2,
		Mode:                 ModeExperiment,
		Arm:                  arm,
		Metering:             MeteringToken,
		HostSurface:          HostDirectBuilder,
		Role:                 role,
		ObservedCoveragePct:  100,
		ActiveBlockCount:     4,
		ActiveTokensEstimate: 1200,
		HardWindowTokens:     32000,
		ElasticTargetTokens:  16000,
		ObservedAt:           now,
		TrustedSource:        true,
	}
}

func testScopeHandle(now time.Time, scopeID, handleID, kind string, ver uint64) *ScopeHandle {
	return &ScopeHandle{
		HandleID:      handleID,
		ScopeID:       scopeID,
		SourceKind:    kind,
		SourceVersion: ver,
		OriginRole:    "worker",
		Purpose:       "implementation",
		Trust:         TrustObserved,
		ExpiresAt:     now.Add(1 * time.Hour),
	}
}

func TestAdmissionZeroIODBLockImports(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "admission.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	forbidden := map[string]bool{
		"os":           true,
		"io":           true,
		"net":          true,
		"net/http":     true,
		"database/sql": true,
		"sync":         true,
		"sync/atomic":  true,
		"os/exec":      true,
	}
	for _, imp := range f.Imports {
		p := strings.Trim(imp.Path.Value, `"`)
		if forbidden[p] || strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2") {
			t.Fatalf("admission.go must remain pure zero-I/O zero-lock leaf, found import %q", p)
		}
	}
}

func TestBuildSuccessRendererDeterministicAndPassThrough(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_build_01", "build_output", 4)

	var rawLines []string
	for i := 0; i < 60; i++ {
		rawLines = append(rawLines, fmt.Sprintf("compiling package/unit_%02d: ok", i))
	}
	rawLines = append(rawLines, "pkg/foo.go:12: warning: deprecated helper call")
	rawLines = append(rawLines, "pkg/bar.go:19: warning: unused local alias")
	rawBuild := strings.Join(rawLines, "\n")

	r := BuildSuccessRenderer{MaxWarnings: 1}
	res, err := r.Render(now, snap, hdl, BuildSuccessInput{
		RawOutput:        rawBuild,
		Succeeded:        true,
		TargetLabel:      "nectere_pkg",
		OutputRefs:       []string{"bin_artifact_01"},
		RestoreAvailable: true,
		Purpose:          "implementation",
	})
	if err != nil {
		t.Fatalf("Render build success: %v", err)
	}
	if !res.Shortened || res.Outcome != AdmissionShortened || res.Action != ActionAdmit {
		t.Fatalf("expected shortened admission, got shortened=%v outcome=%s action=%s", res.Shortened, res.Outcome, res.Action)
	}
	if res.OriginalExtent.Bytes != int64(len(rawBuild)) || res.OriginalExtent.Lines != 62 || res.OriginalExtent.Tokens <= res.ProjectedTokens {
		t.Fatalf("unexpected original extent: %+v vs projected %d", res.OriginalExtent, res.ProjectedTokens)
	}
	if res.OmittedCount <= 0 {
		t.Fatalf("expected omitted_count > 0, got %d", res.OmittedCount)
	}
	if !strings.Contains(res.RenderedText, "shortened=true") ||
		!strings.Contains(res.RenderedText, "original_extent=") ||
		!strings.Contains(res.RenderedText, "omitted_count=") ||
		!strings.Contains(res.RenderedText, "warning: deprecated helper call") ||
		!strings.Contains(res.RetrievalInstruction, hdl.HandleID) {
		t.Fatalf("missing required metadata/warnings/retrieval in rendered build view:\n%s", res.RenderedText)
	}
	if res.BlockMeta == nil || res.BlockMeta.Validate() != nil || !res.BlockMeta.Shortened {
		t.Fatalf("invalid BlockMeta: %+v", res.BlockMeta)
	}
	if res.BlockOp == nil || res.BlockOp.Validate() != nil || res.BlockOp.Op != BlockOpAdmitView {
		t.Fatalf("invalid BlockOp: %+v", res.BlockOp)
	}

	// Already tiny successful build output with no savings passes through unchanged.
	tinyRes, err := r.Render(now, snap, hdl, BuildSuccessInput{
		RawOutput:        "ok pkg/tiny",
		Succeeded:        true,
		RestoreAvailable: true,
		Purpose:          "implementation",
	})
	if err != nil {
		t.Fatalf("tiny Render error: %v", err)
	}
	if tinyRes.Shortened || tinyRes.Outcome != AdmissionPassThrough || tinyRes.RetrievalInstruction != "" {
		t.Fatalf("expected tiny build output to pass through unchanged, got %+v", tinyRes)
	}

	// Pass-through cases: exact-content, partial, malformed, unknown, unclassified error, failed build, irrecoverable.
	passCases := map[string]struct {
		hdl *ScopeHandle
		in  BuildSuccessInput
	}{
		"exact_content": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, ExactContentRequested: true},
		},
		"partial": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, Partial: true},
		},
		"malformed": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, Malformed: true},
		},
		"unknown_format": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, UnknownFormat: true},
		},
		"unclassified_error": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, HasUnclassifiedError: true},
		},
		"build_failed_flag": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: false, RestoreAvailable: true},
		},
		"raw_panic_embedded": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild + "\npanic: unexpected compiler state", Succeeded: true, RestoreAvailable: true},
		},
		"incomplete_group": {
			hdl: hdl,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, IncompleteGroup: true},
		},
		"nil_handle": {
			hdl: nil,
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true},
		},
		"no_store_handle": {
			hdl: &ScopeHandle{HandleID: "hdl_ns", ScopeID: snap.ScopeID, SourceKind: "build", SourceVersion: 1, OriginRole: "worker", Purpose: "implementation", Trust: TrustObserved, NoStore: true},
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true},
		},
		"revoked_handle": {
			hdl: &ScopeHandle{HandleID: "hdl_rev", ScopeID: snap.ScopeID, SourceKind: "build", SourceVersion: 1, OriginRole: "worker", Purpose: "implementation", Trust: TrustObserved, Revoked: true},
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true},
		},
		"expired_handle": {
			hdl: &ScopeHandle{HandleID: "hdl_exp", ScopeID: snap.ScopeID, SourceKind: "build", SourceVersion: 1, OriginRole: "worker", Purpose: "implementation", Trust: TrustObserved, ExpiresAt: now.Add(-time.Minute)},
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true},
		},
		"wrong_scope": {
			hdl: testScopeHandle(now, "other_scope", "hdl_other", "build", 1),
			in:  BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true},
		},
	}
	for name, tc := range passCases {
		got, err := r.Render(now, snap, tc.hdl, tc.in)
		if err != nil {
			t.Fatalf("%s: Render error: %v", name, err)
		}
		if got.Shortened || got.Outcome != AdmissionPassThrough || got.RenderedText != tc.in.RawOutput || got.OmittedCount != 0 {
			t.Errorf("%s: expected unchanged pass-through, got outcome=%s shortened=%v omitted=%d", name, got.Outcome, got.Shortened, got.OmittedCount)
		}
	}

	// Hard limit overflow on unshortenable build emits BlockHardLimit without silent truncation.
	blocked, err := r.Render(now, snap, hdl, BuildSuccessInput{
		RawOutput:             rawBuild,
		Succeeded:             true,
		ExactContentRequested: true,
		RestoreAvailable:      true,
		HardLimitTokens:       50,
	})
	if err != nil {
		t.Fatalf("hard limit block failed: %v", err)
	}
	if !blocked.Blocked || blocked.Outcome != AdmissionBlockHardLimit || blocked.Action != ActionBlock || blocked.HardLimit == nil {
		t.Fatalf("expected BlockHardLimit, got %+v", blocked)
	}
	if blocked.HardLimit.Validate() != nil || !blocked.HardLimit.CursorBlocked {
		t.Fatalf("invalid BlockHardLimit: %+v", blocked.HardLimit)
	}
}

func TestFailedTestRendererPreservesAllFailureIDsAndLastLine(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_test_01", "test_output", 2)

	var lines []string
	for i := 0; i < 400; i++ {
		lines = append(lines, fmt.Sprintf("=== RUN   TestPass%03d\n--- PASS: TestPass%03d (0.00s)", i, i))
	}
	// Put one failure in the middle and another on the very last line.
	lines = append(lines, "=== RUN   TestMiddleFailure")
	lines = append(lines, "--- FAIL: TestMiddleFailure (0.01s)")
	lines = append(lines, "    middle_test.go:42: expected status=ok, got fail")
	lines = append(lines, "=== RUN   TestPassFinal")
	lines = append(lines, "--- PASS: TestPassFinal (0.00s)")
	lines = append(lines, "--- FAIL: TestLastLineConstraint (0.02s)")
	rawLog := strings.Join(lines, "\n")

	res, err := (FailedTestRenderer{}).Render(now, snap, hdl, FailedTestInput{
		RawOutput:        rawLog,
		RestoreAvailable: true,
		Purpose:          "implementation",
	})
	if err != nil {
		t.Fatalf("FailedTestRenderer error: %v", err)
	}
	if !res.Shortened || res.Outcome != AdmissionShortened {
		t.Fatalf("expected shortened test output, got outcome=%s", res.Outcome)
	}
	if res.OriginalExtent.Items != 2 || res.OmittedCount < 400 {
		t.Fatalf("expected 2 failures and >=400 omitted lines, got items=%d omitted=%d", res.OriginalExtent.Items, res.OmittedCount)
	}
	for _, want := range []string{"TestMiddleFailure", "middle_test.go:42: expected status=ok, got fail", "TestLastLineConstraint", hdl.HandleID, "shortened=true", "original_extent=", "omitted_count="} {
		if !strings.Contains(res.RenderedText, want) {
			t.Fatalf("rendered failed test missing %q:\n%s", want, res.RenderedText)
		}
	}
	if !strings.Contains(res.RetrievalInstruction, hdl.HandleID) {
		t.Fatalf("missing handle in retrieval instruction: %q", res.RetrievalInstruction)
	}

	// Unclassified crash with zero failure IDs passes through unchanged.
	crashRes, err := (FailedTestRenderer{}).Render(now, snap, hdl, FailedTestInput{
		RawOutput:        "panic: runtime segfault\nFAIL\tpkg/crash\t0.001s",
		RestoreAvailable: true,
	})
	if err != nil {
		t.Fatalf("crash pass-through error: %v", err)
	}
	if crashRes.Shortened || crashRes.Outcome != AdmissionPassThrough {
		t.Fatalf("unclassified test crash must pass through unchanged, got %+v", crashRes)
	}

	// Malformed structured failure (missing FailureID) and partial/exact/irrecoverable cases pass through unchanged.
	for name, tc := range map[string]struct {
		hdl *ScopeHandle
		in  FailedTestInput
	}{
		"empty_failure_id": {hdl: hdl, in: FailedTestInput{RawOutput: rawLog, Failures: []TestFailure{{FailureID: "", Excerpt: "bad"}}, RestoreAvailable: true}},
		"exact_content":    {hdl: hdl, in: FailedTestInput{RawOutput: rawLog, RestoreAvailable: true, ExactContentRequested: true}},
		"partial":          {hdl: hdl, in: FailedTestInput{RawOutput: rawLog, RestoreAvailable: true, Partial: true}},
		"malformed":        {hdl: hdl, in: FailedTestInput{RawOutput: rawLog, RestoreAvailable: true, Malformed: true}},
		"unknown_format":   {hdl: hdl, in: FailedTestInput{RawOutput: rawLog, RestoreAvailable: true, UnknownFormat: true}},
		"irrecoverable":    {hdl: nil, in: FailedTestInput{RawOutput: rawLog, RestoreAvailable: false}},
	} {
		got, err := (FailedTestRenderer{}).Render(now, snap, tc.hdl, tc.in)
		if err != nil {
			t.Fatalf("FailedTestRenderer %s error: %v", name, err)
		}
		if got.Shortened || got.Outcome != AdmissionPassThrough || got.RenderedText != tc.in.RawOutput {
			t.Errorf("FailedTestRenderer %s must pass through unchanged, got %+v", name, got)
		}
	}

	// Tight hard limit over mandatory failure IDs/excerpts emits BlockHardLimit instead of dropping any failure ID.
	hlRes, err := (FailedTestRenderer{}).Render(now, snap, hdl, FailedTestInput{
		RawOutput:        rawLog,
		RestoreAvailable: true,
		HardLimitTokens:  20,
	})
	if err != nil {
		t.Fatalf("hard limit error: %v", err)
	}
	if !hlRes.Blocked || hlRes.Outcome != AdmissionBlockHardLimit || hlRes.HardLimit == nil {
		t.Fatalf("expected BlockHardLimit when failure IDs exceed window, got %+v", hlRes)
	}
}

func TestUnchangedReadDeduperExactVersionAndMismatchGuards(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_read_01", "file_read", 7)
	body := strings.Repeat("func deterministicExample() int { return 42 }\n", 40)

	// Case 1: still visible in working set without needing external handle.
	resVisible, err := (UnchangedReadDeduper{}).Render(now, snap, nil, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             7,
		CurrentVersion:           7,
		PriorDigest:              "abc123",
		CurrentDigest:            "abc123",
		StillVisibleInWorkingSet: true,
	})
	if err != nil {
		t.Fatalf("still-visible dedupe error: %v", err)
	}
	if !resVisible.Shortened || resVisible.Outcome != AdmissionDeduped {
		t.Fatalf("expected AdmissionDeduped, got %+v", resVisible)
	}
	if !strings.Contains(resVisible.RenderedText, "blk_prior_01") || !strings.Contains(resVisible.RetrievalInstruction, "blk_prior_01") {
		t.Fatalf("expected prior block reference in dedupe view: %s", resVisible.RenderedText)
	}

	// Case 2: not still visible, but authorized restorable handle at exact version.
	resHandle, err := (UnchangedReadDeduper{}).Render(now, snap, hdl, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             7,
		CurrentVersion:           7,
		StillVisibleInWorkingSet: false,
		RestoreAvailable:         true,
	})
	if err != nil {
		t.Fatalf("restorable dedupe error: %v", err)
	}
	if !resHandle.Shortened || resHandle.Outcome != AdmissionDeduped || resHandle.BlockOp == nil || resHandle.BlockOp.Op != BlockOpDedupe {
		t.Fatalf("expected restorable dedupe with BlockOpDedupe, got %+v", resHandle)
	}

	// Case 3: file version changed -> pass through unchanged.
	resChanged, err := (UnchangedReadDeduper{}).Render(now, snap, hdl, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             6,
		CurrentVersion:           7,
		StillVisibleInWorkingSet: true,
		RestoreAvailable:         true,
	})
	if err != nil {
		t.Fatalf("changed version error: %v", err)
	}
	if resChanged.Shortened || resChanged.Outcome != AdmissionPassThrough || resChanged.RenderedText != body {
		t.Fatalf("changed version must pass through unchanged, got %+v", resChanged)
	}

	// Case 4: digest mismatch -> pass through unchanged.
	resDigest, err := (UnchangedReadDeduper{}).Render(now, snap, hdl, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             7,
		CurrentVersion:           7,
		PriorDigest:              "digest_old",
		CurrentDigest:            "digest_new",
		StillVisibleInWorkingSet: true,
		RestoreAvailable:         true,
	})
	if err != nil {
		t.Fatalf("digest mismatch error: %v", err)
	}
	if resDigest.Shortened || resDigest.Outcome != AdmissionPassThrough {
		t.Fatalf("digest mismatch must pass through unchanged")
	}

	// Case 5: stale handle version or exact-content request or verifier role -> pass through unchanged.
	staleHdl := testScopeHandle(now, snap.ScopeID, "hdl_stale", "file_read", 6)
	resStale, _ := (UnchangedReadDeduper{}).Render(now, snap, staleHdl, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             7,
		CurrentVersion:           7,
		StillVisibleInWorkingSet: true,
		RestoreAvailable:         true,
	})
	if resStale.Shortened {
		t.Fatalf("stale handle version must pass through unchanged")
	}
	resExact, _ := (UnchangedReadDeduper{}).Render(now, snap, hdl, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             7,
		CurrentVersion:           7,
		StillVisibleInWorkingSet: true,
		RestoreAvailable:         true,
		ExactContentRequested:    true,
	})
	if resExact.Shortened {
		t.Fatalf("exact-content request must pass through unchanged")
	}
}

func TestBoardDeltaAdmitterPreservesObligationsAndCursorSafety(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_board_01", "board_delta", 9)

	passiveBody := strings.Repeat("status idle telemetry heartbeat detail ", 4)
	entries := []BoardDeltaEntry{
		{Seq: 10, EntryID: "e10", Kind: "system", Action: "heartbeat", Intent: "fyi", Author: "sys", Silent: true, DedupeKey: "hb", RenderedText: passiveBody + "alpha"},
		{Seq: 11, EntryID: "e11", Kind: "system", Action: "heartbeat", Intent: "fyi", Author: "sys", Silent: true, DedupeKey: "hb", RenderedText: passiveBody + "beta"},
		{Seq: 12, EntryID: "e12", Kind: "system", Action: "heartbeat", Intent: "fyi", Author: "sys", Silent: true, DedupeKey: "hb", RenderedText: passiveBody + "gamma"},
		{Seq: 12, EntryID: "e12b", Kind: "system", Action: "fyi_note", Intent: "fyi", Author: "peer", Silent: true, RenderedText: passiveBody + "unique_passive"},
		{Seq: 13, EntryID: "e13", Kind: "chat", Action: "post", Intent: "request_reply", Author: "coord", MentionsMe: true, RenderedText: "@worker_a please confirm interface"},
		{Seq: 14, EntryID: "e14", Kind: "chat", Action: "correction", Intent: "critique", Author: "coord", IsCorrection: true, RenderedText: "Correction: keep timeout at 30s"},
		{Seq: 15, EntryID: "e15", Kind: "commitment", Action: "witness_reviewed", Intent: "critique", Author: "ver1", IsReview: true, RenderedText: "Witness blocked on missing edge test"},
		{Seq: 16, EntryID: "e16", Kind: "commitment", Action: "accord_ballot", Intent: "contract", Author: "coord", IsBallot: true, RenderedText: "Cast Accord ballot on gate_01"},
	}

	res, err := (BoardDeltaAdmitter{}).Render(now, snap, hdl, BoardDeltaInput{
		Entries:          entries,
		PriorCursorSeq:   9,
		RestoreAvailable: true,
	})
	if err != nil {
		t.Fatalf("BoardDeltaAdmitter error: %v", err)
	}
	if !res.Shortened || res.OmittedCount != 2 || res.OmittedObligations != 0 {
		t.Fatalf("expected 2 deduplicated passive entries and 0 omitted obligations, got shortened=%v omitted=%d ob=%d", res.Shortened, res.OmittedCount, res.OmittedObligations)
	}
	if !res.CursorAdvanceAllowed || res.NextCursorSeq != 16 {
		t.Fatalf("expected cursor advance to 16 when all obligations preserved, got allowed=%v seq=%d", res.CursorAdvanceAllowed, res.NextCursorSeq)
	}
	for _, mustKeep := range []string{"@worker_a please confirm", "Correction: keep timeout at 30s", "Witness blocked on missing edge test", "Cast Accord ballot on gate_01", "gamma", "shortened=true", "original_extent=", "omitted_count="} {
		if !strings.Contains(res.RenderedText, mustKeep) {
			t.Fatalf("missing obligation or metadata %q in:\n%s", mustKeep, res.RenderedText)
		}
	}

	// Tight TargetTokens collapses excess passive items while keeping ALL mandatory obligations.
	tightRes, err := (BoardDeltaAdmitter{}).Render(now, snap, hdl, BoardDeltaInput{
		Entries:          entries,
		PriorCursorSeq:   9,
		RestoreAvailable: true,
		TargetTokens:     120,
	})
	if err != nil {
		t.Fatalf("tight TargetTokens board delta error: %v", err)
	}
	if !tightRes.Shortened || tightRes.OmittedCount < 3 || tightRes.OmittedObligations != 0 {
		t.Fatalf("expected >=3 passive omissions under tight target with 0 omitted obligations, got omitted=%d ob=%d", tightRes.OmittedCount, tightRes.OmittedObligations)
	}
	for _, mustKeep := range []string{"@worker_a please confirm", "Correction: keep timeout at 30s", "Witness blocked on missing edge test", "Cast Accord ballot on gate_01"} {
		if !strings.Contains(tightRes.RenderedText, mustKeep) {
			t.Fatalf("tight target dropped mandatory obligation %q", mustKeep)
		}
	}

	// Hard-limit overflow on mandatory obligations must emit BlockHardLimit and NEVER advance cursor.
	blocked, err := (BoardDeltaAdmitter{}).Render(now, snap, hdl, BoardDeltaInput{
		Entries:          entries,
		PriorCursorSeq:   9,
		RestoreAvailable: true,
		HardLimitTokens:  30,
	})
	if err != nil {
		t.Fatalf("hard limit board delta error: %v", err)
	}
	if !blocked.Blocked || blocked.Outcome != AdmissionBlockHardLimit || blocked.CursorAdvanceAllowed || blocked.NextCursorSeq != 9 || blocked.OmittedObligations != 0 {
		t.Fatalf("expected BlockHardLimit with cursor frozen at 9 and omitted_obligations=0, got blocked=%v outcome=%s allowed=%v next=%d ob=%d",
			blocked.Blocked, blocked.Outcome, blocked.CursorAdvanceAllowed, blocked.NextCursorSeq, blocked.OmittedObligations)
	}

	// Unknown / partial entry inside delta prevents cursor advance and is never omitted.
	withUnknown := append(slices.Clone(entries), BoardDeltaEntry{Seq: 17, EntryID: "e17", Kind: "unknown", Action: "unknown", IsUnknown: true, RenderedText: "opaque extension payload"})
	unkRes, err := (BoardDeltaAdmitter{}).Render(now, snap, hdl, BoardDeltaInput{
		Entries:          withUnknown,
		PriorCursorSeq:   9,
		RestoreAvailable: true,
	})
	if err != nil {
		t.Fatalf("unknown entry delta error: %v", err)
	}
	if !strings.Contains(unkRes.RenderedText, "opaque extension payload") || unkRes.CursorAdvanceAllowed || unkRes.NextCursorSeq != 9 {
		t.Fatalf("unknown entry must remain preserved and keep cursor at 9, got allowed=%v seq=%d", unkRes.CursorAdvanceAllowed, unkRes.NextCursorSeq)
	}
}

func TestEvaluateAdmissionModesArmsCapsAndPrivacy(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_eval_01", "build_output", 3)

	// Build output with synthetic sensitive-looking tokens inside raw build log to verify telemetry redaction.
	raw := strings.Repeat("build step ok\n", 40) +
		"warning: deprecated symbol in /workspace/repo/secret.go contact owner@example.com bearer sk-proj-1234567890abcdef"

	req := AdmissionRequest{
		Kind:   AdmissionKindBuildSuccess,
		Handle: hdl,
		BuildSuccess: &BuildSuccessInput{
			RawOutput:        raw,
			Succeeded:        true,
			RestoreAvailable: true,
		},
	}

	fullCaps := NewHostCapabilities(HostDirectBuilder, "worker")
	fullCaps.ObserveTurn = true
	fullCaps.AdmitOwned = true
	fullCaps.RestoreRef = true
	fullCaps.VerifyEffect = true

	armA, _ := ArmMaskFor(ArmA)
	armD, _ := ArmMaskFor(ArmD)

	// 1. ModeOff preserves unchanged output and sets ModeOff.
	polOff, err := NewAdmissionPolicy("pol_v1", ModeOff, armD, fullCaps)
	if err != nil {
		t.Fatalf("NewAdmissionPolicy off: %v", err)
	}
	snapOff := snap.Clone()
	snapOff.Mode = ModeOff
	prevOff, err := EvaluateAdmission(polOff, snapOff, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission off: %v", err)
	}
	if prevOff.Mutated || prevOff.OutboundText != raw || prevOff.Decision.ReasonCodes[0] != ReasonModeOff {
		t.Fatalf("ModeOff must not mutate output, got mutated=%v reason=%v", prevOff.Mutated, prevOff.Decision.ReasonCodes)
	}

	// 2. ModeShadow records original vs projected size without mutating OutboundText or advancing cursor.
	polShadow, _ := NewAdmissionPolicy("pol_v1", ModeShadow, armD, fullCaps)
	snapShadow := snap.Clone()
	snapShadow.Mode = ModeShadow
	prevShadow, err := EvaluateAdmission(polShadow, snapShadow, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission shadow: %v", err)
	}
	if !prevShadow.ShadowOnly || prevShadow.Mutated || prevShadow.OutboundText != raw {
		t.Fatalf("ModeShadow must leave OutboundText unchanged, got shadow=%v mutated=%v", prevShadow.ShadowOnly, prevShadow.Mutated)
	}
	if prevShadow.PreviewBytes >= prevShadow.OriginalBytes || prevShadow.Result.CursorAdvanceAllowed {
		t.Fatalf("ModeShadow should record smaller preview (%d < %d) without advancing cursor", prevShadow.PreviewBytes, prevShadow.OriginalBytes)
	}

	// 3. ModeExperiment + ArmA (Admission=false) blocks admission mutation.
	polArmA, _ := NewAdmissionPolicy("pol_v1", ModeExperiment, armA, fullCaps)
	snapArmA := snap.Clone()
	snapArmA.Arm = armA
	prevArmA, err := EvaluateAdmission(polArmA, snapArmA, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission armA: %v", err)
	}
	if prevArmA.Mutated || prevArmA.OutboundText != raw || prevArmA.Decision.ReasonCodes[0] != ReasonArmDisallowed {
		t.Fatalf("ArmA must disallow admission mutation, got mutated=%v reason=%v", prevArmA.Mutated, prevArmA.Decision.ReasonCodes)
	}

	// 4. Missing CapAdmitOwned blocks mutation.
	noAdmitCaps := fullCaps.Clone()
	noAdmitCaps.AdmitOwned = false
	polNoCap, _ := NewAdmissionPolicy("pol_v1", ModeExperiment, armD, noAdmitCaps)
	prevNoCap, err := EvaluateAdmission(polNoCap, snap, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission noCap: %v", err)
	}
	if prevNoCap.Mutated || prevNoCap.OutboundText != raw || prevNoCap.Decision.ReasonCodes[0] != ReasonCapabilityMissing {
		t.Fatalf("missing CapAdmitOwned must pass through unchanged, got mutated=%v reason=%v", prevNoCap.Mutated, prevNoCap.Decision.ReasonCodes)
	}

	// 5. ModeExperiment + ArmD + full caps + clean boundary mutates outbound projection deterministically.
	polExp, _ := NewAdmissionPolicy("pol_v1", ModeExperiment, armD, fullCaps)
	prevExp, err := EvaluateAdmission(polExp, snap, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission exp: %v", err)
	}
	if !prevExp.Mutated || prevExp.ShadowOnly || prevExp.OutboundText == raw || prevExp.Decision.SelectedCandidate.Action != ActionAdmit {
		t.Fatalf("expected active experiment mutation, got mutated=%v shadow=%v action=%s", prevExp.Mutated, prevExp.ShadowOnly, prevExp.Decision.SelectedCandidate.Action)
	}
	if err := ValidatePublicText("decision.summary", prevExp.Decision.Summary); err != nil {
		t.Fatalf("Decision.Summary leaked unsafe text: %v", err)
	}
	if err := ValidatePublicText("retrieval", prevExp.Result.RetrievalInstruction); err != nil {
		t.Fatalf("RetrievalInstruction leaked unsafe text: %v", err)
	}

	// 6. Streaming or IncompleteGroup prevents mutation even in active experiment mode.
	prevStream, err := EvaluateAdmission(polExp, snap, AdmissionLiveState{Streaming: true}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission streaming: %v", err)
	}
	if prevStream.Mutated || prevStream.OutboundText != raw {
		t.Fatalf("streaming state must not mutate")
	}

	// 7. Verifier role stays unchanged even if policy/caps attempted.
	verSnap := testAdmissionSnapshot(now, "verifier")
	verCaps := NewHostCapabilities(HostDirectBuilder, "verifier")
	verCaps.ObserveTurn = true
	verPol, _ := NewAdmissionPolicy("pol_v1", ModeExperiment, armD, verCaps)
	prevVer, err := EvaluateAdmission(verPol, verSnap, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission verifier: %v", err)
	}
	if prevVer.Mutated || prevVer.OutboundText != raw {
		t.Fatalf("verifier must always receive original evidence unchanged")
	}

	// 8. Replay determinism check: identical inputs produce identical DecisionID and CanonicalDigest.
	prevExp2, err := EvaluateAdmission(polExp, snap, AdmissionLiveState{}, req)
	if err != nil {
		t.Fatalf("EvaluateAdmission repeat: %v", err)
	}
	d1, err := prevExp.Decision.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest 1: %v", err)
	}
	d2, err := prevExp2.Decision.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest 2: %v", err)
	}
	if prevExp.Decision.DecisionID != prevExp2.Decision.DecisionID || d1 != d2 {
		t.Fatalf("non-deterministic admission decision: %s vs %s", d1, d2)
	}
	_ = errors.New // keep errors import check satisfied cleanly if needed
}

func TestModeOffPreservesCursorNonAdvancement(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	snap.Mode = ModeOff
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_off_01", "board_delta", 2)

	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	polOff, err := NewAdmissionPolicy("pol_v1", ModeOff, snap.Arm, caps)
	if err != nil {
		t.Fatalf("NewAdmissionPolicy off: %v", err)
	}

	// ModeOff with unknown/partial board delta entry must keep CursorAdvanceAllowed == false.
	prevUnk, err := EvaluateAdmission(polOff, snap, AdmissionLiveState{}, AdmissionRequest{
		Kind:   AdmissionKindBoardDelta,
		Handle: hdl,
		BoardDelta: &BoardDeltaInput{
			PriorCursorSeq:   5,
			RestoreAvailable: true,
			Entries: []BoardDeltaEntry{
				{Seq: 6, EntryID: "e_unk", Kind: "unknown", Action: "unknown", IsUnknown: true, RenderedText: "unknown delta entry"},
			},
		},
	})
	if err != nil {
		t.Fatalf("EvaluateAdmission off unknown delta: %v", err)
	}
	if prevUnk.Result.CursorAdvanceAllowed || prevUnk.Result.NextCursorSeq != 5 {
		t.Fatalf("ModeOff must preserve CursorAdvanceAllowed=false for unknown delta, got allowed=%v seq=%d",
			prevUnk.Result.CursorAdvanceAllowed, prevUnk.Result.NextCursorSeq)
	}

	// ModeOff with IncompleteGroup=true must keep CursorAdvanceAllowed == false.
	prevInc, err := EvaluateAdmission(polOff, snap, AdmissionLiveState{IncompleteGroup: true}, AdmissionRequest{
		Kind:   AdmissionKindBuildSuccess,
		Handle: hdl,
		BuildSuccess: &BuildSuccessInput{
			RawOutput:        "ok pkg/a",
			Succeeded:        true,
			RestoreAvailable: true,
		},
	})
	if err != nil {
		t.Fatalf("EvaluateAdmission off incomplete group: %v", err)
	}
	if prevInc.Result.CursorAdvanceAllowed {
		t.Fatalf("ModeOff must preserve CursorAdvanceAllowed=false when IncompleteGroup=true")
	}
}

func TestFailedTestRendererUnattachedPanicPassThrough(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_panic_01", "test_output", 5)

	// Classified failure TestB followed by TestC with unattached panic must pass through unchanged.
	var lines []string
	for i := 0; i < 60; i++ {
		lines = append(lines, fmt.Sprintf("=== RUN   TestPass%02d\n--- PASS: TestPass%02d (0.00s)", i, i))
	}
	lines = append(lines,
		"=== RUN   TestB",
		"--- FAIL: TestB (0.01s)",
		"    b_test.go:10: expected 1, got 2",
		"=== RUN   TestC",
		"panic: runtime error: index out of range [3] with length 1",
		"FAIL\tpkg/foo\t0.02s",
	)
	panicLog := strings.Join(lines, "\n")

	res, err := (FailedTestRenderer{}).Render(now, snap, hdl, FailedTestInput{
		RawOutput:        panicLog,
		RestoreAvailable: true,
	})
	if err != nil {
		t.Fatalf("FailedTestRenderer panic pass-through error: %v", err)
	}
	if res.Shortened || res.Outcome != AdmissionPassThrough || res.RenderedText != panicLog {
		t.Fatalf("unattached panic after TestB must pass through unchanged, got shortened=%v outcome=%s", res.Shortened, res.Outcome)
	}

	// Valid classified failure followed by trailing FAIL\tpkg/foo summary (without unattached panic) still shortens cleanly.
	cleanLines := append(slices.Clone(lines[:len(lines)-3]), "FAIL\tpkg/foo\t0.02s")
	cleanLog := strings.Join(cleanLines, "\n")
	cleanRes, err := (FailedTestRenderer{}).Render(now, snap, hdl, FailedTestInput{
		RawOutput:        cleanLog,
		RestoreAvailable: true,
	})
	if err != nil {
		t.Fatalf("FailedTestRenderer clean summary error: %v", err)
	}
	if !cleanRes.Shortened || !strings.Contains(cleanRes.RenderedText, "TestB") {
		t.Fatalf("expected clean shortening with trailing FAIL summary, got %+v", cleanRes)
	}
}

func TestUnchangedReadVisibleWithNonRestorableHandleOmitsRestoreRef(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	snap := testAdmissionSnapshot(now, "worker")
	hdl := testScopeHandle(now, snap.ScopeID, "hdl_nonrestorable", "file_read", 7)
	body := strings.Repeat("func example() int { return 7 }\n", 40)

	// StillVisibleInWorkingSet=true, but RestoreAvailable=false (or purpose mismatch):
	// dedupe via still-visible block only and do NOT emit restore_ref for non-restorable handle.
	res, err := (UnchangedReadDeduper{}).Render(now, snap, hdl, UnchangedReadInput{
		RawOutput:                body,
		PriorBlockID:             "blk_prior_01",
		PriorVersion:             7,
		CurrentVersion:           7,
		StillVisibleInWorkingSet: true,
		RestoreAvailable:         false,
		Purpose:                  "other_purpose",
	})
	if err != nil {
		t.Fatalf("Render error: %v", err)
	}
	if !res.Shortened || res.Outcome != AdmissionDeduped {
		t.Fatalf("expected AdmissionDeduped via still-visible block, got %+v", res)
	}
	if strings.Contains(res.RetrievalInstruction, "restore_ref") || strings.Contains(res.RetrievalInstruction, hdl.HandleID) ||
		res.HandleID != "" || strings.Contains(res.RenderedText, hdl.HandleID) {
		t.Fatalf("non-restorable handle must not be advertised in retrieval or rendered text: handleID=%q instr=%q\n%s",
			res.HandleID, res.RetrievalInstruction, res.RenderedText)
	}
}
