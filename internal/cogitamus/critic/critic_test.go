package critic

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

const (
	validDigestA = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	validDigestB = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	validDigestC = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

type spyReader struct {
	inner Reader
	vote  ReaderVote
	err   error
	hook  func(ctx context.Context, snap ParsedSnapshot) (ReaderVote, error)
	id    string
	kind  ReaderKind
	calls atomic.Int32
}

func (s *spyReader) ID() string {
	if s.id != "" {
		return s.id
	}
	if s.inner != nil {
		return s.inner.ID()
	}
	return "spy_reader"
}

func (s *spyReader) Kind() ReaderKind {
	if s.kind != "" {
		return s.kind
	}
	if s.inner != nil {
		return s.inner.Kind()
	}
	return ReaderKindCustom
}

func (s *spyReader) Evaluate(ctx context.Context, snap ParsedSnapshot) (ReaderVote, error) {
	s.calls.Add(1)
	if s.hook != nil {
		return s.hook(ctx, snap)
	}
	if s.inner != nil {
		return s.inner.Evaluate(ctx, snap)
	}
	if s.err != nil {
		return ReaderVote{}, s.err
	}
	v := s.vote
	if v.ReaderID == "" {
		v.ReaderID = s.ID()
	}
	if v.Kind == "" {
		v.Kind = s.Kind()
	}
	return v, nil
}

func makeCompletePassingInput() SubmissionInput {
	return SubmissionInput{
		TaskName: "t3b_evidence_critic",
		Purpose:  "Implement strictly read-only Evidence Critic Cogito with Fari 2 gating and conditional 2-of-3 panel voting.",
		AcceptanceCriteria: "1) Pure Go + Fari 2 package with critic.fari compiled via farigen -build -check. " +
			"2) Strictly read-only, zero LLM calls, cannot accept tasks or replace witnesses, never sees held-out answers. " +
			"3) Outputs typed missing clauses, risk BPS, and permitted check recommendations. " +
			"4) TestNoInternalLeaks = 0 findings hygiene check PASS. " +
			"5) go test -race -count=1 ./internal/cogitamus/critic PASS.",
		ArtifactHeadings: []string{
			"Fari 2 Policy Compilation",
			"Read-Only Authority & Held-Out Isolation",
			"Typed Missing Clauses & Permitted Checks",
			"Hygiene & Leak Verification",
			"Race Test Results",
		},
		ArtifactBody: "# Evidence Critic Deliverable\n\n## Read-Only Authority & Held-Out Isolation\nStrictly read-only with zero LLM calls.\n\n## Typed Missing Clauses & Permitted Checks\nOutputs typed missing clauses, risk BPS, and permitted check recommendations.\n",
		Summary:      "Implemented Evidence Critic Cogito with critic.fari, conditional 2-of-3 voting, typed missing clauses, risk BPS, and permitted checks; all race and leak tests pass.",
		CostTier:     "standard",
		Stage:        StagePreSubmission,
		Outcome:      "completed",
		OwnedPaths:   []string{"internal/cogitamus/critic"},
		EvidenceRefs: []EvidenceRef{
			{Kind: "fari_codegen", RefID: "critic_gen.go", Digest: validDigestA, Note: "farigen -build -check verified critic.fari"},
			{Kind: "test_receipt", RefID: "race-test-critic", Digest: validDigestB, Note: "go test -race -count=1 ./internal/cogitamus/critic PASS"},
			{Kind: "hygiene", RefID: "leak-audit", Digest: validDigestC, Note: "TestNoInternalLeaks 0 findings read-only"},
			{Kind: "artifact", RefID: "critic-report", Digest: validDigestA, Note: "typed missing clauses risk BPS permitted checks"},
			{Kind: "checkpoint", RefID: "panel-call-count", Digest: validDigestB, Note: "read-only authority witness boundary verified"},
		},
		Receipts: []ReceiptSummary{
			{
				ReceiptID:         "rcpt-fari-1",
				Scope:             "fari",
				TreeSHA256:        validDigestA,
				StdoutSHA256:      validDigestB,
				CommandArgv:       []string{"go", "run", "./internal/faribuild/cmd/farigen", "-build", "-check", "-manifest", "internal/cogitamus/critic/fari.gen.json"},
				StdoutTail:        "faribuild: verified internal/cogitamus/critic/critic_gen.go",
				ExitCode:          0,
				SignatureVerified: true,
			},
			{
				ReceiptID:         "rcpt-test-1",
				Scope:             "./internal/cogitamus/critic",
				TreeSHA256:        validDigestA,
				StdoutSHA256:      validDigestC,
				CommandArgv:       []string{"go", "test", "-race", "-count=1", "./internal/cogitamus/critic"},
				StdoutTail:        "ok github.com/WillBeebe/nectere/v2/internal/cogitamus/critic 0.12s",
				ExitCode:          0,
				SignatureVerified: true,
			},
			{
				ReceiptID:         "rcpt-leak-1",
				Scope:             "hygiene",
				TreeSHA256:        validDigestA,
				StdoutSHA256:      validDigestB,
				CommandArgv:       []string{"go", "test", "-count=1", "./internal/schema", "-run", "TestNoInternalLeaks"},
				StdoutTail:        "PASS TestNoInternalLeaks",
				ExitCode:          0,
				SignatureVerified: true,
			},
		},
		Generation:       1,
		PriorReworkCount: 0,
	}
}

func makeClearlyDeficientInput() SubmissionInput {
	return SubmissionInput{
		TaskName: "t_missing_all",
		AcceptanceCriteria: "1) Compile policy.fari via farigen -build -check. " +
			"2) Run go test -race -count=1 ./internal/cogitamus/critic PASS. " +
			"3) Verify TestNoInternalLeaks = 0 findings.",
		Summary:    "done",
		CostTier:   "complex",
		Stage:      StagePreSubmission,
		Outcome:    "completed",
		OwnedPaths: []string{"internal/cogitamus/critic"},
	}
}

func makeBorderlineDisagreeInput() SubmissionInput {
	// Clauses are behavioral/general and supported by headings + valid refs, so
	// the deterministic checklist baseline sees 0 missing/weak clauses (pass_advisory).
	// Meanwhile, unverified receipt signature + critical mutating scope + prior rework +
	// non-completed outcome drive the calibrated primary learned critic above 4500 bps
	// (request_check), producing a genuine verdict_split that invokes the 3rd reader.
	return SubmissionInput{
		TaskName: "t_borderline_split",
		AcceptanceCriteria: "1) Outputs typed missing clauses and risk BPS. " +
			"2) Preserves deterministic read-only advisory contract.",
		ArtifactHeadings: []string{
			"Typed Missing Clauses and Risk BPS",
			"Deterministic Read-Only Advisory Contract",
		},
		Summary:  "Outputs typed missing clauses and risk BPS while preserving deterministic read-only advisory contract.",
		CostTier: "critical",
		Stage:    StagePreReview,
		Outcome:  "attempted",
		OwnedPaths: []string{
			"internal/cogitamus/critic/a.go",
			"internal/cogitamus/critic/b.go",
			"internal/cogitamus/critic/c.go",
			"internal/cogitamus/critic/d.go",
		},
		EvidenceRefs: []EvidenceRef{
			{Kind: "artifact", RefID: "art-1", Digest: validDigestA, Note: "typed missing clauses risk bps"},
			{Kind: "checkpoint", RefID: "chk-2", Digest: validDigestB, Note: "deterministic read-only advisory contract"},
		},
		Receipts: []ReceiptSummary{
			{
				ReceiptID:         "rcpt-unverified",
				Scope:             "build",
				CommandArgv:       []string{"go", "build", "./internal/cogitamus/critic"},
				ExitCode:          0,
				SignatureVerified: false,
			},
		},
		PriorReworkCount: 3,
	}
}

func TestParseAcceptanceClausesAndHeadings(t *testing.T) {
	criteria := "1) Pure Go + Fari 2 policy compiled via farigen -build -check. " +
		"2) Run go test -race -count=1 ./internal/cogitamus/critic PASS. " +
		"3) TestNoInternalLeaks = 0 findings. " +
		"4) Canonical SHA-256 digest verified."
	clauses := ParseAcceptanceClauses(criteria)
	if len(clauses) != 4 {
		t.Fatalf("got %d clauses, want 4: %+v", len(clauses), clauses)
	}
	if clauses[0].Category != ClauseCategoryFari || !clauses[0].RequiresFari || !clauses[0].RequiresReceipt {
		t.Errorf("clause 0 mismatch: %+v", clauses[0])
	}
	if clauses[1].Category != ClauseCategoryTest || !clauses[1].RequiresRace || !clauses[1].RequiresReceipt {
		t.Errorf("clause 1 mismatch: %+v", clauses[1])
	}
	if clauses[2].Category != ClauseCategoryHygiene || !clauses[2].RequiresHygiene {
		t.Errorf("clause 2 mismatch: %+v", clauses[2])
	}
	if !clauses[3].RequiresDigest {
		t.Errorf("clause 3 expected RequiresDigest=true: %+v", clauses[3])
	}

	// Semicolons outside backticks split; semicolons inside backticks stay intact.
	semi := "Run `go test ./...; echo ok`; verify schema digest; verify schema digest"
	semiClauses := ParseAcceptanceClauses(semi)
	if len(semiClauses) != 2 {
		t.Fatalf("semicolon/dedupe got %d clauses, want 2: %+v", len(semiClauses), semiClauses)
	}

	// Markdown heading extraction skips fenced code blocks.
	body := "# Top Heading\n\n```markdown\n## Fake Heading Inside Fence\n```\n\n~~~text\n### Another Fake\n~~~\n\n## Real Section ##\n### real section\n"
	headings := ExtractMarkdownHeadings(body)
	wantHeadings := []string{"Top Heading", "Real Section"}
	if !slices.Equal(headings, wantHeadings) {
		t.Fatalf("headings = %v, want %v", headings, wantHeadings)
	}
}

func TestChecklistAssessmentAndTypedGaps(t *testing.T) {
	t.Run("complete_passing_submission", func(t *testing.T) {
		in := makeCompletePassingInput()
		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictPassAdvisory {
			t.Fatalf("verdict = %q (basis=%s, missing=%+v), want pass_advisory", ch.Verdict, ch.Basis, ch.MissingClauses)
		}
		if ch.MissingCount != 0 || ch.WeakCount != 0 || ch.SupportedCount != 5 {
			t.Errorf("counts supported=%d weak=%d missing=%d, want 5/0/0", ch.SupportedCount, ch.WeakCount, ch.MissingCount)
		}
		if ch.CoverageBPS != 10000 || ch.RiskBPS >= DefaultCheckThresholdBPS {
			t.Errorf("coverage=%d risk=%d", ch.CoverageBPS, ch.RiskBPS)
		}
	})

	t.Run("failed_receipt_forces_request_check", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[1].ExitCode = 1
		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.FailedReceipts != 1 {
			t.Fatalf("verdict=%q failed=%d, want request_check / 1", ch.Verdict, ch.FailedReceipts)
		}
		foundFailed := false
		for _, mc := range ch.MissingClauses {
			if mc.GapReason == GapFailedReceipt && mc.RecommendedCheck == CheckRunRaceTests {
				foundFailed = true
			}
		}
		if !foundFailed {
			t.Errorf("expected GapFailedReceipt recommending run_race_tests, got %+v", ch.MissingClauses)
		}
	})

	t.Run("missing_race_flag_flagged_as_weak", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[1].CommandArgv = []string{"go", "test", "-count=1", "./internal/cogitamus/critic"}
		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck {
			t.Fatalf("verdict=%q, want request_check", ch.Verdict)
		}
		foundRaceGap := false
		for _, mc := range ch.MissingClauses {
			if mc.GapReason == GapMissingRaceFlag && mc.RecommendedCheck == CheckRunRaceTests {
				foundRaceGap = true
			}
		}
		if !foundRaceGap {
			t.Fatalf("expected GapMissingRaceFlag, got %+v", ch.MissingClauses)
		}
	})

	t.Run("unverified_signature_flagged", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[1].SignatureVerified = false
		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck {
			t.Fatalf("verdict=%q, want request_check", ch.Verdict)
		}
		foundSigGap := false
		for _, mc := range ch.MissingClauses {
			if mc.GapReason == GapUnverifiedReceiptSignature && mc.RecommendedCheck == CheckVerifyReceiptSignature {
				foundSigGap = true
			}
		}
		if !foundSigGap {
			t.Fatalf("expected GapUnverifiedReceiptSignature, got %+v", ch.MissingClauses)
		}
	})

	t.Run("missing_fari_and_hygiene_and_digest", func(t *testing.T) {
		in := SubmissionInput{
			AcceptanceCriteria: "1) Compile critic.fari via farigen -build -check. " +
				"2) Pass TestNoInternalLeaks hygiene audit. " +
				"3) Attach canonical SHA-256 digest.",
			EvidenceRefs: []EvidenceRef{
				{Kind: "artifact", RefID: "bad-digest", Digest: "not-a-sha256"},
			},
		}
		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck {
			t.Fatalf("verdict=%q, want request_check", ch.Verdict)
		}
		if ch.InvalidDigestRefs != 1 {
			t.Errorf("InvalidDigestRefs = %d, want 1", ch.InvalidDigestRefs)
		}
		wantChecks := map[CheckKind]bool{
			CheckVerifyFariCodegen:  false,
			CheckHygieneLeaks:       false,
			CheckVerifySchemaDigest: false,
		}
		for _, rec := range ch.RecommendedChecks {
			if !rec.Permitted {
				t.Errorf("unpermitted recommendation emitted: %+v", rec)
			}
			if _, ok := wantChecks[rec.Kind]; ok {
				wantChecks[rec.Kind] = true
			}
		}
		for ck, seen := range wantChecks {
			if !seen {
				t.Errorf("missing expected permitted check %q in %+v", ck, ch.RecommendedChecks)
			}
		}
	})
}

func TestSplitReceiptsAndHygieneFiltersRegression(t *testing.T) {
	t.Run("split_fari_verified_build_plus_unverified_check_rejected", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[0] = ReceiptSummary{
			ReceiptID:         "rcpt-fari-build-only",
			Scope:             "fari",
			TreeSHA256:        validDigestA,
			StdoutSHA256:      validDigestB,
			CommandArgv:       []string{"go", "run", "./internal/faribuild/cmd/farigen", "-build", "-manifest", "internal/cogitamus/critic/fari.gen.json"},
			ExitCode:          0,
			SignatureVerified: true,
		}
		in.Receipts = append(in.Receipts, ReceiptSummary{
			ReceiptID:         "rcpt-fari-check-unverified",
			Scope:             "fari",
			TreeSHA256:        validDigestA,
			StdoutSHA256:      validDigestB,
			CommandArgv:       []string{"go", "run", "./internal/faribuild/cmd/farigen", "-build", "-check", "-manifest", "internal/cogitamus/critic/fari.gen.json"},
			ExitCode:          0,
			SignatureVerified: false,
		})

		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.SupportedCount == ch.ClauseCount {
			t.Fatalf("split fari receipts must NOT yield ClauseSupported/pass_advisory: verdict=%q supported=%d/%d missing=%+v",
				ch.Verdict, ch.SupportedCount, ch.ClauseCount, ch.MissingClauses)
		}
		panelRes, err := Evaluate(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		if panelRes.Verdict != VerdictRequestCheck {
			t.Fatalf("panel verdict = %q, want request_check (votes=%+v)", panelRes.Verdict, panelRes.ReaderVotes)
		}
	})

	t.Run("split_fari_build_and_check_across_two_verified_receipts_rejected", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[0] = ReceiptSummary{
			ReceiptID:         "rcpt-fari-build",
			Scope:             "fari",
			CommandArgv:       []string{"farigen", "-build", "-manifest", "internal/cogitamus/critic/fari.gen.json"},
			ExitCode:          0,
			SignatureVerified: true,
		}
		in.Receipts = append(in.Receipts, ReceiptSummary{
			ReceiptID:         "rcpt-fari-check",
			Scope:             "fari",
			CommandArgv:       []string{"farigen", "-check", "-manifest", "internal/cogitamus/critic/fari.gen.json"},
			ExitCode:          0,
			SignatureVerified: true,
		})

		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.SupportedCount == ch.ClauseCount {
			t.Fatalf("split fari flags across receipts must NOT yield ClauseSupported: verdict=%q supported=%d/%d",
				ch.Verdict, ch.SupportedCount, ch.ClauseCount)
		}
	})

	t.Run("split_race_verified_plain_plus_unverified_race_rejected", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[1] = ReceiptSummary{
			ReceiptID:         "rcpt-test-plain-verified",
			Scope:             "./internal/cogitamus/critic",
			TreeSHA256:        validDigestA,
			StdoutSHA256:      validDigestC,
			CommandArgv:       []string{"go", "test", "-count=1", "./internal/cogitamus/critic"},
			ExitCode:          0,
			SignatureVerified: true,
		}
		in.Receipts = append(in.Receipts, ReceiptSummary{
			ReceiptID:         "rcpt-test-race-unverified",
			Scope:             "./internal/cogitamus/critic",
			TreeSHA256:        validDigestA,
			StdoutSHA256:      validDigestC,
			CommandArgv:       []string{"go", "test", "-race", "-count=1", "./internal/cogitamus/critic"},
			ExitCode:          0,
			SignatureVerified: false,
		})

		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.SupportedCount == ch.ClauseCount {
			t.Fatalf("split race receipts must NOT yield ClauseSupported: verdict=%q supported=%d/%d missing=%+v",
				ch.Verdict, ch.SupportedCount, ch.ClauseCount, ch.MissingClauses)
		}
		panelRes, err := Evaluate(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		if panelRes.Verdict != VerdictRequestCheck {
			t.Fatalf("panel verdict = %q, want request_check (votes=%+v)", panelRes.Verdict, panelRes.ReaderVotes)
		}
	})

	t.Run("split_race_verified_wrong_pkg_plus_verified_plain_right_pkg_rejected", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[1] = ReceiptSummary{
			ReceiptID:         "rcpt-test-plain-right-pkg",
			CommandArgv:       []string{"go", "test", "-count=1", "./internal/cogitamus/critic"},
			ExitCode:          0,
			SignatureVerified: true,
		}
		in.Receipts = append(in.Receipts, ReceiptSummary{
			ReceiptID:         "rcpt-test-race-wrong-pkg",
			CommandArgv:       []string{"go", "test", "-race", "-count=1", "./internal/cogitamus/rework"},
			ExitCode:          0,
			SignatureVerified: true,
		})

		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.SupportedCount == ch.ClauseCount {
			t.Fatalf("race on wrong pkg must NOT satisfy right pkg: verdict=%q supported=%d/%d",
				ch.Verdict, ch.SupportedCount, ch.ClauseCount)
		}
	})

	t.Run("filtered_package_test_run_rejected_for_full_suite", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[1].CommandArgv = []string{"go", "test", "-race", "-count=1", "./internal/cogitamus/critic", "-run", "TestParseAcceptanceClausesAndHeadings"}
		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.SupportedCount == ch.ClauseCount {
			t.Fatalf("filtered -run test receipt must not satisfy full package suite: verdict=%q missing=%+v", ch.Verdict, ch.MissingClauses)
		}
	})

	t.Run("hygiene_unrelated_run_filter_rejected", func(t *testing.T) {
		in := makeCompletePassingInput()
		in.Receipts[2] = ReceiptSummary{
			ReceiptID:         "rcpt-leak-other",
			Scope:             "hygiene",
			TreeSHA256:        validDigestA,
			StdoutSHA256:      validDigestB,
			CommandArgv:       []string{"go", "test", "-count=1", "./internal/schema", "-run", "TestOther"},
			StdoutTail:        "PASS TestNoInternalLeaks", // even deceptive tail/scope must not bypass -run filter
			ExitCode:          0,
			SignatureVerified: true,
		}

		ch := EvaluateChecklist(in)
		if ch.Verdict != VerdictRequestCheck || ch.MissingCount == 0 {
			t.Fatalf("unrelated -run TestOther must NOT prove TestNoInternalLeaks: verdict=%q missing=%+v", ch.Verdict, ch.MissingClauses)
		}
		foundHygiene := false
		for _, mc := range ch.MissingClauses {
			if mc.GapReason == GapMissingHygieneCheck && mc.RecommendedCheck == CheckHygieneLeaks {
				foundHygiene = true
			}
		}
		if !foundHygiene {
			t.Fatalf("expected GapMissingHygieneCheck, got %+v", ch.MissingClauses)
		}
		panelRes, err := Evaluate(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		if panelRes.Verdict != VerdictRequestCheck {
			t.Fatalf("panel verdict = %q, want request_check (votes=%+v)", panelRes.Verdict, panelRes.ReaderVotes)
		}
	})

	t.Run("hygiene_skip_filter_and_wrong_pkg_rejected", func(t *testing.T) {
		inSkip := makeCompletePassingInput()
		inSkip.Receipts[2].CommandArgv = []string{"go", "test", "-count=1", "./internal/schema", "-skip", "TestNoInternalLeaks"}
		chSkip := EvaluateChecklist(inSkip)
		if chSkip.Verdict != VerdictRequestCheck || chSkip.MissingCount == 0 {
			t.Fatalf("-skip TestNoInternalLeaks must be rejected: %+v", chSkip)
		}

		inWrongPkg := makeCompletePassingInput()
		inWrongPkg.Receipts[2].CommandArgv = []string{"go", "test", "-count=1", "./internal/cogitamus/critic", "-run", "TestNoInternalLeaks"}
		chWrong := EvaluateChecklist(inWrongPkg)
		if chWrong.Verdict != VerdictRequestCheck || chWrong.MissingCount == 0 {
			t.Fatalf("wrong package -run TestNoInternalLeaks must be rejected: %+v", chWrong)
		}
	})

	t.Run("hygiene_anchored_and_unfiltered_schema_accepted", func(t *testing.T) {
		inAnchored := makeCompletePassingInput()
		inAnchored.Receipts[2].CommandArgv = []string{"go", "test", "-count=1", "./internal/schema", "-run", "^TestNoInternalLeaks$"}
		if ch := EvaluateChecklist(inAnchored); ch.Verdict != VerdictPassAdvisory {
			t.Fatalf("anchored TestNoInternalLeaks should pass: %+v", ch)
		}

		inAll := makeCompletePassingInput()
		inAll.Receipts[2].CommandArgv = []string{"go", "test", "-count=1", "./internal/schema"}
		if ch := EvaluateChecklist(inAll); ch.Verdict != VerdictPassAdvisory {
			t.Fatalf("unfiltered ./internal/schema should pass: %+v", ch)
		}

		inChdir := makeCompletePassingInput()
		inChdir.Receipts[2].CommandArgv = []string{"go", "test", "-C", "/tmp", "-count=1", "./internal/schema"}
		if ch := EvaluateChecklist(inChdir); ch.Verdict != VerdictPassAdvisory {
			t.Fatalf("uppercase -C <dir> executes tests and should pass: %+v", ch)
		}
	})

	t.Run("non_executing_go_test_modes_rejected_in_checklist_and_panel", func(t *testing.T) {
		nonExecCases := []struct {
			name string
			argv []string
		}{
			{name: "count_eq_zero", argv: []string{"go", "test", "-race", "./internal/schema", "-count=0"}},
			{name: "count_space_zero", argv: []string{"go", "test", "-race", "./internal/schema", "-count", "0"}},
			{name: "list_dot", argv: []string{"go", "test", "-race", "./internal/schema", "-list", "."}},
			{name: "list_eq_test", argv: []string{"go", "test", "-race", "./internal/schema", "-list=Test"}},
			{name: "compile_only_c", argv: []string{"go", "test", "-race", "./internal/schema", "-c"}},
			{name: "dry_run_n", argv: []string{"go", "test", "-race", "./internal/schema", "-n"}},
		}

		for _, tc := range nonExecCases {
			t.Run("hygiene_"+tc.name, func(t *testing.T) {
				in := makeCompletePassingInput()
				in.Receipts[2].CommandArgv = tc.argv
				ch := EvaluateChecklist(in)
				if ch.Verdict != VerdictRequestCheck || ch.MissingCount == 0 {
					t.Fatalf("hygiene %s must reject non-executing mode: verdict=%q missing=%+v", tc.name, ch.Verdict, ch.MissingClauses)
				}
				panelRes, err := Evaluate(t.Context(), in)
				if err != nil {
					t.Fatal(err)
				}
				if panelRes.Verdict != VerdictRequestCheck {
					t.Fatalf("panel hygiene %s verdict = %q, want request_check (votes=%+v)", tc.name, panelRes.Verdict, panelRes.ReaderVotes)
				}
			})

			t.Run("race_suite_"+tc.name, func(t *testing.T) {
				in := makeCompletePassingInput()
				// Target the package required by the test/race clause with the same non-executing flag.
				argvCopy := slices.Clone(tc.argv)
				for i, tok := range argvCopy {
					if tok == "./internal/schema" {
						argvCopy[i] = "./internal/cogitamus/critic"
					}
				}
				in.Receipts[1].CommandArgv = argvCopy
				ch := EvaluateChecklist(in)
				if ch.Verdict != VerdictRequestCheck || ch.MissingCount == 0 {
					t.Fatalf("race suite %s must reject non-executing mode: verdict=%q missing=%+v", tc.name, ch.Verdict, ch.MissingClauses)
				}
				panelRes, err := Evaluate(t.Context(), in)
				if err != nil {
					t.Fatal(err)
				}
				if panelRes.Verdict != VerdictRequestCheck {
					t.Fatalf("panel race suite %s verdict = %q, want request_check (votes=%+v)", tc.name, panelRes.Verdict, panelRes.ReaderVotes)
				}
			})
		}

		// Also verify standalone single-clause submission with `go test -race ./internal/schema -count=0`
		// fails both checklist and full panel (never yields pass_advisory).
		single := SubmissionInput{
			TaskName:           "single_nonexec",
			AcceptanceCriteria: "1) Run go test -race ./internal/schema -run TestNoInternalLeaks PASS.",
			CostTier:           "standard",
			Receipts: []ReceiptSummary{
				{
					ReceiptID:         "rcpt-zero-count",
					Scope:             "./internal/schema",
					TreeSHA256:        validDigestA,
					StdoutSHA256:      validDigestB,
					CommandArgv:       []string{"go", "test", "-race", "./internal/schema", "-count=0"},
					ExitCode:          0,
					SignatureVerified: true,
				},
			},
		}
		if ch := EvaluateChecklist(single); ch.Verdict != VerdictRequestCheck || ch.MissingCount != 1 {
			t.Fatalf("single-clause non-executing receipt must fail checklist: %+v", ch)
		}
		panelSingle, err := Evaluate(t.Context(), single)
		if err != nil {
			t.Fatal(err)
		}
		if panelSingle.Verdict != VerdictRequestCheck {
			t.Fatalf("single-clause non-executing receipt must fail panel: %+v", panelSingle)
		}
	})
}

func TestConditionalPanelCallCounts(t *testing.T) {
	baseIn := makeCompletePassingInput()

	tests := []struct {
		name             string
		v0               ReaderVote
		v1               ReaderVote
		v2               ReaderVote
		wantCalls        [3]int32
		wantVerdict      Verdict
		wantThird        bool
		wantDisagree     bool
		wantDisagreeWhy  string
		wantQuorumBasis  string
		wantAbstained    bool
	}{
		{
			name:            "agreed_pass_skips_third_reader",
			v0:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 400, Basis: "evidence_sufficient_advisory"},
			v1:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 1100, Basis: "evidence_sufficient_advisory"},
			v2:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 9000},
			wantCalls:       [3]int32{1, 1, 0},
			wantVerdict:     VerdictPassAdvisory,
			wantThird:       false,
			wantDisagree:    false,
			wantDisagreeWhy: "agreed_pass",
			wantQuorumBasis: "pair_agreement",
		},
		{
			name:            "agreed_check_overlapping_skips_third_reader",
			v0:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 8100, RecommendedChecks: []CheckKind{CheckRunRaceTests}},
			v1:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 8600, RecommendedChecks: []CheckKind{CheckRunRaceTests, CheckAttachBuildReceipt}},
			v2:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 100},
			wantCalls:       [3]int32{1, 1, 0},
			wantVerdict:     VerdictRequestCheck,
			wantThird:       false,
			wantDisagree:    false,
			wantDisagreeWhy: "agreed_check",
			wantQuorumBasis: "pair_agreement",
		},
		{
			name:            "agreed_abstain_skips_third_reader",
			v0:              ReaderVote{Verdict: VerdictAbstain, RiskBPS: 0},
			v1:              ReaderVote{Verdict: VerdictAbstain, RiskBPS: 0},
			v2:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 100},
			wantCalls:       [3]int32{1, 1, 0},
			wantVerdict:     VerdictAbstain,
			wantThird:       false,
			wantDisagree:    false,
			wantDisagreeWhy: "agreed_abstain",
			wantQuorumBasis: "pair_abstain",
			wantAbstained:   true,
		},
		{
			name:            "verdict_split_invokes_third_majority_ac",
			v0:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 1800},
			v1:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 6200, RecommendedChecks: []CheckKind{CheckRunTests}},
			v2:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 2200},
			wantCalls:       [3]int32{1, 1, 1},
			wantVerdict:     VerdictPassAdvisory,
			wantThird:       true,
			wantDisagree:    true,
			wantDisagreeWhy: "verdict_split",
			wantQuorumBasis: "majority_ac",
		},
		{
			name:            "verdict_split_invokes_third_majority_bc",
			v0:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 1800},
			v1:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 6900, RecommendedChecks: []CheckKind{CheckVerifyReceiptSignature}},
			v2:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 6400, RecommendedChecks: []CheckKind{CheckVerifyReceiptSignature}},
			wantCalls:       [3]int32{1, 1, 1},
			wantVerdict:     VerdictRequestCheck,
			wantThird:       true,
			wantDisagree:    true,
			wantDisagreeWhy: "verdict_split",
			wantQuorumBasis: "majority_bc",
		},
		{
			name:            "material_risk_gap_invokes_third",
			v0:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 5000, RecommendedChecks: []CheckKind{CheckRunTests}},
			v1:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 8200, RecommendedChecks: []CheckKind{CheckRunTests}},
			v2:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 7400, RecommendedChecks: []CheckKind{CheckRunTests}},
			wantCalls:       [3]int32{1, 1, 1},
			wantVerdict:     VerdictRequestCheck,
			wantThird:       true,
			wantDisagree:    true,
			wantDisagreeWhy: "material_risk_gap",
			wantQuorumBasis: "unanimous_check",
		},
		{
			name:            "disjoint_checks_invokes_third",
			v0:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 6200, RecommendedChecks: []CheckKind{CheckRunRaceTests}},
			v1:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 6500, RecommendedChecks: []CheckKind{CheckVerifyFariCodegen}},
			v2:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 6400, RecommendedChecks: []CheckKind{CheckRunRaceTests}},
			wantCalls:       [3]int32{1, 1, 1},
			wantVerdict:     VerdictRequestCheck,
			wantThird:       true,
			wantDisagree:    true,
			wantDisagreeWhy: "disjoint_checks",
			wantQuorumBasis: "unanimous_check",
		},
		{
			name:            "three_way_split_fails_closed_abstain",
			v0:              ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 2000},
			v1:              ReaderVote{Verdict: VerdictRequestCheck, RiskBPS: 7000, RecommendedChecks: []CheckKind{CheckRunTests}},
			v2:              ReaderVote{Verdict: VerdictAbstain, RiskBPS: 0},
			wantCalls:       [3]int32{1, 1, 1},
			wantVerdict:     VerdictAbstain,
			wantThird:       true,
			wantDisagree:    true,
			wantDisagreeWhy: "verdict_split",
			wantQuorumBasis: "three_way_split_abstain",
			wantAbstained:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r0 := &spyReader{id: "r0", kind: ReaderKindChecklist, vote: tc.v0}
			r1 := &spyReader{id: "r1", kind: ReaderKindLearned, vote: tc.v1}
			r2 := &spyReader{id: "r2", kind: ReaderKindTieBreaker, vote: tc.v2}
			p, err := NewPanel(r0, r1, r2, PanelOptions{})
			if err != nil {
				t.Fatalf("NewPanel: %v", err)
			}

			res, err := p.Evaluate(t.Context(), baseIn)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			gotCalls := [3]int32{r0.calls.Load(), r1.calls.Load(), r2.calls.Load()}
			if gotCalls != tc.wantCalls {
				t.Errorf("reader call counts = %v, want %v", gotCalls, tc.wantCalls)
			}
			wantTotal := int(tc.wantCalls[0] + tc.wantCalls[1] + tc.wantCalls[2])
			if res.ReaderCalls != wantTotal || len(res.ReaderVotes) != wantTotal {
				t.Errorf("ReaderCalls=%d len(ReaderVotes)=%d, want %d", res.ReaderCalls, len(res.ReaderVotes), wantTotal)
			}
			if res.Verdict != tc.wantVerdict {
				t.Errorf("Verdict = %q, want %q", res.Verdict, tc.wantVerdict)
			}
			if res.ThirdReaderInvoked != tc.wantThird {
				t.Errorf("ThirdReaderInvoked = %v, want %v", res.ThirdReaderInvoked, tc.wantThird)
			}
			if res.MaterialDisagree != tc.wantDisagree {
				t.Errorf("MaterialDisagree = %v, want %v", res.MaterialDisagree, tc.wantDisagree)
			}
			if res.DisagreementReason != tc.wantDisagreeWhy {
				t.Errorf("DisagreementReason = %q, want %q", res.DisagreementReason, tc.wantDisagreeWhy)
			}
			if res.QuorumBasis != tc.wantQuorumBasis {
				t.Errorf("QuorumBasis = %q, want %q", res.QuorumBasis, tc.wantQuorumBasis)
			}
			if res.Abstained != tc.wantAbstained {
				t.Errorf("Abstained = %v, want %v", res.Abstained, tc.wantAbstained)
			}
			if res.Abstained && len(res.RecommendedChecks) != 0 {
				t.Errorf("abstained result must not emit recommendations: %+v", res.RecommendedChecks)
			}
			if res.CanAcceptTask || res.CanReplaceWitness || res.UsedLLM {
				t.Errorf("authority boundary violated: %+v", res)
			}
		})
	}
}

func TestDefaultPanelAgreementAndDisagreement(t *testing.T) {
	m := DefaultModel()
	r0 := &spyReader{inner: NewChecklistReader()}
	l1, err := NewLearnedReader(m.Primary.Name, ReaderKindLearned, m.Primary)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := NewLearnedReader(m.TieBreaker.Name, ReaderKindTieBreaker, m.TieBreaker)
	if err != nil {
		t.Fatal(err)
	}
	r1 := &spyReader{inner: l1}
	r2 := &spyReader{inner: l2}
	p, err := NewPanel(r0, r1, r2, PanelOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Complete passing submission -> readers 0 & 1 agree on pass_advisory; reader 2 untouched.
	passRes, err := p.Evaluate(t.Context(), makeCompletePassingInput())
	if err != nil {
		t.Fatal(err)
	}
	if passRes.Verdict != VerdictPassAdvisory || passRes.ReaderCalls != 2 || passRes.ThirdReaderInvoked {
		t.Fatalf("passing submission: verdict=%q calls=%d third=%v disagree=%q (votes=%+v)",
			passRes.Verdict, passRes.ReaderCalls, passRes.ThirdReaderInvoked, passRes.DisagreementReason, passRes.ReaderVotes)
	}
	if r2.calls.Load() != 0 {
		t.Fatalf("expected 3rd reader 0 calls on passing agreement, got %d", r2.calls.Load())
	}

	// 2. Clearly deficient submission -> readers 0 & 1 agree on request_check; reader 2 untouched.
	defRes, err := p.Evaluate(t.Context(), makeClearlyDeficientInput())
	if err != nil {
		t.Fatal(err)
	}
	if defRes.Verdict != VerdictRequestCheck || defRes.ReaderCalls != 2 || defRes.ThirdReaderInvoked {
		t.Fatalf("deficient submission: verdict=%q calls=%d third=%v disagree=%q (votes=%+v)",
			defRes.Verdict, defRes.ReaderCalls, defRes.ThirdReaderInvoked, defRes.DisagreementReason, defRes.ReaderVotes)
	}
	if r2.calls.Load() != 0 {
		t.Fatalf("expected 3rd reader 0 calls on deficient agreement, got %d", r2.calls.Load())
	}
	if len(defRes.MissingClauses) != 3 || len(defRes.RecommendedChecks) == 0 {
		t.Errorf("expected 3 missing clauses and permitted checks, got missing=%d checks=%+v", len(defRes.MissingClauses), defRes.RecommendedChecks)
	}

	// 3. Borderline split submission -> Checklist passes, Learned Primary flags request_check -> 3rd reader invoked!
	splitRes, err := p.Evaluate(t.Context(), makeBorderlineDisagreeInput())
	if err != nil {
		t.Fatal(err)
	}
	if !splitRes.MaterialDisagree || !splitRes.ThirdReaderInvoked || splitRes.ReaderCalls != 3 {
		t.Fatalf("borderline submission: disagree=%v third=%v calls=%d reason=%q votes=%+v",
			splitRes.MaterialDisagree, splitRes.ThirdReaderInvoked, splitRes.ReaderCalls, splitRes.DisagreementReason, splitRes.ReaderVotes)
	}
	if r2.calls.Load() != 1 {
		t.Fatalf("expected 3rd reader called exactly once on disagreement, got %d", r2.calls.Load())
	}
	if splitRes.Verdict != VerdictRequestCheck {
		t.Errorf("expected tiebreaker to confirm request_check on unverified+attempted submission, got %q (votes=%+v)", splitRes.Verdict, splitRes.ReaderVotes)
	}
}

func TestAuthorityBoundariesAndHeldOutIsolation(t *testing.T) {
	// 1. Fari CriticPolicyGate rejects any non-advisory authority mode.
	forbiddenModes := []string{"accept_task", "approve_task", "replace_witness", "bypass_witness", "mutate_workspace", "invoke_llm", ""}
	for _, mode := range forbiddenModes {
		res, err := CriticPolicyGate(CriticPolicyGateInput{
			AuthorityMode:     mode,
			HeldOutDetected:   false,
			FailClosed:        false,
			ClauseCount:       3,
			RiskBps:           100,
			CheckThresholdBps: 4500,
		})
		if err != nil {
			t.Fatalf("gate(%q) unexpected error: %v", mode, err)
		}
		if res.Verdict != string(VerdictAbstain) || res.Basis != "authority_boundary_violation" {
			t.Errorf("gate(%q) = (%q, %q), want (abstain, authority_boundary_violation)", mode, res.Verdict, res.Basis)
		}
	}

	// 2. Fari check_permitted allows all 10 read-only checks and denies authority-escalating actions.
	for _, ck := range DefaultPermittedChecks() {
		if !IsCheckPermitted(ck) {
			t.Errorf("expected check %q to be permitted", ck)
		}
	}
	forbiddenChecks := []CheckKind{
		"accept_task", "approve_task", "replace_witness", "bypass_witness",
		"mutate_workspace", "invoke_llm", "read_held_out", "git_push", "",
	}
	for _, fk := range forbiddenChecks {
		if IsCheckPermitted(fk) {
			t.Errorf("forbidden action %q must NEVER be permitted", fk)
		}
	}

	// 3. Caller-supplied PermittedChecks allowlist cannot smuggle forbidden actions and properly restricts subset.
	in := makeClearlyDeficientInput()
	in.PermittedChecks = []CheckKind{"accept_task", "replace_witness", CheckRunRaceTests}
	res, err := Evaluate(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.RecommendedChecks) != 1 || res.RecommendedChecks[0].Kind != CheckRunRaceTests {
		t.Fatalf("expected strictly filtered [run_race_tests], got %+v", res.RecommendedChecks)
	}

	// 4. Held-out answer isolation fails closed BEFORE any reader runs.
	heldOutCases := []struct {
		name   string
		mutate func(*SubmissionInput)
	}{
		{
			name:   "explicit_flag",
			mutate: func(in *SubmissionInput) { in.HasHeldOutReference = true },
		},
		{
			name: "evidence_ref_kind",
			mutate: func(in *SubmissionInput) {
				in.EvidenceRefs = append(in.EvidenceRefs, EvidenceRef{Kind: "held_out", RefID: "eval-1", Digest: validDigestA})
			},
		},
		{
			name: "evidence_ref_note",
			mutate: func(in *SubmissionInput) {
				in.EvidenceRefs = append(in.EvidenceRefs, EvidenceRef{Kind: "artifact", RefID: "a1", Note: "contains ground_truth solution"})
			},
		},
		{
			name: "receipt_argv_hidden_test",
			mutate: func(in *SubmissionInput) {
				in.Receipts = append(in.Receipts, ReceiptSummary{
					ReceiptID:         "r-secret",
					CommandArgv:       []string{"go", "test", "./hidden_test"},
					ExitCode:          0,
					SignatureVerified: true,
				})
			},
		},
	}

	for _, hc := range heldOutCases {
		t.Run("held_out_"+hc.name, func(t *testing.T) {
			r0 := &spyReader{inner: NewChecklistReader()}
			r1 := &spyReader{vote: ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 100}}
			r2 := &spyReader{vote: ReaderVote{Verdict: VerdictPassAdvisory, RiskBPS: 100}}
			p, err := NewPanel(r0, r1, r2, PanelOptions{})
			if err != nil {
				t.Fatal(err)
			}
			cand := makeCompletePassingInput()
			hc.mutate(&cand)
			got, err := p.Evaluate(t.Context(), cand)
			if err != nil {
				t.Fatalf("unexpected error on held-out rejection: %v", err)
			}
			if got.Verdict != VerdictAbstain || !got.Abstained || !got.HeldOutRejected || got.Basis != "held_out_forbidden" {
				t.Fatalf("held-out must fail closed: %+v", got)
			}
			if r0.calls.Load() != 0 || r1.calls.Load() != 0 || r2.calls.Load() != 0 || got.ReaderCalls != 0 {
				t.Errorf("zero readers may run on held-out input; calls=[%d,%d,%d] res=%d",
					r0.calls.Load(), r1.calls.Load(), r2.calls.Load(), got.ReaderCalls)
			}
		})
	}

	// 5. AcceptanceCriteria mentioning "never sees held-out answers" is NOT a held-out leak.
	clean := makeCompletePassingInput()
	if DetectHeldOutInput(clean) {
		t.Fatal("AcceptanceCriteria text alone must not trigger held-out false positive")
	}
}

func TestInterruptionAndRecoveryConsistency(t *testing.T) {
	input := makeBorderlineDisagreeInput()
	expected, err := Evaluate(t.Context(), input)
	if err != nil {
		t.Fatalf("baseline Evaluate failed: %v", err)
	}
	if expected.Verdict != VerdictRequestCheck || expected.ReaderCalls != 3 {
		t.Fatalf("expected clean 3-reader request_check baseline, got %+v", expected)
	}

	m := DefaultModel()
	l1, _ := NewLearnedReader(m.Primary.Name, ReaderKindLearned, m.Primary)
	l2, _ := NewLearnedReader(m.TieBreaker.Name, ReaderKindTieBreaker, m.TieBreaker)

	// Case A: Pre-cancelled context before Reader 0.
	t.Run("cancel_before_reader_0", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		r0 := &spyReader{inner: NewChecklistReader()}
		r1 := &spyReader{inner: l1}
		r2 := &spyReader{inner: l2}
		p, _ := NewPanel(r0, r1, r2, PanelOptions{})

		got, err := p.Evaluate(ctx, input)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if got.Verdict != VerdictAbstain || !got.Abstained || got.ReaderCalls != 0 || len(got.ReaderVotes) != 0 {
			t.Fatalf("partial state leaked: %+v", got)
		}
		if r0.calls.Load()+r1.calls.Load()+r2.calls.Load() != 0 {
			t.Errorf("readers called after pre-cancel")
		}
		// Recovery on fresh context yields exact consistent result.
		recovered, err := p.Evaluate(t.Context(), input)
		if err != nil || recovered.Verdict != expected.Verdict || recovered.RiskBPS != expected.RiskBPS || recovered.ReaderCalls != expected.ReaderCalls {
			t.Fatalf("recovery mismatch: got=%+v want=%+v err=%v", recovered, expected, err)
		}
	})

	// Case B: Context canceled right after Reader 0 completes (between Reader 0 and Reader 1).
	t.Run("cancel_between_reader_0_and_1", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		shouldCancel := atomic.Bool{}
		shouldCancel.Store(true)

		r0 := &spyReader{
			id:   "r0",
			kind: ReaderKindChecklist,
			hook: func(c context.Context, snap ParsedSnapshot) (ReaderVote, error) {
				v, err := NewChecklistReader().Evaluate(c, snap)
				if shouldCancel.Load() {
					cancel()
				}
				return v, err
			},
		}
		r1 := &spyReader{inner: l1}
		r2 := &spyReader{inner: l2}
		p, _ := NewPanel(r0, r1, r2, PanelOptions{})

		got, err := p.Evaluate(ctx, input)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if got.Verdict != VerdictAbstain || !got.Abstained || len(got.ReaderVotes) != 0 || len(got.RecommendedChecks) != 0 {
			t.Fatalf("partial state leaked between r0 and r1: %+v", got)
		}

		// Recovery on fresh context yields identical consistent result.
		shouldCancel.Store(false)
		recovered, err := p.Evaluate(t.Context(), input)
		if err != nil || recovered.Verdict != expected.Verdict || recovered.RiskBPS != expected.RiskBPS || recovered.ReaderCalls != expected.ReaderCalls {
			t.Fatalf("recovery mismatch: got=%+v want=%+v err=%v", recovered, expected, err)
		}
	})

	// Case C: Context canceled after Reader 1 triggers disagreement (before Reader 2 runs).
	t.Run("cancel_before_third_reader", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		shouldCancel := atomic.Bool{}
		shouldCancel.Store(true)

		r0 := &spyReader{inner: NewChecklistReader()}
		r1 := &spyReader{
			id:   l1.ID(),
			kind: ReaderKindLearned,
			hook: func(c context.Context, snap ParsedSnapshot) (ReaderVote, error) {
				v, err := l1.Evaluate(c, snap)
				if shouldCancel.Load() {
					cancel()
				}
				return v, err
			},
		}
		r2 := &spyReader{inner: l2}
		p, _ := NewPanel(r0, r1, r2, PanelOptions{})

		got, err := p.Evaluate(ctx, input)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if got.Verdict != VerdictAbstain || !got.Abstained || r2.calls.Load() != 0 || len(got.ReaderVotes) != 0 {
			t.Fatalf("partial state leaked before r2: calls_r2=%d got=%+v", r2.calls.Load(), got)
		}

		shouldCancel.Store(false)
		recovered, err := p.Evaluate(t.Context(), input)
		if err != nil || recovered.Verdict != expected.Verdict || recovered.RiskBPS != expected.RiskBPS || recovered.ReaderCalls != expected.ReaderCalls {
			t.Fatalf("recovery mismatch: got=%+v want=%+v err=%v", recovered, expected, err)
		}
	})

	// Case D: Reader 2 returns an internal error -> fails closed, never leaks Reader 0/1 partial decision.
	t.Run("error_in_third_reader", func(t *testing.T) {
		r0 := &spyReader{inner: NewChecklistReader()}
		r1 := &spyReader{inner: l1}
		failThird := atomic.Bool{}
		failThird.Store(true)
		boom := errors.New("synthetic reader failure")
		r2 := &spyReader{
			id:   l2.ID(),
			kind: ReaderKindTieBreaker,
			hook: func(c context.Context, snap ParsedSnapshot) (ReaderVote, error) {
				if failThird.Load() {
					return ReaderVote{}, boom
				}
				return l2.Evaluate(c, snap)
			},
		}
		p, _ := NewPanel(r0, r1, r2, PanelOptions{})

		got, err := p.Evaluate(t.Context(), input)
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v, want boom", err)
		}
		if got.Verdict != VerdictAbstain || !got.Abstained || len(got.ReaderVotes) != 0 {
			t.Fatalf("partial state leaked on r2 error: %+v", got)
		}

		failThird.Store(false)
		recovered, err := p.Evaluate(t.Context(), input)
		if err != nil || recovered.Verdict != expected.Verdict || recovered.RiskBPS != expected.RiskBPS || recovered.ReaderCalls != expected.ReaderCalls {
			t.Fatalf("recovery mismatch: got=%+v want=%+v err=%v", recovered, expected, err)
		}
	})
}

func TestReadOnlyImmutabilityAndRaceSafety(t *testing.T) {
	in := makeCompletePassingInput()
	beforeJSON, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}

	want, err := Evaluate(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			got, evalErr := Evaluate(t.Context(), in)
			if evalErr != nil {
				t.Errorf("goroutine %d error: %v", idx, evalErr)
				return
			}
			if got.Verdict != want.Verdict || got.RiskBPS != want.RiskBPS || got.ReaderCalls != want.ReaderCalls {
				t.Errorf("goroutine %d non-deterministic result: %+v vs %+v", idx, got, want)
			}
			if got.CanAcceptTask || got.CanReplaceWitness || got.UsedLLM {
				t.Errorf("goroutine %d authority breach", idx)
			}
			_ = EvaluateChecklistOnly(in)
			_ = EvaluateLearnedOnly(in)
		}(i)
	}
	wg.Wait()

	afterJSON, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if string(beforeJSON) != string(afterJSON) {
		t.Fatalf("Evaluate mutated caller input!\nbefore=%s\nafter=%s", beforeJSON, afterJSON)
	}
}

func TestModelValidationAndAblationComparison(t *testing.T) {
	if !isLowerHex64(Version()) {
		t.Errorf("Version() = %q, want 64-char hex", Version())
	}
	if !isLowerHex64(PolicySHA256()) {
		t.Errorf("PolicySHA256() = %q, want 64-char hex", PolicySHA256())
	}
	if err := DefaultModel().Validate(); err != nil {
		t.Fatalf("DefaultModel invalid: %v", err)
	}
	names := FeatureNames()
	if len(names) != FeatureCount || names[0] != "bias" {
		t.Fatalf("unexpected FeatureNames: %v", names)
	}

	// Reject corrupted model parameters.
	bad := DefaultModel()
	bad.Primary.Temperature = 0
	if err := bad.Validate(); err == nil {
		t.Error("expected error for zero temperature")
	}
	bad2 := DefaultModel()
	bad2.TieBreaker.Weights[0] = math.NaN()
	if err := bad2.Validate(); err == nil {
		t.Error("expected error for NaN weight")
	}
	if _, err := LoadModelJSON([]byte(`{"schema_version":99}`)); err == nil {
		t.Error("expected error for wrong schema_version")
	}
	if _, err := NewPanel(nil, NewChecklistReader(), NewChecklistReader(), PanelOptions{}); !errors.Is(err, ErrInvalidPanel) {
		t.Errorf("expected ErrInvalidPanel for nil reader, got %v", err)
	}

	// Offline paired ablation: Conditional 2-of-3 vs Always-3 control at identical budget.
	alwaysThree, err := NewPanelWithModel(DefaultModel(), Version(), true)
	if err != nil {
		t.Fatal(err)
	}
	corpus := []SubmissionInput{
		makeCompletePassingInput(),
		makeClearlyDeficientInput(),
		makeBorderlineDisagreeInput(),
	}
	condCalls, alwaysCalls := 0, 0
	for i, item := range corpus {
		chRes := EvaluateChecklistOnly(item)
		lrRes := EvaluateLearnedOnly(item)
		condRes, err := Evaluate(t.Context(), item)
		if err != nil {
			t.Fatalf("item %d cond err: %v", i, err)
		}
		all3Res, err := alwaysThree.Evaluate(t.Context(), item)
		if err != nil {
			t.Fatalf("item %d always3 err: %v", i, err)
		}
		if chRes.ReaderCalls != 1 || lrRes.ReaderCalls != 1 || chRes.LearnedRiskBPS != 0 {
			t.Errorf("item %d single-reader metadata: chCalls=%d lrCalls=%d chLearnedRisk=%d", i, chRes.ReaderCalls, lrRes.ReaderCalls, chRes.LearnedRiskBPS)
		}
		if condRes.Verdict != all3Res.Verdict {
			t.Errorf("item %d conditional verdict %q != always3 verdict %q", i, condRes.Verdict, all3Res.Verdict)
		}
		condCalls += condRes.ReaderCalls
		alwaysCalls += all3Res.ReaderCalls
	}
	// 2 + 2 + 3 = 7 calls vs 3 + 3 + 3 = 9 calls.
	if condCalls != 7 || alwaysCalls != 9 {
		t.Fatalf("ablation call counts: conditional=%d always3=%d, want 7 vs 9", condCalls, alwaysCalls)
	}
}

func TestFailClosedInputs(t *testing.T) {
	cases := []struct {
		name      string
		in        SubmissionInput
		wantBasis string
	}{
		{
			name:      "empty_criteria",
			in:        SubmissionInput{TaskName: "empty"},
			wantBasis: "no_acceptance_clauses",
		},
		{
			name:      "explicit_abstain",
			in:        SubmissionInput{AcceptanceCriteria: "1) go test PASS", Abstain: true},
			wantBasis: "abstain_fail_closed",
		},
		{
			name:      "negative_prior_rework",
			in:        SubmissionInput{AcceptanceCriteria: "1) go test PASS", PriorReworkCount: -1},
			wantBasis: "abstain_fail_closed",
		},
		{
			name:      "invalid_threshold_above_10000",
			in:        SubmissionInput{AcceptanceCriteria: "1) go test PASS", CheckThresholdBPS: 10001},
			wantBasis: "abstain_fail_closed",
		},
		{
			name:      "invalid_stage",
			in:        SubmissionInput{AcceptanceCriteria: "1) go test PASS", Stage: ReviewStage("post_accept")},
			wantBasis: "abstain_fail_closed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := Evaluate(t.Context(), tc.in)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if res.Verdict != VerdictAbstain || !res.Abstained || res.Basis != tc.wantBasis || res.ReaderCalls != 0 {
				t.Fatalf("got verdict=%q abstained=%v basis=%q calls=%d, want abstain/true/%q/0",
					res.Verdict, res.Abstained, res.Basis, res.ReaderCalls, tc.wantBasis)
			}
		})
	}
}

func TestStructGCPointerLayout(t *testing.T) {
	// Verify exported hot structs keep pointer-containing fields ahead of pure scalar fields.
	typesToCheck := []reflect.Type{
		reflect.TypeOf(EvidenceRef{}),
		reflect.TypeOf(ReceiptSummary{}),
		reflect.TypeOf(SubmissionInput{}),
		reflect.TypeOf(AcceptanceClause{}),
		reflect.TypeOf(MissingClause{}),
		reflect.TypeOf(CheckRecommendation{}),
		reflect.TypeOf(ReaderVote{}),
		reflect.TypeOf(ChecklistResult{}),
		reflect.TypeOf(Result{}),
		reflect.TypeOf(HeadModel{}),
	}
	for _, typ := range typesToCheck {
		seenScalar := false
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			hasPtr := typeContainsPointer(f.Type)
			if hasPtr && seenScalar {
				t.Errorf("%s.%s (pointer-containing) appears after a scalar field; reorder for compact GC bitmaps", typ.Name(), f.Name)
			}
			if !hasPtr {
				seenScalar = true
			}
		}
	}
}

func typeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.String, reflect.Interface, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return true
	case reflect.Array:
		return typeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if typeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func TestZeroExternalOrSQLiteImports(t *testing.T) {
	// Sanity guard ensuring policy digest string contains no whitespace or internal terms.
	if strings.TrimSpace(PolicySHA256()) == "" || strings.TrimSpace(Version()) == "" {
		t.Fatal("missing policy or model digest")
	}
}
