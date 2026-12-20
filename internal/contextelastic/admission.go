package contextelastic

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// AdmissionKind identifies an allowlisted typed input category for pre-inclusion admission.
type AdmissionKind string

const (
	AdmissionKindUnknown       AdmissionKind = "unknown"
	AdmissionKindBuildSuccess  AdmissionKind = "build_success"
	AdmissionKindFailedTest    AdmissionKind = "failed_test"
	AdmissionKindUnchangedRead AdmissionKind = "unchanged_read"
	AdmissionKindBoardDelta    AdmissionKind = "board_delta"
)

// Valid reports whether k is a known AdmissionKind.
func (k AdmissionKind) Valid() bool {
	switch k {
	case AdmissionKindUnknown, AdmissionKindBuildSuccess, AdmissionKindFailedTest, AdmissionKindUnchangedRead, AdmissionKindBoardDelta:
		return true
	default:
		return false
	}
}

// AdmissionOutcome describes the deterministic result of pre-inclusion admission.
type AdmissionOutcome string

const (
	AdmissionPassThrough    AdmissionOutcome = "pass_through"
	AdmissionShortened      AdmissionOutcome = "shortened"
	AdmissionDeduped        AdmissionOutcome = "deduped"
	AdmissionBlockHardLimit AdmissionOutcome = "block_hard_limit"
)

// OriginalExtent records the exact pre-admission extent before any shortening.
type OriginalExtent struct {
	Bytes  int64 `json:"bytes"`
	Lines  int   `json:"lines"`
	Tokens int64 `json:"tokens"`
	Items  int   `json:"items,omitempty"`
}

// Validate checks non-negative bounds on OriginalExtent.
func (e OriginalExtent) Validate() error {
	if e.Bytes < 0 || e.Lines < 0 || e.Tokens < 0 || e.Items < 0 {
		return fmt.Errorf("%w: original_extent fields must be >= 0", ErrInvalidRecord)
	}
	return nil
}

// BlockHardLimit is emitted when mandatory non-truncatable content exceeds a
// hard window limit. Callers must request a scoped split or larger allowed
// window and must never silently truncate pins, tool groups, failure IDs,
// mentions, corrections, reviews, or ballots, or advance delivery cursors.
type BlockHardLimit struct {
	Reason               ReasonCode `json:"reason"`
	MandatoryTokens      int64      `json:"mandatory_tokens"`
	HardLimitTokens      int64      `json:"hard_limit_tokens"`
	OverageTokens        int64      `json:"overage_tokens"`
	ScopeID              string     `json:"scope_id,omitempty"`
	HandleID             string     `json:"handle_id,omitempty"`
	SuggestedAction      string     `json:"suggested_action"`
	PreservedObligations []string   `json:"preserved_obligations,omitempty"`
	CursorBlocked        bool       `json:"cursor_blocked"`
	Message              string     `json:"message"`
}

// Validate checks hard-limit bounds and redacted message safety.
func (b BlockHardLimit) Validate() error {
	if !b.Reason.Valid() {
		return fmt.Errorf("%w: block_hard_limit.reason %q invalid", ErrInvalidRecord, b.Reason)
	}
	if b.MandatoryTokens <= 0 || b.HardLimitTokens <= 0 || b.OverageTokens <= 0 {
		return fmt.Errorf("%w: block_hard_limit token counts must be > 0", ErrInvalidRecord)
	}
	if b.ScopeID != "" {
		if err := ValidateOpaqueToken("block_hard_limit.scope_id", b.ScopeID, true); err != nil {
			return err
		}
	}
	if b.HandleID != "" {
		if err := ValidateOpaqueToken("block_hard_limit.handle_id", b.HandleID, true); err != nil {
			return err
		}
	}
	for i, ob := range b.PreservedObligations {
		if err := ValidateOpaqueToken(fmt.Sprintf("block_hard_limit.preserved_obligations[%d]", i), ob, true); err != nil {
			return err
		}
	}
	return ValidateRedactedText("block_hard_limit.message", b.Message)
}

// NewBlockHardLimit builds a validated, privacy-safe hard-limit block notice.
func NewBlockHardLimit(scopeID, handleID string, mandatoryTokens, hardLimitTokens int64, obligations []string) (BlockHardLimit, error) {
	if mandatoryTokens <= hardLimitTokens || hardLimitTokens <= 0 {
		return BlockHardLimit{}, fmt.Errorf("%w: mandatory tokens (%d) must exceed hard limit (%d > 0)", ErrInvalidRecord, mandatoryTokens, hardLimitTokens)
	}
	cleanScope := ""
	if scopeID != "" {
		cleanScope = OpaqueToken("scope", scopeID, true)
	}
	cleanHandle := ""
	if handleID != "" {
		cleanHandle = OpaqueToken("hdl", handleID, true)
	}
	cleanObs := make([]string, 0, len(obligations))
	for _, ob := range obligations {
		cleanObs = append(cleanObs, OpaqueToken("ob", ob, true))
	}
	overage := mandatoryTokens - hardLimitTokens
	msg := RedactSummary(
		fmt.Sprintf("mandatory content %d tokens exceeds hard limit %d by %d; request scoped split or larger window without truncating obligations", mandatoryTokens, hardLimitTokens, overage),
		512,
	)
	out := BlockHardLimit{
		Reason:               ReasonHardLimitSplitNeeded,
		MandatoryTokens:      mandatoryTokens,
		HardLimitTokens:      hardLimitTokens,
		OverageTokens:        overage,
		ScopeID:              cleanScope,
		HandleID:             cleanHandle,
		SuggestedAction:      "request_scoped_split_or_larger_window",
		PreservedObligations: cleanObs,
		CursorBlocked:        true,
		Message:              msg,
	}
	if err := out.Validate(); err != nil {
		return BlockHardLimit{}, err
	}
	return out, nil
}

// EstimateTokens computes a deterministic, zero-I/O conservative token estimate
// from UTF-8 byte length (ceil(bytes/4), 0 when empty).
func EstimateTokens(text string) int64 {
	if len(text) == 0 {
		return 0
	}
	return int64((len(text) + 3) / 4)
}

// AdmissionResult holds the deterministic rendered view (or unchanged pass-through),
// explicit extent/omission/retrieval provenance, and optional BlockMeta/BlockOp.
type AdmissionResult struct {
	Kind                 AdmissionKind    `json:"kind"`
	Outcome              AdmissionOutcome `json:"outcome"`
	Action               ActionKind       `json:"action"`
	Reason               ReasonCode       `json:"reason"`
	Shortened            bool             `json:"shortened"`
	Blocked              bool             `json:"blocked"`
	OriginalExtent       OriginalExtent   `json:"original_extent"`
	ProjectedTokens      int64            `json:"projected_tokens"`
	ProjectedBytes       int64            `json:"projected_bytes"`
	OmittedCount         int              `json:"omitted_count"`
	OmittedObligations   int              `json:"omitted_obligations"`
	RetrievalInstruction string           `json:"retrieval_instruction,omitempty"`
	HandleID             string           `json:"handle_id,omitempty"`
	SourceVersion        uint64           `json:"source_version,omitempty"`
	Trust                TrustClass       `json:"trust,omitempty"`
	CursorAdvanceAllowed bool             `json:"cursor_advance_allowed"`
	NextCursorSeq        uint64           `json:"next_cursor_seq,omitempty"`
	RenderedText         string           `json:"rendered_text"`
	HardLimit            *BlockHardLimit  `json:"hard_limit,omitempty"`
	BlockOp              *BlockOp         `json:"block_op,omitempty"`
	BlockMeta            *BlockMeta       `json:"block_meta,omitempty"`
}

// BuildSuccessInput describes a typed build result candidate for pre-inclusion admission.
type BuildSuccessInput struct {
	RawOutput             string          `json:"raw_output"`
	Succeeded             bool            `json:"succeeded"`
	StatusLabel           string          `json:"status_label,omitempty"`
	TargetLabel           string          `json:"target_label,omitempty"`
	Warnings              []string        `json:"warnings,omitempty"`
	OutputRefs            []string        `json:"output_refs,omitempty"`
	TotalLines            int             `json:"total_lines,omitempty"`
	ExactTokens           int64           `json:"exact_tokens,omitempty"`
	TokenProvenance       TokenProvenance `json:"token_provenance,omitempty"`
	ExactContentRequested bool            `json:"exact_content_requested,omitempty"`
	Partial               bool            `json:"partial,omitempty"`
	Malformed             bool            `json:"malformed,omitempty"`
	UnknownFormat         bool            `json:"unknown_format,omitempty"`
	HasUnclassifiedError  bool            `json:"has_unclassified_error,omitempty"`
	IncompleteGroup       bool            `json:"incomplete_group,omitempty"`
	RestoreAvailable      bool            `json:"restore_available"`
	Purpose               string          `json:"purpose,omitempty"`
	HardLimitTokens       int64           `json:"hard_limit_tokens,omitempty"`
	BlockID               string          `json:"block_id,omitempty"`
	ProtocolGroupID       string          `json:"protocol_group_id,omitempty"`
}

// BuildSuccessRenderer deterministically renders successful build outputs to
// status, warnings, and authorized output references with explicit extent and
// retrieval metadata. Zero I/O, DB, LLM, or blocking locks.
type BuildSuccessRenderer struct {
	MaxWarnings int
}

// Render evaluates a build-success candidate using immutable snapshot and ScopeHandle.
func (r BuildSuccessRenderer) Render(now time.Time, snap ContextSnapshot, handle *ScopeHandle, in BuildSuccessInput) (AdmissionResult, error) {
	ctx := newAdmitContext(now, snap, handle, AdmissionKindBuildSuccess,
		measureExtent(in.RawOutput, in.TotalLines, in.ExactTokens, 1),
		normalizeTokenProvenance(in.ExactTokens, in.TokenProvenance),
		in.HardLimitTokens, in.BlockID, in.ProtocolGroupID, 0, []string{"build_raw_output"})
	purpose := admitPurpose(in.Purpose, handle)

	if in.ExactContentRequested || in.Partial || in.Malformed || in.UnknownFormat ||
		in.HasUnclassifiedError || in.IncompleteGroup || !in.Succeeded ||
		strings.TrimSpace(in.RawOutput) == "" || hasUnclassifiedBuildFailure(in.RawOutput) {
		reason := passReasonForFlags(in.ExactContentRequested,
			in.Partial || in.Malformed || in.UnknownFormat || in.HasUnclassifiedError || !in.Succeeded,
			in.IncompleteGroup, false)
		return ctx.passThrough(in.RawOutput, reason, true, 0)
	}

	if err := checkHandleRecoverable(now, snap, handle, in.RestoreAvailable, purpose, true); err != nil {
		return ctx.passThrough(in.RawOutput, ReasonIrrecoverableSource, true, 0)
	}

	warnings := slices.Clone(in.Warnings)
	if len(warnings) == 0 {
		warnings = extractBuildWarnings(in.RawOutput)
	}
	keptWarnings := warnings
	omittedWarnings := 0
	if r.MaxWarnings > 0 && len(warnings) > r.MaxWarnings {
		keptWarnings = warnings[:r.MaxWarnings]
		omittedWarnings = len(warnings) - r.MaxWarnings
	}

	nonEmptyLines := countNonEmptyLines(in.RawOutput)
	omittedLogLines := nonEmptyLines - len(keptWarnings) - 1
	if omittedLogLines < 0 {
		omittedLogLines = 0
	}
	omittedCount := omittedLogLines + omittedWarnings
	if omittedCount == 0 && ctx.extent.Lines > 2 {
		omittedCount = ctx.extent.Lines - 2
	}

	status := strings.TrimSpace(in.StatusLabel)
	if status == "" {
		status = "ok"
	}
	target := ""
	if strings.TrimSpace(in.TargetLabel) != "" {
		target = OpaqueToken("tgt", in.TargetLabel, true)
	}
	retrieval := buildRetrievalInstruction(handle, "")

	var b strings.Builder
	fmt.Fprintf(&b, "[build_success status=%s shortened=true original_extent=lines:%d,bytes:%d,tokens:%d omitted_count=%d",
		RedactSummary(status, 32), ctx.extent.Lines, ctx.extent.Bytes, ctx.extent.Tokens, omittedCount)
	if target != "" {
		fmt.Fprintf(&b, " target=%s", target)
	}
	fmt.Fprintf(&b, " handle=%s version=%d]\n", handle.HandleID, handle.SourceVersion)
	if len(keptWarnings) > 0 {
		fmt.Fprintf(&b, "warnings(%d kept, %d omitted):\n", len(keptWarnings), omittedWarnings)
		for _, w := range keptWarnings {
			b.WriteString("- ")
			b.WriteString(strings.TrimSpace(w))
			b.WriteByte('\n')
		}
	}
	if len(in.OutputRefs) > 0 {
		b.WriteString("output_refs:\n")
		for _, ref := range in.OutputRefs {
			b.WriteString("- ")
			b.WriteString(OpaqueToken("out", ref, true))
			b.WriteByte('\n')
		}
	}
	b.WriteString("retrieval: ")
	b.WriteString(retrieval)

	rendered := b.String()
	renderedTokens := EstimateTokens(rendered)
	if omittedCount == 0 || renderedTokens >= ctx.extent.Tokens {
		return ctx.passThrough(in.RawOutput, ReasonNoChange, true, 0)
	}
	ctx.obligations = []string{"build_status", "build_warnings"}
	return ctx.shortened(BlockOpAdmitView, rendered, renderedTokens, omittedCount, 0, retrieval, true, 0)
}

// TestFailure describes one identifiable failing test case and its diagnostic excerpt.
type TestFailure struct {
	FailureID  string `json:"failure_id"`
	Package    string `json:"package,omitempty"`
	Summary    string `json:"summary,omitempty"`
	Excerpt    string `json:"excerpt"`
	LineNumber int    `json:"line_number,omitempty"`
}

// FailedTestInput describes a typed failing-test result candidate.
type FailedTestInput struct {
	RawOutput             string          `json:"raw_output"`
	PassedCount           int             `json:"passed_count"`
	FailedCount           int             `json:"failed_count"`
	SkippedCount          int             `json:"skipped_count"`
	TotalLines            int             `json:"total_lines,omitempty"`
	Failures              []TestFailure   `json:"failures,omitempty"`
	ExactTokens           int64           `json:"exact_tokens,omitempty"`
	TokenProvenance       TokenProvenance `json:"token_provenance,omitempty"`
	ExactContentRequested bool            `json:"exact_content_requested,omitempty"`
	Partial               bool            `json:"partial,omitempty"`
	Malformed             bool            `json:"malformed,omitempty"`
	UnknownFormat         bool            `json:"unknown_format,omitempty"`
	HasUnclassifiedError  bool            `json:"has_unclassified_error,omitempty"`
	IncompleteGroup       bool            `json:"incomplete_group,omitempty"`
	RestoreAvailable      bool            `json:"restore_available"`
	Purpose               string          `json:"purpose,omitempty"`
	HardLimitTokens       int64           `json:"hard_limit_tokens,omitempty"`
	BlockID               string          `json:"block_id,omitempty"`
	ProtocolGroupID       string          `json:"protocol_group_id,omitempty"`
}

// FailedTestRenderer deterministically extracts all failure identities,
// diagnostic excerpts, summary counts, and an authorized full-result handle
// without ever dropping a failure ID or doing generic head truncation.
type FailedTestRenderer struct{}

// Render evaluates a failing-test candidate using immutable snapshot and ScopeHandle.
func (FailedTestRenderer) Render(now time.Time, snap ContextSnapshot, handle *ScopeHandle, in FailedTestInput) (AdmissionResult, error) {
	ctx := newAdmitContext(now, snap, handle, AdmissionKindFailedTest,
		measureExtent(in.RawOutput, in.TotalLines, in.ExactTokens, len(in.Failures)),
		normalizeTokenProvenance(in.ExactTokens, in.TokenProvenance),
		in.HardLimitTokens, in.BlockID, in.ProtocolGroupID, 0, []string{"failure_ids", "diagnostic_excerpts"})
	purpose := admitPurpose(in.Purpose, handle)

	if in.ExactContentRequested || in.Partial || in.Malformed || in.UnknownFormat ||
		in.HasUnclassifiedError || in.IncompleteGroup || strings.TrimSpace(in.RawOutput) == "" {
		reason := passReasonForFlags(in.ExactContentRequested,
			in.Partial || in.Malformed || in.UnknownFormat || in.HasUnclassifiedError,
			in.IncompleteGroup, false)
		return ctx.passThrough(in.RawOutput, reason, true, 0)
	}

	failures := slices.Clone(in.Failures)
	passed, failed, skipped := in.PassedCount, in.FailedCount, in.SkippedCount
	if len(failures) == 0 {
		var pErr bool
		failures, passed, failed, skipped, pErr = parseFailedTests(in.RawOutput, passed, failed, skipped)
		if pErr {
			return ctx.passThrough(in.RawOutput, ReasonFallbackDeterministic, true, 0)
		}
	}
	if failed <= 0 {
		failed = len(failures)
	}
	if len(failures) == 0 || !allFailuresValid(failures) {
		return ctx.passThrough(in.RawOutput, ReasonFallbackDeterministic, true, 0)
	}
	ctx.extent.Items = len(failures)

	if err := checkHandleRecoverable(now, snap, handle, in.RestoreAvailable, purpose, true); err != nil {
		return ctx.passThrough(in.RawOutput, ReasonIrrecoverableSource, true, 0)
	}

	// Count lines preserved by excerpts so omitted_count reflects omitted passing/noise lines.
	keptLines := 0
	for _, f := range failures {
		keptLines += countLines(f.Excerpt)
		if keptLines == 0 && f.Summary != "" {
			keptLines++
		}
	}
	omittedCount := ctx.extent.Lines - keptLines
	if omittedCount < 0 {
		omittedCount = 0
	}
	if omittedCount == 0 && passed > 0 {
		omittedCount = passed
	}

	retrieval := buildRetrievalInstruction(handle, "")
	var b strings.Builder
	fmt.Fprintf(&b, "[failed_tests passed=%d failed=%d skipped=%d shortened=true original_extent=lines:%d,bytes:%d,tokens:%d omitted_count=%d handle=%s version=%d]\n",
		passed, failed, skipped, ctx.extent.Lines, ctx.extent.Bytes, ctx.extent.Tokens, omittedCount, handle.HandleID, handle.SourceVersion)
	for _, f := range failures {
		fmt.Fprintf(&b, "- failure_id=%s", strings.TrimSpace(f.FailureID))
		if strings.TrimSpace(f.Package) != "" {
			fmt.Fprintf(&b, " pkg=%s", strings.TrimSpace(f.Package))
		}
		if f.LineNumber > 0 {
			fmt.Fprintf(&b, " line=%d", f.LineNumber)
		}
		b.WriteByte('\n')
		if strings.TrimSpace(f.Summary) != "" {
			b.WriteString("  summary: ")
			b.WriteString(strings.TrimSpace(f.Summary))
			b.WriteByte('\n')
		}
		ex := strings.TrimSpace(f.Excerpt)
		if ex != "" {
			b.WriteString("  excerpt:\n")
			for _, line := range strings.Split(ex, "\n") {
				b.WriteString("    ")
				b.WriteString(line)
				b.WriteByte('\n')
			}
		}
	}
	b.WriteString("retrieval: ")
	b.WriteString(retrieval)

	rendered := b.String()
	renderedTokens := EstimateTokens(rendered)
	if omittedCount == 0 || renderedTokens >= ctx.extent.Tokens {
		return ctx.passThrough(in.RawOutput, ReasonNoChange, true, 0)
	}
	return ctx.shortened(BlockOpAdmitView, rendered, renderedTokens, omittedCount, 0, retrieval, true, 0)
}

// UnchangedReadInput describes a repeated read candidate for exact-version deduplication.
type UnchangedReadInput struct {
	RawOutput                string          `json:"raw_output"`
	PriorBlockID             string          `json:"prior_block_id"`
	PriorVersion             uint64          `json:"prior_version"`
	CurrentVersion           uint64          `json:"current_version"`
	PriorDigest              string          `json:"prior_digest,omitempty"`
	CurrentDigest            string          `json:"current_digest,omitempty"`
	StillVisibleInWorkingSet bool            `json:"still_visible_in_working_set"`
	TotalLines               int             `json:"total_lines,omitempty"`
	ExactTokens              int64           `json:"exact_tokens,omitempty"`
	TokenProvenance          TokenProvenance `json:"token_provenance,omitempty"`
	ExactContentRequested    bool            `json:"exact_content_requested,omitempty"`
	Partial                  bool            `json:"partial,omitempty"`
	Malformed                bool            `json:"malformed,omitempty"`
	UnknownFormat            bool            `json:"unknown_format,omitempty"`
	HasUnclassifiedError     bool            `json:"has_unclassified_error,omitempty"`
	IncompleteGroup          bool            `json:"incomplete_group,omitempty"`
	RestoreAvailable         bool            `json:"restore_available"`
	Purpose                  string          `json:"purpose,omitempty"`
	HardLimitTokens          int64           `json:"hard_limit_tokens,omitempty"`
	BlockID                  string          `json:"block_id,omitempty"`
	ProtocolGroupID          string          `json:"protocol_group_id,omitempty"`
}

// UnchangedReadDeduper replaces repeated identical reads with an exact still-visible
// working-set reference or an authorized restorable ScopeHandle.
type UnchangedReadDeduper struct{}

// Render evaluates an unchanged-read candidate without I/O or speculative version assumptions.
func (UnchangedReadDeduper) Render(now time.Time, snap ContextSnapshot, handle *ScopeHandle, in UnchangedReadInput) (AdmissionResult, error) {
	ctx := newAdmitContext(now, snap, handle, AdmissionKindUnchangedRead,
		measureExtent(in.RawOutput, in.TotalLines, in.ExactTokens, 1),
		normalizeTokenProvenance(in.ExactTokens, in.TokenProvenance),
		in.HardLimitTokens, in.BlockID, in.ProtocolGroupID, 0, []string{"read_exact_content"})
	purpose := admitPurpose(in.Purpose, handle)

	if in.ExactContentRequested || in.Partial || in.Malformed || in.UnknownFormat ||
		in.HasUnclassifiedError || in.IncompleteGroup || strings.TrimSpace(in.RawOutput) == "" {
		reason := passReasonForFlags(in.ExactContentRequested,
			in.Partial || in.Malformed || in.UnknownFormat || in.HasUnclassifiedError,
			in.IncompleteGroup, false)
		return ctx.passThrough(in.RawOutput, reason, true, 0)
	}
	if snap.Role == "verifier" || snap.ScopeID == "" || !checkRoleValid(snap.Role) {
		return ctx.passThrough(in.RawOutput, ReasonAuthorityDenied, true, 0)
	}

	// Strict version and digest verification: never assume a changed or unverified read is old.
	versionMatches := in.PriorVersion > 0 && in.CurrentVersion > 0 && in.PriorVersion == in.CurrentVersion
	digestMatches := true
	if in.PriorDigest != "" || in.CurrentDigest != "" {
		digestMatches = in.PriorDigest != "" && in.CurrentDigest != "" && in.PriorDigest == in.CurrentDigest
	}
	priorBlockValid := ValidateOpaqueToken("unchanged_read.prior_block_id", in.PriorBlockID, true) == nil
	if !versionMatches || !digestMatches || !priorBlockValid {
		return ctx.passThrough(in.RawOutput, ReasonNoChange, true, 0)
	}

	// Must have either a still-visible exact block in the working set or an authorized restorable handle.
	hasVisible := in.StillVisibleInWorkingSet
	hasRestorable := false
	if handle != nil {
		if handle.SourceVersion != in.CurrentVersion {
			return ctx.passThrough(in.RawOutput, ReasonStaleRevision, true, 0)
		}
		if err := checkHandleRecoverable(now, snap, handle, in.RestoreAvailable, purpose, true); err != nil {
			if !hasVisible || handle.Revoked || (!handle.ExpiresAt.IsZero() && (now.IsZero() || !now.Before(handle.ExpiresAt))) || handle.ScopeID != snap.ScopeID {
				return ctx.passThrough(in.RawOutput, ReasonIrrecoverableSource, true, 0)
			}
		} else {
			hasRestorable = true
		}
	}
	if !hasVisible && !hasRestorable {
		return ctx.passThrough(in.RawOutput, ReasonIrrecoverableSource, true, 0)
	}

	var retrievalHandle *ScopeHandle
	if hasRestorable {
		retrievalHandle = handle
	}
	omittedCount := max(1, ctx.extent.Lines)
	retrieval := buildRetrievalInstruction(retrievalHandle, fmt.Sprintf("block=%s version=%d", in.PriorBlockID, in.CurrentVersion))
	var b strings.Builder
	fmt.Fprintf(&b, "[unchanged_read prior_block=%s version=%d still_visible=%t shortened=true original_extent=lines:%d,bytes:%d,tokens:%d omitted_count=%d",
		in.PriorBlockID, in.CurrentVersion, hasVisible, ctx.extent.Lines, ctx.extent.Bytes, ctx.extent.Tokens, omittedCount)
	if retrievalHandle != nil {
		fmt.Fprintf(&b, " handle=%s", retrievalHandle.HandleID)
	}
	b.WriteString("]\nretrieval: ")
	b.WriteString(retrieval)

	rendered := b.String()
	renderedTokens := EstimateTokens(rendered)
	if renderedTokens >= ctx.extent.Tokens {
		return ctx.passThrough(in.RawOutput, ReasonNoChange, true, 0)
	}

	ctx.handle = retrievalHandle
	ctx.obligations = []string{"read_exact_reference"}
	res, err := ctx.shortened(BlockOpDedupe, rendered, renderedTokens, omittedCount, 0, retrieval, true, 0)
	if err != nil {
		return AdmissionResult{}, err
	}
	if !res.Blocked {
		res.Outcome = AdmissionDeduped
	}
	return res, nil
}

// BoardDeltaEntry represents one incoming board/Nexum delta line item.
type BoardDeltaEntry struct {
	Seq                  uint64 `json:"seq"`
	EntryID              string `json:"entry_id"`
	Kind                 string `json:"kind"`
	Action               string `json:"action"`
	Intent               string `json:"intent,omitempty"`
	Author               string `json:"author,omitempty"`
	Silent               bool   `json:"silent,omitempty"`
	MentionsMe           bool   `json:"mentions_me,omitempty"`
	IsCorrection         bool   `json:"is_correction,omitempty"`
	IsReview             bool   `json:"is_review,omitempty"`
	IsBallot             bool   `json:"is_ballot,omitempty"`
	IsPin                bool   `json:"is_pin,omitempty"`
	IsUnknown            bool   `json:"is_unknown,omitempty"`
	IsPartialOrMalformed bool   `json:"is_partial_or_malformed,omitempty"`
	DedupeKey            string `json:"dedupe_key,omitempty"`
	RenderedText         string `json:"rendered_text"`
	Tokens               int64  `json:"tokens,omitempty"`
	SourceVersion        uint64 `json:"source_version,omitempty"`
}

func (e BoardDeltaEntry) isMandatoryObligation() bool {
	if e.MentionsMe || e.IsCorrection || e.IsReview || e.IsBallot || e.IsPin {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(e.Intent)) {
	case "contract", "critique", "request_reply":
		return true
	}
	switch strings.ToLower(strings.TrimSpace(e.Action)) {
	case "witness_reviewed", "witness_challenged", "witness_thread", "dissent",
		"accord_opened", "accord_ballot", "accord_vote_request", "accord_resolved",
		"correction", "pin":
		return true
	}
	return false
}

func (e BoardDeltaEntry) isUnshortenable() bool {
	return e.IsUnknown || e.IsPartialOrMalformed || strings.TrimSpace(e.EntryID) == "" || strings.TrimSpace(e.RenderedText) == ""
}

// BoardDeltaInput describes a typed board-delta admission candidate.
type BoardDeltaInput struct {
	RawOutput             string            `json:"raw_output,omitempty"`
	Entries               []BoardDeltaEntry `json:"entries"`
	PriorCursorSeq        uint64            `json:"prior_cursor_seq"`
	ExactTokens           int64             `json:"exact_tokens,omitempty"`
	TokenProvenance       TokenProvenance   `json:"token_provenance,omitempty"`
	ExactContentRequested bool              `json:"exact_content_requested,omitempty"`
	Partial               bool              `json:"partial,omitempty"`
	Malformed             bool              `json:"malformed,omitempty"`
	UnknownFormat         bool              `json:"unknown_format,omitempty"`
	HasUnclassifiedError  bool              `json:"has_unclassified_error,omitempty"`
	IncompleteGroup       bool              `json:"incomplete_group,omitempty"`
	RestoreAvailable      bool              `json:"restore_available"`
	Purpose               string            `json:"purpose,omitempty"`
	TargetTokens          int64             `json:"target_tokens,omitempty"`
	HardLimitTokens       int64             `json:"hard_limit_tokens,omitempty"`
	BlockID               string            `json:"block_id,omitempty"`
	ProtocolGroupID       string            `json:"protocol_group_id,omitempty"`
}

// BoardDeltaAdmitter deduplicates passive board entries while strictly preserving
// mentions, corrections, reviews, ballots, pins, and unknown/partial items, and
// never advancing a delivery cursor for omitted obligations.
type BoardDeltaAdmitter struct{}

// Render evaluates a board-delta candidate using immutable snapshot and ScopeHandle.
func (BoardDeltaAdmitter) Render(now time.Time, snap ContextSnapshot, handle *ScopeHandle, in BoardDeltaInput) (AdmissionResult, error) {
	raw := in.RawOutput
	if raw == "" && len(in.Entries) > 0 {
		raw = formatBoardEntriesRaw(in.Entries)
	}
	ctx := newAdmitContext(now, snap, handle, AdmissionKindBoardDelta,
		measureExtent(raw, countLines(raw), in.ExactTokens, len(in.Entries)),
		normalizeTokenProvenance(in.ExactTokens, in.TokenProvenance),
		in.HardLimitTokens, in.BlockID, in.ProtocolGroupID, in.PriorCursorSeq,
		[]string{"mentions", "corrections", "reviews", "ballots"})
	purpose := admitPurpose(in.Purpose, handle)

	maxSeq := in.PriorCursorSeq
	for _, e := range in.Entries {
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	cursorOK := !in.Partial && !in.Malformed && !in.UnknownFormat && !in.HasUnclassifiedError && !in.IncompleteGroup && !hasAnyUnshortenableEntry(in.Entries)
	nextIfOK := in.PriorCursorSeq
	if cursorOK {
		nextIfOK = maxSeq
	}

	if in.ExactContentRequested || in.Partial || in.Malformed || in.UnknownFormat ||
		in.HasUnclassifiedError || in.IncompleteGroup || len(in.Entries) == 0 {
		reason := passReasonForFlags(in.ExactContentRequested,
			in.Partial || in.Malformed || in.UnknownFormat || in.HasUnclassifiedError,
			in.IncompleteGroup, false)
		return ctx.passThrough(raw, reason, cursorOK, nextIfOK)
	}

	if err := checkHandleRecoverable(now, snap, handle, in.RestoreAvailable, purpose, true); err != nil {
		return ctx.passThrough(raw, ReasonIrrecoverableSource, cursorOK, nextIfOK)
	}

	latestPassiveIdx := make(map[string]int, len(in.Entries))
	for i, e := range in.Entries {
		if e.isMandatoryObligation() || e.isUnshortenable() {
			continue
		}
		latestPassiveIdx[passiveSignature(e)] = i
	}

	kept := make([]BoardDeltaEntry, 0, len(in.Entries))
	omittedPassive := 0
	for i, e := range in.Entries {
		if e.isMandatoryObligation() || e.isUnshortenable() {
			kept = append(kept, e)
			continue
		}
		if latestPassiveIdx[passiveSignature(e)] == i {
			kept = append(kept, e)
		} else {
			omittedPassive++
		}
	}

	tokenLimit := in.TargetTokens
	if in.HardLimitTokens > 0 && (tokenLimit <= 0 || in.HardLimitTokens < tokenLimit) {
		tokenLimit = in.HardLimitTokens
	}
	if tokenLimit > 0 && estimateBoardEntriesTokens(kept)+80 > tokenLimit {
		filtered := make([]BoardDeltaEntry, 0, len(kept))
		var mandatoryTok int64
		for _, e := range kept {
			if e.isMandatoryObligation() || e.isUnshortenable() {
				filtered = append(filtered, e)
				mandatoryTok += entryTokens(e)
			}
		}
		remaining := tokenLimit - mandatoryTok - 80
		for _, e := range kept {
			if e.isMandatoryObligation() || e.isUnshortenable() {
				continue
			}
			t := entryTokens(e)
			if remaining >= t {
				filtered = append(filtered, e)
				remaining -= t
			} else {
				omittedPassive++
			}
		}
		kept = filtered
	}

	if omittedPassive == 0 {
		return ctx.passThrough(raw, ReasonNoChange, cursorOK, nextIfOK)
	}

	retrieval := buildRetrievalInstruction(handle, "")
	var b strings.Builder
	fmt.Fprintf(&b, "[board_delta shortened=true original_extent=lines:%d,bytes:%d,tokens:%d omitted_count=%d omitted_obligations=0 handle=%s version=%d]\n",
		ctx.extent.Lines, ctx.extent.Bytes, ctx.extent.Tokens, omittedPassive, handle.HandleID, handle.SourceVersion)
	for _, e := range kept {
		b.WriteString(formatBoardEntryLine(e))
		b.WriteByte('\n')
	}
	b.WriteString("retrieval: ")
	b.WriteString(retrieval)

	rendered := b.String()
	renderedTokens := EstimateTokens(rendered)
	if renderedTokens >= ctx.extent.Tokens && (in.HardLimitTokens <= 0 || ctx.extent.Tokens <= in.HardLimitTokens) {
		return ctx.passThrough(raw, ReasonNoChange, cursorOK, nextIfOK)
	}

	res, err := ctx.shortened(BlockOpAdmitView, rendered, renderedTokens, omittedPassive, 0, retrieval, cursorOK, nextIfOK)
	if err != nil {
		return AdmissionResult{}, err
	}
	if res.Blocked {
		res.CursorAdvanceAllowed = false
		res.NextCursorSeq = in.PriorCursorSeq
	}
	return res, nil
}

// AdmissionPolicy is an immutable, prevalidated snapshot evaluated during
// pre-inclusion admission with zero I/O, DB, LLM, or blocking locks.
type AdmissionPolicy struct {
	PolicyRevision string           `json:"policy_revision"`
	Mode           Mode             `json:"mode"`
	Arm            ArmMask          `json:"arm"`
	Capabilities   HostCapabilities `json:"capabilities"`
	MaxWarnings    int              `json:"max_warnings,omitempty"`
}

// NewAdmissionPolicy constructs and validates an immutable AdmissionPolicy snapshot.
func NewAdmissionPolicy(policyRev string, mode Mode, arm ArmMask, caps HostCapabilities) (AdmissionPolicy, error) {
	if err := ValidateOpaqueToken("admission_policy.policy_revision", policyRev, true); err != nil {
		return AdmissionPolicy{}, err
	}
	mode = mode.OrDefault()
	if !mode.Valid() {
		return AdmissionPolicy{}, fmt.Errorf("%w: invalid mode %q", ErrPolicyDenied, mode)
	}
	if err := arm.Validate(); err != nil {
		return AdmissionPolicy{}, err
	}
	if err := caps.Validate(); err != nil {
		return AdmissionPolicy{}, err
	}
	return AdmissionPolicy{
		PolicyRevision: policyRev,
		Mode:           mode,
		Arm:            arm.Clone(),
		Capabilities:   caps.Clone(),
	}, nil
}

// Validate checks policy revision, mode, arm mask, and host capabilities.
func (p AdmissionPolicy) Validate() error {
	if err := ValidateOpaqueToken("admission_policy.policy_revision", p.PolicyRevision, true); err != nil {
		return err
	}
	if !p.Mode.Valid() {
		return fmt.Errorf("%w: invalid mode %q", ErrPolicyDenied, p.Mode)
	}
	if err := p.Arm.Validate(); err != nil {
		return err
	}
	return p.Capabilities.Validate()
}

// AdmissionLiveState captures immutable boundary booleans observed at pre-inclusion time.
type AdmissionLiveState struct {
	Streaming       bool
	PendingReview   bool
	IncompleteGroup bool
	CoverageGap     bool
}

// AdmissionRequest binds one typed result candidate to an existing ScopeHandle.
type AdmissionRequest struct {
	Kind          AdmissionKind
	Handle        *ScopeHandle
	RawFallback   string
	BuildSuccess  *BuildSuccessInput
	FailedTest    *FailedTestInput
	UnchangedRead *UnchangedReadInput
	BoardDelta    *BoardDeltaInput
}

// AdmissionPreview contains both the shadow/active AdmissionResult, the final
// OutboundText (which equals the unchanged raw text in off and shadow modes),
// and a validated, privacy-safe Decision record.
type AdmissionPreview struct {
	Mode          Mode            `json:"mode"`
	ShadowOnly    bool            `json:"shadow_only"`
	Mutated       bool            `json:"mutated"`
	OutboundText  string          `json:"outbound_text"`
	OriginalBytes int64           `json:"original_bytes"`
	PreviewBytes  int64           `json:"preview_bytes"`
	Result        AdmissionResult `json:"result"`
	Decision      Decision        `json:"decision"`
}

// EvaluateAdmission runs deterministic pre-inclusion admission over an immutable
// policy snapshot, ContextSnapshot, and existing ScopeHandle with zero I/O, DB,
// LLM calls, or blocking lock waits.
func EvaluateAdmission(policy AdmissionPolicy, snap ContextSnapshot, live AdmissionLiveState, req AdmissionRequest) (AdmissionPreview, error) {
	if err := policy.Validate(); err != nil {
		return AdmissionPreview{}, err
	}
	if err := snap.Validate(); err != nil {
		return AdmissionPreview{}, err
	}
	if !req.Kind.Valid() {
		return AdmissionPreview{}, fmt.Errorf("%w: invalid admission kind %q", ErrInvalidRecord, req.Kind)
	}

	rawInput := extractRawInput(req)
	res, err := renderAdmissionCandidate(policy, snap, live, req, rawInput)
	if err != nil {
		return AdmissionPreview{}, err
	}

	// Determine whether policy mode, arm, role, capabilities, and Fari safety gate
	// permit mutating the outbound payload vs shadowing/preserving unchanged output.
	shadowOnly := !policy.Mode.CanMutate()
	outbound := rawInput
	mutated := false
	finalAction := res.Action
	finalReason := res.Reason

	if policy.Mode == ModeOff {
		shadowOnly = true
		outbound = rawInput
		finalAction = ActionKeep
		finalReason = ReasonModeOff
		res.CursorAdvanceAllowed = res.CursorAdvanceAllowed && !res.Blocked
	} else if policy.Mode == ModeShadow {
		shadowOnly = true
		outbound = rawInput
		// Preview does not advance live delivery state.
		res.CursorAdvanceAllowed = false
		if res.Action == ActionAdmit || res.Outcome == AdmissionDeduped || res.Outcome == AdmissionShortened {
			finalReason = ReasonShadowOnly
		}
	} else {
		// Active/experiment/canary modes require arm permission, role authorization,
		// capability support, and Fari mutation safety gate pass.
		switch {
		case res.Blocked:
			outbound = ""
			mutated = false
			finalAction = ActionBlock
			finalReason = ReasonHardLimitSplitNeeded
		case res.Shortened:
			if !policy.Arm.AllowsAction(ActionAdmit) {
				outbound = rawInput
				finalAction = ActionKeep
				finalReason = ReasonArmDisallowed
			} else if err := policy.Capabilities.CheckAction(ActionAdmit); err != nil {
				outbound = rawInput
				finalAction = ActionKeep
				finalReason = ReasonCapabilityMissing
			} else if _, err := CheckMutationSafetyGate(MutationGateInput{
				Mode:             policy.Mode,
				Arm:              policy.Arm,
				Role:             snap.Role,
				Action:           ActionAdmit,
				Streaming:        live.Streaming,
				PendingReview:    live.PendingReview,
				IncompleteGroup:  live.IncompleteGroup,
				CoverageGap:      live.CoverageGap,
				RestoreAvailable: res.HandleID != "" || res.Outcome == AdmissionDeduped,
			}); err != nil {
				outbound = rawInput
				finalAction = ActionKeep
				finalReason = reasonForGateError(live, err)
			} else {
				outbound = res.RenderedText
				mutated = outbound != rawInput
				finalAction = ActionAdmit
				finalReason = ReasonOK
			}
		default:
			outbound = rawInput
			finalAction = ActionKeep
		}
	}

	if !policy.Arm.AllowsAction(finalAction) {
		finalAction = ActionKeep
		if !res.Blocked {
			outbound = rawInput
			mutated = false
		}
		finalReason = ReasonArmDisallowed
	}

	dec, err := buildAdmissionDecision(policy, snap, res, finalAction, finalReason, shadowOnly)
	if err != nil {
		return AdmissionPreview{}, err
	}

	return AdmissionPreview{
		Mode:          policy.Mode,
		ShadowOnly:    shadowOnly,
		Mutated:       mutated,
		OutboundText:  outbound,
		OriginalBytes: res.OriginalExtent.Bytes,
		PreviewBytes:  res.ProjectedBytes,
		Result:        res,
		Decision:      dec,
	}, nil
}

func renderAdmissionCandidate(policy AdmissionPolicy, snap ContextSnapshot, live AdmissionLiveState, req AdmissionRequest, rawInput string) (AdmissionResult, error) {
	if live.IncompleteGroup || live.Streaming || live.PendingReview {
		ctx := newAdmitContext(snap.ObservedAt, snap, req.Handle, req.Kind,
			measureExtent(rawInput, countLines(rawInput), 0, 1), TokenProvCharHeuristic,
			snap.HardWindowTokens, "", "", 0, []string{"live_boundary"})
		return ctx.passThrough(rawInput, passReasonForFlags(false, false, live.IncompleteGroup, live.Streaming || live.PendingReview), !live.IncompleteGroup, 0)
	}
	switch req.Kind {
	case AdmissionKindBuildSuccess:
		if req.BuildSuccess != nil {
			in := *req.BuildSuccess
			if in.HardLimitTokens <= 0 && snap.HardWindowTokens > 0 {
				in.HardLimitTokens = snap.HardWindowTokens
			}
			return BuildSuccessRenderer{MaxWarnings: policy.MaxWarnings}.Render(snap.ObservedAt, snap, req.Handle, in)
		}
	case AdmissionKindFailedTest:
		if req.FailedTest != nil {
			in := *req.FailedTest
			if in.HardLimitTokens <= 0 && snap.HardWindowTokens > 0 {
				in.HardLimitTokens = snap.HardWindowTokens
			}
			return FailedTestRenderer{}.Render(snap.ObservedAt, snap, req.Handle, in)
		}
	case AdmissionKindUnchangedRead:
		if req.UnchangedRead != nil {
			in := *req.UnchangedRead
			if in.HardLimitTokens <= 0 && snap.HardWindowTokens > 0 {
				in.HardLimitTokens = snap.HardWindowTokens
			}
			return UnchangedReadDeduper{}.Render(snap.ObservedAt, snap, req.Handle, in)
		}
	case AdmissionKindBoardDelta:
		if req.BoardDelta != nil {
			in := *req.BoardDelta
			if in.HardLimitTokens <= 0 && snap.HardWindowTokens > 0 {
				in.HardLimitTokens = snap.HardWindowTokens
			}
			return BoardDeltaAdmitter{}.Render(snap.ObservedAt, snap, req.Handle, in)
		}
	}
	ctx := newAdmitContext(snap.ObservedAt, snap, req.Handle, req.Kind,
		measureExtent(rawInput, countLines(rawInput), 0, 1), TokenProvCharHeuristic,
		snap.HardWindowTokens, "", "", 0, []string{"unknown_payload"})
	return ctx.passThrough(rawInput, ReasonFallbackDeterministic, true, 0)
}

func buildAdmissionDecision(policy AdmissionPolicy, snap ContextSnapshot, res AdmissionResult, action ActionKind, reason ReasonCode, shadowOnly bool) (Decision, error) {
	snapDigest, err := snap.CanonicalDigest()
	if err != nil {
		return Decision{}, err
	}
	decID, err := ComputeDecisionID(snap.ScopeID, snap.EventID, snapDigest, policy.PolicyRevision, policy.Arm.Arm)
	if err != nil {
		return Decision{}, err
	}
	candID := OpaqueToken("cand_adm", string(res.Kind)+"_"+string(action), false)
	var ops []BlockOp
	if res.BlockOp != nil {
		ops = []BlockOp{res.BlockOp.Clone()}
	}
	savings := max(0, res.OriginalExtent.Tokens-res.ProjectedTokens)
	if !res.Shortened {
		savings = 0
	}
	cand := Candidate{
		CandidateID:          candID,
		Action:               action,
		BlockOps:             ops,
		RetainedPrefix:       Int64Range{Min: 0, Max: max(0, res.ProjectedTokens)},
		PredictedFutureCalls: Int64Range{Min: 0, Max: 0},
		PredictedReuse:       Int64Range{Min: 0, Max: max(0, res.ProjectedTokens)},
		EstimatedCost:        CostEstimate{},
		Confidence:           1.0,
		Preconditions: SafetyPreconditions{
			ExpectedPlanHead:           snap.PlanHead,
			ExpectedAuthorityEpoch:     snap.AuthorityEpoch,
			ExpectedTaskGeneration:     snap.TaskGeneration,
			ExpectedWorkingSetRevision: snap.WorkingSetRevision,
			ExpectedBudgetRevision:     snap.BudgetRevision,
			RequiresNonStreaming:       true,
			RequiresCompleteToolGroups: true,
		},
		FallbackAction: ActionKeep,
		IsUnchanged:    !res.Shortened && !res.Blocked,
		RequiredCaps:   RequiredCapabilitiesForAction(action),
	}
	summary := RedactSummary(
		fmt.Sprintf("admission kind=%s outcome=%s orig_tok=%d proj_tok=%d omitted=%d shortened=%t blocked=%t",
			res.Kind, res.Outcome, res.OriginalExtent.Tokens, res.ProjectedTokens, res.OmittedCount, res.Shortened, res.Blocked),
		256,
	)
	dec := Decision{
		SchemaVersion:     SchemaVersion,
		VocabularyVersion: VocabularyVersion,
		VocabularyDigest:  VocabularyDigest(),
		DecisionID:        decID,
		ScopeID:           snap.ScopeID,
		EventID:           snap.EventID,
		SnapshotID:        snap.SnapshotID,
		SnapshotDigest:    snapDigest,
		TriggerPoint:      TriggerPreInclusion,
		Mode:              policy.Mode,
		Arm:               policy.Arm.Clone(),
		PolicyRevision:    policy.PolicyRevision,
		SelectedCandidate: cand,
		ReasonCodes:       []ReasonCode{reason},
		Telemetry: ObservedEstimateSplit{
			EstimatedSavingsTokens: savings,
			ObservedFields:         []string{"original_extent"},
			EstimatedFields:        []string{"projected_tokens"},
		},
		TargetWorkingSetRev: snap.WorkingSetRevision,
		Deadline:            snap.ObservedAt.Add(30 * time.Second),
		RequiredCaps:        RequiredCapabilitiesForAction(action),
		ShadowOnly:          shadowOnly,
		Summary:             summary,
		CreatedAt:           snap.ObservedAt,
	}
	if err := dec.Validate(); err != nil {
		return Decision{}, err
	}
	return dec, nil
}

type admitContext struct {
	now         time.Time
	snap        ContextSnapshot
	handle      *ScopeHandle
	kind        AdmissionKind
	extent      OriginalExtent
	prov        TokenProvenance
	hardLimit   int64
	blockID     string
	groupID     string
	priorCursor uint64
	obligations []string
}

func newAdmitContext(
	now time.Time,
	snap ContextSnapshot,
	handle *ScopeHandle,
	kind AdmissionKind,
	extent OriginalExtent,
	prov TokenProvenance,
	hardLimit int64,
	blockID string,
	groupID string,
	priorCursor uint64,
	obligations []string,
) admitContext {
	return admitContext{
		now:         now,
		snap:        snap,
		handle:      handle,
		kind:        kind,
		extent:      extent,
		prov:        prov,
		hardLimit:   hardLimit,
		blockID:     blockID,
		groupID:     groupID,
		priorCursor: priorCursor,
		obligations: obligations,
	}
}

func (c admitContext) passThrough(raw string, reason ReasonCode, cursorAllowed bool, nextCursorSeq uint64) (AdmissionResult, error) {
	if c.hardLimit > 0 && c.extent.Tokens > c.hardLimit {
		hdlID := ""
		if c.handle != nil {
			hdlID = c.handle.HandleID
		}
		hl, err := NewBlockHardLimit(c.snap.ScopeID, hdlID, c.extent.Tokens, c.hardLimit, c.obligations)
		if err != nil {
			return AdmissionResult{}, err
		}
		return AdmissionResult{
			Kind:                 c.kind,
			Outcome:              AdmissionBlockHardLimit,
			Action:               ActionBlock,
			Reason:               ReasonHardLimitSplitNeeded,
			Blocked:              true,
			OriginalExtent:       c.extent,
			ProjectedTokens:      c.extent.Tokens,
			ProjectedBytes:       c.extent.Bytes,
			HandleID:             hdlID,
			CursorAdvanceAllowed: false,
			NextCursorSeq:        c.priorCursor,
			HardLimit:            &hl,
		}, nil
	}

	res := AdmissionResult{
		Kind:                 c.kind,
		Outcome:              AdmissionPassThrough,
		Action:               ActionKeep,
		Reason:               reason,
		OriginalExtent:       c.extent,
		ProjectedTokens:      c.extent.Tokens,
		ProjectedBytes:       c.extent.Bytes,
		CursorAdvanceAllowed: cursorAllowed,
		NextCursorSeq:        nextCursorSeq,
		RenderedText:         raw,
	}
	if c.handle != nil && c.handle.Validate() == nil {
		res.HandleID = c.handle.HandleID
		res.SourceVersion = c.handle.SourceVersion
		res.Trust = c.handle.Trust
		if meta, op, ok := buildOptionalAdmissionRecords(c.now, c.snap, c.handle, c.kind, BlockOpKeep, c.extent, c.extent.Tokens, false, "", c.blockID, c.groupID, c.prov); ok {
			res.BlockMeta = &meta
			res.BlockOp = &op
		}
	}
	return res, nil
}

func (c admitContext) shortened(
	opKind BlockOpKind,
	rendered string,
	renderedTokens int64,
	omittedCount int,
	omittedObligations int,
	retrieval string,
	cursorAllowed bool,
	nextCursorSeq uint64,
) (AdmissionResult, error) {
	hdlID := ""
	var srcVer uint64
	trust := TrustObserved
	if c.handle != nil {
		hdlID = c.handle.HandleID
		srcVer = c.handle.SourceVersion
		trust = c.handle.Trust
	}
	if c.hardLimit > 0 && renderedTokens > c.hardLimit {
		hl, err := NewBlockHardLimit(c.snap.ScopeID, hdlID, renderedTokens, c.hardLimit, c.obligations)
		if err != nil {
			return AdmissionResult{}, err
		}
		return AdmissionResult{
			Kind:                 c.kind,
			Outcome:              AdmissionBlockHardLimit,
			Action:               ActionBlock,
			Reason:               ReasonHardLimitSplitNeeded,
			Blocked:              true,
			OriginalExtent:       c.extent,
			ProjectedTokens:      renderedTokens,
			ProjectedBytes:       int64(len(rendered)),
			OmittedCount:         omittedCount,
			OmittedObligations:   omittedObligations,
			RetrievalInstruction: retrieval,
			HandleID:             hdlID,
			SourceVersion:        srcVer,
			Trust:                trust,
			CursorAdvanceAllowed: false,
			NextCursorSeq:        c.priorCursor,
			HardLimit:            &hl,
		}, nil
	}

	if err := ValidatePublicText("admission.retrieval_instruction", retrieval); err != nil {
		return AdmissionResult{}, err
	}
	res := AdmissionResult{
		Kind:                 c.kind,
		Outcome:              AdmissionShortened,
		Action:               ActionAdmit,
		Reason:               ReasonOK,
		Shortened:            true,
		OriginalExtent:       c.extent,
		ProjectedTokens:      renderedTokens,
		ProjectedBytes:       int64(len(rendered)),
		OmittedCount:         omittedCount,
		OmittedObligations:   omittedObligations,
		RetrievalInstruction: retrieval,
		HandleID:             hdlID,
		SourceVersion:        srcVer,
		Trust:                trust,
		CursorAdvanceAllowed: cursorAllowed,
		NextCursorSeq:        nextCursorSeq,
		RenderedText:         rendered,
	}
	if meta, op, ok := buildOptionalAdmissionRecords(c.now, c.snap, c.handle, c.kind, opKind, c.extent, renderedTokens, true, hdlID, c.blockID, c.groupID, TokenProvCharHeuristic); ok {
		res.BlockMeta = &meta
		res.BlockOp = &op
	}
	return res, nil
}

func buildOptionalAdmissionRecords(
	now time.Time,
	snap ContextSnapshot,
	handle *ScopeHandle,
	kind AdmissionKind,
	opKind BlockOpKind,
	extent OriginalExtent,
	projectedTokens int64,
	shortened bool,
	restoreHandleID string,
	blockID string,
	groupID string,
	prov TokenProvenance,
) (BlockMeta, BlockOp, bool) {
	if handle == nil || handle.Validate() != nil {
		return BlockMeta{}, BlockOp{}, false
	}
	blkID := strings.TrimSpace(blockID)
	if blkID == "" {
		blkID = OpaqueToken("blk", string(kind)+"_"+handle.HandleID+"_"+strconv.FormatUint(handle.SourceVersion, 10), false)
	}
	role := snap.Role
	if !checkRoleValid(role) {
		role = handle.OriginRole
	}
	if now.IsZero() {
		now = time.Unix(1, 0).UTC()
	}
	origTok := extent.Tokens
	if shortened && origTok < max(1, projectedTokens) {
		origTok = max(1, projectedTokens)
	}
	meta := BlockMeta{
		BlockID:          blkID,
		Scope:            handle.Clone(),
		SourceKind:       handle.SourceKind,
		SourceVersion:    handle.SourceVersion,
		Role:             role,
		OriginalPosition: 0,
		ProtocolGroupID:  groupID,
		TokenEstimate:    projectedTokens,
		TokenProvenance:  prov,
		FirstSeenTurn:    snap.LogicalTurn,
		LastSeenTurn:     snap.LogicalTurn,
		FirstSeenAt:      now,
		LastSeenAt:       now,
		Tier:             TierL1,
		Liveness:         LivenessLive,
		Freshness:        1,
		RestoreAvailable: !handle.NoStore && !handle.Revoked,
		Trust:            handle.Trust,
		Shortened:        shortened,
		OriginalTokens:   origTok,
	}
	if err := meta.Validate(); err != nil {
		return BlockMeta{}, BlockOp{}, false
	}
	op := BlockOp{
		Op:              opKind,
		BlockID:         blkID,
		ProtocolGroupID: groupID,
		FromTier:        TierL1,
		ToTier:          TierL1,
		SourceVersion:   handle.SourceVersion,
		BeforeTokens:    extent.Tokens,
		AfterTokens:     projectedTokens,
		PreservesGroup:  true,
		RestoreHandleID: restoreHandleID,
		Shortened:       shortened,
	}
	if err := op.Validate(); err != nil {
		return BlockMeta{}, BlockOp{}, false
	}
	return meta, op, true
}

func checkHandleRecoverable(now time.Time, snap ContextSnapshot, handle *ScopeHandle, restoreAvailable bool, purpose string, forbidNoStore bool) error {
	if snap.Role == "verifier" {
		return ErrAuthorityDenied
	}
	if !restoreAvailable || handle == nil {
		return ErrPolicyDenied
	}
	if forbidNoStore && handle.NoStore {
		return ErrPolicyDenied
	}
	return handle.CanMaterialize(now, snap.ScopeID, snap.Role, purpose)
}

func admitPurpose(purpose string, handle *ScopeHandle) string {
	if strings.TrimSpace(purpose) != "" {
		return purpose
	}
	if handle != nil && strings.TrimSpace(handle.Purpose) != "" {
		return handle.Purpose
	}
	return ""
}

func buildRetrievalInstruction(handle *ScopeHandle, extra string) string {
	parts := make([]string, 0, 4)
	if extra != "" {
		parts = append(parts, extra)
	}
	if handle != nil && handle.Validate() == nil {
		parts = append(parts, fmt.Sprintf("restore_ref handle=%s scope=%s source=%s version=%d",
			handle.HandleID, handle.ScopeID, handle.SourceKind, handle.SourceVersion))
	}
	instr := strings.Join(parts, "; ")
	return RedactSummary(instr, 256)
}

func measureExtent(raw string, totalLines int, exactTokens int64, items int) OriginalExtent {
	lines := totalLines
	if lines <= 0 && raw != "" {
		lines = countLines(raw)
	}
	tok := exactTokens
	if tok <= 0 {
		tok = EstimateTokens(raw)
	}
	return OriginalExtent{
		Bytes:  int64(len(raw)),
		Lines:  lines,
		Tokens: tok,
		Items:  items,
	}
}

func normalizeTokenProvenance(exactTokens int64, prov TokenProvenance) TokenProvenance {
	if prov.Valid() {
		return prov
	}
	if exactTokens > 0 {
		return TokenProvExactProvider
	}
	return TokenProvCharHeuristic
}

func passReasonForFlags(exact, badFormat, incomplete, streamingOrReview bool) ReasonCode {
	switch {
	case exact:
		return ReasonNoChange
	case incomplete:
		return ReasonActiveGroupProtected
	case streamingOrReview:
		return ReasonUnsafeBoundary
	case badFormat:
		return ReasonFallbackDeterministic
	default:
		return ReasonNoChange
	}
}

func reasonForGateError(live AdmissionLiveState, err error) ReasonCode {
	switch {
	case live.Streaming:
		return ReasonStreamingActive
	case live.PendingReview:
		return ReasonPendingReviewOrVote
	case live.IncompleteGroup:
		return ReasonActiveGroupProtected
	case live.CoverageGap:
		return ReasonCoverageGap
	case err != nil && strings.Contains(err.Error(), "role"):
		return ReasonAuthorityDenied
	default:
		return ReasonUnsafeBoundary
	}
}

func countLines(s string) int {
	if s == "" {
		return 0
	}
	n := strings.Count(s, "\n") + 1
	if strings.HasSuffix(s, "\n") {
		n--
	}
	return max(1, n)
}

func countNonEmptyLines(s string) int {
	if s == "" {
		return 0
	}
	n := 0
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			n++
		}
	}
	return n
}

func hasUnclassifiedBuildFailure(raw string) bool {
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "panic:") ||
			strings.HasPrefix(lower, "fatal error:") ||
			strings.HasPrefix(trimmed, "--- FAIL:") ||
			strings.HasPrefix(trimmed, "FAIL\t") ||
			trimmed == "FAIL" {
			return true
		}
	}
	return false
}

func extractBuildWarnings(raw string) []string {
	var warnings []string
	seen := make(map[string]struct{})
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "warning:") ||
			strings.Contains(lower, ": warning:") ||
			strings.Contains(lower, "deprecated:") {
			if _, ok := seen[trimmed]; !ok {
				seen[trimmed] = struct{}{}
				warnings = append(warnings, trimmed)
			}
		}
	}
	return warnings
}

func parseFailedTests(raw string, passed, failed, skipped int) ([]TestFailure, int, int, int, bool) {
	lines := strings.Split(raw, "\n")
	var failures []TestFailure
	var active *TestFailure
	var activeBuf []string
	var pkg string
	sawPkgFailSummary := false
	sawUnattachedFatal := false

	flushActive := func() {
		if active == nil {
			return
		}
		if len(activeBuf) > 0 {
			active.Excerpt = strings.Join(activeBuf, "\n")
		} else {
			active.Excerpt = active.FailureID
		}
		failures = append(failures, *active)
		active = nil
		activeBuf = nil
	}

	for idx, line := range lines {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "--- PASS:"):
			flushActive()
			passed++
		case strings.HasPrefix(trimmed, "--- SKIP:"):
			flushActive()
			skipped++
		case strings.HasPrefix(trimmed, "--- FAIL:") || strings.HasPrefix(trimmed, "FAIL:"):
			flushActive()
			failed++
			name := extractFailureTestName(trimmed)
			if name == "" {
				return nil, passed, failed, skipped, true
			}
			active = &TestFailure{
				FailureID:  name,
				Package:    pkg,
				LineNumber: idx + 1,
			}
			activeBuf = []string{trimmed}
		case strings.HasPrefix(trimmed, "FAIL\t"):
			flushActive()
			fields := strings.Fields(trimmed)
			if len(fields) >= 2 {
				pkg = fields[1]
				if len(failures) > 0 && failures[len(failures)-1].Package == "" {
					failures[len(failures)-1].Package = pkg
				}
			}
			sawPkgFailSummary = true
		case strings.HasPrefix(strings.ToLower(trimmed), "panic:") || strings.HasPrefix(strings.ToLower(trimmed), "fatal error:"):
			if active != nil {
				activeBuf = append(activeBuf, trimmed)
			} else {
				sawUnattachedFatal = true
			}
		case strings.HasPrefix(trimmed, "=== RUN") || strings.HasPrefix(trimmed, "ok\t"):
			flushActive()
		default:
			if active != nil && trimmed != "" {
				activeBuf = append(activeBuf, trimmed)
			}
		}
	}
	flushActive()

	if sawUnattachedFatal || (len(failures) == 0 && sawPkgFailSummary) {
		return nil, passed, failed, skipped, true
	}
	return failures, passed, failed, skipped, false
}

func extractFailureTestName(trimmed string) string {
	rest := trimmed
	if strings.HasPrefix(rest, "--- FAIL:") {
		rest = strings.TrimSpace(strings.TrimPrefix(rest, "--- FAIL:"))
	} else if strings.HasPrefix(rest, "FAIL:") {
		rest = strings.TrimSpace(strings.TrimPrefix(rest, "FAIL:"))
	}
	if rest == "" {
		return ""
	}
	fields := strings.Fields(rest)
	return fields[0]
}

func allFailuresValid(failures []TestFailure) bool {
	for _, f := range failures {
		if strings.TrimSpace(f.FailureID) == "" {
			return false
		}
		if strings.TrimSpace(f.Excerpt) == "" && strings.TrimSpace(f.Summary) == "" {
			return false
		}
	}
	return true
}

func passiveSignature(e BoardDeltaEntry) string {
	if strings.TrimSpace(e.DedupeKey) != "" {
		return "key:" + strings.TrimSpace(e.DedupeKey)
	}
	return strings.Join([]string{
		strings.TrimSpace(e.Kind),
		strings.TrimSpace(e.Action),
		strings.TrimSpace(e.Intent),
		strings.TrimSpace(e.Author),
		strings.TrimSpace(e.RenderedText),
	}, "\x00")
}

func entryTokens(e BoardDeltaEntry) int64 {
	if e.Tokens > 0 {
		return e.Tokens
	}
	return max(1, EstimateTokens(formatBoardEntryLine(e)))
}

func estimateBoardEntriesTokens(entries []BoardDeltaEntry) int64 {
	var total int64
	for _, e := range entries {
		total += entryTokens(e)
	}
	return total
}

func formatBoardEntryLine(e BoardDeltaEntry) string {
	return fmt.Sprintf("#%d [%s/%s] %s: %s", e.Seq, e.Kind, e.Action, e.Author, strings.TrimSpace(e.RenderedText))
}

func formatBoardEntriesRaw(entries []BoardDeltaEntry) string {
	var b strings.Builder
	for i, e := range entries {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(formatBoardEntryLine(e))
	}
	return b.String()
}

func hasAnyUnshortenableEntry(entries []BoardDeltaEntry) bool {
	for _, e := range entries {
		if e.isUnshortenable() {
			return true
		}
	}
	return false
}

func extractRawInput(req AdmissionRequest) string {
	switch req.Kind {
	case AdmissionKindBuildSuccess:
		if req.BuildSuccess != nil && req.BuildSuccess.RawOutput != "" {
			return req.BuildSuccess.RawOutput
		}
	case AdmissionKindFailedTest:
		if req.FailedTest != nil && req.FailedTest.RawOutput != "" {
			return req.FailedTest.RawOutput
		}
	case AdmissionKindUnchangedRead:
		if req.UnchangedRead != nil && req.UnchangedRead.RawOutput != "" {
			return req.UnchangedRead.RawOutput
		}
	case AdmissionKindBoardDelta:
		if req.BoardDelta != nil {
			if req.BoardDelta.RawOutput != "" {
				return req.BoardDelta.RawOutput
			}
			return formatBoardEntriesRaw(req.BoardDelta.Entries)
		}
	}
	return req.RawFallback
}
