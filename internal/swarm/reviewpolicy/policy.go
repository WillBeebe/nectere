// Package reviewpolicy contains deterministic review decisions. It neither
// mutates its inputs nor performs signing, persistence, scheduling, or I/O.
package reviewpolicy

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func BlockingDissentPolicy(policy string) bool {
	return evalBlockingDissent(policy)
}

func AllReviewed(task *model.TaskRecord) bool {
	if task == nil {
		return false
	}
	for _, name := range task.RequiredWitnesses {
		if !slices.ContainsFunc(task.Reviews, func(r model.ReviewRecord) bool { return r.Witness == name }) {
			return false
		}
	}
	return true
}

// MissingWitnesses preserves required-witness order and the public @name format.
func MissingWitnesses(task *model.TaskRecord) []string {
	if task == nil {
		return nil
	}
	var missing []string
	for _, name := range task.RequiredWitnesses {
		if !slices.ContainsFunc(task.Reviews, func(r model.ReviewRecord) bool { return r.Witness == name }) {
			missing = append(missing, "@"+name)
		}
	}
	return missing
}

func FastRejectReady(task *model.TaskRecord) bool {
	return task != nil && task.DissentPolicy == "block_fast" && slices.ContainsFunc(task.Reviews, func(r model.ReviewRecord) bool {
		return r.Dissent && slices.Contains(task.RequiredWitnesses, r.Witness)
	})
}

type Decision struct {
	AllReviewed, BlockingPolicy, BlockingDissent, AnyBlockingDissent   bool
	FastRejectReady, ReadyForCoordinator, Split, FirstBlockFastDissent bool
	SplitApprovers, SplitDissents                                      []string
}

// Evaluate is called after a verified review is appended. PriorBlockingDissent
// refers to the snapshot before that append, so first-dissent effects happen once.
func Evaluate(task *model.TaskRecord, dissent, v3Blocking, priorBlockingDissent bool) Decision {
	if task == nil {
		return Decision{}
	}
	d := Decision{AllReviewed: AllReviewed(task), BlockingPolicy: BlockingDissentPolicy(task.DissentPolicy) || v3Blocking, FastRejectReady: FastRejectReady(task)}
	d.BlockingDissent = dissent && d.BlockingPolicy
	d.ReadyForCoordinator = d.AllReviewed || d.BlockingDissent || task.ReportOutcome == nex.WorkSpecDefect
	d.FirstBlockFastDissent = dissent && task.DissentPolicy == "block_fast" && !priorBlockingDissent
	for _, r := range task.Reviews {
		if r.Dissent {
			d.AnyBlockingDissent = d.AnyBlockingDissent || BlockingDissentPolicy(task.DissentPolicy) || r.ReviewSeverity == nex.SeverityBlocking || r.ReviewSeverity == nex.SeverityCritical
			d.SplitDissents = append(d.SplitDissents, fmt.Sprintf("@%s: %s", r.Witness, Truncate(r.Assessment, 160)))
		} else {
			d.SplitApprovers = append(d.SplitApprovers, r.Witness)
		}
	}
	d.Split = len(d.SplitApprovers) > 0 && len(d.SplitDissents) > 0
	return d
}

const (
	DefaultMaxAutoRework    = model.DefaultMaxAutoRework
	DefaultInfraRetryBudget = model.DefaultInfraRetryBudget
)

type Settlement string

const (
	Wait        Settlement = "wait"
	Manual      Settlement = "manual"
	Accept      Settlement = "accept"
	Rework      Settlement = "rework"
	InfraRetry  Settlement = "infra_retry"
	Renegotiate Settlement = "renegotiate"
	Exhausted   Settlement = "exhausted"
)

// IsInfraFailure deterministically classifies whether a failed or dissented attempt
// was caused by infrastructure, RPC/command timeout, credential, code_sync/worktree,
// or remote verifier execution/dispatch failure rather than a genuine code, test, or
// specification defect.
//
// Both failed_safely summaries and dissenting review assessments are gated on
// harness-emitted failure prefixes or structured error codes (matching
// IsQuotaExhaustedReview / IsQuotaExhaustedWorkReport) so LLM-authored prose
// citing infra keywords does not trigger false InfraRetry loops on unchanged code.
func IsInfraFailure(task *model.TaskRecord, reviews []model.ReviewRecord) bool {
	if task != nil && task.ReportOutcome == nex.WorkSpecDefect {
		return false
	}
	revs := reviews
	if revs == nil && task != nil {
		revs = task.Reviews
	}
	isFailedSafely := task != nil && task.ReportOutcome == nex.WorkFailedSafely
	workerInfra := isFailedSafely && isStructuredInfraWorkReport(task.ReportSummary)
	dissentCount := 0
	infraDissentCount := 0
	nonInfraDissentCount := 0
	for _, r := range revs {
		if !r.Dissent {
			continue
		}
		dissentCount++
		if isStructuredInfraReview(r.Assessment, isFailedSafely) {
			infraDissentCount++
		} else {
			nonInfraDissentCount++
		}
	}
	if workerInfra {
		return true
	}
	if dissentCount > 0 {
		return infraDissentCount > 0 && nonInfraDissentCount == 0
	}
	return false
}

var (
	harnessInfraReviewPrefixes = []string{
		"fail-closed dissent: remote verifier ",
		"fail-closed dissent: packet_mesh ",
		"code_sync unpack failed",
		"code_sync unpack error",
		"code_sync unpack err",
		"code_sync unpack timeout",
		"code_sync unpack timed out",
		"code_sync unpack mismatch",
		"code_sync unpack:",
		"code_sync abort:",
		"code_sync transfer failed:",
		"code_sync failed:",
		"code_sync error:",
		"code_sync timeout:",
		"code_sync timed out:",
		"code_sync mismatch:",
		"code_sync unavailable:",
		"code_sync missing:",
		"review_request failed",
		"review_request code_sync failed",
		"review dispatch failed",
		"dispatchremotereview",
		"refusing to queue review without code",
		"refusing to dispatch review without code",
		"rpc error:",
		"fatal: unable to create ",
		"infra_failure:",
		"[infra_failure]",
		"infra_error:",
		"[infra_error]",
	}

	harnessInfraWorkReportPrefixes = []string{
		"remote worker ",
		"apply reverse work_report code_sync",
		"apply incoming code_sync",
		"apply task_dispatch code_sync",
		"apply child_swarm_dispatch code_sync",
		"preparecodesync failed",
		"code_sync unpack failed",
		"code_sync unpack error",
		"code_sync unpack err",
		"code_sync unpack timeout",
		"code_sync unpack timed out",
		"code_sync unpack mismatch",
		"code_sync unpack:",
		"code_sync abort:",
		"code_sync transfer failed",
		"code_sync failed:",
		"code_sync error:",
		"code_sync timeout:",
		"code_sync timed out:",
		"code_sync mismatch:",
		"code_sync unavailable:",
		"code_sync missing:",
		"rpc error:",
		"fatal: unable to create ",
		"git add ",
		"git commit ",
		"git fetch",
		"git checkout",
		"git worktree",
		"context deadline exceeded",
		"deadline exceeded",
		"credential expired",
		"credentials expired",
		"sso credential expired",
		"certificate expired",
		"auth token expired",
		"worker stalled in waitforconversationfullyidle",
		"waitforconversationfullyidle:",
		"waitforconversationfullyidle err",
		"no comlink circuit",
		"comlink peer offline",
		"transport is closing",
		"connection reset by peer",
		"dial tcp",
		"i/o timeout",
		"rpc timeout",
		"rpc timed out",
		"command timeout",
		"command timed out",
		"execution timeout",
		"execution timed out",
		"infra_failure:",
		"[infra_failure]",
		"infra_error:",
		"[infra_error]",
	}
)

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

func hasStructuredInfraCode(low string) bool {
	if strings.HasPrefix(low, "infra_failure:") || strings.HasPrefix(low, "[infra_failure]") ||
		strings.HasPrefix(low, "infra_error:") || strings.HasPrefix(low, "[infra_error]") {
		return true
	}
	if strings.HasPrefix(low, "rpc error:") &&
		(strings.Contains(low, "code = deadlineexceeded") ||
			strings.Contains(low, "code = unavailable") ||
			strings.Contains(low, "code = resourceexhausted")) {
		return true
	}
	return false
}

func isStructuredInfraReview(raw string, isFailedSafely bool) bool {
	low := strings.ToLower(strings.TrimSpace(raw))
	if low == "" || !hasAnyPrefix(low, harnessInfraReviewPrefixes) {
		return false
	}
	if strings.HasPrefix(low, "fail-closed dissent: packet_mesh ") || hasStructuredInfraCode(low) {
		return true
	}
	return isInfraFailureText(low, isFailedSafely)
}

func isStructuredInfraWorkReport(raw string) bool {
	low := strings.ToLower(strings.TrimSpace(raw))
	if low == "" || !hasAnyPrefix(low, harnessInfraWorkReportPrefixes) {
		return false
	}
	if strings.HasPrefix(low, "remote worker packet_mesh ") || hasStructuredInfraCode(low) {
		return true
	}
	return isInfraFailureText(low, true)
}

func isInfraFailureText(raw string, isFailedSafely bool) bool {
	low := strings.ToLower(strings.TrimSpace(raw))
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Infra
}

// One evaluation yields all three flags, including any matches carried
// across windows of a long report.
func hasQuotaFailure(low string, failedSafely bool) bool {
	result, err := evalInfraText(low, failedSafely)
	return err == nil && (result.Remote || result.Timeout) && result.Quota
}

// IsQuotaExhaustedReview reports whether a witness dissent is a synthetic
// remote-verifier execution failure caused by quota exhaustion or HTTP 429
// (including HTTP 500 RPC wrappers carrying ResourceExhausted / HTTP 429).
// Requires the harness-generated "fail-closed dissent: remote verifier " prefix
// (excluding code_sync failures) so LLM-authored reviews quoting a failed
// worker's ResourceExhausted report never blame or poison the verifier's bucket.
func IsQuotaExhaustedReview(assessment string) bool {
	low := strings.ToLower(strings.TrimSpace(assessment))
	if low == "" || !strings.HasPrefix(low, "fail-closed dissent: remote verifier ") {
		return false
	}
	if strings.Contains(low, "code_sync") {
		return false
	}
	return hasQuotaFailure(low, false)
}

// IsQuotaExhaustedWorkReport reports whether a failed_safely work report's
// summary or content is a synthetic remote-worker execution failure caused by
// quota exhaustion or HTTP 429 (excluding code_sync/worktree/packet_mesh errors).
func IsQuotaExhaustedWorkReport(summary, content string) bool {
	for _, raw := range []string{summary, content} {
		low := strings.ToLower(strings.TrimSpace(raw))
		if low == "" || !strings.HasPrefix(low, "remote worker ") {
			continue
		}
		if strings.Contains(low, "code_sync") || strings.Contains(low, "worktree") || strings.Contains(low, "packet_mesh") {
			continue
		}
		if hasQuotaFailure(low, true) {
			return true
		}
	}
	return false
}

func DecideSettlement(task *model.TaskRecord, decision Decision, automatic bool, maxRework int, infraBudget ...int) Settlement {
	if !automatic {
		return Manual
	}
	if task != nil && task.ReportOutcome == nex.WorkSpecDefect {
		return Renegotiate
	}
	if !decision.AllReviewed && !decision.FastRejectReady {
		return Wait
	}
	if task == nil {
		return Exhausted
	}
	if !decision.AnyBlockingDissent {
		return Accept
	}
	if IsInfraFailure(task, task.Reviews) {
		maxInfra := DefaultInfraRetryBudget
		if len(infraBudget) > 0 && infraBudget[0] > 0 {
			maxInfra = infraBudget[0]
		}
		if task.InfraRetryCount < maxInfra {
			return InfraRetry
		}
		return Exhausted
	}
	if maxRework <= 0 {
		maxRework = DefaultMaxAutoRework
	}
	usedReworks := task.CodeReworkCount
	if usedReworks == 0 && task.Generation > 1 {
		if derived := int(task.Generation) - 1 - task.InfraRetryCount; derived > 0 {
			usedReworks = derived
		}
	}
	if usedReworks < maxRework {
		return Rework
	}
	return Exhausted
}

func StageReviewIsBlocking(spec nex.ProtocolSpecV3, stageID string, review nex.GradedReview) (bool, error) {
	for _, stage := range spec.Stages {
		if stage.ID != stageID {
			continue
		}
		policy := spec.ReviewPolicy
		if stage.ReviewPolicy != nil {
			policy = *stage.ReviewPolicy
		}
		if err := policy.Validate(); err != nil {
			return false, err
		}
		if !review.Severity.Valid() {
			return false, nex.ErrProtocolV3Review
		}
		return !review.Approve || review.Severity.IsBlocking(policy), nil
	}
	return false, nex.ErrProtocolV3Stage
}

func EvaluateQuorum(quorum *nex.WitnessQuorum, policy nex.GradedReviewPolicy, reviews []nex.GradedReview, family string) (nex.QuorumEvaluation, error) {
	if quorum == nil {
		if len(reviews) == 0 {
			return nex.QuorumEvaluation{Status: nex.QuorumPending, Reason: "awaiting_reviews"}, nil
		}
		quorum = &nex.WitnessQuorum{RequiredM: len(reviews), TotalN: len(reviews)}
	}
	return quorum.EvaluateQuorumWithContext(reviews, policy, strings.ToLower(strings.TrimSpace(family)))
}

// Truncate is the established board/calibration text normalization. Limits are
// byte counts and cannot split a UTF-8 code point.
func Truncate(s string, limit int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if limit <= 0 || len(s) <= limit {
		return s
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return strings.TrimSpace(s[:limit])
}
