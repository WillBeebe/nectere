// Package reviewpolicy contains deterministic review decisions. It neither
// mutates its inputs nor performs signing, persistence, scheduling, or I/O.
package reviewpolicy

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func BlockingDissentPolicy(policy string) bool {
	return policy == "" || policy == "block" || policy == "block_fast"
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
	d.ReadyForCoordinator = d.AllReviewed || d.BlockingDissent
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
func IsInfraFailure(task *model.TaskRecord, reviews []model.ReviewRecord) bool {
	if task != nil && task.ReportOutcome == nex.WorkSpecDefect {
		return false
	}
	revs := reviews
	if revs == nil && task != nil {
		revs = task.Reviews
	}
	isFailedSafely := task != nil && task.ReportOutcome == nex.WorkFailedSafely
	workerInfra := isFailedSafely && isInfraFailureText(task.ReportSummary, true)
	dissentCount := 0
	infraDissentCount := 0
	nonInfraDissentCount := 0
	for _, r := range revs {
		if !r.Dissent {
			continue
		}
		dissentCount++
		if isInfraFailureText(r.Assessment, isFailedSafely) {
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

func isInfraFailureText(raw string, isFailedSafely bool) bool {
	low := strings.ToLower(strings.TrimSpace(raw))
	if low == "" {
		return false
	}
	return isInfraCredentialText(low) ||
		isInfraTimeoutText(low, isFailedSafely) ||
		isInfraCodeSyncOrWorktreeText(low, isFailedSafely) ||
		isInfraRemoteExecutionText(low, isFailedSafely)
}

func isInfraCredentialText(low string) bool {
	for _, needle := range []string{
		"sso credential",
		"credential expired",
		"credentials expired",
		"certificate expired",
		"auth token expired",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func isInfraTimeoutText(low string, isFailedSafely bool) bool {
	for _, needle := range []string{
		"context deadline exceeded",
		"deadline exceeded",
		"rpc timeout",
		"rpc timed out",
		"command timeout",
		"command timed out",
		"execution timeout",
		"execution timed out",
		"connection timed out",
		"i/o timeout",
		"dial tcp",
		"timed out waiting",
		"transport is closing",
		"connection reset by peer",
		"no comlink circuit",
		"comlink peer offline",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	if strings.Contains(low, "waitforconversationfullyidle") {
		if isFailedSafely {
			return true
		}
		for _, ctxCue := range []string{
			"fail",
			"timeout",
			"timed out",
			"deadline",
			"rpc",
			"stalled",
			"hang",
			"hung",
			"unavailable",
			"aborted",
			"cancel",
			"waitforconversationfullyidle:",
			"waitforconversationfullyidle err",
			"in waitforconversationfullyidle",
			"remote verifier",
			"fail-closed",
		} {
			if strings.Contains(low, ctxCue) {
				return true
			}
		}
	}
	if isFailedSafely && strings.Contains(low, "timed out") &&
		!strings.Contains(low, "unit test") && !strings.Contains(low, "go test") {
		return true
	}
	return false
}

func isInfraCodeSyncOrWorktreeText(low string, isFailedSafely bool) bool {
	if (isFailedSafely && (strings.Contains(low, "index.lock") || strings.Contains(low, "index lock"))) ||
		strings.Contains(low, "index.lock': file exists") ||
		strings.Contains(low, "index.lock: file exists") {
		return true
	}
	for _, needle := range []string{
		"commit not materialized",
		"commit-not-materialized",
		"commits not materialized",
		"changes not materialized",
		"worktree not materialized",
		"not materialized",
		"code_sync unpack fail",
		"code_sync unpack error",
		"code_sync unpack err",
		"code_sync unpack timeout",
		"code_sync unpack timed out",
		"code_sync unpack mismatch",
		"code_sync unpack:",
		"code_sync worktree unpack",
		"unpacking code_sync",
		"failed to unpack code_sync",
		"worktree unpack failed",
		"isolated git worktree setup failed",
		"reverse code_sync failed",
		"task_dispatch code_sync",
		"preparecodesync failed",
		"apply incoming code_sync",
		"apply reverse work_report code_sync",
		"code_sync transfer failed",
		"review_request code_sync failed",
		"refusing to queue review without code",
		"refusing to dispatch review without code",
		"no matching local git repository",
		"repo fingerprint mismatch",
		"missing code_sync",
		"code_sync missing",
		"without code_sync",
		"no code_sync",
		"code_sync failed",
		"code_sync error",
		"code_sync timeout",
		"code_sync timed out",
		"code_sync mismatch",
		"code_sync unavailable",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	if strings.Contains(low, "deliverable git worktree") {
		for _, missCue := range []string{
			"missing",
			"absent",
			"without",
			"empty",
			"lacks",
			"unavailable",
			"not found",
			"not present",
			"not provided",
			"not attached",
			"not unpacked",
			"not materialized",
			"stale",
			"failed",
			"error",
			"mismatch",
			"no deliverable git worktree",
		} {
			if strings.Contains(low, missCue) {
				return true
			}
		}
	}
	return false
}

func isInfraRemoteExecutionText(low string, isFailedSafely bool) bool {
	for _, needle := range []string{
		"fail-closed dissent: remote verifier",
		"remote verifier execution failed",
		"remote verifier dispatch failed",
		"remote verifier startcascade failed",
		"remote verifier sendusercascademessage failed",
		"remote verifier executor error",
		"remote verifier code_sync",
		"remote verifier returned empty reply",
		"remote verifier provided no assessment",
		"dispatchremotereview",
		"review dispatch failed",
		"review_request failed",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	if strings.Contains(low, "remote verifier") {
		for _, errCue := range []string{
			"failed",
			"failure",
			"error",
			"timeout",
			"timed out",
			"offline",
			"unavailable",
			"unreachable",
			"dispatch fail",
			"dispatch error",
			"dispatch timeout",
			"dispatch timed out",
			"failed to dispatch",
			"unable to dispatch",
			"cannot dispatch",
			"could not dispatch",
			"empty reply",
			"no assessment",
			"not found",
			"disconnected",
			"crashed",
			"panicked",
		} {
			if strings.Contains(low, errCue) {
				return true
			}
		}
	}
	if isFailedSafely && strings.Contains(low, "remote worker") {
		for _, errCue := range []string{
			"execution failed",
			"dispatch failed",
			"startcascade failed",
			"sendusercascademessage failed",
			"reverse code_sync failed",
			"worktree setup failed",
			"executor error",
			"empty reply",
			"timed out",
			"timeout",
		} {
			if strings.Contains(low, errCue) {
				return true
			}
		}
	}
	return false
}

// hasQuotaExhaustedText reports whether normalized lowercase text contains an
// explicit quota-exhaustion or HTTP 429 marker.
func hasQuotaExhaustedText(low string) bool {
	for _, needle := range []string{
		"resourceexhausted",
		"resource_exhausted",
		"http 429",
		"status 429",
		"too many requests",
		"individual quota reached",
		"quota exceeded",
		"quota exhausted",
		"rate limit exceeded",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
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
	if !isInfraRemoteExecutionText(low, false) && !isInfraTimeoutText(low, false) {
		return false
	}
	return hasQuotaExhaustedText(low)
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
		if (isInfraRemoteExecutionText(low, true) || isInfraTimeoutText(low, true)) && hasQuotaExhaustedText(low) {
			return true
		}
	}
	return false
}

func DecideSettlement(task *model.TaskRecord, decision Decision, automatic bool, maxRework int, infraBudget ...int) Settlement {
	if !automatic {
		return Manual
	}
	if !decision.AllReviewed && !decision.FastRejectReady {
		return Wait
	}
	if task == nil {
		return Exhausted
	}
	if task.ReportOutcome == nex.WorkSpecDefect {
		return Renegotiate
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
