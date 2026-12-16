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
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Infra == "yes"
}

func isInfraCredentialText(low string) bool {
	res, err := evalInfraText(low, false)
	return err == nil && res.Cred == "yes"
}

func isInfraTimeoutText(low string, isFailedSafely bool) bool {
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Timeout == "yes"
}

func isInfraCodeSyncOrWorktreeText(low string, isFailedSafely bool) bool {
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Codesync == "yes"
}

func isInfraRemoteExecutionText(low string, isFailedSafely bool) bool {
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Remote == "yes"
}

// hasQuotaExhaustedText reports whether normalized lowercase text contains an
// explicit quota-exhaustion or HTTP 429 marker.
func hasQuotaExhaustedText(low string) bool {
	res, err := evalInfraText(low, false)
	return err == nil && res.Quota == "yes"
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
