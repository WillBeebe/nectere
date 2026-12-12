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

type Settlement string

const (
	Wait        Settlement = "wait"
	Manual      Settlement = "manual"
	Accept      Settlement = "accept"
	Rework      Settlement = "rework"
	Renegotiate Settlement = "renegotiate"
	Exhausted   Settlement = "exhausted"
)

func DecideSettlement(task *model.TaskRecord, decision Decision, automatic bool, maxRework int) Settlement {
	if !automatic {
		return Manual
	}
	if !decision.AllReviewed && !decision.FastRejectReady {
		return Wait
	}
	if task.ReportOutcome == nex.WorkSpecDefect {
		return Renegotiate
	}
	if !decision.AnyBlockingDissent {
		return Accept
	}
	if maxRework <= 0 {
		maxRework = 2
	}
	if int(task.Generation) <= maxRework {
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
