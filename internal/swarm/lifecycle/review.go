package lifecycle

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReviewCommit is detached before unlocking the aggregate. V3 causal proof
// preparation remains a separate authority port until P17; its verified result
// determines Dissent before this protocol commitment is submitted.
type ReviewCommit struct {
	TaskName, Caller, ProtocolID, ActorID, Scope, ReportHash, AssessmentHash string
	Generation, Height                                                       uint64
	Dissent                                                                  bool
	Attestation                                                              *nex.ExecutionAttestation
}

type ReviewReceipt struct {
	ProtocolID, ReportHash, Head string
	// CommitHash binds all reserved review inputs, including witness identity
	// and attestation. It is an internal receipt fence, not a protocol event.
	CommitHash         string
	Generation, Height uint64
	Dissent            bool
}

type ReviewTransition struct {
	Expected         TaskVersion
	Commit           ReviewCommit
	Receipt          ReviewReceipt
	Record           model.ReviewRecord
	V3Blocking       bool
	Now              time.Time
	Automatic        bool
	MaxRework        int
	InfraRetryBudget int
}

// ReviewResult describes policy effects; the legacy owner applies Task exactly
// once, then dispatches board/runtime/resource effects in its existing order.
type ReviewResult struct {
	Task       *model.TaskRecord
	Decision   reviewpolicy.Decision
	Settlement reviewpolicy.Settlement
}

func ApplyReview(current *model.TaskRecord, in ReviewTransition) (ReviewResult, error) {
	if err := validateReview(current, in); err != nil {
		return ReviewResult{}, err
	}
	return projectReview(model.CloneTask(current), in), nil
}

func validateReview(current *model.TaskRecord, in ReviewTransition) error {
	c, r := in.Commit, in.Receipt
	if !in.Expected.Matches(current) {
		return fmt.Errorf("task %q state changed concurrently during witness review", c.TaskName)
	}
	if in.Now.IsZero() {
		return fmt.Errorf("review transition requires an explicit timestamp")
	}
	if r.Head == "" || r.CommitHash != nex.Hash(c) || r.ProtocolID != c.ProtocolID || r.ReportHash != c.ReportHash || r.Generation != c.Generation || r.Height != c.Height || r.Dissent != c.Dissent || current.Name != c.TaskName || current.ProtocolID != c.ProtocolID || current.ReportHash != c.ReportHash || current.Generation != c.Generation {
		return fmt.Errorf("task %q review receipt does not match reserved command", c.TaskName)
	}
	if slices.ContainsFunc(current.Reviews, func(r model.ReviewRecord) bool { return r.Witness == c.Caller }) {
		return fmt.Errorf("@%s already submitted a WitnessReview for task %q (gen %d)", c.Caller, c.TaskName, c.Generation)
	}
	return nil
}

// projectReview cannot fail after validation and retains no mutable inputs.
func projectReview(next *model.TaskRecord, in ReviewTransition) ReviewResult {
	c, r := in.Commit, in.Receipt
	in.Now = in.Now.UTC()
	priorBlocking := reviewpolicy.BlockingDissentPolicy(next.DissentPolicy) && slices.ContainsFunc(next.Reviews, func(r model.ReviewRecord) bool { return r.Dissent })
	record := in.Record
	record.Witness, record.WitnessID = c.Caller, c.ActorID
	record.Dissent, record.AssessmentHash = c.Dissent, c.AssessmentHash
	record.ReceiptHash, record.Timestamp = r.Head, in.Now
	record.Attestation = nil
	if c.Attestation != nil {
		attestation := *c.Attestation
		record.Attestation = &attestation
	}
	next.AttemptHeight, next.ProtocolHead = r.Height+1, r.Head
	if record.ProtocolVersion > next.ProtocolVersion {
		next.ProtocolVersion = record.ProtocolVersion
	}
	next.Reviews = append(next.Reviews, record)
	if record.ChallengeAssessment != "" {
		next.ChallengeCount++
	}
	d := reviewpolicy.Evaluate(next, c.Dissent, in.V3Blocking, priorBlocking)
	if d.AllReviewed || d.FastRejectReady {
		SetTaskStatus(next, model.TaskStatusReviewed, in.Now)
	}
	if d.Split {
		next.PriorSplitCalibration = reviewpolicy.Truncate(strings.Join(d.SplitDissents, "; "), 400)
		next.PriorSplitApprovers = slices.Clone(d.SplitApprovers)
		next.PriorSplitGeneration = next.Generation
	}
	next.UpdatedAt = in.Now
	settlement := reviewpolicy.DecideSettlement(next, d, in.Automatic, in.MaxRework, in.InfraRetryBudget)
	switch settlement {
	case reviewpolicy.InfraRetry:
		next.InfraRetryCount++
	case reviewpolicy.Rework:
		next.CodeReworkCount++
	}
	return ReviewResult{Task: next, Decision: d, Settlement: settlement}
}

// ApplyChallenge updates a recorded review without a second protocol command.
// The aggregate validates witness eligibility and holds its reservation/lock.
func ApplyChallenge(current *model.TaskRecord, caller, text string, cap int, now time.Time) (*model.TaskRecord, error) {
	idx := slices.IndexFunc(current.Reviews, func(r model.ReviewRecord) bool { return r.Witness == caller })
	if idx < 0 {
		return nil, fmt.Errorf("@%s has no review to challenge", caller)
	}
	if text == "" {
		return nil, fmt.Errorf("@%s already submitted a WitnessReview for task %q (gen %d)", caller, current.Name, current.Generation)
	}
	approve := slices.ContainsFunc(current.Reviews, func(r model.ReviewRecord) bool { return !r.Dissent })
	dissent := slices.ContainsFunc(current.Reviews, func(r model.ReviewRecord) bool { return r.Dissent })
	if !approve || !dissent {
		return nil, fmt.Errorf("challenge_assessment is only permitted on split witness verdicts for task %q", current.Name)
	}
	if current.ChallengeCount >= cap {
		return nil, fmt.Errorf("witness challenge cap (%d exchange per generation) already reached for task %q (gen %d)", cap, current.Name, current.Generation)
	}
	next := model.CloneTask(current)
	next.Reviews[idx].ChallengeAssessment = text
	next.ChallengeCount++
	next.UpdatedAt = now
	return next, nil
}
