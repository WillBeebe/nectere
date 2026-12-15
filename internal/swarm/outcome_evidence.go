package swarm

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/views/progress"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Bounded, process-local associations. A cache miss, restart or eviction
// loses the positive label. A status read never triggers proof replay.
var outcomeEvidenceIndex = NewVerifiedProofCache(2048, 2<<20)

type outcomeReview struct {
	Actor, Assessment, Receipt string
	Dissent                    bool
}

type outcomeHandoff struct {
	Report, Summary, Reviews string
	ArtifactsChecked         bool
}

func outcomeHandoffKey(swarmID, taskID, resultHash string) string {
	return ProofCacheKey("outcome/handoff/v1", []byte(swarmID), []byte(taskID), []byte(resultHash))
}

func failedOutcomeHandoff(swarmID, taskID, resultHash string) {
	outcomeEvidenceIndex.Put(outcomeHandoffKey(swarmID, taskID, resultHash), outcomeHandoff{}, 256)
}

// Called only after Nexum verified the full handoff against the independently
// pinned task and result. Keep hashes, never proof bytes or report bodies.
func indexOutcomeHandoff(swarmID string, h nex.TaskHandoff, resultHash string, artifactsChecked bool) {
	if h.Result.Outcome != nex.TaskAccepted || h.Result.Lease.TaskID == "" || resultHash == "" {
		return
	}
	var entry outcomeHandoff
	var reviews []outcomeReview
	resolved := false
	for _, ev := range h.Protocol.Events {
		cmd := ev.Command
		switch {
		case cmd.Report != nil:
			entry.Report = nex.Hash(*cmd.Report)
			entry.Summary = cmd.Report.ReasonHash
		case cmd.Review != nil:
			if cmd.Review.ReportHash != entry.Report {
				return
			}
			reviews = append(reviews, outcomeReview{cmd.Actor, cmd.Review.AssessmentHash, ev.ReceiptHash, cmd.Review.Dissent})
		case cmd.Resolution != nil:
			resolved = cmd.Resolution.Outcome == "accept" && cmd.Resolution.ReportHash == entry.Report
		}
	}
	if !resolved || entry.Report == "" {
		return
	}
	entry.Reviews = nex.Hash(reviews)
	entry.ArtifactsChecked = artifactsChecked
	key := outcomeHandoffKey(swarmID, h.Result.Lease.TaskID, resultHash)
	outcomeEvidenceIndex.Put(key, entry, 512)
}

func outcomeProof(s *SwarmSnapshot, o Outcome, operator bool) Outcome {
	if s == nil || o.Subject == nil || o.Subject.ResultRef == "" {
		return o
	}
	t := s.Tasks[o.Subject.Task]
	if t == nil || t.Result == nil || t.Status != TaskStatusAccepted || t.Generation != o.Subject.Generation || t.ResultHash != o.Subject.ResultRef || t.Result.Lease.GoalID != s.NexumGoalID || t.Result.Outcome != nex.TaskAccepted {
		return o
	}
	value, ok := outcomeEvidenceIndex.Get(outcomeHandoffKey(s.SwarmID, t.TaskID, t.ResultHash))
	entry, verified := value.(outcomeHandoff)
	if !ok || !verified {
		return o
	}
	if entry.Report == "" {
		return o.WithInvalidHandoff(true)
	}
	summary := t.ReportSummary
	if strings.TrimSpace(summary) == "" {
		summary = t.Purpose
	}
	var reviews []outcomeReview
	for _, r := range t.Reviews {
		reviews = append(reviews, outcomeReview{r.WitnessID, r.AssessmentHash, r.ReceiptHash, r.Dissent})
	}
	if entry.Report != t.ReportHash || entry.Summary != nex.Hash(summary) || entry.Reviews != nex.Hash(reviews) {
		return o.WithInvalidHandoff(false)
	}
	rows := []progress.OutcomeEvidence{{Kind: "task_handoff", Scope: o.Subject.Task, State: "verified", Ref: t.ResultHash}}
	for _, slot := range []string{"patch", "diff", "execution_receipt", "output"} {
		artifact, ok := t.Artifacts[slot]
		if !ok || artifact.Digest == "" {
			continue
		}
		pin := nex.TaskArtifact{Slot: slot, Digest: artifact.Digest}
		if !slices.Contains(t.Result.Artifacts, pin) {
			continue
		}
		if operator && (slot == "patch" || slot == "diff") && artifact.Size > 0 && artifact.Size <= MaxOutcomePatchBytes && !slices.Contains(o.Actions, "inspect_changes") {
			o.Actions = append(o.Actions, "inspect_changes")
		}
		if entry.ArtifactsChecked {
			rows = append(rows, progress.OutcomeEvidence{Kind: "artifact_digest", Scope: slot, State: "verified", Ref: artifact.Digest})
		}
		if slot == "execution_receipt" {
			if check, ok := checkedExecution(s, t, artifact.Digest); ok {
				rows = append(rows, check)
			}
		}
	}
	return o.WithVerifiedEvidence(rows)
}
