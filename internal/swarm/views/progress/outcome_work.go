package progress

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type reportState struct {
	reviewed, dissent, failed, stale, accepted bool
	problem                                    string
}

func inspectReport(s *model.SwarmSnapshot, t *model.TaskRecord, in OutcomeInputs) reportState {
	var r reportState
	name := excerpt(t.Name, 128)
	closed := t.Status == model.TaskStatusAccepted || t.Status == model.TaskStatusRejected || t.Status == model.TaskStatusIncomplete
	if t.PendingReclaim != nil || (!closed && t.Status != model.TaskStatusReported && t.Status != model.TaskStatusReviewed) {
		// A queued rework can still carry the previous report and result.
		r.stale = t.ReportHash != "" || t.ResultHash != "" || len(t.Reviews) > 0
		if r.stale {
			r.problem = fmt.Sprintf("%s is awaiting new work. Previous evidence is historical.", name)
		}
		return r
	}
	if t.ReportHash == "" {
		if t.Status == model.TaskStatusAccepted {
			r.problem = fmt.Sprintf("%s has no current report to check.", name)
		}
		return r
	}
	if (in.DependenciesCurrent != nil && !in.DependenciesCurrent(s, t)) ||
		(t.Lease != nil && (t.Lease.Generation != t.Generation || t.Lease.TaskID != t.TaskID || t.Lease.ProtocolID != t.ProtocolID)) {
		r.stale = true
		r.problem = fmt.Sprintf("%s has a changed input, decision or assignment.", name)
		return r
	}
	if closed && t.Result != nil {
		result := t.Result
		digest, err := nex.TryHash(*result)
		if err != nil || digest != t.ResultHash || result.Outcome != t.Outcome || result.Lease.Generation != t.Generation ||
			result.Lease.ProtocolID != t.ProtocolID || result.Lease.TaskID != t.TaskID || result.Head != t.ProtocolHead {
			r.stale = true
			r.problem = fmt.Sprintf("%s has a result from a different revision.", name)
			return r
		}
	}
	if t.ReportOutcome != "" && t.ReportOutcome != nex.WorkCompleted {
		r.failed = true
		r.problem = fmt.Sprintf("%s reported %s.", name, excerpt(string(t.ReportOutcome), 72))
		return r
	}
	// Reviews are cleared on a new claim. Reject stale timestamps, repeated
	// identities and known self-review even for a historical import.
	seen := make(map[string]bool, len(t.Reviews))
	ids := make(map[string]bool, len(t.Reviews))
	worker := s.Members[t.Assignee]
	for _, review := range t.Reviews {
		r.dissent = r.dissent || review.Dissent
		member := s.Members[review.Witness]
		invalid := review.Witness == "" || review.Witness == t.Assignee || seen[review.Witness] ||
			(review.WitnessID != "" && ids[review.WitnessID]) ||
			(t.ReportedAt != nil && !review.Timestamp.IsZero() && review.Timestamp.Before(*t.ReportedAt)) ||
			(member != nil && member.PublicID != "" && member.PublicID != review.WitnessID) ||
			(worker != nil && worker.PublicID != "" && worker.PublicID == review.WitnessID)
		if invalid {
			r.problem = fmt.Sprintf("%s needs a current independent review.", name)
			r.stale = true
			return r
		}
		seen[review.Witness], ids[review.WitnessID] = true, true
	}
	if r.dissent && t.DissentPolicy != "record" {
		r.failed = true
		r.problem = fmt.Sprintf("Reviewers raised a blocking objection on %s.", name)
		return r
	}
	if len(t.RequiredWitnesses) > 0 {
		for _, w := range t.RequiredWitnesses {
			if !seen[w] {
				r.problem = fmt.Sprintf("%s is awaiting required review.", name)
				return r
			}
		}
		r.reviewed = true
	}
	if t.Status == model.TaskStatusAccepted {
		r.accepted = t.Result != nil && t.Outcome == nex.TaskAccepted && t.TaskID != "" && t.ProtocolID != "" &&
			t.Result.Head != "" && t.Generation > 0 && t.ReportOutcome == nex.WorkCompleted
		if !r.accepted {
			r.problem = fmt.Sprintf("%s has no matching accepted handoff.", name)
		}
	}
	return r
}

type workState struct {
	work, acceptance, verification, problem string
	focus                                   *model.TaskRecord
	focusEvidence                           reportState
}

// Choose the most consequential task, then the newest. Stable task order
// breaks equal timestamp ties, including restored records without a time.
func inspectWork(s *model.SwarmSnapshot, stats model.EffectiveTaskStats, in OutcomeInputs) workState {
	r := workState{work: "active", acceptance: "pending", verification: "unknown"}
	best := -1
	var accepted, reviewed, reported int
	var dissent, stale, failed, openGate, failedGate, missingAssignment bool
	var children []string
	if s.Lineage != nil {
		children = s.Lineage.ChildSwarmIDs
	}
	rolledUp := map[string]bool{}
	for _, gate := range s.Accords {
		if gate == nil {
			continue
		}
		switch gate.Phase {
		case nex.AccordPhaseOpen:
			openGate = true
		case nex.AccordPhaseDeadlocked, nex.AccordPhaseExpired, "failed":
			failedGate = true
		}
	}
	for _, t := range OrderedTasksFromSnapshot(s) {
		bucket := stats.AllTaskBuckets[t.Name]
		switch bucket {
		case "superseded", "bypassed", "skipped", "cancelled":
			continue
		}
		state := inspectReport(s, t, in)
		if in.AssignmentGap != nil && state.problem == "" {
			if gap := in.AssignmentGap(t); gap != "" {
				state.problem = excerpt(t.Name, 128) + " " + excerpt(gap, 180)
				missingAssignment = true
			}
		}
		if state.accepted {
			accepted++
			if len(t.ChildRollupDigests) == len(t.ChildSwarmIDs) {
				for i, id := range t.ChildSwarmIDs {
					if t.ChildRollupDigests[i] != "" {
						rolledUp[id] = true
					}
				}
			}
		}
		if state.reviewed {
			reviewed++
		}
		if t.ReportHash != "" && !state.stale {
			reported++
		}
		dissent = dissent || state.dissent
		stale = stale || state.stale
		failed = failed || state.failed
		priority := 0
		switch {
		case bucket == "failed" || state.failed:
			priority = 6
		case bucket == "blocked" || state.stale:
			priority = 5
		case state.problem != "":
			priority = 4
		case state.dissent:
			priority = 3
		case bucket == "running":
			priority = 2
		case bucket == "pending":
			priority = 1
		}
		if priority > best || (priority == best && t.UpdatedAt.After(r.focus.UpdatedAt)) {
			best, r.focus, r.focusEvidence = priority, t, state
			r.problem = state.problem
			if r.problem == "" {
				switch bucket {
				case "blocked":
					r.problem = fmt.Sprintf("%s is blocked.", excerpt(t.Name, 128))
				case "failed":
					r.problem = fmt.Sprintf("%s failed or was rejected.", excerpt(t.Name, 128))
				}
			}
		}
	}
	missingChild := slices.ContainsFunc(children, func(id string) bool { return !rolledUp[id] })
	switch {
	case failedGate:
		r.problem = "A decision failed, expired or deadlocked."
	case missingChild && s.Status == model.SwarmStatusCompleted:
		r.problem = "Child work has no accepted handoff."
	case openGate && r.problem == "":
		r.problem = "A decision is still open."
	}
	switch {
	case failed:
		r.verification = "failed"
	case stale:
		r.verification = "stale"
	case reviewed > 0 && reviewed == stats.EffectiveTotal:
		r.verification = "reviewed"
	case reported > 0:
		r.verification = "reported"
	}
	switch {
	case stats.EffectiveTotal == 0:
		r.acceptance = "unknown"
	case stats.Failed > 0 || failed:
		r.acceptance = "rejected"
	case accepted == stats.EffectiveTotal && !openGate && !missingChild:
		r.acceptance = "accepted"
		if dissent {
			r.acceptance = "accepted_with_dissent"
		}
	case accepted > 0:
		r.acceptance = "partial"
	case stats.Accepted > 0:
		r.acceptance = "unknown"
	}
	switch {
	case s.Status == model.SwarmStatusCancelled:
		r.work = "cancelled"
	case s.Status == model.SwarmStatusPruned:
		r.work = "incomplete"
	case s.Status == model.SwarmStatusCompleted:
		r.work = "completed"
		if stats.EffectiveTotal == 0 || accepted != stats.EffectiveTotal || openGate || failedGate || missingChild || stats.IssueCount > 0 {
			r.work = "incomplete"
		}
	case s.Status != model.SwarmStatusActive:
		r.work = "unknown"
	case s.Paused:
		r.work = "paused"
	case stats.IssueCount > 0 || failed || missingAssignment:
		r.work = "blocked"
	case stats.EffectiveTotal == 0 && !openGate:
		r.work = "empty"
	}
	return r
}
