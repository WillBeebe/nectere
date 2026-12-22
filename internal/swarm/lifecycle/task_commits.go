package lifecycle

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// These commands validate the reservation and receipt against canonical state,
// install the transition once, and return a detached projection for effects.
func (a *Aggregate) CommitClaim(name string, token uint64, in ClaimTransition) (ClaimResult, error) {
	current, err := a.requireTaskVersion(name, in.Expected, token)
	if err != nil {
		return ClaimResult{}, err
	}
	result, err := ApplyClaim(current, in)
	if err != nil {
		return ClaimResult{}, err
	}
	a.tasks[name] = result.Task
	result.Task = model.CloneTask(result.Task)
	return result, nil
}

func (a *Aggregate) CommitReport(name string, token uint64, in ReportTransition) (ReportResult, error) {
	current, err := a.requireTaskVersion(name, in.Expected, token)
	if err != nil {
		return ReportResult{}, err
	}
	if err := validateReport(current, in); err != nil {
		return ReportResult{}, err
	}
	result := projectReport(current, in)
	result.Task = model.CloneTask(result.Task)
	return result, nil
}

func (a *Aggregate) CommitContribution(name string, token uint64, in ContributionTransition) (ReportResult, error) {
	current, err := a.requireTaskVersion(name, in.Expected, token)
	if err != nil {
		return ReportResult{}, err
	}
	result, err := ApplyContribution(current, in)
	if err != nil {
		return ReportResult{}, err
	}
	a.tasks[name] = result.Task
	result.Task = model.CloneTask(result.Task)
	return result, nil
}

func (a *Aggregate) CommitReview(name string, token uint64, in ReviewTransition) (ReviewResult, error) {
	current, err := a.requireTaskVersion(name, in.Expected, token)
	if err != nil {
		return ReviewResult{}, err
	}
	if err := validateReview(current, in); err != nil {
		return ReviewResult{}, err
	}
	result := projectReview(current, in)
	result.Task = model.CloneTask(result.Task)
	return result, nil
}

func (a *Aggregate) CommitChallenge(name string, expected TaskVersion, token uint64, caller, text string, cap int, now time.Time) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	next, err := ApplyChallenge(current, caller, text, cap, now)
	if err != nil {
		return nil, err
	}
	a.tasks[name] = next
	return model.CloneTask(next), nil
}

func (a *Aggregate) CommitResolve(name string, token uint64, in ResolveTransition) (ResolveResult, error) {
	current, err := a.requireTaskVersion(name, in.Expected, token)
	if err != nil {
		return ResolveResult{}, err
	}
	if err := validateResolve(current, in); err != nil {
		return ResolveResult{}, err
	}
	result := projectResolve(current, in)
	result.Task = model.CloneTask(result.Task)
	return result, nil
}

func (a *Aggregate) QueueTaskRework(name string, expected TaskVersion, token uint64, caller, assignee string, witnesses []string, reason string, now time.Time) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	next := QueueRework(current, caller, assignee, witnesses, reason, now)
	a.tasks[name] = next
	return model.CloneTask(next), nil
}

func (a *Aggregate) DeferTaskRework(name string, expected TaskVersion, token uint64, reason string, now time.Time, preserveWitnesses bool) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	next := DeferRework(current, reason, now, preserveWitnesses)
	a.tasks[name] = next
	return model.CloneTask(next), nil
}
