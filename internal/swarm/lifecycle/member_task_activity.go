package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (a *Aggregate) TouchMember(expected EnrollmentObservation, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	member.LastActiveAt = now
	return model.CloneMember(member), nil
}

func (a *Aggregate) RecordClaimActivity(expected EnrollmentObservation, taskName string, version TaskVersion, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	task := a.tasks[taskName]
	if !version.Matches(task) || task.Assignee != member.Name || task.Status != model.TaskStatusActive {
		return nil, fmt.Errorf("claim member activity task changed")
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("claim member was killed")
	}
	a.setOwnedMemberState(member, model.MemberStateWorking, now)
	member.WaitingExplicit = false
	member.HasLeasedTask = true
	member.LastTaskReadOnly = task.ReadOnly
	member.LastActiveAt = now
	return model.CloneMember(member), nil
}

func (a *Aggregate) RecordReportActivity(expected EnrollmentObservation, taskName string, version TaskVersion, now time.Time) (*model.MemberRecord, bool, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, false, err
	}
	if member.State == model.MemberStateKilled {
		return nil, false, fmt.Errorf("member @%s is killed", member.Name)
	}
	task := a.tasks[taskName]
	if !version.Matches(task) || task.Assignee != member.Name || task.ReportHash == "" {
		return nil, false, fmt.Errorf("report member activity task changed")
	}
	member.LastActiveAt = now
	if task.ReportOutcome == nex.WorkCompleted {
		member.TasksCompleted++
	}
	parked := false
	if member.Transport == "comlink" && member.State == model.MemberStateWorking {
		active := false
		for _, task := range a.tasks {
			if task != nil && task.Status == model.TaskStatusActive && task.Assignee == member.Name {
				active = true
				break
			}
		}
		if !active {
			a.setOwnedMemberState(member, model.MemberStateWaiting, now)
			member.WaitingExplicit = true
			parked = true
		}
	}
	return model.CloneMember(member), parked, nil
}

func (a *Aggregate) RecordReviewActivity(expected EnrollmentObservation, taskName string, version TaskVersion, rotationThreshold int, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	task := a.tasks[taskName]
	if !version.Matches(task) || !slices.ContainsFunc(task.Reviews, func(r model.ReviewRecord) bool { return r.Witness == member.Name }) {
		return nil, fmt.Errorf("review member activity task changed")
	}
	member.LastActiveAt = now
	member.ReviewsCompleted++
	if member.ReviewsCompleted >= rotationThreshold {
		member.NeedsRotation = true
	}
	return model.CloneMember(member), nil
}
