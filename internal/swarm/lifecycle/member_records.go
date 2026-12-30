package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// EnrollmentObservation distinguishes replacement enrollments even when exec
// transports deliberately reuse a synthetic conversation and public identity.
type EnrollmentObservation struct {
	Name, ConversationID, PublicID string
	CreatedAt                      time.Time
}

func ObserveEnrollment(member *model.MemberRecord) EnrollmentObservation {
	if member == nil {
		return EnrollmentObservation{}
	}
	return EnrollmentObservation{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID, CreatedAt: member.CreatedAt}
}
func (e EnrollmentObservation) Matches(member *model.MemberRecord) bool {
	return member != nil && member.Name == e.Name && member.ConversationID == e.ConversationID && member.PublicID == e.PublicID && member.CreatedAt.Equal(e.CreatedAt)
}
func (a *Aggregate) RestoreMembers(members map[string]*model.MemberRecord) {
	if members == nil {
		a.members = nil
		return
	}
	a.members = make(map[string]*model.MemberRecord, len(members))
	for name, member := range members {
		a.members[name] = model.CloneMember(member)
	}
}
func (a *Aggregate) Member(name string) *model.MemberRecord {
	return model.CloneMember(a.members[name])
}
func (a *Aggregate) LookupMember(name string) (*model.MemberRecord, bool) {
	member, ok := a.members[name]
	return model.CloneMember(member), ok
}
func (a *Aggregate) HasMember(name string) bool { _, ok := a.members[name]; return ok }
func (a *Aggregate) MemberCount() int           { return len(a.members) }
func (a *Aggregate) Members() map[string]*model.MemberRecord {
	if a.members == nil {
		return nil
	}
	out := make(map[string]*model.MemberRecord, len(a.members))
	for name, member := range a.members {
		out[name] = model.CloneMember(member)
	}
	return out
}
func (a *Aggregate) requireEnrollment(expected EnrollmentObservation) (*model.MemberRecord, error) {
	member := a.members[expected.Name]
	if !expected.Matches(member) {
		return nil, fmt.Errorf("member @%s enrollment changed before command", expected.Name)
	}
	return member, nil
}
func (a *Aggregate) CanEnrollMember(name string) error {
	if name == "" || a.EnrollmentReserved(name) {
		return fmt.Errorf("member @%s enrollment reserved", name)
	}
	if member := a.members[name]; member != nil && member.State != model.MemberStateKilled {
		return fmt.Errorf("member @%s already exists", name)
	}
	return nil
}

func (a *Aggregate) ParkEnrollmentCursors(expected EnrollmentObservation, seq uint64) error {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return err
	}
	if member.State == model.MemberStateKilled {
		return fmt.Errorf("member @%s is killed", member.Name)
	}
	member.LastReadSeq, member.LastSeenPromptSeq, member.RelevantBoardSeq = seq, seq, seq
	return nil
}

// SampleMemberOccupancy samples private membership into private metadata.
// The temporary combined view never escapes the aggregate owner.
func (a *Aggregate) SampleMemberOccupancy(now time.Time) {
	st := a.meta
	if st == nil {
		return
	}
	projection := *st
	projection.Members = a.members
	SampleMemberOccupancy(&projection, now)
	st.RuntimeMetrics = projection.RuntimeMetrics
}
func (a *Aggregate) setOwnedMemberState(member *model.MemberRecord, state string, now time.Time) {
	if member.State == model.MemberStateKilled && state != model.MemberStateKilled {
		return
	}
	a.SampleMemberOccupancy(now)
	member.State = state
	a.SampleMemberOccupancy(now)
}

// EnrollMember is the final publication boundary, after the facade completes
// external host/worktree setup and issues credentials under the same lock.
func (a *Aggregate) EnrollMember(member *model.MemberRecord, now time.Time) (*model.MemberRecord, error) {
	st := a.meta
	if member == nil || st == nil || now.IsZero() {
		return nil, fmt.Errorf("member enrollment requires identity, metadata and timestamp")
	}
	if err := a.CanEnrollMember(member.Name); err != nil {
		return nil, err
	}
	copy := model.CloneMember(member)
	copy.LastReadSeq, copy.LastSeenPromptSeq, copy.RelevantBoardSeq = st.BoardSeq, st.BoardSeq, st.BoardSeq
	a.SampleMemberOccupancy(now)
	if a.members == nil {
		a.members = make(map[string]*model.MemberRecord)
	}
	a.members[copy.Name] = copy
	a.SampleMemberOccupancy(now)
	st.UpdatedAt = now
	return model.CloneMember(copy), nil
}

func (a *Aggregate) FinalizeMemberTeardown(lease *EnrollmentLease, now time.Time) (*model.MemberRecord, error) {
	st := a.meta
	if lease == nil || st == nil || now.IsZero() {
		return nil, fmt.Errorf("member teardown requires reservation and timestamp")
	}
	member := a.members[lease.name]
	if !a.MatchesEnrollment(lease, member) {
		return nil, fmt.Errorf("member @%s changed during teardown", lease.name)
	}
	a.setOwnedMemberState(member, model.MemberStateKilled, now)
	member.WaitingExplicit = false
	member.PendingWakeSeq = 0
	member.LastActiveAt = now
	st.UpdatedAt = now
	return model.CloneMember(member), nil
}

type MemberModelSwitch struct {
	Expected                                           EnrollmentObservation
	ModelGuide                                         *policy.Advice
	PolicySHA, ExpectedPolicySHA                       string
	EnforceEligibility                                 bool
	Requested, Enum, Label, Family, CostTier, BucketID string
	UpdateBucket, ExplicitPin                          bool
	Now                                                time.Time
}

func (a *Aggregate) SwitchMemberModel(cmd MemberModelSwitch) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(cmd.Expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	if cmd.Now.IsZero() {
		return nil, fmt.Errorf("model switch requires timestamp")
	}
	if err := validateLifecycleEligibility(fmt.Sprintf("member @%s model switch", member.Name), cmd.EnforceEligibility, cmd.ExpectedPolicySHA, cmd.PolicySHA, cmd.ModelGuide); err != nil {
		return nil, err
	}
	member.ModelRequested, member.ModelEnum, member.ModelLabel, member.ModelFamily = cmd.Requested, cmd.Enum, cmd.Label, cmd.Family
	member.CostTier = cmd.CostTier
	if cmd.UpdateBucket {
		member.BucketID = cmd.BucketID
	}
	member.FallbackFrom3P = false
	member.OriginalModel = ""
	member.InitialModel = cmd.Requested
	if member.InitialModel == "" {
		member.InitialModel = cmd.Enum
	}
	member.AnnealStep = 0
	member.AnnealedFrom = ""
	member.StepAnnealEligible = false
	if cmd.ExplicitPin {
		member.ExplicitModelPin = true
	}
	member.LastModelSwitchAt, member.LastActiveAt = cmd.Now, cmd.Now
	return model.CloneMember(member), nil
}

// RestoreMemberModelSnapshot reverts only the model-routing fields of member
// to snap when a tentative pre-commit model change is rejected.
func (a *Aggregate) RestoreMemberModelSnapshot(expected EnrollmentObservation, snap *model.MemberRecord) (*model.MemberRecord, error) {
	if snap == nil {
		return nil, fmt.Errorf("restore member model requires snapshot")
	}
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	member.ModelRequested, member.ModelEnum, member.ModelLabel, member.ModelFamily = snap.ModelRequested, snap.ModelEnum, snap.ModelLabel, snap.ModelFamily
	member.ProviderFamily, member.CostTier, member.BucketID = snap.ProviderFamily, snap.CostTier, snap.BucketID
	member.FallbackFrom3P, member.OriginalModel, member.InitialModel = snap.FallbackFrom3P, snap.OriginalModel, snap.InitialModel
	member.AnnealStep, member.AnnealedFrom, member.StepAnnealEligible = snap.AnnealStep, snap.AnnealedFrom, snap.StepAnnealEligible
	member.HorizontalSwitches, member.TaperSwitches, member.EscalationRung = snap.HorizontalSwitches, snap.TaperSwitches, snap.EscalationRung
	member.AnnealBlockedGen, member.ExplicitModelPin, member.AllowSpillover = snap.AnnealBlockedGen, snap.ExplicitModelPin, snap.AllowSpillover
	member.LastModelSwitchAt, member.LastActiveAt = snap.LastModelSwitchAt, snap.LastActiveAt
	return model.CloneMember(member), nil
}
