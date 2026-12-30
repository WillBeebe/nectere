package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// MemberModelObservation fences both enrollment and the model configuration that
// produced an automatic routing decision. A delayed decision cannot overwrite
// another switch for the same enrollment.
type MemberModelObservation struct {
	Enrollment                                     EnrollmentObservation
	Requested, Enum, Label, Family, Bucket         string
	SwitchedAt                                     time.Time
	AnnealStep, EscalationRung, HorizontalSwitches int
}

func ObserveMemberModel(member *model.MemberRecord) MemberModelObservation {
	if member == nil {
		return MemberModelObservation{}
	}
	return MemberModelObservation{ObserveEnrollment(member), member.ModelRequested, member.ModelEnum, member.ModelLabel, member.ModelFamily, member.BucketID, member.LastModelSwitchAt, member.AnnealStep, member.EscalationRung, member.HorizontalSwitches}
}
func (o MemberModelObservation) Matches(member *model.MemberRecord) bool {
	return member != nil && o == ObserveMemberModel(member)
}
func (a *Aggregate) requireMemberModel(expected MemberModelObservation) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected.Enrollment)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled || !expected.Matches(member) {
		return nil, fmt.Errorf("member @%s model changed before command", expected.Enrollment.Name)
	}
	return member, nil
}

type AutomaticModelChange struct {
	Expected                                           MemberModelObservation
	ModelGuide                                         *policy.Advice
	PolicySHA, ExpectedPolicySHA                       string
	EnforceEligibility                                 bool
	Kind                                               string
	Requested, Enum, Label, Family, CostTier, BucketID string
	PreviousModel                                      string
	UpdateBucket, FallbackFrom3P, StepUp               bool
	BlockGeneration                                    uint64
	Now                                                time.Time
}

const (
	ModelAnneal        = "anneal"
	ModelReheat        = "reheat"
	ModelEscalate      = "escalate"
	ModelCascade       = "cascade"
	ModelRestore       = "restore"
	ModelTaperStart    = "taper_start"
	ModelTaperMid      = "taper_mid"
	ModelTaperEscalate = "taper_escalate"
)

func (a *Aggregate) AdaptMemberModel(cmd AutomaticModelChange) (*model.MemberRecord, error) {
	member, err := a.requireMemberModel(cmd.Expected)
	if err != nil {
		return nil, err
	}
	if cmd.Now.IsZero() || cmd.Enum == "" {
		return nil, fmt.Errorf("automatic model change needs model and timestamp")
	}
	if err := validateLifecycleEligibility(fmt.Sprintf("member @%s automatic model change (%s)", member.Name, cmd.Kind), cmd.EnforceEligibility, cmd.ExpectedPolicySHA, cmd.PolicySHA, cmd.ModelGuide); err != nil {
		return nil, err
	}
	if member.ExplicitModelPin && member.ModelFamily == "openai" && !(cmd.Kind == ModelCascade && member.AllowSpillover) {
		return nil, fmt.Errorf("member @%s has an explicit Codex model pin", member.Name)
	}
	switch cmd.Kind {
	case ModelAnneal:
		if member.InitialModel == "" {
			member.InitialModel = cmd.PreviousModel
		}
		member.AnnealedFrom = cmd.PreviousModel
		member.AnnealStep++
		member.StepAnnealEligible = false
	case ModelReheat:
		if member.AnnealStep <= 0 {
			return nil, fmt.Errorf("member has no anneal step to reheat")
		}
		member.AnnealStep--
		if member.AnnealStep == 0 {
			member.AnnealedFrom = ""
		} else {
			member.AnnealedFrom = member.InitialModel
		}
		member.StepAnnealEligible = false
		if cmd.BlockGeneration > 0 && member.AnnealBlockedGen < cmd.BlockGeneration {
			member.AnnealBlockedGen = cmd.BlockGeneration
		}
		member.EscalationRung++
	case ModelRestore:
		if !member.FallbackFrom3P {
			return nil, fmt.Errorf("member has no fallback to restore")
		}
		member.FallbackFrom3P = false
		member.OriginalModel = ""
	case ModelEscalate:
		member.EscalationRung++
		if cmd.BlockGeneration > 0 && member.AnnealBlockedGen < cmd.BlockGeneration {
			member.AnnealBlockedGen = cmd.BlockGeneration
		}
	case ModelCascade:
		member.HorizontalSwitches++
	case ModelTaperStart:
		if member.InitialModel == "" {
			member.InitialModel = cmd.PreviousModel
		}
		if cmd.StepUp {
			if member.AnnealStep > 0 {
				member.AnnealStep--
				if member.AnnealStep == 0 {
					member.AnnealedFrom = ""
				} else {
					member.AnnealedFrom = member.InitialModel
				}
			}
		} else {
			if cmd.PreviousModel != "" {
				member.AnnealedFrom = cmd.PreviousModel
			}
			member.AnnealStep++
			member.StepAnnealEligible = false
		}
	case ModelTaperMid:
		if member.InitialModel == "" {
			member.InitialModel = cmd.PreviousModel
		}
		member.TaperSwitches++
	case ModelTaperEscalate:
		if member.InitialModel == "" {
			member.InitialModel = cmd.PreviousModel
		}
		member.TaperSwitches++
		member.EscalationRung++
		if member.AnnealStep > 0 {
			member.AnnealStep--
			if member.AnnealStep == 0 {
				member.AnnealedFrom = ""
			}
		}
		if cmd.BlockGeneration > 0 && member.AnnealBlockedGen < cmd.BlockGeneration {
			member.AnnealBlockedGen = cmd.BlockGeneration
		}
	default:
		return nil, fmt.Errorf("unknown automatic model change %q", cmd.Kind)
	}
	member.ModelRequested, member.ModelEnum, member.ModelLabel, member.ModelFamily = cmd.Requested, cmd.Enum, cmd.Label, cmd.Family
	member.CostTier = cmd.CostTier
	if cmd.UpdateBucket {
		member.BucketID = cmd.BucketID
	}
	if cmd.FallbackFrom3P {
		if member.OriginalModel == "" {
			member.OriginalModel = cmd.PreviousModel
		}
		member.FallbackFrom3P = true
	}
	member.LastModelSwitchAt, member.LastActiveAt = cmd.Now, cmd.Now
	return model.CloneMember(member), nil
}
func (a *Aggregate) SetMemberBucket(expected MemberModelObservation, bucket string) (*model.MemberRecord, error) {
	member, err := a.requireMemberModel(expected)
	if err != nil {
		return nil, err
	}
	member.BucketID = bucket
	return model.CloneMember(member), nil
}
func (a *Aggregate) SetAnnealBlock(expected EnrollmentObservation, generation uint64) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member is killed")
	}
	member.AnnealBlockedGen = generation
	return model.CloneMember(member), nil
}
func (a *Aggregate) MarkMemberStepAnnealEligible(expected EnrollmentObservation) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member is killed")
	}
	member.StepAnnealEligible = true
	return model.CloneMember(member), nil
}

type ExecCredentialInstallation struct {
	Expected                       EnrollmentObservation
	PreviousGeneration, Generation uint64
	TokenID                        string
	ExpiresAt                      time.Time
}

func (a *Aggregate) InstallExecCredential(cmd ExecCredentialInstallation) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(cmd.Expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled || member.ExecTokenGeneration != cmd.PreviousGeneration || cmd.Generation <= cmd.PreviousGeneration || cmd.TokenID == "" || cmd.ExpiresAt.IsZero() {
		return nil, fmt.Errorf("exec credential no longer binds current member generation")
	}
	member.ExecTokenID = cmd.TokenID
	member.ExecTokenGeneration = cmd.Generation
	expires := cmd.ExpiresAt
	member.ExecTokenExpiresAt = &expires
	return model.CloneMember(member), nil
}

// ReplaceMemberSubscriptions installs a prepared subscription set while fencing
// the enrollment. Both normal edits and surgery rollback use this narrow command.
func (a *Aggregate) ReplaceMemberSubscriptions(expected EnrollmentObservation, subscriptions []string) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	member.Subscriptions = slices.Clone(subscriptions)
	return model.CloneMember(member), nil
}

func (a *Aggregate) ResetMemberHorizontalSwitches(expected MemberModelObservation) (*model.MemberRecord, error) {
	member, err := a.requireMemberModel(expected)
	if err != nil {
		return nil, err
	}
	member.HorizontalSwitches = 0
	return model.CloneMember(member), nil
}
