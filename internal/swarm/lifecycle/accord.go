package lifecycle

import (
	"errors"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"time"
)

// GateDecision separates gate policy from plan registration and persistence.
type GateDecision uint8

const (
	GateUnchanged GateDecision = iota
	GatePending
	GateReady
	GateBlocked
)

func EvaluateGateTask(task *model.TaskRecord, accords map[string]*model.AccordRecord, resolvedGate string) GateDecision {
	if task == nil || len(task.GateDeps) == 0 || (task.Status != model.TaskStatusWaitingGate && task.Status != model.TaskStatusUnclaimed) {
		return GateUnchanged
	}
	references := false
	for _, dep := range task.GateDeps {
		if model.SanitizeName(dep.GateID) == resolvedGate {
			references = true
			break
		}
	}
	if !references {
		return GateUnchanged
	}
	pending := false
	for _, dep := range task.GateDeps {
		phase := dep.RequiredPhase
		if phase == "" {
			phase = nex.AccordPhaseDecided
		}
		option := model.SanitizeName(dep.OptionID)
		gate := accords[model.SanitizeName(dep.GateID)]
		if gate == nil || gate.Phase == nex.AccordPhaseOpen {
			pending = true
			continue
		}
		winner := ""
		if gate.Outcome != nil {
			winner = gate.Outcome.WinningOptionID
		} else if gate.GateResolution != nil {
			winner = gate.GateResolution.WinningOptionID
		}
		if gate.Phase != phase || (option != "" && winner != option) {
			return GateBlocked
		}
	}
	if pending {
		return GatePending
	}
	return GateReady
}

// ApplyGateTask projects one authorized gate decision onto a detached task. The
// facade attempts plan registration first; an unregistered ready task stays put.
func ApplyGateTask(task *model.TaskRecord, expected TaskVersion, decision GateDecision, now time.Time) (*model.TaskRecord, error) {
	if !expected.Matches(task) {
		return nil, errors.New("gate task version changed")
	}
	if decision == GateUnchanged || (decision == GateReady && !task.PlanRegistered) {
		return nil, nil
	}
	if now.IsZero() {
		return nil, errors.New("gate transition requires timestamp")
	}
	status := ""
	switch decision {
	case GatePending:
		status = model.TaskStatusWaitingGate
	case GateReady:
		status = model.TaskStatusUnclaimed
	case GateBlocked:
		status = model.TaskStatusBlocked
	default:
		return nil, errors.New("unknown gate decision")
	}
	next := model.CloneTask(task)
	SetTaskStatus(next, status, now)
	next.UpdatedAt = now
	return next, nil
}

type AccordVersion struct {
	AccordID, Head string
	Height         uint64
	Phase          nex.AccordPhase
}

func AccordVersionOf(record *model.AccordRecord) AccordVersion {
	if record == nil {
		return AccordVersion{}
	}
	return AccordVersion{record.AccordID, record.Head, record.Height, record.Phase}
}

type AccordOutcomeHashStyle uint8

const (
	NativeAccordOutcomeHash AccordOutcomeHashStyle = iota
	ProjectedV3OutcomeHash
)

type AccordResolution struct {
	OutcomeHashStyle       AccordOutcomeHashStyle
	Expected               AccordVersion
	GateID, AccordID, Head string
	Height                 uint64
	Phase                  nex.AccordPhase
	Outcome                *nex.AccordOutcome
	Gate                   nex.GateResolution
	Guards                 []nex.OptionGuardStatus
	SealedProofOK          bool
	UpdateFreeze           bool
	FreezePhase            nex.TwoPhaseAccordPhase
	Now                    time.Time
}

// ApplyAccordResolution projects an already verified commitment. The caller owns
// authentication, the operation reservation, and installing the returned value.
func ApplyAccordResolution(current *model.AccordRecord, r AccordResolution) (*model.AccordRecord, error) {
	if current == nil || AccordVersionOf(current) != r.Expected {
		return nil, errors.New("accord version changed")
	}
	if current.Phase != nex.AccordPhaseOpen || current.AccordID != r.AccordID || current.GateID != r.GateID {
		return nil, errors.New("accord resolution target changed")
	}
	if r.Outcome == nil {
		return nil, errors.New("accord resolution outcome missing")
	}
	expectedHash := r.Outcome.Hash()
	switch r.OutcomeHashStyle {
	case NativeAccordOutcomeHash:
	case ProjectedV3OutcomeHash:
		expectedHash = nex.Hash(r.Outcome)
	default:
		return nil, errors.New("unknown accord outcome hash style")
	}
	if r.Now.IsZero() || r.Gate.GateID != r.GateID || r.Gate.AccordID != r.AccordID || r.Gate.Head != r.Head || r.Gate.Phase != r.Phase || r.Gate.OutcomeHash != expectedHash {
		return nil, errors.New("accord resolution receipt mismatch")
	}
	next := model.CloneAccord(current)
	next.Phase = r.Phase
	next.Head = r.Head
	next.Height = r.Height
	next.Outcome = r.Outcome
	next.GateResolution = &r.Gate
	next.GuardStatuses = r.Guards
	next.SealedProofOK = r.SealedProofOK
	next.UpdatedAt = r.Now
	if r.UpdateFreeze {
		next.FreezePhase = r.FreezePhase
		if next.ProposalPolicy != nil {
			next.ProposalPolicy.Closed = true
			next.ProposalPolicy.FreezePhase = r.FreezePhase
		}
	}
	return model.CloneAccord(next), nil
}
