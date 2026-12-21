package lifecycle

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// GateDecision separates gate policy from plan registration and persistence.
type GateDecision uint8

const (
	GateUnchanged GateDecision = iota
	GatePending
	GateReady
	GateBlocked
)

// SelectDeadlockFallback computes a non-tally engine fallback winner for a
// deadlocked Accord when at least one option received >=1 approval vote.
// Signed Outcome / GateResolution / AccordBundle remain deadlocked and untouched.
// Tie-break precedence:
//  1. Highest ApproveWeight
//  2. Highest ApproveCount
//  3. Fewest dissents (lowest DissentWeight, then lowest DissentCount)
//  4. Lexicographically smallest OptionID
//
// Returns ("", "") when phase != deadlocked or no option has ApproveCount >= 1.
func SelectDeadlockFallback(phase nex.AccordPhase, outcome *model.AccordOutcome) (winner, reason string) {
	if phase != nex.AccordPhaseDeadlocked || outcome == nil || len(outcome.Tallies) == 0 {
		return "", ""
	}
	var (
		hasBest bool
		best    nex.OptionTally
	)
	for _, tl := range outcome.Tallies {
		if tl.ApproveCount == 0 || tl.OptionID == "" {
			continue
		}
		if !hasBest || isBetterFallbackTally(tl, best) {
			best = tl
			hasBest = true
		}
	}
	if !hasBest {
		return "", ""
	}
	dlReason := strings.TrimSpace(string(outcome.DeadlockReason))
	if dlReason == "" {
		dlReason = "deadlocked"
	}
	return best.OptionID, fmt.Sprintf(
		"engine auto tie-break after %s (approve_weight=%d, approve_count=%d, dissent_weight=%d, dissent_count=%d)",
		dlReason, best.ApproveWeight, best.ApproveCount, best.DissentWeight, best.DissentCount,
	)
}

func isBetterFallbackTally(cand, best nex.OptionTally) bool {
	if cand.ApproveWeight != best.ApproveWeight {
		return cand.ApproveWeight > best.ApproveWeight
	}
	if cand.ApproveCount != best.ApproveCount {
		return cand.ApproveCount > best.ApproveCount
	}
	if cand.DissentWeight != best.DissentWeight {
		return cand.DissentWeight < best.DissentWeight
	}
	if cand.DissentCount != best.DissentCount {
		return cand.DissentCount < best.DissentCount
	}
	return cand.OptionID < best.OptionID
}

// GateDepSatisfied evaluates a single GateDependency against an AccordRecord,
// honoring engine FallbackWinner metadata for deadlocked Accords when the
// dependency requires phase=decided while continuing to satisfy explicit
// required_phase=deadlocked dependencies.
func GateDepSatisfied(gate *model.AccordRecord, dep model.TaskGateDepSpec) (satisfied, pending, usedFallback bool) {
	if gate == nil || gate.Phase == nex.AccordPhaseOpen {
		return false, true, false
	}
	reqPhase := dep.RequiredPhase
	if reqPhase == "" {
		reqPhase = nex.AccordPhaseDecided
	}
	wantOpt := model.SanitizeName(dep.OptionID)
	signedWinner := ""
	if gate.Outcome != nil {
		signedWinner = model.SanitizeName(gate.Outcome.WinningOptionID)
	} else if gate.GateResolution != nil {
		signedWinner = model.SanitizeName(gate.GateResolution.WinningOptionID)
	}
	if gate.Phase == reqPhase {
		if wantOpt == "" || signedWinner == wantOpt {
			return true, false, false
		}
		return false, false, false
	}
	if gate.Phase == nex.AccordPhaseDeadlocked && reqPhase == nex.AccordPhaseDecided && gate.FallbackWinner != "" {
		fw := model.SanitizeName(gate.FallbackWinner)
		if wantOpt == "" || fw == wantOpt {
			return true, false, true
		}
	}
	return false, false, false
}

// TaskUsesFallbackWinner reports whether any satisfied GateDep on task relies
// on a deadlocked Accord's non-tally FallbackWinner rather than a signed decided outcome.
func TaskUsesFallbackWinner(task *model.TaskRecord, accords map[string]*model.AccordRecord) bool {
	if task == nil || len(task.GateDeps) == 0 {
		return false
	}
	for _, dep := range task.GateDeps {
		gate := accords[model.SanitizeName(dep.GateID)]
		if satisfied, _, usedFallback := GateDepSatisfied(gate, dep); satisfied && usedFallback {
			return true
		}
	}
	return false
}

// TaskUsesFallbackWinnerOnGate reports whether any GateDep on task referencing
// gate relies on gate's non-tally FallbackWinner.
func TaskUsesFallbackWinnerOnGate(task *model.TaskRecord, gate *model.AccordRecord) bool {
	if task == nil || gate == nil || len(task.GateDeps) == 0 || gate.FallbackWinner == "" {
		return false
	}
	gid := model.SanitizeName(gate.GateID)
	for _, dep := range task.GateDeps {
		if model.SanitizeName(dep.GateID) != gid {
			continue
		}
		if satisfied, _, usedFallback := GateDepSatisfied(gate, dep); satisfied && usedFallback {
			return true
		}
	}
	return false
}

// BuildNexGateDependencies translates task GateDeps into GoalStore
// TaskGateDependencies. When a decided dependency is satisfied via an Accord's
// deadlock FallbackWinner, GoalStore must bind RequiredPhase=deadlocked +
// ExpectedDeadlockReason because signed GateResolution remains deadlocked.
func BuildNexGateDependencies(accords map[string]*model.AccordRecord, rec *model.TaskRecord) []nex.TaskGateDependency {
	if rec == nil || len(rec.GateDeps) == 0 {
		return nil
	}
	out := make([]nex.TaskGateDependency, 0, len(rec.GateDeps))
	for _, gd := range rec.GateDeps {
		gid := model.SanitizeName(gd.GateID)
		reqPhase := gd.RequiredPhase
		if reqPhase == "" {
			reqPhase = nex.AccordPhaseDecided
		}
		optID := model.SanitizeName(gd.OptionID)
		if ac := accords[gid]; ac != nil {
			if satisfied, _, usedFallback := GateDepSatisfied(ac, gd); satisfied && usedFallback {
				var dlReason nex.DeadlockReason
				if ac.GateResolution != nil && ac.GateResolution.DeadlockReason != "" {
					dlReason = ac.GateResolution.DeadlockReason
				} else if ac.Outcome != nil {
					dlReason = ac.Outcome.DeadlockReason
				}
				out = append(out, nex.TaskGateDependency{
					GateID:                 gid,
					RequiredPhase:          nex.AccordPhaseDeadlocked,
					ExpectedDeadlockReason: dlReason,
				})
				continue
			}
		}
		out = append(out, nex.TaskGateDependency{
			GateID:        gid,
			RequiredPhase: reqPhase,
			OptionID:      optID,
		})
	}
	return out
}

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
		gate := accords[model.SanitizeName(dep.GateID)]
		satisfied, isPending, _ := GateDepSatisfied(gate, dep)
		if isPending {
			pending = true
			continue
		}
		if !satisfied {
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
	Outcome                *model.AccordOutcome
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
	var expectedHash string
	switch r.OutcomeHashStyle {
	case NativeAccordOutcomeHash:
		expectedHash = r.Outcome.Hash()
	case ProjectedV3OutcomeHash:
		if r.Outcome.Phase != r.Phase ||
			r.Outcome.WinningOptionID != r.Gate.WinningOptionID ||
			r.Outcome.WinningCommitment != r.Gate.WinningCommitment ||
			r.Outcome.DeadlockReason != r.Gate.DeadlockReason {
			return nil, errors.New("accord resolution outcome alignment mismatch")
		}
		if r.Outcome.OutcomeHash != "" {
			expectedHash = r.Outcome.OutcomeHash
		} else if r.Head != "" && r.Gate.OutcomeHash == r.Head {
			expectedHash = r.Head
		} else {
			expectedHash = nex.Hash(r.Outcome)
		}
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
	next.FallbackWinner, next.FallbackReason = SelectDeadlockFallback(r.Phase, r.Outcome)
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
