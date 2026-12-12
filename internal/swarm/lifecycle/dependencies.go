// Dependency decisions are pure. Plan re-anchoring and workspace path effects
// remain explicit operations of the legacy aggregate bridge.
package lifecycle

import (
	"fmt"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"slices"
	"strings"
	"time"
)

func ResolveDependencies(tasks map[string]*model.TaskRecord, rec *model.TaskRecord) (pinned []nex.TaskDependency, ready bool, hardDeadBy string, softSkipped bool, err error) {
	if rec == nil || len(rec.PendingDeps) == 0 {
		return nil, true, "", false, nil
	}
	pinned = make([]nex.TaskDependency, 0, len(rec.PendingDeps))
	allReady := true
	for _, dep := range rec.PendingDeps {
		up, ok := tasks[dep.TaskName]
		if !ok || up == nil {
			allReady = false
			if hardDeadBy == "" {
				hardDeadBy = dep.TaskName
			}
			continue
		}
		if strings.EqualFold(strings.TrimSpace(dep.OnSkip), "continue") && IsTaskOmittedFromActiveTotal(up.Status) {
			softSkipped = true
			continue
		}
		if up.Result != nil && up.Outcome == dep.Outcome {
			var digest string
			slot := dep.Slot
			for _, art := range up.Result.Artifacts {
				if art.Slot == slot {
					digest = art.Digest
					break
				}
			}
			if digest == "" && len(up.Result.Artifacts) > 0 {
				slot = up.Result.Artifacts[0].Slot
				digest = up.Result.Artifacts[0].Digest
			}
			if digest == "" {
				return nil, false, "", softSkipped, fmt.Errorf("upstream task %q has no finalized artifact for slot %q (needed by %q)", dep.TaskName, dep.Slot, rec.Name)
			}
			pinned = append(pinned, nex.TaskDependency{
				Input:      dep.Input,
				TaskID:     up.TaskID,
				ProtocolID: up.ProtocolID,
				Head:       up.Result.Head,
				Slot:       slot,
				Digest:     digest,
				Outcome:    up.Outcome,
			})
			continue
		}
		allReady = false
		if hardDeadBy == "" {
			switch up.Status {
			case model.TaskStatusSkipped, model.TaskStatusCancelled, model.TaskStatusSuperseded, model.TaskStatusBypassed, model.TaskStatusRejected:
				hardDeadBy = up.Name
			case model.TaskStatusIncomplete:
				if string(dep.Outcome) != model.TaskStatusIncomplete {
					hardDeadBy = up.Name
				}
			}
		}
	}
	if !allReady {
		return nil, false, hardDeadBy, softSkipped, nil
	}
	return pinned, true, "", softSkipped, nil
}
func EvaluateGates(accords map[string]*model.AccordRecord, rec *model.TaskRecord) (ready bool, mismatch bool) {
	if rec == nil || len(rec.GateDeps) == 0 {
		return true, false
	}
	for _, gd := range rec.GateDeps {
		gid := model.SanitizeName(gd.GateID)
		ac, exists := accords[gid]
		if !exists || ac == nil || ac.Phase == nex.AccordPhaseOpen {
			return false, false
		}
		reqPhase := gd.RequiredPhase
		if reqPhase == "" {
			reqPhase = nex.AccordPhaseDecided
		}
		if ac.Phase != reqPhase {
			return false, true
		}
		if reqPhase == nex.AccordPhaseDecided {
			wantOpt := model.SanitizeName(gd.OptionID)
			if wantOpt != "" {
				if ac.Outcome == nil || ac.Outcome.WinningOptionID != wantOpt {
					return false, true
				}
			}
		}
	}
	return true, false
}
func IsTaskTerminalStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case model.TaskStatusAccepted,
		model.TaskStatusIncomplete,
		model.TaskStatusBlocked,
		model.TaskStatusSkipped,
		model.TaskStatusCancelled,
		model.TaskStatusSuperseded,
		model.TaskStatusBypassed:
		return true
	default:
		return false
	}
}
func IsTaskOmittedFromActiveTotal(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case model.TaskStatusSkipped,
		model.TaskStatusCancelled,
		model.TaskStatusSuperseded,
		model.TaskStatusBypassed:
		return true
	default:
		return false
	}
}

// ApplyReadiness returns a detached task and whether a transition is applicable.
// Held and terminal tasks never become runnable through dependency settlement.
func ApplyReadiness(current *model.TaskRecord, pinned []nex.TaskDependency, depsReady, gatesReady, gateMismatch bool, now time.Time) (*model.TaskRecord, bool) {
	if current == nil || current.Status == model.TaskStatusWaitingHold || IsTaskTerminalStatus(current.Status) {
		return nil, false
	}
	next := model.CloneTask(current)
	if !depsReady {
		next.PinnedDeps = nil
		SetTaskStatus(next, model.TaskStatusWaitingDeps, now)
		return next, true
	}
	next.PinnedDeps = slices.Clone(pinned)
	switch {
	case len(next.GateDeps) == 0 || gatesReady:
		SetTaskStatus(next, model.TaskStatusUnclaimed, now)
	case gateMismatch:
		SetTaskStatus(next, model.TaskStatusBlocked, now)
	default:
		SetTaskStatus(next, model.TaskStatusWaitingGate, now)
	}
	return next, true
}
