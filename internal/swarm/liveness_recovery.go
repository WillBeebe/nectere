package swarm

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// pickHealthyFamilyVerifierLocked selects a deterministic live, non-bloated, non-inherited
// verifier in model family fam (excluding excludeName and any names in excludeSet) for rotation handoff.
func (ls *liveSwarm) pickHealthyFamilyVerifierLocked(fam, excludeName string, excludeSet ...string) string {
	return ls.pickHealthyFamilyVerifierForTaskLocked(fam, excludeName, nil, excludeSet...)
}

func (ls *liveSwarm) pickHealthyFamilyVerifierForTaskLocked(fam, excludeName string, task *TaskRecord, excludeSet ...string) string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return ""
	}
	var candidates []*MemberRecord
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Inherited || mem.NeedsRotation || mem.Name == excludeName {
			continue
		}
		if len(excludeSet) > 0 && slices.Contains(excludeSet, mem.Name) {
			continue
		}
		if nonEmpty(mem.ModelFamily, "other") != fam {
			continue
		}
		if !ls.reviewEligibilityLocked(mem, task).Allowed {
			continue
		}
		candidates = append(candidates, mem)
	}
	if len(candidates) == 0 {
		return ""
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].ReviewsCompleted != candidates[j].ReviewsCompleted {
			return candidates[i].ReviewsCompleted < candidates[j].ReviewsCompleted
		}
		return candidates[i].Name < candidates[j].Name
	})
	return candidates[0].Name
}

// replaceWitnessInSlice replaces oldName with newName in place without duplicating or
// shrinking the witness list. If newName is already present in list, it refuses the
// replacement so witness quorum count is never silently reduced.
func replaceWitnessInSlice(list []string, oldName, newName string) ([]string, bool) {
	if len(list) == 0 || oldName == "" || newName == "" || oldName == newName {
		return list, false
	}
	if slices.Contains(list, newName) {
		return list, false
	}
	changed := false
	out := make([]string, len(list))
	for i, wn := range list {
		if wn == oldName {
			out[i] = newName
			changed = true
		} else {
			out[i] = wn
		}
	}
	if !changed {
		return list, false
	}
	return out, true
}

func isPreClaimTaskStatus(st string) bool {
	switch st {
	case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingHold, TaskStatusWaitingPaths:
		return true
	default:
		return false
	}
}

// rewritePreClaimWitnessLocked rewrites oldWitness -> newWitness on all pre-claim tasks
// (RequiredWitnesses and PendingReclaim.Witnesses) before oldWitness is retired, preventing
// downstream unclaimed/waiting tasks from stranding behind a killed verifier.
func (m *Manager) rewritePreClaimWitnessLocked(ls *liveSwarm, oldWitness, newWitness string, now time.Time) []string {
	if ls == nil || !ls.aggregate.Hydrated() || oldWitness == "" || newWitness == "" || oldWitness == newWitness {
		return nil
	}
	oldFam := "other"
	if om := ls.aggregate.Member(oldWitness); om != nil {
		oldFam = nonEmpty(om.ModelFamily, "other")
	}
	var rewritten []string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || !isPreClaimTaskStatus(t.Status) {
			continue
		}
		var newReq, newPending []string
		updateReq, updatePending := false, false
		eligibleReplacement := func(repName string, current []string) string {
			if repName != "" && !slices.Contains(current, repName) {
				if rm := ls.aggregate.Member(repName); rm != nil && rm.State != MemberStateKilled && ls.reviewEligibilityLocked(rm, t).Allowed {
					return repName
				}
			}
			return ls.pickHealthyFamilyVerifierForTaskLocked(oldFam, oldWitness, t, current...)
		}
		if slices.Contains(t.RequiredWitnesses, oldWitness) {
			rep := eligibleReplacement(newWitness, t.RequiredWitnesses)
			if updated, ok := replaceWitnessInSlice(t.RequiredWitnesses, oldWitness, rep); ok {
				newReq = updated
				updateReq = true
			}
		}
		if t.PendingReclaim != nil && slices.Contains(t.PendingReclaim.Witnesses, oldWitness) {
			rep := eligibleReplacement(newWitness, t.PendingReclaim.Witnesses)
			if updated, ok := replaceWitnessInSlice(t.PendingReclaim.Witnesses, oldWitness, rep); ok {
				newPending = updated
				updatePending = true
			}
		}
		if updateReq || updatePending {
			if _, ok := ls.aggregate.RewritePreClaimTaskWitnesses(t.Name, newReq, updateReq, newPending, updatePending, now); ok {
				ls.dirtySet.MarkTask(t.Name)
				if ls.readyDispatchErr != nil {
					delete(ls.readyDispatchErr, t.Name)
				}
				rewritten = append(rewritten, t.Name)
			}
		}
	}
	if len(rewritten) > 0 {
		ls.aggregate.Touch(now)
		ls.dirtySet.MarkMeta()
		ls.dirty.Store(true)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:   BoardKindSystem,
			Action: "witness_rotated",
			Author: RoleCoordinator,
			Text:   fmt.Sprintf("Rotated retiring verifier @%s -> @%s on %d pre-claim task(s): %s", oldWitness, newWitness, len(rewritten), strings.Join(rewritten, ", ")),
			Meta: map[string]string{
				"old_witness": oldWitness,
				"new_witness": newWitness,
				"tasks":       strings.Join(rewritten, ","),
			},
		})
	}
	return rewritten
}
