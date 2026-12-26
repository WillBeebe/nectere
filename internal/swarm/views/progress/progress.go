// Package progress computes value-only task recovery, status and summary projections.
package progress

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"slices"
	"strings"
)

var recoveryStatusRank = map[string]int{
	model.TaskStatusAccepted: 4,
	model.TaskStatusReviewed: 3,
	model.TaskStatusReported: 2,
	model.TaskStatusActive:   1,
}

type BypassedTaskInfo struct {
	SupersededTask string `json:"superseded_task,omitempty"`
	RecoveryTask   string `json:"recovery_task,omitempty"`
	ViaTask        string `json:"via_task,omitempty"`
	BypassedByTask string `json:"bypassed_by_task,omitempty"`
	BypassedByGate string `json:"bypassed_by_gate,omitempty"`
}

type TaskRecoveryLineage struct {
	SupersededBy map[string]string           `json:"superseded_by,omitempty"`
	BypassedBy   map[string]BypassedTaskInfo `json:"bypassed_by,omitempty"`
}

func OrderedTasksFromSnapshot(snap *model.SwarmSnapshot) []*model.TaskRecord {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	if len(snap.Tasks) == 1 {
		for _, t := range snap.Tasks {
			if t != nil {
				return []*model.TaskRecord{t}
			}
		}
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Tasks))
	out := make([]*model.TaskRecord, 0, len(snap.Tasks))
	for _, rawName := range snap.TaskOrder {
		if t := snap.Tasks[rawName]; t != nil {
			key := nonEmpty(t.Name, rawName)
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				out = append(out, t)
			}
		}
	}
	if len(out) == len(snap.Tasks) {
		return out
	}
	var extras []string
	for name, t := range snap.Tasks {
		if t == nil {
			continue
		}
		key := nonEmpty(t.Name, name)
		if _, ok := seen[key]; !ok {
			extras = append(extras, key)
		}
	}
	slices.Sort(extras)
	for _, name := range extras {
		if t := snap.Tasks[name]; t != nil {
			seen[name] = struct{}{}
			out = append(out, t)
		}
	}
	return out
}

type lineageDepEdge struct {
	name    string
	outcome string
	onSkip  string
}

func extractTaskLineageDeps(t *model.TaskRecord, nameByTaskID map[string]string) []lineageDepEdge {
	if t == nil {
		return nil
	}
	out := make([]lineageDepEdge, 0, len(t.PendingDeps)+len(t.PinnedDeps))
	idxByName := make(map[string]int, len(t.PendingDeps)+len(t.PinnedDeps))
	record := func(rawName, rawOutcome, rawOnSkip string) {
		name := strings.TrimSpace(rawName)
		if name == "" {
			return
		}
		outcome := strings.ToLower(strings.TrimSpace(rawOutcome))
		onSkip := strings.ToLower(strings.TrimSpace(rawOnSkip))
		if pos, exists := idxByName[name]; exists {
			if out[pos].outcome == "" && outcome != "" {
				out[pos].outcome = outcome
			}
			if out[pos].onSkip == "" && onSkip != "" {
				out[pos].onSkip = onSkip
			}
			return
		}
		idxByName[name] = len(out)
		out = append(out, lineageDepEdge{name: name, outcome: outcome, onSkip: onSkip})
	}
	for _, d := range t.PendingDeps {
		record(nonEmpty(d.TaskName, d.Input), string(d.Outcome), d.OnSkip)
	}
	for _, d := range t.PinnedDeps {
		depName := nameByTaskID[d.TaskID]
		if depName == "" {
			depName = d.Input
		}
		record(depName, string(d.Outcome), "")
	}
	return out
}

func ComputeTaskRecoveryLineage(snap *model.SwarmSnapshot) TaskRecoveryLineage {
	return computeTaskRecoveryLineageForTasks(OrderedTasksFromSnapshot(snap), true)
}

func computeTaskRecoveryLineageForTasks(tasks []*model.TaskRecord, allocEmptyMaps bool) TaskRecoveryLineage {
	var lineage TaskRecoveryLineage
	if allocEmptyMaps {
		lineage.SupersededBy = make(map[string]string)
		lineage.BypassedBy = make(map[string]BypassedTaskInfo)
	}
	if len(tasks) == 0 {
		return lineage
	}
	// Fast path: recovery/bypass lineage can only be non-empty if at least one task is
	// incomplete, bypassed, or carries explicit SupersededBy/SupersededFrom surgery metadata.
	hasLineageCandidate := false
	for _, t := range tasks {
		if len(t.SupersededBy) > 0 || t.SupersededFrom != "" {
			hasLineageCandidate = true
			break
		}
		st := strings.ToLower(strings.TrimSpace(t.Status))
		if st == model.TaskStatusIncomplete || st == model.TaskStatusBypassed {
			hasLineageCandidate = true
			break
		}
	}
	if !hasLineageCandidate {
		return lineage
	}
	if lineage.SupersededBy == nil {
		lineage.SupersededBy = make(map[string]string)
	}
	if lineage.BypassedBy == nil {
		lineage.BypassedBy = make(map[string]BypassedTaskInfo)
	}

	byName := make(map[string]*model.TaskRecord, len(tasks))
	byID := make(map[string]string, len(tasks))
	for _, t := range tasks {
		byName[t.Name] = t
		if t.TaskID != "" {
			byID[t.TaskID] = t.Name
		}
	}
	depsByTask := make(map[string][]lineageDepEdge, len(tasks))
	for _, t := range tasks {
		depsByTask[t.Name] = extractTaskLineageDeps(t, byID)
	}

	statusOf := func(t *model.TaskRecord) string {
		if t == nil {
			return ""
		}
		return strings.ToLower(strings.TrimSpace(t.Status))
	}
	rankOfName := func(name string) int {
		if name == "" {
			return 0
		}
		return recoveryStatusRank[statusOf(byName[name])]
	}

	explicitSup := make(map[string]bool)
	for _, t := range tasks {
		if len(t.SupersededBy) > 0 {
			best := ""
			bestRank := -1
			for _, rawCand := range t.SupersededBy {
				cand := model.SanitizeName(rawCand)
				if cand == "" || cand == t.Name {
					continue
				}
				r := rankOfName(cand)
				if best == "" || r > bestRank {
					best = cand
					bestRank = r
				}
			}
			if best != "" {
				lineage.SupersededBy[t.Name] = best
				explicitSup[t.Name] = true
			}
		}
		if t.Status == model.TaskStatusBypassed {
			lineage.BypassedBy[t.Name] = BypassedTaskInfo{
				BypassedByTask: t.BypassedByTask,
				BypassedByGate: t.BypassedByGate,
			}
		}
	}
	for _, t := range tasks {
		if src := model.SanitizeName(t.SupersededFrom); src != "" && src != t.Name {
			if _, ok := lineage.SupersededBy[src]; !ok {
				if _, exists := byName[src]; exists {
					lineage.SupersededBy[src] = t.Name
					explicitSup[src] = true
				}
			}
		}
	}

	consider := func(pName, candName string) bool {
		r := rankOfName(candName)
		if r <= 0 {
			return false
		}
		if prev, has := lineage.SupersededBy[pName]; has && r <= rankOfName(prev) {
			return false
		}
		lineage.SupersededBy[pName] = candName
		return true
	}

	fixpoint := func(step func() bool) {
		for i := 0; i < len(tasks); i++ {
			if !step() {
				break
			}
		}
	}

	// Pass 1: direct recovery edges (d.Outcome == "incomplete" targeting incomplete upstream).
	for _, t := range tasks {
		if rankOfName(t.Name) <= 0 {
			continue
		}
		for _, d := range depsByTask[t.Name] {
			if d.outcome == string(nexOutcomeIncomplete) && d.name != t.Name && statusOf(byName[d.name]) == model.TaskStatusIncomplete {
				consider(d.name, t.Name)
			}
		}
	}

	// Pass 2: transitive incomplete->incomplete recovery chains.
	fixpoint(func() bool {
		changed := false
		for _, t := range tasks {
			if statusOf(t) != model.TaskStatusIncomplete {
				continue
			}
			term := lineage.SupersededBy[t.Name]
			if term == "" {
				continue
			}
			for _, d := range depsByTask[t.Name] {
				if d.outcome == string(nexOutcomeIncomplete) && d.name != t.Name && d.name != term && statusOf(byName[d.name]) == model.TaskStatusIncomplete {
					if consider(d.name, term) {
						changed = true
					}
				}
			}
		}
		return changed
	})

	isHardAccepted := func(d lineageDepEdge) bool {
		return (d.outcome == "" || d.outcome == model.TaskStatusAccepted) && d.onSkip != "continue"
	}

	// Pass 3: unrecoverable waiting_deps branches (strictly blocked by rejected, unrecovered
	// incomplete, skipped, cancelled, unrecovered superseded, or bypassed upstreams).
	unrec := make(map[string]bool)
	fixpoint(func() bool {
		changed := false
		for _, t := range tasks {
			if unrec[t.Name] || statusOf(t) != model.TaskStatusWaitingDeps {
				continue
			}
			dead := false
			for _, d := range depsByTask[t.Name] {
				if !isHardAccepted(d) {
					continue
				}
				if unrec[d.name] {
					dead = true
					break
				}
				up := byName[d.name]
				if up == nil {
					continue
				}
				st := statusOf(up)
				_, upHasSup := lineage.SupersededBy[up.Name]
				if st == model.TaskStatusRejected ||
					(st == model.TaskStatusIncomplete && !upHasSup) ||
					st == model.TaskStatusSkipped ||
					st == model.TaskStatusCancelled ||
					(st == model.TaskStatusSuperseded && (!upHasSup || explicitSup[up.Name])) ||
					st == model.TaskStatusBypassed {
					dead = true
					break
				}
			}
			if dead {
				unrec[t.Name] = true
				changed = true
			}
		}
		return changed
	})

	// Pass 4: downstream waiting_deps tasks whose upstream incomplete task was superseded by
	// an active/settled recovery task inherit bypassedBy lineage (exact 04_graph.js parity).
	fixpoint(func() bool {
		changed := false
		for _, t := range tasks {
			if _, hasByp := lineage.BypassedBy[t.Name]; hasByp || unrec[t.Name] || statusOf(t) != model.TaskStatusWaitingDeps {
				continue
			}
			var best *BypassedTaskInfo
			for _, d := range depsByTask[t.Name] {
				if !isHardAccepted(d) {
					continue
				}
				prev, hasPrev := lineage.BypassedBy[d.name]
				supTask := byName[d.name]
				recName := lineage.SupersededBy[d.name]
				var cand *BypassedTaskInfo
				if supTask != nil && recName != "" {
					cand = &BypassedTaskInfo{
						SupersededTask: supTask.Name,
						RecoveryTask:   recName,
						ViaTask:        supTask.Name,
					}
				} else if hasPrev && prev.RecoveryTask != "" {
					via := prev.ViaTask
					if supTask != nil {
						via = supTask.Name
					}
					cand = &BypassedTaskInfo{
						SupersededTask: prev.SupersededTask,
						RecoveryTask:   prev.RecoveryTask,
						ViaTask:        via,
					}
				}
				if cand != nil && (best == nil || rankOfName(cand.RecoveryTask) > rankOfName(best.RecoveryTask)) {
					best = cand
				}
			}
			if best != nil {
				lineage.BypassedBy[t.Name] = *best
				changed = true
			}
		}
		return changed
	})

	return lineage
}

const nexOutcomeIncomplete = "incomplete"

func ComputeEffectiveTaskStats(snap *model.SwarmSnapshot) model.EffectiveTaskStats {
	var stats model.EffectiveTaskStats
	if snap == nil {
		stats.AllTaskBuckets = make(map[string]string)
		return stats
	}

	tasks := OrderedTasksFromSnapshot(snap)
	stats.TotalTasks = len(tasks)
	if len(tasks) == 0 {
		stats.AllTaskBuckets = make(map[string]string)
		for _, ac := range snap.Accords {
			if ac == nil {
				continue
			}
			ph := strings.ToLower(strings.TrimSpace(string(ac.Phase)))
			if ph == "deadlocked" || ph == "expired" || ph == "failed" {
				stats.Failed++
			}
		}
		stats.IssueCount = stats.Failed + stats.Blocked
		return stats
	}

	var pendingMember map[string]bool
	for _, a := range snap.Attention {
		if a.Pending && a.MemberName != "" {
			if pendingMember == nil {
				pendingMember = make(map[string]bool)
			}
			pendingMember[a.MemberName] = true
		}
	}

	lineage := computeTaskRecoveryLineageForTasks(tasks, false)
	stats.AllTaskBuckets = make(map[string]string, len(tasks))
	stats.TaskBuckets = make([]string, 0, len(tasks))

	for _, t := range tasks {
		st := strings.ToLower(strings.TrimSpace(t.Status))
		hasAttn := t.Assignee != "" && pendingMember[t.Assignee]
		hasBlockingDissent := false
		if t.DissentPolicy != "record" {
			for _, r := range t.Reviews {
				if r.Dissent {
					hasBlockingDissent = true
					break
				}
			}
		}

		bucket := ""
		omitted := false
		switch {
		case st == model.TaskStatusSkipped:
			bucket = "skipped"
			omitted = true
		case st == model.TaskStatusCancelled:
			bucket = "cancelled"
			omitted = true
		case st == model.TaskStatusSuperseded || lineage.SupersededBy[t.Name] != "":
			bucket = "superseded"
			omitted = true
		case st == model.TaskStatusBypassed:
			bucket = "bypassed"
			omitted = true
		default:
			if _, ok := lineage.BypassedBy[t.Name]; ok {
				bucket = "bypassed"
				omitted = true
			}
		}

		if omitted {
			stats.Skipped++
			stats.AllTaskBuckets[t.Name] = bucket
			continue
		}

		assigneeWorking := false
		if t.Assignee != "" && snap.Members != nil {
			if mem := snap.Members[t.Assignee]; mem != nil && mem.State == model.MemberStateWorking {
				assigneeWorking = true
			}
		}
		attnBlocks := hasAttn && !((st == model.TaskStatusActive || st == "leased") && assigneeWorking)

		switch {
		case st == model.TaskStatusAccepted:
			bucket = "ok"
			stats.Accepted++
		case st == model.TaskStatusRejected || st == "breached" || st == "failed" || ((st == model.TaskStatusReported || st == model.TaskStatusReviewed) && hasBlockingDissent):
			bucket = "failed"
			stats.Failed++
		case st == model.TaskStatusIncomplete || st == model.TaskStatusBlocked || attnBlocks:
			bucket = "blocked"
			stats.Blocked++
		case st == model.TaskStatusActive || st == "leased" || st == model.TaskStatusReported || st == model.TaskStatusReviewed || st == model.TaskStatusWaitingGate:
			bucket = "running"
			stats.Active++
		case st == model.TaskStatusWaitingHold:
			bucket = "pending"
			stats.Held++
			stats.Pending++
		default:
			bucket = "pending"
			stats.Pending++
		}

		stats.AllTaskBuckets[t.Name] = bucket
		stats.TaskBuckets = append(stats.TaskBuckets, bucket)
	}

	for _, ac := range snap.Accords {
		if ac == nil {
			continue
		}
		ph := strings.ToLower(strings.TrimSpace(string(ac.Phase)))
		if ph == "deadlocked" || ph == "expired" || ph == "failed" {
			stats.Failed++
		}
	}

	stats.EffectiveTotal = len(stats.TaskBuckets)
	stats.IssueCount = stats.Failed + stats.Blocked
	return stats
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
