package swarm

import (
	"slices"
	"strings"
)

var recoveryStatusRank = map[string]int{
	TaskStatusAccepted: 4,
	TaskStatusReviewed: 3,
	TaskStatusReported: 2,
	TaskStatusActive:   1,
}

// BypassedTaskInfo attributes why a downstream task is treated as bypassed via
// recovery lineage or explicit cascade bypass.
type BypassedTaskInfo struct {
	SupersededTask string `json:"superseded_task,omitempty"`
	RecoveryTask   string `json:"recovery_task,omitempty"`
	ViaTask        string `json:"via_task,omitempty"`
	BypassedByTask string `json:"bypassed_by_task,omitempty"`
	BypassedByGate string `json:"bypassed_by_gate,omitempty"`
}

// TaskRecoveryLineage mirrors internal/server/assets/js/04_graph.js recovery
// and bypass lineage calculation while honoring explicit surgery states.
type TaskRecoveryLineage struct {
	SupersededBy map[string]string           `json:"superseded_by,omitempty"`
	BypassedBy   map[string]BypassedTaskInfo `json:"bypassed_by,omitempty"`
}

// IsTaskTerminalStatus reports whether status is terminal (accepted, incomplete,
// blocked, or a DAG-surgery terminal state: skipped, cancelled, superseded, bypassed).
func IsTaskTerminalStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case TaskStatusAccepted,
		TaskStatusIncomplete,
		TaskStatusBlocked,
		TaskStatusSkipped,
		TaskStatusCancelled,
		TaskStatusSuperseded,
		TaskStatusBypassed:
		return true
	default:
		return false
	}
}

// IsTaskOmittedFromActiveTotal reports whether status should be omitted from
// EffectiveTaskStats.EffectiveTotal and active progress bar segments.
func IsTaskOmittedFromActiveTotal(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case TaskStatusSkipped,
		TaskStatusCancelled,
		TaskStatusSuperseded,
		TaskStatusBypassed:
		return true
	default:
		return false
	}
}

func orderedTasksFromSnapshot(snap *SwarmSnapshot) []*TaskRecord {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Tasks))
	out := make([]*TaskRecord, 0, len(snap.Tasks))
	for _, rawName := range snap.TaskOrder {
		if t := snap.Tasks[rawName]; t != nil {
			key := nonEmpty(t.Name, rawName)
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				out = append(out, t)
			}
		}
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

func extractTaskLineageDeps(t *TaskRecord, nameByTaskID map[string]string) []lineageDepEdge {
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

// ComputeTaskRecoveryLineage ports 04_graph.js's computeTaskRecoveryLineage fixpoint
// to Go and honors explicit SupersededBy/SupersededFrom and skipped/cancelled/bypassed states.
func ComputeTaskRecoveryLineage(snap *SwarmSnapshot) TaskRecoveryLineage {
	lineage := TaskRecoveryLineage{
		SupersededBy: make(map[string]string),
		BypassedBy:   make(map[string]BypassedTaskInfo),
	}
	tasks := orderedTasksFromSnapshot(snap)
	if len(tasks) == 0 {
		return lineage
	}

	byName := make(map[string]*TaskRecord, len(tasks))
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

	statusOf := func(t *TaskRecord) string {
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
				cand := sanitizeName(rawCand)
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
		if t.Status == TaskStatusBypassed {
			lineage.BypassedBy[t.Name] = BypassedTaskInfo{
				BypassedByTask: t.BypassedByTask,
				BypassedByGate: t.BypassedByGate,
			}
		}
	}
	for _, t := range tasks {
		if src := sanitizeName(t.SupersededFrom); src != "" && src != t.Name {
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
			if d.outcome == string(nexOutcomeIncomplete) && d.name != t.Name && statusOf(byName[d.name]) == TaskStatusIncomplete {
				consider(d.name, t.Name)
			}
		}
	}

	// Pass 2: transitive incomplete->incomplete recovery chains.
	fixpoint(func() bool {
		changed := false
		for _, t := range tasks {
			if statusOf(t) != TaskStatusIncomplete {
				continue
			}
			term := lineage.SupersededBy[t.Name]
			if term == "" {
				continue
			}
			for _, d := range depsByTask[t.Name] {
				if d.outcome == string(nexOutcomeIncomplete) && d.name != t.Name && d.name != term && statusOf(byName[d.name]) == TaskStatusIncomplete {
					if consider(d.name, term) {
						changed = true
					}
				}
			}
		}
		return changed
	})

	isHardAccepted := func(d lineageDepEdge) bool {
		return (d.outcome == "" || d.outcome == TaskStatusAccepted) && d.onSkip != "continue"
	}

	// Pass 3: unrecoverable waiting_deps branches (strictly blocked by rejected, unrecovered
	// incomplete, skipped, cancelled, unrecovered superseded, or bypassed upstreams).
	unrec := make(map[string]bool)
	fixpoint(func() bool {
		changed := false
		for _, t := range tasks {
			if unrec[t.Name] || statusOf(t) != TaskStatusWaitingDeps {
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
				if st == TaskStatusRejected ||
					(st == TaskStatusIncomplete && !upHasSup) ||
					st == TaskStatusSkipped ||
					st == TaskStatusCancelled ||
					(st == TaskStatusSuperseded && (!upHasSup || explicitSup[up.Name])) ||
					st == TaskStatusBypassed {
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
			if _, hasByp := lineage.BypassedBy[t.Name]; hasByp || unrec[t.Name] || statusOf(t) != TaskStatusWaitingDeps {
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

// ComputeEffectiveTaskStats is the single Go source of truth for progress accounting,
// effective totals, issue counts, and ordered active TaskBuckets across Board, Mission
// Sheet dropdown, SwarmSummary, and inline Swarm Card.
func ComputeEffectiveTaskStats(snap *SwarmSnapshot) EffectiveTaskStats {
	stats := EffectiveTaskStats{
		AllTaskBuckets: make(map[string]string),
	}
	if snap == nil {
		return stats
	}

	tasks := orderedTasksFromSnapshot(snap)
	stats.TotalTasks = len(tasks)
	if len(tasks) == 0 {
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

	pendingMember := make(map[string]bool)
	for _, a := range snap.Attention {
		if a.Pending && a.MemberName != "" {
			pendingMember[a.MemberName] = true
		}
	}

	lineage := ComputeTaskRecoveryLineage(snap)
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
		if !hasAttn {
			switch {
			case st == TaskStatusSkipped:
				bucket = "skipped"
				omitted = true
			case st == TaskStatusCancelled:
				bucket = "cancelled"
				omitted = true
			case st == TaskStatusSuperseded || lineage.SupersededBy[t.Name] != "":
				bucket = "superseded"
				omitted = true
			case st == TaskStatusBypassed:
				bucket = "bypassed"
				omitted = true
			default:
				if _, ok := lineage.BypassedBy[t.Name]; ok {
					bucket = "bypassed"
					omitted = true
				}
			}
		}

		if omitted {
			stats.Skipped++
			stats.AllTaskBuckets[t.Name] = bucket
			continue
		}

		switch {
		case st == TaskStatusRejected || st == "breached" || st == "failed" || ((st == TaskStatusReported || st == TaskStatusReviewed) && hasBlockingDissent):
			bucket = "failed"
			stats.Failed++
		case st == TaskStatusIncomplete || st == TaskStatusBlocked || hasAttn:
			bucket = "blocked"
			stats.Blocked++
		case st == TaskStatusAccepted:
			bucket = "ok"
			stats.Accepted++
		case st == TaskStatusActive || st == "leased" || st == TaskStatusReported || st == TaskStatusReviewed || st == TaskStatusWaitingGate:
			bucket = "running"
			stats.Active++
		case st == TaskStatusWaitingHold:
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

// DetectOrphanTaskHints returns any unclaimed or waiting_* task whose non-empty
// normalized owned_paths are 100% covered by already-accepted sibling tasks in snap.
func DetectOrphanTaskHints(snap *SwarmSnapshot) []OrphanTaskHint {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	tasks := orderedTasksFromSnapshot(snap)

	type acceptedOwner struct {
		name  string
		paths []string
	}
	var accepted []acceptedOwner
	for _, t := range tasks {
		if strings.ToLower(strings.TrimSpace(t.Status)) != TaskStatusAccepted || len(t.OwnedPaths) == 0 {
			continue
		}
		var clean []string
		for _, raw := range t.OwnedPaths {
			if canon, collapsedGlob, err := SanitizePathPattern(raw); err == nil && !collapsedGlob && canon != "" {
				if !slices.Contains(clean, canon) {
					clean = append(clean, canon)
				}
			} else if err == nil && canon != "" && !slices.Contains(clean, canon) {
				clean = append(clean, canon)
			}
		}
		if len(clean) > 0 {
			accepted = append(accepted, acceptedOwner{name: t.Name, paths: clean})
		}
	}
	if len(accepted) == 0 {
		return nil
	}

	var hints []OrphanTaskHint
	for _, t := range tasks {
		st := strings.ToLower(strings.TrimSpace(t.Status))
		switch st {
		case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths, TaskStatusWaitingHold:
		default:
			continue
		}
		if len(t.OwnedPaths) == 0 {
			continue
		}
		var normOwned []string
		for _, raw := range t.OwnedPaths {
			canon, _, err := SanitizePathPattern(raw)
			if err != nil || canon == "" {
				normOwned = nil
				break
			}
			if !slices.Contains(normOwned, canon) {
				normOwned = append(normOwned, canon)
			}
		}
		if len(normOwned) == 0 {
			continue
		}

		allCovered := true
		var coveredBy []string
		for _, p := range normOwned {
			pathCovered := false
			for _, owner := range accepted {
				for _, ap := range owner.paths {
					if ap == "." || p == ap || strings.HasPrefix(p, ap+"/") {
						pathCovered = true
						if !slices.Contains(coveredBy, owner.name) {
							coveredBy = append(coveredBy, owner.name)
						}
					}
				}
			}
			if !pathCovered {
				allCovered = false
				break
			}
		}
		if allCovered && len(coveredBy) > 0 {
			hints = append(hints, OrphanTaskHint{
				TaskName:       t.Name,
				Status:         t.Status,
				CoveredByTasks: coveredBy,
				CoveredPaths:   normOwned,
			})
		}
	}
	return hints
}
