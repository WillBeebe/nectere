package server

import (
	"cmp"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func extractSwarmReplayCases(sw loadedReplaySwarm, wantHooks map[string]bool) []replayCase {
	tasks := orderedTasksForReplay(sw.snap)
	sortedBoard := sortBoardEntriesCopy(sw.board)
	bbEntries := mergeBlackboardEntries(sw.snap.SeededBlackboard, sw.blackboard)
	overlaps := computeBlackboardTaskOverlaps(tasks, bbEntries)
	midFlightAdded := collectMidFlightAddedTasks(tasks, sortedBoard)
	initialTasks := initialTasksForReplay(tasks, midFlightAdded, sw.topo.InitialNodes)
	escalatedMembers := collectEscalatedMembers(sw.snap, sortedBoard)
	boardDissents := collectBoardDissents(sortedBoard)

	var out []replayCase
	if wantHooks[decisions.HookCostRouter] {
		out = append(out, extractCostRouterCases(sw, tasks, initialTasks, midFlightAdded, overlaps, escalatedMembers, boardDissents)...)
	}
	if wantHooks[decisions.HookDissentTriage] {
		out = append(out, extractDissentTriageCases(sw, tasks, sortedBoard, boardDissents)...)
	}
	if wantHooks[decisions.HookDAGReflex] {
		out = append(out, extractDAGReflexCases(sw, tasks, initialTasks, midFlightAdded, sortedBoard, escalatedMembers, boardDissents)...)
	}
	if wantHooks[decisions.HookPlanLint] {
		out = append(out, extractPlanLintCase(sw, tasks, initialTasks, boardDissents))
	}
	return out
}

type namedTaskPair struct {
	name string
	rec  *swarm.TaskRecord
}

func orderedTasksForReplay(snap *swarm.SwarmSnapshot) []namedTaskPair {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(snap.Tasks))
	out := make([]namedTaskPair, 0, len(snap.Tasks))
	for _, k := range snap.TaskOrder {
		t := snap.Tasks[k]
		if t == nil {
			continue
		}
		name := cmp.Or(t.Name, k)
		if !seen[name] {
			seen[name] = true
			out = append(out, namedTaskPair{name: name, rec: t})
		}
	}
	var extras []string
	for k, t := range snap.Tasks {
		if t != nil {
			name := cmp.Or(t.Name, k)
			if !seen[name] {
				extras = append(extras, k)
			}
		}
	}
	slices.Sort(extras)
	for _, k := range extras {
		t := snap.Tasks[k]
		name := cmp.Or(t.Name, k)
		if !seen[name] {
			seen[name] = true
			out = append(out, namedTaskPair{name: name, rec: t})
		}
	}
	return out
}

func sortBoardEntriesCopy(board []swarm.BoardEntry) []swarm.BoardEntry {
	if len(board) == 0 {
		return nil
	}
	cp := slices.Clone(board)
	slices.SortStableFunc(cp, func(a, b swarm.BoardEntry) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return cp
}

func mergeBlackboardEntries(seeded, live []swarm.BlackboardEntry) []swarm.BlackboardEntry {
	if len(seeded) == 0 {
		return live
	}
	if len(live) == 0 {
		return seeded
	}
	out := make([]swarm.BlackboardEntry, 0, len(seeded)+len(live))
	seen := make(map[string]bool, len(seeded)+len(live))
	for _, e := range seeded {
		if e.ID != "" {
			seen[e.ID] = true
		}
		out = append(out, e)
	}
	for _, e := range live {
		if e.ID != "" && seen[e.ID] {
			continue
		}
		out = append(out, e)
	}
	return out
}

func normalizeOverlapPath(raw string) string {
	p := filepath.ToSlash(strings.TrimSpace(raw))
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimSuffix(p, "/**")
	p = strings.TrimSuffix(p, "/*")
	p = strings.TrimSuffix(p, "/")
	return strings.ToLower(p)
}

func pathsOverlap(a, b string) bool {
	na, nb := normalizeOverlapPath(a), normalizeOverlapPath(b)
	if na == "" || nb == "" {
		return false
	}
	if na == nb || strings.HasPrefix(na, nb+"/") || strings.HasPrefix(nb, na+"/") {
		return true
	}
	ba, bb := filepath.Base(na), filepath.Base(nb)
	return ba == bb && strings.Contains(ba, ".")
}

func collectMidFlightAddedTasks(tasks []namedTaskPair, board []swarm.BoardEntry) map[string]bool {
	added := make(map[string]bool)
	for _, nt := range tasks {
		if strings.TrimSpace(nt.rec.SupersededFrom) != "" {
			added[nt.name] = true
		}
	}
	var firstClaimSeq uint64
	var firstClaimTime time.Time
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), "task_claimed") {
			firstClaimSeq = e.Seq
			firstClaimTime = e.Timestamp
			break
		}
	}
	if firstClaimSeq == 0 && firstClaimTime.IsZero() {
		return added
	}
	for _, e := range board {
		afterClaim := (firstClaimSeq > 0 && e.Seq > firstClaimSeq) ||
			(firstClaimSeq == 0 && !firstClaimTime.IsZero() && !e.Timestamp.IsZero() && e.Timestamp.After(firstClaimTime))
		if !afterClaim {
			continue
		}
		act := strings.ToLower(strings.TrimSpace(e.Action))
		switch act {
		case "task_created":
			if tn := strings.TrimSpace(e.TaskName); tn != "" {
				added[tn] = true
			}
		case "task_split":
			if e.Meta != nil {
				for _, part := range strings.Split(e.Meta["superseded_by"], ",") {
					if tn := strings.TrimSpace(part); tn != "" {
						added[tn] = true
					}
				}
			}
		case "accord_binding_actuated":
			if e.Meta != nil {
				if tn := strings.TrimSpace(e.Meta["created_task"]); tn != "" {
					added[tn] = true
				}
			}
			if tn := strings.TrimSpace(e.TaskName); tn != "" && (e.Meta == nil || e.Meta["binding_kind"] != "disposition") {
				added[tn] = true
			}
		}
	}
	if !firstClaimTime.IsZero() {
		for _, nt := range tasks {
			if !nt.rec.CreatedAt.IsZero() && nt.rec.CreatedAt.After(firstClaimTime) {
				added[nt.name] = true
			}
		}
	}
	return added
}

func initialTasksForReplay(tasks []namedTaskPair, midFlightAdded map[string]bool, expectedInitial int) []namedTaskPair {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]namedTaskPair, 0, len(tasks))
	for _, nt := range tasks {
		if !midFlightAdded[nt.name] && strings.TrimSpace(nt.rec.SupersededFrom) == "" {
			out = append(out, nt)
		}
	}
	if len(out) == 0 {
		for _, nt := range tasks {
			if strings.TrimSpace(nt.rec.SupersededFrom) == "" {
				out = append(out, nt)
			}
		}
	}
	if len(out) == 0 {
		out = slices.Clone(tasks)
	}
	if expectedInitial > 0 && len(out) > expectedInitial {
		out = out[:expectedInitial]
	}
	return out
}

func preDecisionBlackboardForTask(nt namedTaskPair, sw loadedReplaySwarm, midFlightAdded map[string]bool) []swarm.BlackboardEntry {
	if !midFlightAdded[nt.name] || nt.rec.CreatedAt.IsZero() {
		return sw.snap.SeededBlackboard
	}
	out := slices.Clone(sw.snap.SeededBlackboard)
	seen := make(map[string]bool, len(out))
	for _, e := range out {
		if e.ID != "" {
			seen[e.ID] = true
		}
	}
	for _, e := range sw.blackboard {
		if e.ID != "" && seen[e.ID] {
			continue
		}
		if !e.CreatedAt.IsZero() && !e.CreatedAt.After(nt.rec.CreatedAt) {
			out = append(out, e)
		}
	}
	return out
}

func countTaskBlackboardAndSiblingOverlaps(nt namedTaskPair, siblings []namedTaskPair, bb []swarm.BlackboardEntry) int {
	tPaths := make([]string, 0, len(nt.rec.OwnedPaths)+len(nt.rec.ReadPaths))
	tPaths = append(tPaths, nt.rec.OwnedPaths...)
	tPaths = append(tPaths, nt.rec.ReadPaths...)
	if len(tPaths) == 0 {
		return 0
	}
	cnt := 0
	for _, entry := range bb {
		matched := false
		for _, bf := range entry.Files {
			for _, tp := range tPaths {
				if pathsOverlap(tp, bf) {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
		if matched {
			cnt++
		}
	}
	for _, other := range siblings {
		if other.name == nt.name {
			continue
		}
		for _, op := range nt.rec.OwnedPaths {
			for _, sp := range other.rec.OwnedPaths {
				if pathsOverlap(op, sp) {
					cnt++
					goto nextSib
				}
			}
		}
	nextSib:
	}
	return cnt
}

func computePreDecisionTaskOverlaps(tasks []namedTaskPair, seededBB []swarm.BlackboardEntry) map[string]int {
	return computeBlackboardTaskOverlaps(tasks, seededBB)
}

func computeBlackboardTaskOverlaps(tasks []namedTaskPair, bb []swarm.BlackboardEntry) map[string]int {
	overlaps := make(map[string]int, len(tasks))
	for _, nt := range tasks {
		if cnt := countTaskBlackboardAndSiblingOverlaps(nt, tasks, bb); cnt > 0 {
			overlaps[nt.name] = cnt
		}
	}
	return overlaps
}

func collectEscalatedMembers(snap *swarm.SwarmSnapshot, board []swarm.BoardEntry) map[string]bool {
	out := make(map[string]bool)
	if snap != nil {
		for name, mem := range snap.Members {
			if mem == nil {
				continue
			}
			if mem.EscalationRung > 0 || mem.AnnealStep > 0 || mem.HorizontalSwitches > 0 ||
				(mem.InitialModel != "" && mem.ModelLabel != "" && !strings.EqualFold(mem.InitialModel, mem.ModelLabel)) {
				out[cmp.Or(mem.Name, name)] = true
			}
		}
	}
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), "model_cascaded") {
			for _, m := range e.Mentions {
				if strings.TrimSpace(m) != "" {
					out[strings.TrimSpace(m)] = true
				}
			}
			if strings.TrimSpace(e.Author) != "" {
				out[strings.TrimSpace(e.Author)] = true
			}
		}
	}
	return out
}

func collectBoardDissents(board []swarm.BoardEntry) map[string][]boardDissentEvent {
	out := make(map[string][]boardDissentEvent)
	for _, e := range board {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		if act != "witness_reviewed" && act != "spec_defect_routed" {
			continue
		}
		isDissent := act == "spec_defect_routed" ||
			(e.Meta != nil && strings.EqualFold(strings.TrimSpace(e.Meta["dissent"]), "true")) ||
			strings.Contains(strings.ToUpper(e.Text), "DISSENT")
		if !isDissent {
			continue
		}
		tn := strings.TrimSpace(e.TaskName)
		if tn == "" {
			continue
		}
		sev := ""
		if e.Meta != nil {
			sev = strings.TrimSpace(e.Meta["review_severity"])
		}
		out[tn] = append(out[tn], boardDissentEvent{
			TaskName:     tn,
			Witness:      strings.TrimSpace(e.Author),
			Severity:     sev,
			Assessment:   strings.TrimSpace(e.Text),
			Seq:          e.Seq,
			IsSpecDefect: act == "spec_defect_routed",
		})
	}
	return out
}

func countBoardAction(board []swarm.BoardEntry, action string) int {
	n := 0
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), action) {
			n++
		}
	}
	return n
}

func boardHasActionForTask(board []swarm.BoardEntry, taskName, action string) bool {
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), action) && strings.TrimSpace(e.TaskName) == taskName {
			return true
		}
	}
	return false
}

func countBoardActionForTaskBeforeSeq(board []swarm.BoardEntry, taskName, action string, maxSeq uint64) int {
	if maxSeq == 0 {
		return 0
	}
	n := 0
	for _, e := range board {
		if e.Seq > 0 && e.Seq < maxSeq && strings.EqualFold(strings.TrimSpace(e.Action), action) && strings.TrimSpace(e.TaskName) == taskName {
			n++
		}
	}
	return n
}

func boardHasActionForTaskBeforeOrAtSeq(board []swarm.BoardEntry, taskName, action string, maxSeq uint64) bool {
	for _, e := range board {
		if (maxSeq == 0 || e.Seq <= maxSeq) && strings.EqualFold(strings.TrimSpace(e.Action), action) && strings.TrimSpace(e.TaskName) == taskName {
			return true
		}
	}
	return false
}

func boardHasActionForTaskAfterSeq(board []swarm.BoardEntry, taskName, action string, minSeq uint64) bool {
	if minSeq == 0 {
		return false
	}
	for _, e := range board {
		if e.Seq > minSeq && strings.EqualFold(strings.TrimSpace(e.Action), action) && strings.TrimSpace(e.TaskName) == taskName {
			return true
		}
	}
	return false
}

func boardReportBeforeSeq(board []swarm.BoardEntry, taskName string, maxSeq uint64) (worker, summary string) {
	for _, e := range board {
		if maxSeq > 0 && e.Seq > maxSeq {
			break
		}
		if strings.EqualFold(strings.TrimSpace(e.Action), "work_reported") && strings.TrimSpace(e.TaskName) == taskName {
			worker = strings.TrimSpace(e.Author)
			summary = strings.TrimSpace(e.Text)
		}
	}
	return worker, summary
}

func taskDeclaredDepCount(t *swarm.TaskRecord) int {
	if len(t.PendingDeps) > 0 {
		return len(t.PendingDeps)
	}
	return len(t.PinnedDeps)
}

func causalTasksForNode(nt namedTaskPair, allTasks []namedTaskPair, midFlightAdded map[string]bool) []namedTaskPair {
	out := make([]namedTaskPair, 0, len(allTasks))
	for _, other := range allTasks {
		if other.name != nt.name {
			if strings.TrimSpace(other.rec.SupersededFrom) == nt.name {
				continue
			}
			if midFlightAdded[other.name] {
				if nt.rec.CreatedAt.IsZero() || other.rec.CreatedAt.IsZero() || other.rec.CreatedAt.After(nt.rec.CreatedAt) {
					continue
				}
			}
			if !nt.rec.CreatedAt.IsZero() && !other.rec.CreatedAt.IsZero() && other.rec.CreatedAt.Sub(nt.rec.CreatedAt) >= 15*time.Second {
				continue
			}
		}
		out = append(out, other)
	}
	return out
}

func computeReplayDAGShape(tasks []namedTaskPair) swarm.DAGTopology {
	if len(tasks) == 0 {
		return swarm.DAGTopology{}
	}
	tMap := make(map[string]*swarm.TaskRecord, len(tasks))
	tOrder := make([]string, 0, len(tasks))
	for _, nt := range tasks {
		tMap[nt.name] = nt.rec
		tOrder = append(tOrder, nt.name)
	}
	return swarm.ComputeDAGTopology(&swarm.SwarmSnapshot{
		Tasks:     tMap,
		TaskOrder: tOrder,
	}, nil)
}

func computeDownstreamCounts(tasks []namedTaskPair) map[string]int {
	byID := make(map[string]string, len(tasks))
	for _, nt := range tasks {
		if tid := strings.TrimSpace(nt.rec.TaskID); tid != "" {
			byID[tid] = nt.name
		}
	}
	counts := make(map[string]int, len(tasks))
	for _, nt := range tasks {
		seen := make(map[string]bool)
		for _, dep := range nt.rec.PendingDeps {
			up := cmp.Or(strings.TrimSpace(dep.TaskName), strings.TrimSpace(dep.Input))
			if up != "" && !seen[up] {
				seen[up] = true
				counts[up]++
			}
		}
		for _, dep := range nt.rec.PinnedDeps {
			up := strings.TrimSpace(byID[strings.TrimSpace(dep.TaskID)])
			if up == "" {
				up = strings.TrimSpace(dep.Input)
			}
			if up != "" && !seen[up] {
				seen[up] = true
				counts[up]++
			}
		}
	}
	return counts
}

func hasTaskDissent(t *swarm.TaskRecord, taskName string, boardDissents map[string][]boardDissentEvent) bool {
	if len(boardDissents[taskName]) > 0 {
		return true
	}
	for _, r := range t.Reviews {
		if r.Dissent {
			return true
		}
	}
	return false
}

func validCostTierOrEmpty(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case swarm.CostTierTrivial:
		return swarm.CostTierTrivial
	case swarm.CostTierStandard:
		return swarm.CostTierStandard
	case swarm.CostTierComplex:
		return swarm.CostTierComplex
	case swarm.CostTierCritical:
		return swarm.CostTierCritical
	default:
		return ""
	}
}

func inferBaselineCostTier(nt namedTaskPair, snap *swarm.SwarmSnapshot) string {
	if tier := validCostTierOrEmpty(nt.rec.CostTier); tier != "" {
		return tier
	}
	if auto := validCostTierOrEmpty(swarm.SuggestAutoTaskCostTier(nt.name, nt.rec.Purpose, nt.rec.ReadOnly)); auto != "" {
		return auto
	}
	if snap != nil && nt.rec.Assignee != "" {
		if mem := snap.Members[nt.rec.Assignee]; mem != nil {
			if tier := validCostTierOrEmpty(mem.CostTier); tier != "" {
				return tier
			}
			// Prefer pre-escalation InitialModel without mixing post-hoc ModelEnum.
			var rank int
			if strings.TrimSpace(mem.InitialModel) != "" {
				rank = swarm.InferModelCostRank(mem.InitialModel, "", "")
			} else {
				rank = swarm.InferModelCostRank(mem.ModelLabel, mem.ModelEnum, "")
			}
			if tier := validCostTierOrEmpty(swarm.CostTierFromRank(rank)); tier != "" {
				return tier
			}
		}
	}
	return swarm.CostTierStandard
}

func escalateCostTier(tier string) string {
	if len(tier) > 2048 || !isPrintableASCIICostTier(tier) {
		return swarm.CostTierComplex
	}
	in := DefaultDecideEscalateCostTierInput()
	in.Tier = tier
	res, err := DecideEscalateCostTier(in)
	if err != nil {
		return swarm.CostTierComplex
	}
	switch res {
	case "standard":
		return swarm.CostTierStandard
	case "complex":
		return swarm.CostTierComplex
	case "critical":
		return swarm.CostTierCritical
	default:
		return swarm.CostTierComplex
	}
}

func isPrintableASCIICostTier(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func extractCostRouterCases(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	initialTasks []namedTaskPair,
	midFlightAdded map[string]bool,
	overlaps map[string]int,
	escalatedMembers map[string]bool,
	boardDissents map[string][]boardDissentEvent,
) []replayCase {
	type scoredTask struct {
		nt       namedTaskPair
		priority int
	}
	var candidates []scoredTask
	for _, nt := range tasks {
		st := strings.ToLower(strings.TrimSpace(nt.rec.Status))
		if st == "" || st == swarm.TaskStatusUnclaimed || st == swarm.TaskStatusWaitingDeps || st == swarm.TaskStatusWaitingGate {
			continue
		}
		prio := 0
		if nt.rec.Generation > 1 {
			prio += 3
		}
		if escalatedMembers[nt.rec.Assignee] {
			prio += 3
		}
		if overlaps[nt.name] > 0 {
			prio += 2
		}
		if validCostTierOrEmpty(nt.rec.CostTier) != "" {
			prio++
		}
		if st == swarm.TaskStatusRejected || st == swarm.TaskStatusIncomplete {
			prio += 2
		}
		candidates = append(candidates, scoredTask{nt: nt, priority: prio})
	}
	slices.SortStableFunc(candidates, func(a, b scoredTask) int {
		return cmp.Compare(b.priority, a.priority)
	})
	if len(candidates) > maxReplayCasesPerHookPerSwarm {
		candidates = candidates[:maxReplayCasesPerHookPerSwarm]
	}

	out := make([]replayCase, 0, len(candidates))
	for _, cand := range candidates {
		nt := cand.nt
		t := nt.rec
		baseline := inferBaselineCostTier(nt, sw.snap)
		escalated := escalatedMembers[t.Assignee]
		reworked := t.Generation > 1 || hasTaskDissent(t, nt.name, boardDissents) || t.ChallengeCount > 0
		failed := t.Status == swarm.TaskStatusRejected || t.Status == swarm.TaskStatusIncomplete
		bbOverlap := overlaps[nt.name]

		actual := baseline
		switch {
		case escalated || reworked || failed:
			actual = escalateCostTier(baseline)
			if bbOverlap > 0 && actual == swarm.CostTierStandard {
				actual = swarm.CostTierComplex
			}
		case t.Status == swarm.TaskStatusAccepted && t.Generation <= 1:
			if bbOverlap > 0 && (baseline == swarm.CostTierTrivial || baseline == swarm.CostTierStandard) {
				actual = swarm.CostTierComplex
			} else if t.ReadOnly && len(t.OwnedPaths) == 0 {
				actual = swarm.CostTierTrivial
			}
		}

		// Prompt features strictly exclude post-decision assignee, final generation/status,
		// and runtime blackboard entries discovered after task creation.
		preBB := preDecisionBlackboardForTask(nt, sw, midFlightAdded)
		preSiblings := initialTasks
		if midFlightAdded[nt.name] {
			preSiblings = causalTasksForNode(nt, tasks, midFlightAdded)
		}
		preOverlap := countTaskBlackboardAndSiblingOverlaps(nt, preSiblings, preBB)
		depCount := taskDeclaredDepCount(t)
		ctxSummary := fmt.Sprintf("deps=%d bb_overlaps=%d heavy_compute=%t witnesses=%d",
			depCount, preOverlap, t.HeavyCompute, len(t.RequiredWitnesses))
		spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
			TaskName:           nt.name,
			Purpose:            t.Purpose,
			AcceptanceCriteria: t.AcceptanceCriteria,
			Agent:              t.RequiredAgent,
			CurrentTier:        baseline,
			ContextSummary:     ctxSummary,
			OwnedPaths:         t.OwnedPaths,
			ReadOnly:           t.ReadOnly,
		})
		succ := t.Status == swarm.TaskStatusAccepted && !reworked && !escalated
		out = append(out, replayCase{
			Hook:           decisions.HookCostRouter,
			SwarmID:        sw.snap.SwarmID,
			TaskName:       nt.name,
			NodeID:         cmp.Or(t.TaskID, nt.name),
			Spec:           spec,
			BaselineLabel:  baseline,
			ActualLabel:    actual,
			OutcomeSuccess: &succ,
			Notes:          fmt.Sprintf("source=replay; stratum=%s; gen=%d; bb_overlaps=%d; escalated=%t", sw.stratum, t.Generation, bbOverlap, escalated),
		})
	}
	return out
}

func extractDissentTriageCases(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	board []swarm.BoardEntry,
	boardDissents map[string][]boardDissentEvent,
) []replayCase {
	var out []replayCase
	for _, nt := range tasks {
		t := nt.rec
		seenWitness := make(map[string]bool)
		var events []boardDissentEvent
		for _, r := range t.Reviews {
			if !r.Dissent {
				continue
			}
			w := strings.TrimSpace(r.Witness)
			seenWitness[w+"|"+strings.TrimSpace(r.Assessment)] = true
			events = append(events, boardDissentEvent{
				TaskName:    nt.name,
				Witness:     w,
				Severity:    string(r.ReviewSeverity),
				Assessment:  r.Assessment,
				FromReviews: true,
			})
		}
		for _, bd := range boardDissents[nt.name] {
			key := bd.Witness + "|" + bd.Assessment
			if seenWitness[key] {
				continue
			}
			events = append(events, bd)
		}
		for _, ev := range events {
			if len(out) >= maxReplayCasesPerHookPerSwarm {
				return out
			}

			finalGen := max(uint64(1), t.Generation)
			dissentGen := finalGen
			hasLaterReport := false
			reportSummary := t.ReportSummary
			worker := t.Assignee
			if !ev.FromReviews && ev.Seq > 0 {
				dissentGen = min(finalGen, uint64(1+countBoardActionForTaskBeforeSeq(board, nt.name, "task_rejected", ev.Seq)))
				hasLaterReport = boardHasActionForTaskAfterSeq(board, nt.name, "work_reported", ev.Seq)
				if hasLaterReport || dissentGen < finalGen {
					prevWorker, prevSummary := boardReportBeforeSeq(board, nt.name, ev.Seq)
					reportSummary = prevSummary
					if prevWorker != "" {
						worker = prevWorker
					}
				}
			}

			isSpecDefectAtDissent := ev.IsSpecDefect ||
				boardHasActionForTaskBeforeOrAtSeq(board, nt.name, "spec_defect_routed", ev.Seq) ||
				(!hasLaterReport && dissentGen >= finalGen && t.ReportOutcome == nex.WorkSpecDefect)

			baseline := "rework"
			if strings.EqualFold(t.DissentPolicy, "record") {
				baseline = "override_accept"
			} else if isSpecDefectAtDissent {
				baseline = "escalate_witness"
			}

			actual := "rework"
			switch {
			case t.Status == swarm.TaskStatusAccepted && t.Generation <= 1 &&
				!boardHasActionForTask(board, nt.name, "task_rejected") &&
				!boardHasActionForTask(board, nt.name, "spec_defect_routed"):
				actual = "override_accept"
			case t.Status == swarm.TaskStatusSuperseded ||
				strings.Contains(strings.ToLower(t.ResolutionDisposition), "renegotiate"):
				actual = "escalate_witness"
			case t.Status == swarm.TaskStatusRejected ||
				t.Status == swarm.TaskStatusIncomplete ||
				t.Status == swarm.TaskStatusCancelled:
				actual = "reject_or_abort"
			case boardHasActionForTask(board, nt.name, "spec_defect_routed") || len(t.GateDeps) > 0:
				actual = "escalate_witness"
			case t.Generation > 1 || boardHasActionForTask(board, nt.name, "task_rejected") || t.Status == swarm.TaskStatusAccepted:
				actual = "rework"
			}

			spec := decisions.BuildDissentTriagePrompt(decisions.DissentTriageInput{
				SwarmID:        sw.snap.SwarmID,
				TaskName:       nt.name,
				DissentPolicy:  t.DissentPolicy,
				Witness:        ev.Witness,
				Worker:         worker,
				ReviewSeverity: ev.Severity,
				Assessment:     ev.Assessment,
				ReportSummary:  reportSummary,
				Generation:     dissentGen,
			})
			succ := t.Status == swarm.TaskStatusAccepted
			out = append(out, replayCase{
				Hook:           decisions.HookDissentTriage,
				SwarmID:        sw.snap.SwarmID,
				TaskName:       nt.name,
				NodeID:         cmp.Or(t.TaskID, nt.name),
				Spec:           spec,
				BaselineLabel:  baseline,
				ActualLabel:    actual,
				OutcomeSuccess: &succ,
				Notes:          fmt.Sprintf("source=replay; stratum=%s; policy=%s; gen=%d", sw.stratum, t.DissentPolicy, t.Generation),
			})
		}
	}
	return out
}

func hasLaterDependentTask(nt namedTaskPair, tasks []namedTaskPair) bool {
	if nt.rec == nil || nt.rec.CreatedAt.IsZero() {
		return false
	}
	for _, other := range tasks {
		if other.name == nt.name || other.rec == nil || other.rec.CreatedAt.IsZero() {
			continue
		}
		if other.rec.CreatedAt.Sub(nt.rec.CreatedAt) < 15*time.Second {
			continue
		}
		for _, dep := range other.rec.PendingDeps {
			if strings.TrimSpace(dep.TaskName) == nt.name {
				return true
			}
		}
		if nt.rec.TaskID != "" {
			for _, dep := range other.rec.PinnedDeps {
				if strings.TrimSpace(dep.TaskID) == nt.rec.TaskID {
					return true
				}
			}
		}
	}
	return false
}

func extractDAGReflexCases(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	initialTasks []namedTaskPair,
	midFlightAdded map[string]bool,
	board []swarm.BoardEntry,
	escalatedMembers map[string]bool,
	boardDissents map[string][]boardDissentEvent,
) []replayCase {
	_ = escalatedMembers
	type candidate struct {
		nt      namedTaskPair
		actual  string
		trigger string
		prio    int
	}
	var mutated, steady []candidate
	for _, nt := range tasks {
		t := nt.rec
		if t == nil {
			continue
		}
		st := strings.ToLower(strings.TrimSpace(t.Status))
		if st == "" || st == swarm.TaskStatusUnclaimed || st == swarm.TaskStatusWaitingDeps || st == swarm.TaskStatusWaitingGate {
			continue
		}
		isSplit := boardHasActionForTask(board, nt.name, "task_split") ||
			(st == swarm.TaskStatusSuperseded && len(t.SupersededBy) >= 2)
		isRewire := boardHasActionForTask(board, nt.name, "task_rewired") ||
			boardHasActionForTask(board, nt.name, "task_updated") ||
			boardHasActionForTask(board, nt.name, "spec_defect_routed") ||
			(st == swarm.TaskStatusSuperseded && len(t.SupersededBy) == 1) ||
			strings.Contains(strings.ToLower(t.ResolutionDisposition), "renegotiate")
		isPrune := st == swarm.TaskStatusSkipped || st == swarm.TaskStatusBypassed || st == swarm.TaskStatusCancelled
		isSprout := strings.TrimSpace(t.DelegatedChildSwarmID) != "" || len(t.ChildSwarmIDs) > 0
		isFollowup := !isSplit && !isRewire && !isPrune && !isSprout && hasLaterDependentTask(nt, tasks)

		causalTrig := "work_reported"
		if t.ReportOutcome == nex.WorkSpecDefect || boardHasActionForTask(board, nt.name, "spec_defect_routed") {
			causalTrig = "spec_defect_reported"
		} else if hasTaskDissent(t, nt.name, boardDissents) {
			causalTrig = "witness_dissent"
		}

		switch {
		case isSprout:
			mutated = append(mutated, candidate{nt: nt, actual: "sprout_subswarm", trigger: causalTrig, prio: 5})
		case isSplit:
			mutated = append(mutated, candidate{nt: nt, actual: "split_task", trigger: causalTrig, prio: 5})
		case isRewire:
			mutated = append(mutated, candidate{nt: nt, actual: "rewire", trigger: causalTrig, prio: 4})
		case isPrune:
			mutated = append(mutated, candidate{nt: nt, actual: "prune_branch", trigger: causalTrig, prio: 4})
		case isFollowup:
			mutated = append(mutated, candidate{nt: nt, actual: "add_followup", trigger: causalTrig, prio: 3})
		case st == swarm.TaskStatusAccepted || st == swarm.TaskStatusRejected || st == swarm.TaskStatusIncomplete:
			prio := 1
			if causalTrig == "witness_dissent" || t.Generation > 1 {
				prio = 2
			}
			steady = append(steady, candidate{nt: nt, actual: "none", trigger: causalTrig, prio: prio})
		}
	}

	slices.SortStableFunc(mutated, func(a, b candidate) int { return cmp.Compare(b.prio, a.prio) })
	slices.SortStableFunc(steady, func(a, b candidate) int { return cmp.Compare(b.prio, a.prio) })

	// Balance real topology edits with unmutated tasks (up to maxReplayCasesPerHookPerSwarm)
	// so replay evaluates both recall on edits and false-positive rate on steady tasks.
	var picked []candidate
	maxMut := max(1, (maxReplayCasesPerHookPerSwarm*2)/3)
	for i := 0; i < len(mutated) && len(picked) < maxMut; i++ {
		picked = append(picked, mutated[i])
	}
	for i := 0; i < len(steady) && len(picked) < maxReplayCasesPerHookPerSwarm; i++ {
		picked = append(picked, steady[i])
	}
	for i := maxMut; i < len(mutated) && len(picked) < maxReplayCasesPerHookPerSwarm; i++ {
		picked = append(picked, mutated[i])
	}

	initialTopo := computeReplayDAGShape(initialTasks)
	initialNodeCount := sw.topo.InitialNodes
	if initialNodeCount <= 0 {
		initialNodeCount = len(initialTasks)
	}
	initialDepth := initialTopo.DAGDepth
	if initialDepth <= 0 {
		initialDepth = 1
	}

	out := make([]replayCase, 0, len(picked))
	for _, c := range picked {
		nt := c.nt
		t := nt.rec
		baseline := "none"
		if c.trigger == "spec_defect_reported" {
			baseline = "rewire"
		}

		causalSiblingsList := causalTasksForNode(nt, tasks, midFlightAdded)
		causalDownstream := computeDownstreamCounts(causalSiblingsList)
		var siblingNames []string
		for _, snt := range causalSiblingsList {
			if len(siblingNames) >= 12 {
				break
			}
			siblingNames = append(siblingNames, snt.name)
		}
		siblings := strings.Join(siblingNames, ", ")

		detail := ""
		if c.trigger == "witness_dissent" || c.trigger == "spec_defect_reported" {
			if len(boardDissents[nt.name]) > 0 {
				detail = boardDissents[nt.name][0].Assessment
			}
			if detail == "" {
				for _, r := range t.Reviews {
					if r.Dissent && strings.TrimSpace(r.Assessment) != "" {
						detail = r.Assessment
						break
					}
				}
			}
		}
		if detail == "" && len(t.OwnedPaths) > 0 {
			detail = fmt.Sprintf("owned_paths=%s", strings.Join(t.OwnedPaths, ", "))
		}
		if detail == "" {
			detail = fmt.Sprintf("deps=%d", taskDeclaredDepCount(t))
		}

		modelLabel := ""
		if mem := sw.snap.Members[t.Assignee]; mem != nil {
			modelLabel = cmp.Or(mem.InitialModel, mem.ModelLabel)
		}
		attempt := int(max(1, t.Generation))
		if c.trigger == "work_reported" && (c.actual == "add_followup" || c.actual == "split_task" || c.actual == "prune_branch") {
			attempt = 1
		}
		spec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:           sw.snap.SwarmID,
			TriggerEvent:    c.trigger,
			SwarmGoal:       sw.snap.GoalPurpose,
			NodeID:          cmp.Or(t.TaskID, nt.name),
			NodeName:        nt.name,
			Agent:           t.RequiredAgent,
			Model:           modelLabel,
			OnFailure:       t.DissentPolicy,
			TaskSummary:     t.Purpose,
			SiblingSummary:  siblings,
			ErrorMessage:    detail,
			PartialOutput:   t.ReportSummary,
			Attempt:         attempt,
			MaxRetries:      max(1, sw.snap.MaxAutoRework),
			DownstreamCount: causalDownstream[nt.name],
			TotalNodes:      max(initialNodeCount, len(causalSiblingsList)),
			DAGDepth:        initialDepth,
		})
		st := strings.ToLower(strings.TrimSpace(t.Status))
		succ := sw.snap.Status == swarm.SwarmStatusCompleted &&
			(st == swarm.TaskStatusAccepted || st == swarm.TaskStatusSkipped || st == swarm.TaskStatusBypassed || st == swarm.TaskStatusSuperseded)
		out = append(out, replayCase{
			Hook:           decisions.HookDAGReflex,
			SwarmID:        sw.snap.SwarmID,
			TaskName:       nt.name,
			NodeID:         cmp.Or(t.TaskID, nt.name),
			Spec:           spec,
			BaselineLabel:  baseline,
			ActualLabel:    c.actual,
			OutcomeSuccess: &succ,
			Notes:          fmt.Sprintf("source=replay; stratum=%s; status=%s; gen=%d; downstream=%d", sw.stratum, t.Status, t.Generation, causalDownstream[nt.name]),
		})
	}
	return out
}

func extractPlanLintCase(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	initialTasks []namedTaskPair,
	boardDissents map[string][]boardDissentEvent,
) replayCase {
	// Prompt features & baseline use strictly pre-launch initial plan state (no final_nodes,
	// no mid-flight added/split tasks, and no runtime blackboard hazards).
	initialTopo := computeReplayDAGShape(initialTasks)
	preOverlaps := computePreDecisionTaskOverlaps(initialTasks, sw.snap.SeededBlackboard)
	missingCriteria := 0
	unverifiedMutating := 0
	overlapTasks := 0
	for _, nt := range initialTasks {
		t := nt.rec
		if strings.TrimSpace(t.AcceptanceCriteria) == "" {
			missingCriteria++
		}
		if !t.ReadOnly && len(t.RequiredWitnesses) == 0 && len(t.OwnedPaths) > 0 {
			unverifiedMutating++
		}
		if preOverlaps[nt.name] > 0 {
			overlapTasks++
		}
	}

	totalReworks := 0
	failedTasks := 0
	for _, nt := range tasks {
		t := nt.rec
		if t.Generation > 1 || len(boardDissents[nt.name]) > 0 {
			totalReworks++
		}
		if t.Status == swarm.TaskStatusRejected || t.Status == swarm.TaskStatusIncomplete {
			failedTasks++
		}
	}

	var warnings []string
	if initialTopo.HasCycle {
		warnings = append(warnings, "cycle detected in task dependency graph")
	}
	if missingCriteria > 0 {
		warnings = append(warnings, fmt.Sprintf("%d tasks missing acceptance_criteria", missingCriteria))
	}
	if unverifiedMutating > 0 {
		warnings = append(warnings, fmt.Sprintf("%d mutating tasks without required_witnesses", unverifiedMutating))
	}
	if overlapTasks > 0 {
		warnings = append(warnings, fmt.Sprintf("%d tasks overlap blackboard/sibling owned_paths", overlapTasks))
	}

	initialNodeCount := sw.topo.InitialNodes
	if initialNodeCount <= 0 {
		initialNodeCount = len(initialTasks)
	}
	summary := fmt.Sprintf("initial_nodes=%d dag_depth=%d max_width=%d dag_edges=%d gate_edges=%d",
		initialNodeCount, initialTopo.DAGDepth, initialTopo.MaxWidth, initialTopo.DAGEdges, initialTopo.GateDepEdges)
	spec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       cmp.Or(sw.snap.Title, sw.snap.SwarmID),
		Description:        strings.TrimSpace(sw.snap.GoalPurpose + "\n" + sw.snap.Constraints),
		CoordinatorEnabled: sw.snap.CoordinatorConvID != "",
		PermissionPolicy:   sw.snap.PermissionPolicy,
		NodeCount:          initialNodeCount,
		GateCount:          len(sw.snap.Accords),
		Warnings:           strings.Join(warnings, "; "),
		Summary:            summary,
	})

	baseSound := !initialTopo.HasCycle && len(initialTasks) > 0 && missingCriteria == 0
	actualSound := sw.snap.Status == swarm.SwarmStatusCompleted &&
		!sw.topo.HasCycle &&
		sw.topo.NodesAddedMidFlight == 0 &&
		sw.topo.TotalSurgeryActions == 0 &&
		sw.topo.NodesRemovedMidFlight == 0 &&
		totalReworks == 0 &&
		failedTasks == 0

	return replayCase{
		Hook:           decisions.HookPlanLint,
		SwarmID:        sw.snap.SwarmID,
		NodeID:         sw.snap.SwarmID,
		Spec:           spec,
		BaselineLabel:  strconv.FormatBool(baseSound),
		BaselineBool:   cloneBoolPtr(&baseSound),
		ActualLabel:    strconv.FormatBool(actualSound),
		ActualBool:     cloneBoolPtr(&actualSound),
		OutcomeSuccess: cloneBoolPtr(&actualSound),
		Notes: fmt.Sprintf("source=replay; stratum=%s; surgery=%d; added=%d; removed=%d; reworks=%d",
			sw.stratum, sw.topo.TotalSurgeryActions, sw.topo.NodesAddedMidFlight, sw.topo.NodesRemovedMidFlight, totalReworks),
	}
}
