package views

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/internal/viewsw5"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DefaultGraphLeaderboardTopN bounds the top-K lists returned by AggregateGraphMetrics and ScanSwarmsGraphLeaderboard.
	DefaultGraphLeaderboardTopN = 10
)

// DAGTopology captures static DAG shape, critical-path depth, and mid-flight
// mutation telemetry for a single Nexum Swarm.
type DAGTopology struct {
	DAGDepth                 int            `json:"dag_depth"`
	MaxPathEdges             int            `json:"max_path_edges"`
	DAGEdges                 int            `json:"dag_edges"`
	GateDepEdges             int            `json:"gate_dep_edges"`
	ContextRefEdges          int            `json:"context_ref_edges"`
	MaxWidth                 int            `json:"max_width"`
	LayerWidths              []int          `json:"layer_widths"`
	RootCount                int            `json:"root_count"`
	LeafCount                int            `json:"leaf_count"`
	MaxInDegree              int            `json:"max_in_degree"`
	MaxOutDegree             int            `json:"max_out_degree"`
	HasCycle                 bool           `json:"has_cycle"`
	InitialNodes             int            `json:"initial_nodes"`
	FinalNodes               int            `json:"final_nodes"`
	NodesAddedMidFlight      int            `json:"nodes_added_mid_flight"`
	NodesRemovedMidFlight    int            `json:"nodes_removed_mid_flight"`
	PlanRevisionWaves        int            `json:"plan_revision_waves"`
	SurgeryCounts            map[string]int `json:"surgery_counts"`
	TotalSurgeryActions      int            `json:"total_surgery_actions"`
	CoordinatorMidRunActions int            `json:"coordinator_mid_run_actions"`
	MutationScore            int            `json:"mutation_score"`
	RemovedStatusCounts      map[string]int `json:"removed_status_counts,omitempty"`
}

// SwarmGraphRecord holds graph topology and sanitized status/action counters for one swarm.
type SwarmGraphRecord struct {
	SwarmID           string             `json:"swarm_id"`
	Status            string             `json:"status"`
	LineageDepth      int                `json:"lineage_depth,omitempty"`
	ParentSwarmID     string             `json:"parent_swarm_id,omitempty"`
	Backend           string             `json:"backend,omitempty"`
	CreatedAt         time.Time          `json:"created_at,omitempty"`
	UpdatedAt         time.Time          `json:"updated_at,omitempty"`
	WallClockMs       int64              `json:"wall_clock_ms,omitempty"`
	MemberCount       int                `json:"member_count"`
	AccordCount       int                `json:"accord_count"`
	BoardEntryCount   int                `json:"board_entry_count"`
	BlackboardCount   int                `json:"blackboard_count"`
	Topology          DAGTopology        `json:"topology"`
	EffectiveStats    EffectiveTaskStats `json:"effective_stats"`
	TaskStatusCounts  map[string]int     `json:"task_status_counts"`
	BoardKindCounts   map[string]int     `json:"board_kind_counts"`
	BoardActionCounts map[string]int     `json:"board_action_counts"`
}

// IntPercentiles summarizes discrete distribution statistics (including p50, p90, p95, and max).
type IntPercentiles struct {
	Count int     `json:"count"`
	Min   int     `json:"min"`
	P50   int     `json:"p50"`
	P90   int     `json:"p90"`
	P95   int     `json:"p95"`
	Max   int     `json:"max"`
	Sum   int64   `json:"sum"`
	Mean  float64 `json:"mean"`
}

// GraphMetricsPercentiles aggregates p50/p90/p95/max across topology and mutation dimensions.
type GraphMetricsPercentiles struct {
	InitialNodes             IntPercentiles `json:"initial_nodes"`
	FinalNodes               IntPercentiles `json:"final_nodes"`
	DAGDepth                 IntPercentiles `json:"dag_depth"`
	MaxPathEdges             IntPercentiles `json:"max_path_edges"`
	DAGEdges                 IntPercentiles `json:"dag_edges"`
	GateDepEdges             IntPercentiles `json:"gate_dep_edges"`
	ContextRefEdges          IntPercentiles `json:"context_ref_edges"`
	MaxWidth                 IntPercentiles `json:"max_width"`
	RootCount                IntPercentiles `json:"root_count"`
	LeafCount                IntPercentiles `json:"leaf_count"`
	MaxInDegree              IntPercentiles `json:"max_in_degree"`
	MaxOutDegree             IntPercentiles `json:"max_out_degree"`
	NodesAddedMidFlight      IntPercentiles `json:"nodes_added_mid_flight"`
	NodesRemovedMidFlight    IntPercentiles `json:"nodes_removed_mid_flight"`
	PlanRevisionWaves        IntPercentiles `json:"plan_revision_waves"`
	SurgeryActions           IntPercentiles `json:"surgery_actions"`
	CoordinatorMidRunActions IntPercentiles `json:"coordinator_mid_run_actions"`
}

// SwarmScanError records a per-directory failure encountered during ScanSwarmsGraphLeaderboard.
type SwarmScanError struct {
	SwarmID string `json:"swarm_id"`
	Error   string `json:"error"`
}

// GraphMetricsLeaderboard aggregates graph topology, percentiles, histograms, top-K
// leaderboards, and global action/status/mutation totals across multiple swarms.
type GraphMetricsLeaderboard struct {
	ScannedAt                     time.Time               `json:"scanned_at"`
	SwarmsDir                     string                  `json:"swarms_dir,omitempty"`
	SwarmCount                    int                     `json:"swarm_count"`
	SkippedCount                  int                     `json:"skipped_count,omitempty"`
	ScanErrors                    []SwarmScanError        `json:"scan_errors,omitempty"`
	Percentiles                   GraphMetricsPercentiles `json:"percentiles"`
	DepthHistogram                map[int]int             `json:"depth_histogram"`
	LineageDepthHistogram         map[int]int             `json:"lineage_depth_histogram"`
	TopLargest                    []SwarmGraphRecord      `json:"top_largest"`
	TopDeepest                    []SwarmGraphRecord      `json:"top_deepest"`
	TopMostMutated                []SwarmGraphRecord      `json:"top_most_mutated"`
	SwarmStatusCounts             map[string]int          `json:"swarm_status_counts"`
	TaskStatusCounts              map[string]int          `json:"task_status_counts"`
	BoardKindCounts               map[string]int          `json:"board_kind_counts"`
	BoardActionCounts             map[string]int          `json:"board_action_counts"`
	SurgeryActionCounts           map[string]int          `json:"surgery_action_counts"`
	RemovedStatusCounts           map[string]int          `json:"removed_status_counts"`
	BackendCounts                 map[string]int          `json:"backend_counts"`
	CycleSwarmCount               int                     `json:"cycle_swarm_count"`
	MutatedSwarmCount             int                     `json:"mutated_swarm_count"`
	TotalInitialNodes             int                     `json:"total_initial_nodes"`
	TotalFinalNodes               int                     `json:"total_final_nodes"`
	TotalDAGEdges                 int                     `json:"total_dag_edges"`
	TotalGateDepEdges             int                     `json:"total_gate_dep_edges"`
	TotalContextRefEdges          int                     `json:"total_context_ref_edges"`
	TotalNodesAddedMidFlight      int                     `json:"total_nodes_added_mid_flight"`
	TotalNodesRemovedMidFlight    int                     `json:"total_nodes_removed_mid_flight"`
	TotalPlanRevisionWaves        int                     `json:"total_plan_revision_waves"`
	TotalSurgeryActions           int                     `json:"total_surgery_actions"`
	TotalCoordinatorMidRunActions int                     `json:"total_coordinator_mid_run_actions"`
	TotalBoardEntries             int                     `json:"total_board_entries"`
	TotalBlackboardEntries        int                     `json:"total_blackboard_entries"`
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func sanitizeMetricToken(raw string, sanitize func(string) string) string {
	if sanitize != nil {
		return sanitize(raw)
	}
	if canF5Str(raw, 512) {
		if tok, err := viewsw5.TrySanitizeMetricFallback(raw); err == nil {
			return tok
		}
	}
	if s := strings.TrimSpace(raw); s != "" {
		return s
	}
	return "other"
}

type orderedNamedTask struct {
	name string
	rec  *TaskRecord
}

func orderedNamedTasksFromSnapshot(snap *SwarmSnapshot) []orderedNamedTask {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Tasks))
	out := make([]orderedNamedTask, 0, len(snap.Tasks))
	for _, rawName := range snap.TaskOrder {
		t := snap.Tasks[rawName]
		if t == nil {
			continue
		}
		name := nonEmpty(t.Name, rawName)
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, orderedNamedTask{name: name, rec: t})
	}
	if len(out) < len(snap.Tasks) {
		var extras []string
		for k, t := range snap.Tasks {
			if t == nil {
				continue
			}
			name := nonEmpty(t.Name, k)
			if _, ok := seen[name]; !ok {
				extras = append(extras, k)
			}
		}
		slices.Sort(extras)
		for _, k := range extras {
			t := snap.Tasks[k]
			name := nonEmpty(t.Name, k)
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			out = append(out, orderedNamedTask{name: name, rec: t})
		}
	}
	return out
}

// ActiveTaskContext reports the first active task assigned to author in graph
// order. With no active assignment the hint still supplies the difficulty prior.
func ActiveTaskContext(snap *SwarmSnapshot, author, hint string) (name string, difficulty, active, total int) {
	tasks := orderedNamedTasksFromSnapshot(snap)
	if len(tasks) <= 512 && canF5Str(author, 256) {
		statuses := make([]string, len(tasks))
		assignees := make([]string, len(tasks))
		canF5 := true
		for i, t := range tasks {
			if !canF5Str(t.rec.Status, 64) || !canF5Str(t.rec.Assignee, 256) {
				canF5 = false
				break
			}
			statuses[i] = t.rec.Status
			assignees[i] = t.rec.Assignee
		}
		if canF5 {
			if res, err := viewsw5.TryActiveTaskContextPick(statuses, assignees, author); err == nil {
				if res.FirstIdx >= 0 && int(res.FirstIdx) < len(tasks) {
					first := tasks[res.FirstIdx].rec
					return first.Name, first.GraphDifficultyPrior, int(res.ActiveCount), len(tasks)
				}
				if snap != nil && hint != "" && snap.Tasks[hint] != nil {
					difficulty = snap.Tasks[hint].GraphDifficultyPrior
				}
				return hint, difficulty, int(res.ActiveCount), len(tasks)
			}
		}
	}
	var first *TaskRecord
	for _, t := range tasks {
		if t.rec.Status != model.TaskStatusActive {
			continue
		}
		active++
		if first == nil && author != "" && t.rec.Assignee == author {
			first = t.rec
		}
	}
	if first != nil {
		return first.Name, first.GraphDifficultyPrior, active, len(tasks)
	}
	if snap != nil && hint != "" && snap.Tasks[hint] != nil {
		difficulty = snap.Tasks[hint].GraphDifficultyPrior
	}
	return hint, difficulty, active, len(tasks)
}

// ComputeDAGTopology computes exact Kahn topological layers, edge counts (from
// pending_deps + pinned_deps, gate_deps, and context_refs), and mid-flight DAG
// mutation metrics from snap and board.
func ComputeDAGTopology(snap *SwarmSnapshot, board []model.BoardEntry) DAGTopology {
	topo := DAGTopology{
		LayerWidths:   []int{},
		SurgeryCounts: make(map[string]int),
	}

	tasks := orderedNamedTasksFromSnapshot(snap)
	topo.FinalNodes = len(tasks)
	if len(tasks) > 0 {
		computeStaticDAGShape(&topo, tasks)
	}
	computeMidFlightTopology(&topo, snap, tasks, board)
	topo.MutationScore = topo.TotalSurgeryActions + topo.NodesAddedMidFlight + topo.NodesRemovedMidFlight
	return topo
}

func computeStaticDAGShape(topo *DAGTopology, tasks []orderedNamedTask) {
	n := len(tasks)
	idxByName := make(map[string]int, n*2)
	idxBySanitized := make(map[string]int, n)
	idxByTaskID := make(map[string]int, n)
	for i, nt := range tasks {
		idxByName[nt.name] = i
		if sn := model.SanitizeName(nt.name); sn != "" {
			if _, exists := idxBySanitized[sn]; !exists {
				idxBySanitized[sn] = i
			}
		}
		if tid := strings.TrimSpace(nt.rec.TaskID); tid != "" {
			idxByTaskID[tid] = i
		}
	}
	resolveNameIdx := func(raw string) (int, bool) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return 0, false
		}
		if idx, ok := idxByName[trimmed]; ok {
			return idx, true
		}
		if sn := model.SanitizeName(trimmed); sn != "" {
			if idx, ok := idxBySanitized[sn]; ok {
				return idx, true
			}
		}
		return 0, false
	}

	depsByNode := make([][]int64, n)
	totalUniqueEdges := 0
	maxNodeDeps := 0

	for vIdx, nt := range tasks {
		rec := nt.rec
		seenUp := make(map[int]struct{}, len(rec.PendingDeps)+len(rec.PinnedDeps))
		addDep := func(uIdx int) {
			if _, dup := seenUp[uIdx]; dup {
				return
			}
			seenUp[uIdx] = struct{}{}
			depsByNode[vIdx] = append(depsByNode[vIdx], int64(uIdx))
			totalUniqueEdges++
		}

		for _, d := range rec.PendingDeps {
			rawUp := nonEmpty(d.TaskName, d.Input)
			if uIdx, ok := resolveNameIdx(rawUp); ok {
				addDep(uIdx)
			}
		}
		for _, d := range rec.PinnedDeps {
			if tid := strings.TrimSpace(d.TaskID); tid != "" {
				if uIdx, ok := idxByTaskID[tid]; ok {
					addDep(uIdx)
					continue
				}
			}
			if uIdx, ok := resolveNameIdx(d.Input); ok {
				addDep(uIdx)
			}
		}
		if len(depsByNode[vIdx]) > maxNodeDeps {
			maxNodeDeps = len(depsByNode[vIdx])
		}

		if len(rec.GateDeps) > 0 {
			seenGates := make(map[string]struct{}, len(rec.GateDeps))
			for _, gd := range rec.GateDeps {
				gid := strings.TrimSpace(gd.GateID)
				if gid == "" {
					continue
				}
				if _, dup := seenGates[gid]; !dup {
					seenGates[gid] = struct{}{}
					topo.GateDepEdges++
				}
			}
		}

		if len(rec.ContextRefs) > 0 {
			type ctxRefKey struct{ task, slot, bb, note string }
			seenRefs := make(map[ctxRefKey]struct{}, len(rec.ContextRefs))
			for _, cr := range rec.ContextRefs {
				tn := strings.TrimSpace(cr.TaskName)
				sl := strings.TrimSpace(cr.Slot)
				bb := strings.TrimSpace(cr.BlackboardID)
				ntText := strings.TrimSpace(cr.Note)
				if tn == "" && bb == "" && ntText == "" {
					continue
				}
				key := ctxRefKey{task: tn, slot: sl, bb: bb}
				if tn == "" && bb == "" {
					key.note = ntText
				}
				if _, dup := seenRefs[key]; !dup {
					seenRefs[key] = struct{}{}
					topo.ContextRefEdges++
				}
			}
		}
	}

	if n <= 128 && totalUniqueEdges <= 2048 && maxNodeDeps <= 128 {
		dagNodes := make([]viewsw5.DAGNodeIn, n)
		for i := range n {
			dagNodes[i] = viewsw5.DAGNodeIn{Deps: depsByNode[i]}
		}
		if shape, err := viewsw5.TryComputeDagShape(dagNodes); err == nil && shape.Ok {
			topo.DAGDepth = int(shape.DagDepth)
			topo.MaxPathEdges = int(shape.MaxPathEdges)
			topo.DAGEdges = int(shape.DagEdges)
			topo.MaxWidth = int(shape.MaxWidth)
			topo.RootCount = int(shape.RootCount)
			topo.LeafCount = int(shape.LeafCount)
			topo.MaxInDegree = int(shape.MaxInDegree)
			topo.MaxOutDegree = int(shape.MaxOutDegree)
			topo.HasCycle = shape.HasCycle
			topo.LayerWidths = make([]int, len(shape.LayerWidths))
			for i, w := range shape.LayerWidths {
				topo.LayerWidths[i] = int(w)
			}
			return
		}
	}

	inDegree := make([]int, n)
	outDegree := make([]int, n)
	adj := make([][]int, n)
	for vIdx, ups := range depsByNode {
		for _, u := range ups {
			uIdx := int(u)
			adj[uIdx] = append(adj[uIdx], vIdx)
			inDegree[vIdx]++
			outDegree[uIdx]++
			topo.DAGEdges++
		}
	}

	var queue []int
	for i := range n {
		if inDegree[i] == 0 {
			topo.RootCount++
			queue = append(queue, i)
		}
		if outDegree[i] == 0 {
			topo.LeafCount++
		}
		if inDegree[i] > topo.MaxInDegree {
			topo.MaxInDegree = inDegree[i]
		}
		if outDegree[i] > topo.MaxOutDegree {
			topo.MaxOutDegree = outDegree[i]
		}
	}

	remIn := slices.Clone(inDegree)
	visited := 0
	for len(queue) > 0 {
		w := len(queue)
		topo.LayerWidths = append(topo.LayerWidths, w)
		if w > topo.MaxWidth {
			topo.MaxWidth = w
		}
		var next []int
		for _, u := range queue {
			visited++
			for _, v := range adj[u] {
				remIn[v]--
				if remIn[v] == 0 {
					next = append(next, v)
				}
			}
		}
		queue = next
	}

	topo.DAGDepth = len(topo.LayerWidths)
	if topo.DAGDepth > 0 {
		topo.MaxPathEdges = topo.DAGDepth - 1
	}
	topo.HasCycle = visited < n
}

func sortBoardEntriesForMetrics(board []model.BoardEntry) []model.BoardEntry {
	if len(board) <= 1 {
		return board
	}
	allHaveSeq := true
	alreadySorted := true
	for i := range board {
		if board[i].Seq == 0 {
			allHaveSeq = false
			break
		}
		if i > 0 && board[i].Seq < board[i-1].Seq {
			alreadySorted = false
		}
	}
	if !allHaveSeq || alreadySorted {
		return board
	}
	cp := slices.Clone(board)
	slices.SortStableFunc(cp, func(a, b model.BoardEntry) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return cp
}

func parseCreatedTaskCount(e model.BoardEntry, snap *SwarmSnapshot) int {
	act := strings.ToLower(strings.TrimSpace(e.Action))
	var in viewsw5.CreatedTaskCountIn
	in.ActionLow = act
	switch act {
	case "tasks_batch_created":
		if e.Meta != nil {
			if c, err := strconv.Atoi(strings.TrimSpace(e.Meta["count"])); err == nil && c > 0 {
				in.MetaCount = int64(c)
				in.MetaCountValid = true
			}
		}
		var parsed int
		if n, err := fmt.Sscanf(e.Text, "Batch declared %d ", &parsed); err == nil && n == 1 && parsed > 0 {
			in.TextCount = int64(parsed)
			in.TextCountValid = true
		}
	case "task_split":
		if e.Meta != nil {
			if raw := strings.TrimSpace(e.Meta["superseded_by"]); raw != "" {
				cnt := 0
				for _, part := range strings.Split(raw, ",") {
					if strings.TrimSpace(part) != "" {
						cnt++
					}
				}
				in.CsvSupersededCount = int64(cnt)
			}
		}
		if snap != nil && e.TaskName != "" {
			if parent := snap.Tasks[e.TaskName]; parent != nil && len(parent.SupersededBy) > 0 {
				in.SnapSupersededCount = int64(len(parent.SupersededBy))
			} else {
				cnt := 0
				for _, t := range snap.Tasks {
					if t != nil && t.SupersededFrom == e.TaskName {
						cnt++
					}
				}
				in.SnapFromCount = int64(cnt)
			}
		}
	case "accord_binding_actuated":
		in.HasCreatedTaskMeta = e.Meta != nil && strings.TrimSpace(e.Meta["created_task"]) != ""
		in.HasTaskName = strings.TrimSpace(e.TaskName) != ""
		in.IsBindingDisposition = e.Meta != nil && e.Meta["binding_kind"] == string(nex.BindingDisposition)
	}
	if canF5Str(act, 64) {
		if cnt, err := viewsw5.TryResolveCreatedTaskCount(in); err == nil {
			return int(cnt)
		}
	}
	switch e.Action {
	case "task_created":
		return 1
	case "tasks_batch_created":
		if in.MetaCountValid {
			return int(in.MetaCount)
		}
		if in.TextCountValid {
			return int(in.TextCount)
		}
		return 1
	case "task_split":
		if in.CsvSupersededCount > 0 {
			return int(in.CsvSupersededCount)
		}
		if in.SnapSupersededCount > 0 {
			return int(in.SnapSupersededCount)
		}
		return int(in.SnapFromCount)
	case "accord_binding_actuated":
		if in.HasCreatedTaskMeta || (in.HasTaskName && !in.IsBindingDisposition) {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func isSurgeryBoardAction(action string) bool {
	in := DefaultDecideSurgeryBoardActionInput()
	if len(action) <= 2048 {
		valid := true
		for i := 0; i < len(action); i++ {
			if action[i] < 0x20 || action[i] > 0x7E {
				valid = false
				break
			}
		}
		if valid {
			in.Action = action
		} else {
			in.Action = "__invalid__"
		}
	} else {
		in.Action = "__invalid__"
	}
	res, err := DecideSurgeryBoardAction(in)
	return err == nil && res == "yes"
}

func isCoordinatorBoardAuthor(author string, snap *SwarmSnapshot) bool {
	trimmed := strings.TrimSpace(author)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, model.RoleCoordinator) {
		return true
	}
	if snap != nil {
		if mem := snap.Members[trimmed]; mem != nil && mem.Role == model.RoleCoordinator {
			return true
		}
		for _, mem := range snap.Members {
			if mem != nil && mem.Role == model.RoleCoordinator && strings.EqualFold(mem.Name, trimmed) {
				return true
			}
		}
	}
	return false
}

func isManualCoordinatorMidRunEntry(e model.BoardEntry, snap *SwarmSnapshot) bool {
	if !isCoordinatorBoardAuthor(e.Author, snap) {
		return false
	}
	action := strings.ToLower(strings.TrimSpace(e.Action))
	kind := strings.ToLower(strings.TrimSpace(e.Kind))
	isSurgery := isSurgeryBoardAction(action)
	if canF5Str(action, 64) && canF5Str(kind, 64) {
		if ok, err := viewsw5.TryIsManualCoordinatorMidrun(true, action, kind, isSurgery); err == nil {
			return ok
		}
	}
	if kind == model.BoardKindSystem && action != "swarm_paused" && action != "swarm_resumed" {
		return false
	}
	switch {
	case action == "post" && (kind == "" || kind == model.BoardKindChat):
		return true
	case kind == model.BoardKindChat && action == "":
		return true
	case action == "task_created" || action == "tasks_batch_created":
		return true
	case isSurgery:
		return true
	default:
		return false
	}
}

func isMidflightSettleActionF5(act string) bool {
	if canF5Str(act, 64) {
		if ok, err := viewsw5.TryIsMidflightSettleAction(act); err == nil {
			return ok
		}
	}
	return act == "swarm_completed" || act == "swarm_cancelled" || act == "swarm_pruned"
}

func isPlanRevisionActionF5(act string) bool {
	if canF5Str(act, 64) {
		if ok, err := viewsw5.TryIsPlanRevisionAction(act); err == nil {
			return ok
		}
	}
	switch act {
	case "task_created", "tasks_batch_created", "task_split", "task_rewired", "task_updated", "accord_binding_actuated":
		return true
	default:
		return false
	}
}

func removedTaskStatusForActionF5(act string) string {
	if canF5Str(act, 64) {
		if st, err := viewsw5.TryRemovedTaskStatusForAction(act); err == nil {
			return st
		}
	}
	switch act {
	case "task_skipped":
		return TaskStatusSkipped
	case "task_cancelled":
		return TaskStatusCancelled
	case "task_superseded", "task_split":
		return TaskStatusSuperseded
	default:
		return ""
	}
}

func computeMidFlightTopology(topo *DAGTopology, snap *SwarmSnapshot, tasks []orderedNamedTask, board []model.BoardEntry) {
	entries := sortBoardEntriesForMetrics(board)

	firstClaimIdx := -1
	finalSettleIdx := len(entries)
	for i, e := range entries {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		if firstClaimIdx < 0 && act == "task_claimed" {
			firstClaimIdx = i
		}
		if isMidflightSettleActionF5(act) {
			if firstClaimIdx < 0 || i > firstClaimIdx {
				finalSettleIdx = i
			}
		}
	}

	preClaimCreates := 0
	seenPlanHeads := make(map[string]bool)
	removedTasksFromBoard := make(map[string]string)

	for i, e := range entries {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		normEntry := e
		normEntry.Action = act

		if isSurgeryBoardAction(act) {
			topo.SurgeryCounts[act]++
			topo.TotalSurgeryActions++
		}

		if created := parseCreatedTaskCount(normEntry, snap); created > 0 {
			if firstClaimIdx >= 0 && i > firstClaimIdx {
				topo.NodesAddedMidFlight += created
			} else {
				preClaimCreates += created
			}
		}

		// Track GoalStore PlanRevision waves across task-plan declarations & revisions.
		if isPlanRevisionActionF5(act) && (act != "accord_binding_actuated" || parseCreatedTaskCount(normEntry, snap) > 0) {
			head := strings.TrimSpace(e.Head)
			if head != "" {
				if !seenPlanHeads[head] {
					seenPlanHeads[head] = true
					topo.PlanRevisionWaves++
				}
			} else if act == "task_updated" {
				// Without Head (e.g. unit-test fixtures), skip metadata-only spec_revision=="0" updates.
				if e.Meta == nil || strings.TrimSpace(e.Meta["spec_revision"]) != "0" {
					topo.PlanRevisionWaves++
				}
			} else {
				topo.PlanRevisionWaves++
			}
		}

		if firstClaimIdx >= 0 && i > firstClaimIdx && i < finalSettleIdx {
			if isManualCoordinatorMidRunEntry(normEntry, snap) {
				topo.CoordinatorMidRunActions++
			}
		}

		if snap == nil {
			if remSt := removedTaskStatusForActionF5(act); remSt != "" {
				if tn := strings.TrimSpace(e.TaskName); tn != "" {
					removedTasksFromBoard[tn] = remSt
				}
			}
			if e.Meta != nil {
				if rawByp := strings.TrimSpace(e.Meta["bypassed"]); rawByp != "" {
					for _, part := range strings.Split(rawByp, ",") {
						if bn := strings.TrimSpace(part); bn != "" {
							removedTasksFromBoard[bn] = TaskStatusBypassed
						}
					}
				}
			}
		}
	}

	if snap != nil {
		for _, nt := range tasks {
			st := strings.ToLower(strings.TrimSpace(nt.rec.Status))
			if IsTaskOmittedFromActiveTotal(st) {
				topo.NodesRemovedMidFlight++
				if topo.RemovedStatusCounts == nil {
					topo.RemovedStatusCounts = make(map[string]int, 4)
				}
				topo.RemovedStatusCounts[st]++
			}
		}
	} else if len(removedTasksFromBoard) > 0 {
		topo.RemovedStatusCounts = make(map[string]int, 4)
		for _, st := range removedTasksFromBoard {
			topo.NodesRemovedMidFlight++
			topo.RemovedStatusCounts[st]++
		}
	}

	if fin, err := viewsw5.TryFinalizeMidflightTopology(viewsw5.FinalizeMidflightIn{
		HasSnap:         snap != nil,
		FirstClaimIdx:   int64(firstClaimIdx),
		FinalNodes:      int64(topo.FinalNodes),
		PreClaimCreates: int64(preClaimCreates),
		RawAdded:        int64(topo.NodesAddedMidFlight),
		TotalSurgery:    int64(topo.TotalSurgeryActions),
		NodesRemoved:    int64(topo.NodesRemovedMidFlight),
	}); err == nil {
		topo.InitialNodes = int(fin.InitialNodes)
		topo.NodesAddedMidFlight = int(fin.NodesAddedMidFlight)
		topo.MutationScore = int(fin.MutationScore)
		return
	}
	if firstClaimIdx < 0 {
		topo.NodesAddedMidFlight = 0
		if snap != nil {
			topo.InitialNodes = topo.FinalNodes
		} else {
			topo.InitialNodes = preClaimCreates
		}
	} else if preClaimCreates > 0 {
		topo.InitialNodes = preClaimCreates
	} else if snap != nil {
		topo.InitialNodes = max(0, topo.FinalNodes-topo.NodesAddedMidFlight)
	}
	topo.MutationScore = topo.TotalSurgeryActions + topo.NodesAddedMidFlight + topo.NodesRemovedMidFlight
}

// BuildSwarmGraphRecord builds a SwarmGraphRecord from an already-loaded snapshot,
// board log, and blackboard log without mutating inputs. When sanitize is non-nil,
// status, kind, and action tokens are normalized through it.
func BuildSwarmGraphRecord(snap *SwarmSnapshot, board []model.BoardEntry, blackboard []model.BlackboardEntry, sanitize func(string) string) SwarmGraphRecord {
	rec := SwarmGraphRecord{
		TaskStatusCounts:  make(map[string]int),
		BoardKindCounts:   make(map[string]int),
		BoardActionCounts: make(map[string]int),
	}
	if snap != nil {
		rec.SwarmID = snap.SwarmID
		rec.Status = sanitizeMetricToken(snap.Status, sanitize)
		rec.CreatedAt = snap.CreatedAt
		rec.UpdatedAt = snap.UpdatedAt
		rec.MemberCount = len(snap.Members)
		rec.AccordCount = len(snap.Accords)
		if snap.Lineage != nil {
			rec.LineageDepth = snap.Lineage.Depth
			rec.ParentSwarmID = snap.Lineage.ParentSwarmID
		}
		if !snap.CreatedAt.IsZero() {
			end := snap.UpdatedAt
			if snap.Status == model.SwarmStatusPruned && snap.PrunedAt != nil && !snap.PrunedAt.IsZero() {
				end = *snap.PrunedAt
			}
			if end.After(snap.CreatedAt) {
				rec.WallClockMs = end.Sub(snap.CreatedAt).Milliseconds()
			}
		}
		for _, nt := range orderedNamedTasksFromSnapshot(snap) {
			rec.TaskStatusCounts[sanitizeMetricToken(strings.ToLower(strings.TrimSpace(nt.rec.Status)), sanitize)]++
		}
		rec.EffectiveStats = ComputeEffectiveTaskStats(snap)
	}
	rec.BoardEntryCount = len(board)
	rec.BlackboardCount = len(blackboard)
	for i := range board {
		e := &board[i]
		if strings.TrimSpace(e.Kind) != "" {
			rec.BoardKindCounts[sanitizeMetricToken(e.Kind, sanitize)]++
		}
		if strings.TrimSpace(e.Action) != "" {
			rec.BoardActionCounts[sanitizeMetricToken(e.Action, sanitize)]++
		}
	}
	rec.Topology = ComputeDAGTopology(snap, board)
	return rec
}

func computeIntPercentiles(vals []int) IntPercentiles {
	n := len(vals)
	if n == 0 {
		return IntPercentiles{}
	}
	if n <= 2048 {
		v64 := make([]int64, n)
		for i, v := range vals {
			v64[i] = int64(v)
		}
		if out, err := viewsw5.TryComputeIntPercentiles(v64); err == nil && out.Ok {
			return IntPercentiles{
				Count: int(out.Count),
				Min:   int(out.MinVal),
				P50:   int(out.P50),
				P90:   int(out.P90),
				P95:   int(out.P95),
				Max:   int(out.MaxVal),
				Sum:   out.Sum,
				Mean:  out.Mean,
			}
		}
	}
	sorted := slices.Clone(vals)
	slices.Sort(sorted)
	var sum int64
	for _, v := range sorted {
		sum += int64(v)
	}
	atPct := func(pct float64) int {
		idx := int(math.Ceil(pct*float64(n))) - 1
		return sorted[min(max(idx, 0), n-1)]
	}
	return IntPercentiles{
		Count: n,
		Min:   sorted[0],
		P50:   atPct(0.50),
		P90:   atPct(0.90),
		P95:   atPct(0.95),
		Max:   sorted[n-1],
		Sum:   sum,
		Mean:  float64(sum) / float64(n),
	}
}

func resolveLeaderboardTopN(topN []int) int {
	var hasArg bool
	var firstVal int64
	if len(topN) > 0 {
		hasArg = true
		firstVal = int64(topN[0])
	}
	if res, err := viewsw5.TryResolveLeaderboardTopN(hasArg, firstVal); err == nil {
		return int(res)
	}
	if len(topN) > 0 && topN[0] > 0 {
		return topN[0]
	}
	if len(topN) > 0 && topN[0] == 0 {
		return 0
	}
	return DefaultGraphLeaderboardTopN
}

func cloneSwarmGraphRecord(r SwarmGraphRecord) SwarmGraphRecord {
	cp := r
	cp.TaskStatusCounts = cloneIntMap(r.TaskStatusCounts)
	cp.BoardKindCounts = cloneIntMap(r.BoardKindCounts)
	cp.BoardActionCounts = cloneIntMap(r.BoardActionCounts)
	cp.Topology.LayerWidths = slices.Clone(r.Topology.LayerWidths)
	cp.Topology.SurgeryCounts = cloneIntMap(r.Topology.SurgeryCounts)
	cp.Topology.RemovedStatusCounts = cloneIntMap(r.Topology.RemovedStatusCounts)
	cp.EffectiveStats.TaskBuckets = slices.Clone(r.EffectiveStats.TaskBuckets)
	if r.EffectiveStats.AllTaskBuckets != nil {
		cp.EffectiveStats.AllTaskBuckets = make(map[string]string, len(r.EffectiveStats.AllTaskBuckets))
		for k, v := range r.EffectiveStats.AllTaskBuckets {
			cp.EffectiveStats.AllTaskBuckets[k] = v
		}
	}
	return cp
}

func cloneIntMap(m map[string]int) map[string]int {
	if m == nil {
		return nil
	}
	cp := make(map[string]int, len(m))
	for k, v := range m {
		cp[k] = v
	}
	return cp
}

func mergeIntMap(dst, src map[string]int) {
	for k, v := range src {
		dst[k] += v
	}
}

func topKRecords(records []SwarmGraphRecord, k int, less func(a, b SwarmGraphRecord) int) []SwarmGraphRecord {
	if k <= 0 || len(records) == 0 {
		return []SwarmGraphRecord{}
	}
	cp := make([]SwarmGraphRecord, len(records))
	for i := range records {
		cp[i] = cloneSwarmGraphRecord(records[i])
	}
	slices.SortStableFunc(cp, less)
	if len(cp) > k {
		cp = cp[:k]
	}
	return cp
}

// AggregateGraphMetrics aggregates per-swarm SwarmGraphRecord observations into
// percentiles (p50/p90/p95/max), depth histograms, top largest/deepest/most-mutated
// leaderboards, and global action/status/mutation totals. When sanitize is non-nil,
// status and backend tokens are normalized through it.
func AggregateGraphMetrics(records []SwarmGraphRecord, sanitize func(string) string, topN ...int) *GraphMetricsLeaderboard {
	k := resolveLeaderboardTopN(topN)
	lb := &GraphMetricsLeaderboard{
		ScannedAt:             time.Now().UTC(),
		SwarmCount:            len(records),
		DepthHistogram:        make(map[int]int),
		LineageDepthHistogram: make(map[int]int),
		TopLargest:            []SwarmGraphRecord{},
		TopDeepest:            []SwarmGraphRecord{},
		TopMostMutated:        []SwarmGraphRecord{},
		SwarmStatusCounts:     make(map[string]int),
		TaskStatusCounts:      make(map[string]int),
		BoardKindCounts:       make(map[string]int),
		BoardActionCounts:     make(map[string]int),
		SurgeryActionCounts:   make(map[string]int),
		RemovedStatusCounts:   make(map[string]int),
		BackendCounts:         make(map[string]int),
	}
	if len(records) == 0 {
		return lb
	}

	n := len(records)
	initNodes := make([]int, n)
	finalNodes := make([]int, n)
	dagDepths := make([]int, n)
	maxPathEdges := make([]int, n)
	dagEdges := make([]int, n)
	gateDepEdges := make([]int, n)
	ctxRefEdges := make([]int, n)
	maxWidths := make([]int, n)
	rootCounts := make([]int, n)
	leafCounts := make([]int, n)
	maxIn := make([]int, n)
	maxOut := make([]int, n)
	addedMid := make([]int, n)
	removedMid := make([]int, n)
	revWaves := make([]int, n)
	surgeryActs := make([]int, n)
	coordActs := make([]int, n)

	for i, r := range records {
		t := r.Topology
		initNodes[i] = t.InitialNodes
		finalNodes[i] = t.FinalNodes
		dagDepths[i] = t.DAGDepth
		maxPathEdges[i] = t.MaxPathEdges
		dagEdges[i] = t.DAGEdges
		gateDepEdges[i] = t.GateDepEdges
		ctxRefEdges[i] = t.ContextRefEdges
		maxWidths[i] = t.MaxWidth
		rootCounts[i] = t.RootCount
		leafCounts[i] = t.LeafCount
		maxIn[i] = t.MaxInDegree
		maxOut[i] = t.MaxOutDegree
		addedMid[i] = t.NodesAddedMidFlight
		removedMid[i] = t.NodesRemovedMidFlight
		revWaves[i] = t.PlanRevisionWaves
		surgeryActs[i] = t.TotalSurgeryActions
		coordActs[i] = t.CoordinatorMidRunActions

		lb.DepthHistogram[t.DAGDepth]++
		lb.LineageDepthHistogram[r.LineageDepth]++
		if r.Status != "" {
			lb.SwarmStatusCounts[sanitizeMetricToken(r.Status, sanitize)]++
		}
		if r.Backend != "" {
			lb.BackendCounts[sanitizeMetricToken(r.Backend, sanitize)]++
		}
		if t.HasCycle {
			lb.CycleSwarmCount++
		}
		mutated, mutErr := viewsw5.TryIsMutatedSwarm(
			int64(t.MutationScore),
			int64(t.TotalSurgeryActions),
			int64(t.NodesAddedMidFlight),
			int64(t.NodesRemovedMidFlight),
		)
		if mutErr == nil {
			if mutated {
				lb.MutatedSwarmCount++
			}
		} else if t.MutationScore > 0 || t.TotalSurgeryActions > 0 || t.NodesAddedMidFlight > 0 || t.NodesRemovedMidFlight > 0 {
			lb.MutatedSwarmCount++
		}

		lb.TotalInitialNodes += t.InitialNodes
		lb.TotalFinalNodes += t.FinalNodes
		lb.TotalDAGEdges += t.DAGEdges
		lb.TotalGateDepEdges += t.GateDepEdges
		lb.TotalContextRefEdges += t.ContextRefEdges
		lb.TotalNodesAddedMidFlight += t.NodesAddedMidFlight
		lb.TotalNodesRemovedMidFlight += t.NodesRemovedMidFlight
		lb.TotalPlanRevisionWaves += t.PlanRevisionWaves
		lb.TotalSurgeryActions += t.TotalSurgeryActions
		lb.TotalCoordinatorMidRunActions += t.CoordinatorMidRunActions
		lb.TotalBoardEntries += r.BoardEntryCount
		lb.TotalBlackboardEntries += r.BlackboardCount

		mergeIntMap(lb.TaskStatusCounts, r.TaskStatusCounts)
		mergeIntMap(lb.BoardKindCounts, r.BoardKindCounts)
		mergeIntMap(lb.BoardActionCounts, r.BoardActionCounts)
		mergeIntMap(lb.SurgeryActionCounts, t.SurgeryCounts)
		mergeIntMap(lb.RemovedStatusCounts, t.RemovedStatusCounts)
	}

	lb.Percentiles = GraphMetricsPercentiles{
		InitialNodes:             computeIntPercentiles(initNodes),
		FinalNodes:               computeIntPercentiles(finalNodes),
		DAGDepth:                 computeIntPercentiles(dagDepths),
		MaxPathEdges:             computeIntPercentiles(maxPathEdges),
		DAGEdges:                 computeIntPercentiles(dagEdges),
		GateDepEdges:             computeIntPercentiles(gateDepEdges),
		ContextRefEdges:          computeIntPercentiles(ctxRefEdges),
		MaxWidth:                 computeIntPercentiles(maxWidths),
		RootCount:                computeIntPercentiles(rootCounts),
		LeafCount:                computeIntPercentiles(leafCounts),
		MaxInDegree:              computeIntPercentiles(maxIn),
		MaxOutDegree:             computeIntPercentiles(maxOut),
		NodesAddedMidFlight:      computeIntPercentiles(addedMid),
		NodesRemovedMidFlight:    computeIntPercentiles(removedMid),
		PlanRevisionWaves:        computeIntPercentiles(revWaves),
		SurgeryActions:           computeIntPercentiles(surgeryActs),
		CoordinatorMidRunActions: computeIntPercentiles(coordActs),
	}

	if k <= 0 {
		return lb
	}
	if len(records) <= 512 {
		rankKeys := make([]viewsw5.SwarmRankKeyIn, len(records))
		canRankF5 := true
		for i, r := range records {
			if !canF5Str(r.SwarmID, 256) {
				canRankF5 = false
				break
			}
			rankKeys[i] = viewsw5.SwarmRankKeyIn{
				OrigIdx:                  int64(i),
				SwarmId:                  r.SwarmID,
				FinalNodes:               int64(r.Topology.FinalNodes),
				DagEdges:                 int64(r.Topology.DAGEdges),
				DagDepth:                 int64(r.Topology.DAGDepth),
				MaxPathEdges:             int64(r.Topology.MaxPathEdges),
				MutationScore:            int64(r.Topology.MutationScore),
				TotalSurgeryActions:      int64(r.Topology.TotalSurgeryActions),
				CoordinatorMidRunActions: int64(r.Topology.CoordinatorMidRunActions),
				PlanRevisionWaves:        int64(r.Topology.PlanRevisionWaves),
			}
		}
		if canRankF5 {
			idxsL, errL := viewsw5.TryTopKIndices(rankKeys, 0, int64(k))
			idxsD, errD := viewsw5.TryTopKIndices(rankKeys, 1, int64(k))
			idxsM, errM := viewsw5.TryTopKIndices(rankKeys, 2, int64(k))
			if errL == nil && errD == nil && errM == nil {
				cloneByIdx := func(idxs []int64) []SwarmGraphRecord {
					res := make([]SwarmGraphRecord, len(idxs))
					for i, idx := range idxs {
						res[i] = cloneSwarmGraphRecord(records[idx])
					}
					return res
				}
				lb.TopLargest = cloneByIdx(idxsL)
				lb.TopDeepest = cloneByIdx(idxsD)
				lb.TopMostMutated = cloneByIdx(idxsM)
				return lb
			}
		}
	}

	lb.TopLargest = topKRecords(records, k, func(a, b SwarmGraphRecord) int {
		return cmp.Or(
			cmp.Compare(b.Topology.FinalNodes, a.Topology.FinalNodes),
			cmp.Compare(b.Topology.DAGEdges, a.Topology.DAGEdges),
			cmp.Compare(b.Topology.DAGDepth, a.Topology.DAGDepth),
			cmp.Compare(a.SwarmID, b.SwarmID),
		)
	})
	lb.TopDeepest = topKRecords(records, k, func(a, b SwarmGraphRecord) int {
		return cmp.Or(
			cmp.Compare(b.Topology.DAGDepth, a.Topology.DAGDepth),
			cmp.Compare(b.Topology.MaxPathEdges, a.Topology.MaxPathEdges),
			cmp.Compare(b.Topology.FinalNodes, a.Topology.FinalNodes),
			cmp.Compare(a.SwarmID, b.SwarmID),
		)
	})
	lb.TopMostMutated = topKRecords(records, k, func(a, b SwarmGraphRecord) int {
		return cmp.Or(
			cmp.Compare(b.Topology.MutationScore, a.Topology.MutationScore),
			cmp.Compare(b.Topology.TotalSurgeryActions, a.Topology.TotalSurgeryActions),
			cmp.Compare(b.Topology.CoordinatorMidRunActions, a.Topology.CoordinatorMidRunActions),
			cmp.Compare(b.Topology.PlanRevisionWaves, a.Topology.PlanRevisionWaves),
			cmp.Compare(b.Topology.FinalNodes, a.Topology.FinalNodes),
			cmp.Compare(a.SwarmID, b.SwarmID),
		)
	})
	return lb
}
