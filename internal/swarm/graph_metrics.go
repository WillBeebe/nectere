package swarm

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	statebackend "github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DefaultGraphLeaderboardTopN bounds the top-K lists returned by AggregateGraphMetrics and ScanSwarmsGraphLeaderboard.
	DefaultGraphLeaderboardTopN = 10
	graphMetricsDBTimeout       = 15 * time.Second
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

// ComputeDAGTopology computes exact Kahn topological layers, edge counts (from
// pending_deps + pinned_deps, gate_deps, and context_refs), and mid-flight DAG
// mutation metrics from snap and board.
func ComputeDAGTopology(snap *SwarmSnapshot, board []BoardEntry) DAGTopology {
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
		if sn := sanitizeName(nt.name); sn != "" {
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
		if sn := sanitizeName(trimmed); sn != "" {
			if idx, ok := idxBySanitized[sn]; ok {
				return idx, true
			}
		}
		return 0, false
	}

	inDegree := make([]int, n)
	outDegree := make([]int, n)
	adj := make([][]int, n)

	for vIdx, nt := range tasks {
		rec := nt.rec
		seenUp := make(map[int]struct{}, len(rec.PendingDeps)+len(rec.PinnedDeps))
		addDep := func(uIdx int) {
			if _, dup := seenUp[uIdx]; dup {
				return
			}
			seenUp[uIdx] = struct{}{}
			adj[uIdx] = append(adj[uIdx], vIdx)
			inDegree[vIdx]++
			outDegree[uIdx]++
			topo.DAGEdges++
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

func sortBoardEntriesForMetrics(board []BoardEntry) []BoardEntry {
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
	slices.SortStableFunc(cp, func(a, b BoardEntry) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return cp
}

func parseCreatedTaskCount(e BoardEntry, snap *SwarmSnapshot) int {
	switch e.Action {
	case "task_created":
		return 1
	case "tasks_batch_created":
		if e.Meta != nil {
			if c, err := strconv.Atoi(strings.TrimSpace(e.Meta["count"])); err == nil && c > 0 {
				return c
			}
		}
		var parsed int
		if n, err := fmt.Sscanf(e.Text, "Batch declared %d ", &parsed); err == nil && n == 1 && parsed > 0 {
			return parsed
		}
		return 1
	case "task_split":
		if e.Meta != nil {
			if raw := strings.TrimSpace(e.Meta["superseded_by"]); raw != "" {
				cnt := 0
				for _, part := range strings.Split(raw, ",") {
					if strings.TrimSpace(part) != "" {
						cnt++
					}
				}
				if cnt > 0 {
					return cnt
				}
			}
		}
		if snap != nil && e.TaskName != "" {
			if parent := snap.Tasks[e.TaskName]; parent != nil && len(parent.SupersededBy) > 0 {
				return len(parent.SupersededBy)
			}
			cnt := 0
			for _, t := range snap.Tasks {
				if t != nil && t.SupersededFrom == e.TaskName {
					cnt++
				}
			}
			if cnt > 0 {
				return cnt
			}
		}
		return 0
	case "accord_binding_actuated":
		if e.Meta != nil && strings.TrimSpace(e.Meta["created_task"]) != "" {
			return 1
		}
		if strings.TrimSpace(e.TaskName) != "" && (e.Meta == nil || e.Meta["binding_kind"] != string(nex.BindingDisposition)) {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func isSurgeryBoardAction(action string) bool {
	switch action {
	case "task_skipped", "task_superseded", "task_cancelled", "task_split",
		"task_rewired", "task_updated", "task_held", "task_resumed",
		"swarm_paused", "swarm_resumed":
		return true
	default:
		return false
	}
}

func isCoordinatorBoardAuthor(author string, snap *SwarmSnapshot) bool {
	trimmed := strings.TrimSpace(author)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, RoleCoordinator) {
		return true
	}
	if snap != nil {
		if mem := snap.Members[trimmed]; mem != nil && mem.Role == RoleCoordinator {
			return true
		}
		for _, mem := range snap.Members {
			if mem != nil && mem.Role == RoleCoordinator && strings.EqualFold(mem.Name, trimmed) {
				return true
			}
		}
	}
	return false
}

func isManualCoordinatorMidRunEntry(e BoardEntry, snap *SwarmSnapshot) bool {
	if !isCoordinatorBoardAuthor(e.Author, snap) {
		return false
	}
	action := strings.ToLower(strings.TrimSpace(e.Action))
	kind := strings.ToLower(strings.TrimSpace(e.Kind))
	if kind == BoardKindSystem && action != "swarm_paused" && action != "swarm_resumed" {
		return false
	}
	switch {
	case action == "post" && (kind == "" || kind == BoardKindChat):
		return true
	case kind == BoardKindChat && action == "":
		return true
	case action == "task_created" || action == "tasks_batch_created":
		return true
	case isSurgeryBoardAction(action):
		return true
	default:
		return false
	}
}

func computeMidFlightTopology(topo *DAGTopology, snap *SwarmSnapshot, tasks []orderedNamedTask, board []BoardEntry) {
	entries := sortBoardEntriesForMetrics(board)

	firstClaimIdx := -1
	finalSettleIdx := len(entries)
	for i, e := range entries {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		if firstClaimIdx < 0 && act == "task_claimed" {
			firstClaimIdx = i
		}
		if act == "swarm_completed" || act == "swarm_cancelled" || act == "swarm_pruned" {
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
		switch act {
		case "task_created", "tasks_batch_created", "task_split", "task_rewired", "task_updated", "accord_binding_actuated":
			if act == "accord_binding_actuated" && parseCreatedTaskCount(normEntry, snap) == 0 {
				break
			}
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
			switch act {
			case "task_skipped":
				if tn := strings.TrimSpace(e.TaskName); tn != "" {
					removedTasksFromBoard[tn] = TaskStatusSkipped
				}
			case "task_cancelled":
				if tn := strings.TrimSpace(e.TaskName); tn != "" {
					removedTasksFromBoard[tn] = TaskStatusCancelled
				}
			case "task_superseded", "task_split":
				if tn := strings.TrimSpace(e.TaskName); tn != "" {
					removedTasksFromBoard[tn] = TaskStatusSuperseded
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
}

// BuildSwarmGraphRecord builds a SwarmGraphRecord from an already-loaded snapshot,
// board log, and blackboard log without mutating inputs.
func BuildSwarmGraphRecord(snap *SwarmSnapshot, board []BoardEntry, blackboard []BlackboardEntry) SwarmGraphRecord {
	rec := SwarmGraphRecord{
		TaskStatusCounts:  make(map[string]int),
		BoardKindCounts:   make(map[string]int),
		BoardActionCounts: make(map[string]int),
	}
	if snap != nil {
		rec.SwarmID = snap.SwarmID
		rec.Status = telemetry.SanitizeOrOther(snap.Status)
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
			if snap.Status == SwarmStatusPruned && snap.PrunedAt != nil && !snap.PrunedAt.IsZero() {
				end = *snap.PrunedAt
			}
			if end.After(snap.CreatedAt) {
				rec.WallClockMs = end.Sub(snap.CreatedAt).Milliseconds()
			}
		}
		for _, nt := range orderedNamedTasksFromSnapshot(snap) {
			rec.TaskStatusCounts[telemetry.SanitizeOrOther(strings.ToLower(strings.TrimSpace(nt.rec.Status)))]++
		}
		rec.EffectiveStats = ComputeEffectiveTaskStats(snap)
	}
	rec.BoardEntryCount = len(board)
	rec.BlackboardCount = len(blackboard)
	for i := range board {
		e := &board[i]
		if strings.TrimSpace(e.Kind) != "" {
			rec.BoardKindCounts[telemetry.SanitizeOrOther(e.Kind)]++
		}
		if strings.TrimSpace(e.Action) != "" {
			rec.BoardActionCounts[telemetry.SanitizeOrOther(e.Action)]++
		}
	}
	rec.Topology = ComputeDAGTopology(snap, board)
	return rec
}

func sqliteTableExistsTx(ctx context.Context, tx *sql.Tx, table string) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check table %q: %w", table, err)
	}
	return true, nil
}

func detectMetricSQLDriver(candidates []string) string {
	registered := sql.Drivers()
	for _, want := range candidates {
		if slices.Contains(registered, want) {
			return want
		}
	}
	return ""
}

func execMetricReadTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func iterMetricRows(ctx context.Context, tx *sql.Tx, query string, args []any, fn func(*sql.Rows) error) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func metricTableColumnsTx(ctx context.Context, tx *sql.Tx, table string) (map[string]bool, error) {
	cols := make(map[string]bool)
	err := iterMetricRows(ctx, tx, fmt.Sprintf("PRAGMA table_info(%s)", table), nil, func(rows *sql.Rows) error {
		var cid int
		var name, typ string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return err
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
		return nil
	})
	return cols, err
}

func loadMetricJSONMapTx[T any](ctx context.Context, tx *sql.Tx, query, swarmID, label string, dst map[string]*T, keyOf func(*T, string) string) error {
	return iterMetricRows(ctx, tx, query, []any{swarmID}, func(rows *sql.Rows) error {
		var key string
		var raw []byte
		if err := rows.Scan(&key, &raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("unmarshal %s %q: %w", label, key, err)
		}
		dst[keyOf(&item, key)] = &item
		return nil
	})
}

func queryMetricJSONList[T any](ctx context.Context, tx *sql.Tx, query string, args []any, label string) ([]T, error) {
	var out []T
	err := iterMetricRows(ctx, tx, query, args, func(rows *sql.Rows) error {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("unmarshal %s: %w", label, err)
		}
		out = append(out, item)
		return nil
	})
	return out, err
}

func statMetricArtifact(swarmDir, name string, expectDir bool) (bool, error) {
	info, err := os.Stat(filepath.Join(swarmDir, name))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if expectDir {
		return info.IsDir(), nil
	}
	return !info.IsDir() && info.Size() > 0, nil
}

func openSQLiteReadOnlyForMetrics(dbPath string) (*sql.DB, error) {
	readDSN, err := statebackend.SQLiteColdReadURI(dbPath)
	if err != nil {
		return nil, err
	}
	driver := cmp.Or(detectMetricSQLDriver([]string{"sqlite", "sqlite3", "sqlite_wal"}), "sqlite")
	db, err := sql.Open(driver, readDSN)
	if err != nil {
		return nil, fmt.Errorf("open sqlite read-only %q (driver %q): %w", dbPath, driver, err)
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func loadSwarmFromSQLiteDB(ctx context.Context, rdb *sql.DB, swarmID string, allowSoleFallback bool) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, error) {
	if rdb == nil {
		return nil, nil, nil, errors.New("loadSwarmFromSQLiteDB: nil *sql.DB")
	}
	var (
		snap       SwarmSnapshot
		board      []BoardEntry
		blackboard []BlackboardEntry
	)
	err := execMetricReadTx(ctx, rdb, func(tx *sql.Tx) error {
		hasMeta, err := sqliteTableExistsTx(ctx, tx, "swarm_meta")
		if err != nil {
			return err
		}
		if !hasMeta {
			return os.ErrNotExist
		}

		targetID := swarmID
		var status, updatedAtStr string
		var boardSeq int64
		var metaJSON []byte
		err = tx.QueryRowContext(ctx, `SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?`, targetID).
			Scan(&status, &boardSeq, &updatedAtStr, &metaJSON)
		if errors.Is(err, sql.ErrNoRows) && allowSoleFallback {
			var foundIDs []string
			type metaRow struct {
				id, status, updatedAt string
				boardSeq              int64
				raw                   []byte
			}
			var sole metaRow
			qErr := iterMetricRows(ctx, tx, `SELECT swarm_id, status, board_seq, updated_at, meta_json FROM swarm_meta LIMIT 2`, nil, func(rows *sql.Rows) error {
				var r metaRow
				if sErr := rows.Scan(&r.id, &r.status, &r.boardSeq, &r.updatedAt, &r.raw); sErr != nil {
					return sErr
				}
				foundIDs = append(foundIDs, r.id)
				if len(foundIDs) == 1 {
					sole = r
				}
				return nil
			})
			if qErr == nil && len(foundIDs) == 1 {
				targetID, status, boardSeq, updatedAtStr, metaJSON = sole.id, sole.status, sole.boardSeq, sole.updatedAt, sole.raw
				err = nil
			}
		}
		if errors.Is(err, sql.ErrNoRows) {
			return os.ErrNotExist
		}
		if err != nil {
			return fmt.Errorf("query swarm_meta for %q: %w", swarmID, err)
		}
		if err := json.Unmarshal(metaJSON, &snap); err != nil {
			return fmt.Errorf("unmarshal swarm_meta for %q: %w", targetID, err)
		}
		snap.SwarmID = cmp.Or(strings.TrimSpace(targetID), snap.SwarmID)
		snap.Status = status
		snap.BoardSeq = uint64(max(int64(0), boardSeq))
		if ts, pErr := time.Parse(time.RFC3339Nano, updatedAtStr); pErr == nil {
			snap.UpdatedAt = ts
		}
		normalizeLoadedSnapshot(&snap)

		if hasMembers, err := sqliteTableExistsTx(ctx, tx, "swarm_members"); err != nil {
			return err
		} else if hasMembers {
			cols, cErr := metricTableColumnsTx(ctx, tx, "swarm_members")
			if cErr != nil {
				return cErr
			}
			hasForkCols := cols["fork_source_conv_id"] && cols["fork_root_conv_id"]
			colsSQL := "name, last_read_seq, last_seen_seq, member_json"
			if hasForkCols {
				colsSQL += ", fork_source_conv_id, fork_root_conv_id"
			}
			if err := iterMetricRows(ctx, tx, "SELECT "+colsSQL+" FROM swarm_members WHERE swarm_id = ?", []any{targetID}, func(rows *sql.Rows) error {
				var name, forkSrc, forkRoot string
				var lastRead, lastSeen int64
				var raw []byte
				dest := []any{&name, &lastRead, &lastSeen, &raw}
				if hasForkCols {
					dest = append(dest, &forkSrc, &forkRoot)
				}
				if err := rows.Scan(dest...); err != nil {
					return fmt.Errorf("scan swarm_members: %w", err)
				}
				var mem MemberRecord
				if err := json.Unmarshal(raw, &mem); err != nil {
					return fmt.Errorf("unmarshal member %q: %w", name, err)
				}
				mem.Name = cmp.Or(mem.Name, name)
				if lastRead >= 0 {
					mem.LastReadSeq = uint64(lastRead)
				}
				if lastSeen >= 0 {
					mem.LastSeenPromptSeq = uint64(lastSeen)
				}
				mem.ForkSourceConvID = cmp.Or(strings.TrimSpace(forkSrc), mem.ForkSourceConvID)
				mem.ForkRootConvID = cmp.Or(strings.TrimSpace(forkRoot), mem.ForkRootConvID)
				snap.Members[mem.Name] = &mem
				return nil
			}); err != nil {
				return err
			}
		}

		if hasTasks, err := sqliteTableExistsTx(ctx, tx, "swarm_tasks"); err != nil {
			return err
		} else if hasTasks {
			if err := loadMetricJSONMapTx(ctx, tx, `SELECT name, task_json FROM swarm_tasks WHERE swarm_id = ?`, targetID, "swarm_tasks", snap.Tasks, func(tr *TaskRecord, k string) string {
				tr.Name = cmp.Or(tr.Name, k)
				return tr.Name
			}); err != nil {
				return err
			}
		}

		if hasAccords, err := sqliteTableExistsTx(ctx, tx, "swarm_accords"); err != nil {
			return err
		} else if hasAccords {
			if err := loadMetricJSONMapTx(ctx, tx, `SELECT gate_id, accord_json FROM swarm_accords WHERE swarm_id = ?`, targetID, "swarm_accords", snap.Accords, func(ac *AccordRecord, k string) string {
				ac.GateID = cmp.Or(ac.GateID, k)
				return ac.GateID
			}); err != nil {
				return err
			}
		}

		if hasBoard, err := sqliteTableExistsTx(ctx, tx, "board_entries"); err != nil {
			return err
		} else if hasBoard {
			if board, err = queryMetricJSONList[BoardEntry](ctx, tx, `SELECT entry_json FROM board_entries WHERE swarm_id = ? ORDER BY seq ASC`, []any{targetID}, "board_entries"); err != nil {
				return err
			}
		}

		if hasBB, err := sqliteTableExistsTx(ctx, tx, "blackboard_entries"); err != nil {
			return err
		} else if hasBB {
			if blackboard, err = queryMetricJSONList[BlackboardEntry](ctx, tx, `SELECT entry_json FROM blackboard_entries WHERE swarm_id = ? ORDER BY seq ASC`, []any{targetID}, "blackboard_entries"); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return &snap, board, blackboard, nil
}

func loadPersistedFlatFileDir(swarmDir string) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, error) {
	ff := newFlatFileStateStore(swarmDir)
	snap, err := ff.LoadSnapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	if snap == nil || strings.TrimSpace(snap.SwarmID) == "" {
		return nil, nil, nil, fmt.Errorf("empty swarm_id in %s", filepath.Join(swarmDir, "state.json"))
	}
	board, err := ff.QueryBoard(BoardPageQuery{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load board.jsonl in %q: %w", swarmDir, err)
	}
	blackboard, err := ff.LoadBlackboard(snap.SwarmID)
	if err != nil {
		return nil, nil, nil, err
	}
	return snap, board, blackboard, nil
}

func resolvePersistedSQLiteTarget(swarmDir string) (dbPath, swarmID string, allowSoleFallback bool, err error) {
	cleanDir := filepath.Clean(swarmDir)
	swarmID = filepath.Base(cleanDir)
	hasDirectDB, err := statMetricArtifact(cleanDir, "nexum.db", false)
	if err != nil {
		return "", "", false, err
	}
	if hasDirectDB {
		return filepath.Join(cleanDir, "nexum.db"), swarmID, true, nil
	}
	owner, err := readDBOwnerMarker(cleanDir)
	if err != nil {
		return "", "", false, err
	}
	if owner == "" {
		return "", swarmID, false, nil
	}
	ownerDB := filepath.Join(filepath.Dir(cleanDir), owner, "nexum.db")
	info, statErr := os.Stat(ownerDB)
	if statErr != nil {
		return "", swarmID, false, fmt.Errorf("stat owner sqlite db %q for %q: %w", ownerDB, cleanDir, statErr)
	}
	if info.IsDir() || info.Size() == 0 {
		return "", swarmID, false, fmt.Errorf("invalid owner sqlite db %q for %q", ownerDB, cleanDir)
	}
	return ownerDB, swarmID, false, nil
}

func loadPersistedSwarmDirWithBackend(swarmDir string) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, string, error) {
	swarmDir = strings.TrimSpace(swarmDir)
	if swarmDir == "" {
		return nil, nil, nil, "", errors.New("LoadPersistedSwarmDir: empty swarmDir")
	}
	info, err := os.Stat(swarmDir)
	if err != nil {
		return nil, nil, nil, "", fmt.Errorf("stat swarm dir %q: %w", swarmDir, err)
	}
	if !info.IsDir() {
		return nil, nil, nil, "", fmt.Errorf("swarm path %q is not a directory", swarmDir)
	}

	mode, err := resolveSwarmBackendMode(swarmDir, StoreBackendLocal)
	if err != nil {
		return nil, nil, nil, "", err
	}
	if mode == StoreBackendSQLite {
		dbPath, swarmID, allowSole, rErr := resolvePersistedSQLiteTarget(swarmDir)
		if rErr != nil {
			return nil, nil, nil, "", rErr
		}
		if dbPath != "" {
			rdb, oErr := openSQLiteReadOnlyForMetrics(dbPath)
			if oErr != nil {
				return nil, nil, nil, "", oErr
			}
			ctx, cancel := context.WithTimeout(context.Background(), graphMetricsDBTimeout)
			snap, board, bb, lErr := loadSwarmFromSQLiteDB(ctx, rdb, swarmID, allowSole)
			cancel()
			statebackend.ShrinkSQLiteMemory(rdb)
			_ = rdb.Close()
			if lErr == nil {
				return snap, board, bb, StoreBackendSQLite, nil
			}
			if !errors.Is(lErr, os.ErrNotExist) {
				return nil, nil, nil, "", lErr
			}
			// Fallback to flat-file state.json if nexum.db had no swarm_meta row.
			if _, sErr := os.Stat(filepath.Join(swarmDir, "state.json")); sErr != nil {
				return nil, nil, nil, "", lErr
			}
		}
	}

	snap, board, bb, err := loadPersistedFlatFileDir(swarmDir)
	if err != nil {
		return nil, nil, nil, "", err
	}
	return snap, board, bb, StoreBackendLocal, nil
}

// LoadPersistedSwarmDir loads a persisted swarm directory from either SQLite
// nexum.db (read-only ?mode=ro, including .db_owner tree children) or legacy
// state.json + board.jsonl (+ optional blackboard.jsonl).
func LoadPersistedSwarmDir(swarmDir string) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, error) {
	snap, board, bb, _, err := loadPersistedSwarmDirWithBackend(swarmDir)
	return snap, board, bb, err
}

func computeIntPercentiles(vals []int) IntPercentiles {
	n := len(vals)
	if n == 0 {
		return IntPercentiles{}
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
// leaderboards, and global action/status/mutation totals.
func AggregateGraphMetrics(records []SwarmGraphRecord, topN ...int) *GraphMetricsLeaderboard {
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
			lb.SwarmStatusCounts[telemetry.SanitizeOrOther(r.Status)]++
		}
		if r.Backend != "" {
			lb.BackendCounts[telemetry.SanitizeOrOther(r.Backend)]++
		}
		if t.HasCycle {
			lb.CycleSwarmCount++
		}
		if t.MutationScore > 0 || t.TotalSurgeryActions > 0 || t.NodesAddedMidFlight > 0 || t.NodesRemovedMidFlight > 0 {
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

func hasAnySwarmMarker(dir string) bool {
	for _, name := range []string{"nexum.db", ".db_owner", "state.json", "nexum"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			return true
		}
	}
	return false
}

// ScanSwarmsGraphLeaderboard scans swarmsDir for persisted SQLite and legacy
// flat-file swarm directories and returns an aggregated GraphMetricsLeaderboard.
func ScanSwarmsGraphLeaderboard(swarmsDir string, topN ...int) (*GraphMetricsLeaderboard, error) {
	swarmsDir = strings.TrimSpace(swarmsDir)
	if swarmsDir == "" {
		return nil, errors.New("ScanSwarmsGraphLeaderboard: empty swarmsDir")
	}
	entries, err := os.ReadDir(swarmsDir)
	if err != nil {
		return nil, fmt.Errorf("read swarms dir %q: %w", swarmsDir, err)
	}

	type scanItem struct {
		dirName   string
		dir       string
		swarmID   string
		allowSole bool
	}
	dbGroups := make(map[string][]scanItem)
	var dbOrder []string
	var directDirs []string
	var scanErrs []SwarmScanError
	skipped := 0

	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || name == "archive" || strings.HasPrefix(name, ".") {
			continue
		}
		dir := filepath.Join(swarmsDir, name)
		if !hasAnySwarmMarker(dir) {
			skipped++
			continue
		}
		mode, mErr := resolveSwarmBackendMode(dir, StoreBackendLocal)
		if mErr != nil {
			skipped++
			scanErrs = append(scanErrs, SwarmScanError{SwarmID: name, Error: mErr.Error()})
			continue
		}
		if mode == StoreBackendSQLite {
			dbPath, sid, allowSole, rErr := resolvePersistedSQLiteTarget(dir)
			if rErr != nil {
				skipped++
				scanErrs = append(scanErrs, SwarmScanError{SwarmID: name, Error: rErr.Error()})
				continue
			}
			if dbPath != "" {
				if _, exists := dbGroups[dbPath]; !exists {
					dbOrder = append(dbOrder, dbPath)
				}
				dbGroups[dbPath] = append(dbGroups[dbPath], scanItem{
					dirName:   name,
					dir:       dir,
					swarmID:   sid,
					allowSole: allowSole,
				})
				continue
			}
		}
		directDirs = append(directDirs, name)
	}

	var records []SwarmGraphRecord
	for _, dbPath := range dbOrder {
		items := dbGroups[dbPath]
		rdb, oErr := openSQLiteReadOnlyForMetrics(dbPath)
		if oErr != nil {
			for _, it := range items {
				skipped++
				scanErrs = append(scanErrs, SwarmScanError{SwarmID: it.dirName, Error: oErr.Error()})
			}
			continue
		}
		for _, it := range items {
			ctx, cancel := context.WithTimeout(context.Background(), graphMetricsDBTimeout)
			snap, board, bb, lErr := loadSwarmFromSQLiteDB(ctx, rdb, it.swarmID, it.allowSole)
			cancel()
			backend := StoreBackendSQLite
			if lErr != nil && errors.Is(lErr, os.ErrNotExist) {
				if _, sErr := os.Stat(filepath.Join(it.dir, "state.json")); sErr == nil {
					snap, board, bb, lErr = loadPersistedFlatFileDir(it.dir)
					backend = StoreBackendLocal
				}
			}
			if lErr != nil {
				skipped++
				scanErrs = append(scanErrs, SwarmScanError{SwarmID: it.dirName, Error: lErr.Error()})
				continue
			}
			rec := BuildSwarmGraphRecord(snap, board, bb)
			rec.Backend = backend
			records = append(records, rec)
		}
		statebackend.ShrinkSQLiteMemory(rdb)
		_ = rdb.Close()
	}

	for _, name := range directDirs {
		dir := filepath.Join(swarmsDir, name)
		snap, board, bb, backend, lErr := loadPersistedSwarmDirWithBackend(dir)
		if lErr != nil {
			skipped++
			scanErrs = append(scanErrs, SwarmScanError{SwarmID: name, Error: lErr.Error()})
			continue
		}
		rec := BuildSwarmGraphRecord(snap, board, bb)
		rec.Backend = backend
		records = append(records, rec)
	}

	lb := AggregateGraphMetrics(records, topN...)
	lb.SwarmsDir = swarmsDir
	lb.SkippedCount = skipped
	lb.ScanErrors = scanErrs
	return lb, nil
}
