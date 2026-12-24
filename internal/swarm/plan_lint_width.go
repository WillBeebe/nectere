package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	EnvPlanLintMinWidth                   = "NECTERE_PLAN_LINT_MIN_WIDTH"
	DefaultPlanLintMinWidth               = 2
	DefaultPlanLintCutVertexMinDownstream = 3
)

// DAGBottleneck describes a detected non-terminal cut-vertex or narrow-waist task.
type DAGBottleneck struct {
	TaskName         string
	SplitAdvisory    string
	DirectDependents []string
	Layer            int
	DownstreamCount  int
	IsArticulation   bool
	IsHeavy          bool
}

// SplitProposalChild describes one recommended disjoint child shard in a SplitProposal.
type SplitProposalChild struct {
	ChildTaskName      string   `json:"child_task_name"`
	InputPinDigest     string   `json:"input_pin_digest"`
	WritePaths         []string `json:"write_paths,omitempty"`
	IsolatedOutputSlot string   `json:"isolated_output_slot"`
	AcceptanceCriteria string   `json:"acceptance_criteria"`
}

// SplitProposal captures a structured, actionable task decomposition proposal
// combining DAG parallelism deficits, scope/complexity signals, bottleneck checks,
// and Phase 3 task difficulty predictions.
type SplitProposal struct {
	// Pointer-containing fields first so GC skips scalar tail.
	ParentTaskName string               `json:"parent_task_name"`
	JoinTaskName   string               `json:"join_task_name"`
	Reason         string               `json:"reason"`
	Signals        []string             `json:"signals,omitempty"`
	DifficultyTier string               `json:"difficulty_tier,omitempty"`
	Children       []SplitProposalChild `json:"children,omitempty"`

	// Pointer-free scalar tail.
	DifficultyScore       float64 `json:"difficulty_score,omitempty"`
	SplitProb             float64 `json:"split_prob,omitempty"`
	ParallelDeficit       int     `json:"parallel_deficit"`
	OwnedPathsCount       int     `json:"owned_paths_count"`
	DistinctSubpackages   int     `json:"distinct_subpackages"`
	DownstreamCount       int     `json:"downstream_count,omitempty"`
	EstimatedChildren     int     `json:"estimated_children"`
	IsBottleneck          bool    `json:"is_bottleneck,omitempty"`
	DifficultySplitSignal bool    `json:"difficulty_split_signal,omitempty"`
	ScopeBroadSignal      bool    `json:"scope_broad_signal,omitempty"`
	SubpackageSignal      bool    `json:"subpackage_signal,omitempty"`
	FariComplexitySignal  bool    `json:"fari_complexity_signal,omitempty"`
}

// ToContractSplitSpec converts p into a validated Revision 5 SplitSpec anchored
// at planHead and joined under joinOwner.
func (p SplitProposal) ToContractSplitSpec(planHead, joinOwner string) (contract.SplitSpec, bool) {
	if strings.TrimSpace(p.ParentTaskName) == "" || strings.TrimSpace(p.JoinTaskName) == "" || len(p.Children) < 2 {
		return contract.SplitSpec{}, false
	}
	head := strings.TrimSpace(planHead)
	if head == "" {
		head = "plan-head"
	}
	owner := strings.TrimSpace(joinOwner)
	if owner == "" {
		owner = RoleCoordinator
	}
	children := make([]contract.SplitChildSpec, len(p.Children))
	for i, ch := range p.Children {
		children[i] = contract.SplitChildSpec{
			ChildTaskName:      ch.ChildTaskName,
			InputPinDigest:     ch.InputPinDigest,
			WritePaths:         slices.Clone(ch.WritePaths),
			IsolatedOutputSlot: ch.IsolatedOutputSlot,
			AcceptanceCriteria: ch.AcceptanceCriteria,
		}
	}
	spec := contract.SplitSpec{
		ParentTaskName:        p.ParentTaskName,
		ParentPlanHead:        head,
		Children:              children,
		JoinTaskName:          p.JoinTaskName,
		JoinOwner:             owner,
		ReviewPolicyPreserved: true,
	}
	if spec.Validate() != nil {
		return contract.SplitSpec{}, false
	}
	return spec, true
}

// ToSplitCandidateHint projects p into a compact TurnLoop SplitCandidateHint.
func (p SplitProposal) ToSplitCandidateHint() contract.SplitCandidateHint {
	h := sha256.New()
	_, _ = h.Write([]byte(p.ParentTaskName))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(p.JoinTaskName))
	for _, ch := range p.Children {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(ch.ChildTaskName))
		for _, wp := range ch.WritePaths {
			_, _ = h.Write([]byte{0})
			_, _ = h.Write([]byte(wp))
		}
	}
	return contract.SplitCandidateHint{
		CandidateID:               p.ParentTaskName,
		ScopeDigest:               hex.EncodeToString(h.Sum(nil)),
		EstimatedChildren:         max(2, len(p.Children)),
		SharedMutableOutput:       false,
		HasIsolatedOutputsAndJoin: len(p.Children) >= 2 && p.JoinTaskName != "",
	}
}

// DAGWidthLintResult captures deterministic DAG layer-width, cut-vertex, and
// greedy compute-utilization analysis.
type DAGWidthLintResult struct {
	Warnings          []string
	WidthSummary      string
	SplitAdvisories   string
	LayerWidths       []int
	NonTerminalLayers []int
	NarrowLayers      []int
	Bottlenecks       []DAGBottleneck
	SplitProposals    []SplitProposal
	MinWidth          int
	AvailableCompute  int
	TargetParallelism int
	MaxLayerWidth     int
	ParallelDeficit   int
	HasCycle          bool
}

func swarmClampUTF8(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "!")
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func swarmFiniteFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

// PlanLintMinWidth resolves the configured non-terminal DAG minimum layer width.
func PlanLintMinWidth() int {
	raw := strings.TrimSpace(os.Getenv(EnvPlanLintMinWidth))
	v, err := strconv.Atoi(raw)
	if out, ferr := hostw5.TryAppResolvePlanLintMinWidth(raw == "", err == nil, int64(v), int64(DefaultPlanLintMinWidth)); ferr == nil {
		return int(out)
	}
	if raw == "" || err != nil {
		return DefaultPlanLintMinWidth
	}
	return v
}

// AnalyzeDAGWidthAndBottlenecks deterministically inspects the post-batch task DAG.
func AnalyzeDAGWidthAndBottlenecks(bctx jevBatchContext, tasks []jevTaskCreateItem) DAGWidthLintResult {
	return AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, tasks, DAGComputeBudget{})
}

// AnalyzeDAGWidthAndBottlenecksWithCompute evaluates DAG layering, downstream funneling,
// articulation points, and narrow-layer advisories via Fari 5 CSR primitives.
func AnalyzeDAGWidthAndBottlenecksWithCompute(bctx jevBatchContext, tasks []jevTaskCreateItem, budget DAGComputeBudget) DAGWidthLintResult {
	minWidth := PlanLintMinWidth()
	res := DAGWidthLintResult{MinWidth: minWidth, AvailableCompute: budget.TotalAvailable, TargetParallelism: budget.TargetParallelism}
	metaByName := make(map[string]jevTaskCreateItem, len(tasks))
	taskInfoByName := make(map[string]F5PlanTaskIn, len(tasks)+len(bctx.existingActive))
	nodeSet := make(map[string]struct{}, len(tasks)+len(bctx.existingActive))
	for _, t := range tasks {
		if t.name == "" {
			continue
		}
		metaByName[t.name] = t
		nodeSet[t.name] = struct{}{}
		tierLow := strings.ToLower(strings.TrimSpace(nonEmpty(t.explicitCostTier, t.suggestedCostTier)))
		taskInfoByName[t.name] = F5PlanTaskIn{
			IsMeta:          true,
			ReadOnly:        t.readOnly,
			HeavyCompute:    t.heavyCompute,
			TierLow:         swarmClampUTF8(tierLow, 32),
			OwnedPathsCount: int64(len(t.ownedPaths)),
			MetaTextLow:     swarmClampUTF8(strings.ToLower(t.purpose+" "+t.acceptance), 512),
		}
	}
	for _, ex := range bctx.existingActive {
		if ex.name == "" {
			continue
		}
		nodeSet[ex.name] = struct{}{}
		if _, dup := taskInfoByName[ex.name]; !dup {
			taskInfoByName[ex.name] = F5PlanTaskIn{IsExisting: true, ExistingOwnedPaths: int64(len(ex.ownedPaths))}
		}
	}
	for dst, srcs := range bctx.allDeps {
		if dst == "" {
			continue
		}
		nodeSet[dst] = struct{}{}
		for _, src := range srcs {
			if src != "" {
				nodeSet[src] = struct{}{}
			}
		}
	}
	if len(nodeSet) == 0 {
		return res
	}
	names := make([]string, 0, len(nodeSet))
	for n := range nodeSet {
		names = append(names, n)
	}
	slices.Sort(names)
	numNodes := len(names)
	idxByName := make(map[string]int, numNodes)
	for i, n := range names {
		idxByName[n] = i
	}
	adj := make([][]int, numNodes)
	undir := make([][]int, numNodes)
	inDeg := make([]int64, numNodes)
	edgeCount := 0
	for dst, srcs := range bctx.allDeps {
		v, okV := idxByName[dst]
		if !okV {
			continue
		}
		seen := make(map[int]struct{}, len(srcs))
		for _, src := range srcs {
			u, okU := idxByName[src]
			if !okU || u == v {
				continue
			}
			if _, dup := seen[u]; dup {
				continue
			}
			seen[u] = struct{}{}
			adj[u] = append(adj[u], v)
			inDeg[v]++
			edgeCount++
		}
	}
	for u := range adj {
		slices.Sort(adj[u])
		for _, v := range adj[u] {
			if !slices.Contains(undir[u], v) {
				undir[u] = append(undir[u], v)
			}
			if !slices.Contains(undir[v], u) {
				undir[v] = append(undir[v], u)
			}
		}
	}

	var nodeLayers, layerWidths []int
	var layerNonTerm []bool
	var outStart, outDst, undirStart, undirDst []int64
	useFari := numNodes <= 256 && edgeCount <= 1024
	if useFari {
		outStart, outDst = buildInt64CSR(adj)
		undirStart, undirDst = buildInt64CSR(undir)
		if lout, err := TryAppPlanLintLayers(int64(numNodes), outStart, outDst, inDeg, int64(budget.TargetParallelism)); err == nil {
			res.HasCycle = lout.HasCycle
			res.MaxLayerWidth = int(lout.MaxLayerWidth)
			res.ParallelDeficit = int(lout.ParallelDeficit)
			if res.HasCycle || len(lout.LayerWidths) == 0 {
				return res
			}
			nodeLayers = i64sToInts(lout.NodeLayers)
			layerWidths = i64sToInts(lout.LayerWidths)
			layerNonTerm = lout.LayerNonTerminal
		} else {
			useFari = false
		}
	}
	if !useFari {
		nodeLayers, layerWidths, layerNonTerm, res.HasCycle = computePlanLayersFallback(numNodes, adj, inDeg)
		if res.HasCycle || len(layerWidths) == 0 {
			return res
		}
		for _, w := range layerWidths {
			res.MaxLayerWidth = max(res.MaxLayerWidth, w)
		}
		res.ParallelDeficit = max(0, budget.TargetParallelism-res.MaxLayerWidth)
	}
	res.LayerWidths = layerWidths

	bottleneckSet := make(map[string]bool)
	var splitAdvisories []string
	for u, taskName := range names {
		if len(adj[u]) == 0 {
			continue
		}
		ti := taskInfoByName[taskName]
		lv := nodeLayers[u]
		var ev F5PlanNodeEvalOut
		if useFari {
			if out, err := TryAppPlanLintEvalNode(int64(numNodes), int64(u), int64(layerWidths[lv]), int64(len(adj[u])), ti, outStart, outDst, undirStart, undirDst); err == nil {
				ev = out
			} else {
				ev = evalPlanNodeFallback(numNodes, u, layerWidths[lv], len(adj[u]), ti, adj, undir)
			}
		} else {
			ev = evalPlanNodeFallback(numNodes, u, layerWidths[lv], len(adj[u]), ti, adj, undir)
		}
		if !ev.IsBottleneck {
			continue
		}
		dirDeps := make([]string, len(adj[u]))
		for j, v := range adj[u] {
			dirDeps[j] = names[v]
		}
		meta, hasMeta := metaByName[taskName]
		advisory := buildBottleneckSplitAdvisory(taskName, meta, hasMeta, int(ev.DownstreamCount), dirDeps)
		res.Bottlenecks = append(res.Bottlenecks, DAGBottleneck{
			TaskName:         taskName,
			SplitAdvisory:    advisory,
			DirectDependents: dirDeps,
			Layer:            lv,
			DownstreamCount:  int(ev.DownstreamCount),
			IsArticulation:   ev.IsArticulation,
			IsHeavy:          ev.IsHeavy,
		})
		bottleneckSet[taskName] = true
		splitAdvisories = append(splitAdvisories, advisory)
		res.Warnings = append(res.Warnings, advisory)
	}

	layerNodes := make([][]string, len(layerWidths))
	for i, lv := range nodeLayers {
		layerNodes[lv] = append(layerNodes[lv], names[i])
	}
	var nonTermSummaries []string
	for li, w := range layerWidths {
		if !layerNonTerm[li] {
			continue
		}
		res.NonTerminalLayers = append(res.NonTerminalLayers, li)
		nonTermSummaries = append(nonTermSummaries, fmt.Sprintf("L%d=%d", li, w))
		if minWidth > 1 && w < minWidth {
			res.NarrowLayers = append(res.NarrowLayers, li)
			advisory := buildNarrowLayerAdvisory(li, w, minWidth, layerNodes[li], metaByName, bottleneckSet)
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"non-terminal DAG layer %d (%s) width %d < min_width=%d; %s",
				li, strings.Join(layerNodes[li], ","), w, minWidth, advisory,
			))
			splitAdvisories = append(splitAdvisories, advisory)
		}
	}

	if res.TargetParallelism > 0 && res.ParallelDeficit > 0 {
		splitAdvisories = append(splitAdvisories, fmt.Sprintf(
			"greedy compute target %d parallel tasks (half of %d available slots) exceeds DAG max width %d (deficit=%d); decompose coarse tasks into independent parallel tracks and keep depends_on to true data edges",
			res.TargetParallelism, res.AvailableCompute, res.MaxLayerWidth, res.ParallelDeficit,
		))
	}
	if len(nonTermSummaries) > 0 || len(res.Bottlenecks) > 0 || res.TargetParallelism > 0 {
		parts := []string{fmt.Sprintf("min_width=%d", minWidth)}
		if res.TargetParallelism > 0 {
			parts = append(parts, fmt.Sprintf("target_parallelism=%d/%d", res.TargetParallelism, res.AvailableCompute))
		}
		parts = append(parts, fmt.Sprintf("max_width=%d", res.MaxLayerWidth), fmt.Sprintf("layers=%s", formatIntWidths(res.LayerWidths)))
		if len(nonTermSummaries) > 0 {
			parts = append(parts, "non_terminal="+strings.Join(nonTermSummaries, ","))
		}
		if len(res.Bottlenecks) > 0 {
			bParts := make([]string, 0, len(res.Bottlenecks))
			for _, b := range res.Bottlenecks {
				bParts = append(bParts, fmt.Sprintf("%s(down=%d)", b.TaskName, b.DownstreamCount))
			}
			parts = append(parts, "bottlenecks="+strings.Join(bParts, ","))
		}
		res.WidthSummary = strings.Join(parts, " ")
	}
	if len(splitAdvisories) > 0 {
		res.SplitAdvisories = strings.Join(splitAdvisories, "; ")
	}
	res.SplitProposals = buildPlanSplitProposals(names, idxByName, metaByName, taskInfoByName, adj, nodeLayers, res)
	return res
}

func buildInt64CSR(adj [][]int) (starts, dsts []int64) {
	starts = make([]int64, len(adj)+1)
	for i, row := range adj {
		starts[i] = int64(len(dsts))
		for _, v := range row {
			dsts = append(dsts, int64(v))
		}
	}
	starts[len(adj)] = int64(len(dsts))
	return starts, dsts
}

func i64sToInts(xs []int64) []int {
	out := make([]int, len(xs))
	for i, x := range xs {
		out[i] = int(x)
	}
	return out
}

func computePlanLayersFallback(n int, adj [][]int, inDeg []int64) ([]int, []int, []bool, bool) {
	rem := slices.Clone(inDeg)
	layers := make([]int, n)
	q := make([]int, 0, n)
	for i := 0; i < n; i++ {
		if rem[i] == 0 {
			q = append(q, i)
		}
	}
	for h := 0; h < len(q); h++ {
		u := q[h]
		for _, v := range adj[u] {
			layers[v] = max(layers[v], layers[u]+1)
			rem[v]--
			if rem[v] == 0 {
				q = append(q, v)
			}
		}
	}
	if len(q) < n {
		return nil, nil, nil, true
	}
	maxL := 0
	for _, lv := range layers {
		maxL = max(maxL, lv)
	}
	lws, lnt := make([]int, maxL+1), make([]bool, maxL+1)
	for i, lv := range layers {
		lws[lv]++
		if len(adj[i]) > 0 {
			lnt[lv] = true
		}
	}
	return layers, lws, lnt, false
}

func evalPlanNodeFallback(n, u, layerW, dirCnt int, ti F5PlanTaskIn, adj, undir [][]int) F5PlanNodeEvalOut {
	vis := make([]bool, n)
	q := make([]int, 0, len(adj[u]))
	for _, v := range adj[u] {
		vis[v] = true
		q = append(q, v)
	}
	for h := 0; h < len(q); h++ {
		for _, v := range adj[q[h]] {
			if !vis[v] {
				vis[v] = true
				q = append(q, v)
			}
		}
	}
	if len(q) < 3 {
		return F5PlanNodeEvalOut{DownstreamCount: int64(len(q))}
	}
	heavy := AppIsHeavyPlanTask(ti)
	isArt := false
	if len(undir[u]) >= 2 {
		uvis := make([]bool, n)
		uvis[u], uvis[undir[u][0]] = true, true
		uq := []int{undir[u][0]}
		for h := 0; h < len(uq); h++ {
			for _, v := range undir[uq[h]] {
				if !uvis[v] {
					uvis[v] = true
					uq = append(uq, v)
				}
			}
		}
		for _, nb := range undir[u] {
			if !uvis[nb] {
				isArt = true
				break
			}
		}
	}
	if bn, ferr := hostw5.TryAppEvalBottleneckNodeGate(int64(len(q)), isArt, int64(layerW), int64(dirCnt), ti.IsMeta, ti.ReadOnly, heavy); ferr == nil {
		return F5PlanNodeEvalOut{IsBottleneck: bn, DownstreamCount: int64(len(q)), IsArticulation: isArt, IsHeavy: heavy}
	}
	singleLayer := layerW == 1
	skipChain := !isArt && !(dirCnt >= 2 && (singleLayer || heavy))
	skipRO := ti.IsMeta && ti.ReadOnly && !isArt && !singleLayer
	return F5PlanNodeEvalOut{IsBottleneck: !(skipChain || skipRO), DownstreamCount: int64(len(q)), IsArticulation: isArt, IsHeavy: heavy}
}

func buildBottleneckSplitAdvisory(taskName string, meta jevTaskCreateItem, hasMeta bool, downCount int, direct []string) string {
	partA, partB := taskName+"a", taskName+"b"
	scopeHint := ""
	if hasMeta && len(meta.ownedPaths) >= 2 {
		if pkgCount := countDistinctPathDirs(meta.ownedPaths); pkgCount >= 2 {
			scopeHint = fmt.Sprintf(" across %d paths/%d pkgs", len(meta.ownedPaths), pkgCount)
		} else {
			scopeHint = fmt.Sprintf(" across %d paths", len(meta.ownedPaths))
		}
	}
	downstreamHint := ""
	if len(direct) > 0 {
		preview := direct
		if len(preview) > 3 {
			preview = preview[:3]
		}
		downstreamHint = " (" + strings.Join(preview, ", ") + ")"
	}
	return fmt.Sprintf(
		"cut-vertex bottleneck %s funnels %d downstream tasks%s%s; split into contract/schema (%s) and docs/tests/follow-up (%s) so dependents unblock after %s",
		taskName, downCount, downstreamHint, scopeHint, partA, partB, partA,
	)
}

func buildNarrowLayerAdvisory(layer, width, minWidth int, layerNodes []string, metaByName map[string]jevTaskCreateItem, bottleneckSet map[string]bool) string {
	if len(layerNodes) == 1 {
		n := layerNodes[0]
		if bottleneckSet[n] {
			return fmt.Sprintf("split bottleneck %s (%sa interface/contract + %sb docs/tests) to satisfy width >= %d", n, n, n, minWidth)
		}
		partA, partB := n+"a", n+"b"
		if meta, ok := metaByName[n]; ok && len(meta.ownedPaths) >= 2 {
			return fmt.Sprintf("split %s (%d owned_paths) into parallel tracks %s (contract/schema) and %s (tests/docs) for layer %d width >= %d",
				n, len(meta.ownedPaths), partA, partB, layer, minWidth)
		}
		return fmt.Sprintf("split %s into %s (contract/interface) and %s (impl/tests/docs) or add parallel sibling at layer %d to raise width from %d to >= %d",
			n, partA, partB, layer, width, minWidth)
	}
	return fmt.Sprintf("add independent tasks or split multi-concern work at layer %d to raise width from %d to >= %d", layer, width, minWidth)
}

func countDistinctPathDirs(paths []string) int {
	dirs := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		clean := strings.TrimSpace(p)
		if clean == "" {
			continue
		}
		dir := filepath.ToSlash(filepath.Dir(clean))
		if dir == "." {
			dir = clean
		}
		dirs[dir] = struct{}{}
	}
	return len(dirs)
}

func formatIntWidths(widths []int) string {
	parts := make([]string, len(widths))
	for i, w := range widths {
		parts[i] = strconv.Itoa(w)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func buildPlanSplitProposals(
	names []string,
	idxByName map[string]int,
	metaByName map[string]jevTaskCreateItem,
	taskInfoByName map[string]F5PlanTaskIn,
	adj [][]int,
	nodeLayers []int,
	res DAGWidthLintResult,
) []SplitProposal {
	if res.HasCycle || res.ParallelDeficit <= 0 || len(metaByName) == 0 {
		return nil
	}
	bnByName := make(map[string]DAGBottleneck, len(res.Bottlenecks))
	for _, b := range res.Bottlenecks {
		bnByName[b.TaskName] = b
	}

	var proposals []SplitProposal
	for _, taskName := range names {
		meta, hasMeta := metaByName[taskName]
		if !hasMeta || meta.readOnly {
			continue
		}
		u, ok := idxByName[taskName]
		if !ok {
			continue
		}

		ownedPaths := dedupeSplitPaths(meta.ownedPaths)
		ownedCount := len(ownedPaths)
		distinctSubpkgs := countDistinctPathDirs(ownedPaths)
		ti := taskInfoByName[taskName]
		bnInfo, isBn := bnByName[taskName]

		depth := 0
		if u >= 0 && u < len(nodeLayers) {
			depth = nodeLayers[u]
		}
		fanOut := len(adj[u])

		diff := AssessTaskDifficulty(TaskDifficultyInput{
			OwnedPaths:            ownedPaths,
			DistinctSubreposCount: distinctSubpkgs,
			ReadOnly:              meta.readOnly,
			DepFanIn:              meta.depCount,
			DepFanOut:             fanOut,
			IsArticulationPoint:   bnInfo.IsArticulation,
			GraphDepth:            depth,
			WitnessCount:          meta.witnessCount,
		})
		diffSplit := ShouldProposeSplitFromDifficulty(diff, res.ParallelDeficit)
		schedDec := EvaluateTaskSchedule(TaskScheduleInput{
			ReadOnly:   meta.readOnly,
			OwnedPaths: ownedPaths,
			Name:       meta.name,
			Purpose:    meta.purpose,
		})

		fariComplex := AppIsHeavyPlanTask(ti) || schedDec.HeavyCompute || (isBn && bnInfo.IsHeavy)

		var scopeBroad, multiSubpkg, splitEligible bool
		if el, ferr := hostw5.TryAppEvalSplitProposalEligibility(diffSplit, int64(ownedCount), int64(distinctSubpkgs), isBn, fariComplex); ferr == nil {
			scopeBroad = el.ScopeBroad
			multiSubpkg = el.MultiSubpkg
			splitEligible = el.Eligible
		} else {
			scopeBroad = ownedCount >= 4
			multiSubpkg = distinctSubpkgs >= 2
			splitEligible = diffSplit || scopeBroad || multiSubpkg || (isBn && (fariComplex || ownedCount >= 2))
		}
		if !splitEligible {
			continue
		}

		var signals []string
		signals = append(signals, fmt.Sprintf("parallel_deficit=%d", res.ParallelDeficit))
		if diffSplit {
			signals = append(signals, "difficulty_split_candidate")
		}
		if scopeBroad {
			signals = append(signals, fmt.Sprintf("owned_paths_count=%d>=4", ownedCount))
		}
		if multiSubpkg {
			signals = append(signals, fmt.Sprintf("independent_subpackages=%d", distinctSubpkgs))
		}
		if isBn {
			signals = append(signals, fmt.Sprintf("dag_bottleneck(down=%d)", bnInfo.DownstreamCount))
		}
		if fariComplex {
			signals = append(signals, "fari_complexity_heavy")
		}

		shards := buildSplitProposalShards(taskName, meta, ownedPaths, res.ParallelDeficit)
		if len(shards) < 2 {
			continue
		}
		joinName := sanitizeName(taskName + "_join")
		parentSanitized := sanitizeName(taskName)
		if joinName == "" || parentSanitized == "" || joinName == parentSanitized {
			continue
		}

		downstreamCnt := 0
		if isBn {
			downstreamCnt = bnInfo.DownstreamCount
		} else {
			downstreamCnt = fanOut
		}
		reason := fmt.Sprintf("split %s into %d parallel shards (deficit=%d, owned_paths=%d, subpkgs=%d, diff_tier=%s, diff_split=%v)",
			taskName, len(shards), res.ParallelDeficit, ownedCount, distinctSubpkgs, nonEmpty(diff.Tier, "unknown"), diffSplit)

		proposals = append(proposals, SplitProposal{
			ParentTaskName:        parentSanitized,
			JoinTaskName:          joinName,
			Reason:                reason,
			Signals:               signals,
			DifficultyTier:        diff.Tier,
			Children:              shards,
			DifficultyScore:       swarmFiniteFloat(diff.DifficultyScore),
			SplitProb:             swarmFiniteFloat(diff.SplitProb),
			ParallelDeficit:       res.ParallelDeficit,
			OwnedPathsCount:       ownedCount,
			DistinctSubpackages:   distinctSubpkgs,
			DownstreamCount:       downstreamCnt,
			EstimatedChildren:     len(shards),
			IsBottleneck:          isBn,
			DifficultySplitSignal: diffSplit,
			ScopeBroadSignal:      scopeBroad,
			SubpackageSignal:      multiSubpkg,
			FariComplexitySignal:  fariComplex,
		})
	}
	return proposals
}

func dedupeSplitPaths(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		norm := strings.Trim(filepath.ToSlash(strings.TrimSpace(p)), "/")
		norm = strings.TrimPrefix(norm, "./")
		norm = strings.Trim(norm, "/")
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	slices.Sort(out)
	return out
}

func splitPathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func partitionDisjointPathUnits(paths []string) [][]string {
	if len(paths) == 0 {
		return nil
	}
	// Step 1: Group any pairwise-overlapping paths into atomic clusters so
	// distributing clusters across shards never violates SplitSpec disjointness.
	n := len(paths)
	comp := make([]int, n)
	for i := range comp {
		comp[i] = -1
	}
	var clusters [][]string
	for i := 0; i < n; i++ {
		if comp[i] >= 0 {
			continue
		}
		cid := len(clusters)
		comp[i] = cid
		q := []int{i}
		var cluster []string
		for h := 0; h < len(q); h++ {
			u := q[h]
			cluster = append(cluster, paths[u])
			for v := 0; v < n; v++ {
				if comp[v] < 0 && splitPathsOverlap(paths[u], paths[v]) {
					comp[v] = cid
					q = append(q, v)
				}
			}
		}
		clusters = append(clusters, cluster)
	}
	if len(clusters) <= 1 {
		return clusters
	}

	// Step 2: Merge single-path non-overlapping clusters sharing a sub-package directory
	// when multiple sub-packages exist so each sub-package forms one clean shard unit.
	bySubpkg := make(map[string][]string)
	var subpkgKeys []string
	for _, cl := range clusters {
		key := filepath.ToSlash(path.Dir(cl[0]))
		if key == "." {
			key = cl[0]
		}
		if _, exists := bySubpkg[key]; !exists {
			subpkgKeys = append(subpkgKeys, key)
		}
		bySubpkg[key] = append(bySubpkg[key], cl...)
	}
	slices.Sort(subpkgKeys)
	if len(subpkgKeys) >= 2 {
		units := make([][]string, len(subpkgKeys))
		for i, k := range subpkgKeys {
			units[i] = bySubpkg[k]
		}
		return units
	}
	return clusters
}

func buildSplitProposalShards(taskName string, meta jevTaskCreateItem, ownedPaths []string, parallelDeficit int) []SplitProposalChild {
	parentSanitized := sanitizeName(taskName)
	units := partitionDisjointPathUnits(ownedPaths)
	targetShards := max(2, min(4, parallelDeficit+1))

	var shardPaths [][]string
	if len(units) >= 2 {
		k := min(len(units), targetShards)
		shardPaths = make([][]string, k)
		for i, u := range units {
			bucket := i % k
			shardPaths[bucket] = append(shardPaths[bucket], u...)
		}
	} else {
		shardPaths = [][]string{
			slices.Clone(ownedPaths),
			nil,
		}
	}

	baseAC := strings.TrimSpace(meta.acceptance)
	if baseAC == "" {
		baseAC = strings.TrimSpace(meta.purpose)
	}
	if baseAC == "" {
		baseAC = fmt.Sprintf("Complete shard of %s cleanly and verify checks", taskName)
	}

	k := len(shardPaths)
	children := make([]SplitProposalChild, k)
	for i := 0; i < k; i++ {
		childName := sanitizeName(fmt.Sprintf("%s_part_%d", parentSanitized, i+1))
		h := sha256.New()
		_, _ = h.Write([]byte(taskName))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(childName))
		for _, wp := range shardPaths[i] {
			_, _ = h.Write([]byte{0})
			_, _ = h.Write([]byte(wp))
		}
		children[i] = SplitProposalChild{
			ChildTaskName:      childName,
			InputPinDigest:     hex.EncodeToString(h.Sum(nil))[:16],
			WritePaths:         shardPaths[i],
			IsolatedOutputSlot: fmt.Sprintf("slot_%d", i+1),
			AcceptanceCriteria: fmt.Sprintf("%s [shard %d/%d]", baseAC, i+1, k),
		}
	}
	return children
}

// AnalyzeTaskRecordsDAGWidth evaluates DAG layer-width, bottlenecks, and
// structured SplitProposals directly from live swarm TaskRecords.
func AnalyzeTaskRecordsDAGWidth(tasks map[string]*TaskRecord, order []string, budget DAGComputeBudget) DAGWidthLintResult {
	if len(tasks) == 0 {
		return DAGWidthLintResult{
			MinWidth:          PlanLintMinWidth(),
			AvailableCompute:  budget.TotalAvailable,
			TargetParallelism: budget.TargetParallelism,
		}
	}
	orderedNames := make([]string, 0, len(tasks))
	seen := make(map[string]bool, len(tasks))
	for _, tn := range order {
		if tk := tasks[tn]; tk != nil && !IsTaskTerminalStatus(tk.Status) && !seen[tn] {
			seen[tn] = true
			orderedNames = append(orderedNames, tn)
		}
	}
	var extra []string
	for tn, tk := range tasks {
		if tk != nil && !IsTaskTerminalStatus(tk.Status) && !seen[tn] {
			seen[tn] = true
			extra = append(extra, tn)
		}
	}
	if len(extra) > 0 {
		slices.Sort(extra)
		orderedNames = append(orderedNames, extra...)
	}

	bctx := jevBatchContext{
		allDeps: make(map[string][]string, len(orderedNames)),
	}
	items := make([]jevTaskCreateItem, 0, len(orderedNames))
	for _, tn := range orderedNames {
		tk := tasks[tn]
		if tk == nil {
			continue
		}
		var deps []string
		for _, dep := range tk.PendingDeps {
			if dep.TaskName == "" {
				continue
			}
			dt := tasks[dep.TaskName]
			if dt != nil && !IsTaskTerminalStatus(dt.Status) {
				deps = append(deps, dep.TaskName)
			}
		}
		if len(deps) > 0 {
			bctx.allDeps[tn] = deps
		}
		items = append(items, jevTaskCreateItem{
			name:             tk.Name,
			purpose:          tk.Purpose,
			acceptance:       tk.AcceptanceCriteria,
			requiredAgent:    tk.RequiredAgent,
			dissentPolicy:    tk.DissentPolicy,
			explicitCostTier: tk.CostTier,
			ownedPaths:       slices.Clone(tk.OwnedPaths),
			depCount:         len(deps),
			gateDepCount:     len(tk.GateDeps),
			witnessCount:     len(tk.RequiredWitnesses),
			heavyCompute:     tk.HeavyCompute,
			readOnly:         tk.ReadOnly,
		})
	}
	return AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, items, budget)
}

// BuildActionableSplitSpecsFromLint filters lint SplitProposals to unclaimed,
// plan-registered non-split parent tasks and converts them to validated
// contract.SplitSpecs safe for SetSwarmCandidateSplits.
func BuildActionableSplitSpecsFromLint(lint DAGWidthLintResult, planHead, joinOwner string, tasks map[string]*TaskRecord) []contract.SplitSpec {
	if len(lint.SplitProposals) == 0 || len(tasks) == 0 {
		return nil
	}
	var specs []contract.SplitSpec
	for _, prop := range lint.SplitProposals {
		parent := tasks[prop.ParentTaskName]
		hasParent := parent != nil
		var planReg, isUnclaimed, readOnly, hasSuperseded, hasSpecGroup bool
		if hasParent {
			planReg = parent.PlanRegistered
			isUnclaimed = parent.Status == TaskStatusUnclaimed
			readOnly = parent.ReadOnly
			hasSuperseded = parent.SupersededFrom != "" || len(parent.SupersededBy) > 0
			hasSpecGroup = parent.SpeculativeGroup != ""
		}
		_, joinDup := tasks[prop.JoinTaskName]
		collision := false
		for _, ch := range prop.Children {
			if _, dup := tasks[ch.ChildTaskName]; dup {
				collision = true
				break
			}
		}
		if ok, ferr := hostw5.TryAppEvalActionableSplitSpec(
			hasParent, planReg, isUnclaimed, readOnly, hasSuperseded, hasSpecGroup,
			int64(prop.OwnedPathsCount), joinDup, collision,
		); ferr == nil {
			if !ok {
				continue
			}
		} else {
			if !hasParent || !planReg || !isUnclaimed || readOnly || hasSuperseded || hasSpecGroup || prop.OwnedPathsCount < 2 || joinDup || collision {
				continue
			}
		}
		if spec, ok := prop.ToContractSplitSpec(planHead, joinOwner); ok {
			specs = append(specs, spec)
		}
	}
	return specs
}
