package swarm

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	EnvPlanLintMinWidth                  = "NECTERE_PLAN_LINT_MIN_WIDTH"
	DefaultPlanLintMinWidth              = 2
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
	if raw == "" {
		return DefaultPlanLintMinWidth
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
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
