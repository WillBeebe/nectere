package swarm

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
)

const (
	// EnvPlanLintMinWidth configures the minimum acceptable non-terminal DAG layer width.
	// Values <= 1 disable the narrow non-terminal layer width warning while keeping
	// cut-vertex bottleneck checks active. Default is DefaultPlanLintMinWidth (2).
	EnvPlanLintMinWidth = "NECTERE_PLAN_LINT_MIN_WIDTH"

	// DefaultPlanLintMinWidth is the default minimum non-terminal DAG layer width.
	DefaultPlanLintMinWidth = 2

	// DefaultPlanLintCutVertexMinDownstream is the minimum number of transitive
	// downstream tasks funneling through a single non-terminal bottleneck node to
	// trigger a cut-vertex split advisory.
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

// AnalyzeDAGWidthAndBottlenecks deterministically inspects the post-batch task DAG for
// non-terminal layers narrower than PlanLintMinWidth() and cut-vertex / narrow-waist
// bottlenecks where >= 3 downstream tasks funnel through a single task.
func AnalyzeDAGWidthAndBottlenecks(bctx jevBatchContext, tasks []jevTaskCreateItem) DAGWidthLintResult {
	return AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, tasks, DAGComputeBudget{})
}

// AnalyzeDAGWidthAndBottlenecksWithCompute extends AnalyzeDAGWidthAndBottlenecks with
// live compute-budget awareness, emitting greedy parallel decomposition advisories
// whenever the DAG's maximum parallel width is below half of available compute.
func AnalyzeDAGWidthAndBottlenecksWithCompute(bctx jevBatchContext, tasks []jevTaskCreateItem, budget DAGComputeBudget) DAGWidthLintResult {
	minWidth := PlanLintMinWidth()
	res := DAGWidthLintResult{
		MinWidth:          minWidth,
		AvailableCompute:  budget.TotalAvailable,
		TargetParallelism: budget.TargetParallelism,
	}

	metaByName := make(map[string]jevTaskCreateItem, len(tasks))
	existByName := make(map[string]jevPlanTaskScope, len(bctx.existingActive))
	nodeSet := make(map[string]struct{}, len(tasks)+len(bctx.existingActive)+len(bctx.allDeps))

	for _, t := range tasks {
		if t.name == "" {
			continue
		}
		metaByName[t.name] = t
		nodeSet[t.name] = struct{}{}
	}
	for _, ex := range bctx.existingActive {
		if ex.name == "" {
			continue
		}
		existByName[ex.name] = ex
		nodeSet[ex.name] = struct{}{}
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

	nodes := make([]string, 0, len(nodeSet))
	for n := range nodeSet {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)

	depsOf := make(map[string][]string, len(nodes))
	dependentsOf := make(map[string][]string, len(nodes))
	inDeg := make(map[string]int, len(nodes))

	for _, dst := range nodes {
		rawDeps := bctx.allDeps[dst]
		if len(rawDeps) == 0 {
			continue
		}
		seen := make(map[string]struct{}, len(rawDeps))
		var uniq []string
		for _, src := range rawDeps {
			if src == "" || src == dst {
				continue
			}
			if _, ok := seen[src]; ok {
				continue
			}
			seen[src] = struct{}{}
			uniq = append(uniq, src)
		}
		sort.Strings(uniq)
		depsOf[dst] = uniq
		inDeg[dst] = len(uniq)
		for _, src := range uniq {
			dependentsOf[src] = append(dependentsOf[src], dst)
		}
	}
	for _, src := range nodes {
		if len(dependentsOf[src]) > 1 {
			sort.Strings(dependentsOf[src])
		}
	}

	// Deterministic longest-path Kahn topological layering.
	layer := make(map[string]int, len(nodes))
	var ready []string
	for _, n := range nodes {
		if inDeg[n] == 0 {
			ready = append(ready, n)
		}
	}
	visited := 0
	for len(ready) > 0 {
		sort.Strings(ready)
		cur := ready[0]
		ready = ready[1:]
		visited++
		curLayer := layer[cur]
		for _, nxt := range dependentsOf[cur] {
			if curLayer+1 > layer[nxt] {
				layer[nxt] = curLayer + 1
			}
			inDeg[nxt]--
			if inDeg[nxt] == 0 {
				ready = append(ready, nxt)
			}
		}
	}
	if visited < len(nodes) {
		res.HasCycle = true
		return res
	}

	maxLayer := 0
	for _, n := range nodes {
		if layer[n] > maxLayer {
			maxLayer = layer[n]
		}
	}
	layerNodes := make([][]string, maxLayer+1)
	layerWidths := make([]int, maxLayer+1)
	maxLayerWidth := 0
	for _, n := range nodes {
		l := layer[n]
		layerNodes[l] = append(layerNodes[l], n)
		layerWidths[l]++
		if layerWidths[l] > maxLayerWidth {
			maxLayerWidth = layerWidths[l]
		}
	}
	res.LayerWidths = layerWidths
	res.MaxLayerWidth = maxLayerWidth
	if budget.TargetParallelism > maxLayerWidth {
		res.ParallelDeficit = budget.TargetParallelism - maxLayerWidth
	}

	// Transitive downstream sets for deterministic funnel counts.
	transDown := computeTransitiveDownstreamSets(nodes, dependentsOf)
	articulation := computeUndirectedArticulationPoints(nodes, depsOf, dependentsOf)

	// Detect cut-vertex / narrow-waist bottlenecks where >= 3 downstream tasks funnel through 1 task.
	bottleneckSet := make(map[string]bool)
	var splitAdvisories []string
	for _, n := range nodes {
		if len(dependentsOf[n]) == 0 {
			continue // Terminal nodes never bottleneck downstream execution.
		}
		downCount := len(transDown[n])
		if downCount < DefaultPlanLintCutVertexMinDownstream {
			continue
		}
		meta, hasMeta := metaByName[n]
		ex, hasExist := existByName[n]
		isHeavy := isHeavyDAGTask(meta, hasMeta, ex, hasExist)
		isArt := articulation[n]
		isSingleNodeLayer := layerWidths[layer[n]] == 1
		// Skip single-child linear chain prefixes (already caught by narrow non-terminal layers)
		// unless they are genuine undirected articulation points separating components.
		if !isArt && !(len(dependentsOf[n]) >= 2 && (isSingleNodeLayer || isHeavy)) {
			continue
		}
		// Avoid false alarms on pure read-only roots that aren't true cut-vertices or single-width gates.
		if hasMeta && meta.readOnly && !isArt && !isSingleNodeLayer {
			continue
		}

		advisory := buildBottleneckSplitAdvisory(n, meta, hasMeta, downCount, dependentsOf[n])
		res.Bottlenecks = append(res.Bottlenecks, DAGBottleneck{
			TaskName:         n,
			SplitAdvisory:    advisory,
			DirectDependents: slices.Clone(dependentsOf[n]),
			Layer:            layer[n],
			DownstreamCount:  downCount,
			IsArticulation:   isArt,
			IsHeavy:          isHeavy,
		})
		bottleneckSet[n] = true
		splitAdvisories = append(splitAdvisories, advisory)
		res.Warnings = append(res.Warnings, advisory)
	}

	// Detect non-terminal layers with width < minWidth.
	var nonTermSummaries []string
	for l := 0; l <= maxLayer; l++ {
		hasNonTerminal := false
		for _, n := range layerNodes[l] {
			if len(dependentsOf[n]) > 0 {
				hasNonTerminal = true
				break
			}
		}
		if !hasNonTerminal {
			continue
		}
		res.NonTerminalLayers = append(res.NonTerminalLayers, l)
		nonTermSummaries = append(nonTermSummaries, fmt.Sprintf("L%d=%d", l, layerWidths[l]))
		if minWidth > 1 && layerWidths[l] < minWidth {
			res.NarrowLayers = append(res.NarrowLayers, l)
			names := strings.Join(layerNodes[l], ",")
			// Avoid redundant duplicate warning if layer's sole task already emitted a bottleneck split advisory,
			// while still recording narrow-layer signal explicitly in Warnings and WidthSummary.
			advisory := buildNarrowLayerAdvisory(l, layerWidths[l], minWidth, layerNodes[l], metaByName, bottleneckSet)
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"non-terminal DAG layer %d (%s) width %d < min_width=%d; %s",
				l, names, layerWidths[l], minWidth, advisory,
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
		var parts []string
		parts = append(parts, fmt.Sprintf("min_width=%d", minWidth))
		if res.TargetParallelism > 0 {
			parts = append(parts, fmt.Sprintf("target_parallelism=%d/%d", res.TargetParallelism, res.AvailableCompute))
		}
		parts = append(parts, fmt.Sprintf("max_width=%d", res.MaxLayerWidth))
		parts = append(parts, fmt.Sprintf("layers=%s", formatIntWidths(layerWidths)))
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

func computeTransitiveDownstreamSets(nodes []string, dependentsOf map[string][]string) map[string]map[string]struct{} {
	memo := make(map[string]map[string]struct{}, len(nodes))
	var visit func(string) map[string]struct{}
	visit = func(u string) map[string]struct{} {
		if got, ok := memo[u]; ok {
			return got
		}
		set := make(map[string]struct{})
		for _, nxt := range dependentsOf[u] {
			set[nxt] = struct{}{}
			for desc := range visit(nxt) {
				set[desc] = struct{}{}
			}
		}
		memo[u] = set
		return set
	}
	for _, n := range nodes {
		visit(n)
	}
	return memo
}

func computeUndirectedArticulationPoints(nodes []string, depsOf, dependentsOf map[string][]string) map[string]bool {
	adj := make(map[string][]string, len(nodes))
	for _, u := range nodes {
		seen := make(map[string]struct{})
		for _, p := range depsOf[u] {
			if p != u {
				seen[p] = struct{}{}
			}
		}
		for _, c := range dependentsOf[u] {
			if c != u {
				seen[c] = struct{}{}
			}
		}
		if len(seen) > 0 {
			nb := make([]string, 0, len(seen))
			for v := range seen {
				nb = append(nb, v)
			}
			sort.Strings(nb)
			adj[u] = nb
		}
	}

	disc := make(map[string]int, len(nodes))
	low := make(map[string]int, len(nodes))
	art := make(map[string]bool)
	timer := 0

	var dfs func(u, parent string)
	dfs = func(u, parent string) {
		timer++
		disc[u] = timer
		low[u] = timer
		childCount := 0
		for _, v := range adj[u] {
			if v == parent {
				continue
			}
			if disc[v] == 0 {
				childCount++
				dfs(v, u)
				if low[v] < low[u] {
					low[u] = low[v]
				}
				if parent != "" && low[v] >= disc[u] {
					art[u] = true
				}
			} else if disc[v] < low[u] {
				low[u] = disc[v]
			}
		}
		if parent == "" && childCount > 1 {
			art[u] = true
		}
	}

	for _, u := range nodes {
		if disc[u] == 0 && len(adj[u]) > 0 {
			dfs(u, "")
		}
	}
	return art
}

func isHeavyDAGTask(meta jevTaskCreateItem, hasMeta bool, ex jevPlanTaskScope, hasExist bool) bool {
	if hasMeta {
		if meta.readOnly {
			return false
		}
		tier := strings.ToLower(strings.TrimSpace(nonEmpty(meta.explicitCostTier, meta.suggestedCostTier)))
		if meta.heavyCompute || tier == CostTierComplex || tier == CostTierCritical || len(meta.ownedPaths) >= 2 {
			return true
		}
		text := strings.ToLower(meta.purpose + " " + meta.acceptance)
		return strings.Contains(text, "schema") && (strings.Contains(text, "doc") || strings.Contains(text, "test")) ||
			strings.Contains(text, "interface") && (strings.Contains(text, "doc") || strings.Contains(text, "test")) ||
			strings.Contains(text, "contract") && strings.Contains(text, "test")
	}
	if hasExist {
		return len(ex.ownedPaths) >= 2
	}
	return false
}

func buildBottleneckSplitAdvisory(taskName string, meta jevTaskCreateItem, hasMeta bool, downCount int, direct []string) string {
	partA, partB := taskName+"a", taskName+"b"
	scopeHint := ""
	if hasMeta && len(meta.ownedPaths) >= 2 {
		pkgCount := countDistinctPathDirs(meta.ownedPaths)
		if pkgCount >= 2 {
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
