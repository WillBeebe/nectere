package routing

import "slices"

// DAGDep references an upstream task by its primary (normalized) and fallback (raw) keys.
type DAGDep struct {
	Primary  string
	Fallback string
}

// DAGNode is a detached task graph node for start-router DAG metric calculation.
type DAGNode struct {
	Key  string
	Name string
	Deps []DAGDep
}

// DAGMetrics summarizes a target task's position in the swarm DAG.
type DAGMetrics struct {
	Depth            int
	MaxDepth         int
	CriticalRemain   int
	FanOut           int
	TransitiveFanOut int
	OnCriticalPath   bool
}

// ComputeDAGMetrics computes longest-prefix depth, swarm max depth, remaining
// critical-path length, critical-path membership, direct fan-out, and transitive
// fan-out for targetKeys (checked in priority order).
func ComputeDAGMetrics(nodes []DAGNode, targetKeys ...string) DAGMetrics {
	m := len(nodes)
	if m == 0 {
		return DAGMetrics{Depth: 1, MaxDepth: 1, OnCriticalPath: true}
	}
	idxByName := make(map[string]int, m*2)
	for idx, n := range nodes {
		idxByName[n.Key] = idx
		if n.Name != "" {
			idxByName[n.Name] = idx
		}
	}
	targetIdx := -1
	for _, tk := range targetKeys {
		if tk == "" {
			continue
		}
		if idx, ok := idxByName[tk]; ok {
			targetIdx = idx
			break
		}
	}
	if targetIdx < 0 {
		return DAGMetrics{Depth: 1, MaxDepth: 1, OnCriticalPath: false}
	}

	adj := make([][]int, m)
	inDeg := make([]int, m)
	for vIdx, n := range nodes {
		seen := make(map[int]struct{}, len(n.Deps))
		for _, dep := range n.Deps {
			uIdx, found := -1, false
			if dep.Primary != "" {
				uIdx, found = idxByName[dep.Primary]
			}
			if !found && dep.Fallback != "" {
				uIdx, found = idxByName[dep.Fallback]
			}
			if !found || uIdx == vIdx {
				continue
			}
			if _, dup := seen[uIdx]; dup {
				continue
			}
			seen[uIdx] = struct{}{}
			adj[uIdx] = append(adj[uIdx], vIdx)
			inDeg[vIdx]++
		}
	}

	// Kahn topological order for longest-prefix depth and longest-suffix critical path.
	remIn := slices.Clone(inDeg)
	var queue []int
	depthTo := make([]int, m)
	for i := 0; i < m; i++ {
		depthTo[i] = 1
		if remIn[i] == 0 {
			queue = append(queue, i)
		}
	}
	topo := make([]int, 0, m)
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		topo = append(topo, u)
		for _, v := range adj[u] {
			if depthTo[u]+1 > depthTo[v] {
				depthTo[v] = depthTo[u] + 1
			}
			remIn[v]--
			if remIn[v] == 0 {
				queue = append(queue, v)
			}
		}
	}

	critAfter := make([]int, m)
	for i := len(topo) - 1; i >= 0; i-- {
		u := topo[i]
		for _, v := range adj[u] {
			if critAfter[v]+1 > critAfter[u] {
				critAfter[u] = critAfter[v] + 1
			}
		}
	}

	maxDepth := 1
	for i := 0; i < m; i++ {
		if total := depthTo[i] + critAfter[i]; total > maxDepth {
			maxDepth = total
		}
	}
	depth := depthTo[targetIdx]
	critRemain := critAfter[targetIdx]
	onCritPath := (depth + critRemain) == maxDepth
	fanOut := len(adj[targetIdx])

	visited := make([]bool, m)
	bfs := slices.Clone(adj[targetIdx])
	for _, nb := range bfs {
		visited[nb] = true
	}
	transFanOut := 0
	for len(bfs) > 0 {
		u := bfs[0]
		bfs = bfs[1:]
		transFanOut++
		for _, v := range adj[u] {
			if !visited[v] {
				visited[v] = true
				bfs = append(bfs, v)
			}
		}
	}
	return DAGMetrics{
		Depth:            depth,
		MaxDepth:         maxDepth,
		CriticalRemain:   critRemain,
		FanOut:           fanOut,
		TransitiveFanOut: transFanOut,
		OnCriticalPath:   onCritPath,
	}
}
