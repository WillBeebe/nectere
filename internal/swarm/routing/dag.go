package routing

import (
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing/internal/routew5"
)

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
// fan-out for targetKeys via routew5.
func ComputeDAGMetrics(nodes []DAGNode, targetKeys ...string) DAGMetrics {
	m := len(nodes)
	if m == 0 {
		if out, err := routew5.TryW5ComputeDagMetrics(0, -1, nil, nil, nil); err == nil {
			return DAGMetrics{
				Depth:            int(out.Depth),
				MaxDepth:         int(out.MaxDepth),
				CriticalRemain:   int(out.CriticalRemain),
				FanOut:           int(out.FanOut),
				TransitiveFanOut: int(out.TransitiveFanOut),
				OnCriticalPath:   out.OnCriticalPath,
			}
		}
		return DAGMetrics{Depth: 1, MaxDepth: 1, OnCriticalPath: true}
	}
	targetIdx := resolveTargetIndex(nodes, targetKeys)
	if targetIdx < 0 {
		return DAGMetrics{Depth: 1, MaxDepth: 1, OnCriticalPath: false}
	}
	idxByName := make(map[string]int, m*2)
	for idx, n := range nodes {
		idxByName[n.Key] = idx
		if n.Name != "" {
			idxByName[n.Name] = idx
		}
	}

	adj := make([][]int64, m)
	inDeg := make([]int64, m)
	edgeCount := 0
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
			adj[uIdx] = append(adj[uIdx], int64(vIdx))
			inDeg[vIdx]++
			edgeCount++
		}
	}
	if m <= 256 && edgeCount <= 1024 {
		outStart := make([]int64, m+1)
		outDst := make([]int64, 0, edgeCount)
		for u := 0; u < m; u++ {
			outStart[u] = int64(len(outDst))
			outDst = append(outDst, adj[u]...)
		}
		outStart[m] = int64(len(outDst))
		if out, err := routew5.TryW5ComputeDagMetrics(int64(m), int64(targetIdx), outStart, outDst, inDeg); err == nil {
			return DAGMetrics{
				Depth:            int(out.Depth),
				MaxDepth:         int(out.MaxDepth),
				CriticalRemain:   int(out.CriticalRemain),
				FanOut:           int(out.FanOut),
				TransitiveFanOut: int(out.TransitiveFanOut),
				OnCriticalPath:   out.OnCriticalPath,
			}
		}
	}
	return computeDAGMetricsFallback(m, targetIdx, adj, inDeg)
}

func resolveTargetIndex(nodes []DAGNode, targetKeys []string) int {
	if len(nodes) <= 64 && len(targetKeys) <= 16 {
		keys := make([]string, len(nodes))
		names := make([]string, len(nodes))
		fit := true
		for i, n := range nodes {
			if len(n.Key) > 128 || len(n.Name) > 128 || !utf8.ValidString(n.Key) || !utf8.ValidString(n.Name) {
				fit = false
				break
			}
			keys[i] = n.Key
			names[i] = n.Name
		}
		if fit {
			for _, tk := range targetKeys {
				if len(tk) > 128 || !utf8.ValidString(tk) {
					fit = false
					break
				}
			}
		}
		if fit {
			if idx, err := routew5.TryW5ResolveDagTarget(keys, names, targetKeys); err == nil {
				return int(idx)
			}
		}
	}
	idxByName := make(map[string]int, len(nodes)*2)
	for idx, n := range nodes {
		idxByName[n.Key] = idx
		if n.Name != "" {
			idxByName[n.Name] = idx
		}
	}
	for _, tk := range targetKeys {
		if tk == "" {
			continue
		}
		if idx, ok := idxByName[tk]; ok {
			return idx
		}
	}
	return -1
}

func computeDAGMetricsFallback(m, targetIdx int, adj [][]int64, inDeg []int64) DAGMetrics {
	remIn := append([]int64(nil), inDeg...)
	depthTo := make([]int, m)
	queue := make([]int, 0, m)
	for i := 0; i < m; i++ {
		depthTo[i] = 1
		if remIn[i] == 0 {
			queue = append(queue, i)
		}
	}
	topo := make([]int, 0, m)
	for h := 0; h < len(queue); h++ {
		u := queue[h]
		topo = append(topo, u)
		for _, v64 := range adj[u] {
			v := int(v64)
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
		for _, v64 := range adj[u] {
			if c := critAfter[int(v64)] + 1; c > critAfter[u] {
				critAfter[u] = c
			}
		}
	}
	maxDepth := 1
	for i := 0; i < m; i++ {
		maxDepth = max(maxDepth, depthTo[i]+critAfter[i])
	}
	vis := make([]bool, m)
	bfs := make([]int, 0, len(adj[targetIdx]))
	for _, v64 := range adj[targetIdx] {
		v := int(v64)
		if !vis[v] {
			vis[v] = true
			bfs = append(bfs, v)
		}
	}
	for h := 0; h < len(bfs); h++ {
		for _, v64 := range adj[bfs[h]] {
			v := int(v64)
			if !vis[v] {
				vis[v] = true
				bfs = append(bfs, v)
			}
		}
	}
	return DAGMetrics{
		Depth:            depthTo[targetIdx],
		MaxDepth:         maxDepth,
		CriticalRemain:   critAfter[targetIdx],
		FanOut:           len(adj[targetIdx]),
		TransitiveFanOut: len(bfs),
		OnCriticalPath:   depthTo[targetIdx]+critAfter[targetIdx] == maxDepth,
	}
}
