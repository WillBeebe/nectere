package routing_test

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func TestComputeDAGMetrics(t *testing.T) {
	// Empty graph defaults.
	empty := routing.ComputeDAGMetrics(nil, "any")
	if empty != (routing.DAGMetrics{Depth: 1, MaxDepth: 1, OnCriticalPath: true}) {
		t.Fatalf("empty graph metrics = %+v", empty)
	}

	// Diamond with unequal branch lengths:
	//   root -> a -> b -> sink  (length 4, critical path)
	//   root -> c -> sink       (length 3, off critical path)
	nodes := []routing.DAGNode{
		{Key: "root", Name: "root"},
		{Key: "a", Name: "a", Deps: []routing.DAGDep{{Primary: "root"}, {Primary: "root"}}}, // duplicate dep
		{Key: "b", Name: "b", Deps: []routing.DAGDep{{Primary: "a"}, {Primary: "b"}}},       // self-loop ignored
		{Key: "c", Name: "c", Deps: []routing.DAGDep{{Fallback: "root"}}},
		{Key: "sink", Name: "sink", Deps: []routing.DAGDep{{Primary: "b"}, {Primary: "c"}}},
	}

	rootM := routing.ComputeDAGMetrics(nodes, "root")
	if rootM != (routing.DAGMetrics{Depth: 1, MaxDepth: 4, CriticalRemain: 3, FanOut: 2, TransitiveFanOut: 4, OnCriticalPath: true}) {
		t.Fatalf("root metrics = %+v", rootM)
	}

	bM := routing.ComputeDAGMetrics(nodes, "b")
	if bM != (routing.DAGMetrics{Depth: 3, MaxDepth: 4, CriticalRemain: 1, FanOut: 1, TransitiveFanOut: 1, OnCriticalPath: true}) {
		t.Fatalf("b metrics = %+v", bM)
	}

	cM := routing.ComputeDAGMetrics(nodes, "c")
	if cM != (routing.DAGMetrics{Depth: 2, MaxDepth: 4, CriticalRemain: 1, FanOut: 1, TransitiveFanOut: 1, OnCriticalPath: false}) {
		t.Fatalf("c metrics = %+v", cM)
	}

	sinkM := routing.ComputeDAGMetrics(nodes, "sink")
	if sinkM != (routing.DAGMetrics{Depth: 4, MaxDepth: 4, CriticalRemain: 0, FanOut: 0, TransitiveFanOut: 0, OnCriticalPath: true}) {
		t.Fatalf("sink metrics = %+v", sinkM)
	}

	missing := routing.ComputeDAGMetrics(nodes, "does-not-exist")
	if missing != (routing.DAGMetrics{Depth: 1, MaxDepth: 1, OnCriticalPath: false}) {
		t.Fatalf("missing target metrics = %+v", missing)
	}

	// Cycle resilience: terminates without infinite loop.
	cyclic := []routing.DAGNode{
		{Key: "x", Name: "x", Deps: []routing.DAGDep{{Primary: "y"}}},
		{Key: "y", Name: "y", Deps: []routing.DAGDep{{Primary: "x"}}},
	}
	cycM := routing.ComputeDAGMetrics(cyclic, "x")
	if cycM.Depth != 1 || cycM.FanOut != 1 || cycM.TransitiveFanOut != 2 {
		t.Fatalf("cyclic metrics = %+v", cycM)
	}
}
