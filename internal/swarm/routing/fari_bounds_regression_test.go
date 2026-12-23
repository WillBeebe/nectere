package routing

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestRoutingUTF8AndLargeDAGRegression(t *testing.T) {
	// 1) Invalid & multi-byte UTF-8 across clamp boundaries must not panic.
	bad := "pro\xff" + strings.Repeat("é", 80) + "İ"
	if got := clampStr(bad, 64); !utf8.ValidString(got) || len(got) > 64 {
		t.Fatalf("clampStr invalid: len=%d valid=%v", len(got), utf8.ValidString(got))
	}
	pIn := CheckpointPricingInput{
		BucketRoles: []string{bad},
		Category:    bad,
		Checkpoint:  bad,
		Model:       bad,
		Family:      bad,
		BucketUnit:  bad,
	}
	if rank := CheckpointPricingRank(pIn); rank < 1 || rank > 4 {
		t.Fatalf("unexpected rank %d", rank)
	}
	_ = EstimateModelSegmentCostUSD(SegmentCostInput{Pricing: pIn, InputTokens: 1000, OutputTokens: 500, Calls: 1})
	_ = EvaluateTaperCacheBreakEven(CacheBreakEvenInput{FromPricing: pIn, ToPricing: pIn, ContextTokens: 10000, ExpectedRemainingCalls: 3})
	_, _ = ClassifySessionInterruptSafetyWithPlanner(false, false, false, 0, bad)

	// 2) Dense 200-node, 594-edge DAG (Fari CSR path — previously blew 65536 step budget).
	buildChainSkipDAG := func(n int) []DAGNode {
		nodes := make([]DAGNode, n)
		for i := 0; i < n; i++ {
			var deps []DAGDep
			for k := 1; k <= 3 && i-k >= 0; k++ {
				deps = append(deps, DAGDep{Primary: fmt.Sprintf("n%d", i-k)})
			}
			nodes[i] = DAGNode{Key: fmt.Sprintf("n%d", i), Name: fmt.Sprintf("n%d", i), Deps: deps}
		}
		return nodes
	}
	m200 := ComputeDAGMetrics(buildChainSkipDAG(200), "n0")
	if m200.Depth != 1 || m200.MaxDepth != 200 || m200.CriticalRemain != 199 || m200.FanOut != 3 || m200.TransitiveFanOut != 199 || !m200.OnCriticalPath {
		t.Fatalf("unexpected 200-node DAG metrics: %+v", m200)
	}

	// 3) >256 nodes and >1024 edges (fallback CSR path) must not panic and match exact values.
	m300 := ComputeDAGMetrics(buildChainSkipDAG(300), "n0")
	if m300.Depth != 1 || m300.MaxDepth != 300 || m300.CriticalRemain != 299 || m300.FanOut != 3 || m300.TransitiveFanOut != 299 || !m300.OnCriticalPath {
		t.Fatalf("unexpected 300-node DAG metrics: %+v", m300)
	}
}
