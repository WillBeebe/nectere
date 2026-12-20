package swarm

import (
	"context"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// EnvDAGPlanComputeFraction configures the fraction of available compute
	// slots that DAG planning and refinement greedily target for parallel
	// decomposition. Defaults to DefaultDAGPlanComputeFraction (0.5 = half).
	EnvDAGPlanComputeFraction = "NECTERE_DAG_PLAN_COMPUTE_FRACTION"

	// DefaultDAGPlanComputeFraction targets half of available compute slots
	// during DAG planning and refinement so independent tasks run in parallel.
	DefaultDAGPlanComputeFraction = 0.5

	dagComputeMeshProbeTimeout = 250 * time.Millisecond
)

// DAGComputeBudget summarizes live available compute across local and mesh
// capacity and the greedy parallel width target for DAG planning/refinement.
type DAGComputeBudget struct {
	LocalMax          int     `json:"local_max"`
	LocalActive       int     `json:"local_active"`
	LocalFree         int     `json:"local_free"`
	MeshFree          int     `json:"mesh_free"`
	TotalAvailable    int     `json:"total_available"`
	ComputeFraction   float64 `json:"compute_fraction"`
	TargetParallelism int     `json:"target_parallelism"`
}

// Summary returns a concise operator/coordinator-facing line describing the
// live greedy compute target.
func (b DAGComputeBudget) Summary() string {
	pct := int(math.Round(b.ComputeFraction * 100))
	if b.MeshFree > 0 {
		return fmt.Sprintf("available=%d slots (local=%d/%d free, mesh=%d free) -> greedy_target=%d parallel tasks (%d%% of available)",
			b.TotalAvailable, b.LocalFree, b.LocalMax, b.MeshFree, b.TargetParallelism, pct)
	}
	return fmt.Sprintf("available=%d slots (local=%d/%d free) -> greedy_target=%d parallel tasks (%d%% of available)",
		b.TotalAvailable, b.LocalFree, b.LocalMax, b.TargetParallelism, pct)
}

// DAGPlanComputeFraction returns the configured fraction of available compute
// to target in DAG planning and refinement, defaulting to 0.5 (half available).
func DAGPlanComputeFraction() float64 {
	raw := strings.TrimSpace(os.Getenv(EnvDAGPlanComputeFraction))
	if raw == "" {
		return DefaultDAGPlanComputeFraction
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return DefaultDAGPlanComputeFraction
	}
	if v > 1.0 {
		return 1.0
	}
	return v
}

// GreedyParallelTarget computes the target parallel task width for a given
// number of available compute slots using DAGPlanComputeFraction() (default 0.5).
func GreedyParallelTarget(available int) int {
	return greedyParallelTargetForFraction(available, DAGPlanComputeFraction())
}

func greedyParallelTargetForFraction(available int, fraction float64) int {
	if available <= 1 {
		return 1
	}
	if fraction <= 0 || math.IsNaN(fraction) || math.IsInf(fraction, 0) {
		fraction = DefaultDAGPlanComputeFraction
	}
	if fraction > 1.0 {
		fraction = 1.0
	}
	target := int(math.Floor(float64(available) * fraction))
	if target < 1 {
		return 1
	}
	return target
}

// DAGComputeBudget snapshots currently available local + online mesh compute
// slots and derives the greedy half-available parallelism target for DAG
// planning and refinement.
func (m *Manager) DAGComputeBudget(ctx context.Context) DAGComputeBudget {
	frac := DAGPlanComputeFraction()
	if m == nil {
		localMax := MaxLocalActiveFromEnv()
		return DAGComputeBudget{
			LocalMax:          localMax,
			LocalFree:         localMax,
			TotalAvailable:    localMax,
			ComputeFraction:   frac,
			TargetParallelism: greedyParallelTargetForFraction(localMax, frac),
		}
	}
	localMax := m.maxLocalActiveLimit()
	if localMax <= 0 {
		localMax = MaxLocalActiveFromEnv()
	}
	localActive := 0
	if m.localActive != nil {
		localActive = m.localActive.Count()
	}
	localFree := max(0, localMax-localActive)

	meshFree := 0
	m.mu.RLock()
	disp := m.federationDispatcher
	m.mu.RUnlock()
	if dir, ok := disp.(FederationPeerDirectory); ok {
		probeCtx := ctx
		if probeCtx == nil {
			probeCtx = context.Background()
		}
		probeCtx, cancel := context.WithTimeout(probeCtx, dagComputeMeshProbeTimeout)
		defer cancel()
		if peers, err := dir.ListFederationPeersForSwarm(probeCtx, FederationPeerQuery{}); err == nil {
			for _, p := range peers {
				if (p.Online || strings.EqualFold(strings.TrimSpace(p.State), "online")) && p.FreeSlots > 0 {
					meshFree += p.FreeSlots
				}
			}
		}
	}

	totalAvail := localFree + meshFree
	return DAGComputeBudget{
		LocalMax:          localMax,
		LocalActive:       localActive,
		LocalFree:         localFree,
		MeshFree:          meshFree,
		TotalAvailable:    totalAvail,
		ComputeFraction:   frac,
		TargetParallelism: greedyParallelTargetForFraction(totalAvail, frac),
	}
}
