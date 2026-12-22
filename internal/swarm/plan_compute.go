package swarm

import (
	"context"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"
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
	dagComputeMeshCacheTTL     = 10 * time.Second
)

type meshBudgetCacheEntry struct {
	mu         sync.Mutex
	disp       FederationPeerDirectory
	meshFree   int
	hasValue   bool
	fetchedAt  time.Time
	refreshing bool
	gen        uint64
}

var (
	meshBudgetCaches  sync.Map // weak.Pointer[Manager] -> *meshBudgetCacheEntry
	meshBudgetClockFn atomic.Pointer[func() time.Time]
)

func nowMeshCache() time.Time {
	if fn := meshBudgetClockFn.Load(); fn != nil && *fn != nil {
		return (*fn)()
	}
	return time.Now()
}

func meshCacheForManager(m *Manager) *meshBudgetCacheEntry {
	wp := weak.Make(m)
	if v, ok := meshBudgetCaches.Load(wp); ok {
		return v.(*meshBudgetCacheEntry)
	}
	entry := &meshBudgetCacheEntry{}
	actual, loaded := meshBudgetCaches.LoadOrStore(wp, entry)
	if !loaded {
		runtime.AddCleanup(m, func(k weak.Pointer[Manager]) {
			meshBudgetCaches.Delete(k)
		}, wp)
	}
	return actual.(*meshBudgetCacheEntry)
}

func isNilPeerDirectory(dir FederationPeerDirectory) bool {
	if dir == nil {
		return true
	}
	rv := reflect.ValueOf(dir)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return rv.IsNil()
	default:
		return false
	}
}

func samePeerDirectory(a, b FederationPeerDirectory) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return any(a) == any(b)
}

func (m *Manager) cachedMeshFree() int {
	m.mu.RLock()
	disp := m.federationDispatcher
	m.mu.RUnlock()

	dir, ok := disp.(FederationPeerDirectory)
	if !ok || isNilPeerDirectory(dir) {
		wp := weak.Make(m)
		if v, loaded := meshBudgetCaches.Load(wp); loaded {
			entry := v.(*meshBudgetCacheEntry)
			entry.mu.Lock()
			entry.disp = nil
			entry.meshFree = 0
			entry.hasValue = false
			entry.fetchedAt = time.Time{}
			entry.refreshing = false
			entry.gen++
			entry.mu.Unlock()
		}
		return 0
	}

	entry := meshCacheForManager(m)
	now := nowMeshCache()

	entry.mu.Lock()
	if !samePeerDirectory(entry.disp, dir) {
		entry.disp = dir
		entry.meshFree = 0
		entry.hasValue = false
		entry.fetchedAt = time.Time{}
		entry.refreshing = false
		entry.gen++
	}
	cached := entry.meshFree
	fresh := entry.hasValue && now.Sub(entry.fetchedAt) < dagComputeMeshCacheTTL
	if fresh {
		entry.mu.Unlock()
		return cached
	}
	shouldRefresh := !entry.refreshing
	gen := entry.gen
	if shouldRefresh {
		entry.refreshing = true
	}
	entry.mu.Unlock()

	if shouldRefresh {
		launched := m.launchAsync(func() {
			settled := false
			defer func() {
				if !settled {
					entry.mu.Lock()
					if entry.gen == gen {
						entry.refreshing = false
					}
					entry.mu.Unlock()
				}
			}()
			probeCtx, cancel := context.WithTimeout(context.Background(), dagComputeMeshProbeTimeout)
			defer cancel()
			peers, err := dir.ListFederationPeersForSwarm(probeCtx, FederationPeerQuery{})
			sum := 0
			if err == nil {
				for _, p := range peers {
					if (p.Online || strings.EqualFold(strings.TrimSpace(p.State), "online")) && p.FreeSlots > 0 {
						sum += p.FreeSlots
					}
				}
			}
			doneAt := nowMeshCache()
			entry.mu.Lock()
			if entry.gen == gen {
				entry.refreshing = false
				if err == nil {
					entry.meshFree = sum
					entry.hasValue = true
					entry.fetchedAt = doneAt
				}
			}
			entry.mu.Unlock()
			settled = true
		})
		if !launched {
			entry.mu.Lock()
			if entry.gen == gen {
				entry.refreshing = false
			}
			entry.mu.Unlock()
		}
	}
	return cached
}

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
func (m *Manager) DAGComputeBudget(_ context.Context) DAGComputeBudget {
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
	meshFree := m.cachedMeshFree()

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
