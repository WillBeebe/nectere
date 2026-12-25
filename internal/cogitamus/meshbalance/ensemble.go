package meshbalance

import (
	"cmp"
	"math"
	"path"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance/internal/meshbalancef5"
)

// SlotKind classifies an in-flight mesh slot for Head 3 space-making.
const (
	SlotUniquePrimary     = 0
	SlotLowPrioSaturation = 1
	SlotDuplicateHedge    = 2
)

// Result holds the raw and calibrated outputs of the 3-head Mesh Balancing MLP.
type Result struct {
	// Head 1: Eager Capacity Filler
	FillAction     string  `json:"fill_action"`
	FillActionIdx  int     `json:"fill_action_idx"`
	FillConfidence float64 `json:"fill_confidence"`
	FillUrgency    float64 `json:"fill_urgency"`

	// Head 2: Speculative Speed-Hedge
	HedgeProb       float64 `json:"hedge_prob"`
	RecommendHedge  bool    `json:"recommend_hedge"`
	ExtraHedgeArms  int     `json:"extra_hedge_arms"`
	HedgeConfidence float64 `json:"hedge_confidence"`

	// Head 3: Conflict-Aware Space-Maker
	ShedScore       float64 `json:"shed_score"`
	EvictTier       string  `json:"evict_tier"`
	EvictTierIdx    int     `json:"evict_tier_idx"`
	EvictConfidence float64 `json:"evict_confidence"`

	ModelID        string `json:"model_id"`
	PolicySHA256   string `json:"policy_sha256"`
	FallbackUsed   bool   `json:"fallback_used,omitempty"`
	FallbackReason string `json:"fallback_reason,omitempty"`
}

// Predict evaluates all 3 ensemble heads using the active model (Layer 3 runtime
// override if loaded, else embedded Layer 1/2 weights), falling back deterministically
// if weights are missing or corrupt. Zero LLM tokens, zero heap allocations.
func Predict(f Features) (Result, error) {
	m, err := ActiveModel()
	if err != nil || m == nil {
		reason := "missing embedded weights"
		if err != nil {
			reason = err.Error()
		}
		return predictFallback(f, reason), nil
	}
	return PredictWithModel(m, f)
}

// PredictFromBytes decodes raw .f32 weights and runs inference with deterministic fallback.
func PredictFromBytes(weights []byte, f Features) (Result, error) {
	m, err := DecodeModel(weights)
	if err != nil {
		return predictFallback(f, err.Error()), nil
	}
	return PredictWithModel(m, f)
}

// PredictWithModel runs sub-100us pure-Go inference on m with zero heap allocations.
func PredictWithModel(m *Model, f Features) (Result, error) {
	if !hasValidTensorShapes(m) {
		return predictFallback(f, "nil or malformed model"), nil
	}
	x := f.EncodeFeatures()

	var h1Buf [256]float32
	var h2Buf [256]float32
	h1 := h1Buf[:m.H1Dim]
	h2 := h2Buf[:m.H2Dim]

	for i := 0; i < m.H1Dim; i++ {
		sum := m.B1[i]
		row := m.W1[i*NumFeatures : (i+1)*NumFeatures]
		for j := 0; j < NumFeatures; j++ {
			sum += row[j] * x[j]
		}
		if sum < 0 {
			sum = 0
		}
		h1[i] = sum
	}

	for i := 0; i < m.H2Dim; i++ {
		sum := m.B2[i]
		row := m.W2[i*m.H1Dim : (i+1)*m.H1Dim]
		for j := 0; j < m.H1Dim; j++ {
			sum += row[j] * h1[j]
		}
		if sum < 0 {
			sum = 0
		}
		h2[i] = sum
	}

	var fillLogits [3]float64
	for c := 0; c < 3; c++ {
		row := m.WFiller[c*m.H2Dim : (c+1)*m.H2Dim]
		fillLogits[c] = float64(dotSlice(row, h2, m.BFiller[c]))
	}
	fillProbs := softmax3(fillLogits)
	fillIdx := argmax3(fillProbs)
	fillUrgency := clamp01(sigmoid64(float64(dotSlice(m.WFillUrgency, h2, m.BFillUrgency[0]))))

	hedgeProb := clamp01(sigmoid64(float64(dotSlice(m.WHedge, h2, m.BHedge[0]))))
	var armsLogits [3]float64
	for c := 0; c < 3; c++ {
		row := m.WHedgeArms[c*m.H2Dim : (c+1)*m.H2Dim]
		armsLogits[c] = float64(dotSlice(row, h2, m.BHedgeArms[c]))
	}
	armsProbs := softmax3(armsLogits)
	armsIdx := argmax3(armsProbs)

	shedScore := clamp01(sigmoid64(float64(dotSlice(m.WShed, h2, m.BShed[0]))))
	var evictLogits [3]float64
	for c := 0; c < 3; c++ {
		row := m.WEvictTier[c*m.H2Dim : (c+1)*m.H2Dim]
		evictLogits[c] = float64(dotSlice(row, h2, m.BEvictTier[c]))
	}
	evictProbs := softmax3(evictLogits)
	evictIdx := argmax3(evictProbs)

	modelID := m.modelID()

	return Result{
		FillAction:      fillActionFromIdx(fillIdx),
		FillActionIdx:   fillIdx,
		FillConfidence:  clamp01(fillProbs[fillIdx]),
		FillUrgency:     fillUrgency,
		HedgeProb:       hedgeProb,
		RecommendHedge:  hedgeProb >= 0.5 && armsIdx > 0,
		ExtraHedgeArms:  armsIdx,
		HedgeConfidence: clamp01(armsProbs[armsIdx]),
		ShedScore:       shedScore,
		EvictTier:       evictTierFromIdx(evictIdx),
		EvictTierIdx:    evictIdx,
		EvictConfidence: clamp01(evictProbs[evictIdx]),
		ModelID:         modelID,
		PolicySHA256:    PolicySourceSHA256(),
	}, nil
}

func predictFallback(f Features, reason string) Result {
	fillIdx := 0
	fillUrg := 0.0
	if f.ReadyTasks > 0 && f.IdleMeshSlots > 0 {
		if f.RemoteFreeSlots > 0 && f.PeerHealthScore >= 0.5 &&
			((f.CompileHeavy && (f.LocalBusyRatio >= 0.35 || f.PeerCapacityNorm >= 0.6)) || f.LocalBusyRatio >= 0.85) {
			fillIdx = 2
		} else {
			fillIdx = 1
		}
		fillUrg = clamp01(float64(min(f.ReadyTasks, f.IdleMeshSlots)) / 8.0)
	}

	surplus := max(0, f.IdleMeshSlots-f.ReadyTasks)
	hedgeProb := 0.1
	arms := 0
	if surplus > 0 && f.PathOverlapRatio < 0.25 && (f.IsArticulationPoint || f.DifficultyScore >= 65 || f.DownstreamFanout >= 2) {
		hedgeProb = 0.8
		arms = 1
		if surplus >= 2 && (f.IsArticulationPoint || f.DifficultyScore >= 80) {
			arms = 2
		}
	}

	evictIdx := SlotUniquePrimary
	shedScore := 0.05
	if f.PathOverlapRatio == 0 && f.SlotPriority < 0.25 && f.ActiveHedges > 0 {
		evictIdx = SlotDuplicateHedge
		shedScore = 0.92
	} else if f.PathOverlapRatio == 0 && f.SlotPriority < 0.55 {
		evictIdx = SlotLowPrioSaturation
		shedScore = 0.62
	}

	return Result{
		FillAction:      fillActionFromIdx(fillIdx),
		FillActionIdx:   fillIdx,
		FillConfidence:  0.60,
		FillUrgency:     fillUrg,
		HedgeProb:       hedgeProb,
		RecommendHedge:  hedgeProb >= 0.5 && arms > 0,
		ExtraHedgeArms:  arms,
		HedgeConfidence: 0.60,
		ShedScore:       shedScore,
		EvictTier:       evictTierFromIdx(evictIdx),
		EvictTierIdx:    evictIdx,
		EvictConfidence: 0.60,
		ModelID:         fallbackModelID,
		PolicySHA256:    PolicySourceSHA256(),
		FallbackUsed:    true,
		FallbackReason:  reason,
	}
}

// ============================================================================
// Head 1: Eager Capacity Filler (Turn-1 Mesh Saturation)
// ============================================================================

// EagerFillInput captures Turn-1 slot availability and task load for Head 1.
type EagerFillInput struct {
	Features         Features `json:"features"`
	LocalFreeSlots   int      `json:"local_free_slots"`
	RemoteFreeSlots  int      `json:"remote_free_slots"`
	HealthyPeers     int      `json:"healthy_peers"`
	RemoteCapacityOK bool     `json:"remote_capacity_ok"`
	MaxTurn1Fanout   int      `json:"max_turn1_fanout"`
}

// EagerFillDecision summarizes the Fari-guarded Head 1 placement recommendation.
type EagerFillDecision struct {
	Action        string  `json:"action"`
	TargetSlots   int     `json:"target_slots"`
	PreferRemote  bool    `json:"prefer_remote"`
	SaturateTurn1 bool    `json:"saturate_turn1"`
	FillUrgency   float64 `json:"fill_urgency"`
	ModelResult   Result  `json:"model_result"`
}

// EvaluateEagerFill combines the .f32 Head 1 filler prediction with the Fari 5
// guard_eager_fill invariant so Turn 1 saturates healthy mesh slots immediately.
func EvaluateEagerFill(in EagerFillInput) EagerFillDecision {
	f := in.Features
	if f.RemoteFreeSlots <= 0 && in.RemoteFreeSlots > 0 {
		f.RemoteFreeSlots = in.RemoteFreeSlots
	}
	if f.IdleMeshSlots <= 0 {
		idleRemote := 0
		if in.HealthyPeers > 0 {
			idleRemote = max(0, in.RemoteFreeSlots)
		}
		f.IdleMeshSlots = max(0, in.LocalFreeSlots) + idleRemote
	}
	res, _ := Predict(f)

	busyPct := int64(math.Round(clamp01(f.LocalBusyRatio) * 100.0))
	guard, err := meshbalancef5.TryGuardEagerFill(
		int64(f.ReadyTasks),
		int64(in.LocalFreeSlots),
		int64(in.RemoteFreeSlots),
		int64(in.HealthyPeers),
		int64(res.FillActionIdx),
		f.CompileHeavy,
		busyPct,
		in.RemoteCapacityOK,
		int64(in.MaxTurn1Fanout),
	)
	if err != nil {
		// Fail-closed deterministic parity with guard_eager_fill.
		localFree := max(0, in.LocalFreeSlots)
		remoteFree := 0
		if in.HealthyPeers > 0 {
			remoteFree = max(0, in.RemoteFreeSlots)
		}
		total := localFree + remoteFree
		capFan := in.MaxTurn1Fanout
		if capFan <= 0 {
			capFan = 16
		} else if capFan > 256 {
			capFan = 256
		}
		target := min(max(0, f.ReadyTasks), min(total, capFan))
		act := FillActionSkip
		if target > 0 {
			remoteReady := remoteFree > 0 && in.RemoteCapacityOK
			wantRemote := remoteReady && ((f.CompileHeavy && (busyPct >= 35 || res.FillActionIdx == 2 || localFree == 0)) ||
				localFree == 0 || (res.FillActionIdx == 2 && busyPct >= 50))
			if wantRemote {
				act = FillActionRemoteMesh
			} else if localFree > 0 {
				act = FillActionLocal
			} else if remoteFree > 0 {
				act = FillActionRemoteMesh
			}
		}
		sat := target > 0 && act != FillActionSkip
		outTarget := 0
		if sat {
			outTarget = target
		}
		return EagerFillDecision{
			Action:        act,
			TargetSlots:   outTarget,
			PreferRemote:  act == FillActionRemoteMesh,
			SaturateTurn1: sat,
			FillUrgency:   res.FillUrgency,
			ModelResult:   res,
		}
	}

	act := fillActionFromIdx(int(guard.Action))
	return EagerFillDecision{
		Action:        act,
		TargetSlots:   int(guard.TargetSlots),
		PreferRemote:  guard.PreferRemote,
		SaturateTurn1: guard.SaturateTurn1,
		FillUrgency:   res.FillUrgency,
		ModelResult:   res,
	}
}

// MeshNodeState describes one local or remote peer node's live Turn-1 capacity.
type MeshNodeState struct {
	NodeID       string  `json:"node_id"`
	IsLocal      bool    `json:"is_local"`
	Healthy      bool    `json:"healthy"`
	FreeSlots    int     `json:"free_slots"`
	CapacityNorm float64 `json:"capacity_norm"` // [0, 1]
	HealthScore  float64 `json:"health_score"`  // [0, 1]
	RTTMS        float64 `json:"rtt_ms"`
	BusyRatio    float64 `json:"busy_ratio"` // [0, 1]
}

// FillTaskCandidate represents one ready task eligible for Turn-1 eager mesh saturation.
type FillTaskCandidate struct {
	TaskID             string               `json:"task_id"`
	DifficultyFeatures difficulty.Features  `json:"difficulty_features"`
	DifficultyResult   *difficulty.Result   `json:"difficulty_result,omitempty"`
	DownstreamFanout   int                  `json:"downstream_fanout"`
	ReworkRisk         float64              `json:"rework_risk"`
	Envelope           DisjointPathEnvelope `json:"envelope,omitempty"`
}

// Turn1Assignment maps a ready task onto a specific healthy mesh node on Turn 1.
type Turn1Assignment struct {
	TaskID          string  `json:"task_id"`
	NodeID          string  `json:"node_id"`
	IsLocal         bool    `json:"is_local"`
	CompileHeavy    bool    `json:"compile_heavy"`
	DifficultyScore float64 `json:"difficulty_score"`
	PlacementScore  float64 `json:"placement_score"`
}

// Turn1SaturationPlan captures immediate Turn-1 mesh fanout without slow ramp-up.
type Turn1SaturationPlan struct {
	Assignments    []Turn1Assignment `json:"assignments"`
	TotalFreeSlots int               `json:"total_free_slots"`
	AssignedSlots  int               `json:"assigned_slots"`
	Saturated      bool              `json:"saturated"`
}

// PlanTurn1Saturation immediately assigns ready tasks across all healthy local and
// remote mesh slots on Turn 1, placing compile-heavy / high-difficulty tasks onto
// high-capacity healthy remote peers and light tasks onto remaining capacity.
func PlanTurn1Saturation(nodes []MeshNodeState, tasks []FillTaskCandidate, maxTurn1Fanout int) Turn1SaturationPlan {
	if len(nodes) == 0 || len(tasks) == 0 {
		return Turn1SaturationPlan{}
	}
	remSlots := make([]int, len(nodes))
	var localFree, remoteFree, healthyPeers, totalFree int
	var localBusySum float64
	var localCount int
	for i, n := range nodes {
		if !n.Healthy || n.FreeSlots <= 0 {
			continue
		}
		remSlots[i] = n.FreeSlots
		totalFree += n.FreeSlots
		if n.IsLocal {
			localFree += n.FreeSlots
			localBusySum += clamp01(n.BusyRatio)
			localCount++
		} else {
			remoteFree += n.FreeSlots
			healthyPeers++
		}
	}
	if totalFree <= 0 {
		return Turn1SaturationPlan{}
	}
	localBusy := 0.0
	if localCount > 0 {
		localBusy = localBusySum / float64(localCount)
	}

	type scoredTask struct {
		idx   int
		diff  difficulty.Result
		heavy bool
		score float64
	}
	rankedTasks := make([]scoredTask, len(tasks))
	for i, t := range tasks {
		var dr difficulty.Result
		if t.DifficultyResult != nil {
			dr = *t.DifficultyResult
		} else {
			dr, _ = difficulty.Predict(t.DifficultyFeatures)
		}
		heavy := dr.PredictedCompileHeavy
		priority := dr.DifficultyScore + float64(t.DownstreamFanout)*6.0
		if heavy {
			priority += 25.0
		}
		if t.DifficultyFeatures.IsArticulationPoint {
			priority += 15.0
		}
		rankedTasks[i] = scoredTask{
			idx:   i,
			diff:  dr,
			heavy: heavy,
			score: priority,
		}
	}
	slices.SortStableFunc(rankedTasks, func(a, b scoredTask) int {
		if c := cmp.Compare(b.score, a.score); c != 0 {
			return c
		}
		return cmp.Compare(tasks[a.idx].TaskID, tasks[b.idx].TaskID)
	})

	fanoutCap := totalFree
	if maxTurn1Fanout > 0 && maxTurn1Fanout < fanoutCap {
		fanoutCap = maxTurn1Fanout
	}
	initCapableRemote := false
	initRemHealth, initRemCap, initRemRTT := 0.0, 0.0, 0.0
	for ri, rn := range nodes {
		if rn.Healthy && remSlots[ri] > 0 && !rn.IsLocal && rn.CapacityNorm >= 0.45 && rn.HealthScore >= 0.5 {
			if !initCapableRemote || rn.CapacityNorm > initRemCap {
				initRemHealth = rn.HealthScore
				initRemCap = rn.CapacityNorm
				initRemRTT = rn.RTTMS
			}
			initCapableRemote = true
		}
	}
	if !initCapableRemote {
		for ri, rn := range nodes {
			if rn.Healthy && remSlots[ri] > 0 {
				initRemHealth, initRemCap, initRemRTT = rn.HealthScore, rn.CapacityNorm, rn.RTTMS
				break
			}
		}
	}
	topTask := rankedTasks[0]
	initialGuard := EvaluateEagerFill(EagerFillInput{
		Features: Features{
			ReadyTasks:          len(tasks),
			IdleMeshSlots:       localFree + remoteFree,
			RemoteFreeSlots:     remoteFree,
			LocalBusyRatio:      localBusy,
			PeerHealthScore:     initRemHealth,
			PeerCapacityNorm:    initRemCap,
			PeerRTTMS:           initRemRTT,
			DifficultyScore:     topTask.diff.DifficultyScore,
			CompileHeavy:        topTask.heavy,
			IsArticulationPoint: tasks[topTask.idx].DifficultyFeatures.IsArticulationPoint,
			DownstreamFanout:    tasks[topTask.idx].DownstreamFanout,
			ReworkRisk:          tasks[topTask.idx].ReworkRisk,
		},
		LocalFreeSlots:   localFree,
		RemoteFreeSlots:  remoteFree,
		HealthyPeers:     healthyPeers,
		RemoteCapacityOK: initCapableRemote,
		MaxTurn1Fanout:   maxTurn1Fanout,
	})
	planTarget := min(len(tasks), initialGuard.TargetSlots)
	if initialGuard.Action == FillActionSkip || planTarget <= 0 {
		return Turn1SaturationPlan{TotalFreeSlots: totalFree}
	}
	assignments := make([]Turn1Assignment, 0, planTarget)

	for _, st := range rankedTasks {
		if len(assignments) >= planTarget {
			break
		}
		t := tasks[st.idx]
		hasCapableRemote := false
		bestRemHealth, bestRemCap, bestRemRTT := 0.0, 0.0, 0.0
		for ri, rn := range nodes {
			if rn.Healthy && remSlots[ri] > 0 && !rn.IsLocal && rn.CapacityNorm >= 0.45 && rn.HealthScore >= 0.5 {
				if !hasCapableRemote || rn.CapacityNorm > bestRemCap {
					bestRemHealth = rn.HealthScore
					bestRemCap = rn.CapacityNorm
					bestRemRTT = rn.RTTMS
				}
				hasCapableRemote = true
			}
		}
		bestNode := -1
		bestNodeScore := -1e9
		for ni, n := range nodes {
			if !n.Healthy || remSlots[ni] <= 0 {
				continue
			}
			peerHealth, peerCap, peerRTT := n.HealthScore, n.CapacityNorm, n.RTTMS
			if n.IsLocal && hasCapableRemote {
				peerHealth, peerCap, peerRTT = bestRemHealth, bestRemCap, bestRemRTT
			}
			f := Features{
				ReadyTasks:          len(tasks) - len(assignments),
				IdleMeshSlots:       localFree + remoteFree,
				RemoteFreeSlots:     remoteFree,
				LocalBusyRatio:      localBusy,
				PeerHealthScore:     peerHealth,
				PeerCapacityNorm:    peerCap,
				PeerRTTMS:           peerRTT,
				DifficultyScore:     st.diff.DifficultyScore,
				CompileHeavy:        st.heavy,
				IsArticulationPoint: t.DifficultyFeatures.IsArticulationPoint,
				DownstreamFanout:    t.DownstreamFanout,
				ReworkRisk:          t.ReworkRisk,
			}
			dec := EvaluateEagerFill(EagerFillInput{
				Features:         f,
				LocalFreeSlots:   localFree,
				RemoteFreeSlots:  remoteFree,
				HealthyPeers:     healthyPeers,
				RemoteCapacityOK: hasCapableRemote,
				MaxTurn1Fanout:   maxTurn1Fanout,
			})
			if dec.Action == FillActionSkip {
				continue
			}

			nodeScore := clamp01(n.HealthScore)*20.0 + clamp01(n.CapacityNorm)*35.0 - clamp01(n.BusyRatio)*15.0 - clamp01(n.RTTMS/2000.0)*8.0 + dec.FillUrgency*5.0
			if st.heavy {
				if !n.IsLocal && dec.PreferRemote && n.CapacityNorm >= 0.45 && n.HealthScore >= 0.5 {
					nodeScore += 30.0
				} else if n.IsLocal && hasCapableRemote && dec.PreferRemote {
					nodeScore -= 12.0
				}
			} else {
				// Light tasks prefer cool local slots first (preserving high-capacity
				// remote headroom for heavy compiles), overflowing onto remote capacity.
				if n.IsLocal && !dec.PreferRemote && n.BusyRatio < 0.70 {
					nodeScore += 22.0
				}
			}
			if bestNode < 0 || nodeScore > bestNodeScore || (nodeScore == bestNodeScore && nodes[ni].NodeID < nodes[bestNode].NodeID) {
				bestNode = ni
				bestNodeScore = nodeScore
			}
		}
		if bestNode < 0 {
			break
		}
		remSlots[bestNode]--
		if nodes[bestNode].IsLocal {
			localFree--
		} else {
			remoteFree--
		}
		assignments = append(assignments, Turn1Assignment{
			TaskID:          t.TaskID,
			NodeID:          nodes[bestNode].NodeID,
			IsLocal:         nodes[bestNode].IsLocal,
			CompileHeavy:    st.heavy,
			DifficultyScore: st.diff.DifficultyScore,
			PlacementScore:  bestNodeScore,
		})
	}

	return Turn1SaturationPlan{
		Assignments:    assignments,
		TotalFreeSlots: totalFree,
		AssignedSlots:  len(assignments),
		Saturated:      len(assignments) == planTarget,
	}
}

// ============================================================================
// Head 2: Speculative Speed-Hedge (difficulty.Predict + Fari 5 hedge policy)
// ============================================================================

// SpeculativeHedgeInput captures task difficulty, graph criticality, and cluster
// idle surplus for Head 2 speculative multi-development hedging.
type SpeculativeHedgeInput struct {
	TaskID              string              `json:"task_id"`
	DifficultyFeatures  difficulty.Features `json:"difficulty_features"`
	DifficultyResult    *difficulty.Result  `json:"difficulty_result,omitempty"`
	IdleMeshSlots       int                 `json:"idle_mesh_slots"`
	ReadyNonHedgedTasks int                 `json:"ready_non_hedged_tasks"`
	ActiveHedges        int                 `json:"active_hedges"`
	MaxActiveHedges     int                 `json:"max_active_hedges"`
	RemoteFreeSlots     int                 `json:"remote_free_slots"`
	LocalBusyRatio      float64             `json:"local_busy_ratio"`
	PeerHealthScore     float64             `json:"peer_health_score"`
	PeerCapacityNorm    float64             `json:"peer_capacity_norm"`
	PeerRTTMS           float64             `json:"peer_rtt_ms"`
	DownstreamFanout    int                 `json:"downstream_fanout"`
	ReworkRisk          float64             `json:"rework_risk"`
	QuotaTight          bool                `json:"quota_tight"`
	PathConflictRisk    bool                `json:"path_conflict_risk"`
}

// SpeculativeHedgeDecision describes whether to launch parallel speculative hedge arms.
type SpeculativeHedgeDecision struct {
	TaskID        string            `json:"task_id"`
	AllowHedge    bool              `json:"allow_hedge"`
	ExtraArms     int               `json:"extra_arms"`
	IdleSurplus   int               `json:"idle_surplus"`
	CriticalPath  bool              `json:"critical_path"`
	HedgeProb     float64           `json:"hedge_prob"`
	PriorityScore float64           `json:"priority_score"`
	Difficulty    difficulty.Result `json:"difficulty"`
	ModelResult   Result            `json:"model_result"`
	Reason        string            `json:"reason"`
}

// EvaluateSpeculativeHedge combines difficulty.Predict, Head 2 .f32 inference, and
// the Fari 5 guard_speculative_hedge policy to decide speculative hedging safely.
func EvaluateSpeculativeHedge(in SpeculativeHedgeInput) SpeculativeHedgeDecision {
	var diffRes difficulty.Result
	if in.DifficultyResult != nil {
		diffRes = *in.DifficultyResult
	} else {
		diffRes, _ = difficulty.Predict(in.DifficultyFeatures)
	}

	fanout := max(in.DownstreamFanout, in.DifficultyFeatures.DepFanOut)
	f := Features{
		ReadyTasks:          in.ReadyNonHedgedTasks,
		IdleMeshSlots:       in.IdleMeshSlots,
		RemoteFreeSlots:     in.RemoteFreeSlots,
		LocalBusyRatio:      in.LocalBusyRatio,
		PeerHealthScore:     in.PeerHealthScore,
		PeerCapacityNorm:    in.PeerCapacityNorm,
		PeerRTTMS:           in.PeerRTTMS,
		DifficultyScore:     diffRes.DifficultyScore,
		CompileHeavy:        diffRes.PredictedCompileHeavy,
		IsArticulationPoint: in.DifficultyFeatures.IsArticulationPoint,
		DownstreamFanout:    fanout,
		ReworkRisk:          in.ReworkRisk,
		ActiveHedges:        in.ActiveHedges,
		PathOverlapRatio:    boolF64(in.PathConflictRisk, 1.0, 0.0),
	}
	res, _ := Predict(f)

	bps, err := meshbalancef5.TryProbToBps(res.HedgeProb)
	if err != nil {
		bps = int64(math.Round(clamp01(res.HedgeProb) * 10000.0))
	}
	maxHedges := in.MaxActiveHedges
	if maxHedges <= 0 {
		maxHedges = 4
	}
	guard, gErr := meshbalancef5.TryGuardSpeculativeHedge(
		int64(in.IdleMeshSlots),
		int64(in.ReadyNonHedgedTasks),
		int64(in.ActiveHedges),
		int64(maxHedges),
		int64(diffRes.ClampedScore),
		in.DifficultyFeatures.IsArticulationPoint,
		int64(fanout),
		diffRes.PredictedCompileHeavy,
		in.DifficultyFeatures.ReadOnly,
		in.QuotaTight,
		in.PathConflictRisk,
		bps,
		int64(res.ExtraHedgeArms),
	)
	if gErr != nil {
		return SpeculativeHedgeDecision{
			TaskID:      in.TaskID,
			AllowHedge:  false,
			Difficulty:  diffRes,
			ModelResult: res,
			Reason:      "hedge policy trap: " + gErr.Error(),
		}
	}

	prio := diffRes.DifficultyScore*0.55 + res.HedgeProb*30.0 + float64(fanout)*5.0
	if in.DifficultyFeatures.IsArticulationPoint {
		prio += 20.0
	}
	if diffRes.PredictedCompileHeavy {
		prio += 8.0
	}

	reason := "speculative hedge approved"
	if !guard.AllowHedge {
		switch {
		case guard.IdleSurplus <= 0:
			reason = "no idle mesh surplus beyond ready non-hedged tasks"
		case in.QuotaTight:
			reason = "quota pressure tight"
		case in.PathConflictRisk:
			reason = "path conflict risk blocks parallel hedge"
		case in.ActiveHedges >= maxHedges:
			reason = "max active hedges reached"
		case in.DifficultyFeatures.ReadOnly && diffRes.ClampedScore < 60 && !in.DifficultyFeatures.IsArticulationPoint:
			reason = "trivial read-only task does not benefit from hedge"
		default:
			reason = "difficulty/criticality below speculative hedge threshold"
		}
	}

	return SpeculativeHedgeDecision{
		TaskID:        in.TaskID,
		AllowHedge:    guard.AllowHedge,
		ExtraArms:     int(guard.ExtraArms),
		IdleSurplus:   int(guard.IdleSurplus),
		CriticalPath:  guard.CriticalPath,
		HedgeProb:     res.HedgeProb,
		PriorityScore: prio,
		Difficulty:    diffRes,
		ModelResult:   res,
		Reason:        reason,
	}
}

// SelectSpeculativeHedges ranks ready candidates by predicted difficulty and critical-path
// speedup potential, allocating extra hedge arms across surplus idle mesh slots.
func SelectSpeculativeHedges(idleMeshSlots, activeHedges, maxActiveHedges int, quotaTight bool, candidates []SpeculativeHedgeInput) []SpeculativeHedgeDecision {
	if len(candidates) == 0 || idleMeshSlots <= len(candidates) || quotaTight {
		return nil
	}
	if maxActiveHedges <= 0 {
		maxActiveHedges = 4
	}
	surplus := idleMeshSlots - len(candidates)
	remainingBudget := min(surplus, maxActiveHedges-max(0, activeHedges))
	if remainingBudget <= 0 {
		return nil
	}

	evals := make([]SpeculativeHedgeDecision, 0, len(candidates))
	for _, c := range candidates {
		c.IdleMeshSlots = idleMeshSlots
		c.ReadyNonHedgedTasks = len(candidates)
		c.ActiveHedges = activeHedges
		c.MaxActiveHedges = maxActiveHedges
		c.QuotaTight = quotaTight
		dec := EvaluateSpeculativeHedge(c)
		if dec.AllowHedge && dec.ExtraArms > 0 {
			evals = append(evals, dec)
		}
	}

	slices.SortStableFunc(evals, func(a, b SpeculativeHedgeDecision) int {
		if c := cmp.Compare(b.PriorityScore, a.PriorityScore); c != 0 {
			return c
		}
		return cmp.Compare(a.TaskID, b.TaskID)
	})

	selected := make([]SpeculativeHedgeDecision, 0, len(evals))
	for _, dec := range evals {
		if remainingBudget <= 0 {
			break
		}
		arms := min(dec.ExtraArms, remainingBudget)
		if arms <= 0 {
			continue
		}
		dec.ExtraArms = arms
		remainingBudget -= arms
		selected = append(selected, dec)
	}
	return selected
}

// ============================================================================
// Head 3: Conflict-Aware Space-Maker (DisjointPathEnvelope + Hedge-First Eviction)
// ============================================================================

// DisjointPathEnvelope declares the repository and normalized path boundaries
// owned by a task or swarm for non-conflicting multi-swarm scheduling.
type DisjointPathEnvelope struct {
	SwarmID    string   `json:"swarm_id,omitempty"`
	Repo       string   `json:"repo,omitempty"`
	OwnedPaths []string `json:"owned_paths,omitempty"`
	ReadPaths  []string `json:"read_paths,omitempty"`
	ReadOnly   bool     `json:"read_only,omitempty"`
}

// ConflictDetail identifies the colliding repo/paths when two envelopes overlap.
type ConflictDetail struct {
	Conflict bool   `json:"conflict"`
	PathA    string `json:"path_a,omitempty"`
	PathB    string `json:"path_b,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// NormalizeEnvelope returns a copy with clean slash-separated paths and repo slug.
func NormalizeEnvelope(env DisjointPathEnvelope) DisjointPathEnvelope {
	env.Repo = strings.TrimSpace(env.Repo)
	env.OwnedPaths = normalizeEnvelopePaths(env.OwnedPaths)
	env.ReadPaths = normalizeEnvelopePaths(env.ReadPaths)
	return env
}

func normalizeEnvelopePaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	out := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, raw := range paths {
		n := normalizeSinglePath(raw)
		if n == "" {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	return out
}

func normalizeSinglePath(raw string) string {
	p := strings.ReplaceAll(strings.TrimSpace(raw), `\`, "/")
	if p == "" {
		return ""
	}
	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}
	p = strings.TrimSuffix(p, "/")
	if p == "" {
		return "."
	}
	clean := path.Clean(p)
	if clean == "" {
		return "."
	}
	return clean
}

// EnvelopesConflict determines whether two DisjointPathEnvelopes overlap for write
// custody. Read-only envelopes and distinct repositories never write-conflict.
func EnvelopesConflict(a, b DisjointPathEnvelope) (bool, ConflictDetail) {
	na := NormalizeEnvelope(a)
	nb := NormalizeEnvelope(b)
	if na.ReadOnly || nb.ReadOnly {
		return false, ConflictDetail{Reason: "read_only envelope never write-conflicts"}
	}
	if na.Repo != "" && nb.Repo != "" && na.Repo != nb.Repo {
		return false, ConflictDetail{Reason: "distinct repositories"}
	}

	pathsA := na.OwnedPaths
	if len(pathsA) == 0 {
		pathsA = []string{"."}
	}
	pathsB := nb.OwnedPaths
	if len(pathsB) == 0 {
		pathsB = []string{"."}
	}

	for _, pa := range pathsA {
		for _, pb := range pathsB {
			if pathsOverlap(na.Repo, pa, nb.Repo, pb) {
				return true, ConflictDetail{
					Conflict: true,
					PathA:    pa,
					PathB:    pb,
					Reason:   "owned path envelopes overlap",
				}
			}
		}
	}
	return false, ConflictDetail{Reason: "strictly disjoint path envelopes"}
}

func pathsOverlap(repoA, pa, repoB, pb string) bool {
	if pa == pb || pa == "." || pb == "." {
		return true
	}
	hasGlobA := strings.ContainsAny(pa, "*?[")
	hasGlobB := strings.ContainsAny(pb, "*?[")
	if !hasGlobA && !hasGlobB && len(repoA) <= 128 && len(repoB) <= 128 && len(pa) <= 512 && len(pb) <= 512 {
		if hit, err := meshbalancef5.TryGuardPathConflict(repoA, pa, repoB, pb); err == nil {
			return hit
		}
	}
	if !hasGlobA && !hasGlobB {
		return isDirPrefix(pa, pb) || isDirPrefix(pb, pa)
	}
	return globPathsOverlap(pa, pb)
}

func isDirPrefix(parent, child string) bool {
	return len(parent) < len(child) && strings.HasPrefix(child, parent+"/")
}

func globPathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	aSegs := strings.Split(a, "/")
	bSegs := strings.Split(b, "/")
	aPlain := !strings.ContainsAny(a, "*?[")
	bPlain := !strings.ContainsAny(b, "*?[")
	return matchGlobSegsMemo(aSegs, bSegs, aPlain, bPlain)
}

func matchGlobSegsMemo(aSegs, bSegs []string, aPlain, bPlain bool) bool {
	n, m := len(aSegs), len(bSegs)
	cols := m + 1
	memo := make([]int8, (n+1)*(m+1)) // 0=unvisited, -1=false, 1=true
	var solve func(i, j int) bool
	solve = func(i, j int) bool {
		idx := i*cols + j
		if v := memo[idx]; v != 0 {
			return v > 0
		}
		res := false
		switch {
		case i == n && j == m:
			res = true
		case i < n && aSegs[i] == "**" && (solve(i+1, j) || (j < m && solve(i, j+1))):
			res = true
		case j < m && bSegs[j] == "**" && (solve(i, j+1) || (i < n && solve(i+1, j))):
			res = true
		case i == n:
			res = aPlain
		case j == m:
			res = bPlain
		case globSegTokensOverlap(aSegs[i], bSegs[j]) && solve(i+1, j+1):
			res = true
		}
		if res {
			memo[idx] = 1
		} else {
			memo[idx] = -1
		}
		return res
	}
	return solve(0, 0)
}

func globSegTokensOverlap(a, b string) bool {
	aGlob := strings.ContainsAny(a, "*?[")
	bGlob := strings.ContainsAny(b, "*?[")
	switch {
	case !aGlob && !bGlob:
		return a == b
	case aGlob && !bGlob:
		ok, err := path.Match(a, b)
		if err != nil {
			// Conservative fallback on malformed pattern syntax (e.g. unclosed '[').
			return true
		}
		return ok
	case !aGlob && bGlob:
		ok, err := path.Match(b, a)
		if err != nil {
			return true
		}
		return ok
	}

	if a == b || a == "*" || b == "*" {
		return true
	}
	// Reserve conservative handling when both tokens are globs and use character classes.
	if strings.ContainsRune(a, '[') || strings.ContainsRune(b, '[') {
		return true
	}
	ar := []rune(a)
	br := []rune(b)
	if len(ar) > 128 || len(br) > 128 {
		return true
	}
	// Exact rune DP intersection over literals, '?', and '*' (width <= 129 runes).
	cols := len(br) + 1
	prev := make([]bool, cols)
	curr := make([]bool, cols)
	prev[0] = true
	for j := 1; j <= len(br); j++ {
		if br[j-1] == '*' {
			prev[j] = prev[j-1]
		}
	}
	for i := 1; i <= len(ar); i++ {
		clear(curr)
		ac := ar[i-1]
		if ac == '*' {
			curr[0] = prev[0]
		}
		for j := 1; j <= len(br); j++ {
			bc := br[j-1]
			switch {
			case ac == '*' && bc == '*':
				curr[j] = prev[j] || curr[j-1] || prev[j-1]
			case ac == '*':
				curr[j] = prev[j] || curr[j-1]
			case bc == '*':
				curr[j] = curr[j-1] || prev[j]
			case ac == '?' || bc == '?' || ac == bc:
				curr[j] = prev[j-1]
			}
		}
		prev, curr = curr, prev
	}
	return prev[len(br)]
}

// InFlightSlot describes an active mesh slot evaluated by the Space-Maker head.
type InFlightSlot struct {
	SlotID             string               `json:"slot_id"`
	SwarmID            string               `json:"swarm_id"`
	TaskID             string               `json:"task_id"`
	NodeID             string               `json:"node_id"`
	Kind               int                  `json:"kind"` // SlotUniquePrimary | SlotLowPrioSaturation | SlotDuplicateHedge
	Envelope           DisjointPathEnvelope `json:"envelope"`
	ProgressRatio      float64              `json:"progress_ratio"`       // [0, 1]
	RemainingWorkRatio float64              `json:"remaining_work_ratio"` // [0, 1]
	IsCriticalPath     bool                 `json:"is_critical_path"`
	SlotPriority       float64              `json:"slot_priority"` // [0, 1] (0 = lowest value)
}

// EvictionCandidate records a ranked eviction candidate selected by Space-Maker.
type EvictionCandidate struct {
	Slot       InFlightSlot `json:"slot"`
	TierBand   int          `json:"tier_band"` // 2 = duplicate hedge, 1 = low-prio saturation
	RankScore  int64        `json:"rank_score"`
	ShedScore  float64      `json:"shed_score"`
	EvictTier  string       `json:"evict_tier"`
	SlotIndex  int          `json:"slot_index"`
}

// SpaceMakerPlan captures Head 3 conflict checks and hedge-first eviction choices.
type SpaceMakerPlan struct {
	IncomingConflict  bool                `json:"incoming_conflict"`
	ConflictDetails   []ConflictDetail    `json:"conflict_details,omitempty"`
	CanMakeSpace      bool                `json:"can_make_space"`
	NeededSlots       int                 `json:"needed_slots"`
	EvictCandidates   []EvictionCandidate `json:"evict_candidates,omitempty"`
	ShedHedgesCount   int                 `json:"shed_hedges_count"`
	ShedLowPrioCount  int                 `json:"shed_low_prio_count"`
	UniqueProtected   int                 `json:"unique_protected"`
	ShortfallSlots    int                 `json:"shortfall_slots"`
}

// RankEvictionCandidates checks whether incoming conflicts with any active slot's
// DisjointPathEnvelope. If strictly disjoint, it evaluates Head 3 .f32 + Fari 5
// guard_rank_eviction_slots to shed lowest-value duplicate speculative hedges first,
// then low-priority saturation slots, while NEVER aborting unique primary work.
func RankEvictionCandidates(incoming DisjointPathEnvelope, neededSlots int, inFlight []InFlightSlot) SpaceMakerPlan {
	if neededSlots <= 0 {
		return SpaceMakerPlan{CanMakeSpace: true, NeededSlots: 0}
	}
	var conflicts []ConflictDetail
	var activeHedges, uniqueProtected int
	for _, s := range inFlight {
		if s.Kind == SlotDuplicateHedge {
			activeHedges++
		}
		if s.Kind == SlotUniquePrimary {
			uniqueProtected++
		}
		if hit, det := EnvelopesConflict(incoming, s.Envelope); hit {
			conflicts = append(conflicts, det)
		}
	}
	if len(conflicts) > 0 {
		return SpaceMakerPlan{
			IncomingConflict: true,
			ConflictDetails:  conflicts,
			CanMakeSpace:     false,
			NeededSlots:      neededSlots,
			UniqueProtected:  uniqueProtected,
			ShortfallSlots:   neededSlots,
		}
	}

	shedScores := make([]float64, len(inFlight))
	f5Slots := make([]meshbalancef5.EvictionSlotIn, 0, len(inFlight))
	for i, s := range inFlight {
		res, _ := Predict(Features{
			ActiveHedges:        activeHedges,
			IncomingAsyncDemand: neededSlots,
			PathOverlapRatio:    0,
			SlotPriority:        s.SlotPriority,
			IsArticulationPoint: s.IsCriticalPath,
		})
		shedScores[i] = res.ShedScore

		progPct := int64(math.Round(clamp01(s.ProgressRatio) * 100.0))
		remPct := int64(math.Round(clamp01(s.RemainingWorkRatio) * 100.0))
		if s.RemainingWorkRatio == 0 && s.ProgressRatio > 0 {
			remPct = 100 - progPct
		}
		shedBps, err := meshbalancef5.TryProbToBps(res.ShedScore)
		if err != nil {
			shedBps = int64(math.Round(clamp01(res.ShedScore) * 10000.0))
		}
		f5Slots = append(f5Slots, meshbalancef5.EvictionSlotIn{
			OrigIdx:           int64(i),
			SlotKind:          int64(s.Kind),
			ConflictsIncoming: false,
			ProgressPct:       progPct,
			RemainingPct:      remPct,
			ModelShedBps:      shedBps,
			IsCriticalPath:    s.IsCriticalPath,
		})
	}

	var ranked []EvictionCandidate
	var shedHedges, shedLowPrio int

	if len(f5Slots) <= 256 {
		out, err := meshbalancef5.TryGuardRankEvictionSlots(f5Slots, int64(neededSlots))
		if err == nil && out.ErrCode == 0 {
			ranked = make([]EvictionCandidate, 0, len(out.RankedIndices))
			for k, origIdx := range out.RankedIndices {
				idx := int(origIdx)
				if idx < 0 || idx >= len(inFlight) {
					continue
				}
				tier := int(out.RankedTiers[k])
				ranked = append(ranked, EvictionCandidate{
					Slot:      inFlight[idx],
					TierBand:  tier,
					RankScore: out.RankedScores[k],
					ShedScore: shedScores[idx],
					EvictTier: evictTierFromIdx(tier),
					SlotIndex: idx,
				})
			}
			shedHedges = int(out.ShedHedges)
			shedLowPrio = int(out.ShedLowPrio)
		}
	}

	if ranked == nil && len(f5Slots) > 0 {
		for _, f5s := range f5Slots {
			r, err := meshbalancef5.TryGuardEvictionRank(f5s)
			if err != nil || !r.Evictable {
				continue
			}
			idx := int(f5s.OrigIdx)
			tier := int(r.TierBand)
			ranked = append(ranked, EvictionCandidate{
				Slot:      inFlight[idx],
				TierBand:  tier,
				RankScore: r.RankScore,
				ShedScore: shedScores[idx],
				EvictTier: evictTierFromIdx(tier),
				SlotIndex: idx,
			})
		}
		slices.SortStableFunc(ranked, func(a, b EvictionCandidate) int {
			if c := cmp.Compare(b.RankScore, a.RankScore); c != 0 {
				return c
			}
			return cmp.Compare(a.SlotIndex, b.SlotIndex)
		})
		if len(ranked) > neededSlots {
			ranked = ranked[:neededSlots]
		}
		for _, c := range ranked {
			if c.TierBand == SlotDuplicateHedge {
				shedHedges++
			} else if c.TierBand == SlotLowPrioSaturation {
				shedLowPrio++
			}
		}
	}

	shortfall := max(0, neededSlots-len(ranked))
	return SpaceMakerPlan{
		IncomingConflict: false,
		CanMakeSpace:     len(ranked) >= neededSlots,
		NeededSlots:      neededSlots,
		EvictCandidates:  ranked,
		ShedHedgesCount:  shedHedges,
		ShedLowPrioCount: shedLowPrio,
		UniqueProtected:  uniqueProtected,
		ShortfallSlots:   shortfall,
	}
}

func dotSlice(w, x []float32, b float32) float32 {
	sum := b
	for i := range x {
		sum += w[i] * x[i]
	}
	return sum
}

func sigmoid64(x float64) float64 {
	if x >= 0 {
		return 1.0 / (1.0 + math.Exp(-x))
	}
	z := math.Exp(x)
	return z / (1.0 + z)
}

func softmax3(logits [3]float64) [3]float64 {
	m := logits[0]
	for _, v := range logits[1:] {
		if v > m {
			m = v
		}
	}
	var out [3]float64
	var sum float64
	for i, v := range logits {
		e := math.Exp(v - m)
		out[i] = e
		sum += e
	}
	if sum > 0 {
		for i := range out {
			out[i] /= sum
		}
	}
	return out
}

func argmax3(p [3]float64) int {
	best := 0
	if p[1] > p[best] {
		best = 1
	}
	if p[2] > p[best] {
		best = 2
	}
	return best
}

func fillActionFromIdx(idx int) string {
	switch idx {
	case 1:
		return FillActionLocal
	case 2:
		return FillActionRemoteMesh
	default:
		return FillActionSkip
	}
}

func evictTierFromIdx(idx int) string {
	switch idx {
	case SlotLowPrioSaturation:
		return EvictTierShedLowPrioSlot
	case SlotDuplicateHedge:
		return EvictTierShedDuplicateHedge
	default:
		return EvictTierRetainUnique
	}
}

func boolF64(b bool, t, f float64) float64 {
	if b {
		return t
	}
	return f
}
