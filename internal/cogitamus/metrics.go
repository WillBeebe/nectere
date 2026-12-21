package cogitamus

import (
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type operationMeter struct {
	calls     telemetry.DurationHist
	inference telemetry.DurationHist
	errors    atomic.Uint64
}

var operations [contextArbiterV2Op + 1]operationMeter
var readersInFlight atomic.Int64
var peakInFlight atomic.Int64
var voteRounds atomic.Uint64
var dividedVotes atomic.Uint64
var settledPairs, thirdReads, swarmTraversals, swarmBranches atomic.Uint64

type SwarmGraphStats struct {
	BranchLimit  int    `json:"branch_limit"`
	Traversals   uint64 `json:"traversals"`
	Branches     uint64 `json:"branches"`
	SettledPairs uint64 `json:"settled_pairs"`
	ThirdReads   uint64 `json:"third_reads"`
}

var nativeKeepComparisons [4]atomic.Uint64

// ObserveNativeKeep records the resident model's recommendation at a Codex
// checkpoint where the native driver continued at its existing effort.
func ObserveNativeKeep(action string) {
	if telemetry.IsDisabled() {
		return
	}
	switch action {
	case "keep":
		nativeKeepComparisons[0].Add(1)
	case "taper_thinking":
		nativeKeepComparisons[1].Add(1)
	case "taper_model":
		nativeKeepComparisons[2].Add(1)
	case "escalate":
		nativeKeepComparisons[3].Add(1)
	}
}

type OperationStats struct {
	SignedRoundTrip telemetry.DurationHistSnapshot `json:"signed_round_trip"`
	Inference       telemetry.DurationHistSnapshot `json:"inference"`
	Errors          uint64                         `json:"errors"`
}

type RuntimeStats struct {
	SwarmGraph            SwarmGraphStats           `json:"swarm_graph"`
	NativeKeepComparisons map[string]uint64         `json:"codex_native_keep_comparisons"`
	Operations            map[string]OperationStats `json:"operations"`
	ListenerWeightBytes   int                       `json:"listener_weight_bytes"`
	StartWeightBytes      int                       `json:"start_weight_bytes"`
	TaperV2WeightBytes          int                       `json:"taper_v2_weight_bytes"`
	StartV2WeightBytes          int                       `json:"start_v2_weight_bytes"`
	CostV2WeightBytes           int                       `json:"cost_v2_weight_bytes"`
	ArbiterWeightBytes          int                       `json:"arbiter_weight_bytes"`
	ContextAdmissionWeightBytes int                       `json:"context_admission_weight_bytes"`
	ContextValueWeightBytes     int                       `json:"context_value_weight_bytes"`
	ContextTaperWeightBytes     int                       `json:"context_taper_weight_bytes"`
	ContextRestoreWeightBytes   int                       `json:"context_restore_weight_bytes"`
	ContextAffinityWeightBytes  int                       `json:"context_affinity_weight_bytes"`
	ContextArbiterV2WeightBytes int                       `json:"context_arbiter_v2_weight_bytes"`
	GraphReadoutBytes           int                       `json:"graph_readout_bytes"`
	GraphReaders          int                       `json:"graph_readers"`
	InFlight              int64                     `json:"in_flight"`
	PeakInFlight          int64                     `json:"peak_in_flight"`
	VoteRounds            uint64                    `json:"vote_rounds"`
	DividedVotes          uint64                    `json:"divided_votes"`
}

func beginConsult() {
	n := readersInFlight.Add(1)
	for prior := peakInFlight.Load(); n > prior && !peakInFlight.CompareAndSwap(prior, n); prior = peakInFlight.Load() {
	}
}

func endConsult(op uint16, start time.Time, err error) {
	readersInFlight.Add(-1)
	m := &operations[op]
	m.calls.Observe(time.Since(start))
	if err != nil {
		m.errors.Add(1)
	}
}

// Stats counts protocol exchanges by operation without retaining call IDs or
// per-worker labels. Weight sizes describe the embedded payload only.
func Stats() RuntimeStats {
	s := RuntimeStats{
		Operations:                  make(map[string]OperationStats, 15),
		ListenerWeightBytes:         len(checkpoint),
		StartWeightBytes:            len(startCheckpoint),
		TaperV2WeightBytes:          len(taperV2Checkpoint),
		StartV2WeightBytes:          len(startV2Checkpoint),
		CostV2WeightBytes:           len(costV2Checkpoint),
		ArbiterWeightBytes:          len(arbiterCheckpoint),
		ContextAdmissionWeightBytes: len(contextAdmissionCheckpoint),
		ContextValueWeightBytes:     len(contextValueCheckpoint),
		ContextTaperWeightBytes:     len(contextTaperCheckpoint),
		ContextRestoreWeightBytes:   len(contextRestoreCheckpoint),
		ContextAffinityWeightBytes:  len(contextAffinityCheckpoint),
		ContextArbiterV2WeightBytes: len(contextArbiterV2Checkpoint),
		GraphReadoutBytes:           len(graphWeights),
		GraphReaders:        3,
		InFlight:            readersInFlight.Load(),
		PeakInFlight:        peakInFlight.Load(),
		VoteRounds:          voteRounds.Load(),
		DividedVotes:        dividedVotes.Load(),
		SwarmGraph: SwarmGraphStats{
			BranchLimit:  MaxSwarmBranches,
			Traversals:   swarmTraversals.Load(),
			Branches:     swarmBranches.Load(),
			SettledPairs: settledPairs.Load(),
			ThirdReads:   thirdReads.Load(),
		},
	}
	s.NativeKeepComparisons = make(map[string]uint64, len(nativeKeepComparisons))
	for i, action := range []string{"keep", "taper_thinking", "taper_model", "escalate"} {
		s.NativeKeepComparisons[action] = nativeKeepComparisons[i].Load()
	}
	for op, name := range map[uint16]string{
		taperOp: "taper", promoteOp: "promotion", exploreOp: "explore", startOp: "start", costOp: "cost",
		taperV2Op: "taper_v2", startV2Op: "start_v2", costV2Op: "cost_v2", arbiterOp: "arbiter",
		contextAdmissionOp: "context_admission_v1",
		contextValueOp:     "context_value_v1",
		contextTaperOp:     "context_taper_v1",
		contextRestoreOp:   "context_restore_v1",
		contextAffinityOp:  "context_affinity_v1",
		contextArbiterV2Op: "context_arbiter_v2",
	} {
		m := &operations[op]
		s.Operations[name] = OperationStats{SignedRoundTrip: m.calls.Snapshot(), Inference: m.inference.Snapshot(), Errors: m.errors.Load()}
	}
	return s
}
