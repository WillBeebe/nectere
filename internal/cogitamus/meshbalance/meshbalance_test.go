package meshbalance

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"go/parser"
	"go/token"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func TestEncodeFeaturesNormalizedAndZeroProse(t *testing.T) {
	t.Parallel()
	cases := []Features{
		{},
		{
			ReadyTasks:          -5,
			IdleMeshSlots:       -2,
			RemoteFreeSlots:     -1,
			LocalBusyRatio:      math.NaN(),
			PeerHealthScore:     math.Inf(-1),
			PeerCapacityNorm:    -0.5,
			PeerRTTMS:           -100,
			DifficultyScore:     math.NaN(),
			DownstreamFanout:    -2,
			ReworkRisk:          -1,
			ActiveHedges:        -3,
			IncomingAsyncDemand: -1,
			PathOverlapRatio:    math.NaN(),
			SlotPriority:        -0.2,
		},
		{
			ReadyTasks:          999,
			IdleMeshSlots:       999,
			RemoteFreeSlots:     999,
			LocalBusyRatio:      5.0,
			PeerHealthScore:     math.Inf(1),
			PeerCapacityNorm:    3.0,
			PeerRTTMS:           999999,
			DifficultyScore:     500,
			CompileHeavy:        true,
			IsArticulationPoint: true,
			DownstreamFanout:    99,
			ReworkRisk:          2.0,
			ActiveHedges:        99,
			IncomingAsyncDemand: 99,
			PathOverlapRatio:    10.0,
			SlotPriority:        9.0,
		},
	}

	for ci, tc := range cases {
		vec := tc.EncodeFeatures()
		for i, v := range vec {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) || v < 0 || v > 1 {
				t.Fatalf("case %d feature[%d] out of [0,1]: %v", ci, i, v)
			}
		}
	}

	names := FeatureNames()
	if len(names) != NumFeatures {
		t.Fatalf("expected %d feature names, got %d", NumFeatures, len(names))
	}
	for i, n := range names {
		if strings.TrimSpace(n) == "" {
			t.Fatalf("empty feature name at %d", i)
		}
	}
}

func TestEmbeddedModelCodecAndFallback(t *testing.T) {
	t.Parallel()
	raw := EmbeddedBytes()
	if len(raw) == 0 || len(raw) >= 64*1024 {
		t.Fatalf("unexpected embedded meshbalance_v1.f32 size: %d bytes", len(raw))
	}
	mdl, err := DecodeModel(raw)
	if err != nil {
		t.Fatalf("DecodeModel(embedded): %v", err)
	}
	reencoded, err := EncodeModel(mdl)
	if err != nil {
		t.Fatalf("EncodeModel: %v", err)
	}
	if !bytes.Equal(raw, reencoded) {
		t.Fatalf("EncodeModel/DecodeModel round-trip mismatch")
	}
	if len(ModelSHA256()) != 64 || !strings.HasPrefix(ModelID(), "cogitamus-meshbalance-v1-") {
		t.Fatalf("unexpected ModelID/SHA: id=%q sha=%q", ModelID(), ModelSHA256())
	}
	if len(PolicySourceSHA256()) != 64 {
		t.Fatalf("unexpected PolicySourceSHA256: %q", PolicySourceSHA256())
	}

	for _, bad := range [][]byte{nil, {}, []byte("badmagic"), raw[:modelHeaderBytes]} {
		if _, err := DecodeModel(bad); err == nil {
			t.Fatalf("expected DecodeModel error for len=%d", len(bad))
		}
		fb, pErr := PredictFromBytes(bad, Features{
			ReadyTasks:       4,
			IdleMeshSlots:    6,
			RemoteFreeSlots:  4,
			PeerHealthScore:  0.9,
			PeerCapacityNorm: 0.8,
			CompileHeavy:     true,
			DifficultyScore:  75,
		})
		if pErr != nil {
			t.Fatalf("PredictFromBytes unexpected error: %v", pErr)
		}
		if !fb.FallbackUsed || fb.FillAction == FillActionSkip || fb.ModelID != fallbackModelID {
			t.Fatalf("expected valid deterministic fallback, got %+v", fb)
		}
	}

	// NaN tensor weight must be rejected.
	corruptNaN := append([]byte(nil), raw...)
	corruptNaN[modelHeaderBytes] = 0xff
	corruptNaN[modelHeaderBytes+1] = 0xff
	corruptNaN[modelHeaderBytes+2] = 0xff
	corruptNaN[modelHeaderBytes+3] = 0x7f
	if _, err := DecodeModel(corruptNaN); err == nil {
		t.Fatal("expected DecodeModel to reject NaN weight")
	}
}

func TestRuntimeLayer3OverrideEnvAndSymlinkRejection(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		ResetActiveModel()
	})
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	t.Setenv("NECTERE_COGITO_TRUST_PUBKEY", "")
	t.Setenv("NECTERE_COGITO_OVERLAY_PIN_SHA256", "")
	baseSHA := ModelSHA256()

	dir := t.TempDir()
	mdl, err := DecodeModel(EmbeddedBytes())
	if err != nil {
		t.Fatalf("DecodeModel: %v", err)
	}
	// Mutate one bias slightly to yield a distinct valid runtime SHA256.
	mdl.B1[0] += 0.001
	overrideBytes, err := EncodeModel(mdl)
	if err != nil {
		t.Fatalf("EncodeModel override: %v", err)
	}
	sum := sha256.Sum256(overrideBytes)
	overrideSHA := hex.EncodeToString(sum[:])
	if overrideSHA == baseSHA {
		t.Fatal("expected distinct override SHA256")
	}

	modelPath := filepath.Join(dir, ModelFilename)
	if err := os.WriteFile(modelPath, overrideBytes, 0o644); err != nil {
		t.Fatalf("write override model: %v", err)
	}

	// 1. No manifest and no external pin (WITHOUT sidecar): must fail closed to embedded.
	t.Setenv(EnvModelDir, dir)
	used, err := ReloadRuntimeFromEnv()
	if !errors.Is(err, overlay.ErrUntrustedBundle) || used {
		t.Fatalf("expected untrusted rejection without sidecar, got used=%v err=%v", used, err)
	}
	if ModelSHA256() != baseSHA || RuntimeStatus().UsingOverride {
		t.Fatalf("expected embedded fallback without anchor: sha=%s status=%+v", ModelSHA256(), RuntimeStatus())
	}
	if _, err := LoadRuntimeFromDir(dir); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("LoadRuntimeFromDir without anchor/sidecar = %v, want ErrUntrustedBundle", err)
	}

	// 2. Colocated .sha256 sidecar alone is diagnostic-only and must NOT grant trust.
	shaPath := modelPath + ".sha256"
	if err := os.WriteFile(shaPath, []byte(overrideSHA+"  "+ModelFilename+"\n"), 0o644); err != nil {
		t.Fatalf("write sha sidecar: %v", err)
	}
	used, err = ReloadRuntimeFromEnv()
	if !errors.Is(err, overlay.ErrUntrustedBundle) || used {
		t.Fatalf("expected untrusted rejection with sidecar-only, got used=%v err=%v", used, err)
	}
	if ModelSHA256() != baseSHA || RuntimeStatus().UsingOverride || RuntimeStatus().FallbackReason != "untrusted_provenance" {
		t.Fatalf("sidecar alone must not install override: sha=%s status=%+v", ModelSHA256(), RuntimeStatus())
	}
	if _, err := LoadRuntimeFromDir(dir); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("LoadRuntimeFromDir with sidecar-only = %v, want ErrUntrustedBundle", err)
	}

	// 3. External NECTERE_MODEL_PINS admits override and stays diagnostic-independent of sidecar.
	if err := os.WriteFile(shaPath, []byte(strings.Repeat("a", 64)+"  "+ModelFilename+"\n"), 0o644); err != nil {
		t.Fatalf("write mismatched diagnostic sidecar: %v", err)
	}
	t.Setenv(overlay.EnvModelPins, ModelFilename+"="+overrideSHA)
	used, err = ReloadRuntimeFromEnv()
	if err != nil || !used {
		t.Fatalf("ReloadRuntimeFromEnv with pin = (%v, %v), want (true, nil)", used, err)
	}
	if st := RuntimeStatus(); ModelSHA256() != overrideSHA || !st.UsingOverride || !st.Verified {
		t.Fatalf("active SHA256=%s status=%+v, want overrideSHA=%s", ModelSHA256(), st, overrideSHA)
	}
	if m, lErr := LoadRuntimeFromDir(dir); lErr != nil || m == nil || m.SHA256 != overrideSHA {
		t.Fatalf("LoadRuntimeFromDir with env pin failed: m=%v err=%v", m, lErr)
	}

	// 4. Kill-switch "builtin" must revert to embedded weights.
	t.Setenv(EnvModelDir, "builtin")
	used, err = ReloadRuntimeFromEnv()
	if err != nil || used {
		t.Fatalf("builtin kill-switch = (%v, %v), want (false, nil)", used, err)
	}
	if st := RuntimeStatus(); ModelSHA256() != baseSHA || st.UsingOverride || st.FallbackReason != "forced_builtin" {
		t.Fatalf("after builtin reset SHA256=%s status=%+v, want %s", ModelSHA256(), st, baseSHA)
	}

	// 5. External pin mismatch must fail closed and revert to embedded.
	t.Setenv(overlay.EnvModelPins, ModelFilename+"="+strings.Repeat("a", 64))
	t.Setenv(EnvModelDir, dir)
	used, err = ReloadRuntimeFromEnv()
	if !errors.Is(err, overlay.ErrUntrustedBundle) || used {
		t.Fatalf("expected ErrUntrustedBundle on pin mismatch, got used=%v err=%v", used, err)
	}
	if ModelSHA256() != baseSHA || RuntimeStatus().UsingOverride {
		t.Fatalf("failed reload should revert to baseSHA, got %s (%+v)", ModelSHA256(), RuntimeStatus())
	}

	// 6. Symlink on model path must be refused.
	symDir := t.TempDir()
	symModel := filepath.Join(symDir, ModelFilename)
	if err := os.Symlink(modelPath, symModel); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := LoadRuntimeFromDir(symDir); !errors.Is(err, ErrSymlinkRejected) || !errors.Is(err, overlay.ErrSymlinkRejected) {
		t.Fatalf("expected ErrSymlinkRejected, got %v", err)
	}
}

func TestHead1EagerTurn1CapacityFiller(t *testing.T) {
	t.Cleanup(ResetActiveModel)

	// Zero ready tasks or zero slots -> skip.
	skipZero := EvaluateEagerFill(EagerFillInput{
		Features:         Features{ReadyTasks: 0, IdleMeshSlots: 4, RemoteFreeSlots: 2},
		LocalFreeSlots:   2,
		RemoteFreeSlots:  2,
		HealthyPeers:     1,
		RemoteCapacityOK: true,
	})
	if skipZero.Action != FillActionSkip || skipZero.TargetSlots != 0 || skipZero.SaturateTurn1 {
		t.Fatalf("expected skip on zero ready tasks, got %+v", skipZero)
	}

	// Compile-heavy task with busy local + healthy high-cap remote -> remote_mesh_fill.
	heavyRemote := EvaluateEagerFill(EagerFillInput{
		Features: Features{
			ReadyTasks:       6,
			IdleMeshSlots:    8,
			RemoteFreeSlots:  6,
			LocalBusyRatio:   0.65,
			PeerHealthScore:  0.95,
			PeerCapacityNorm: 0.90,
			PeerRTTMS:        45,
			DifficultyScore:  80,
			CompileHeavy:     true,
		},
		LocalFreeSlots:   2,
		RemoteFreeSlots:  6,
		HealthyPeers:     2,
		RemoteCapacityOK: true,
		MaxTurn1Fanout:   12,
	})
	if heavyRemote.Action != FillActionRemoteMesh || !heavyRemote.PreferRemote || !heavyRemote.SaturateTurn1 || heavyRemote.TargetSlots != 6 {
		t.Fatalf("expected remote_mesh_fill saturating 6 slots, got %+v", heavyRemote)
	}

	// Turn-1 full mesh saturation: immediately fills all healthy slots up to task count,
	// placing heavy tasks on high-capacity healthy remote peers and light tasks on local,
	// while ignoring unhealthy peers.
	nodes := []MeshNodeState{
		{NodeID: "local", IsLocal: true, Healthy: true, FreeSlots: 2, CapacityNorm: 0.55, HealthScore: 1.0, RTTMS: 1, BusyRatio: 0.50},
		{NodeID: "peer-fast", IsLocal: false, Healthy: true, FreeSlots: 3, CapacityNorm: 0.95, HealthScore: 0.98, RTTMS: 30, BusyRatio: 0.10},
		{NodeID: "peer-sick", IsLocal: false, Healthy: false, FreeSlots: 8, CapacityNorm: 1.0, HealthScore: 0.10, RTTMS: 5000, BusyRatio: 0.95},
	}
	tasks := []FillTaskCandidate{
		{
			TaskID: "heavy-1",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 6, DistinctSubreposCount: 3, EstimatedLOCBucket: 3,
				TouchesGoFiles: true, TouchesFariFiles: true, TouchesTests: true,
				IsArticulationPoint: true, DepFanOut: 4, RepoMedianCompileMS: 60000,
			},
			DownstreamFanout: 4,
		},
		{
			TaskID: "heavy-2",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 5, DistinctSubreposCount: 2, EstimatedLOCBucket: 3,
				TouchesGoFiles: true, TouchesGoModOrCI: true,
			},
			DownstreamFanout: 2,
		},
		{
			TaskID: "light-1",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 1, DistinctSubreposCount: 1, ReadOnly: true,
			},
		},
		{
			TaskID: "light-2",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 1, DistinctSubreposCount: 1, ReadOnly: true,
			},
		},
		{
			TaskID: "light-3",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 1, DistinctSubreposCount: 1, ReadOnly: true,
			},
		},
	}
	plan := PlanTurn1Saturation(nodes, tasks, 12)
	if plan.TotalFreeSlots != 5 || plan.AssignedSlots != 5 || !plan.Saturated {
		t.Fatalf("expected immediate Turn-1 saturation of all 5 tasks across 5 healthy slots, got %+v", plan)
	}
	byTask := make(map[string]Turn1Assignment, len(plan.Assignments))
	for _, a := range plan.Assignments {
		if a.NodeID == "peer-sick" {
			t.Fatalf("unhealthy peer assigned task: %+v", a)
		}
		byTask[a.TaskID] = a
	}
	if byTask["heavy-1"].NodeID != "peer-fast" || byTask["heavy-2"].NodeID != "peer-fast" {
		t.Fatalf("expected heavy tasks routed to peer-fast, got heavy-1=%+v heavy-2=%+v", byTask["heavy-1"], byTask["heavy-2"])
	}
	if byTask["light-1"].NodeID != "local" || byTask["light-2"].NodeID != "local" {
		t.Fatalf("expected light-1/light-2 routed to remaining local capacity, got light-1=%+v light-2=%+v", byTask["light-1"], byTask["light-2"])
	}
	if byTask["light-3"].NodeID != "peer-fast" {
		t.Fatalf("expected overflow light-3 to saturate remaining remote peer-fast slot, got %+v", byTask["light-3"])
	}
}

func TestHead2SpeculativeSpeedHedge(t *testing.T) {
	t.Cleanup(ResetActiveModel)

	critFeatures := difficulty.Features{
		OwnedPathsCount:       6,
		DistinctSubreposCount: 3,
		EstimatedLOCBucket:    3,
		TouchesGoFiles:        true,
		TouchesFariFiles:      true,
		TouchesTests:          true,
		DepFanIn:              3,
		DepFanOut:             4,
		IsArticulationPoint:   true,
		GraphDepth:            3,
		DDPPrior:              1.5,
		RepoMedianCompileMS:   60000,
		RepoReworkRate:        0.4,
		PathChurnRate:         0.5,
		WitnessCount:          2,
	}

	// 1. Critical articulation-point task with idle surplus -> speculative hedge approved.
	on := EvaluateSpeculativeHedge(SpeculativeHedgeInput{
		TaskID:              "crit-1",
		DifficultyFeatures:  critFeatures,
		IdleMeshSlots:       6,
		ReadyNonHedgedTasks: 2,
		ActiveHedges:        0,
		MaxActiveHedges:     4,
		RemoteFreeSlots:     4,
		LocalBusyRatio:      0.4,
		PeerHealthScore:     0.9,
		PeerCapacityNorm:    0.85,
		PeerRTTMS:           40,
		DownstreamFanout:    4,
		ReworkRisk:          0.35,
	})
	if !on.AllowHedge || on.ExtraArms < 1 || on.IdleSurplus != 4 || !on.CriticalPath || on.Difficulty.ClampedScore < 70 {
		t.Fatalf("expected speculative hedge approved for critical task with surplus, got %+v", on)
	}

	// 2. No idle surplus (idle <= ready) -> fail-closed.
	noSurplus := EvaluateSpeculativeHedge(SpeculativeHedgeInput{
		TaskID:              "crit-1",
		DifficultyFeatures:  critFeatures,
		IdleMeshSlots:       2,
		ReadyNonHedgedTasks: 2,
		MaxActiveHedges:     4,
	})
	if noSurplus.AllowHedge || noSurplus.ExtraArms != 0 {
		t.Fatalf("expected no hedge when idle <= ready, got %+v", noSurplus)
	}

	// 3. Path conflict risk -> fail-closed.
	conflict := EvaluateSpeculativeHedge(SpeculativeHedgeInput{
		TaskID:              "crit-1",
		DifficultyFeatures:  critFeatures,
		IdleMeshSlots:       8,
		ReadyNonHedgedTasks: 2,
		MaxActiveHedges:     4,
		PathConflictRisk:    true,
	})
	if conflict.AllowHedge {
		t.Fatalf("expected no hedge on path conflict risk, got %+v", conflict)
	}

	// 4. Quota tight -> fail-closed.
	quotaTight := EvaluateSpeculativeHedge(SpeculativeHedgeInput{
		TaskID:              "crit-1",
		DifficultyFeatures:  critFeatures,
		IdleMeshSlots:       8,
		ReadyNonHedgedTasks: 2,
		MaxActiveHedges:     4,
		QuotaTight:          true,
	})
	if quotaTight.AllowHedge {
		t.Fatalf("expected no hedge when quota is tight, got %+v", quotaTight)
	}

	// 5. Trivial read-only task -> no hedge.
	roTrivial := EvaluateSpeculativeHedge(SpeculativeHedgeInput{
		TaskID:              "ro-1",
		DifficultyFeatures:  difficulty.Features{OwnedPathsCount: 1, DistinctSubreposCount: 1, ReadOnly: true},
		IdleMeshSlots:       8,
		ReadyNonHedgedTasks: 1,
		MaxActiveHedges:     4,
	})
	if roTrivial.AllowHedge {
		t.Fatalf("expected no hedge for trivial read-only task, got %+v", roTrivial)
	}

	// 6. SelectSpeculativeHedges ranks critical task ahead of medium task within budget.
	sel := SelectSpeculativeHedges(5, 0, 3, false, []SpeculativeHedgeInput{
		{
			TaskID:             "ro-1",
			DifficultyFeatures: difficulty.Features{OwnedPathsCount: 1, DistinctSubreposCount: 1, ReadOnly: true},
		},
		{
			TaskID:             "crit-1",
			DifficultyFeatures: critFeatures,
			RemoteFreeSlots:    3,
			PeerHealthScore:    0.9,
			PeerCapacityNorm:   0.85,
			DownstreamFanout:   4,
		},
	})
	if len(sel) != 1 || sel[0].TaskID != "crit-1" || sel[0].ExtraArms < 1 {
		t.Fatalf("expected crit-1 selected for speculative hedge, got %+v", sel)
	}
}

func TestHead3ConflictAwareSpaceMaker(t *testing.T) {
	t.Cleanup(ResetActiveModel)

	// DisjointPathEnvelope overlap checks.
	if hit, _ := EnvelopesConflict(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/cogitamus/meshbalance"}},
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/cogitamus/cmd/train-meshbalance"}},
	); hit {
		t.Fatal("expected sibling directories to be disjoint")
	}
	if hit, _ := EnvelopesConflict(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/cogitamus"}},
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/cogitamus/meshbalance/model.go"}},
	); !hit {
		t.Fatal("expected parent directory to conflict with child file")
	}
	if hit, _ := EnvelopesConflict(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/*.go"}},
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/a.go"}},
	); !hit {
		t.Fatal("expected wildcard *.go to conflict with sibling .go file")
	}
	if hit, _ := EnvelopesConflict(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/*.go"}},
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/sub/a.go"}},
	); hit {
		t.Fatal("expected non-recursive *.go not to conflict with nested subdirectory file")
	}
	if hit, _ := EnvelopesConflict(
		DisjointPathEnvelope{Repo: "repo-alpha", OwnedPaths: []string{"internal/a.go"}},
		DisjointPathEnvelope{Repo: "repo-beta", OwnedPaths: []string{"internal/a.go"}},
	); hit {
		t.Fatal("expected distinct repos to be strictly disjoint")
	}
	if hit, _ := EnvelopesConflict(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/a.go"}, ReadOnly: true},
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/a.go"}},
	); hit {
		t.Fatal("expected read-only envelope not to write-conflict")
	}

	inFlight := []InFlightSlot{
		{
			SlotID:             "slot-unique",
			SwarmID:            "swm-1",
			TaskID:             "t-unique",
			Kind:               SlotUniquePrimary,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/a.go"}},
			ProgressRatio:      0.10,
			RemainingWorkRatio: 0.90,
			SlotPriority:       0.95,
		},
		{
			SlotID:             "slot-low-prio",
			SwarmID:            "swm-1",
			TaskID:             "t-sat",
			Kind:               SlotLowPrioSaturation,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/b.go"}},
			ProgressRatio:      0.20,
			RemainingWorkRatio: 0.80,
			SlotPriority:       0.35,
		},
		{
			SlotID:             "slot-hedge-late",
			SwarmID:            "swm-1",
			TaskID:             "t-crit-hedge-1",
			Kind:               SlotDuplicateHedge,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/c.go"}},
			ProgressRatio:      0.70,
			RemainingWorkRatio: 0.30,
			SlotPriority:       0.15,
		},
		{
			SlotID:             "slot-hedge-early",
			SwarmID:            "swm-1",
			TaskID:             "t-crit-hedge-2",
			Kind:               SlotDuplicateHedge,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/d.go"}},
			ProgressRatio:      0.05,
			RemainingWorkRatio: 0.95,
			SlotPriority:       0.08,
		},
	}

	// Conflicting incoming graph must abort space-making without shedding any slot.
	conflictPlan := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/a.go"}},
		1,
		inFlight,
	)
	if !conflictPlan.IncomingConflict || conflictPlan.CanMakeSpace || len(conflictPlan.EvictCandidates) != 0 {
		t.Fatalf("expected conflicting incoming envelope to prevent space-making, got %+v", conflictPlan)
	}

	// Disjoint incoming graph requesting 3 slots: must shed both duplicate hedges FIRST
	// (earliest progress first), then low-priority saturation slot, NEVER slot-unique.
	okPlan := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/cogitamus/meshbalance"}},
		3,
		inFlight,
	)
	if okPlan.IncomingConflict || !okPlan.CanMakeSpace || okPlan.ShedHedgesCount != 2 || okPlan.ShedLowPrioCount != 1 {
		t.Fatalf("unexpected SpaceMakerPlan: %+v", okPlan)
	}
	if len(okPlan.EvictCandidates) != 3 ||
		okPlan.EvictCandidates[0].Slot.SlotID != "slot-hedge-early" ||
		okPlan.EvictCandidates[1].Slot.SlotID != "slot-hedge-late" ||
		okPlan.EvictCandidates[2].Slot.SlotID != "slot-low-prio" {
		t.Fatalf("unexpected hedge-first eviction order: %+v", okPlan.EvictCandidates)
	}

	// Requesting 4 slots cannot evict unique primary work (shortfall == 1, unique protected).
	cappedPlan := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/cogitamus/meshbalance"}},
		4,
		inFlight,
	)
	if cappedPlan.CanMakeSpace || cappedPlan.ShortfallSlots != 1 || cappedPlan.UniqueProtected != 1 || len(cappedPlan.EvictCandidates) != 3 {
		t.Fatalf("unique primary slot was not protected: %+v", cappedPlan)
	}
}

func TestSub100usInferenceLatency(t *testing.T) {
	t.Cleanup(ResetActiveModel)
	f := Features{
		ReadyTasks:          6,
		IdleMeshSlots:       10,
		RemoteFreeSlots:     6,
		LocalBusyRatio:      0.55,
		PeerHealthScore:     0.95,
		PeerCapacityNorm:    0.85,
		PeerRTTMS:           45,
		DifficultyScore:     78,
		CompileHeavy:        true,
		IsArticulationPoint: true,
		DownstreamFanout:    3,
		ReworkRisk:          0.25,
		ActiveHedges:        1,
		IncomingAsyncDemand: 2,
		PathOverlapRatio:    0,
		SlotPriority:        0.8,
	}
	// Warm once caches.
	if _, err := Predict(f); err != nil {
		t.Fatalf("warm Predict: %v", err)
	}
	const iters = 2000
	start := time.Now()
	for i := 0; i < iters; i++ {
		res, err := Predict(f)
		if err != nil || res.FillAction == "" {
			t.Fatalf("Predict failed: %v %+v", err, res)
		}
	}
	perCall := time.Since(start) / iters
	t.Logf("Predict per-call latency (race-aware): %v", perCall)
	if perCall >= 100*time.Microsecond {
		t.Fatalf("Predict latency %v >= 100us budget", perCall)
	}
}

func TestMalformedModelSafeFallbackAndZeroAlloc(t *testing.T) {
	t.Cleanup(ResetActiveModel)
	probe := Features{
		ReadyTasks:       4,
		IdleMeshSlots:    8,
		RemoteFreeSlots:  4,
		PeerHealthScore:  0.9,
		PeerCapacityNorm: 0.85,
		CompileHeavy:     true,
		DifficultyScore:  78,
	}

	malformed := &Model{
		InDim: NumFeatures,
		H1Dim: DefaultH1,
		H2Dim: DefaultH2,
		W1:    []float32{1.0}, // truncated
	}
	res, err := PredictWithModel(malformed, probe)
	if err != nil {
		t.Fatalf("PredictWithModel malformed unexpected error: %v", err)
	}
	if !res.FallbackUsed || res.ModelID != fallbackModelID {
		t.Fatalf("expected deterministic fallback for malformed model, got %+v", res)
	}
	if err := SetActiveModel(malformed); err == nil {
		t.Fatal("expected SetActiveModel to reject malformed tensor shapes")
	}

	ResetActiveModel()
	if _, err := Predict(probe); err != nil {
		t.Fatalf("warm Predict: %v", err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		r, pErr := Predict(probe)
		if pErr != nil || r.FillAction == "" {
			t.Fatalf("Predict failed: %v %+v", pErr, r)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 heap allocs per Predict call, got %v", allocs)
	}
}

func TestTurn1SaturationPrefersCapableRemoteOverHighSpecLocal(t *testing.T) {
	t.Cleanup(ResetActiveModel)
	nodes := []MeshNodeState{
		{NodeID: "local-high", IsLocal: true, Healthy: true, FreeSlots: 2, CapacityNorm: 0.90, HealthScore: 1.0, RTTMS: 1, BusyRatio: 0.40},
		{NodeID: "peer-cap", IsLocal: false, Healthy: true, FreeSlots: 1, CapacityNorm: 0.48, HealthScore: 0.95, RTTMS: 40, BusyRatio: 0.15},
	}
	tasks := []FillTaskCandidate{
		{
			TaskID: "heavy-task",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount:       8,
				DistinctSubreposCount: 3,
				EstimatedLOCBucket:    3,
				TouchesGoFiles:        true,
				TouchesFariFiles:      true,
				TouchesTests:          true,
				TouchesGoModOrCI:      true,
				DepFanOut:             4,
				IsArticulationPoint:   true,
				RepoMedianCompileMS:   90000,
			},
			DownstreamFanout: 4,
		},
		{
			TaskID: "light-task",
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 1,
				ReadOnly:        true,
			},
		},
	}
	plan := PlanTurn1Saturation(nodes, tasks, 8)
	if !plan.Saturated || plan.AssignedSlots != 2 {
		t.Fatalf("expected saturated Turn-1 plan with 2 slots, got %+v", plan)
	}
	byTask := map[string]Turn1Assignment{}
	for _, a := range plan.Assignments {
		byTask[a.TaskID] = a
	}
	if byTask["heavy-task"].NodeID != "peer-cap" || byTask["light-task"].NodeID != "local-high" {
		t.Fatalf("expected heavy-task on peer-cap and light-task on local-high, got %+v", byTask)
	}
}

func TestPlanTurn1SaturationFariTargetSlotsCaps(t *testing.T) {
	t.Cleanup(ResetActiveModel)
	nodes := []MeshNodeState{
		{NodeID: "local", IsLocal: true, Healthy: true, FreeSlots: 300, CapacityNorm: 0.90, HealthScore: 1.0, RTTMS: 1, BusyRatio: 0.25},
	}
	tasks := make([]FillTaskCandidate, 300)
	for i := range tasks {
		tasks[i] = FillTaskCandidate{
			TaskID: "task-" + string(rune('a'+i%26)) + "-" + string(rune('0'+(i/26)%10)) + string(rune('0'+i/260)),
			DifficultyFeatures: difficulty.Features{
				OwnedPathsCount: 1,
				ReadOnly:        true,
			},
		}
	}

	// Explicit cap 300 with 300 healthy slots & 300 tasks must be clamped to Fari policy max 256.
	maxPlan := PlanTurn1Saturation(nodes, tasks, 300)
	if maxPlan.AssignedSlots != 256 || len(maxPlan.Assignments) != 256 || !maxPlan.Saturated {
		t.Fatalf("expected Fari max 256 bound when maxTurn1Fanout=300, got assigned=%d saturated=%v", maxPlan.AssignedSlots, maxPlan.Saturated)
	}

	// Default maxTurn1Fanout=0 with 300 healthy slots & 300 tasks must respect Fari default 16.
	defPlan := PlanTurn1Saturation(nodes, tasks, 0)
	if defPlan.AssignedSlots != 16 || len(defPlan.Assignments) != 16 || !defPlan.Saturated {
		t.Fatalf("expected Fari default 16 bound when maxTurn1Fanout=0, got assigned=%d saturated=%v", defPlan.AssignedSlots, defPlan.Saturated)
	}
}

func TestGlobAndBackslashEnvelopeEdges(t *testing.T) {
	cases := []struct {
		name string
		a    DisjointPathEnvelope
		b    DisjointPathEnvelope
		want bool
	}{
		{
			name: "multi-seg glob vs plain parent dir",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/*/a.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm"}},
			want: true,
		},
		{
			name: "multi-seg glob vs disjoint child file",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/*/a.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm/b.go"}},
			want: false,
		},
		{
			name: "double-star recursive glob",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/**/a.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/x/y/a.go"}},
			want: true,
		},
		{
			name: "intersecting wildcards in same segment",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/a*.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/*b.go"}},
			want: true,
		},
		{
			name: "disjoint wildcards in same segment",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/foo_*.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/bar_*.go"}},
			want: false,
		},
		{
			name: "backslash separator normalized",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{`internal\swarm\a.go`}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/swarm"}},
			want: true,
		},
		{
			name: "both-side double-star shared subpath forward",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/**/b/c/d/e"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/x/y/b/**/e"}},
			want: true,
		},
		{
			name: "both-side double-star shared subpath reverse",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/x/y/b/**/e"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/**/b/c/d/e"}},
			want: true,
		},
		{
			name: "both-side double-star disjoint suffixes",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/**/x/e"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/**/y/e"}},
			want: false,
		},
		{
			name: "wildcard file vs double-star sharing shallow file",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/*.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/**/b.go"}},
			want: true,
		},
		{
			name: "wildcard fari vs double-star go disjoint",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/*.fari"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"internal/**/b.go"}},
			want: false,
		},
		{
			name: "utf8 rune single-char wildcards sharing multi-byte rune",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/a?.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/?é.go"}},
			want: true,
		},
		{
			name: "utf8 rune single-char wildcards disjoint extension",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/a?.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/?é.fari"}},
			want: false,
		},
		{
			name: "character class vs plain nonmatch disjoint",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/[ab].go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/c.go"}},
			want: false,
		},
		{
			name: "character class vs plain match overlap",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/[ab].go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/a.go"}},
			want: true,
		},
		{
			name: "character class parent dir vs plain nonmatch dir disjoint",
			a:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/[ab]/*.go"}},
			b:    DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/c"}},
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := EnvelopesConflict(tc.a, tc.b)
			if got != tc.want {
				t.Fatalf("EnvelopesConflict = %v, want %v (%+v vs %+v)", got, tc.want, tc.a, tc.b)
			}
			rev, _ := EnvelopesConflict(tc.b, tc.a)
			if rev != tc.want {
				t.Fatalf("reverse EnvelopesConflict = %v, want %v (%+v vs %+v)", rev, tc.want, tc.b, tc.a)
			}
		})
	}

	// Verify RankEvictionCandidates blocks space-making (no eviction) on both-side ** overlap in both orders.
	inFlightFwd := []InFlightSlot{
		{
			SlotID:             "slot-hedge-double-star",
			SwarmID:            "swm-1",
			TaskID:             "t-hedge",
			Kind:               SlotDuplicateHedge,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/**/b/c/d/e"}},
			RemainingWorkRatio: 0.9,
		},
	}
	planFwd := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/x/y/b/**/e"}},
		1,
		inFlightFwd,
	)
	if !planFwd.IncomingConflict || planFwd.CanMakeSpace || len(planFwd.EvictCandidates) != 0 {
		t.Fatalf("expected forward double-star overlap to block eviction, got %+v", planFwd)
	}
	inFlightRev := []InFlightSlot{
		{
			SlotID:             "slot-hedge-double-star-rev",
			SwarmID:            "swm-1",
			TaskID:             "t-hedge-rev",
			Kind:               SlotDuplicateHedge,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/x/y/b/**/e"}},
			RemainingWorkRatio: 0.9,
		},
	}
	planRev := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"a/**/b/c/d/e"}},
		1,
		inFlightRev,
	)
	if !planRev.IncomingConflict || planRev.CanMakeSpace || len(planRev.EvictCandidates) != 0 {
		t.Fatalf("expected reverse double-star overlap to block eviction, got %+v", planRev)
	}

	// Verify RankEvictionCandidates blocks space-making (no eviction) on UTF-8 rune '?' overlap in both orders.
	inFlightRuneFwd := []InFlightSlot{
		{
			SlotID:             "slot-hedge-utf8-fwd",
			SwarmID:            "swm-1",
			TaskID:             "t-utf8-fwd",
			Kind:               SlotDuplicateHedge,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/a?.go"}},
			RemainingWorkRatio: 0.9,
		},
	}
	runePlanFwd := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/?é.go"}},
		1,
		inFlightRuneFwd,
	)
	if !runePlanFwd.IncomingConflict || runePlanFwd.CanMakeSpace || len(runePlanFwd.EvictCandidates) != 0 {
		t.Fatalf("expected forward utf8 rune overlap to block eviction, got %+v", runePlanFwd)
	}
	inFlightRuneRev := []InFlightSlot{
		{
			SlotID:             "slot-hedge-utf8-rev",
			SwarmID:            "swm-1",
			TaskID:             "t-utf8-rev",
			Kind:               SlotDuplicateHedge,
			Envelope:           DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/?é.go"}},
			RemainingWorkRatio: 0.9,
		},
	}
	runePlanRev := RankEvictionCandidates(
		DisjointPathEnvelope{Repo: "nectere", OwnedPaths: []string{"src/a?.go"}},
		1,
		inFlightRuneRev,
	)
	if !runePlanRev.IncomingConflict || runePlanRev.CanMakeSpace || len(runePlanRev.EvictCandidates) != 0 {
		t.Fatalf("expected reverse utf8 rune overlap to block eviction, got %+v", runePlanRev)
	}
}

func TestSidecarRejectionAndOverlaySignedSIGHUPReload(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		ResetActiveModel()
	})
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	baseSHA := ModelSHA256()

	// Unpinned directory with diagnostic sidecar must fail closed via overlay provenance check.
	dir := t.TempDir()
	mdl, err := DecodeModel(EmbeddedBytes())
	if err != nil {
		t.Fatalf("DecodeModel: %v", err)
	}
	mdl.B1[0] += 0.002
	overrideBytes, err := EncodeModel(mdl)
	if err != nil {
		t.Fatalf("EncodeModel: %v", err)
	}
	sum1 := sha256.Sum256(overrideBytes)
	sha1 := hex.EncodeToString(sum1[:])
	modelPath := filepath.Join(dir, ModelFilename)
	if err := os.WriteFile(modelPath, overrideBytes, 0o600); err != nil {
		t.Fatalf("write model: %v", err)
	}
	if err := os.Mkdir(modelPath+".sha256", 0o700); err != nil {
		t.Fatalf("mkdir sidecar: %v", err)
	}
	if _, err := LoadRuntimeFromDir(dir); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("expected ErrUntrustedBundle with no anchor, got %v", err)
	}
	// Diagnostic sidecar dir does not block loading when an explicit overlay pin is supplied.
	if loaded, err := LoadRuntimeFromDir(dir, overlay.WithModelPin(ModelFilename, sha1)); err != nil || loaded.SHA256 != sha1 {
		t.Fatalf("expected explicit pin load to ignore diagnostic sidecar: loaded=%v err=%v", loaded, err)
	}
	ResetActiveModel()

	// Symlink parent directory must be refused cleanly.
	symParent := filepath.Join(t.TempDir(), "sym-models")
	if err := os.Symlink(dir, symParent); err != nil {
		t.Fatalf("symlink parent dir: %v", err)
	}
	if _, err := LoadRuntimeFromDir(symParent, overlay.WithModelPin(ModelFilename, sha1)); !errors.Is(err, ErrSymlinkRejected) || !errors.Is(err, overlay.ErrSymlinkRejected) {
		t.Fatalf("expected ErrSymlinkRejected on symlinked parent dir, got %v", err)
	}

	// Signed overlay manifest + concurrent WatchF32SIGHUP hot-reload.
	_ = os.Remove(modelPath + ".sha256")
	signedDir := t.TempDir()
	t.Setenv(EnvModelDir, signedDir)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Now().Unix()

	signedModelPath := filepath.Join(signedDir, ModelFilename)
	if err := os.WriteFile(signedModelPath, overrideBytes, 0o600); err != nil {
		t.Fatalf("write signed v1 model: %v", err)
	}
	writeSignedMeshManifest(t, signedDir, priv, "ops-mesh-1", now, overrideBytes)

	st, err := Reload(overlay.WithTrustedKey("ops-mesh-1", pub), overlay.WithNowUnix(now))
	if err != nil || !st.UsingOverride || !st.Signed || st.SHA256 != sha1 || ModelSHA256() != sha1 {
		t.Fatalf("initial signed Reload failed: st=%+v activeSHA=%s err=%v", st, ModelSHA256(), err)
	}
	if rt := RuntimeStatus(); !rt.UsingOverride || !rt.Signed || rt.SHA256 != sha1 {
		t.Fatalf("unexpected RuntimeStatus: %+v", rt)
	}

	mdl2, err := DecodeModel(EmbeddedBytes())
	if err != nil {
		t.Fatalf("DecodeModel v2: %v", err)
	}
	mdl2.B1[1] -= 0.003
	v2Bytes, err := EncodeModel(mdl2)
	if err != nil {
		t.Fatalf("EncodeModel v2: %v", err)
	}
	sum2 := sha256.Sum256(v2Bytes)
	sha2 := hex.EncodeToString(sum2[:])

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hupDone := make(chan error, 4)
	go overlay.WatchF32SIGHUP(ctx, func(_ []overlay.F32LoadStatus, rErr error) {
		hupDone <- rErr
	}, overlay.WithTrustedKey("ops-mesh-1", pub))
	time.Sleep(25 * time.Millisecond)

	if err := os.WriteFile(signedModelPath, v2Bytes, 0o600); err != nil {
		t.Fatalf("write v2 model: %v", err)
	}
	writeSignedMeshManifest(t, signedDir, priv, "ops-mesh-1", time.Now().Unix(), v2Bytes)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				if r, pErr := Predict(Features{ReadyTasks: 3, IdleMeshSlots: 6}); pErr != nil || r.FillAction == "" {
					t.Errorf("concurrent Predict failed: %+v err=%v", r, pErr)
					return
				}
				_ = RuntimeStatus()
				_ = ModelSHA256()
			}
		}()
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}
	select {
	case rErr := <-hupDone:
		if rErr != nil {
			t.Fatalf("SIGHUP reload error: %v", rErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SIGHUP reload")
	}
	wg.Wait()

	if ModelSHA256() != sha2 {
		t.Fatalf("expected active SHA %s after SIGHUP, got %s", sha2, ModelSHA256())
	}

	// Builtin kill-switch via Reload reverts to embedded.
	t.Setenv(EnvModelDir, "builtin")
	stBuiltin, err := Reload(overlay.WithTrustedKey("ops-mesh-1", pub), overlay.WithNowUnix(now))
	if err != nil || stBuiltin.UsingOverride || stBuiltin.FallbackReason != "forced_builtin" || ModelSHA256() != baseSHA {
		t.Fatalf("expected forced_builtin fallback: st=%+v sha=%s err=%v", stBuiltin, ModelSHA256(), err)
	}
}

func TestRuntimeExpiryViaClockAndConcurrentResetReloadConsistency(t *testing.T) {
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	t.Setenv("NECTERE_COGITO_TRUST_PUBKEY", "")
	t.Setenv("NECTERE_COGITO_OVERLAY_PIN_SHA256", "")

	var clockNow atomic.Int64
	t0 := int64(1800000000)
	clockNow.Store(t0)
	restoreClock := overlay.SetClock(func() int64 { return clockNow.Load() })
	t.Cleanup(func() {
		restoreClock()
		overlay.SetActive(nil)
		ResetActiveModel()
	})
	baseSHA := ModelSHA256()

	dir := t.TempDir()
	t.Setenv(EnvModelDir, dir)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	mdl, err := DecodeModel(EmbeddedBytes())
	if err != nil {
		t.Fatalf("DecodeModel: %v", err)
	}
	mdl.B1[0] += 0.005
	overrideBytes, err := EncodeModel(mdl)
	if err != nil {
		t.Fatalf("EncodeModel: %v", err)
	}
	sum := sha256.Sum256(overrideBytes)
	overrideSHA := hex.EncodeToString(sum[:])

	if err := os.WriteFile(filepath.Join(dir, ModelFilename), overrideBytes, 0o600); err != nil {
		t.Fatalf("write model: %v", err)
	}
	writeSignedMeshManifestWithTTL(t, dir, priv, "ops-mesh-exp", t0, 60, overrideBytes)

	// 1. Short-lived signed override loads cleanly at t0.
	st, err := Reload(overlay.WithTrustedKey("ops-mesh-exp", pub))
	if err != nil || !st.UsingOverride || st.ExpiresAtUnix != t0+60 || ModelSHA256() != overrideSHA {
		t.Fatalf("initial short-lived Reload failed: st=%+v sha=%s err=%v", st, ModelSHA256(), err)
	}

	// 2. Advance overlay clock past ExpiresAtUnix WITHOUT calling Reload again; reads must expire to embedded.
	clockNow.Store(t0 + 60)
	if rt := RuntimeStatus(); rt.UsingOverride || rt.FallbackReason != "expired" || rt.SHA256 != baseSHA || !rt.Verified {
		t.Fatalf("expected expiry on RuntimeStatus without second reload, got %+v", rt)
	}
	if ModelSHA256() != baseSHA {
		t.Fatalf("expected ModelSHA256=%s after expiry, got %s", baseSHA, ModelSHA256())
	}
	if activeM, aErr := ActiveModel(); aErr != nil || activeM.SHA256 != baseSHA {
		t.Fatalf("expected ActiveModel embedded after expiry, got %v err=%v", activeM, aErr)
	}
	if pred, pErr := Predict(Features{ReadyTasks: 2, IdleMeshSlots: 4}); pErr != nil || pred.ModelID != "cogitamus-meshbalance-v1-"+baseSHA[:12] {
		t.Fatalf("expected Predict embedded model ID after expiry, got %+v err=%v", pred, pErr)
	}

	// 3. Rewind clock back into valid window and stress concurrent ResetActiveModel / Reload / LoadRuntimeFromDir vs readers.
	clockNow.Store(t0)
	var wg sync.WaitGroup
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				if (i+id)%2 == 0 {
					_, _ = Reload(overlay.WithTrustedKey("ops-mesh-exp", pub))
				} else {
					ResetActiveModel()
				}
				_, _ = LoadRuntimeFromDir(dir, overlay.WithTrustedKey("ops-mesh-exp", pub))
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				snap := activeState()
				if snap == nil || snap.model == nil {
					t.Errorf("nil runtime snapshot during concurrent reset/reload")
					return
				}
				if snap.model.SHA256 != snap.sha256 || snap.sha256 != snap.status.SHA256 {
					t.Errorf("torn snapshot model=%s state=%s status=%s", snap.model.SHA256, snap.sha256, snap.status.SHA256)
					return
				}
				if snap.status.UsingOverride && snap.sha256 != overrideSHA {
					t.Errorf("override flag paired with wrong sha=%s", snap.sha256)
					return
				}
				if !snap.status.UsingOverride && snap.sha256 != baseSHA {
					t.Errorf("embedded status paired with non-embedded sha=%s", snap.sha256)
					return
				}
				rs := RuntimeStatus()
				if (rs.UsingOverride && rs.SHA256 != overrideSHA) || (!rs.UsingOverride && rs.SHA256 != baseSHA) {
					t.Errorf("inconsistent RuntimeStatus: %+v", rs)
					return
				}
				res, pErr := Predict(Features{ReadyTasks: 3, IdleMeshSlots: 6})
				if pErr != nil || res.FallbackUsed || res.FillAction == "" {
					t.Errorf("concurrent Predict error: %+v err=%v", res, pErr)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func writeSignedMeshManifest(t *testing.T, dir string, priv ed25519.PrivateKey, keyID string, now int64, raw []byte) {
	writeSignedMeshManifestWithTTL(t, dir, priv, keyID, now, 3600, raw)
}

func writeSignedMeshManifestWithTTL(t *testing.T, dir string, priv ed25519.PrivateKey, keyID string, now, ttlSeconds int64, raw []byte) {
	t.Helper()
	sum := sha256.Sum256(raw)
	m := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         keyID,
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models: []overlay.F32ManifestEntry{
				{
					Name:    ModelFilename,
					SHA256:  hex.EncodeToString(sum[:]),
					Bytes:   int64(len(raw)),
					Version: "test-v1",
				},
			},
			CreatedAtUnix: now,
			ExpiresAtUnix: now + ttlSeconds,
		},
	}
	if err := overlay.SignF32Manifest(&m, priv, keyID); err != nil {
		t.Fatalf("SignF32Manifest: %v", err)
	}
	manBytes, err := m.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, overlay.F32ManifestFileName), manBytes, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

func TestFari5ReproducibilityWithFaric(t *testing.T) {
	t.Parallel()
	const wantHeader = "// Code generated by fari5app/emitgo. DO NOT EDIT."
	srcPath := filepath.Join("internal", "meshbalancef5", "meshbalance.fari")
	specPath := filepath.Join("internal", "meshbalancef5", "meshbalance_spec_test.fari")
	genPath := filepath.Join("internal", "meshbalancef5", "meshbalance_gen.go")

	src, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatalf("read %s: %v", srcPath, err)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(src)), "fari 5") {
		t.Fatalf("%s must start with 'fari 5'", srcPath)
	}
	genBytes, err := os.ReadFile(genPath)
	if err != nil {
		t.Fatalf("read %s: %v", genPath, err)
	}
	if !strings.HasPrefix(string(genBytes), wantHeader) {
		t.Fatalf("%s missing generated header %q", genPath, wantHeader)
	}

	faric, err := exec.LookPath("faric")
	if err != nil {
		t.Skip("faric binary not available on PATH")
	}

	chk := exec.Command(faric, "check", "-experimental-app", srcPath)
	if out, err := chk.CombinedOutput(); err != nil {
		t.Fatalf("faric check %s failed: %v\n%s", srcPath, err, out)
	}

	specCmd := exec.Command(faric, "test", "-experimental-app", "-targets", "eval,go", "-spec", specPath, srcPath)
	if out, err := specCmd.CombinedOutput(); err != nil {
		t.Fatalf("faric test %s failed: %v\n%s", srcPath, err, out)
	}

	outTmp := filepath.Join(t.TempDir(), "meshbalance_gen.go")
	genCmd := exec.Command(faric, "app", "-experimental-app", "-profile", "go", "-target", "go_lib", "-package", "meshbalancef5", "-o", outTmp, srcPath)
	if out, err := genCmd.CombinedOutput(); err != nil {
		t.Fatalf("faric app %s failed: %v\n%s", srcPath, err, out)
	}
	rebuilt, err := os.ReadFile(outTmp)
	if err != nil {
		t.Fatalf("read rebuilt %s: %v", outTmp, err)
	}
	if !bytes.Equal(genBytes, rebuilt) {
		t.Fatalf("%s is out of sync with %s (re-run faric app)", genPath, srcPath)
	}
}

func TestNoUnsafeOrCgoOrPythonOrInternalLeaks(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasSuffix(p, ".py") {
			t.Fatalf("forbidden Python file %s", p)
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		pf, err := parser.ParseFile(fset, p, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", p, err)
		}
		for _, imp := range pf.Imports {
			val := strings.Trim(imp.Path.Value, `"`)
			if val == "unsafe" || val == "C" {
				t.Fatalf("%s imports forbidden %q", p, val)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
}

func BenchmarkPredict(b *testing.B) {
	f := Features{
		ReadyTasks:          6,
		IdleMeshSlots:       10,
		RemoteFreeSlots:     6,
		LocalBusyRatio:      0.55,
		PeerHealthScore:     0.95,
		PeerCapacityNorm:    0.85,
		PeerRTTMS:           45,
		DifficultyScore:     78,
		CompileHeavy:        true,
		IsArticulationPoint: true,
		DownstreamFanout:    3,
		ReworkRisk:          0.25,
		ActiveHedges:        1,
		IncomingAsyncDemand: 2,
		PathOverlapRatio:    0,
		SlotPriority:        0.8,
	}
	if _, err := Predict(f); err != nil {
		b.Fatalf("warm Predict: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := Predict(f)
		if err != nil || res.FillAction == "" {
			b.Fatalf("Predict failed: %v %+v", err, res)
		}
	}
}
