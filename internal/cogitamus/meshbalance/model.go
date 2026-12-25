// Package meshbalance implements a compact, pure-Go + Fari 5 + .f32 3-head
// Mesh Balancing Cogito Ensemble (zero LLM tokens, sub-100us inference):
//  1. Eager Capacity Filler (Turn-1 healthy mesh slot saturation)
//  2. Speculative Speed-Hedge (combining difficulty.Predict + Fari 5 hedge policy)
//  3. Conflict-Aware Space-Maker (DisjointPathEnvelope + hedge-first eviction)
package meshbalance

import (
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
)

//go:embed meshbalance_v1.f32
var embeddedMeshBalanceV1 []byte

//go:embed internal/meshbalancef5/meshbalance.fari
var embeddedPolicyFari []byte

const (
	// NumFeatures is the fixed normalized feature dimensionality expected by the 3-head MLP.
	NumFeatures = 16

	// DefaultH1 and DefaultH2 define the canonical shared trunk dimensions (16 -> 24 -> 16).
	DefaultH1 = 24
	DefaultH2 = 16

	// NumHeads identifies the 3 ensemble heads encoded in meshbalance_v1.f32.
	NumHeads = 3

	// ModelFilename is the canonical Layer 3 runtime override filename.
	ModelFilename = "meshbalance_v1.f32"

	// EnvModelDir selects the Layer 3 runtime override directory (or "builtin" kill-switch).
	EnvModelDir = "NECTERE_MODEL_DIR"

	modelMagic         = "NECMSH01"
	modelFormatVersion = uint32(1)
	modelHeaderBytes   = 24
	maxModelFileBytes  = 1 << 20 // 1 MiB safety cap for untrusted runtime .f32 files

	fallbackModelID = "cogitamus-meshbalance-fallback-v1"

	// FillAction values returned by Head 1 (Eager Capacity Filler).
	FillActionSkip       = "skip"
	FillActionLocal      = "local_fill"
	FillActionRemoteMesh = "remote_mesh_fill"

	// EvictTier values returned by Head 3 (Conflict-Aware Space-Maker).
	EvictTierRetainUnique       = "retain_unique"
	EvictTierShedLowPrioSlot    = "shed_low_prio_saturation"
	EvictTierShedDuplicateHedge = "shed_duplicate_hedge"
)

var (
	// ErrInvalidWeights reports missing, truncated, malformed, or non-finite .f32 weights.
	ErrInvalidWeights = errors.New("cogitamus/meshbalance: invalid model weights")

	// ErrSymlinkRejected reports a refused symlink on a runtime model path.
	ErrSymlinkRejected = errors.New("cogitamus/meshbalance: symlink refused")

	// ErrChecksumMismatch reports a sidecar .sha256 digest mismatch on runtime load.
	ErrChecksumMismatch = errors.New("cogitamus/meshbalance: runtime sha256 mismatch")

	featureNames = [NumFeatures]string{
		"ready_tasks_norm",
		"idle_mesh_slots_norm",
		"remote_free_slots_norm",
		"local_busy_ratio",
		"peer_health_score",
		"peer_capacity_norm",
		"peer_rtt_norm",
		"task_difficulty_norm",
		"task_compile_heavy",
		"is_articulation_point",
		"downstream_fanout_norm",
		"rework_risk",
		"active_hedges_norm",
		"incoming_async_demand_norm",
		"path_overlap_ratio",
		"slot_priority_norm",
	}

	embeddedSHA256Once = sync.OnceValue(func() string {
		if len(embeddedMeshBalanceV1) == 0 {
			return strings.Repeat("0", 64)
		}
		sum := sha256.Sum256(embeddedMeshBalanceV1)
		return hex.EncodeToString(sum[:])
	})

	policySHA256Once = sync.OnceValue(func() string {
		sum := sha256.Sum256(embeddedPolicyFari)
		return hex.EncodeToString(sum[:])
	})

	embeddedModelOnce = sync.OnceValues(func() (*Model, error) {
		return DecodeModel(embeddedMeshBalanceV1)
	})

	defaultEmbeddedStateOnce = sync.OnceValue(func() *runtimeMeshState {
		return buildEmbeddedState("")
	})

	runtimeReloadMu sync.Mutex
	activeRuntime   atomic.Pointer[runtimeMeshState]
)

type runtimeMeshState struct {
	model  *Model
	status overlay.F32LoadStatus
	sha256 string
}

func init() {
	overlay.RegisterF32Reloader(ModelFilename, func(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error) {
		return Reload(opts...)
	})
}

func buildEmbeddedState(fallbackReason string) *runtimeMeshState {
	m, _ := embeddedModelOnce()
	embSHA := embeddedSHA256Once()
	return &runtimeMeshState{
		model:  m,
		sha256: embSHA,
		status: overlay.F32LoadStatus{
			ModelName:      ModelFilename,
			Source:         overlay.SourceEmbeddedPinned,
			SHA256:         embSHA,
			FallbackReason: fallbackReason,
			UsingOverride:  false,
			Verified:       true,
		},
	}
}

func activeState() *runtimeMeshState {
	if s := activeRuntime.Load(); s != nil {
		if s.status.UsingOverride && s.status.ExpiresAtUnix > 0 && overlay.CurrentNowUnix() >= s.status.ExpiresAtUnix {
			runtimeReloadMu.Lock()
			defer runtimeReloadMu.Unlock()
			cur := activeRuntime.Load()
			if cur != nil && cur.status.UsingOverride && cur.status.ExpiresAtUnix > 0 && overlay.CurrentNowUnix() >= cur.status.ExpiresAtUnix {
				emb := buildEmbeddedState("expired")
				activeRuntime.Store(emb)
				return emb
			}
			if cur != nil {
				return cur
			}
		}
		return s
	}
	return defaultEmbeddedStateOnce()
}

// FeatureNames returns the canonical ordered names of the 16 input features.
func FeatureNames() [NumFeatures]string { return featureNames }

// EmbeddedBytes returns a copy of the compiled-in Layer 1/2 .f32 weight bytes.
func EmbeddedBytes() []byte {
	return append([]byte(nil), embeddedMeshBalanceV1...)
}

// ModelSHA256 returns the lowercase hex SHA-256 digest of the active (or embedded) weights.
func ModelSHA256() string {
	if s := activeState(); s != nil && len(s.sha256) == 64 {
		return s.sha256
	}
	return embeddedSHA256Once()
}

// ModelID returns a stable identifier binding model version and active weight digest.
func ModelID() string {
	sha := ModelSHA256()
	if len(sha) < 12 {
		return fallbackModelID
	}
	return "cogitamus-meshbalance-v1-" + sha[:12]
}

// PolicySourceSHA256 returns the SHA-256 digest of the checked Fari 5 policy source.
func PolicySourceSHA256() string { return policySHA256Once() }

// SetActiveModel installs a validated runtime Layer-3 override model (or clears it when nil).
func SetActiveModel(m *Model) error {
	runtimeReloadMu.Lock()
	defer runtimeReloadMu.Unlock()
	if m == nil {
		activeRuntime.Store(defaultEmbeddedStateOnce())
		return nil
	}
	if !hasValidTensorShapes(m) {
		return fmt.Errorf("%w: incompatible dimensions or tensor lengths (%d->%d->%d)", ErrInvalidWeights, m.InDim, m.H1Dim, m.H2Dim)
	}
	if m.cachedModelID == "" && len(m.SHA256) >= 12 {
		m.cachedModelID = "cogitamus-meshbalance-v1-" + m.SHA256[:12]
	}
	activeRuntime.Store(&runtimeMeshState{
		model:  m,
		sha256: m.SHA256,
		status: overlay.F32LoadStatus{
			ModelName:     ModelFilename,
			Source:        overlay.SourcePinnedLocalOverlay,
			SHA256:        m.SHA256,
			UsingOverride: true,
			Verified:      false,
		},
	})
	return nil
}

// ResetActiveModel reverts to the compiled-in embedded Layer 1/2 weights.
func ResetActiveModel() {
	runtimeReloadMu.Lock()
	defer runtimeReloadMu.Unlock()
	activeRuntime.Store(defaultEmbeddedStateOnce())
}

// RuntimeStatus returns the verification status of the currently active model slot.
func RuntimeStatus() overlay.F32LoadStatus {
	if s := activeState(); s != nil {
		return s.status
	}
	return defaultEmbeddedStateOnce().status
}

func reloadFromOverlayDirLocked(dir string, opts ...overlay.VerifyOption) (*runtimeMeshState, error) {
	raw, st, loadErr := overlay.LoadF32ModelFromDir(dir, ModelFilename, opts...)
	if loadErr != nil {
		if errors.Is(loadErr, overlay.ErrSymlinkRejected) {
			loadErr = fmt.Errorf("%w: %w", ErrSymlinkRejected, loadErr)
		}
		emb := buildEmbeddedState(st.FallbackReason)
		activeRuntime.Store(emb)
		return emb, loadErr
	}
	if !st.UsingOverride || len(raw) == 0 {
		emb := buildEmbeddedState(st.FallbackReason)
		activeRuntime.Store(emb)
		return emb, nil
	}
	mdl, err := DecodeModel(raw)
	if err != nil {
		emb := buildEmbeddedState("decode_invalid")
		activeRuntime.Store(emb)
		return emb, err
	}
	if !hasValidTensorShapes(mdl) {
		emb := buildEmbeddedState("decode_invalid")
		activeRuntime.Store(emb)
		return emb, fmt.Errorf("%w: incompatible dimensions or tensor lengths", ErrInvalidWeights)
	}
	next := &runtimeMeshState{
		model:  mdl,
		status: st,
		sha256: mdl.SHA256,
	}
	activeRuntime.Store(next)
	return next, nil
}

// Reload reloads Layer 3 runtime weights through the shared overlay trust verifier
// ($NECTERE_MODEL_DIR or ~/.config/nectere/models, signed manifest.json or pinned SHA-256)
// and reverts cleanly to embedded weights on "builtin", missing file, expiry, or verification failure.
func Reload(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error) {
	runtimeReloadMu.Lock()
	defer runtimeReloadMu.Unlock()
	st, err := reloadFromOverlayDirLocked("", opts...)
	return st.status, err
}

// ActiveModel returns the currently active Model (Layer 3 override if loaded and unexpired, else embedded).
func ActiveModel() (*Model, error) {
	if s := activeState(); s != nil && s.model != nil {
		return s.model, nil
	}
	return embeddedModelOnce()
}

// LoadRuntimeFromDir loads ModelFilename from dir through overlay.LoadF32ModelFromDir,
// enforcing independent trust anchors (signed manifest.json or explicit/env pins; colocated
// .sha256 sidecars are diagnostic only and do not grant trust), rejecting symlinks, decoding
// via DecodeModel, and publishing one immutable model/status snapshot.
func LoadRuntimeFromDir(dir string, opts ...overlay.VerifyOption) (*Model, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		runtimeReloadMu.Lock()
		activeRuntime.Store(buildEmbeddedState("schema_mismatch"))
		runtimeReloadMu.Unlock()
		return nil, fmt.Errorf("%w: empty runtime directory", ErrInvalidWeights)
	}
	runtimeReloadMu.Lock()
	defer runtimeReloadMu.Unlock()
	state, err := reloadFromOverlayDirLocked(filepath.Clean(trimmed), opts...)
	if err != nil {
		return nil, err
	}
	if !state.status.UsingOverride || state.model == nil {
		return nil, fmt.Errorf("%w: runtime override unavailable (%s)", ErrInvalidWeights, state.status.FallbackReason)
	}
	return state.model, nil
}

// ReloadRuntimeFromEnv refreshes Layer 3 runtime weights from $NECTERE_MODEL_DIR
// (or ~/.config/nectere/models when unset) via overlay.LoadF32ModelFromDir. Setting
// "builtin" or missing files fall back cleanly to embedded weights.
func ReloadRuntimeFromEnv(opts ...overlay.VerifyOption) (usedOverride bool, err error) {
	runtimeReloadMu.Lock()
	defer runtimeReloadMu.Unlock()
	state, err := reloadFromOverlayDirLocked("", opts...)
	return state.status.UsingOverride, err
}

// Features captures the 16 structural, capacity, topology, and conflict features
// shared across the 3 Mesh Balancing Cogito heads. Raw prose is excluded by design.
type Features struct {
	ReadyTasks          int     `json:"ready_tasks"`
	IdleMeshSlots       int     `json:"idle_mesh_slots"`
	RemoteFreeSlots     int     `json:"remote_free_slots"`
	LocalBusyRatio      float64 `json:"local_busy_ratio"`
	PeerHealthScore     float64 `json:"peer_health_score"`
	PeerCapacityNorm    float64 `json:"peer_capacity_norm"`
	PeerRTTMS           float64 `json:"peer_rtt_ms"`
	DifficultyScore     float64 `json:"difficulty_score"`
	CompileHeavy        bool    `json:"compile_heavy"`
	IsArticulationPoint bool    `json:"is_articulation_point"`
	DownstreamFanout    int     `json:"downstream_fanout"`
	ReworkRisk          float64 `json:"rework_risk"`
	ActiveHedges        int     `json:"active_hedges"`
	IncomingAsyncDemand int     `json:"incoming_async_demand"`
	PathOverlapRatio    float64 `json:"path_overlap_ratio"`
	SlotPriority        float64 `json:"slot_priority"`
}

// EncodeFeatures deterministically maps all 16 numeric inputs into [0, 1].
func (f Features) EncodeFeatures() [NumFeatures]float32 {
	return [NumFeatures]float32{
		normCount(f.ReadyTasks, 16),
		normCount(f.IdleMeshSlots, 16),
		normCount(f.RemoteFreeSlots, 16),
		float32(clamp01(f.LocalBusyRatio)),
		float32(clamp01(f.PeerHealthScore)),
		float32(clamp01(f.PeerCapacityNorm)),
		float32(clamp01(f.PeerRTTMS / 2000.0)),
		float32(clamp01(f.DifficultyScore / 100.0)),
		boolF32(f.CompileHeavy),
		boolF32(f.IsArticulationPoint),
		normCount(f.DownstreamFanout, 8),
		float32(clamp01(f.ReworkRisk)),
		normCount(f.ActiveHedges, 12),
		normCount(f.IncomingAsyncDemand, 12),
		float32(clamp01(f.PathOverlapRatio)),
		float32(clamp01(f.SlotPriority)),
	}
}

// Model holds the unpacked shared trunk and 3-head weights plus SHA-256 identity.
type Model struct {
	InDim        int
	H1Dim        int
	H2Dim        int
	W1           []float32 // H1 * In
	B1           []float32 // H1
	W2           []float32 // H2 * H1
	B2           []float32 // H2
	WFiller      []float32 // 3 * H2 (skip, local_fill, remote_mesh_fill)
	BFiller      [3]float32
	WFillUrgency []float32 // 1 * H2
	BFillUrgency [1]float32
	WHedge       []float32 // 1 * H2
	BHedge       [1]float32
	WHedgeArms   []float32 // 3 * H2 (0, 1, 2 extra arms)
	BHedgeArms   [3]float32
	WShed        []float32 // 1 * H2
	BShed        [1]float32
	WEvictTier    []float32 // 3 * H2 (retain_unique, shed_low_prio, shed_duplicate_hedge)
	BEvictTier    [3]float32
	SHA256        string
	cachedModelID string
}

func (m *Model) modelID() string {
	if m == nil {
		return fallbackModelID
	}
	if m.cachedModelID != "" {
		return m.cachedModelID
	}
	if len(m.SHA256) >= 12 {
		return "cogitamus-meshbalance-v1-" + m.SHA256[:12]
	}
	return fallbackModelID
}

func hasValidTensorShapes(m *Model) bool {
	return m != nil &&
		m.InDim == NumFeatures &&
		m.H1Dim > 0 && m.H1Dim <= 256 &&
		m.H2Dim > 0 && m.H2Dim <= 256 &&
		len(m.W1) == m.H1Dim*m.InDim && len(m.B1) == m.H1Dim &&
		len(m.W2) == m.H2Dim*m.H1Dim && len(m.B2) == m.H2Dim &&
		len(m.WFiller) == 3*m.H2Dim && len(m.WFillUrgency) == m.H2Dim &&
		len(m.WHedge) == m.H2Dim && len(m.WHedgeArms) == 3*m.H2Dim &&
		len(m.WShed) == m.H2Dim && len(m.WEvictTier) == 3*m.H2Dim
}

func expectedFloatCount(in, h1, h2 int) int {
	return h1*in + h1 +
		h2*h1 + h2 +
		3*h2 + 3 +
		h2 + 1 +
		h2 + 1 +
		3*h2 + 3 +
		h2 + 1 +
		3*h2 + 3
}

// EncodeModel serializes m using safe little-endian binary encoding (no unsafe).
func EncodeModel(m *Model) ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil model", ErrInvalidWeights)
	}
	if m.InDim != NumFeatures || m.H1Dim <= 0 || m.H2Dim <= 0 || m.H1Dim > 256 || m.H2Dim > 256 {
		return nil, fmt.Errorf("%w: unsupported dimensions (%d->%d->%d)", ErrInvalidWeights, m.InDim, m.H1Dim, m.H2Dim)
	}
	if len(m.W1) != m.H1Dim*m.InDim || len(m.B1) != m.H1Dim ||
		len(m.W2) != m.H2Dim*m.H1Dim || len(m.B2) != m.H2Dim ||
		len(m.WFiller) != 3*m.H2Dim || len(m.WFillUrgency) != m.H2Dim ||
		len(m.WHedge) != m.H2Dim || len(m.WHedgeArms) != 3*m.H2Dim ||
		len(m.WShed) != m.H2Dim || len(m.WEvictTier) != 3*m.H2Dim {
		return nil, fmt.Errorf("%w: tensor length mismatch", ErrInvalidWeights)
	}

	nFloats := expectedFloatCount(m.InDim, m.H1Dim, m.H2Dim)
	out := make([]byte, modelHeaderBytes+nFloats*4)
	copy(out[:8], modelMagic)
	binary.LittleEndian.PutUint32(out[8:12], modelFormatVersion)
	binary.LittleEndian.PutUint32(out[12:16], uint32(m.InDim))
	binary.LittleEndian.PutUint32(out[16:20], uint32(m.H1Dim))
	binary.LittleEndian.PutUint32(out[20:24], uint32(m.H2Dim))

	off := modelHeaderBytes
	writeSlice := func(src []float32) error {
		for _, v := range src {
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("%w: non-finite weight", ErrInvalidWeights)
			}
			binary.LittleEndian.PutUint32(out[off:off+4], math.Float32bits(v))
			off += 4
		}
		return nil
	}
	for _, s := range [][]float32{
		m.W1, m.B1, m.W2, m.B2,
		m.WFiller, m.BFiller[:],
		m.WFillUrgency, m.BFillUrgency[:],
		m.WHedge, m.BHedge[:],
		m.WHedgeArms, m.BHedgeArms[:],
		m.WShed, m.BShed[:],
		m.WEvictTier, m.BEvictTier[:],
	} {
		if err := writeSlice(s); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// DecodeModel parses binary little-endian .f32 weights safely without unsafe.
func DecodeModel(data []byte) (*Model, error) {
	if len(data) < modelHeaderBytes {
		return nil, fmt.Errorf("%w: buffer too short (%d bytes)", ErrInvalidWeights, len(data))
	}
	if string(data[:8]) != modelMagic {
		return nil, fmt.Errorf("%w: bad magic header", ErrInvalidWeights)
	}
	ver := binary.LittleEndian.Uint32(data[8:12])
	inDim := int(binary.LittleEndian.Uint32(data[12:16]))
	h1Dim := int(binary.LittleEndian.Uint32(data[16:20]))
	h2Dim := int(binary.LittleEndian.Uint32(data[20:24]))
	if ver != modelFormatVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrInvalidWeights, ver)
	}
	if inDim != NumFeatures || h1Dim <= 0 || h2Dim <= 0 || h1Dim > 256 || h2Dim > 256 {
		return nil, fmt.Errorf("%w: invalid dimensions (%d->%d->%d)", ErrInvalidWeights, inDim, h1Dim, h2Dim)
	}
	wantLen := modelHeaderBytes + expectedFloatCount(inDim, h1Dim, h2Dim)*4
	if len(data) != wantLen {
		return nil, fmt.Errorf("%w: size %d != expected %d", ErrInvalidWeights, len(data), wantLen)
	}

	off := modelHeaderBytes
	readSlice := func(dst []float32) error {
		for i := range dst {
			bits := binary.LittleEndian.Uint32(data[off : off+4])
			off += 4
			v := math.Float32frombits(bits)
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("%w: non-finite weight", ErrInvalidWeights)
			}
			dst[i] = v
		}
		return nil
	}

	sum := sha256.Sum256(data)
	m := &Model{
		InDim:        inDim,
		H1Dim:        h1Dim,
		H2Dim:        h2Dim,
		W1:           make([]float32, h1Dim*inDim),
		B1:           make([]float32, h1Dim),
		W2:           make([]float32, h2Dim*h1Dim),
		B2:           make([]float32, h2Dim),
		WFiller:      make([]float32, 3*h2Dim),
		WFillUrgency: make([]float32, h2Dim),
		WHedge:       make([]float32, h2Dim),
		WHedgeArms:   make([]float32, 3*h2Dim),
		WShed:        make([]float32, h2Dim),
		WEvictTier:   make([]float32, 3*h2Dim),
		SHA256:       hex.EncodeToString(sum[:]),
	}
	m.cachedModelID = "cogitamus-meshbalance-v1-" + m.SHA256[:12]
	for _, s := range [][]float32{
		m.W1, m.B1, m.W2, m.B2,
		m.WFiller, m.BFiller[:],
		m.WFillUrgency, m.BFillUrgency[:],
		m.WHedge, m.BHedge[:],
		m.WHedgeArms, m.BHedgeArms[:],
		m.WShed, m.BShed[:],
		m.WEvictTier, m.BEvictTier[:],
	} {
		if err := readSlice(s); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func normCount(v, scale int) float32 {
	if v <= 0 || scale <= 0 {
		return 0
	}
	if v >= scale {
		return 1
	}
	return float32(float64(v) / float64(scale))
}

func boolF32(b bool) float32 {
	if b {
		return 1
	}
	return 0
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if math.IsInf(v, 1) || v >= 1 {
		return 1
	}
	return v
}
