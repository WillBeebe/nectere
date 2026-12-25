package cogitamus

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nexum/v3/nex"
)

type f32SlotState[T any] struct {
	model   *T
	status  overlay.F32LoadStatus
	modelID string
	sha256  string
}

type f32Slot[T any] struct {
	name           string
	embeddedBytes  []byte
	vocabLabel     string
	modelIDPrefix  string
	decode         func([]byte) (*T, error)
	initMu         sync.Mutex
	embeddedOnce   sync.Once
	embeddedModel  *T
	embeddedErr    error
	embeddedSHA256 string
	embeddedID     string
	active         atomic.Pointer[f32SlotState[T]]
}

func newF32Slot[T any](name string, embeddedBytes []byte, vocabLabel, modelIDPrefix string, decode func([]byte) (*T, error)) *f32Slot[T] {
	sum := sha256.Sum256(embeddedBytes)
	embSHA := hex.EncodeToString(sum[:])
	vocabHash := nex.Hash([2]string{vocabLabel, nex.Hash(embeddedBytes)})
	return &f32Slot[T]{
		name:           name,
		embeddedBytes:  embeddedBytes,
		vocabLabel:     vocabLabel,
		modelIDPrefix:  modelIDPrefix,
		decode:         decode,
		embeddedSHA256: embSHA,
		embeddedID:     modelIDPrefix + vocabHash[:12],
	}
}

func (s *f32Slot[T]) ensureEmbedded() (*T, error) {
	s.embeddedOnce.Do(func() {
		s.embeddedModel, s.embeddedErr = s.decode(s.embeddedBytes)
	})
	return s.embeddedModel, s.embeddedErr
}

func (s *f32Slot[T]) buildEmbeddedState(reason string) *f32SlotState[T] {
	m, _ := s.ensureEmbedded()
	return &f32SlotState[T]{
		model:   m,
		modelID: s.embeddedID,
		sha256:  s.embeddedSHA256,
		status: overlay.F32LoadStatus{
			ModelName:      s.name,
			Source:         overlay.SourceEmbeddedPinned,
			SHA256:         s.embeddedSHA256,
			FallbackReason: reason,
			UsingOverride:  false,
			Verified:       true,
		},
	}
}

func (s *f32Slot[T]) activeState() *f32SlotState[T] {
	if cur := s.active.Load(); cur != nil {
		if cur.status.UsingOverride && cur.status.ExpiresAtUnix > 0 && overlay.CurrentNowUnix() >= cur.status.ExpiresAtUnix {
			s.initMu.Lock()
			defer s.initMu.Unlock()
			if again := s.active.Load(); again != nil && again.status.UsingOverride && again.status.ExpiresAtUnix > 0 && overlay.CurrentNowUnix() >= again.status.ExpiresAtUnix {
				emb := s.buildEmbeddedState("expired")
				s.active.Store(emb)
				return emb
			}
			return s.active.Load()
		}
		return cur
	}
	s.initMu.Lock()
	defer s.initMu.Unlock()
	if cur := s.active.Load(); cur != nil {
		return cur
	}
	_, _ = s.reloadLocked()
	return s.active.Load()
}

func (s *f32Slot[T]) get() *T {
	st := s.activeState()
	if st == nil {
		return nil
	}
	return st.model
}

func (s *f32Slot[T]) modelID() string {
	if st := s.activeState(); st != nil && st.modelID != "" {
		return st.modelID
	}
	return s.embeddedID
}

func (s *f32Slot[T]) modelName() string {
	return s.name
}

func (s *f32Slot[T]) slotStatus() overlay.F32LoadStatus {
	if st := s.activeState(); st != nil {
		return st.status
	}
	return overlay.F32LoadStatus{
		ModelName: s.name,
		Source:    overlay.SourceEmbeddedPinned,
		SHA256:    s.embeddedSHA256,
		Verified:  true,
	}
}

func (s *f32Slot[T]) reloadSlot(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error) {
	s.initMu.Lock()
	defer s.initMu.Unlock()
	return s.reloadLocked(opts...)
}

func (s *f32Slot[T]) reloadLocked(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error) {
	raw, st, loadErr := overlay.LoadF32Model(s.name, opts...)
	if loadErr != nil {
		emb := s.buildEmbeddedState(st.FallbackReason)
		s.active.Store(emb)
		return emb.status, loadErr
	}
	if !st.UsingOverride || len(raw) == 0 {
		emb := s.buildEmbeddedState(st.FallbackReason)
		s.active.Store(emb)
		return emb.status, nil
	}
	m, decErr := s.decode(raw)
	if decErr != nil {
		emb := s.buildEmbeddedState("decode_invalid")
		s.active.Store(emb)
		return emb.status, decErr
	}
	vocabHash := nex.Hash([2]string{s.vocabLabel, nex.Hash(raw)})
	next := &f32SlotState[T]{
		model:   m,
		status:  st,
		modelID: s.modelIDPrefix + vocabHash[:12],
		sha256:  st.SHA256,
	}
	s.active.Store(next)
	return next.status, nil
}

func decodeTaperModel[T any](name string, raw []byte) (*T, error) {
	m := taperWeights[T](raw)
	if m == nil {
		return nil, fmt.Errorf("cogitamus: invalid %s weights", name)
	}
	return m, nil
}

func validateFiniteFloat32Slice(raw []byte) error {
	if len(raw) == 0 || len(raw)%4 != 0 {
		return errors.New("cogitamus: float32 weight buffer misaligned or empty")
	}
	nonzero := false
	for i := 0; i < len(raw); i += 4 {
		v := math.Float32frombits(binary.LittleEndian.Uint32(raw[i:]))
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return errors.New("cogitamus: non-finite float32 weight")
		}
		if v != 0 {
			nonzero = true
		}
	}
	if !nonzero {
		return errors.New("cogitamus: all-zero weight tensor")
	}
	return nil
}

type runtimeSlotHandle interface {
	modelName() string
	reloadSlot(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error)
	slotStatus() overlay.F32LoadStatus
}

var cogitamusRuntimeSlots []runtimeSlotHandle

func init() {
	cogitamusRuntimeSlots = []runtimeSlotHandle{
		graphSlot,
		planSlot,
		contextAdmissionSlot,
		contextValueSlot,
		contextTaperSlot,
		contextRestoreSlot,
		contextAffinitySlot,
		contextArbiterV2Slot,
	}
	for _, slot := range cogitamusRuntimeSlots {
		s := slot
		overlay.RegisterF32Reloader(s.modelName(), s.reloadSlot)
	}
}

// ReloadRuntimeModels reloads all registered Layer 3 .f32 runtime overrides
// (including cogitamus models and difficulty_v1.f32 when linked) against opts.
func ReloadRuntimeModels(opts ...overlay.VerifyOption) ([]overlay.F32LoadStatus, error) {
	return overlay.ReloadF32Models(opts...)
}

// RuntimeModelStatuses returns redacted provenance telemetry for all Layer 3
// .f32 model slots managed by cogitamus.
func RuntimeModelStatuses() []overlay.F32LoadStatus {
	out := make([]overlay.F32LoadStatus, 0, len(cogitamusRuntimeSlots))
	for _, slot := range cogitamusRuntimeSlots {
		out = append(out, slot.slotStatus())
	}
	return out
}

// WatchRuntimeModelsSIGHUP listens for SIGHUP until ctx is cancelled and
// atomically reloads all registered Layer 3 .f32 runtime models on each signal.
func WatchRuntimeModelsSIGHUP(ctx context.Context, onReload func([]overlay.F32LoadStatus, error), opts ...overlay.VerifyOption) {
	overlay.WatchF32SIGHUP(ctx, onReload, opts...)
}
