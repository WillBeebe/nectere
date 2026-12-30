package server

import (
	"context"
	"encoding/json"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
)

const watchEffectsFileName = reviewhttp.EffectsFileName

type (
	// WatchMutationFenceInput aliases the Fari-generated policy input in reviewhttp.
	WatchMutationFenceInput = reviewhttp.WatchMutationFenceInput
	// WatchMutationFenceResult aliases the Fari-generated policy result in reviewhttp.
	WatchMutationFenceResult = reviewhttp.WatchMutationFenceResult

	watchEffectRecord    = reviewhttp.EffectRecord
	watchEffectStoreDisk = reviewhttp.EffectStoreDisk
	watchFenceResult     = reviewhttp.FenceResult
)

const (
	watchDecisionAdmit       = reviewhttp.DecisionAdmit
	watchDecisionReplay      = reviewhttp.DecisionReplay
	watchDecisionConflict    = reviewhttp.DecisionConflict
	watchDecisionRateLimited = reviewhttp.DecisionRateLimited
)

// DefaultWatchMutationFenceInput forwards to reviewhttp.DefaultWatchMutationFenceInput.
func DefaultWatchMutationFenceInput() WatchMutationFenceInput {
	return reviewhttp.DefaultWatchMutationFenceInput()
}

// WatchMutationFence forwards to reviewhttp.WatchMutationFence.
func WatchMutationFence(in WatchMutationFenceInput) (WatchMutationFenceResult, error) {
	return reviewhttp.WatchMutationFence(in)
}

type watchEffectStore struct {
	*reviewhttp.EffectStore
}

func newWatchEffectStore(dataDir string, nowFn func() time.Time) *watchEffectStore {
	return &watchEffectStore{EffectStore: reviewhttp.NewEffectStore(dataDir, nowFn)}
}

func (s *watchEffectStore) begin(ctx context.Context, effectKey, route, swarmID, canonicalDigest string) (watchFenceResult, error) {
	return s.EffectStore.Begin(ctx, effectKey, route, swarmID, canonicalDigest)
}

func (s *watchEffectStore) commit(effectKey, route, swarmID, canonicalDigest string, status int, body json.RawMessage) {
	s.EffectStore.Commit(effectKey, route, swarmID, canonicalDigest, status, body)
}

func (s *watchEffectStore) abortPending(effectKey, canonicalDigest string) {
	s.EffectStore.AbortPending(effectKey, canonicalDigest)
}

func canonicalEffectDigest(route, swarmID string, payload any) (string, error) {
	return reviewhttp.CanonicalEffectDigest(route, swarmID, payload)
}
