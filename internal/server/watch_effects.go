package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/eventum/contract"
)

const (
	watchGlobalLimitPerMin = 6.0
	watchSwarmLimitPerMin  = 2.0
	watchEffectsFileName   = "watch_effects.json"
	maxWatchEffectsBytes   = 16 << 20
)

var (
	errWatchEffectConflict    = errors.New("watch effect key conflict")
	errWatchEffectRateLimited = errors.New("watch mutation rate limit exceeded")
)

type watchTokenBucket struct {
	capacity     float64
	tokens       float64
	refillPerSec float64
	last         time.Time
}

func newWatchTokenBucket(perMinute float64, now time.Time) *watchTokenBucket {
	return &watchTokenBucket{
		capacity:     perMinute,
		tokens:       perMinute,
		refillPerSec: perMinute / 60.0,
		last:         now,
	}
}

func (b *watchTokenBucket) refillLocked(now time.Time) {
	if now.After(b.last) {
		elapsed := now.Sub(b.last).Seconds()
		b.tokens += elapsed * b.refillPerSec
		if b.tokens > b.capacity {
			b.tokens = b.capacity
		}
		b.last = now
	}
}

func (b *watchTokenBucket) availableLocked(now time.Time) bool {
	b.refillLocked(now)
	return b.tokens >= 1.0
}

func (b *watchTokenBucket) consumeLocked(now time.Time) bool {
	b.refillLocked(now)
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

type watchEffectRecord struct {
	EffectKey       string          `json:"effect_key"`
	Route           string          `json:"route"`
	SwarmID         string          `json:"swarm_id,omitempty"`
	CanonicalDigest string          `json:"canonical_digest"`
	Pending         bool            `json:"pending,omitempty"`
	Status          int             `json:"status,omitempty"`
	Body            json.RawMessage `json:"body,omitempty"`
	RecordedAt      time.Time       `json:"recorded_at"`
}

type watchEffectStoreDisk struct {
	Version int                           `json:"version"`
	Records map[string]*watchEffectRecord `json:"records"`
}

type watchEffectDecision int

const (
	watchDecisionAdmit watchEffectDecision = iota
	watchDecisionReplay
	watchDecisionConflict
	watchDecisionRateLimited
)

type watchFenceResult struct {
	Decision watchEffectDecision
	Status   int
	Body     json.RawMessage
}

type watchInFlightEntry struct {
	route           string
	swarmID         string
	canonicalDigest string
	done            chan struct{}
}

type watchEffectStore struct {
	mu           sync.Mutex
	path         string
	nowFn        func() time.Time
	globalBucket *watchTokenBucket
	swarmBuckets map[string]*watchTokenBucket
	records      map[string]*watchEffectRecord
	inFlight     map[string]*watchInFlightEntry
	loadErr      error
}

func newWatchEffectStore(dataDir string, nowFn func() time.Time) *watchEffectStore {
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()
	st := &watchEffectStore{
		nowFn:        nowFn,
		globalBucket: newWatchTokenBucket(watchGlobalLimitPerMin, now),
		swarmBuckets: make(map[string]*watchTokenBucket),
		records:      make(map[string]*watchEffectRecord),
		inFlight:     make(map[string]*watchInFlightEntry),
	}
	if dir := strings.TrimSpace(dataDir); dir != "" {
		st.path = filepath.Join(dir, watchEffectsFileName)
		st.loadFromDisk()
	}
	return st
}

func (s *watchEffectStore) loadFromDisk() {
	if s.path == "" {
		return
	}
	lst, err := os.Lstat(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		s.loadErr = fmt.Errorf("stat watch effects ledger: %w", err)
		return
	}
	if lst.Mode()&os.ModeSymlink != 0 || !lst.Mode().IsRegular() {
		s.loadErr = errors.New("watch effects ledger must be a regular non-symlink file")
		return
	}
	f, err := os.OpenFile(s.path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		s.loadErr = fmt.Errorf("open watch effects ledger: %w", err)
		return
	}
	defer f.Close()
	fst, err := f.Stat()
	if err != nil || !os.SameFile(lst, fst) {
		s.loadErr = errors.New("watch effects ledger changed during open")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxWatchEffectsBytes+1))
	if err != nil {
		s.loadErr = fmt.Errorf("read watch effects ledger: %w", err)
		return
	}
	if len(raw) == 0 || len(raw) > maxWatchEffectsBytes {
		s.loadErr = errors.New("watch effects ledger empty or oversized")
		return
	}
	var disk watchEffectStoreDisk
	if err := json.Unmarshal(raw, &disk); err != nil {
		s.loadErr = fmt.Errorf("decode watch effects ledger: %w", err)
		return
	}
	if disk.Version != 1 || disk.Records == nil {
		s.loadErr = errors.New("watch effects ledger invalid version or records")
		return
	}
	for k, rec := range disk.Records {
		if k == "" || rec == nil || rec.EffectKey != k || rec.CanonicalDigest == "" || rec.Route == "" {
			s.loadErr = errors.New("watch effects ledger contains invalid record")
			return
		}
		if !rec.Pending && rec.Status < 200 {
			s.loadErr = errors.New("watch effects ledger contains invalid committed status")
			return
		}
		s.records[k] = rec
	}
}

func (s *watchEffectStore) persistLocked() error {
	if s.loadErr != nil {
		return s.loadErr
	}
	if s.path == "" {
		return nil
	}
	dir := filepath.Dir(s.path)
	if lst, err := os.Lstat(dir); err == nil {
		if lst.Mode()&os.ModeSymlink != 0 || !lst.IsDir() {
			return errors.New("watch effects directory invalid or symlink")
		}
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if lst, err := os.Lstat(s.path); err == nil {
		if lst.Mode()&os.ModeSymlink != 0 || !lst.Mode().IsRegular() {
			return errors.New("watch effects file must not be a symlink")
		}
	}
	raw, err := json.Marshal(watchEffectStoreDisk{Version: 1, Records: s.records})
	if err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", s.path, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(raw)
	cErr := f.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmp)
		return errors.Join(wErr, cErr)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func canonicalEffectDigest(route, swarmID string, payload any) (string, error) {
	raw, err := contract.CanonicalizeValue(struct {
		Route   string `json:"route"`
		SwarmID string `json:"swarm_id,omitempty"`
		Payload any    `json:"payload"`
	}{
		Route:   route,
		SwarmID: swarmID,
		Payload: payload,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// begin checks idempotency/conflicts BEFORE charging token buckets or running effects,
// waits context-aware for matching in-memory in-flight effects so concurrent duplicates replay
// cleanly, fails closed on corrupted ledgers or uncertain durable pending records, enforces
// 6/min global and 2/min per-swarm buckets via Fari WatchMutationFence, and persists a durable
// pending fence entry before returning watchDecisionAdmit.
func (s *watchEffectStore) begin(ctx context.Context, effectKey, route, swarmID, canonicalDigest string) (watchFenceResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if s.loadErr != nil {
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionConflict}, s.loadErr
		}

		if inflight := s.inFlight[effectKey]; inflight != nil {
			if inflight.route != route || inflight.swarmID != swarmID || inflight.canonicalDigest != canonicalDigest {
				s.mu.Unlock()
				return watchFenceResult{Decision: watchDecisionConflict}, nil
			}
			done := inflight.done
			s.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return watchFenceResult{Decision: watchDecisionConflict}, ctx.Err()
			}
		}

		now := s.nowFn().UTC()
		var (
			conflict  bool
			duplicate bool
			cachedRec *watchEffectRecord
		)
		if existing, ok := s.records[effectKey]; ok && existing != nil {
			if existing.Pending || existing.Route != route || existing.SwarmID != swarmID || existing.CanonicalDigest != canonicalDigest {
				conflict = true
			} else {
				duplicate = true
				cachedRec = existing
			}
		}

		swarmScoped := swarmID != ""
		var swarmAvail bool
		globalAvail := s.globalBucket.availableLocked(now)
		if swarmScoped {
			sb := s.swarmBuckets[swarmID]
			if sb == nil {
				sb = newWatchTokenBucket(watchSwarmLimitPerMin, now)
				s.swarmBuckets[swarmID] = sb
			}
			swarmAvail = sb.availableLocked(now)
		} else {
			swarmAvail = true
		}

		fariRes, fErr := WatchMutationFence(WatchMutationFenceInput{
			KeyConflict:     conflict,
			KeyInFlight:     false,
			DuplicateMatch:  duplicate,
			GlobalAvailable: globalAvail,
			SwarmScoped:     swarmScoped,
			SwarmAvailable:  swarmAvail,
		})
		if fErr != nil {
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionConflict}, fErr
		}

		switch fariRes.Value {
		case "conflict":
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionConflict}, nil
		case "replay":
			res := watchFenceResult{
				Decision: watchDecisionReplay,
				Status:   cachedRec.Status,
				Body:     append(json.RawMessage(nil), cachedRec.Body...),
			}
			s.mu.Unlock()
			return res, nil
		case "rate_limited":
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionRateLimited}, nil
		case "admit":
		default:
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionConflict}, nil
		}

		// Atomically charge both buckets before writing durable fence.
		if !s.globalBucket.consumeLocked(now) {
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionRateLimited}, nil
		}
		if swarmScoped && !s.swarmBuckets[swarmID].consumeLocked(now) {
			s.globalBucket.tokens = min(s.globalBucket.capacity, s.globalBucket.tokens+1.0)
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionRateLimited}, nil
		}

		entry := &watchInFlightEntry{
			route:           route,
			swarmID:         swarmID,
			canonicalDigest: canonicalDigest,
			done:            make(chan struct{}),
		}
		s.inFlight[effectKey] = entry
		s.records[effectKey] = &watchEffectRecord{
			EffectKey:       effectKey,
			Route:           route,
			SwarmID:         swarmID,
			CanonicalDigest: canonicalDigest,
			Pending:         true,
			RecordedAt:      now,
		}
		if err := s.persistLocked(); err != nil {
			delete(s.inFlight, effectKey)
			delete(s.records, effectKey)
			close(entry.done)
			s.mu.Unlock()
			return watchFenceResult{Decision: watchDecisionConflict}, err
		}
		s.mu.Unlock()
		return watchFenceResult{Decision: watchDecisionAdmit}, nil
	}
}

func (s *watchEffectStore) commit(effectKey, route, swarmID, canonicalDigest string, status int, body json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inflight := s.inFlight[effectKey]
	delete(s.inFlight, effectKey)
	s.records[effectKey] = &watchEffectRecord{
		EffectKey:       effectKey,
		Route:           route,
		SwarmID:         swarmID,
		CanonicalDigest: canonicalDigest,
		Pending:         false,
		Status:          status,
		Body:            append(json.RawMessage(nil), body...),
		RecordedAt:      s.nowFn().UTC(),
	}
	_ = s.persistLocked()
	if inflight != nil {
		close(inflight.done)
	}
}

func (s *watchEffectStore) abortPending(effectKey, canonicalDigest string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inflight := s.inFlight[effectKey]
	delete(s.inFlight, effectKey)
	if cur, ok := s.records[effectKey]; ok && cur != nil && cur.Pending && cur.CanonicalDigest == canonicalDigest {
		delete(s.records, effectKey)
		_ = s.persistLocked()
	}
	if inflight != nil {
		close(inflight.done)
	}
}
