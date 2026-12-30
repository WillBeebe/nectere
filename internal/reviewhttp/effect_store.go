package reviewhttp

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
	// GlobalLimitPerMin is the global Watch & Repair mutation budget per minute.
	GlobalLimitPerMin = 6.0
	// SwarmLimitPerMin is the per-swarm Watch & Repair mutation budget per minute.
	SwarmLimitPerMin = 2.0
	// EffectsFileName is the durable idempotency fence ledger filename stored in dataDir.
	EffectsFileName = "watch_effects.json"
	// MaxEffectsBytes caps the serialized size of watch_effects.json on load.
	MaxEffectsBytes = 16 << 20
	// MaxJSONBodyBytes caps strict JSON request bodies on guarded mutation endpoints.
	MaxJSONBodyBytes = 4 << 20
)

type tokenBucket struct {
	capacity     float64
	tokens       float64
	refillPerSec float64
	last         time.Time
}

func newTokenBucket(perMinute float64, now time.Time) *tokenBucket {
	return &tokenBucket{
		capacity:     perMinute,
		tokens:       perMinute,
		refillPerSec: perMinute / 60.0,
		last:         now,
	}
}

func (b *tokenBucket) refillLocked(now time.Time) {
	if now.After(b.last) {
		elapsed := now.Sub(b.last).Seconds()
		b.tokens += elapsed * b.refillPerSec
		if b.tokens > b.capacity {
			b.tokens = b.capacity
		}
		b.last = now
	}
}

func (b *tokenBucket) availableLocked(now time.Time) bool {
	b.refillLocked(now)
	return b.tokens >= 1.0
}

func (b *tokenBucket) consumeLocked(now time.Time) bool {
	b.refillLocked(now)
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

// EffectRecord is one durable entry in watch_effects.json.
type EffectRecord struct {
	EffectKey       string          `json:"effect_key"`
	Route           string          `json:"route"`
	SwarmID         string          `json:"swarm_id,omitempty"`
	CanonicalDigest string          `json:"canonical_digest"`
	Pending         bool            `json:"pending,omitempty"`
	Status          int             `json:"status,omitempty"`
	Body            json.RawMessage `json:"body,omitempty"`
	RecordedAt      time.Time       `json:"recorded_at"`
}

// EffectStoreDisk is the versioned on-disk schema of watch_effects.json.
type EffectStoreDisk struct {
	Version int                      `json:"version"`
	Records map[string]*EffectRecord `json:"records"`
}

// EffectDecision classifies a fence admission attempt.
type EffectDecision int

const (
	DecisionAdmit EffectDecision = iota
	DecisionReplay
	DecisionConflict
	DecisionRateLimited
)

// FenceResult is returned by EffectStore.Begin.
type FenceResult struct {
	Decision EffectDecision
	Status   int
	Body     json.RawMessage
}

type inFlightEntry struct {
	route           string
	swarmID         string
	canonicalDigest string
	done            chan struct{}
}

// EffectStore enforces Watch & Repair mutation rate limits and durable
// EffectKey idempotency fencing via the compiled WatchMutationFence Fari policy.
type EffectStore struct {
	mu           sync.Mutex
	path         string
	nowFn        func() time.Time
	globalBucket *tokenBucket
	swarmBuckets map[string]*tokenBucket
	records      map[string]*EffectRecord
	inFlight     map[string]*inFlightEntry
	loadErr      error
}

// NewEffectStore initializes an EffectStore backed by dataDir/watch_effects.json
// when dataDir is non-empty. A corrupt or symlinked ledger records a persistent
// load error so subsequent Begin calls fail closed without overwriting the file.
func NewEffectStore(dataDir string, nowFn func() time.Time) *EffectStore {
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()
	st := &EffectStore{
		nowFn:        nowFn,
		globalBucket: newTokenBucket(GlobalLimitPerMin, now),
		swarmBuckets: make(map[string]*tokenBucket),
		records:      make(map[string]*EffectRecord),
		inFlight:     make(map[string]*inFlightEntry),
	}
	if dir := strings.TrimSpace(dataDir); dir != "" {
		st.path = filepath.Join(dir, EffectsFileName)
		st.loadFromDisk()
	}
	return st
}

// HasRecord reports whether effectKey currently exists in the in-memory ledger.
func (s *EffectStore) HasRecord(effectKey string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	_, ok := s.records[effectKey]
	s.mu.Unlock()
	return ok
}

func (s *EffectStore) loadFromDisk() {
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
	raw, err := io.ReadAll(io.LimitReader(f, MaxEffectsBytes+1))
	if err != nil {
		s.loadErr = fmt.Errorf("read watch effects ledger: %w", err)
		return
	}
	if len(raw) == 0 || len(raw) > MaxEffectsBytes {
		s.loadErr = errors.New("watch effects ledger empty or oversized")
		return
	}
	var disk EffectStoreDisk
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

func (s *EffectStore) persistLocked() error {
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
	raw, err := json.Marshal(EffectStoreDisk{Version: 1, Records: s.records})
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

// CanonicalEffectDigest hashes a canonicalized (route, swarmID, payload) tuple.
func CanonicalEffectDigest(route, swarmID string, payload any) (string, error) {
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

// Begin checks idempotency/conflicts BEFORE charging token buckets or running effects,
// waits context-aware for matching in-memory in-flight effects so concurrent duplicates replay
// cleanly, fails closed on corrupted ledgers or uncertain durable pending records, enforces
// 6/min global and 2/min per-swarm buckets via Fari WatchMutationFence, and persists a durable
// pending fence entry before returning DecisionAdmit.
func (s *EffectStore) Begin(ctx context.Context, effectKey, route, swarmID, canonicalDigest string) (FenceResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if s.loadErr != nil {
			s.mu.Unlock()
			return FenceResult{Decision: DecisionConflict}, s.loadErr
		}

		if inflight := s.inFlight[effectKey]; inflight != nil {
			if inflight.route != route || inflight.swarmID != swarmID || inflight.canonicalDigest != canonicalDigest {
				s.mu.Unlock()
				return FenceResult{Decision: DecisionConflict}, nil
			}
			done := inflight.done
			s.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return FenceResult{Decision: DecisionConflict}, ctx.Err()
			}
		}

		now := s.nowFn().UTC()
		var (
			conflict  bool
			duplicate bool
			cachedRec *EffectRecord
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
				sb = newTokenBucket(SwarmLimitPerMin, now)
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
			return FenceResult{Decision: DecisionConflict}, fErr
		}

		switch fariRes.Value {
		case "conflict":
			s.mu.Unlock()
			return FenceResult{Decision: DecisionConflict}, nil
		case "replay":
			res := FenceResult{
				Decision: DecisionReplay,
				Status:   cachedRec.Status,
				Body:     append(json.RawMessage(nil), cachedRec.Body...),
			}
			s.mu.Unlock()
			return res, nil
		case "rate_limited":
			s.mu.Unlock()
			return FenceResult{Decision: DecisionRateLimited}, nil
		case "admit":
		default:
			s.mu.Unlock()
			return FenceResult{Decision: DecisionConflict}, nil
		}

		// Atomically charge both buckets before writing durable fence.
		if !s.globalBucket.consumeLocked(now) {
			s.mu.Unlock()
			return FenceResult{Decision: DecisionRateLimited}, nil
		}
		if swarmScoped && !s.swarmBuckets[swarmID].consumeLocked(now) {
			s.globalBucket.tokens = min(s.globalBucket.capacity, s.globalBucket.tokens+1.0)
			s.mu.Unlock()
			return FenceResult{Decision: DecisionRateLimited}, nil
		}

		entry := &inFlightEntry{
			route:           route,
			swarmID:         swarmID,
			canonicalDigest: canonicalDigest,
			done:            make(chan struct{}),
		}
		s.inFlight[effectKey] = entry
		s.records[effectKey] = &EffectRecord{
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
			return FenceResult{Decision: DecisionConflict}, err
		}
		s.mu.Unlock()
		return FenceResult{Decision: DecisionAdmit}, nil
	}
}

// Commit finalizes an in-flight fence entry with its durable HTTP response.
func (s *EffectStore) Commit(effectKey, route, swarmID, canonicalDigest string, status int, body json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inflight := s.inFlight[effectKey]
	delete(s.inFlight, effectKey)
	s.records[effectKey] = &EffectRecord{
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

// AbortPending clears an uncommitted pending fence entry matching canonicalDigest
// and wakes any waiting duplicate callers.
func (s *EffectStore) AbortPending(effectKey, canonicalDigest string) {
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
