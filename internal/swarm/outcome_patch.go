package swarm

import (
	"bytes"
	"errors"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Submitted artifacts only. Never inspect a live checkout or infer worker
// authorship from owned_paths. Bound both the verified bytes and each response.
const (
	MaxOutcomePatchBytes        = 8 << 20
	outcomePatchPageBytes       = 16 << 10
	outcomePatchCacheMaxEntries = 2
	outcomePatchCacheMaxBytes   = 16 << 20
	outcomePatchCacheTTL        = 30 * time.Second
)

var (
	ErrOutcomePatchText   = errors.New("patch must contain plain UTF-8 text")
	ErrOutcomePatchOffset = errors.New("invalid patch byte offset")
	errOutcomePatchStale  = errors.New("no matching signed patch")
)

type OutcomePatchPage struct {
	Task       string  `json:"task"`
	Generation uint64  `json:"generation"`
	ReportRef  string  `json:"report_ref"`
	Ref        string  `json:"ref"`
	Offset     uint64  `json:"offset"`
	TotalBytes uint64  `json:"total_bytes"`
	Content    string  `json:"content"`
	NextOffset *uint64 `json:"next_offset"`
}

type outcomePatchCacheKey struct {
	dataDir string
	swarmID string
	digest  string
	size    uint64
}

type verifiedOutcomePatchEntry struct {
	key       outcomePatchCacheKey
	raw       []byte
	expiresAt time.Time
	lastUsed  time.Time
}

type verifiedOutcomePatchCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	ttl        time.Duration
	nowFn      func() time.Time
	totalBytes int64
	hits       int64
	misses     int64
	entries    []verifiedOutcomePatchEntry
}

var outcomePatchCache = &verifiedOutcomePatchCache{
	maxEntries: outcomePatchCacheMaxEntries,
	maxBytes:   outcomePatchCacheMaxBytes,
	ttl:        outcomePatchCacheTTL,
}

func (c *verifiedOutcomePatchCache) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *verifiedOutcomePatchCache) pruneExpiredLocked(now time.Time) {
	kept := c.entries[:0]
	for i := range c.entries {
		if now.Before(c.entries[i].expiresAt) {
			kept = append(kept, c.entries[i])
		} else {
			c.totalBytes -= int64(len(c.entries[i].raw))
		}
	}
	clear(c.entries[len(kept):])
	c.entries = kept
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
}

func (c *verifiedOutcomePatchCache) get(key outcomePatchCacheKey) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.pruneExpiredLocked(now)
	for i := range c.entries {
		if c.entries[i].key == key {
			c.entries[i].lastUsed = now
			c.hits++
			return c.entries[i].raw, true
		}
	}
	c.misses++
	return nil, false
}

func (c *verifiedOutcomePatchCache) put(key outcomePatchCacheKey, raw []byte) {
	if c == nil || len(raw) == 0 {
		return
	}
	size := int64(len(raw))
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.pruneExpiredLocked(now)
	if size > c.maxBytes {
		return
	}
	for i := range c.entries {
		if c.entries[i].key == key {
			c.entries[i].lastUsed = now
			c.entries[i].expiresAt = now.Add(c.ttl)
			return
		}
	}
	for len(c.entries) > 0 && (len(c.entries) >= c.maxEntries || c.totalBytes+size > c.maxBytes) {
		oldestIdx := 0
		for i := 1; i < len(c.entries); i++ {
			if c.entries[i].lastUsed.Before(c.entries[oldestIdx].lastUsed) {
				oldestIdx = i
			}
		}
		c.totalBytes -= int64(len(c.entries[oldestIdx].raw))
		c.entries = slices.Delete(c.entries, oldestIdx, oldestIdx+1)
	}
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
	c.entries = append(c.entries, verifiedOutcomePatchEntry{
		key:       key,
		raw:       raw,
		expiresAt: now.Add(c.ttl),
		lastUsed:  now,
	})
	c.totalBytes += size
}

func (c *verifiedOutcomePatchCache) stats() (entries int, totalBytes, hits, misses int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(c.now())
	return len(c.entries), c.totalBytes, c.hits, c.misses
}

func (c *verifiedOutcomePatchCache) reset() {
	c.mu.Lock()
	clear(c.entries)
	c.entries = nil
	c.totalBytes = 0
	c.hits = 0
	c.misses = 0
	c.nowFn = nil
	c.mu.Unlock()
}

func (m *Manager) outcomePatchRef(swarmID, task string, gen uint64, report, digest string) (nex.ArtifactRef, string) {
	s, ok := m.GetSwarmReadOnly(swarmID)
	if !ok || s == nil || s.SwarmID != swarmID {
		return nex.ArtifactRef{}, ""
	}
	t := s.Tasks[task]
	if t == nil || t.Generation != gen || t.ReportHash != report || t.Result == nil {
		return nex.ArtifactRef{}, ""
	}
	o := outcomeProof(s, BuildOutcome(s, ComputeEffectiveTaskStats(s)), true)
	if o.Subject == nil || o.Subject.Task != task || !slices.Contains(o.Actions, "inspect_changes") {
		return nex.ArtifactRef{}, ""
	}
	for _, slot := range []string{"patch", "diff"} {
		ref, ok := t.Artifacts[slot]
		if ok && ref.Digest == digest && ref.Size > 0 && ref.Size <= MaxOutcomePatchBytes && ref.Validate() == nil &&
			slices.Contains(t.Result.Artifacts, nex.TaskArtifact{Slot: slot, Digest: digest}) {
			return ref, t.ResultHash
		}
	}
	return nex.ArtifactRef{}, ""
}

func (m *Manager) OutcomePatch(swarmID, task string, gen uint64, report, digest string, offset uint64) (OutcomePatchPage, error) {
	ref, head := m.outcomePatchRef(swarmID, task, gen, report, digest)
	if head == "" {
		return OutcomePatchPage{}, errOutcomePatchStale
	}
	if offset >= ref.Size {
		return OutcomePatchPage{}, ErrOutcomePatchOffset
	}
	cacheKey := outcomePatchCacheKey{
		dataDir: m.dataDir,
		swarmID: swarmID,
		digest:  ref.Digest,
		size:    ref.Size,
	}
	raw, cached := outcomePatchCache.get(cacheKey)
	if !cached {
		ls, err := m.getLiveShallow(swarmID)
		if err != nil {
			return OutcomePatchPage{}, errOutcomePatchStale
		}
		arts, err := m.ensureArtifacts(ls)
		if err != nil {
			return OutcomePatchPage{}, errOutcomePatchStale
		}
		raw, err = arts.GetVerified(ref)
		if err != nil || uint64(len(raw)) != ref.Size {
			return OutcomePatchPage{}, errOutcomePatchStale
		}
		if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
			return OutcomePatchPage{}, ErrOutcomePatchText
		}
		outcomePatchCache.put(cacheKey, raw)
	}
	if !utf8.RuneStart(raw[offset]) {
		return OutcomePatchPage{}, ErrOutcomePatchOffset
	}
	end := min(offset+outcomePatchPageBytes, ref.Size)
	for end < ref.Size && !utf8.RuneStart(raw[end]) {
		end--
	}
	page := OutcomePatchPage{
		Task:       task,
		Generation: gen,
		ReportRef:  report,
		Ref:        digest,
		Offset:     offset,
		TotalBytes: ref.Size,
		Content:    string(raw[offset:end]),
	}
	if end < ref.Size {
		page.NextOffset = &end
	}
	return page, nil
}
