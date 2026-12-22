package resources

import (
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	bucketRecent429Window         = 60 * time.Second
	aimdMinWindow                 = 2
	aimdMaxInitWindow             = 16
	aimdDecreaseCooldown          = 2 * time.Second
	aimdSuccessThreshold          = 4
	DefaultSoftQuotaFloorPct      = 4.0
	Default3PSoftQuotaFloorPct    = 4.0
	DefaultNon3PSoftQuotaFloorPct = 0.0
	EnvSoftQuotaFloorPct          = "NECTERE_SOFT_QUOTA_FLOOR_PCT"
	Default3PHardQuotaFloorPct    = 2.0
	DefaultNon3PHardQuotaFloorPct = 0.0
	Env3PHardFloorPct             = "NECTERE_3P_HARD_FLOOR_PCT"
	EnvGeminiHardFloorPct         = "NECTERE_GEMINI_HARD_FLOOR_PCT"
	EnvNon3PHardFloorPct          = "NECTERE_NON3P_HARD_FLOOR_PCT"
)

// Is3PFamily reports whether family is a 3P quota family (Anthropic or OpenAI),
// evaluated from admission.fari (DecideAdmissionIs3p).
func Is3PFamily(family string) bool {
	res, err := DecideAdmissionIs3p(DecideAdmissionIs3pInput{Family: faritext.Keyword(family)})
	return err == nil && res.Is3p
}

func is3PFamily(family string) bool { return Is3PFamily(family) }

func parseEnvPctOptional(envKey string) (float64, bool) {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return max(0.0, min(100.0, v)), true
}

// SoftQuotaFloorPct returns the configured soft quota floor percentage clamped
// to [0, 100], defaulting to DefaultSoftQuotaFloorPct when unset or invalid.
func SoftQuotaFloorPct() float64 {
	if v, ok := parseEnvPctOptional(EnvSoftQuotaFloorPct); ok {
		return v
	}
	return DefaultSoftQuotaFloorPct
}

// SoftQuotaFloorPctForFamily returns the soft quota floor percentage for family.
// When NECTERE_SOFT_QUOTA_FLOOR_PCT is explicitly set to a valid finite number
// it applies to all families; otherwise 3P/Anthropic defaults to 4.0% and
// Gemini/non-3P defaults to 0.0%.
func SoftQuotaFloorPctForFamily(family string) float64 {
	if v, ok := parseEnvPctOptional(EnvSoftQuotaFloorPct); ok {
		return v
	}
	if is3PFamily(family) {
		return Default3PSoftQuotaFloorPct
	}
	return DefaultNon3PSoftQuotaFloorPct
}

// HardFloorPctForFamily returns the hard quota freeze floor percentage for
// family: 2.0% for 3P/Anthropic (overridable via NECTERE_3P_HARD_FLOOR_PCT)
// and 0.0% for Gemini/non-3P (overridable via NECTERE_GEMINI_HARD_FLOOR_PCT or
// NECTERE_NON3P_HARD_FLOOR_PCT).
func HardFloorPctForFamily(family string) float64 {
	if is3PFamily(family) {
		if v, ok := parseEnvPctOptional(Env3PHardFloorPct); ok {
			return v
		}
		return Default3PHardQuotaFloorPct
	}
	if strings.TrimSpace(os.Getenv(EnvGeminiHardFloorPct)) != "" {
		if v, ok := parseEnvPctOptional(EnvGeminiHardFloorPct); ok {
			return v
		}
		return DefaultNon3PHardQuotaFloorPct
	}
	if v, ok := parseEnvPctOptional(EnvNon3PHardFloorPct); ok {
		return v
	}
	return DefaultNon3PHardQuotaFloorPct
}

type FamilyObservation struct {
	Family               string
	Disabled, QuotaKnown bool
	QuotaPct             float64
	ResetAt              time.Time
}
type BucketObservation struct {
	Meta                                                 BucketMeta
	AnyEnabled, DisabledAll, QuotaKnown, Expired, Frozen bool
	QuotaPct, VerifierReservePct                         float64
	ResetAt                                              time.Time
}
type BucketObservations struct {
	ByBucket                   map[string]BucketObservation
	ModelBuckets, LabelBuckets map[string]string
}
type BucketMeta struct {
	BucketID     string   `json:"bucket_id"`
	Family       string   `json:"family"`
	Families     []string `json:"families,omitempty"`
	Unit         string   `json:"unit"`
	Window       string   `json:"window,omitempty"`
	Capacity     float64  `json:"capacity"`
	IsStaticHint bool     `json:"is_static_hint,omitempty"`
}

// AllFamilies returns all distinct lowercase families covered by this bucket.
func (m BucketMeta) AllFamilies() []string {
	var out []string
	add := func(raw string) {
		f := strings.ToLower(strings.TrimSpace(raw))
		if f != "" && f != "other" && !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	add(m.Family)
	for _, f := range m.Families {
		add(f)
	}
	return out
}

// MatchesFamily reports whether this bucket covers fam (case-insensitive).
func (m BucketMeta) MatchesFamily(fam string) bool {
	want := strings.ToLower(strings.TrimSpace(fam))
	if want == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(m.Family), want) {
		return true
	}
	for _, f := range m.Families {
		if strings.EqualFold(strings.TrimSpace(f), want) {
			return true
		}
	}
	return false
}

// Has3PFamily reports whether any family covered by this bucket is a 3P family.
func (m BucketMeta) Has3PFamily() bool {
	if Is3PFamily(m.Family) {
		return true
	}
	for _, f := range m.Families {
		if Is3PFamily(f) {
			return true
		}
	}
	return false
}

type BucketStatus struct {
	BucketID              string    `json:"bucket_id"`
	Family                string    `json:"family"`
	Unit                  string    `json:"unit"`
	Capacity              float64   `json:"capacity"`
	QuotaPct              float64   `json:"quota_pct"`
	QuotaKnown            bool      `json:"quota_known"`
	ResetAt               time.Time `json:"reset_at,omitempty"`
	InFlight              int       `json:"in_flight"`
	Window                int       `json:"window"`
	Frozen                bool      `json:"frozen"`
	DisabledAll           bool      `json:"disabled_all"`
	VerifierReservePct    float64   `json:"verifier_reserve_pct"`
	VerifierReserveActive bool      `json:"verifier_reserve_active"`
}

type aimdEntry struct {
	window             int
	inFlight           int
	successes          int
	lastDecrease       time.Time
	frozen             bool
	disabledAll        bool
	resetAt            time.Time
	deferred           bool
	meta               BucketMeta
	liveInCatalog      bool
	quotaPct           float64
	quotaKnown         bool
	expired            bool
	verifierReservePct float64
	recent429s         []time.Time
}

func (st *aimdEntry) checkExpiry(now time.Time) {
	if !st.disabledAll && !st.resetAt.IsZero() && !now.Before(st.resetAt) {
		st.frozen = false
		st.resetAt = time.Time{}
		st.expired = true
	}
}

func (st *aimdEntry) isFrozen(now time.Time) bool {
	st.checkExpiry(now)
	return st.frozen
}

func (st *aimdEntry) isVerifierReserveActive(now time.Time) bool {
	st.checkExpiry(now)
	return !st.expired && st.verifierReservePct > 0 && st.quotaKnown && st.quotaPct <= st.verifierReservePct
}

func (st *aimdEntry) decrease(minWin int, now time.Time) {
	st.successes = 0
	if st.lastDecrease.IsZero() || now.Sub(st.lastDecrease) >= aimdDecreaseCooldown {
		st.window = max(minWin, int(float64(st.window)*0.6))
		st.lastDecrease = now
	}
}

func (st *aimdEntry) release(minWin, maxWin int, was429 bool, now time.Time) {
	if st.inFlight > 0 {
		st.inFlight--
	}
	if was429 {
		st.decrease(minWin, now)
		return
	}
	st.successes++
	if st.successes >= aimdSuccessThreshold {
		st.successes = 0
		if st.window < maxWin {
			st.window++
		}
	}
}

func (st *aimdEntry) prune429s(now time.Time) int {
	if len(st.recent429s) == 0 {
		return 0
	}
	cutoff := now.Add(-bucketRecent429Window)
	n := 0
	for _, ts := range st.recent429s {
		if !ts.Before(cutoff) {
			st.recent429s[n] = ts
			n++
		}
	}
	st.recent429s = st.recent429s[:n]
	return n
}

type aimdPool struct {
	mu         sync.Mutex
	minWindow  int
	maxWindow  int
	initWindow int
	entries    map[string]*aimdEntry
	nowFn      func() time.Time
	nextObsSeq uint64
	lastObsSeq uint64
	lastObsAt  time.Time
}

func newAIMDPool(maxLocal int, seedKeys ...string) aimdPool {
	if maxLocal <= 0 {
		maxLocal = 64
	}
	maxLocal = max(aimdMinWindow, maxLocal)
	initWin := max(aimdMinWindow, min(aimdMaxInitWindow, maxLocal/2))
	entries := make(map[string]*aimdEntry, len(seedKeys))
	for _, k := range seedKeys {
		entries[k] = &aimdEntry{window: initWin}
	}
	return aimdPool{
		minWindow:  aimdMinWindow,
		maxWindow:  maxLocal,
		initWindow: initWin,
		entries:    entries,
		nowFn:      time.Now,
	}
}

func (p *aimdPool) now() time.Time {
	if p != nil && p.nowFn != nil {
		return p.nowFn()
	}
	return time.Now()
}

// BeginObservation allocates a monotonic sequence number before an asynchronous
// host catalog fetch so late/stale responses cannot overwrite newer observations.
func (p *aimdPool) beginObservation() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	p.nextObsSeq++
	seq := p.nextObsSeq
	p.mu.Unlock()
	return seq
}

// LastObservationSeq returns the sequence number of the latest applied observation.
func (p *aimdPool) LastObservationSeq() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	seq := p.lastObsSeq
	p.mu.Unlock()
	return seq
}

func (p *aimdPool) acceptObservationLocked(seq uint64, observedAt time.Time) bool {
	if seq > 0 && seq <= p.lastObsSeq {
		return false
	}
	if !observedAt.IsZero() && !p.lastObsAt.IsZero() && observedAt.Before(p.lastObsAt) {
		return false
	}
	if seq > 0 {
		if seq > p.nextObsSeq {
			p.nextObsSeq = seq
		}
		if seq > p.lastObsSeq {
			p.lastObsSeq = seq
		}
	} else {
		p.nextObsSeq++
		p.lastObsSeq = p.nextObsSeq
	}
	if !observedAt.IsZero() && (p.lastObsAt.IsZero() || observedAt.After(p.lastObsAt)) {
		p.lastObsAt = observedAt
	}
	return true
}

// HasWaiters reports whether any tracked key currently has deferred tasks awaiting dispatch.
func (p *aimdPool) HasWaiters() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, st := range p.entries {
		if st.deferred {
			return true
		}
	}
	return false
}

func (p *aimdPool) withLock(fn func(time.Time)) {
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	fn(now)
}

func poolLookup[T any](p *aimdPool, key string, fn func(*aimdEntry, time.Time) T) (T, bool) {
	var zero T
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return zero, false
	}
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.entries[k]
	if !ok {
		return zero, false
	}
	return fn(st, now), true
}

func (p *aimdPool) ensureKeyLocked(key string, initMeta func(string) BucketMeta) *aimdEntry {
	if st, ok := p.entries[key]; ok {
		return st
	}
	var meta BucketMeta
	if initMeta != nil {
		meta = initMeta(key)
	}
	st := &aimdEntry{meta: meta, window: p.initWindow}
	p.entries[key] = st
	return st
}

func (p *aimdPool) tryAcquireKey(key string, create bool, initMeta func(string) BucketMeta, blocked func(*aimdEntry, time.Time) bool) bool {
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return true
	}
	acquired := false
	p.withLock(func(now time.Time) {
		st, ok := p.entries[k]
		if !ok {
			if !create {
				acquired = true
				return
			}
			st = p.ensureKeyLocked(k, initMeta)
		}
		if st.isFrozen(now) || (blocked != nil && blocked(st, now)) || st.inFlight >= st.window {
			return
		}
		st.inFlight++
		acquired = true
	})
	return acquired
}

func (p *aimdPool) releaseKey(key string, was429, create, track429 bool, initMeta func(string) BucketMeta) {
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return
	}
	p.withLock(func(now time.Time) {
		st, ok := p.entries[k]
		if !ok {
			if !create {
				return
			}
			st = p.ensureKeyLocked(k, initMeta)
		}
		if track429 && was429 {
			st.recent429s = append(st.recent429s, now)
			st.prune429s(now)
		}
		st.release(p.minWindow, p.maxWindow, was429, now)
	})
}

func (p *aimdPool) record429Key(key string, create, track429 bool, initMeta func(string) BucketMeta) int {
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return 0
	}
	count := 0
	p.withLock(func(now time.Time) {
		st, ok := p.entries[k]
		if !ok {
			if !create {
				return
			}
			st = p.ensureKeyLocked(k, initMeta)
		}
		if track429 {
			st.recent429s = append(st.recent429s, now)
			count = st.prune429s(now)
		}
		st.decrease(p.minWindow, now)
	})
	return count
}

func (p *aimdPool) setDeferred(key string, deferred, createIfMissing bool, initMeta func(string) BucketMeta) {
	if p == nil {
		return
	}
	k := strings.TrimSpace(key)
	p.mu.Lock()
	defer p.mu.Unlock()
	if k != "" {
		if st, ok := p.entries[k]; ok {
			st.deferred = deferred
		} else if createIfMissing {
			p.ensureKeyLocked(k, initMeta).deferred = deferred
		}
		return
	}
	for _, st := range p.entries {
		st.deferred = deferred
	}
}

type FamilyAdmission struct{ aimdPool }

func (c *FamilyAdmission) BeginObservation() uint64 { return c.pool().beginObservation() }

func (c *FamilyAdmission) pool() *aimdPool {
	if c == nil {
		return nil
	}
	return &c.aimdPool
}

// NewFamilyAdmission constructs a per-family AIMD controller bounded by
// min=2, init=min(16, maxLocal/2) (clamped >= 2), and max=maxLocal.
func NewFamilyAdmission(maxLocal int) *FamilyAdmission {
	return &FamilyAdmission{aimdPool: newAIMDPool(maxLocal, "google", "anthropic", "openai")}
}

func NormalizeFamily(family string) string {
	res, err := DecideAdmissionFamily(DecideAdmissionFamilyInput{Family: faritext.Keyword(family)})
	if err != nil || res.Family == "none" {
		return ""
	}
	return res.Family
}

func (c *FamilyAdmission) TryAcquire(family string) bool {
	return c.pool().tryAcquireKey(NormalizeFamily(family), false, nil, nil)
}
func (c *FamilyAdmission) Release(family string, was429 bool) {
	c.pool().releaseKey(NormalizeFamily(family), was429, false, false, nil)
}
func (c *FamilyAdmission) Record429(family string) {
	c.pool().record429Key(NormalizeFamily(family), false, false, nil)
}
func (c *FamilyAdmission) Window(family string) int {
	if c == nil {
		return 0
	}
	if v, ok := poolLookup(c.pool(), NormalizeFamily(family), func(st *aimdEntry, _ time.Time) int { return st.window }); ok {
		return v
	}
	return c.maxWindow
}
func (c *FamilyAdmission) InFlight(family string) int {
	v, _ := poolLookup(c.pool(), NormalizeFamily(family), func(st *aimdEntry, _ time.Time) int { return st.inFlight })
	return v
}
func (c *FamilyAdmission) IsFrozen(family string) bool {
	v, _ := poolLookup(c.pool(), NormalizeFamily(family), (*aimdEntry).isFrozen)
	return v
}
func (c *FamilyAdmission) MarkDeferred(family string) {
	c.pool().setDeferred(NormalizeFamily(family), true, false, nil)
}
func (c *FamilyAdmission) ClearDeferred(family string) {
	c.pool().setDeferred(NormalizeFamily(family), false, false, nil)
}

// UpdateObservations refreshes freeze and low-quota AIMD signals from live models.
func (c *FamilyAdmission) UpdateObservations(models []FamilyObservation) {
	if c == nil || len(models) == 0 {
		return
	}
	c.UpdateObservationsSeq(0, models, c.pool().now())
}

// UpdateObservationsSeq applies family quota observations fenced by sequence and
// timestamp, returning false without mutating state when the observation is stale.
func (c *FamilyAdmission) UpdateObservationsSeq(seq uint64, models []FamilyObservation, observedAt time.Time) bool {
	if c == nil || len(models) == 0 {
		return false
	}
	type agg struct {
		seen, anyEnabled, anyQuotaKnown bool
		maxQuota                        float64
		resetAt                         time.Time
	}
	byFam := map[string]*agg{"google": {}, "anthropic": {}, "openai": {}}
	for _, m := range models {
		a := byFam[NormalizeFamily(m.Family)]
		if a == nil {
			continue
		}
		a.seen = true
		if m.Disabled {
			continue
		}
		a.anyEnabled = true
		if m.QuotaKnown {
			rt := m.ResetAt
			if !a.anyQuotaKnown || m.QuotaPct > a.maxQuota {
				a.anyQuotaKnown, a.maxQuota, a.resetAt = true, m.QuotaPct, rt
			} else if m.QuotaPct == a.maxQuota && a.resetAt.IsZero() {
				a.resetAt = rt
			}
		}
	}
	famHardFloors := map[string]float64{
		"google":    HardFloorPctForFamily("google"),
		"anthropic": HardFloorPctForFamily("anthropic"),
		"openai":    HardFloorPctForFamily("openai"),
	}
	famSoftFloors := map[string]float64{
		"google":    SoftQuotaFloorPctForFamily("google"),
		"anthropic": SoftQuotaFloorPctForFamily("anthropic"),
		"openai":    SoftQuotaFloorPctForFamily("openai"),
	}
	applied := false
	c.withLock(func(now time.Time) {
		if !c.acceptObservationLocked(seq, observedAt) {
			return
		}
		effNow := observedAt
		if effNow.IsZero() {
			effNow = now
		}
		for fam, a := range byFam {
			if !a.seen {
				continue
			}
			st := c.entries[fam]
			st.disabledAll = !a.anyEnabled
			st.frozen = !a.anyEnabled || (a.anyQuotaKnown && a.maxQuota <= famHardFloors[fam])
			st.resetAt = time.Time{}
			if st.frozen {
				st.resetAt = a.resetAt
			}
			if a.anyEnabled && a.anyQuotaKnown && a.maxQuota < famSoftFloors[fam] {
				st.decrease(c.minWindow, effNow)
			}
		}
		applied = true
	})
	return applied
}

func inferUnitFromBucketID(bid string) string {
	norm := strings.ToLower(strings.TrimSpace(bid))
	var res DecideAdmissionUnitResult
	for _, text := range faritext.Windows(faritext.Substring(norm), len("wtu")) {
		var err error
		res, err = DecideAdmissionUnit(DecideAdmissionUnitInput{BucketId: text})
		if err != nil || res.Unit == "" {
			return "calls"
		}
		if res.Wtu {
			break
		}
	}
	return res.Unit
}

func bucketStatusQuotaPct(st BucketStatus) int {
	switch {
	case st.DisabledAll || st.Frozen:
		return 0
	case st.QuotaKnown:
		pct := int(math.Round(st.QuotaPct))
		if pct < 0 {
			return 0
		}
		if pct > 100 {
			return 100
		}
		return pct
	default:
		return 100
	}
}

type BucketAdmission struct {
	aimdPool
	modelsUnavailable bool
	modelProfile      string
	modelBuckets      map[string]string
	labelBuckets      map[string]string
	models            []lsclient.ModelInfo
	staticHints       map[string]BucketMeta
	enumHints         map[string]string
}

func (c *BucketAdmission) BeginObservation() uint64 { return c.pool().beginObservation() }

func (c *BucketAdmission) SetModelProfile(profile string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.modelProfile = strings.ToLower(strings.TrimSpace(profile))
	c.mu.Unlock()
}

func (c *BucketAdmission) ModelProfile() string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	p := c.modelProfile
	c.mu.Unlock()
	return p
}

func NewBucketAdmission(maxLocal int, staticHints map[string]BucketMeta, enumHints map[string]string) *BucketAdmission {
	return &BucketAdmission{
		aimdPool:    newAIMDPool(maxLocal),
		staticHints: maps.Clone(staticHints), enumHints: maps.Clone(enumHints),
		modelBuckets: make(map[string]string),
		labelBuckets: make(map[string]string),
	}
}

func (c *BucketAdmission) pool() *aimdPool {
	if c == nil {
		return nil
	}
	return &c.aimdPool
}

func (c *BucketAdmission) defaultBucketMeta(bid string) BucketMeta {
	if hint, ok := c.staticHints[bid]; ok {
		return hint
	}
	return BucketMeta{BucketID: bid, Unit: inferUnitFromBucketID(bid)}
}

func statusFromEntry(st *aimdEntry, now time.Time) BucketStatus {
	return BucketStatus{
		BucketID: st.meta.BucketID, Family: st.meta.Family, Unit: st.meta.Unit, Capacity: st.meta.Capacity,
		QuotaPct: st.quotaPct, QuotaKnown: st.quotaKnown, ResetAt: st.resetAt,
		InFlight: st.inFlight, Window: st.window, Frozen: st.isFrozen(now),
		DisabledAll: st.disabledAll, VerifierReservePct: st.verifierReservePct,
		VerifierReserveActive: st.isVerifierReserveActive(now),
	}
}

func (c *BucketAdmission) UpdateObservations(models []lsclient.ModelInfo, agg BucketObservations, now time.Time) {
	c.UpdateObservationsSeq(0, models, agg, now)
}

// UpdateObservationsSeq applies bucket observations fenced by sequence and
// timestamp, returning false without mutating state when the observation is stale.
func (c *BucketAdmission) UpdateObservationsSeq(seq uint64, models []lsclient.ModelInfo, agg BucketObservations, now time.Time) bool {
	if c == nil || len(models) == 0 {
		return false
	}
	envSoft, hasEnvSoft := parseEnvPctOptional(EnvSoftQuotaFloorPct)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.acceptObservationLocked(seq, now) {
		return false
	}
	c.models = append([]lsclient.ModelInfo(nil), models...)
	c.modelsUnavailable = false
	c.modelBuckets, c.labelBuckets = maps.Clone(agg.ModelBuckets), maps.Clone(agg.LabelBuckets)
	for _, st := range c.entries {
		st.liveInCatalog = false
	}
	for bid, bv := range agg.ByBucket {
		st := c.ensureKeyLocked(bid, c.defaultBucketMeta)
		prevFrozenSameWindow := st.quotaKnown && st.frozen && !st.resetAt.IsZero() && now.Before(st.resetAt) &&
			!bv.QuotaKnown && !bv.Expired && !bv.ResetAt.IsZero() && bv.ResetAt.Sub(st.resetAt).Abs() <= 5*time.Second
		st.meta, st.liveInCatalog, st.disabledAll, st.quotaKnown, st.expired = bv.Meta, true, bv.DisabledAll, bv.QuotaKnown, bv.Expired
		st.quotaPct, st.resetAt, st.verifierReservePct, st.frozen = bv.QuotaPct, bv.ResetAt, bv.VerifierReservePct, bv.Frozen
		if prevFrozenSameWindow {
			st.quotaKnown, st.quotaPct, st.frozen = true, 0, true
		}
		st.checkExpiry(now)
		famSoftFloor := DefaultNon3PSoftQuotaFloorPct
		if hasEnvSoft {
			famSoftFloor = envSoft
		} else if st.meta.Has3PFamily() {
			famSoftFloor = Default3PSoftQuotaFloorPct
		}
		if bv.AnyEnabled && bv.QuotaKnown && !st.expired && bv.QuotaPct < famSoftFloor {
			st.decrease(c.minWindow, now)
		}
	}
	return true
}

func (c *BucketAdmission) AdvertisedBucketQuotas() (map[string]int, map[string]int) {
	if c == nil {
		return nil, map[string]int{}
	}
	bucketPct := make(map[string]int)
	famPct := make(map[string]int)
	c.withLock(func(now time.Time) {
		hasCatalog := len(c.models) > 0
		authoritative := make(map[string]struct{}, len(c.entries))
		livePctByKey := make(map[string]int, len(c.entries))
		for bid, st := range c.entries {
			if st == nil || (hasCatalog && !st.liveInCatalog) {
				continue
			}
			bs := statusFromEntry(st, now)
			pct := bucketStatusQuotaPct(bs)
			bucketPct[bid] = pct
			livePctByKey[bid] = pct
			authoritative[bid] = struct{}{}
			for _, fam := range st.meta.AllFamilies() {
				if prev, exists := famPct[fam]; !exists || pct > prev {
					famPct[fam] = pct
				}
			}
		}
		for upperEnum, liveBid := range c.modelBuckets {
			hbid, ok := c.enumHints[upperEnum]
			if !ok || hbid == "" || hbid == liveBid {
				continue
			}
			if _, isAuth := authoritative[hbid]; isAuth {
				continue
			}
			pct, ok := livePctByKey[liveBid]
			if !ok {
				continue
			}
			if prev, exists := bucketPct[hbid]; !exists || pct < prev {
				bucketPct[hbid] = pct
			}
		}
	})
	if len(bucketPct) == 0 {
		bucketPct = nil
	}
	return bucketPct, famPct
}

func (c *BucketAdmission) Status(bucketID string) (BucketStatus, bool) {
	return poolLookup(c.pool(), bucketID, statusFromEntry)
}

func (c *BucketAdmission) AllStatuses() map[string]BucketStatus {
	if c == nil {
		return map[string]BucketStatus{}
	}
	out := make(map[string]BucketStatus)
	c.withLock(func(now time.Time) {
		for bid, st := range c.entries {
			out[bid] = statusFromEntry(st, now)
		}
	})
	return out
}

func (c *BucketAdmission) IsBucketFrozen(bucketID string) bool {
	v, _ := poolLookup(c.pool(), bucketID, (*aimdEntry).isFrozen)
	return v
}
func (c *BucketAdmission) IsBucketDegradedQuota(bucketID string) bool {
	envSoft, hasEnvSoft := parseEnvPctOptional(EnvSoftQuotaFloorPct)
	v, _ := poolLookup(c.pool(), bucketID, func(st *aimdEntry, now time.Time) bool {
		softFloor := DefaultNon3PSoftQuotaFloorPct
		if hasEnvSoft {
			softFloor = envSoft
		} else if st.meta.Has3PFamily() {
			softFloor = Default3PSoftQuotaFloorPct
		}
		return st.isFrozen(now) || (!st.expired && st.quotaKnown && st.quotaPct <= softFloor)
	})
	return v
}
func (c *BucketAdmission) IsVerifierReserveActive(bucketID string) bool {
	v, _ := poolLookup(c.pool(), bucketID, (*aimdEntry).isVerifierReserveActive)
	return v
}
func (c *BucketAdmission) TryAcquire(bucketID string, verifier bool) bool {
	return c.pool().tryAcquireKey(bucketID, true, c.defaultBucketMeta, func(st *aimdEntry, now time.Time) bool { return !verifier && st.isVerifierReserveActive(now) })
}
func (c *BucketAdmission) ReleaseBucket(bucketID string, was429 bool) {
	c.pool().releaseKey(bucketID, was429, true, true, c.defaultBucketMeta)
}
func (c *BucketAdmission) RecordBucket429(bucketID string) int {
	return c.pool().record429Key(bucketID, true, true, c.defaultBucketMeta)
}
func (c *BucketAdmission) Recent429Count(bucketID string) int {
	v, _ := poolLookup(c.pool(), bucketID, (*aimdEntry).prune429s)
	return v
}
func (c *BucketAdmission) MarkDeferredBucket(bucketID string) {
	c.pool().setDeferred(bucketID, true, true, c.defaultBucketMeta)
}
func (c *BucketAdmission) ClearDeferredBucket(bucketID string) {
	c.pool().setDeferred(bucketID, false, false, nil)
}

func (c *BucketAdmission) isFamilyUnavailable(family string, verifier bool) bool {
	fam := strings.ToLower(strings.TrimSpace(family))
	if c == nil || fam == "" {
		return false
	}
	found, avail := false, false
	c.withLock(func(now time.Time) {
		for _, st := range c.entries {
			if st.liveInCatalog && st.meta.MatchesFamily(fam) {
				found = true
				if !st.isFrozen(now) && (verifier || !st.isVerifierReserveActive(now)) {
					avail = true
					return
				}
			}
		}
	})
	return found && !avail
}

// Is3PUnavailable reports whether every live 3P (Anthropic/OpenAI) bucket is
// unavailable for the given verifier/worker reserve mode.
func (c *BucketAdmission) Is3PUnavailable(verifier bool) bool {
	if c == nil {
		return false
	}
	found, avail := false, false
	c.withLock(func(now time.Time) {
		for _, st := range c.entries {
			if st.liveInCatalog && st.meta.Has3PFamily() {
				found = true
				if !st.isFrozen(now) && (verifier || !st.isVerifierReserveActive(now)) {
					avail = true
					return
				}
			}
		}
	})
	return found && !avail
}

// Is3PExhausted reports whether every live 3P (Anthropic/OpenAI) bucket is frozen/disabled.
func (c *BucketAdmission) Is3PExhausted() bool {
	return c.Is3PUnavailable(true)
}

func (c *BucketAdmission) IsFamilyUnavailable(family string, verifier bool) bool {
	return c.isFamilyUnavailable(family, verifier)
}
func (c *BucketAdmission) IsFamilyExhausted(family string) bool {
	return c.isFamilyUnavailable(family, true)
}
func (c *BucketAdmission) ResetAt(bucketID string) time.Time {
	v, _ := poolLookup(c.pool(), bucketID, func(st *aimdEntry, now time.Time) time.Time { st.checkExpiry(now); return st.resetAt })
	return v
}
func (c *BucketAdmission) ModelsSnapshot() []lsclient.ModelInfo {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.modelsUnavailable {
		return nil
	}
	return slices.Clone(c.models)
}

// ForgetModelsSnapshot invalidates routing candidates while retaining bucket
// accounting for admitted work and outstanding quota waits.
func (c *BucketAdmission) ForgetModelsSnapshot() {
	c.ForgetModelsSnapshotSeq(0)
}

// ForgetModelsSnapshotSeq invalidates routing candidates only when seq is not
// superseded by a newer observation.
func (c *BucketAdmission) ForgetModelsSnapshotSeq(seq uint64) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.acceptObservationLocked(seq, time.Time{}) {
		return false
	}
	c.modelsUnavailable = true
	return true
}

func (p *aimdPool) SetClockForTests(fn func() time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nowFn = fn
}
func (c *FamilyAdmission) Now() time.Time { return c.pool().now() }
func (c *BucketAdmission) Now() time.Time { return c.pool().now() }
func (c *BucketAdmission) LookupBucket(enum, label string) string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if b := c.modelBuckets[enum]; b != "" {
		return b
	}
	return c.labelBuckets[label]
}
