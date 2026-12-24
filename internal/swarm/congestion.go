package swarm

import (
	"bytes"
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/polw5"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const (
	EnvCongestionPickerPath    = modelprofile.EnvCongestionPickerPath
	EnvCongestionROPath        = modelprofile.EnvCongestionROPath
	EnvCongestionRWPath        = modelprofile.EnvCongestionRWPath
	EnvCongestionAsyncSWR      = modelprofile.EnvCongestionAsyncSWR
	MaxCongestionPickerBytes   = 262144
	CongestionStaleDuration    = 15 * time.Minute
	CongestionSWRCacheTTL      = 30 * time.Second
	CongestionNegativeCooldown = 60 * time.Second
	congestionCacheEntryTTL    = 5 * time.Minute
	DegradedArmShareThreshold  = 0.50
	PoolOverlapThreshold       = 0.50

	recipeLaunchPrepSuffix = "-approved-launch-prep-only"
)

// PoolCongestion holds normalized fleet congestion metrics and serving-pool
// weight distribution for a single entry in picker.json.
type PoolCongestion struct {
	Name             string
	ServingPool      string
	Bucket           string
	RerollMode       string
	Is3P             bool
	IsComposite      bool
	WaitMeanS        *float64
	TurnMeanS        *float64
	StallPct         *float64
	ErrPct           *float64
	EffPct           *float64
	DegradedArmShare float64
	ArmWeights       map[string]float64
}

// CongestionSnapshot represents a parsed picker.json fleet congestion snapshot.
type CongestionSnapshot struct {
	Available   bool
	Stale       bool
	SourcePath  string
	GeneratedAt time.Time
	Pools       map[string]PoolCongestion
	ByEnum      map[string]PoolCongestion
	ByLabel     map[string]PoolCongestion
}

type cachedPickerEntry struct {
	mtimeNS, size int64
	valid         bool
	cachedAt      time.Time
	snap          CongestionSnapshot
}

// CongestionLoader reads and caches picker.json with ro -> rw freshness fallback
// and fail-open behavior on missing, invalid, oversized, or stale snapshots.
type CongestionLoader struct {
	roPath, rwPath      string
	nowFn               func() time.Time
	swrTTL, negCooldown time.Duration
	asyncSWR            bool

	mu           sync.Mutex
	cache        map[string]cachedPickerEntry
	negMissUntil map[string]time.Time
	hasSnapCache bool
	cachedSnapAt time.Time
	cachedSnap   CongestionSnapshot
	refreshing   atomic.Bool
}

type congestionConfigKey struct {
	roPath, rwPath string
	asyncSWR       bool
}

var (
	defaultCongestionMu     sync.Mutex
	defaultCongestionKey    congestionConfigKey
	defaultCongestionShared *CongestionLoader
	nonFiniteTokens         = [][]byte{[]byte("-Infinity"), []byte("+Infinity"), []byte("Infinity"), []byte("NaN")}
)

func parsePickerPathEnv(raw string) (roPath, rwPath string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ""
	}
	if len(trimmed) <= 1024 && utf8.ValidString(trimmed) {
		if res, err := polw5.TryAppParsePickerEnv(trimmed); err == nil && !res.SplitErr {
			return res.RoPath, res.RwPath
		}
	}
	if ro, rw, ok := strings.Cut(trimmed, ":"); ok {
		return strings.TrimSpace(ro), strings.TrimSpace(rw)
	}
	return trimmed, ""
}

func parseCongestionEnvBool(key string) (val, ok bool) {
	low := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if len(low) <= 64 && utf8.ValidString(low) {
		if res, err := polw5.TryAppParseCongestionEnvBool(low); err == nil {
			return res.Val, res.Ok
		}
	}
	switch low {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}

func NewCongestionLoader(roPath, rwPath string) *CongestionLoader {
	ro, rw := strings.TrimSpace(roPath), strings.TrimSpace(rwPath)
	return &CongestionLoader{
		roPath: ro, rwPath: rw, nowFn: time.Now,
		cache: make(map[string]cachedPickerEntry), negMissUntil: make(map[string]time.Time),
	}
}

// DefaultCongestionLoader resolves the congestion picker loader in strict order:
//  1. NECTERE_CONGESTION_PICKER_PATH (single path or "ro:rw")
//  2. NECTERE_CONGESTION_RO_PATH / NECTERE_CONGESTION_RW_PATH
//  3. modelprofile.Active() (CongestionROPath, CongestionRWPath, CongestionAsyncSWR)
//
// When no paths are configured, it returns a fail-open disabled loader.
func DefaultCongestionLoader() *CongestionLoader {
	envAsync, hasEnvAsync := parseCongestionEnvBool(EnvCongestionAsyncSWR)
	if override := strings.TrimSpace(os.Getenv(EnvCongestionPickerPath)); override != "" {
		ro, rw := parsePickerPathEnv(override)
		l := NewCongestionLoader(ro, rw)
		asyncSWR := true
		if hasEnvAsync {
			asyncSWR = envAsync
		}
		if asyncSWR && (ro != "" || rw != "") {
			l.SetSWRCache(CongestionSWRCacheTTL, CongestionNegativeCooldown, true)
		}
		return l
	}

	envRO := strings.TrimSpace(os.Getenv(EnvCongestionROPath))
	envRW := strings.TrimSpace(os.Getenv(EnvCongestionRWPath))
	if envRO != "" || envRW != "" {
		l := NewCongestionLoader(envRO, envRW)
		asyncSWR := modelprofile.Active().CongestionAsyncSWR
		if hasEnvAsync {
			asyncSWR = envAsync
		}
		if asyncSWR {
			l.SetSWRCache(CongestionSWRCacheTTL, CongestionNegativeCooldown, true)
		}
		return l
	}

	ro, rw, asyncSWR := modelprofile.Active().CongestionPaths()
	if hasEnvAsync {
		asyncSWR = envAsync
	}
	if ro == "" && rw == "" {
		asyncSWR = false
	}
	key := congestionConfigKey{roPath: ro, rwPath: rw, asyncSWR: asyncSWR}

	defaultCongestionMu.Lock()
	defer defaultCongestionMu.Unlock()
	if defaultCongestionShared != nil && defaultCongestionKey == key {
		return defaultCongestionShared
	}
	l := NewCongestionLoader(ro, rw)
	if asyncSWR {
		l.SetSWRCache(CongestionSWRCacheTTL, CongestionNegativeCooldown, true)
	}
	defaultCongestionKey = key
	defaultCongestionShared = l
	return defaultCongestionShared
}

func (l *CongestionLoader) SetSWRCache(swrTTL, negCooldown time.Duration, asyncSWR bool) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.swrTTL, l.negCooldown, l.asyncSWR = swrTTL, negCooldown, asyncSWR
	l.mu.Unlock()
}

func (l *CongestionLoader) now() time.Time {
	l.mu.Lock()
	fn := l.nowFn
	l.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

func (l *CongestionLoader) Snapshot() CongestionSnapshot {
	if l == nil || (l.roPath == "" && l.rwPath == "") {
		return CongestionSnapshot{}
	}
	now := l.now()
	l.mu.Lock()
	l.pruneCacheLocked(now)
	if (l.swrTTL > 0 || l.negCooldown > 0) && l.hasSnapCache {
		age, cached, ttl, neg, async := now.Sub(l.cachedSnapAt), l.cachedSnap, l.swrTTL, l.negCooldown, l.asyncSWR
		if act, err := polw5.TryAppEvalSnapCachePolicy(l.hasSnapCache, int64(ttl), int64(neg), cached.Available, int64(age), async); err == nil {
			switch act {
			case "fresh_hit":
				l.mu.Unlock()
				return finalizeCongestionSnapshot(cached, now)
			case "neg_hit":
				l.mu.Unlock()
				return CongestionSnapshot{}
			case "async_hit":
				l.mu.Unlock()
				l.triggerAsyncRefresh()
				return finalizeCongestionSnapshot(cached, now)
			case "async_miss":
				l.mu.Unlock()
				l.triggerAsyncRefresh()
				return CongestionSnapshot{}
			}
		} else {
			if cached.Available && ttl > 0 && age >= 0 && age < ttl {
				l.mu.Unlock()
				return finalizeCongestionSnapshot(cached, now)
			}
			if !cached.Available && neg > 0 && age >= 0 && age < neg {
				l.mu.Unlock()
				return CongestionSnapshot{}
			}
			if async {
				l.mu.Unlock()
				l.triggerAsyncRefresh()
				if cached.Available {
					return finalizeCongestionSnapshot(cached, now)
				}
				return CongestionSnapshot{}
			}
		}
	}
	l.mu.Unlock()
	return finalizeCongestionSnapshot(l.refreshAndStore(now), now)
}

func (l *CongestionLoader) triggerAsyncRefresh() {
	if !l.refreshing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer l.refreshing.Store(false)
		l.refreshAndStore(l.now())
	}()
}

func (l *CongestionLoader) refreshAndStore(now time.Time) CongestionSnapshot {
	var roSnap, rwSnap CongestionSnapshot
	var roOK, rwOK bool
	var roAge time.Duration
	if l.roPath != "" {
		roSnap, roOK = l.loadPathAt(l.roPath, now)
		roAge = now.Sub(roSnap.GeneratedAt)
		stale, err := polw5.TryAppIsSnapStale(roOK, true, int64(roAge), int64(CongestionStaleDuration))
		if roOK && ((err == nil && !stale) || (err != nil && roAge <= CongestionStaleDuration)) {
			l.storeTopSnapshot(roSnap, now)
			return roSnap
		}
	}
	if l.rwPath != "" && l.rwPath != l.roPath {
		rwSnap, rwOK = l.loadPathAt(l.rwPath, now)
	}
	var best CongestionSnapshot
	if src, err := polw5.TryAppPickRefreshSource(
		roOK, int64(roAge), int64(CongestionStaleDuration), roSnap.GeneratedAt.Unix(), int64(roSnap.GeneratedAt.Nanosecond()),
		rwOK, rwSnap.GeneratedAt.Unix(), int64(rwSnap.GeneratedAt.Nanosecond()),
	); err == nil {
		switch src {
		case "ro_fresh", "ro":
			best = roSnap
		case "rw":
			best = rwSnap
		}
	} else {
		switch {
		case roOK && rwOK && rwSnap.GeneratedAt.After(roSnap.GeneratedAt):
			best = rwSnap
		case roOK:
			best = roSnap
		case rwOK:
			best = rwSnap
		}
	}
	l.storeTopSnapshot(best, now)
	return best
}

func (l *CongestionLoader) storeTopSnapshot(snap CongestionSnapshot, now time.Time) {
	l.mu.Lock()
	if l.swrTTL > 0 || l.negCooldown > 0 {
		l.cachedSnap, l.cachedSnapAt, l.hasSnapCache = compactCongestionSnapshotIfStale(snap, now), now, true
	}
	l.mu.Unlock()
}

func compactCongestionSnapshotIfStale(snap CongestionSnapshot, now time.Time) CongestionSnapshot {
	stale, err := polw5.TryAppIsSnapStale(snap.Available, !snap.GeneratedAt.IsZero(), int64(now.Sub(snap.GeneratedAt)), int64(CongestionStaleDuration))
	if (err == nil && stale) || (err != nil && snap.Available && !snap.GeneratedAt.IsZero() && now.Sub(snap.GeneratedAt) > CongestionStaleDuration) {
		return CongestionSnapshot{
			Available:   true,
			Stale:       true,
			SourcePath:  snap.SourcePath,
			GeneratedAt: snap.GeneratedAt,
		}
	}
	return snap
}

// PruneExpired evicts TTL-expired CongestionLoader.cache entries and compacts or
// releases stale snapshots so idle loaders do not retain parsed picker maps.
func (l *CongestionLoader) PruneExpired(now time.Time) int {
	if l == nil {
		return 0
	}
	if now.IsZero() {
		now = l.now()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.pruneCacheLocked(now)
}

func (l *CongestionLoader) pruneCacheLocked(now time.Time) int {
	evicted := 0
	for p, entry := range l.cache {
		expired := !entry.cachedAt.IsZero() && now.Sub(entry.cachedAt) > congestionCacheEntryTTL
		stale := entry.valid && entry.snap.Available && !entry.snap.GeneratedAt.IsZero() && now.Sub(entry.snap.GeneratedAt) > CongestionStaleDuration
		if expired || stale {
			delete(l.cache, p)
			evicted++
		}
	}
	if evicted > 0 && len(l.cache) == 0 {
		l.cache = make(map[string]cachedPickerEntry)
	}
	negCleared := 0
	for p, until := range l.negMissUntil {
		if !now.Before(until) {
			delete(l.negMissUntil, p)
			negCleared++
		}
	}
	if negCleared > 0 && len(l.negMissUntil) == 0 {
		l.negMissUntil = make(map[string]time.Time)
	}
	if l.hasSnapCache {
		if !l.cachedSnapAt.IsZero() && now.Sub(l.cachedSnapAt) > congestionCacheEntryTTL {
			l.hasSnapCache = false
			l.cachedSnap = CongestionSnapshot{}
		} else {
			l.cachedSnap = compactCongestionSnapshotIfStale(l.cachedSnap, now)
		}
	}
	return evicted
}

func finalizeCongestionSnapshot(best CongestionSnapshot, now time.Time) CongestionSnapshot {
	if !best.Available {
		return CongestionSnapshot{}
	}
	stale, err := polw5.TryAppIsSnapStale(best.Available, true, int64(now.Sub(best.GeneratedAt)), int64(CongestionStaleDuration))
	if (err == nil && stale) || (err != nil && now.Sub(best.GeneratedAt) > CongestionStaleDuration) {
		return CongestionSnapshot{Available: true, Stale: true, SourcePath: best.SourcePath, GeneratedAt: best.GeneratedAt}
	}
	return best
}

func (l *CongestionLoader) loadPathAt(path string, now time.Time) (CongestionSnapshot, bool) {
	l.mu.Lock()
	if l.negCooldown > 0 {
		if until, ok := l.negMissUntil[path]; ok && !now.Before(until.Add(-l.negCooldown)) && now.Before(until) {
			l.mu.Unlock()
			return CongestionSnapshot{}, false
		}
	}
	l.mu.Unlock()

	st, err := os.Stat(path)
	if err != nil || st.IsDir() {
		l.mu.Lock()
		delete(l.cache, path)
		if l.negCooldown > 0 {
			if l.negMissUntil == nil {
				l.negMissUntil = make(map[string]time.Time)
			}
			l.negMissUntil[path] = now.Add(l.negCooldown)
		}
		l.mu.Unlock()
		return CongestionSnapshot{}, false
	}

	mtimeNS, size := st.ModTime().UnixNano(), st.Size()
	l.mu.Lock()
	l.pruneCacheLocked(now)
	delete(l.negMissUntil, path)
	if entry, ok := l.cache[path]; ok && entry.mtimeNS == mtimeNS && entry.size == size {
		l.mu.Unlock()
		return entry.snap, entry.valid
	}
	l.mu.Unlock()

	if size > MaxCongestionPickerBytes {
		l.storeCache(path, mtimeNS, size, CongestionSnapshot{}, false, now)
		return CongestionSnapshot{}, false
	}
	f, err := os.Open(path)
	if err != nil {
		l.mu.Lock()
		delete(l.cache, path)
		l.mu.Unlock()
		return CongestionSnapshot{}, false
	}
	defer f.Close()

	if fst, err := f.Stat(); err == nil {
		mtimeNS, size = fst.ModTime().UnixNano(), fst.Size()
		if size > MaxCongestionPickerBytes {
			l.storeCache(path, mtimeNS, size, CongestionSnapshot{}, false, now)
			return CongestionSnapshot{}, false
		}
	}
	raw, err := io.ReadAll(io.LimitReader(f, MaxCongestionPickerBytes+1))
	if err != nil || len(raw) > MaxCongestionPickerBytes {
		l.storeCache(path, mtimeNS, size, CongestionSnapshot{}, false, now)
		return CongestionSnapshot{}, false
	}
	snap, ok := parseCongestionPicker(path, raw)
	l.storeCache(path, mtimeNS, size, snap, ok, now)
	return snap, ok
}

func (l *CongestionLoader) storeCache(path string, mtimeNS, size int64, snap CongestionSnapshot, valid bool, now time.Time) {
	snap = compactCongestionSnapshotIfStale(snap, now)
	l.mu.Lock()
	l.pruneCacheLocked(now)
	if l.cache == nil {
		l.cache = make(map[string]cachedPickerEntry)
	}
	l.cache[path] = cachedPickerEntry{mtimeNS: mtimeNS, size: size, valid: valid, cachedAt: now, snap: snap}
	l.mu.Unlock()
}

type rawPickerFile struct {
	GeneratedAt      json.RawMessage    `json:"generated_at"`
	DropdownLabelMap map[string]string  `json:"dropdown_label_map"`
	RawModelMap      map[string]string  `json:"raw_model_map"`
	Pools            map[string]rawPool `json:"pools"`
}

type rawPool struct {
	Name             string   `json:"name"`
	Bucket           string   `json:"bucket"`
	RerollMode       string   `json:"reroll_mode"`
	EnumShort        string   `json:"enum_short"`
	Is3P             bool     `json:"is_3p"`
	IsComposite      bool     `json:"is_composite"`
	IsSubArm         bool     `json:"is_sub_arm"`
	WaitMeanS        *float64 `json:"wait_mean_s"`
	TurnMeanS        *float64 `json:"turn_mean_s"`
	StallPct         *float64 `json:"stall_pct"`
	ErrPct           *float64 `json:"err_pct"`
	EffPct           *float64 `json:"eff_pct"`
	SharedPoolModels []string `json:"shared_pool_models"`
	RecipeUsed       string   `json:"recipe_used"`
	Arms             []rawArm `json:"arms"`
}

type rawArm struct {
	Name       string   `json:"name"`
	ShortName  string   `json:"short_name"`
	Pool       string   `json:"pool"`
	Arm        string   `json:"arm"`
	TargetPool string   `json:"target_pool"`
	Bucket     string   `json:"bucket"`
	RerollMode string   `json:"reroll_mode"`
	RecipeUsed string   `json:"recipe_used"`
	SharePct   *float64 `json:"share_pct"`
	Weight     *float64 `json:"weight"`
	Share      *float64 `json:"share"`
}

func packPoolMetrics(rp rawPool) (waitS, turnS, stallP, errP, effP *float64) {
	src := [5]*float64{rp.WaitMeanS, rp.TurnMeanS, rp.StallPct, rp.ErrPct, rp.EffPct}
	hasAny := false
	for _, p := range src {
		if p != nil && !math.IsNaN(*p) && !math.IsInf(*p, 0) {
			hasAny = true
			break
		}
	}
	if !hasAny {
		return nil, nil, nil, nil, nil
	}
	var buf [5]float64
	dst := [5]**float64{&waitS, &turnS, &stallP, &errP, &effP}
	for i, p := range src {
		if p != nil && !math.IsNaN(*p) && !math.IsInf(*p, 0) {
			buf[i] = *p
			*dst[i] = &buf[i]
		}
	}
	return waitS, turnS, stallP, errP, effP
}

func buildPoolCongestion(displayName, servingPool string, rp rawPool, deg float64, weights map[string]float64, intern func(string) string) PoolCongestion {
	waitS, turnS, stallP, errP, effP := packPoolMetrics(rp)
	return PoolCongestion{
		Name: displayName, ServingPool: intern(servingPool), Bucket: intern(strings.TrimSpace(rp.Bucket)), RerollMode: intern(strings.TrimSpace(rp.RerollMode)),
		Is3P: rp.Is3P, IsComposite: rp.IsComposite,
		WaitMeanS: waitS, TurnMeanS: turnS,
		StallPct: stallP, ErrPct: errP, EffPct: effP,
		DegradedArmShare: deg, ArmWeights: weights,
	}
}

func parseCongestionPicker(path string, raw []byte) (CongestionSnapshot, bool) {
	var doc rawPickerFile
	if err := json.Unmarshal(sanitizeJSONNonFinite(raw), &doc); err != nil {
		return CongestionSnapshot{}, false
	}
	genAt, ok := parseUnixSeconds(doc.GeneratedAt)
	if !ok {
		return CongestionSnapshot{}, false
	}
	poolKeys := slices.Sorted(maps.Keys(doc.Pools))

	uf := unionFind{}
	for _, key := range poolKeys {
		rp := doc.Pools[key]
		if rp.IsComposite {
			continue
		}
		normSelf := normalizePoolName(cmp.Or(strings.TrimSpace(rp.Name), strings.TrimSpace(key)))
		uf.add(normSelf)
		for _, peer := range rp.SharedPoolModels {
			uf.union(normSelf, normalizePoolName(peer))
		}
	}
	compMin, compSize := make(map[string]string), make(map[string]int)
	for node := range uf {
		root := uf.find(node)
		compSize[root]++
		if cur, ok := compMin[root]; !ok || node < cur {
			compMin[root] = node
		}
	}

	pools := make(map[string]PoolCongestion, len(poolKeys))
	nonCompByNorm := make(map[string]PoolCongestion, len(poolKeys))
	allByNorm := make(map[string]PoolCongestion, len(poolKeys))
	internBuf := make(map[string]string, len(poolKeys)*2)
	intern := func(s string) string {
		if s == "" {
			return ""
		}
		if v, ok := internBuf[s]; ok {
			return v
		}
		internBuf[s] = s
		return s
	}
	singleArmWeights := make(map[string]map[string]float64, len(poolKeys))
	getSingleArm := func(sp string) map[string]float64 {
		sp = intern(sp)
		if w, ok := singleArmWeights[sp]; ok {
			return w
		}
		w := map[string]float64{sp: 1.0}
		singleArmWeights[sp] = w
		return w
	}

	for _, key := range poolKeys {
		rp := doc.Pools[key]
		if rp.IsComposite {
			continue
		}
		displayName := cmp.Or(strings.TrimSpace(rp.Name), strings.TrimSpace(key))
		normSelf := normalizePoolName(displayName)
		root := uf.find(normSelf)
		servingPool := cmp.Or(normalizeRecipe(rp.RecipeUsed), normSelf)
		if compSize[root] > 1 {
			servingPool = compMin[root]
		}
		servingPool = intern(servingPool)
		deg := 0.0
		if isDegradedStatus(rp.Bucket, rp.RerollMode) {
			deg = 1.0
		}
		pc := buildPoolCongestion(displayName, servingPool, rp, deg, getSingleArm(servingPool), intern)
		pools[key], nonCompByNorm[normSelf], allByNorm[normSelf] = pc, pc, pc
		if nk := normalizePoolName(key); nk != "" {
			nonCompByNorm[nk], allByNorm[nk] = pc, pc
		}
	}

	for _, key := range poolKeys {
		rp := doc.Pools[key]
		if !rp.IsComposite {
			continue
		}
		displayName := cmp.Or(strings.TrimSpace(rp.Name), strings.TrimSpace(key))
		normSelf := normalizePoolName(displayName)
		armWeights, deg := resolveCompositeArms(rp.Arms, nonCompByNorm, uf, compMin, compSize)
		servingPool := intern(dominantPool(armWeights, normSelf))
		if len(armWeights) == 0 {
			armWeights = getSingleArm(servingPool)
			if isDegradedStatus(rp.Bucket, rp.RerollMode) {
				deg = 1.0
			}
		}
		pc := buildPoolCongestion(displayName, servingPool, rp, deg, armWeights, intern)
		pools[key], allByNorm[normSelf] = pc, pc
		if nk := normalizePoolName(key); nk != "" {
			allByNorm[nk] = pc
		}
	}

	enumOrder := slices.Clone(poolKeys)
	sort.Slice(enumOrder, func(i, j int) bool {
		ki, kj := enumOrder[i], enumOrder[j]
		pi, pj := doc.Pools[ki], doc.Pools[kj]
		if pi.IsSubArm != pj.IsSubArm {
			return !pi.IsSubArm
		}
		ni := strings.HasPrefix(normalizePoolName(cmp.Or(strings.TrimSpace(pi.Name), strings.TrimSpace(ki))), "gemini next:")
		nj := strings.HasPrefix(normalizePoolName(cmp.Or(strings.TrimSpace(pj.Name), strings.TrimSpace(kj))), "gemini next:")
		if ni != nj {
			return !ni
		}
		if len(ki) != len(kj) {
			return len(ki) < len(kj)
		}
		return ki < kj
	})

	byEnum := make(map[string]PoolCongestion, len(poolKeys))
	putEnum := func(k string, pc PoolCongestion) {
		if k != "" {
			if _, ok := byEnum[k]; !ok {
				byEnum[k] = pc
			}
		}
	}
	for _, key := range enumOrder {
		shortUpper := strings.ToUpper(strings.TrimSpace(doc.Pools[key].EnumShort))
		if shortUpper == "" {
			continue
		}
		pc := pools[key]
		putEnum(shortUpper, pc)
		if len(shortUpper) <= 128 && utf8.ValidString(shortUpper) {
			if plan, err := polw5.TryAppEvalLookupAliasPlan(shortUpper); err == nil {
				if plan.HasShort {
					putEnum(plan.ShortUpper, pc)
				} else if plan.HasMPrefixed {
					putEnum(plan.MPrefixed, pc)
				}
				continue
			}
		}
		if short, ok := strings.CutPrefix(shortUpper, "MODEL_PLACEHOLDER_"); ok {
			putEnum(short, pc)
		} else if strings.HasPrefix(shortUpper, "M") {
			putEnum("MODEL_PLACEHOLDER_"+shortUpper, pc)
		}
	}

	byLabel := make(map[string]PoolCongestion, len(poolKeys)*2)
	for _, key := range poolKeys {
		pc := pools[key]
		for _, rawK := range []string{key, pc.Name} {
			if lk := normalizePoolName(rawK); lk != "" {
				byLabel[lk] = pc
			}
		}
	}
	registerLabelMap(byLabel, doc.DropdownLabelMap, allByNorm)
	registerLabelMap(byLabel, doc.RawModelMap, allByNorm)

	return CongestionSnapshot{
		Available: true, SourcePath: path, GeneratedAt: genAt,
		Pools: pools, ByEnum: byEnum, ByLabel: byLabel,
	}, true
}

func registerLabelMap(dst map[string]PoolCongestion, src map[string]string, byNormName map[string]PoolCongestion) {
	for _, k := range slices.Sorted(maps.Keys(src)) {
		nk := normalizePoolName(k)
		if nk == "" {
			continue
		}
		if _, exists := dst[nk]; exists {
			continue
		}
		if pc, ok := byNormName[normalizePoolName(src[k])]; ok {
			dst[nk] = pc
		}
	}
}

func resolveCompositeArms(arms []rawArm, byNormName map[string]PoolCongestion, uf unionFind, compMin map[string]string, compSize map[string]int) (map[string]float64, float64) {
	type weightedArm struct {
		servingPool string
		weight      float64
		degraded    bool
	}
	parsed, totalWeight := make([]weightedArm, 0, len(arms)), 0.0
	for _, a := range arms {
		w := armRawWeight(a)
		sp := resolveArmServingPool(a, byNormName, uf, compMin, compSize)
		if w <= 0 || sp == "" {
			continue
		}
		totalWeight += w
		parsed = append(parsed, weightedArm{servingPool: sp, weight: w, degraded: isDegradedStatus(a.Bucket, a.RerollMode)})
	}
	if totalWeight <= 0 || len(parsed) == 0 {
		return nil, 0
	}
	if len(parsed) <= 128 {
		armsIn := make([]polw5.F5CompositeArmIn, len(parsed))
		for i, a := range parsed {
			armsIn[i] = polw5.F5CompositeArmIn{Weight: a.weight, Degraded: a.degraded}
		}
		if agg, err := polw5.TryAppAggregateCompositeArms(armsIn); err == nil && agg.Valid && len(agg.NormWeights) == len(parsed) {
			weights := make(map[string]float64, len(parsed))
			for i, a := range parsed {
				weights[a.servingPool] += agg.NormWeights[i]
			}
			return weights, agg.DegradedShare
		}
	}
	weights, deg := make(map[string]float64, len(parsed)), 0.0
	for _, a := range parsed {
		nw := a.weight / totalWeight
		weights[a.servingPool] += nw
		if a.degraded {
			deg += nw
		}
	}
	return weights, min(deg, 1.0)
}

func armRawWeight(a rawArm) float64 {
	var sp, w, sh float64
	hasSP, hasW, hasSh := isPosFinite(a.SharePct), isPosFinite(a.Weight), isPosFinite(a.Share)
	if hasSP {
		sp = *a.SharePct
	}
	if hasW {
		w = *a.Weight
	}
	if hasSh {
		sh = *a.Share
	}
	if res, err := polw5.TryAppPickArmWeight(hasSP, sp, hasW, w, hasSh, sh); err == nil {
		return res
	}
	for _, p := range []*float64{a.SharePct, a.Weight, a.Share} {
		if isPosFinite(p) {
			return *p
		}
	}
	return 0
}

func resolveArmServingPool(a rawArm, byNormName map[string]PoolCongestion, uf unionFind, compMin map[string]string, compSize map[string]int) string {
	normPool := normalizePoolName(a.Pool)
	normName := normalizePoolName(cmp.Or(strings.TrimSpace(a.Name), strings.TrimSpace(a.Arm), strings.TrimSpace(a.TargetPool), strings.TrimSpace(a.ShortName)))
	if pc, ok := byNormName[normPool]; normPool != "" && ok {
		return pc.ServingPool
	}
	if normName != "" {
		if pc, ok := byNormName[normName]; ok {
			return pc.ServingPool
		}
		if _, inUF := uf[normName]; inUF {
			if root := uf.find(normName); compSize[root] > 1 {
				return compMin[root]
			}
		}
	}
	return cmp.Or(normPool, normName)
}

func dominantPool(weights map[string]float64, fallback string) string {
	bestName, bestW := "", -1.0
	for name, w := range weights {
		if w > bestW || (w == bestW && (bestName == "" || name < bestName)) {
			bestName, bestW = name, w
		}
	}
	return cmp.Or(bestName, fallback)
}

func (s CongestionSnapshot) Lookup(enumOrShort, label string) (PoolCongestion, bool) {
	if !s.Available || s.Stale {
		return PoolCongestion{}, false
	}
	if rawEnum := strings.TrimSpace(enumOrShort); rawEnum != "" {
		eu := strings.ToUpper(rawEnum)
		if p, ok := s.ByEnum[eu]; ok {
			return p, true
		}
		aliasHandled := false
		if len(eu) <= 128 && utf8.ValidString(eu) {
			if plan, err := polw5.TryAppEvalLookupAliasPlan(eu); err == nil {
				aliasHandled = true
				if plan.HasShort {
					if p, ok := s.ByEnum[plan.ShortUpper]; ok {
						return p, true
					}
					if p, ok := s.ByLabel[strings.ToLower(plan.ShortUpper)]; ok {
						return p, true
					}
				} else if plan.HasMPrefixed {
					if p, ok := s.ByEnum[plan.MPrefixed]; ok {
						return p, true
					}
				}
			}
		}
		if !aliasHandled {
			if short, ok := strings.CutPrefix(eu, "MODEL_PLACEHOLDER_"); ok && short != "" {
				if p, ok := s.ByEnum[short]; ok {
					return p, true
				}
				if p, ok := s.ByLabel[strings.ToLower(short)]; ok {
					return p, true
				}
			} else if strings.HasPrefix(eu, "M") {
				if p, ok := s.ByEnum["MODEL_PLACEHOLDER_"+eu]; ok {
					return p, true
				}
			}
		}
		if p, ok := s.ByLabel[strings.ToLower(rawEnum)]; ok {
			return p, true
		}
	}
	if normLabel := normalizePoolName(label); normLabel != "" {
		if p, ok := s.ByLabel[normLabel]; ok {
			return p, true
		}
	}
	return PoolCongestion{}, false
}

func (s CongestionSnapshot) IsDegraded(enumOrShort, label string) bool {
	p, ok := s.Lookup(enumOrShort, label)
	if !ok {
		return false
	}
	if !math.IsNaN(p.DegradedArmShare) && !math.IsInf(p.DegradedArmShare, 0) {
		if deg, err := polw5.TryAppIsPoolDegraded(true, p.DegradedArmShare, DegradedArmShareThreshold); err == nil {
			return deg
		}
	}
	return p.DegradedArmShare >= DegradedArmShareThreshold
}

func (s CongestionSnapshot) PoolOverlap(enumA, labelA, enumB, labelB string) float64 {
	pA, okA := s.Lookup(enumA, labelA)
	pB, okB := s.Lookup(enumB, labelB)
	if !okA || !okB {
		return 0
	}
	if len(pA.ArmWeights) <= 64 && len(pB.ArmWeights) <= 64 {
		toArms := func(m map[string]float64) []F5PoolArmWeight {
			if len(m) == 0 {
				return nil
			}
			out := make([]F5PoolArmWeight, 0, len(m))
			for k, v := range m {
				out = append(out, F5PoolArmWeight{Pool: swarmClampUTF8(k, 128), Weight: swarmFiniteFloat(v)})
			}
			return out
		}
		if v, err := TryAppCongestionArmOverlap(toArms(pA.ArmWeights), toArms(pB.ArmWeights)); err == nil {
			return v
		}
	}
	var sum float64
	for k, wa := range pA.ArmWeights {
		if wa > 0 {
			if wb := pB.ArmWeights[k]; wb > 0 {
				sum += min(wa, wb)
			}
		}
	}
	return min(sum, 1.0)
}

func (s CongestionSnapshot) Penalty(enumOrShort, label string) float64 {
	p, ok := s.Lookup(enumOrShort, label)
	if !ok {
		return 0
	}
	var errPct, turnMeanS float64
	hasErr := isPosFinite(p.ErrPct)
	if hasErr {
		errPct = *p.ErrPct
	}
	hasTurn := isPosFinite(p.TurnMeanS)
	if hasTurn {
		turnMeanS = *p.TurnMeanS
	}
	return AppCongestionPenalty(swarmFiniteFloat(p.DegradedArmShare), hasErr, errPct, p.Is3P, hasTurn, turnMeanS)
}

// sanitizeJSONNonFinite replaces bare NaN, Infinity, -Infinity, and +Infinity
// tokens outside double-quoted JSON strings with null.
func sanitizeJSONNonFinite(raw []byte) []byte {
	var out []byte
	inString, escaped := false, false
	for i := 0; i < len(raw); {
		b := raw[i]
		if inString {
			if out != nil {
				out = append(out, b)
			}
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}
			i++
			continue
		}
		if b == '"' {
			inString = true
		} else if (b == 'N' || b == 'I' || b == '-' || b == '+') && (i == 0 || strings.IndexByte(" \t\r\n:[,", raw[i-1]) >= 0) {
			if n := matchNonFiniteToken(raw, i); n > 0 {
				if out == nil {
					out = append(make([]byte, 0, len(raw)), raw[:i]...)
				}
				out = append(out, "null"...)
				i += n
				continue
			}
		}
		if out != nil {
			out = append(out, b)
		}
		i++
	}
	if out == nil {
		return raw
	}
	return out
}

func matchNonFiniteToken(raw []byte, pos int) int {
	for _, tok := range nonFiniteTokens {
		end := pos + len(tok)
		if end <= len(raw) && bytes.Equal(raw[pos:end], tok) && (end == len(raw) || strings.IndexByte(" \t\r\n,]}", raw[end]) >= 0) {
			return len(tok)
		}
	}
	return 0
}

func parseUnixSeconds(raw json.RawMessage) (time.Time, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || strings.HasPrefix(s, `"`) {
		return time.Time{}, false
	}
	if sec, err := strconv.ParseInt(s, 10, 64); err == nil {
		if sec <= 0 {
			return time.Time{}, false
		}
		return time.Unix(sec, 0).UTC(), true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return time.Time{}, false
	}
	sec := math.Floor(f)
	nsec := math.Round((f - sec) * 1e9)
	if nsec >= 1e9 {
		sec, nsec = sec+1, nsec-1e9
	}
	return time.Unix(int64(sec), int64(nsec)).UTC(), true
}

func normalizePoolName(s string) string { return strings.ToLower(strings.TrimSpace(s)) }
func normalizeRecipe(s string) string {
	return strings.TrimSuffix(normalizePoolName(s), recipeLaunchPrepSuffix)
}
func isDegradedStatus(bucket, rerollMode string) bool {
	out, err := DecideCongestionDegraded(DecideCongestionDegradedInput{
		Bucket:     waveAFoldASCIIExact(strings.TrimSpace(bucket)),
		RerollMode: waveAFoldASCIIExact(strings.TrimSpace(rerollMode)),
	})
	return err == nil && out == "yes"
}
func isPosFinite(p *float64) bool { return p != nil && !math.IsNaN(*p) && !math.IsInf(*p, 0) && *p > 0 }

type unionFind map[string]string

func (u unionFind) add(x string) {
	if x != "" {
		if _, ok := u[x]; !ok {
			u[x] = x
		}
	}
}
func (u unionFind) find(x string) string {
	p, ok := u[x]
	if !ok {
		return x
	}
	if p != x {
		u[x] = u.find(p)
	}
	return u[x]
}
func (u unionFind) union(a, b string) {
	if a == "" || b == "" {
		return
	}
	u.add(a)
	u.add(b)
	ra, rb := u.find(a), u.find(b)
	if ra == rb {
		return
	}
	if rb < ra {
		ra, rb = rb, ra
	}
	u[rb] = ra
}
