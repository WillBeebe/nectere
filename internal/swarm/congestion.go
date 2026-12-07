package swarm

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	EnvCongestionPickerPath   = "NECTERE_CONGESTION_PICKER_PATH"
	MaxCongestionPickerBytes  = 262144
	CongestionStaleDuration   = 15 * time.Minute
	DegradedArmShareThreshold = 0.50
	PoolOverlapThreshold      = 0.50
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
// When Available is false or Stale is true, callers must fail open.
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
	mtimeNS int64
	size    int64
	valid   bool
	snap    CongestionSnapshot
}

// CongestionLoader reads and caches an opt-in congestion picker JSON file with
// optional primary -> fallback freshness selection and fail-open behavior on
// missing, invalid, oversized, or stale snapshots.
type CongestionLoader struct {
	primaryPath  string
	fallbackPath string
	nowFn        func() time.Time

	mu    sync.Mutex
	cache map[string]cachedPickerEntry
}

// NewCongestionLoader creates a CongestionLoader reading from primaryPath with
// optional fallbackPath freshness selection. Both paths are optional; when empty,
// they are skipped without filesystem access.
func NewCongestionLoader(primaryPath, fallbackPath string) *CongestionLoader {
	return &CongestionLoader{
		primaryPath:  strings.TrimSpace(primaryPath),
		fallbackPath: strings.TrimSpace(fallbackPath),
		nowFn:        time.Now,
		cache:        make(map[string]cachedPickerEntry),
	}
}

// DefaultCongestionLoader creates an opt-in CongestionLoader honoring
// NECTERE_CONGESTION_PICKER_PATH. When unset or empty, Snapshot() fails open
// with Available: false and zero filesystem syscalls.
func DefaultCongestionLoader() *CongestionLoader {
	path := strings.TrimSpace(os.Getenv(EnvCongestionPickerPath))
	return NewCongestionLoader(path, "")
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

// Snapshot returns the freshest valid fleet congestion snapshot, or fails open
// (Available: false on unset paths or missing/invalid/oversized files;
// Available: true, Stale: true without populated pools when older than
// CongestionStaleDuration).
func (l *CongestionLoader) Snapshot() CongestionSnapshot {
	if l == nil || (l.primaryPath == "" && l.fallbackPath == "") {
		return CongestionSnapshot{Available: false}
	}
	now := l.now()

	var primarySnap CongestionSnapshot
	var primaryOK bool
	if l.primaryPath != "" {
		primarySnap, primaryOK = l.loadPath(l.primaryPath)
		if primaryOK && now.Sub(primarySnap.GeneratedAt) <= CongestionStaleDuration {
			return primarySnap
		}
	}

	var fallbackSnap CongestionSnapshot
	var fallbackOK bool
	if l.fallbackPath != "" && l.fallbackPath != l.primaryPath {
		fallbackSnap, fallbackOK = l.loadPath(l.fallbackPath)
	}

	var best CongestionSnapshot
	switch {
	case primaryOK && fallbackOK:
		if fallbackSnap.GeneratedAt.After(primarySnap.GeneratedAt) {
			best = fallbackSnap
		} else {
			best = primarySnap
		}
	case primaryOK:
		best = primarySnap
	case fallbackOK:
		best = fallbackSnap
	default:
		return CongestionSnapshot{Available: false}
	}

	if now.Sub(best.GeneratedAt) > CongestionStaleDuration {
		return CongestionSnapshot{
			Available:   true,
			Stale:       true,
			SourcePath:  best.SourcePath,
			GeneratedAt: best.GeneratedAt,
		}
	}
	return best
}

func (l *CongestionLoader) loadPath(path string) (CongestionSnapshot, bool) {
	st, err := os.Stat(path)
	if err != nil || st.IsDir() {
		l.mu.Lock()
		delete(l.cache, path)
		l.mu.Unlock()
		return CongestionSnapshot{}, false
	}

	mtimeNS := st.ModTime().UnixNano()
	size := st.Size()

	l.mu.Lock()
	if entry, ok := l.cache[path]; ok && entry.mtimeNS == mtimeNS && entry.size == size {
		l.mu.Unlock()
		return entry.snap, entry.valid
	}
	l.mu.Unlock()

	if size > MaxCongestionPickerBytes {
		l.storeCache(path, mtimeNS, size, CongestionSnapshot{}, false)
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
		mtimeNS = fst.ModTime().UnixNano()
		size = fst.Size()
		if size > MaxCongestionPickerBytes {
			l.storeCache(path, mtimeNS, size, CongestionSnapshot{}, false)
			return CongestionSnapshot{}, false
		}
	}

	raw, err := io.ReadAll(io.LimitReader(f, MaxCongestionPickerBytes+1))
	if err != nil || len(raw) > MaxCongestionPickerBytes {
		l.storeCache(path, mtimeNS, size, CongestionSnapshot{}, false)
		return CongestionSnapshot{}, false
	}

	snap, ok := parseCongestionPicker(path, raw)
	l.storeCache(path, mtimeNS, size, snap, ok)
	return snap, ok
}

func (l *CongestionLoader) storeCache(path string, mtimeNS, size int64, snap CongestionSnapshot, valid bool) {
	l.mu.Lock()
	l.cache[path] = cachedPickerEntry{
		mtimeNS: mtimeNS,
		size:    size,
		valid:   valid,
		snap:    snap,
	}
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

func parseCongestionPicker(path string, raw []byte) (CongestionSnapshot, bool) {
	clean := sanitizeJSONNonFinite(raw)
	var doc rawPickerFile
	if err := json.Unmarshal(clean, &doc); err != nil {
		return CongestionSnapshot{}, false
	}
	genAt, ok := parseUnixSeconds(doc.GeneratedAt)
	if !ok {
		return CongestionSnapshot{}, false
	}

	poolKeys := make([]string, 0, len(doc.Pools))
	for k := range doc.Pools {
		poolKeys = append(poolKeys, k)
	}
	sort.Strings(poolKeys)

	// Build union-find connected components across non-composite pools' shared_pool_models.
	uf := newUnionFind()
	for _, key := range poolKeys {
		rp := doc.Pools[key]
		if rp.IsComposite {
			continue
		}
		normSelf := normalizePoolName(firstNonEmpty(rp.Name, key))
		uf.add(normSelf)
		for _, peer := range rp.SharedPoolModels {
			normPeer := normalizePoolName(peer)
			if normPeer == "" {
				continue
			}
			uf.union(normSelf, normPeer)
		}
	}

	compMin := make(map[string]string)
	compSize := make(map[string]int)
	for node := range uf.parent {
		root := uf.find(node)
		compSize[root]++
		if cur, exists := compMin[root]; !exists || node < cur {
			compMin[root] = node
		}
	}

	pools := make(map[string]PoolCongestion, len(poolKeys))
	nonCompByNorm := make(map[string]PoolCongestion, len(poolKeys))
	allByNorm := make(map[string]PoolCongestion, len(poolKeys))

	// First pass: resolve all non-composite pools.
	for _, key := range poolKeys {
		rp := doc.Pools[key]
		if rp.IsComposite {
			continue
		}
		displayName := firstNonEmpty(rp.Name, key)
		normSelf := normalizePoolName(displayName)
		root := uf.find(normSelf)

		var servingPool string
		if compSize[root] > 1 {
			servingPool = compMin[root]
		} else if recipe := normalizeRecipe(rp.RecipeUsed); recipe != "" {
			servingPool = recipe
		} else {
			servingPool = normSelf
		}

		degraded := 0.0
		if isDegradedStatus(rp.Bucket, rp.RerollMode) {
			degraded = 1.0
		}

		pc := PoolCongestion{
			Name:             displayName,
			ServingPool:      servingPool,
			Bucket:           strings.TrimSpace(rp.Bucket),
			RerollMode:       strings.TrimSpace(rp.RerollMode),
			Is3P:             rp.Is3P,
			IsComposite:      false,
			WaitMeanS:        sanitizeFloatPtr(rp.WaitMeanS),
			TurnMeanS:        sanitizeFloatPtr(rp.TurnMeanS),
			StallPct:         sanitizeFloatPtr(rp.StallPct),
			ErrPct:           sanitizeFloatPtr(rp.ErrPct),
			EffPct:           sanitizeFloatPtr(rp.EffPct),
			DegradedArmShare: degraded,
			ArmWeights:       map[string]float64{servingPool: 1.0},
		}
		pools[key] = pc
		nonCompByNorm[normSelf] = pc
		allByNorm[normSelf] = pc
		if normKey := normalizePoolName(key); normKey != "" {
			nonCompByNorm[normKey] = pc
			allByNorm[normKey] = pc
		}
	}

	// Second pass: resolve composite pools using arm weights and canonical serving pools.
	for _, key := range poolKeys {
		rp := doc.Pools[key]
		if !rp.IsComposite {
			continue
		}
		displayName := firstNonEmpty(rp.Name, key)
		normSelf := normalizePoolName(displayName)

		armWeights, degradedShare := resolveCompositeArms(rp.Arms, nonCompByNorm, uf, compMin, compSize)
		servingPool := dominantPool(armWeights, normSelf)
		if len(armWeights) == 0 {
			armWeights = map[string]float64{servingPool: 1.0}
			if isDegradedStatus(rp.Bucket, rp.RerollMode) {
				degradedShare = 1.0
			}
		}

		pc := PoolCongestion{
			Name:             displayName,
			ServingPool:      servingPool,
			Bucket:           strings.TrimSpace(rp.Bucket),
			RerollMode:       strings.TrimSpace(rp.RerollMode),
			Is3P:             rp.Is3P,
			IsComposite:      true,
			WaitMeanS:        sanitizeFloatPtr(rp.WaitMeanS),
			TurnMeanS:        sanitizeFloatPtr(rp.TurnMeanS),
			StallPct:         sanitizeFloatPtr(rp.StallPct),
			ErrPct:           sanitizeFloatPtr(rp.ErrPct),
			EffPct:           sanitizeFloatPtr(rp.EffPct),
			DegradedArmShare: degradedShare,
			ArmWeights:       armWeights,
		}
		pools[key] = pc
		allByNorm[normSelf] = pc
		if normKey := normalizePoolName(key); normKey != "" {
			allByNorm[normKey] = pc
		}
	}

	// Deterministic enum_short winner ordering when multiple pools share an enum_short.
	enumOrder := make([]string, len(poolKeys))
	copy(enumOrder, poolKeys)
	sort.Slice(enumOrder, func(i, j int) bool {
		ki, kj := enumOrder[i], enumOrder[j]
		pi, pj := doc.Pools[ki], doc.Pools[kj]
		if pi.IsSubArm != pj.IsSubArm {
			return !pi.IsSubArm
		}
		if len(ki) != len(kj) {
			return len(ki) < len(kj)
		}
		return ki < kj
	})

	byEnum := make(map[string]PoolCongestion, len(poolKeys))
	for _, key := range enumOrder {
		rp := doc.Pools[key]
		shortUpper := strings.ToUpper(strings.TrimSpace(rp.EnumShort))
		if shortUpper == "" {
			continue
		}
		if _, exists := byEnum[shortUpper]; !exists {
			byEnum[shortUpper] = pools[key]
		}
	}

	// Build ByLabel with precedence: direct pool names > dropdown_label_map > raw_model_map.
	byLabel := make(map[string]PoolCongestion, len(poolKeys)+len(doc.DropdownLabelMap)+len(doc.RawModelMap))
	for _, key := range poolKeys {
		pc := pools[key]
		if lk := normalizePoolName(key); lk != "" {
			byLabel[lk] = pc
		}
		if ln := normalizePoolName(pc.Name); ln != "" {
			byLabel[ln] = pc
		}
	}
	registerLabelMap(byLabel, doc.DropdownLabelMap, allByNorm)
	registerLabelMap(byLabel, doc.RawModelMap, allByNorm)

	return CongestionSnapshot{
		Available:   true,
		Stale:       false,
		SourcePath:  path,
		GeneratedAt: genAt,
		Pools:       pools,
		ByEnum:      byEnum,
		ByLabel:     byLabel,
	}, true
}

func registerLabelMap(dst map[string]PoolCongestion, src map[string]string, byNormName map[string]PoolCongestion) {
	if len(src) == 0 {
		return
	}
	keys := make([]string, 0, len(src))
	for k := range src {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		nk := normalizePoolName(k)
		if nk == "" {
			continue
		}
		if _, exists := dst[nk]; exists {
			continue
		}
		target := normalizePoolName(src[k])
		if pc, ok := byNormName[target]; ok {
			dst[nk] = pc
		}
	}
}

func resolveCompositeArms(
	arms []rawArm,
	byNormName map[string]PoolCongestion,
	uf *unionFind,
	compMin map[string]string,
	compSize map[string]int,
) (map[string]float64, float64) {
	if len(arms) == 0 {
		return nil, 0
	}
	type weightedArm struct {
		servingPool string
		weight      float64
		degraded    bool
	}
	parsed := make([]weightedArm, 0, len(arms))
	totalWeight := 0.0
	for _, a := range arms {
		w := armRawWeight(a)
		if w <= 0 {
			continue
		}
		sp := resolveArmServingPool(a, byNormName, uf, compMin, compSize)
		if sp == "" {
			continue
		}
		totalWeight += w
		parsed = append(parsed, weightedArm{
			servingPool: sp,
			weight:      w,
			degraded:    isDegradedStatus(a.Bucket, a.RerollMode),
		})
	}
	if totalWeight <= 0 || len(parsed) == 0 {
		return nil, 0
	}
	weights := make(map[string]float64, len(parsed))
	degradedShare := 0.0
	for _, a := range parsed {
		nw := a.weight / totalWeight
		weights[a.servingPool] += nw
		if a.degraded {
			degradedShare += nw
		}
	}
	if degradedShare > 1.0 {
		degradedShare = 1.0
	}
	return weights, degradedShare
}

func armRawWeight(a rawArm) float64 {
	for _, p := range []*float64{a.SharePct, a.Weight, a.Share} {
		if p != nil && !math.IsNaN(*p) && !math.IsInf(*p, 0) && *p > 0 {
			return *p
		}
	}
	return 0
}

func resolveArmServingPool(
	a rawArm,
	byNormName map[string]PoolCongestion,
	uf *unionFind,
	compMin map[string]string,
	compSize map[string]int,
) string {
	normPool := normalizePoolName(a.Pool)
	normName := normalizePoolName(firstNonEmpty(a.Name, a.Arm, a.TargetPool, a.ShortName))
	if normPool != "" {
		if pc, ok := byNormName[normPool]; ok {
			return pc.ServingPool
		}
	}
	if normName != "" {
		if pc, ok := byNormName[normName]; ok {
			return pc.ServingPool
		}
		if _, inUF := uf.parent[normName]; inUF {
			root := uf.find(normName)
			if compSize[root] > 1 {
				return compMin[root]
			}
		}
	}
	if normPool != "" {
		return normPool
	}
	return normName
}

func dominantPool(weights map[string]float64, fallback string) string {
	if len(weights) == 0 {
		return fallback
	}
	bestName := ""
	bestW := -1.0
	for name, w := range weights {
		if w > bestW || (w == bestW && (bestName == "" || name < bestName)) {
			bestName = name
			bestW = w
		}
	}
	if bestName == "" {
		return fallback
	}
	return bestName
}

// Lookup looks up fleet congestion state by enum (or short enum) and/or label.
// Returns _, false whenever the snapshot is unavailable, stale, or unknown.
func (s CongestionSnapshot) Lookup(enumOrShort, label string) (PoolCongestion, bool) {
	if !s.Available || s.Stale {
		return PoolCongestion{}, false
	}
	if rawEnum := strings.TrimSpace(enumOrShort); rawEnum != "" {
		eu := strings.ToUpper(rawEnum)
		if p, ok := s.ByEnum[eu]; ok {
			return p, true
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

// IsDegraded returns true when the resolved pool's degraded arm share meets or
// exceeds DegradedArmShareThreshold (0.50). Fails open (false) if unavailable or stale.
func (s CongestionSnapshot) IsDegraded(enumOrShort, label string) bool {
	p, ok := s.Lookup(enumOrShort, label)
	return ok && p.DegradedArmShare >= DegradedArmShareThreshold
}

// PoolOverlap returns the serving-pool overlap sum(min(wA[k], wB[k])) between
// two models, or 0 if the snapshot is unavailable, stale, or either model is unknown.
func (s CongestionSnapshot) PoolOverlap(enumA, labelA, enumB, labelB string) float64 {
	pA, okA := s.Lookup(enumA, labelA)
	pB, okB := s.Lookup(enumB, labelB)
	if !okA || !okB {
		return 0
	}
	overlap := 0.0
	for pool, wA := range pA.ArmWeights {
		if wA <= 0 {
			continue
		}
		if wB, ok := pB.ArmWeights[pool]; ok && wB > 0 {
			overlap += math.Min(wA, wB)
		}
	}
	if overlap > 1.0 {
		overlap = 1.0
	}
	return overlap
}

// Penalty computes a bounded routing penalty from degraded arm share, error rate,
// and (for 3P models only) turn latency tie-break. Fails open (0) when
// unavailable, stale, or unknown; handles nil WaitMeanS/StallPct safely.
func (s CongestionSnapshot) Penalty(enumOrShort, label string) float64 {
	p, ok := s.Lookup(enumOrShort, label)
	if !ok {
		return 0
	}
	penalty := p.DegradedArmShare * 1.5
	if p.ErrPct != nil && !math.IsNaN(*p.ErrPct) && !math.IsInf(*p.ErrPct, 0) && *p.ErrPct > 0 {
		errPenalty := *p.ErrPct / 100.0
		if errPenalty > 1.0 {
			errPenalty = 1.0
		}
		penalty += errPenalty
	}
	if p.Is3P && p.TurnMeanS != nil && !math.IsNaN(*p.TurnMeanS) && !math.IsInf(*p.TurnMeanS, 0) && *p.TurnMeanS > 0 {
		turnTieBreak := *p.TurnMeanS / 100.0
		if turnTieBreak > 0.25 {
			turnTieBreak = 0.25
		}
		penalty += turnTieBreak
	}
	return penalty
}

// sanitizeJSONNonFinite replaces bare NaN, Infinity, -Infinity, and +Infinity
// tokens outside double-quoted JSON strings with null.
func sanitizeJSONNonFinite(raw []byte) []byte {
	var out []byte
	inString := false
	escaped := false
	for i := 0; i < len(raw); {
		b := raw[i]
		if inString {
			if out != nil {
				out = append(out, b)
			}
			if escaped {
				escaped = false
			} else if b == '\\' {
				escaped = true
			} else if b == '"' {
				inString = false
			}
			i++
			continue
		}
		if b == '"' {
			inString = true
			if out != nil {
				out = append(out, b)
			}
			i++
			continue
		}
		if (b == 'N' || b == 'I' || b == '-' || b == '+') && (i == 0 || isJSONValuePrefix(raw[i-1])) {
			matched := matchNonFiniteToken(raw, i)
			if matched != "" {
				if out == nil {
					out = make([]byte, i, len(raw))
					copy(out, raw[:i])
				}
				out = append(out, "null"...)
				i += len(matched)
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

var nonFiniteTokens = []string{"-Infinity", "+Infinity", "Infinity", "NaN"}

func matchNonFiniteToken(raw []byte, pos int) string {
	for _, tok := range nonFiniteTokens {
		end := pos + len(tok)
		if end <= len(raw) && bytes.Equal(raw[pos:end], []byte(tok)) && (end == len(raw) || isJSONValueSuffix(raw[end])) {
			return tok
		}
	}
	return ""
}

func isJSONValuePrefix(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', ':', '[', ',':
		return true
	default:
		return false
	}
}

func isJSONValueSuffix(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', ',', ']', '}':
		return true
	default:
		return false
	}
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
		sec++
		nsec -= 1e9
	}
	return time.Unix(int64(sec), int64(nsec)).UTC(), true
}

func normalizePoolName(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func normalizeRecipe(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func isDegradedStatus(bucket, rerollMode string) bool {
	return strings.EqualFold(strings.TrimSpace(bucket), "degraded") ||
		strings.EqualFold(strings.TrimSpace(rerollMode), "switch")
}

func sanitizeFloatPtr(p *float64) *float64 {
	if p == nil || math.IsNaN(*p) || math.IsInf(*p, 0) {
		return nil
	}
	v := *p
	return &v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

type unionFind struct {
	parent map[string]string
}

func newUnionFind() *unionFind {
	return &unionFind{parent: make(map[string]string)}
}

func (u *unionFind) add(x string) {
	if x == "" {
		return
	}
	if _, ok := u.parent[x]; !ok {
		u.parent[x] = x
	}
}

func (u *unionFind) find(x string) string {
	p, ok := u.parent[x]
	if !ok {
		return x
	}
	if p != x {
		u.parent[x] = u.find(p)
	}
	return u.parent[x]
}

func (u *unionFind) union(a, b string) {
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
	u.parent[rb] = ra
}
