// Package policy defines the portable, finite input and output of a Fari model
// taper program. The same table is consumed by the scheduler, replay tool,
// in-process optimizer, and public catalog mirrors.
package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/bits"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const Schema = "fari/model-tapers/v1"

// Finite decision dimensions for each taper profile (2 * 2 * 4 * 2 * 3 = 96 cases).
var (
	Directions    = []string{"down", "up"}
	Categories    = []string{"thinking_effort", "model_tier"}
	ContextBins   = []string{"small", "medium", "large", "xlarge"}
	CacheStates   = []string{"warm", "cold"}
	RemainingBins = []string{"short", "medium", "long"}
)

// Valid taper actions returned by a compiled Fari 2 `decision taper` program.
const (
	ActionStep       = "step"        // Step down one rung when economics pass.
	ActionSingleJump = "single_jump" // Jump directly to the lowest eligible rung to avoid staircase cache busts.
	ActionPreserveKV = "preserve_kv" // Transition preserves KV cache; skip warm bust penalty.
	ActionEscalate   = "escalate"    // Step or jump upward; never blocked by KV-cache bust cost.
	ActionKeep       = "keep"        // Stay on the current rung; savings do not justify bust/overhead.
)

// KVStatus is the learned warm KV-cache survival status for a model pair.
type KVStatus string

const (
	KVUnknown  KVStatus = "unknown"
	KVPreserve KVStatus = "preserve"
	KVBust     KVStatus = "bust"
)

// State is the finite, binned input evaluated against a taper profile.
type State struct {
	Direction    string `json:"direction"`
	Category     string `json:"category"`
	ContextBin   string `json:"ctx_bin"`
	CacheState   string `json:"cache_state"`
	RemainingBin string `json:"remaining_bin"`
}

// Valid reports whether all fields lie within the finite taper domain.
func (s State) Valid() bool {
	return slices.Contains(Directions, s.Direction) &&
		slices.Contains(Categories, s.Category) &&
		slices.Contains(ContextBins, s.ContextBin) &&
		slices.Contains(CacheStates, s.CacheState) &&
		slices.Contains(RemainingBins, s.RemainingBin)
}

// Key returns the canonical lookup key for s.
func (s State) Key() string {
	return s.Direction + "/" + s.Category + "/" + s.ContextBin + "/" + s.CacheState + "/" + s.RemainingBin
}

// BinContext maps a live prompt/prefix token count into ContextBins.
func BinContext(tokens int64) string {
	switch {
	case tokens < 32_000:
		return "small"
	case tokens < 96_000:
		return "medium"
	case tokens < 192_000:
		return "large"
	default:
		return "xlarge"
	}
}

// BinRemaining maps expected remaining model calls into RemainingBins.
func BinRemaining(calls int) string {
	switch {
	case calls <= 3:
		return "short"
	case calls <= 8:
		return "medium"
	default:
		return "long"
	}
}

// BinCacheState maps a cacheCold boolean into CacheStates.
func BinCacheState(cacheCold bool) string {
	if cacheCold {
		return "cold"
	}
	return "warm"
}

// Cases enumerates all 96 finite states in deterministic order.
func Cases() []State {
	out := make([]State, 0, len(Directions)*len(Categories)*len(ContextBins)*len(CacheStates)*len(RemainingBins))
	for _, dir := range Directions {
		for _, cat := range Categories {
			for _, ctx := range ContextBins {
				for _, cache := range CacheStates {
					for _, rem := range RemainingBins {
						out = append(out, State{dir, cat, ctx, cache, rem})
					}
				}
			}
		}
	}
	return out
}

// Rule is the compiled outcome for one state (or wildcard group).
type Rule struct {
	Action string `json:"action,omitempty"`
	Reason string `json:"reason,omitempty"`
	Deny   string `json:"deny,omitempty"`
}

// Valid reports whether r is a well-formed grant or deny ruling.
func (r Rule) Valid() bool {
	isGrant := r.Action != "" && r.Reason != "" && r.Deny == ""
	isDeny := r.Action == "" && r.Reason == "" && r.Deny != ""
	if !isGrant && !isDeny {
		return false
	}
	if isGrant {
		switch r.Action {
		case ActionStep, ActionSingleJump, ActionPreserveKV, ActionEscalate, ActionKeep:
		default:
			return false
		}
		return len(r.Reason) <= 512 && !strings.ContainsAny(r.Reason, "\x00\r\n")
	}
	return len(r.Deny) <= 512 && !strings.ContainsAny(r.Deny, "\x00\r\n")
}

// PairRule captures the learned warm KV-cache survival status for one
// canonical directional transition pair (e.g. "opus-high->opus-medium").
type PairRule struct {
	Status KVStatus `json:"status"`
	Reason string   `json:"reason"`
}

// Valid reports whether pr is well-formed.
func (pr PairRule) Valid() bool {
	switch pr.Status {
	case KVUnknown, KVPreserve, KVBust:
	default:
		return false
	}
	return pr.Reason != "" && len(pr.Reason) <= 512 && !strings.ContainsAny(pr.Reason, "\x00\r\n")
}

// Taper is one compiled Fari 2 model taper profile inside a Bundle.
type Taper struct {
	Aliases []string            `json:"aliases"`
	Digest  string              `json:"sha256"`
	Source  string              `json:"source"`
	Rules   map[string]Rule     `json:"rules"`
	Pairs   map[string]PairRule `json:"pairs,omitempty"`
	Params  Params              `json:"params"`
}

// Bundle is the portable fari/model-tapers/v1 collection compiled from `.fari` files.
type Bundle struct {
	Schema string           `json:"schema"`
	Tapers map[string]Taper `json:"tapers"`
}

// Digest returns the lowercase hex SHA-256 of src.
func Digest(src string) string {
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:])
}

var (
	validID   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,95}$`)
	validPair = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,95}->[a-z0-9][a-z0-9._-]{0,95}$`)
)

// ValidID reports whether s is a valid taper profile identifier.
func ValidID(s string) bool { return validID.MatchString(s) }

// ValidPair reports whether s is a valid normalized directional model pair.
func ValidPair(s string) bool { return validPair.MatchString(s) }

var aliasReplacer = strings.NewReplacer("_", "-", " ", "-")

// Normalize canonicalizes a model identifier or alias for lookup.
func Normalize(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	return strings.Trim(aliasReplacer.Replace(s), "-")
}

// NormalizePair canonicalizes a directional transition key "from->to".
func NormalizePair(from, to string) string {
	f := stripWrapper(from)
	t := stripWrapper(to)
	if f == "" || t == "" {
		return ""
	}
	return f + "->" + t
}

func stripWrapper(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasSuffix(s, ")") {
		if i := strings.LastIndexByte(s, '('); i > 0 {
			inner := Normalize(s[i+1 : len(s)-1])
			base := Normalize(s[:i])
			if inner != "" && base != "" {
				s = base + "-" + inner
			}
		}
	}
	s = Normalize(s)
	if i := strings.LastIndexByte(s, '/'); i >= 0 {
		s = s[i+1:]
	}
	return strings.TrimPrefix(s, "model-")
}

// wildcardMasks lists all 2^4 = 16 wildcard bitmasks over the four dimensions
// (Category=bit3, ContextBin=bit2, CacheState=bit1, RemainingBin=bit0) while
// keeping Direction concrete so upward escalation rules stay strictly isolated.
// Masks are ordered by increasing wildcard count (most specific first) and then
// descending mask value, which matches lexicographical key order ('*' < 'a'..'z')
// and RenderFari's match-arm emission order identically.
var wildcardMasks = [16]uint8{
	0b0000,
	0b1000, 0b0100, 0b0010, 0b0001,
	0b1100, 0b1010, 0b1001, 0b0110, 0b0101, 0b0011,
	0b1110, 0b1101, 0b1011, 0b0111,
	0b1111,
}

func formatRuleKey(dir, cat, ctx, cache, rem string, mask uint8) string {
	if mask&0b1000 != 0 {
		cat = "*"
	}
	if mask&0b0100 != 0 {
		ctx = "*"
	}
	if mask&0b0010 != 0 {
		cache = "*"
	}
	if mask&0b0001 != 0 {
		rem = "*"
	}
	return dir + "/" + cat + "/" + ctx + "/" + cache + "/" + rem
}

// lookupOrder returns all 16 wildcard keys in the 2^4 lattice from most
// specific to least specific for s, matching RenderFari's arm precedence.
func lookupOrder(s State) []string {
	out := make([]string, len(wildcardMasks))
	for i, mask := range wildcardMasks {
		out[i] = formatRuleKey(s.Direction, s.Category, s.ContextBin, s.CacheState, s.RemainingBin, mask)
	}
	return out
}

var cachedAllowedRuleKeys = sync.OnceValue(func() map[string]bool {
	lat := getCubeLattice()
	m := make(map[string]bool, len(Directions)*len(lat.cubes))
	for _, dir := range Directions {
		for _, c := range lat.cubes {
			m[dir+"/"+c.suffix] = true
		}
	}
	return m
})

// allowedRuleKeys returns the complete set of valid exact and wildcard rule
// keys across the 2^4 lattice (360 keys total across both directions).
func allowedRuleKeys() map[string]bool {
	return cachedAllowedRuleKeys()
}

// Rule resolves the most specific compiled ruling matching s.
func (t Taper) Rule(s State) Rule {
	for _, mask := range wildcardMasks {
		k := formatRuleKey(s.Direction, s.Category, s.ContextBin, s.CacheState, s.RemainingBin, mask)
		if r, ok := t.Rules[k]; ok {
			return r
		}
	}
	return Rule{}
}

type ruleCube struct {
	suffix    string
	cover     uint64
	parents   [4]int16
	wildcards uint8
	wmask     uint8
}

type cubeLattice struct {
	stateSuffix [48]string
	cubes       [180]ruleCube
}

var getCubeLattice = sync.OnceValue(func() *cubeLattice {
	lat := &cubeLattice{}
	// Index all 48 states within a single direction:
	// idx = ((ci*4 + xi)*2 + ki)*3 + ri.
	idx := 0
	for _, cat := range Categories {
		for _, ctx := range ContextBins {
			for _, cache := range CacheStates {
				for _, rem := range RemainingBins {
					lat.stateSuffix[idx] = cat + "/" + ctx + "/" + cache + "/" + rem
					idx++
				}
			}
		}
	}

	// Build all (2+1)*(4+1)*(2+1)*(3+1) = 180 cubes across the full 2^4 lattice.
	// Dimension coordinate -1 represents wildcard "*".
	nCat, nCtx, nCache, nRem := len(Categories), len(ContextBins), len(CacheStates), len(RemainingBins)
	cCtx, cCache, cRem := nCtx+1, nCache+1, nRem+1
	cubeIdx := func(ci, xi, ki, ri int) int16 {
		return int16((((ci+1)*cCtx+(xi+1))*cCache+(ki+1))*cRem + (ri + 1))
	}
	dimVal := func(vals []string, i int) string {
		if i < 0 {
			return "*"
		}
		return vals[i]
	}

	for ci := -1; ci < nCat; ci++ {
		for xi := -1; xi < nCtx; xi++ {
			for ki := -1; ki < nCache; ki++ {
				for ri := -1; ri < nRem; ri++ {
					id := cubeIdx(ci, xi, ki, ri)
					var wmask uint8
					var wc uint8
					parents := [4]int16{-1, -1, -1, -1}
					if ci < 0 {
						wmask |= 0b1000
						wc++
					} else {
						parents[0] = cubeIdx(-1, xi, ki, ri)
					}
					if xi < 0 {
						wmask |= 0b0100
						wc++
					} else {
						parents[1] = cubeIdx(ci, -1, ki, ri)
					}
					if ki < 0 {
						wmask |= 0b0010
						wc++
					} else {
						parents[2] = cubeIdx(ci, xi, -1, ri)
					}
					if ri < 0 {
						wmask |= 0b0001
						wc++
					} else {
						parents[3] = cubeIdx(ci, xi, ki, -1)
					}

					var cover uint64
					cLo, cHi := ci, ci
					if ci < 0 {
						cLo, cHi = 0, nCat-1
					}
					xLo, xHi := xi, xi
					if xi < 0 {
						xLo, xHi = 0, nCtx-1
					}
					kLo, kHi := ki, ki
					if ki < 0 {
						kLo, kHi = 0, nCache-1
					}
					rLo, rHi := ri, ri
					if ri < 0 {
						rLo, rHi = 0, nRem-1
					}
					for c := cLo; c <= cHi; c++ {
						for x := xLo; x <= xHi; x++ {
							for k := kLo; k <= kHi; k++ {
								for r := rLo; r <= rHi; r++ {
									sIdx := ((c*nCtx+x)*nCache+k)*nRem + r
									cover |= uint64(1) << sIdx
								}
							}
						}
					}

					lat.cubes[id] = ruleCube{
						suffix: dimVal(Categories, ci) + "/" + dimVal(ContextBins, xi) + "/" +
							dimVal(CacheStates, ki) + "/" + dimVal(RemainingBins, ri),
						cover:     cover,
						parents:   parents,
						wildcards: wc,
						wmask:     wmask,
					}
				}
			}
		}
	}
	return lat
})

// CompactRules compresses a complete (or partial) 96-entry exact rule map into
// minimal canonical wildcard keys over the full 2^4 = 16 lattice using
// single-pass Quine-McCluskey prime-implicant minimization plus strict
// specificity-layered fallback folding, preserving identical outputs for every
// State in Cases().
func CompactRules(exact map[string]Rule) map[string]Rule {
	lat := getCubeLattice()
	out := make(map[string]Rule, len(exact))
	for _, dir := range Directions {
		compactDirection(lat, dir, exact, out)
	}
	return out
}

func compactDirection(lat *cubeLattice, dir string, exact, out map[string]Rule) {
	// Single pass over the 48 finite states in dir.
	var presentMask uint64
	var rules []Rule
	var ruleMasks []uint64
	ruleIndex := make(map[Rule]int, 8)
	for sIdx := range len(lat.stateSuffix) {
		r, ok := exact[dir+"/"+lat.stateSuffix[sIdx]]
		if !ok {
			continue
		}
		bit := uint64(1) << sIdx
		presentMask |= bit
		rid, exists := ruleIndex[r]
		if !exists {
			rid = len(rules)
			ruleIndex[r] = rid
			rules = append(rules, r)
			ruleMasks = append(ruleMasks, 0)
		}
		ruleMasks[rid] |= bit
	}
	if presentMask == 0 {
		return
	}

	// Phase 1: Pure Quine-McCluskey minimum prime-implicant cover per distinct Rule.
	covers := make([][]int16, len(rules))
	var zeroExc [5]uint64
	var noPins [48]uint8
	for i := range noPins {
		noPins[i] = 4
	}
	for rid := range rules {
		covers[rid] = qmcMinCover(lat, ruleMasks[rid], zeroExc, noPins)
	}

	// Phase 2: Strict specificity-layered override folding.
	// A coarser rule at wildcard count w may treat states covered by another
	// rule at strictly smaller wildcard count (< w) as don't-cares, pinning
	// those exception states to remain covered at <= w-1. Because both
	// Taper.Rule and RenderFari evaluate strictly by ascending wildcard count,
	// exact 96-state table equivalence is preserved unconditionally.
	if len(rules) > 1 {
		order := make([]int, len(rules))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool {
			ai, aj := order[i], order[j]
			if len(covers[ai]) != len(covers[aj]) {
				return len(covers[ai]) > len(covers[aj])
			}
			pi, pj := bits.OnesCount64(ruleMasks[ai]), bits.OnesCount64(ruleMasks[aj])
			if pi != pj {
				return pi > pj
			}
			return ai < aj
		})

		pinMaxW := noPins
		for _, rid := range order {
			if len(covers[rid]) <= 1 {
				continue
			}
			// For each wildcard level w in 1..4, collect states of OTHER rules
			// currently covered at wildcard level < w.
			var otherBelow [5]uint64
			for other := range rules {
				if other == rid {
					continue
				}
				for _, cid := range covers[other] {
					cw := lat.cubes[cid].wildcards
					for w := cw + 1; w <= 4; w++ {
						otherBelow[w] |= lat.cubes[cid].cover & ruleMasks[other]
					}
				}
			}
			cand := qmcMinCover(lat, ruleMasks[rid], otherBelow, pinMaxW)
			if len(cand) > 0 && len(cand) < len(covers[rid]) {
				covers[rid] = cand
				for _, cid := range cand {
					c := lat.cubes[cid]
					exc := c.cover &^ ruleMasks[rid]
					for exc != 0 {
						b := bits.TrailingZeros64(exc)
						exc &= exc - 1
						if c.wildcards-1 < pinMaxW[b] {
							pinMaxW[b] = c.wildcards - 1
						}
					}
				}
			}
		}
	}

	for rid, cids := range covers {
		r := rules[rid]
		for _, cid := range cids {
			out[dir+"/"+lat.cubes[cid].suffix] = r
		}
	}
}

// qmcMinCover finds a provably minimum cover of targetMask over the full
// 180-cube 2^4 lattice using Quine-McCluskey prime implicants, essential PI
// selection, dominance reduction, and exact branch-and-bound on any cyclic core.
func qmcMinCover(lat *cubeLattice, targetMask uint64, dontCareByW [5]uint64, pinMaxW [48]uint8) []int16 {
	if targetMask == 0 {
		return nil
	}
	var isImplicant [180]bool
	for i := range lat.cubes {
		c := &lat.cubes[i]
		if c.cover&targetMask == 0 {
			continue
		}
		allowed := targetMask | dontCareByW[c.wildcards]
		if c.cover&^allowed != 0 {
			continue
		}
		// Ensure this cube respects every pinned max-wildcard bound on target bits.
		okPin := true
		tm := c.cover & targetMask
		for tm != 0 {
			b := bits.TrailingZeros64(tm)
			tm &= tm - 1
			if c.wildcards > pinMaxW[b] {
				okPin = false
				break
			}
		}
		if okPin {
			isImplicant[i] = true
		}
	}

	// Prime implicants: valid implicants with no valid immediate parent cube.
	var pis []int16
	for i := range lat.cubes {
		if !isImplicant[i] {
			continue
		}
		prime := true
		for _, pid := range lat.cubes[i].parents {
			if pid >= 0 && isImplicant[pid] {
				prime = false
				break
			}
		}
		if prime {
			pis = append(pis, int16(i))
		}
	}

	// Deterministic canonical ranking: larger target coverage, more wildcards,
	// then lexicographically smaller key suffix.
	sort.Slice(pis, func(i, j int) bool {
		ci, cj := &lat.cubes[pis[i]], &lat.cubes[pis[j]]
		ki, kj := bits.OnesCount64(ci.cover&targetMask), bits.OnesCount64(cj.cover&targetMask)
		if ki != kj {
			return ki > kj
		}
		if ci.wildcards != cj.wildcards {
			return ci.wildcards > cj.wildcards
		}
		return ci.suffix < cj.suffix
	})

	return solveMinSetCover(lat, targetMask, pis)
}

func solveMinSetCover(lat *cubeLattice, rem uint64, pis []int16) []int16 {
	var chosen []int16
	active := slices.Clone(pis)

	// Iteratively peel essential prime implicants and prune dominated rows.
	for rem != 0 {
		progressed := false

		// Drop cubes that cover nothing remaining.
		n := 0
		for _, cid := range active {
			if lat.cubes[cid].cover&rem != 0 {
				active[n] = cid
				n++
			}
		}
		active = active[:n]

		// Essential prime implicants: any remaining state covered by exactly 1 PI.
		var essentialMask uint64
		scan := rem
		for scan != 0 {
			b := bits.TrailingZeros64(scan)
			bit := uint64(1) << b
			scan &= scan - 1
			count := 0
			var sole int16 = -1
			for _, cid := range active {
				if lat.cubes[cid].cover&bit != 0 {
					count++
					sole = cid
					if count > 1 {
						break
					}
				}
			}
			if count == 1 && essentialMask&bit == 0 {
				chosen = append(chosen, sole)
				rem &^= lat.cubes[sole].cover
				essentialMask |= lat.cubes[sole].cover
				progressed = true
			}
		}
		if rem == 0 {
			return chosen
		}

		// Row dominance pruning: if active[i] covers a subset of active[j] on rem,
		// drop active[i] (preferring the earlier-ranked PI on ties).
		n = 0
		for i, ci := range active {
			mi := lat.cubes[ci].cover & rem
			if mi == 0 {
				continue
			}
			dominated := false
			for j, cj := range active {
				if i == j {
					continue
				}
				mj := lat.cubes[cj].cover & rem
				if mi&^mj == 0 && (mi != mj || j < i) {
					dominated = true
					break
				}
			}
			if !dominated {
				active[n] = ci
				n++
			} else {
				progressed = true
			}
		}
		active = active[:n]

		if !progressed {
			break
		}
	}

	if rem == 0 {
		return chosen
	}

	// Exact branch-and-bound on the cyclic core, seeded with a greedy upper bound.
	best := greedySetCover(lat, rem, active)
	cur := make([]int16, 0, len(best))

	var search func(rem uint64)
	search = func(rem uint64) {
		if rem == 0 {
			best = slices.Clone(cur)
			return
		}
		if len(cur)+1 >= len(best) {
			return
		}
		// Compute admissible lower bound and pick the uncovered bit with minimum branching.
		maxCov := 0
		for _, cid := range active {
			if c := bits.OnesCount64(lat.cubes[cid].cover & rem); c > maxCov {
				maxCov = c
			}
		}
		if maxCov == 0 {
			return
		}
		remBits := bits.OnesCount64(rem)
		lb := (remBits + maxCov - 1) / maxCov
		if len(cur)+lb >= len(best) {
			return
		}

		bestBit := uint64(0)
		bestDeg := len(active) + 1
		scan := rem
		for scan != 0 {
			b := bits.TrailingZeros64(scan)
			bit := uint64(1) << b
			scan &= scan - 1
			deg := 0
			for _, cid := range active {
				if lat.cubes[cid].cover&bit != 0 {
					deg++
					if deg >= bestDeg {
						break
					}
				}
			}
			if deg < bestDeg {
				bestDeg = deg
				bestBit = bit
				if deg <= 2 {
					break
				}
			}
		}

		for _, cid := range active {
			if lat.cubes[cid].cover&bestBit == 0 {
				continue
			}
			cur = append(cur, cid)
			search(rem &^ lat.cubes[cid].cover)
			cur = cur[:len(cur)-1]
		}
	}

	search(rem)
	return append(chosen, best...)
}

func greedySetCover(lat *cubeLattice, rem uint64, active []int16) []int16 {
	var out []int16
	for rem != 0 {
		bestID := active[0]
		bestCov := -1
		for _, cid := range active {
			if cov := bits.OnesCount64(lat.cubes[cid].cover & rem); cov > bestCov {
				bestCov = cov
				bestID = cid
			}
		}
		out = append(out, bestID)
		rem &^= lat.cubes[bestID].cover
	}
	return out
}

// ExpandRules materializes all 96 exact state keys from t.Rules.
func (t Taper) ExpandRules() map[string]Rule {
	out := make(map[string]Rule, len(Cases()))
	for _, s := range Cases() {
		out[s.Key()] = t.Rule(s)
	}
	return out
}

// Index validates every taper profile, digest, alias uniqueness, parameter
// bound, pair rule, and the upward-escalation safety invariant, returning a
// normalized alias -> primary ID lookup table.
func (b Bundle) Index() (map[string]string, error) {
	if b.Schema != Schema || len(b.Tapers) == 0 {
		return nil, fmt.Errorf("expected a nonempty %s collection", Schema)
	}
	validKeys := allowedRuleKeys()
	index := make(map[string]string)
	for id, t := range b.Tapers {
		if !ValidID(id) || t.Source == "" || t.Digest != Digest(t.Source) {
			return nil, fmt.Errorf("invalid taper name or source digest %q", id)
		}
		if err := t.Params.Validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", id, err)
		}
		for _, name := range append(slices.Clone(t.Aliases), id) {
			key := Normalize(name)
			if key == "" {
				return nil, fmt.Errorf("empty alias for %s", id)
			}
			if prev, ok := index[key]; ok && prev != id {
				return nil, fmt.Errorf("%s and %s share alias %q", prev, id, name)
			}
			index[key] = id
		}
		for _, s := range Cases() {
			r := t.Rule(s)
			if !r.Valid() {
				return nil, fmt.Errorf("%s has invalid or missing rule for %s", id, s.Key())
			}
			// Safety invariant: upward escalations may never be denied by a taper profile.
			if s.Direction == "up" && r.Deny != "" {
				return nil, fmt.Errorf("%s denies upward escalation for %s", id, s.Key())
			}
		}
		for k, r := range t.Rules {
			if !validKeys[k] || !r.Valid() {
				return nil, fmt.Errorf("%s: invalid rule %q", id, k)
			}
		}
		if len(t.Pairs) > 256 {
			return nil, fmt.Errorf("%s: too many pair rules (%d)", id, len(t.Pairs))
		}
		for pair, pr := range t.Pairs {
			if !ValidPair(pair) || !pr.Valid() {
				return nil, fmt.Errorf("%s: invalid pair rule %q", id, pair)
			}
		}
	}
	return index, nil
}

// Advice is the evaluated result for one (model, State) query.
type Advice struct {
	Model   string `json:"model"`
	Digest  string `json:"sha256"`
	State   State  `json:"state"`
	Action  string `json:"action,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Allowed bool   `json:"allowed"`
}

// Match resolves the first matching model identifier, stripping known provider
// and effort wrappers just like internal/modelguide/policy.Match.
func Match(index map[string]string, names ...string) string {
	for _, raw := range names {
		if id := matchName(index, raw); id != "" {
			return id
		}
		if base := withoutEffort(raw); base != "" {
			if id := matchName(index, base); id != "" {
				return id
			}
		}
	}
	return "default"
}

func matchName(index map[string]string, raw string) string {
	name := Normalize(raw)
	if id := index[name]; id != "" {
		return id
	}
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[i+1:]
	}
	return index[strings.TrimPrefix(name, "model-")]
}

func withoutEffort(raw string) string {
	raw = strings.TrimSpace(raw)
	i, end := strings.LastIndexAny(raw, ":@"), len(raw)
	if strings.HasSuffix(raw, ")") {
		i, end = strings.LastIndexByte(raw, '('), end-1
	}
	if i > 0 {
		effort := strings.TrimSpace(raw[i+1 : end])
		if effort != "" && !strings.ContainsAny(effort, " \t\r\n:@()/") {
			return raw[:i]
		}
		return ""
	}
	name := Normalize(raw)
	if i := strings.LastIndexByte(name, '-'); i > 0 {
		switch name[i+1:] {
		case "low", "medium", "high", "xhigh", "max", "minimal", "highest", "thinking":
			return name[:i]
		}
	}
	return ""
}

// RenderFari produces canonical, deterministic Fari 2 source code representing
// params, rules, and optional learned pair_kv rules. The output is valid input
// to faric and matches tapergen's schema verbatim so runtime auto-apply updates
// never need to invoke an external compiler yet stay strictly reproducible.
func RenderFari(headerComment string, params Params, rules map[string]Rule, pairs map[string]PairRule) (string, error) {
	if err := params.Validate(); err != nil {
		return "", err
	}
	var sb strings.Builder
	sb.WriteString("fari 2\n")
	if c := strings.TrimSpace(headerComment); c != "" {
		for _, line := range strings.Split(c, "\n") {
			line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "#"))
			if line != "" {
				sb.WriteString("# ")
				sb.WriteString(strings.ReplaceAll(line, "\x00", ""))
				sb.WriteByte('\n')
			}
		}
	}
	sb.WriteByte('\n')

	// Emit `decision taper` from most specific key (fewest wildcards) to least specific.
	sb.WriteString("decision taper\n")
	sb.WriteString("    input direction \"\"\n")
	sb.WriteString("    input category \"\"\n")
	sb.WriteString("    input ctx_bin \"\"\n")
	sb.WriteString("    input cache_state \"\"\n")
	sb.WriteString("    input remaining_bin \"\"\n\n")
	sb.WriteString("    match direction | category | ctx_bin | cache_state | remaining_bin\n")

	keys := make([]string, 0, len(rules))
	for k := range rules {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		wi := strings.Count(keys[i], "*")
		wj := strings.Count(keys[j], "*")
		if wi != wj {
			return wi < wj
		}
		return keys[i] < keys[j]
	})
	for _, k := range keys {
		r := rules[k]
		if !r.Valid() {
			return "", fmt.Errorf("invalid rule for %q", k)
		}
		parts := strings.Split(k, "/")
		if len(parts) != 5 {
			return "", fmt.Errorf("invalid rule key %q", k)
		}
		if parts[0] == "up" && r.Deny != "" {
			return "", fmt.Errorf("upward escalation cannot be denied (%q)", k)
		}
		pat := make([]string, 5)
		for i, p := range parts {
			if p == "*" {
				pat[i] = "_"
			} else {
				pat[i] = strconv.Quote(p)
			}
		}
		if r.Deny != "" {
			fmt.Fprintf(&sb, "        %s | %s | %s | %s | %s -> deny because %s\n",
				pat[0], pat[1], pat[2], pat[3], pat[4], strconv.Quote(r.Deny))
		} else {
			fmt.Fprintf(&sb, "        %s | %s | %s | %s | %s -> grant %s because %s\n",
				pat[0], pat[1], pat[2], pat[3], pat[4], strconv.Quote(r.Action), strconv.Quote(r.Reason))
		}
	}
	sb.WriteString("        _ | _ | _ | _ | _ -> grant \"keep\" because \"Fallback: keep current rung unless an explicit rule applies.\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n\n")

	// Emit `decision param`.
	sb.WriteString("decision param\n")
	sb.WriteString("    input key \"\"\n\n")
	sb.WriteString("    match key\n")
	for _, k := range ParamKeys {
		v, _ := params.Get(k)
		fmt.Fprintf(&sb, "        %-22s -> grant %s because %s\n",
			strconv.Quote(k), strconv.Quote(v), strconv.Quote(paramDescription(k)))
	}
	for _, k := range OptionalParamKeys {
		if v, ok := params.Get(k); ok && v != "" {
			fmt.Fprintf(&sb, "        %-22s -> grant %s because %s\n",
				strconv.Quote(k), strconv.Quote(v), strconv.Quote(paramDescription(k)))
		}
	}
	sb.WriteString("        _                      -> deny because \"unknown taper parameter\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n\n")

	// Emit `decision pair_kv`.
	sb.WriteString("decision pair_kv\n")
	sb.WriteString("    input pair \"\"\n\n")
	sb.WriteString("    match pair\n")
	pairKeys := make([]string, 0, len(pairs))
	for p := range pairs {
		pairKeys = append(pairKeys, p)
	}
	sort.Strings(pairKeys)
	for _, p := range pairKeys {
		pr := pairs[p]
		if !ValidPair(p) || !pr.Valid() {
			return "", fmt.Errorf("invalid pair rule %q", p)
		}
		fmt.Fprintf(&sb, "        %s -> grant %s because %s\n",
			strconv.Quote(p), strconv.Quote(string(pr.Status)), strconv.Quote(pr.Reason))
	}
	sb.WriteString("        _ -> grant \"unknown\" because \"No recorded warm KV-cache survival observation for this pair.\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n")
	return sb.String(), nil
}
