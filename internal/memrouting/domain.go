package memrouting

import (
	"errors"
	"math/bits"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/memrouting/internal/rules"
)

const (
	// RecentWindowWidth is the fixed recent-outcome ring size for shift detection.
	RecentWindowWidth = 16
	// DefaultShiftMinRecent requires at least 8 recent outcomes before flagging shift.
	DefaultShiftMinRecent = 8
	// DefaultShiftDropThreshold flags a shift when recent win rate lags prior rate by >= 20 points.
	DefaultShiftDropThreshold = 0.20
)

// Counts holds independent, resolved hits and misses.
type Counts struct {
	Hits   int
	Misses int
}

func (c Counts) valid() bool {
	return c.Hits >= 0 && c.Hits <= maxOutcomeCount && c.Misses >= 0 && c.Misses <= maxOutcomeCount-c.Hits
}

type domainCell struct {
	hits      int64
	total     int64
	tail16    uint16
	recentLen uint8
	incumbent bool
	lastTurn  int64
}

// Choice describes an advisory domain-routing selection backed by lifetime and
// recent-16 outcomes. Abstained is true when no safe non-tied/non-cold choice exists.
type Choice struct {
	Domain      string
	Source      string
	Hits        int64
	Total       int64
	RecentHits  int64
	RecentTotal int64
	Pooled      bool
	Shifted     bool
	ShiftDelta  float64
	Abstained   bool
	Reason      string
}

// LifetimeRate returns the Laplace-smoothed lifetime hit probability, or 0 when cold.
func (c Choice) LifetimeRate() float64 {
	if c.Total <= 0 {
		return 0
	}
	return float64(c.Hits+1) / float64(c.Total+2)
}

// RecentRate returns the Laplace-smoothed recent-window hit probability, or 0 when empty.
func (c Choice) RecentRate() float64 {
	if c.RecentTotal <= 0 {
		return 0
	}
	return float64(c.RecentHits+1) / float64(c.RecentTotal+2)
}

func choiceScoreRate(c Choice, width int) float64 {
	if width > 0 && !c.Pooled && c.RecentTotal > 0 {
		return c.RecentRate()
	}
	return c.LifetimeRate()
}

// DomainTracker tracks bounded (domain, model) lifetime counts and recent-16
// rolling bitmasks for shift detection and guarded switching.
type DomainTracker struct {
	mu       sync.RWMutex
	cellN    int
	cells    map[string]map[string]*domainCell
	rowCount map[string]int64
	turn     int64
}

// NewDomainTracker creates an empty bounded DomainTracker.
func NewDomainTracker() *DomainTracker {
	return &DomainTracker{
		cells:    make(map[string]map[string]*domainCell),
		rowCount: make(map[string]int64),
	}
}

// LoadRecords restores a DomainTracker from validated snapshot records.
func (dt *DomainTracker) LoadRecords(recs []DomainModelRecord) error {
	if len(recs) > MaxSnapshotRecords {
		return errors.New("memrouting: record count exceeds bound")
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.cells = make(map[string]map[string]*domainCell)
	dt.rowCount = make(map[string]int64)
	dt.cellN = 0
	dt.turn = 0
	for _, r := range recs {
		if !ValidToken(r.Domain) || !ValidToken(r.Model) || r.Total < 0 || r.Hits < 0 || r.Hits > r.Total || r.RecentLen > RecentWindowWidth {
			return errors.New("memrouting: invalid domain record")
		}
		m := dt.cells[r.Domain]
		if m == nil {
			m = make(map[string]*domainCell)
			dt.cells[r.Domain] = m
		}
		if m[r.Model] != nil {
			return errors.New("memrouting: duplicate domain record")
		}
		m[r.Model] = &domainCell{
			hits:      r.Hits,
			total:     r.Total,
			tail16:    r.Tail16,
			recentLen: r.RecentLen,
			incumbent: r.Incumbent,
			lastTurn:  r.LastTurn,
		}
		dt.cellN++
		if r.Total > dt.rowCount[r.Domain] {
			dt.rowCount[r.Domain] = r.Total
		}
		if r.LastTurn > dt.turn {
			dt.turn = r.LastTurn
		}
	}
	return nil
}

// ExportRecords returns a sorted defensive copy of all (domain, model) cells.
func (dt *DomainTracker) ExportRecords() []DomainModelRecord {
	dt.mu.RLock()
	defer dt.mu.RUnlock()
	out := make([]DomainModelRecord, 0, dt.cellN)
	for dom, models := range dt.cells {
		for mod, c := range models {
			out = append(out, DomainModelRecord{
				Domain:    dom,
				Model:     mod,
				Hits:      c.hits,
				Total:     c.total,
				Tail16:    c.tail16,
				RecentLen: c.recentLen,
				Incumbent: c.incumbent,
				LastTurn:  c.lastTurn,
			})
		}
	}
	slices.SortFunc(out, func(a, b DomainModelRecord) int {
		if a.Domain != b.Domain {
			return strings.Compare(a.Domain, b.Domain)
		}
		return strings.Compare(a.Model, b.Model)
	})
	return out
}

func (c *domainCell) record(hit bool, turn int64) {
	c.total++
	c.tail16 <<= 1
	if hit {
		c.hits++
		c.tail16 |= 1
	}
	if c.recentLen < RecentWindowWidth {
		c.recentLen++
	}
	c.lastTurn = turn
}

// Observe commits a matched row of independently verified model outcomes for domain.
// expectedRows enforces compare-and-swap sequence monotonicity and rejects stale rows.
func (dt *DomainTracker) Observe(domain string, expectedRows int64, grades map[string]bool) error {
	if !ValidToken(domain) || len(grades) == 0 || len(grades) > MaxSnapshotRecords || expectedRows < 0 || expectedRows >= maxOutcomeCount {
		return errors.New("memrouting: invalid domain observation")
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	models := dt.cells[domain]
	if models == nil {
		if expectedRows != 0 || dt.cellN+len(grades) > MaxSnapshotRecords {
			return errors.New("memrouting: stale or full domain tracker")
		}
		for mod := range grades {
			if !ValidToken(mod) {
				return errors.New("memrouting: invalid model identifier")
			}
		}
		models = make(map[string]*domainCell, len(grades))
		for mod := range grades {
			models[mod] = &domainCell{}
		}
		dt.cells[domain] = models
		dt.cellN += len(grades)
	} else {
		if dt.rowCount[domain] != expectedRows || len(grades) != len(models) {
			return errors.New("memrouting: stale or unmatched domain observation")
		}
		for mod := range grades {
			if models[mod] == nil {
				return errors.New("memrouting: changed source set for domain")
			}
		}
	}
	dt.turn++
	for mod, hit := range grades {
		models[mod].record(hit, dt.turn)
	}
	dt.rowCount[domain]++
	return nil
}

// ObserveSingle records one independently verified outcome for a single consulted
// (domain, model) pair (for selective-feedback probe updates).
func (dt *DomainTracker) ObserveSingle(domain, model string, hit bool) error {
	if !ValidToken(domain) || !ValidToken(model) {
		return errors.New("memrouting: invalid domain or model identifier")
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	models := dt.cells[domain]
	if models == nil {
		if dt.cellN >= MaxSnapshotRecords {
			return errors.New("memrouting: domain tracker cell limit reached")
		}
		models = make(map[string]*domainCell)
		dt.cells[domain] = models
	}
	c := models[model]
	if c == nil {
		if dt.cellN >= MaxSnapshotRecords {
			return errors.New("memrouting: domain tracker cell limit reached")
		}
		c = &domainCell{}
		models[model] = c
		dt.cellN++
	}
	dt.turn++
	c.record(hit, dt.turn)
	return nil
}

func (dt *DomainTracker) detectShiftLocked(c *domainCell, minRecent int) (bool, float64) {
	if c == nil {
		return false, 0
	}
	if minRecent <= 0 {
		minRecent = DefaultShiftMinRecent
	}
	if minRecent > RecentWindowWidth {
		minRecent = RecentWindowWidth
	}
	recentN := int64(c.recentLen)
	if recentN < int64(minRecent) || c.total <= recentN {
		return false, 0
	}
	recentHits := int64(bits.OnesCount16(c.tail16))
	priorN := c.total - recentN
	priorHits := c.hits - recentHits
	if priorN < 4 {
		return false, 0
	}
	priorRate := float64(priorHits+1) / float64(priorN+2)
	recentRate := float64(recentHits+1) / float64(recentN+2)
	drop := priorRate - recentRate
	return drop >= DefaultShiftDropThreshold, drop
}

// DetectShift reports whether (domain, model) shows a negative performance shift
// in its recent-16 window compared against its pre-window baseline.
func (dt *DomainTracker) DetectShift(domain, model string, minRecent int) (bool, float64) {
	dt.mu.RLock()
	defer dt.mu.RUnlock()
	if models := dt.cells[domain]; models != nil {
		return dt.detectShiftLocked(models[model], minRecent)
	}
	return false, 0
}

func (dt *DomainTracker) profileLocked(domain, model string, width int) Choice {
	out := Choice{Domain: domain, Source: model}
	if models := dt.cells[domain]; models != nil {
		if c := models[model]; c != nil {
			out.Hits = c.hits
			out.Total = c.total
			if width > 0 {
				w := min(width, int(c.recentLen))
				mask := uint16(0xffff)
				if w < 16 {
					mask = uint16((1 << w) - 1)
				}
				out.RecentTotal = int64(w)
				out.RecentHits = int64(bits.OnesCount16(c.tail16 & mask))
			} else {
				out.RecentTotal = int64(c.recentLen)
				out.RecentHits = int64(bits.OnesCount16(c.tail16))
			}
			out.Shifted, out.ShiftDelta = dt.detectShiftLocked(c, DefaultShiftMinRecent)
			return out
		}
	}
	// Cold domain fallback: pool lifetime counts across other domains without
	// allowing pooled evidence to displace a local incumbent.
	for _, models := range dt.cells {
		if c := models[model]; c != nil {
			out.Hits += c.hits
			out.Total += c.total
		}
	}
	out.Pooled = out.Total > 0
	return out
}

// Profile returns the lifetime and recent-window evidence for (domain, model).
// width 0 selects lifetime; width 1..16 selects the recent window.
func (dt *DomainTracker) Profile(domain, model string, width int) (Choice, error) {
	if !ValidToken(domain) || !ValidToken(model) || width < 0 || width > RecentWindowWidth {
		return Choice{Domain: domain, Abstained: true, Reason: "invalid_query"}, errors.New("memrouting: invalid profile domain, model, or width")
	}
	dt.mu.RLock()
	defer dt.mu.RUnlock()
	ch := dt.profileLocked(domain, model, width)
	if ch.Total == 0 {
		ch.Abstained = true
		ch.Reason = "no_evidence"
	}
	return ch, nil
}

// Choose selects an advisory candidate model for domain using lifetime or recent-16
// evidence, falling back to pooled history when cold and applying Fari switch_domain
// hysteresis when protecting an incumbent.
func (dt *DomainTracker) Choose(domain string, candidates []string, width int, incumbent string, margin int) (Choice, error) {
	if !ValidToken(domain) || len(candidates) == 0 || len(candidates) > MaxSnapshotRecords ||
		width < 0 || width > RecentWindowWidth ||
		(incumbent == "" && margin != 0) ||
		(incumbent != "" && (width == 0 || margin < 1 || margin > width || !ValidToken(incumbent))) {
		return Choice{Domain: domain, Abstained: true, Reason: "invalid_args"}, errors.New("memrouting: invalid domain choose arguments")
	}
	dt.mu.RLock()
	defer dt.mu.RUnlock()

	seen := make(map[string]bool, len(candidates))
	var best, prior Choice
	for _, cand := range candidates {
		if !ValidToken(cand) || seen[cand] {
			return Choice{Domain: domain, Abstained: true, Reason: "invalid_candidate"}, errors.New("memrouting: invalid or duplicate candidate")
		}
		seen[cand] = true
		c := dt.profileLocked(domain, cand, width)
		if cand == incumbent {
			prior = c
		}
		if c.Total == 0 {
			continue
		}
		if incumbent != "" && (c.Pooled || c.RecentTotal < int64(width)) {
			continue
		}
		rate := choiceScoreRate(c, width)
		bestRate := choiceScoreRate(best, width)
		if best.Source == "" || rate > bestRate || (rate == bestRate && cand < best.Source) {
			best = c
		}
	}

	if incumbent != "" {
		if prior.Total == 0 || prior.Pooled {
			return Choice{Domain: domain, Abstained: true, Reason: "incumbent_missing_local_history"}, errors.New("memrouting: incumbent requires local history")
		}
		matched := prior.RecentTotal == int64(width) && best.Source != "" && best.RecentTotal == prior.RecentTotal
		lead := uint64(max(0, best.RecentHits-prior.RecentHits))
		ok, err := rules.SwitchDomain(matched, lead, uint64(margin))
		if err != nil {
			return Choice{Domain: domain, Abstained: true, Reason: "policy_error"}, err
		}
		if !ok {
			prior.Reason = "incumbent_retained"
			return prior, nil
		}
		best.Reason = "switched_on_margin"
		return best, nil
	}

	if best.Source == "" {
		return Choice{Domain: domain, Abstained: true, Reason: "no_evidence"}, nil
	}
	best.Reason = "best_advisory"
	return best, nil
}
