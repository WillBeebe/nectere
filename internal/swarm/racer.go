package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	// RacerModeOff disables speculative hedged racers.
	RacerModeOff = "off"
	// RacerModeOnStall starts at width=1 and spawns 1-2 backup racers only on
	// stall, 429 without fast resume, or generation>=2 blocking dissent.
	RacerModeOnStall = "on_stall"
	// RacerModeRace eagerly launches 2..3 racers upfront (opt-in).
	RacerModeRace = "race"

	DefaultRacerWidth           = 2
	DefaultRacerOptInWidth      = 3
	MaxAllowedRaceWidth         = 3
	DefaultMaxConcurrentRaces   = 2
	DefaultMinPoolHeadroomPct   = 25
	MaxRacerPoolSwapsPerRace    = 2
	racerStalePollPenaltyWindow = 15 * time.Minute
)

// RacerPolicyConfig configures Phase 6 Hedged Racer Mode execution.
type RacerPolicyConfig struct {
	Mode               string `json:"mode,omitempty"`
	Width              int    `json:"width,omitempty"`
	OptInWidth         int    `json:"opt_in_width,omitempty"`
	MaxRaceWidth       int    `json:"max_race_width,omitempty"`
	MaxConcurrentRaces int    `json:"max_concurrent_races,omitempty"`
	MinPoolHeadroomPct int    `json:"min_pool_headroom_pct,omitempty"`
	DistinctPools      bool   `json:"distinct_pools"`
	FirstVerifiedWins  bool   `json:"first_verified_wins"`
}

// DefaultRacerPolicyConfig returns the recommended Phase 6 configuration:
// on_stall default recovery (width=2, initial=1), opt_in_width=3, max_race_width=3,
// distinct_pools=true, first_verified_wins=true, and cost guards enabled.
func DefaultRacerPolicyConfig() RacerPolicyConfig {
	return RacerPolicyConfig{
		Mode:               RacerModeOnStall,
		Width:              DefaultRacerWidth,
		OptInWidth:         DefaultRacerOptInWidth,
		MaxRaceWidth:       MaxAllowedRaceWidth,
		MaxConcurrentRaces: DefaultMaxConcurrentRaces,
		MinPoolHeadroomPct: DefaultMinPoolHeadroomPct,
		DistinctPools:      true,
		FirstVerifiedWins:  true,
	}
}

func normalizeRacerConfig(cfg RacerPolicyConfig) RacerPolicyConfig {
	if cfg == (RacerPolicyConfig{}) {
		return DefaultRacerPolicyConfig()
	}
	cfg.Mode = strings.ToLower(strings.TrimSpace(cfg.Mode))
	if cfg.Mode == "" {
		cfg.Mode = RacerModeOnStall
	}
	if cfg.MaxRaceWidth == 0 {
		cfg.MaxRaceWidth = MaxAllowedRaceWidth
	}
	if cfg.Width == 0 {
		cfg.Width = DefaultRacerWidth
	}
	if cfg.OptInWidth == 0 {
		cfg.OptInWidth = DefaultRacerOptInWidth
	}
	if cfg.MaxConcurrentRaces == 0 {
		cfg.MaxConcurrentRaces = DefaultMaxConcurrentRaces
	}
	return cfg
}

// ValidateRacerPolicyConfig checks cfg against the compiled Fari policy rules.
func ValidateRacerPolicyConfig(cfg RacerPolicyConfig) error {
	c := normalizeRacerConfig(cfg)
	if c.Width < 0 || c.OptInWidth < 0 || c.MaxRaceWidth < 0 || c.MaxConcurrentRaces < 0 || c.MinPoolHeadroomPct < 0 || c.MinPoolHeadroomPct > 100 {
		return fmt.Errorf("invalid racer policy bounds: width=%d opt_in_width=%d max_race_width=%d max_concurrent=%d min_headroom=%d",
			c.Width, c.OptInWidth, c.MaxRaceWidth, c.MaxConcurrentRaces, c.MinPoolHeadroomPct)
	}
	res, err := RacerPolicyValidateConfig(RacerPolicyValidateConfigInput{
		Mode:               c.Mode,
		Width:              uint64(c.Width),
		OptInWidth:         uint64(c.OptInWidth),
		MaxRaceWidth:       uint64(c.MaxRaceWidth),
		MaxConcurrentRaces: uint64(c.MaxConcurrentRaces),
		MinPoolHeadroomPct: uint64(c.MinPoolHeadroomPct),
		DistinctPools:      c.DistinctPools,
		FirstVerifiedWins:  c.FirstVerifiedWins,
	})
	if err != nil {
		return err
	}
	if res.Ruling != "grant" {
		return fmt.Errorf("invalid racer policy: %s", res.Reason)
	}
	return nil
}

// RacerEvalRequest captures live concurrency, pool health, and trigger state.
type RacerEvalRequest struct {
	ActiveRaces           int  `json:"active_races,omitempty"`
	HealthyPools          int  `json:"healthy_pools,omitempty"`
	MaxPoolHeadroomPct    int  `json:"max_pool_headroom_pct,omitempty"`
	RequestedWidth        int  `json:"requested_width,omitempty"`
	Stalled               bool `json:"stalled,omitempty"`
	RateLimitedNoResume   bool `json:"rate_limited_no_resume,omitempty"`
	GenGe2BlockingDissent bool `json:"gen_ge2_blocking_dissent,omitempty"`
}

// RacerPolicyDecision describes the Fari-governed racer width and activation decision.
type RacerPolicyDecision struct {
	Mode            string `json:"mode"`
	Allowed         bool   `json:"allowed"`
	ShouldSpawnRace bool   `json:"should_spawn_race"`
	InitialWidth    int    `json:"initial_width"`
	TargetWidth     int    `json:"target_width"`
	BackupCount     int    `json:"backup_count"`
	Ruling          string `json:"ruling"`
	Reason          string `json:"reason"`
	PolicyDigest    string `json:"policy_digest,omitempty"`
}

// EvaluateRacerPolicy validates cfg and evaluates whether a hedged race may launch.
func EvaluateRacerPolicy(cfg RacerPolicyConfig, req RacerEvalRequest) (RacerPolicyDecision, error) {
	c := normalizeRacerConfig(cfg)
	if err := ValidateRacerPolicyConfig(c); err != nil {
		res := RacerPolicyEvaluateLaunchResult{}
		return RacerPolicyDecision{
			Mode:         c.Mode,
			Allowed:      false,
			Ruling:       "deny",
			Reason:       err.Error(),
			PolicyDigest: res.SourceSHA256(),
		}, err
	}

	reqWidth := req.RequestedWidth
	if reqWidth <= 0 {
		if c.Mode == RacerModeRace {
			reqWidth = c.OptInWidth
		} else {
			reqWidth = c.Width
		}
	}
	// Clamp runtime headroom to percentage range after enforcing policy config bounds.
	headroom := max(0, min(100, req.MaxPoolHeadroomPct))
	if req.MaxPoolHeadroomPct < 0 || req.MaxPoolHeadroomPct > 100 {
		headroom = max(0, req.MaxPoolHeadroomPct) // Let Fari policy expect reject out-of-range inputs when explicitly passed.
	}

	res, err := RacerPolicyEvaluateLaunch(RacerPolicyEvaluateLaunchInput{
		Mode:                  c.Mode,
		RequestedWidth:        uint64(reqWidth),
		MaxRaceWidth:          uint64(c.MaxRaceWidth),
		ActiveRaces:           uint64(max(0, req.ActiveRaces)),
		MaxConcurrentRaces:    uint64(c.MaxConcurrentRaces),
		HealthyPools:          uint64(max(0, req.HealthyPools)),
		MaxPoolHeadroomPct:    uint64(max(0, headroom)),
		MinPoolHeadroomPct:    uint64(c.MinPoolHeadroomPct),
		DistinctPools:         c.DistinctPools,
		FirstVerifiedWins:     c.FirstVerifiedWins,
		Stalled:               req.Stalled,
		RateLimitedNoResume:   req.RateLimitedNoResume,
		GenGe2BlockingDissent: req.GenGe2BlockingDissent,
	})
	if err != nil {
		return RacerPolicyDecision{Mode: c.Mode, Ruling: "deny", Reason: err.Error(), PolicyDigest: res.SourceSHA256()}, err
	}

	initialWidth := 1
	if c.Mode == RacerModeOff {
		initialWidth = 0
	}
	dec := RacerPolicyDecision{
		Mode:         c.Mode,
		Allowed:      res.Ruling == "grant",
		InitialWidth: initialWidth,
		TargetWidth:  initialWidth,
		Ruling:       res.Ruling,
		Reason:       res.Reason,
		PolicyDigest: res.SourceSHA256(),
	}
	if res.Ruling == "grant" {
		w, parseErr := strconv.Atoi(strings.TrimSpace(res.Value))
		if parseErr != nil || w < 2 || w > MaxAllowedRaceWidth {
			return dec, fmt.Errorf("invalid racer width output %q", res.Value)
		}
		dec.ShouldSpawnRace = true
		dec.TargetWidth = w
		dec.BackupCount = max(0, w-1)
		if c.Mode == RacerModeRace {
			dec.InitialWidth = w
		}
	}
	return dec, nil
}

// RacerPoolCandidate describes one quota pool candidate weighted by live telemetry.
type RacerPoolCandidate struct {
	BucketID            string        `json:"bucket_id"`
	Family              string        `json:"family,omitempty"`
	ModelID             string        `json:"model_id,omitempty"`
	RemainingPct        float64       `json:"remaining_pct,omitempty"`
	QuotaKnown          bool          `json:"quota_known,omitempty"`
	Frozen              bool          `json:"frozen,omitempty"`
	DisabledAll         bool          `json:"disabled_all,omitempty"`
	Recent429s          int           `json:"recent_429s,omitempty"`
	RollingBurnPctPerHr float64       `json:"rolling_burn_pct_per_hr,omitempty"`
	DrawdownPP          float64       `json:"drawdown_pp,omitempty"`
	PollAge             time.Duration `json:"poll_age,omitempty"`
	InFlight            int           `json:"in_flight,omitempty"`
	Window              int           `json:"window,omitempty"`
	Excluded            bool          `json:"excluded,omitempty"`
}

// RacerPoolSelectRequest inputs explicit candidates, QuotaReport pools, and/or BucketQuotaController.
type RacerPoolSelectRequest struct {
	Width          int                                  `json:"width,omitempty"`
	Candidates     []RacerPoolCandidate                 `json:"candidates,omitempty"`
	Report         *QuotaReport                         `json:"-"`
	Buckets        *BucketQuotaController               `json:"-"`
	Exclude        []string                             `json:"exclude,omitempty"`
	Now            time.Time                            `json:"now,omitempty"`
	GuideAllowed   func(enum, label, alias string) bool `json:"-"`
	ModelsExplicit bool                                 `json:"-"`
}

// RacerPoolAssignment binds one racer attempt to a strictly distinct quota pool.
type RacerPoolAssignment struct {
	RacerIndex   int     `json:"racer_index"`
	AttemptID    string  `json:"attempt_id"`
	BucketID     string  `json:"bucket_id"`
	Family       string  `json:"family,omitempty"`
	ModelID      string  `json:"model_id,omitempty"`
	RemainingPct float64 `json:"remaining_pct,omitempty"`
	QuotaKnown   bool    `json:"quota_known,omitempty"`
	Score        float64 `json:"score"`
}

// Racer429Outcome reports the result of single-racer 429 recovery.
type Racer429Outcome struct {
	Action         string               `json:"action"` // "swap_pool" | "drop_racer" | "deny"
	FailedIndex    int                  `json:"failed_index"`
	FailedBucketID string               `json:"failed_bucket_id"`
	SwappedPool    *RacerPoolAssignment `json:"swapped_pool,omitempty"`
	RemainingWidth int                  `json:"remaining_width"`
	Reason         string               `json:"reason"`
}

// RacerPoolPlan holds active strictly distinct pool assignments and unused healthy reserves.
type RacerPoolPlan struct {
	Assignments        []RacerPoolAssignment                `json:"assignments"`
	ReserveHealthy     []RacerPoolCandidate                 `json:"reserve_healthy,omitempty"`
	Rejected           map[string]string                    `json:"rejected,omitempty"`
	FailedBuckets      map[string]bool                      `json:"failed_buckets,omitempty"`
	SwapsUsed          int                                  `json:"swaps_used,omitempty"`
	MaxSwaps           int                                  `json:"max_swaps,omitempty"`
	MinPoolHeadroomPct int                                  `json:"min_pool_headroom_pct,omitempty"`
	MaxHeadroomPct     int                                  `json:"max_headroom_pct,omitempty"`
	GuideAllowed       func(enum, label, alias string) bool `json:"-"`
}

func normalizePoolBucketKey(bucketID string) string {
	return strings.ToLower(strings.TrimSpace(bucketID))
}

func collectPoolCandidates(req RacerPoolSelectRequest) []RacerPoolCandidate {
	now := req.Now
	if now.IsZero() && req.Buckets != nil {
		now = req.Buckets.Now()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	byKey := make(map[string]RacerPoolCandidate)
	mergeCand := func(in RacerPoolCandidate) {
		in.BucketID = strings.TrimSpace(in.BucketID)
		key := normalizePoolBucketKey(in.BucketID)
		if key == "" {
			return
		}
		if cur, ok := byKey[key]; ok {
			if cur.Family == "" {
				cur.Family = in.Family
			}
			if cur.ModelID == "" {
				cur.ModelID = in.ModelID
			}
			cur.Frozen = cur.Frozen || in.Frozen
			cur.DisabledAll = cur.DisabledAll || in.DisabledAll
			cur.Excluded = cur.Excluded || in.Excluded
			cur.Recent429s = max(cur.Recent429s, in.Recent429s)
			cur.InFlight = max(cur.InFlight, in.InFlight)
			cur.Window = max(cur.Window, in.Window)
			cur.RollingBurnPctPerHr = max(cur.RollingBurnPctPerHr, in.RollingBurnPctPerHr)
			cur.DrawdownPP = max(cur.DrawdownPP, in.DrawdownPP)
			if in.PollAge > cur.PollAge {
				cur.PollAge = in.PollAge
			}
			if in.QuotaKnown {
				if !cur.QuotaKnown || in.RemainingPct < cur.RemainingPct {
					cur.RemainingPct = in.RemainingPct
				}
				cur.QuotaKnown = true
			}
			byKey[key] = cur
			return
		}
		byKey[key] = in
	}

	for _, c := range req.Candidates {
		mergeCand(c)
	}
	if req.Report != nil {
		for _, p := range req.Report.Pools {
			var modelID, fam string
			disabledAll := len(p.Models) > 0
			for _, m := range p.Models {
				if m.Disabled || !guidePermits(req.GuideAllowed, m.ID, m.ID, inferModelFamily(m.ID, m.ID, "")) {
					continue
				}
				disabledAll = false
				if modelID == "" {
					modelID = m.ID
				}
			}
			if modelID != "" {
				fam = inferModelFamily(modelID, modelID, "")
			}
			cand := RacerPoolCandidate{
				BucketID:    p.BucketID,
				Family:      fam,
				ModelID:     modelID,
				DisabledAll: disabledAll,
			}
			if p.RemainingPct != nil {
				cand.QuotaKnown = true
				cand.RemainingPct = *p.RemainingPct
			}
			if p.DrawdownPP != nil {
				cand.DrawdownPP = max(0, *p.DrawdownPP)
			}
			mergeCand(cand)
		}
	}
	if req.Buckets != nil && !(req.ModelsExplicit && len(req.Candidates) == 0 && req.Report == nil) {
		var bucketModels map[string][]lsclient.ModelInfo
		statuses := req.Buckets.AllStatuses()
		for bid, st := range statuses {
			bucketID := nonEmpty(st.BucketID, bid)
			bKey := normalizePoolBucketKey(bucketID)
			if req.ModelsExplicit && (req.Report != nil || len(req.Candidates) > 0) {
				if _, exists := byKey[bKey]; !exists {
					continue
				}
			}
			modelID := ""
			disabledAll := st.DisabledAll
			if req.GuideAllowed != nil {
				if bucketModels == nil {
					bucketModels = make(map[string][]lsclient.ModelInfo)
					for _, sm := range req.Buckets.ModelsSnapshot() {
						sb := nonEmpty(sm.BucketID, req.Buckets.BucketForModel(sm.ModelEnum, sm.Label))
						if k := normalizePoolBucketKey(sb); k != "" {
							bucketModels[k] = append(bucketModels[k], sm)
						}
					}
				}
				if bms := bucketModels[bKey]; len(bms) > 0 {
					anyOK := false
					for _, sm := range bms {
						if !sm.Disabled && guidePermits(req.GuideAllowed, sm.ModelEnum, sm.Label, nonEmpty(canonicalAliasForEnum(sm.ModelEnum), st.Family)) {
							anyOK = true
							if modelID == "" {
								modelID = sm.ModelEnum
							}
						}
					}
					if !anyOK {
						disabledAll = true
					}
				}
			}
			cand := RacerPoolCandidate{
				BucketID:            bucketID,
				Family:              st.Family,
				ModelID:             modelID,
				RemainingPct:        st.QuotaPct,
				QuotaKnown:          st.QuotaKnown,
				Frozen:              st.Frozen,
				DisabledAll:         disabledAll,
				Recent429s:          req.Buckets.Recent429Count(bid),
				RollingBurnPctPerHr: req.Buckets.RollingBurnPctPerHr(bid, telemetryPeak1hBurnWindow, now),
				PollAge:             req.Buckets.LastQuotaPollAge(bid, now),
				InFlight:            st.InFlight,
				Window:              st.Window,
			}
			if floor, ok := req.Buckets.FreezeFloorPct(bid); ok && cand.QuotaKnown && cand.RemainingPct <= floor {
				cand.Frozen = true
			}
			mergeCand(cand)
		}
	}

	out := make([]RacerPoolCandidate, 0, len(byKey))
	for _, c := range byKey {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b RacerPoolCandidate) int {
		return strings.Compare(normalizePoolBucketKey(a.BucketID), normalizePoolBucketKey(b.BucketID))
	})
	return out
}

func scoreRacerPoolCandidate(c RacerPoolCandidate) float64 {
	headroom := 50.0
	if c.QuotaKnown {
		headroom = max(0, min(100, c.RemainingPct))
	}
	burnPenalty := min(25.0, max(0, c.RollingBurnPctPerHr)*0.5)
	drawdownPenalty := min(20.0, max(0, c.DrawdownPP))
	inFlightPenalty := float64(max(0, c.InFlight)) * 4.0
	if c.Window > 0 && c.InFlight >= c.Window {
		inFlightPenalty += 30.0
	}
	stalePenalty := 0.0
	if c.PollAge > racerStalePollPenaltyWindow {
		stalePenalty = min(10.0, c.PollAge.Minutes()/6.0)
	}
	return math.Round((headroom-burnPenalty-drawdownPenalty-inFlightPenalty-stalePenalty)*1000) / 1000
}

// SelectRacerPools scores candidate quota pools using quota_telemetry metrics,
// enforces min_pool_headroom_pct and strictly distinct pools, and returns an assignment plan.
func SelectRacerPools(cfg RacerPolicyConfig, req RacerPoolSelectRequest) (RacerPoolPlan, error) {
	c := normalizeRacerConfig(cfg)
	if err := ValidateRacerPolicyConfig(c); err != nil {
		return RacerPoolPlan{}, err
	}

	excluded := make(map[string]bool, len(req.Exclude))
	for _, ex := range req.Exclude {
		if k := normalizePoolBucketKey(ex); k != "" {
			excluded[k] = true
		}
	}

	merged := collectPoolCandidates(req)
	plan := RacerPoolPlan{
		Rejected:           make(map[string]string),
		FailedBuckets:      make(map[string]bool),
		MaxSwaps:           MaxRacerPoolSwapsPerRace,
		MinPoolHeadroomPct: c.MinPoolHeadroomPct,
		GuideAllowed:       req.GuideAllowed,
	}

	type scoredCand struct {
		cand  RacerPoolCandidate
		score float64
	}
	var healthy []scoredCand
	maxHeadroom := 0
	hasKnownHeadroom := false

	for _, cand := range merged {
		key := normalizePoolBucketKey(cand.BucketID)
		switch {
		case cand.Excluded || excluded[key]:
			plan.Rejected[cand.BucketID] = "excluded"
		case cand.Frozen:
			plan.Rejected[cand.BucketID] = "frozen"
		case cand.DisabledAll:
			plan.Rejected[cand.BucketID] = "disabled"
		case !racerCandidateEligible(req.GuideAllowed, cand):
			plan.Rejected[cand.BucketID] = "ineligible"
		case cand.Recent429s > 0:
			plan.Rejected[cand.BucketID] = "recent_429"
		case cand.QuotaKnown && cand.RemainingPct < float64(c.MinPoolHeadroomPct):
			plan.Rejected[cand.BucketID] = "below_min_pool_headroom_pct"
		default:
			if cand.QuotaKnown {
				hasKnownHeadroom = true
				if pct := int(math.Floor(cand.RemainingPct)); pct > maxHeadroom {
					maxHeadroom = pct
				}
			}
			healthy = append(healthy, scoredCand{
				cand:  cand,
				score: scoreRacerPoolCandidate(cand),
			})
		}
	}
	if !hasKnownHeadroom && len(healthy) > 0 {
		// Healthy pools without explicit percentage telemetry default to passing cost headroom.
		maxHeadroom = 100
	}
	plan.MaxHeadroomPct = maxHeadroom

	slices.SortFunc(healthy, func(a, b scoredCand) int {
		if d := cmp.Compare(b.score, a.score); d != 0 {
			return d
		}
		if d := cmp.Compare(b.cand.RemainingPct, a.cand.RemainingPct); d != 0 {
			return d
		}
		return strings.Compare(normalizePoolBucketKey(a.cand.BucketID), normalizePoolBucketKey(b.cand.BucketID))
	})

	width := req.Width
	if width <= 0 {
		if c.Mode == RacerModeRace {
			width = c.OptInWidth
		} else {
			width = c.Width
		}
	}
	width = min(width, c.MaxRaceWidth, MaxAllowedRaceWidth, len(healthy))
	if width < 0 {
		width = 0
	}

	plan.Assignments = make([]RacerPoolAssignment, 0, width)
	seen := make(map[string]bool, width)
	for _, sc := range healthy {
		key := normalizePoolBucketKey(sc.cand.BucketID)
		if seen[key] {
			continue
		}
		if len(plan.Assignments) < width {
			seen[key] = true
			idx := len(plan.Assignments)
			plan.Assignments = append(plan.Assignments, RacerPoolAssignment{
				RacerIndex:   idx,
				AttemptID:    fmt.Sprintf("attempt-%d", idx+1),
				BucketID:     sc.cand.BucketID,
				Family:       sc.cand.Family,
				ModelID:      sc.cand.ModelID,
				RemainingPct: sc.cand.RemainingPct,
				QuotaKnown:   sc.cand.QuotaKnown,
				Score:        sc.score,
			})
			continue
		}
		plan.ReserveHealthy = append(plan.ReserveHealthy, sc.cand)
	}
	return plan, nil
}

// SwapPoolOn429 handles a single-racer 429 during spawn: it swaps ONLY that
// racer to the next unused healthy pool (preserving sibling pools) or continues
// with width-1 when no unused healthy reserve pool remains.
func (p *RacerPoolPlan) SwapPoolOn429(racerIdx int, bc *BucketQuotaController) (Racer429Outcome, error) {
	if p == nil {
		return Racer429Outcome{Action: "deny", Reason: "nil pool plan"}, errors.New("nil racer pool plan")
	}
	pos := -1
	for i := range p.Assignments {
		if p.Assignments[i].RacerIndex == racerIdx || i == racerIdx {
			if p.Assignments[i].RacerIndex == racerIdx {
				pos = i
				break
			}
			if pos == -1 {
				pos = i
			}
		}
	}
	if pos < 0 {
		return Racer429Outcome{Action: "deny", FailedIndex: racerIdx, RemainingWidth: len(p.Assignments), Reason: "racer index not found"},
			fmt.Errorf("racer index %d not found", racerIdx)
	}

	failed := p.Assignments[pos]
	failedKey := normalizePoolBucketKey(failed.BucketID)
	if p.FailedBuckets == nil {
		p.FailedBuckets = make(map[string]bool)
	}
	p.FailedBuckets[failedKey] = true
	if bc != nil && failed.BucketID != "" {
		bc.RecordBucket429(failed.BucketID)
	}

	inUse := make(map[string]bool, len(p.Assignments))
	for i, a := range p.Assignments {
		if i == pos {
			continue
		}
		inUse[normalizePoolBucketKey(a.BucketID)] = true
	}

	nextPos, unusedCount := -1, 0
	for i, cand := range p.ReserveHealthy {
		key := normalizePoolBucketKey(cand.BucketID)
		if key == "" || inUse[key] || p.FailedBuckets[key] || !racerCandidateEligible(p.GuideAllowed, cand) {
			continue
		}
		if bc != nil && (bc.IsBucketFrozen(cand.BucketID) || bc.Recent429Count(cand.BucketID) > 0) {
			continue
		}
		if nextPos < 0 {
			nextPos = i
		}
		unusedCount++
	}

	maxSwaps := p.MaxSwaps
	if maxSwaps <= 0 {
		maxSwaps = MaxRacerPoolSwapsPerRace
	}
	pol, err := RacerPolicyOn429(RacerPolicyOn429Input{
		ActiveWidth:        uint64(len(p.Assignments)),
		UnusedHealthyPools: uint64(unusedCount),
		SwapsUsed:          uint64(p.SwapsUsed),
		MaxSwaps:           uint64(maxSwaps),
	})
	if err != nil {
		return Racer429Outcome{Action: "deny", FailedIndex: failed.RacerIndex, FailedBucketID: failed.BucketID, RemainingWidth: len(p.Assignments), Reason: err.Error()}, err
	}

	out := Racer429Outcome{
		Action:         pol.Value,
		FailedIndex:    failed.RacerIndex,
		FailedBucketID: failed.BucketID,
		RemainingWidth: len(p.Assignments),
		Reason:         pol.Reason,
	}
	switch {
	case pol.Ruling == "grant" && pol.Value == "swap_pool" && nextPos >= 0:
		picked := p.ReserveHealthy[nextPos]
		p.ReserveHealthy = append(p.ReserveHealthy[:nextPos], p.ReserveHealthy[nextPos+1:]...)
		p.SwapsUsed++
		p.Assignments[pos] = RacerPoolAssignment{
			RacerIndex:   failed.RacerIndex,
			AttemptID:    failed.AttemptID,
			BucketID:     picked.BucketID,
			Family:       picked.Family,
			ModelID:      picked.ModelID,
			RemainingPct: picked.RemainingPct,
			QuotaKnown:   picked.QuotaKnown,
			Score:        scoreRacerPoolCandidate(picked),
		}
		cp := p.Assignments[pos]
		out.SwappedPool = &cp
		out.RemainingWidth = len(p.Assignments)
	case pol.Ruling == "defer" && pol.Value == "drop_racer":
		p.Assignments = append(p.Assignments[:pos], p.Assignments[pos+1:]...)
		out.RemainingWidth = len(p.Assignments)
	default:
		out.Action = "deny"
		if len(p.Assignments) <= 1 {
			p.Assignments = nil
			out.RemainingWidth = 0
		}
	}
	return out, nil
}

// OnStallTriggerInput describes the task stall / 429 / rework signals checked by p4.
type OnStallTriggerInput struct {
	SwarmID             string `json:"swarm_id"`
	TaskName            string `json:"task_name"`
	Generation          uint64 `json:"generation"`
	HasBlockingDissent  bool   `json:"has_blocking_dissent"`
	StalledNoProgress   bool   `json:"stalled_no_progress"`
	RateLimitedNoResume bool   `json:"rate_limited_no_resume"`
	ActiveRaces         int    `json:"active_races"`
	HealthyPools        int    `json:"healthy_pools"`
	MaxPoolHeadroomPct  int    `json:"max_pool_headroom_pct"`
	RequestedWidth      int    `json:"requested_width,omitempty"`
}

// OnStallTriggerDecision reports whether on_stall recovery should launch backup racers.
type OnStallTriggerDecision struct {
	ShouldTrigger bool                `json:"should_trigger"`
	TriggerReason string              `json:"trigger_reason,omitempty"`
	Decision      RacerPolicyDecision `json:"decision"`
}

// ShouldTriggerOnStallRacer is the exported predicate for p4 (turnloop_actions.go)
// deciding whether an on_stall event should spawn 1-2 backups.
func ShouldTriggerOnStallRacer(cfg RacerPolicyConfig, in OnStallTriggerInput) (OnStallTriggerDecision, error) {
	c := normalizeRacerConfig(cfg)
	genGe2Dissent := in.Generation >= 2 && in.HasBlockingDissent

	triggerReason := ""
	switch {
	case in.StalledNoProgress:
		triggerReason = "stall"
	case in.RateLimitedNoResume:
		triggerReason = "rate_limited_no_resume"
	case genGe2Dissent:
		triggerReason = "gen_ge2_blocking_dissent"
	}

	reqWidth := in.RequestedWidth
	if reqWidth <= 0 && c.Mode == RacerModeOnStall {
		reqWidth = c.Width
	}
	dec, err := EvaluateRacerPolicy(c, RacerEvalRequest{
		ActiveRaces:           in.ActiveRaces,
		HealthyPools:          in.HealthyPools,
		MaxPoolHeadroomPct:    in.MaxPoolHeadroomPct,
		RequestedWidth:        reqWidth,
		Stalled:               in.StalledNoProgress,
		RateLimitedNoResume:   in.RateLimitedNoResume,
		GenGe2BlockingDissent: genGe2Dissent,
	})
	out := OnStallTriggerDecision{
		ShouldTrigger: dec.ShouldSpawnRace,
		Decision:      dec,
	}
	if dec.ShouldSpawnRace {
		out.TriggerReason = triggerReason
	}
	return out, err
}

// RacerStallReportRequest configures ReportStallForRacer from p4 / turnloop_actions.go.
type RacerStallReportRequest struct {
	SwarmID             string                               `json:"swarm_id"`
	CallerConvID        string                               `json:"caller_conv_id,omitempty"`
	TaskName            string                               `json:"task_name"`
	SpeculativeGroup    string                               `json:"speculative_group,omitempty"`
	Generation          uint64                               `json:"generation,omitempty"`
	HasBlockingDissent  bool                                 `json:"has_blocking_dissent,omitempty"`
	StalledNoProgress   bool                                 `json:"stalled_no_progress,omitempty"`
	RateLimitedNoResume bool                                 `json:"rate_limited_no_resume,omitempty"`
	RequestedWidth      int                                  `json:"requested_width,omitempty"`
	Policy              RacerPolicyConfig                    `json:"policy,omitzero"`
	Candidates          []RacerPoolCandidate                 `json:"candidates,omitempty"`
	ExcludePools        []string                             `json:"exclude_pools,omitempty"`
	SpawnBackups        bool                                 `json:"spawn_backups,omitempty"`
	Now                 time.Time                            `json:"now,omitempty"`
	GuideAllowed        func(enum, label, alias string) bool `json:"-"`
	ModelsExplicit      bool                                 `json:"-"`
}

func racerCandidateEligible(guideAllowed func(enum, label, alias string) bool, cand RacerPoolCandidate) bool {
	if guideAllowed == nil {
		return true
	}
	if strings.TrimSpace(cand.ModelID) == "" && strings.TrimSpace(cand.Family) == "" {
		return false
	}
	return guideAllowed(cand.ModelID, cand.ModelID, cand.Family)
}

// RacerBackupPlan describes one planned backup attempt in the same SpeculativeGroup.
type RacerBackupPlan struct {
	TaskName             string              `json:"task_name"`
	SpeculativeGroup     string              `json:"speculative_group"`
	SpeculativeAttemptID string              `json:"speculative_attempt_id"`
	Assignment           RacerPoolAssignment `json:"assignment"`
}

// RacerStallReportResult returns the trigger verdict, distinct pool plan, and optional created backup tasks.
type RacerStallReportResult struct {
	Triggered        bool                `json:"triggered"`
	TriggerReason    string              `json:"trigger_reason,omitempty"`
	SpeculativeGroup string              `json:"speculative_group,omitempty"`
	ActiveRaces      int                 `json:"active_races"`
	Decision         RacerPolicyDecision `json:"decision"`
	PoolPlan         RacerPoolPlan       `json:"pool_plan"`
	Backups          []RacerBackupPlan   `json:"backups,omitempty"`
	CreatedTasks     []*TaskRecord       `json:"created_tasks,omitempty"`
}

// ReportStallForRacer evaluates an on_stall / 429 / gen>=2 blocking-dissent signal
// for a task, selects strictly distinct healthy backup quota pools, and optionally
// materializes backup attempts in the same SpeculativeGroup.
func (m *Manager) ReportStallForRacer(ctx context.Context, req RacerStallReportRequest) (RacerStallReportResult, error) {
	return ReportStallForRacer(ctx, m, req)
}

// ReportStallForRacer is the package-level exported hook invoked by p4 (turnloop_actions.go).
func ReportStallForRacer(ctx context.Context, mgr *Manager, req RacerStallReportRequest) (RacerStallReportResult, error) {
	cfg := normalizeRacerConfig(req.Policy)
	if err := ValidateRacerPolicyConfig(cfg); err != nil {
		return RacerStallReportResult{}, err
	}
	taskName := sanitizeName(req.TaskName)
	specGroup := sanitizeName(req.SpeculativeGroup)
	if specGroup == "" && taskName != "" {
		specGroup = "race:" + taskName
	}

	now := req.Now
	if now.IsZero() && mgr != nil && mgr.bucketCtrl != nil {
		now = mgr.bucketCtrl.Now()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	gen := req.Generation
	hasBlockingDissent := req.HasBlockingDissent
	exclude := slices.Clone(req.ExcludePools)
	var activeRaces int
	var primarySnap *TaskRecord
	var quotaReport *QuotaReport
	var bucketCtrl *BucketQuotaController
	var ls *liveSwarm
	guideAllowed := req.GuideAllowed
	modelsExplicit := req.ModelsExplicit

	if mgr != nil {
		bucketCtrl = mgr.bucketCtrl
		var err error
		ls, err = mgr.getLive(req.SwarmID)
		if err != nil {
			return RacerStallReportResult{}, err
		}
		mgr.refreshChildEligibilitySnapshot(ls)
		if err := mgr.lockHydrated(ls); err != nil {
			return RacerStallReportResult{}, err
		}
		primarySnap = ls.aggregate.Task(taskName)
		if primarySnap == nil {
			ls.mu.Unlock()
			return RacerStallReportResult{}, fmt.Errorf("task %q not found", req.TaskName)
		}
		if IsTaskTerminalStatus(primarySnap.Status) || primarySnap.SpeculativeWinner {
			ls.mu.Unlock()
			return RacerStallReportResult{
				Triggered:        false,
				SpeculativeGroup: nonEmpty(primarySnap.SpeculativeGroup, specGroup),
				Decision: RacerPolicyDecision{
					Mode:   cfg.Mode,
					Ruling: "deny",
					Reason: "primary task already settled or terminal",
				},
			}, nil
		}
		if primarySnap.SpeculativeGroup != "" {
			specGroup = primarySnap.SpeculativeGroup
		}
		if gen == 0 {
			gen = primarySnap.Generation
		}
		if !hasBlockingDissent {
			dissentPol := strings.ToLower(strings.TrimSpace(primarySnap.DissentPolicy))
			if dissentPol == "" || dissentPol == "block" || dissentPol == "block_fast" {
				for _, rev := range primarySnap.Reviews {
					if rev.Dissent {
						hasBlockingDissent = true
						break
					}
				}
			}
		}
		activeRaces = countActiveSpeculativeRacesLocked(ls, specGroup)
		for _, t := range ls.aggregate.Tasks() {
			if t == nil || IsTaskTerminalStatus(t.Status) {
				continue
			}
			if (t.Name == taskName || (specGroup != "" && strings.EqualFold(strings.TrimSpace(t.SpeculativeGroup), specGroup))) && t.Assignee != "" && bucketCtrl != nil {
				if mem := ls.aggregate.Member(t.Assignee); mem != nil && mem.ModelEnum != "" {
					if bid := bucketCtrl.BucketForModel(mem.ModelEnum, ""); bid != "" {
						exclude = append(exclude, bid)
					}
				}
			}
		}
		taskSnap := cloneTaskSnapshotForEligibility(primarySnap)
		eligOpts := ls.eligibilityOptionsForTaskLocked(nil, primarySnap)
		eligWork := modelGuideWork(RoleWorker, primarySnap.CostTier, primarySnap.ReadOnly, primarySnap.RequiredAgent, primarySnap.Name, primarySnap.Purpose)
		snap := ls.snapshotLocked()
		ls.mu.Unlock()

		callerGuide := req.GuideAllowed
		guideAllowed = func(enum, label, alias string) bool {
			if callerGuide != nil && !callerGuide(enum, label, alias) {
				return false
			}
			fam := NormalizeProviderFamily(alias)
			if strings.TrimSpace(enum) == "" && strings.TrimSpace(label) == "" {
				if fam == "" {
					return false
				}
				probe := &MemberRecord{Role: RoleWorker, ProviderFamily: fam, ModelFamily: fam}
				return evaluateEligibilityDecision(eligWork, probe, taskSnap, eligOpts).Allowed
			}
			var probe *MemberRecord
			if fam != "" {
				probe = &MemberRecord{Role: RoleWorker, ModelEnum: enum, ModelLabel: label, ProviderFamily: fam, ModelFamily: fam}
			}
			return evaluateEligibilityDecision(eligWork, probe, taskSnap, eligOpts, enum, label, alias).Allowed
		}

		if len(req.Candidates) == 0 && bucketCtrl != nil {
			if models := bucketCtrl.ModelsSnapshot(); len(models) > 0 {
				modelsExplicit = true
				if eligible, _, gErr := guidedCatalogForEligibility(models, eligWork, eligOpts, taskSnap, nil); gErr == nil {
					eligible = applyGuideFilterToModels(eligible, guideAllowed)
					rep := BuildQuotaReport(snap, "", eligible, 0, now)
					quotaReport = &rep
				}
			}
		}
	}

	// Backup pools are selected excluding the primary stalled pool; total healthy pools includes
	// backup healthy pools + 1 when the primary pool itself was healthy/not excluded on non-429.
	backupPlan, err := SelectRacerPools(cfg, RacerPoolSelectRequest{
		Width:          max(1, cmp.Or(req.RequestedWidth, cfg.Width)-1),
		Candidates:     req.Candidates,
		Report:         quotaReport,
		Buckets:        bucketCtrl,
		Exclude:        exclude,
		Now:            now,
		GuideAllowed:   guideAllowed,
		ModelsExplicit: modelsExplicit,
	})
	if err != nil {
		return RacerStallReportResult{}, err
	}

	healthyTotal := len(backupPlan.Assignments) + len(backupPlan.ReserveHealthy)
	if len(exclude) > 0 && !req.RateLimitedNoResume {
		healthyTotal++
	}
	trig, err := ShouldTriggerOnStallRacer(cfg, OnStallTriggerInput{
		SwarmID:             req.SwarmID,
		TaskName:            taskName,
		Generation:          gen,
		HasBlockingDissent:  hasBlockingDissent,
		StalledNoProgress:   req.StalledNoProgress,
		RateLimitedNoResume: req.RateLimitedNoResume,
		ActiveRaces:         activeRaces,
		HealthyPools:        healthyTotal,
		MaxPoolHeadroomPct:  backupPlan.MaxHeadroomPct,
		RequestedWidth:      req.RequestedWidth,
	})
	res := RacerStallReportResult{
		Triggered:        trig.ShouldTrigger,
		TriggerReason:    trig.TriggerReason,
		SpeculativeGroup: specGroup,
		ActiveRaces:      activeRaces,
		Decision:         trig.Decision,
		PoolPlan:         backupPlan,
	}
	if err != nil || !trig.ShouldTrigger {
		return res, err
	}

	wantBackups := min(trig.Decision.BackupCount, len(backupPlan.Assignments))
	if wantBackups <= 0 {
		res.Triggered = false
		return res, nil
	}
	backupPlan.Assignments = backupPlan.Assignments[:wantBackups]
	res.PoolPlan = backupPlan

	existingCount := 1
	if ls != nil && req.SpawnBackups {
		if hErr := mgr.lockHydrated(ls); hErr != nil {
			res.Triggered = false
			return res, fmt.Errorf("hydrate swarm for racer backup spawn: %w", hErr)
		}
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && t.Name != taskName && strings.EqualFold(strings.TrimSpace(t.SpeculativeGroup), specGroup) {
				existingCount++
			}
		}
		ls.mu.Unlock()
	}

	res.Backups = make([]RacerBackupPlan, 0, wantBackups)
	var batchReqs []CreateTaskRequest
	var createdNames []string
	var createdAttempts []string

	for i := 0; i < wantBackups; i++ {
		idx := existingCount + i + 1
		attID := fmt.Sprintf("attempt-%d", idx)
		bTaskName := sanitizeName(fmt.Sprintf("%s_hedge_%d", taskName, idx))
		assign := backupPlan.Assignments[i]
		assign.AttemptID = attID
		backupPlan.Assignments[i] = assign
		res.Backups = append(res.Backups, RacerBackupPlan{
			TaskName:             bTaskName,
			SpeculativeGroup:     specGroup,
			SpeculativeAttemptID: attID,
			Assignment:           assign,
		})
		if mgr != nil && req.SpawnBackups && primarySnap != nil {
			createdNames = append(createdNames, bTaskName)
			createdAttempts = append(createdAttempts, attID)
			batchReqs = append(batchReqs, CreateTaskRequest{
				SwarmID:              req.SwarmID,
				CallerConvID:         req.CallerConvID,
				Name:                 bTaskName,
				Purpose:              fmt.Sprintf("%s [hedged backup %s on pool %s]", primarySnap.Purpose, attID, assign.BucketID),
				AcceptanceCriteria:   primarySnap.AcceptanceCriteria,
				ReproductionSHA256:   primarySnap.ReproductionSHA256,
				AggregationSHA256:    primarySnap.AggregationSHA256,
				CounterexampleSHA256: primarySnap.CounterexampleSHA256,
				Scope:                primarySnap.Scope,
				CostTier:             primarySnap.CostTier,
				RequiredAgent:        primarySnap.RequiredAgent,
				CapabilityTags:       slices.Clone(primarySnap.CapabilityTags),
				OwnedPaths:           slices.Clone(primarySnap.OwnedPaths),
				ReadPaths:            slices.Clone(primarySnap.ReadPaths),
				ReadOnly:             primarySnap.ReadOnly,
				Outputs:              slices.Clone(primarySnap.Outputs),
				FailureOutputs:       slices.Clone(primarySnap.FailureOutputs),
				DependsOn:            slices.Clone(primarySnap.PendingDeps),
				ContextRefs:          slices.Clone(primarySnap.ContextRefs),
				GateDependencies:     slices.Clone(primarySnap.GateDeps),
				Witnesses:            slices.Clone(primarySnap.RequiredWitnesses),
				DissentPolicy:        primarySnap.DissentPolicy,
			})
		}
	}

	if mgr != nil && req.SpawnBackups && len(batchReqs) > 0 {
		created, cErr := mgr.CreateTasksBatch(req.SwarmID, req.CallerConvID, batchReqs)
		if cErr != nil {
			return res, cErr
		}
		if ls != nil {
			if lErr := mgr.lockHydrated(ls); lErr == nil {
				tasks := ls.aggregate.Tasks()
				if p := tasks[taskName]; p != nil {
					if p.SpeculativeGroup == "" {
						p.SpeculativeGroup = specGroup
					}
					if p.SpeculativeAttemptID == "" {
						p.SpeculativeAttemptID = "attempt-1"
					}
					p.UpdatedAt = now
					ls.dirtySet.MarkTask(taskName)
				}
				for i, bn := range createdNames {
					if b := tasks[bn]; b != nil {
						b.SpeculativeGroup = specGroup
						b.SpeculativeAttemptID = createdAttempts[i]
						b.UpdatedAt = now
						ls.dirtySet.MarkTask(bn)
					}
				}
				ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
				ls.dirtySet.MarkMeta()
				_ = ls.flushDirtyLocked()
				ls.mu.Unlock()
			}
			for i, cr := range created {
				if cr != nil {
					cr.SpeculativeGroup = specGroup
					cr.SpeculativeAttemptID = createdAttempts[i]
				}
			}
		}
		res.CreatedTasks = created
	}
	return res, nil
}

// countActiveSpeculativeRacesLocked counts active (non-terminal) distinct SpeculativeGroups,
// excluding excludeGroup if already open for the triggering task.
func countActiveSpeculativeRacesLocked(ls *liveSwarm, excludeGroup string) int {
	if ls == nil {
		return 0
	}
	ex := normalizePoolBucketKey(excludeGroup)
	activeGroups := make(map[string]int)
	for _, t := range ls.aggregate.Tasks() {
		if t == nil || IsTaskTerminalStatus(t.Status) {
			continue
		}
		g := strings.TrimSpace(t.SpeculativeGroup)
		if g == "" || (ex != "" && normalizePoolBucketKey(g) == ex) {
			continue
		}
		activeGroups[normalizePoolBucketKey(g)]++
	}
	count := 0
	for _, n := range activeGroups {
		if n >= 2 {
			count++
		}
	}
	return count
}

// SpeculativeCancellationAction describes a losing speculative attempt cancellation or
// remote cancel action emitted strictly after witness APPROVE verifies the winner.
type SpeculativeCancellationAction struct {
	Kind           string `json:"kind"` // "cancel_task" | "cancel_remote"
	SwarmID        string `json:"swarm_id"`
	Group          string `json:"speculative_group"`
	WinnerTask     string `json:"winner_task"`
	WinnerAttempt  string `json:"winner_attempt_id,omitempty"`
	LoserTask      string `json:"loser_task"`
	LoserAttemptID string `json:"loser_attempt_id,omitempty"`
	MemberName     string `json:"member_name,omitempty"`
	Peer           string `json:"peer,omitempty"`
	Reason         string `json:"reason"`
}

func speculativeGroupSiblingsLocked(ls *liveSwarm, excludeTask, group string, includeTerminal bool) []*TaskRecord {
	want := strings.TrimSpace(group)
	if ls == nil || want == "" {
		return nil
	}
	var matches []*TaskRecord
	for _, t := range ls.aggregate.Tasks() {
		if t == nil || t.Name == excludeTask {
			continue
		}
		if !includeTerminal && IsTaskTerminalStatus(t.Status) {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(t.SpeculativeGroup), want) {
			matches = append(matches, t)
		}
	}
	return matches
}

func hasVerifiedSpeculativeWinnerLocked(ls *liveSwarm, excludeTask, group string) bool {
	for _, t := range speculativeGroupSiblingsLocked(ls, excludeTask, group, true) {
		if t.SpeculativeWinner && t.Status == TaskStatusAccepted {
			return true
		}
	}
	return false
}

func hasSpeculativeSiblingsLocked(ls *liveSwarm, excludeTask, group string) bool {
	return len(speculativeGroupSiblingsLocked(ls, excludeTask, group, false)) > 0
}

func collectSpeculativeLoserNamesLocked(ls *liveSwarm, winnerTask, group string) []string {
	siblings := speculativeGroupSiblingsLocked(ls, winnerTask, group, false)
	if len(siblings) == 0 {
		return nil
	}
	losers := make([]string, 0, len(siblings))
	for _, t := range siblings {
		losers = append(losers, t.Name)
	}
	slices.Sort(losers)
	return losers
}
