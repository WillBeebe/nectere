package modeltaper

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

const (
	// MinimumSamples is the minimum completed trial observations in one
	// (profile, state) bucket before suggesting a rule change.
	MinimumSamples = 12
	// MinimumKVSamples is the minimum warm KV-cache observations for one
	// directional model pair before codifying a pair_kv rule.
	MinimumKVSamples = 3
	// MinimumKVMixedSamples is the minimum count when observations disagree.
	MinimumKVMixedSamples = 5
	// MaxParamDeltaPerCycle bounds single-cycle scalar adjustments.
	MaxParamDeltaPerCycle = 5
)

// Replay summarizes historical taper observations against a candidate catalog.
type Replay struct {
	SuggestedAction *string `json:"suggested_action,omitempty"`
	SuggestedReason string  `json:"suggested_reason,omitempty"`
	Profile         string  `json:"profile"`
	Revision        string  `json:"revision"`
	State           State   `json:"state"`
	OriginalAction  string  `json:"original_action"`
	Candidate       Advice  `json:"candidate"`
	Accepted        int     `json:"accepted"`
	Gen1Accepted    int     `json:"gen1_accepted"`
	Rejected        int     `json:"rejected"`
	Excluded        int     `json:"excluded"`
	CachePreserved  int     `json:"cache_preserved"`
	CacheBusted     int     `json:"cache_busted"`
	Escalations     int     `json:"escalations"`
	Dissents        int     `json:"dissents"`
	TotalCostUSD    float64 `json:"total_cost_usd,omitempty"`
	TotalSavedUSD   float64 `json:"total_saved_usd,omitempty"`
	CostValidN      int     `json:"cost_valid_n,omitempty"`
	SavingsValidN   int     `json:"savings_valid_n,omitempty"`
}

// SwitchReplay summarizes separated trial switch observations without
// duplicating trial-level outcome or cost accounting.
type SwitchReplay struct {
	Profile        string  `json:"profile"`
	Direction      string  `json:"direction"`
	SwitchKind     string  `json:"switch_kind"`
	Action         string  `json:"action"`
	Pair           string  `json:"pair,omitempty"`
	Category       string  `json:"category"`
	CacheState     string  `json:"cache_state"`
	Count          int     `json:"count"`
	CachePreserved int     `json:"cache_preserved"`
	CacheBusted    int     `json:"cache_busted"`
	TotalCostUSD   float64 `json:"total_cost_usd,omitempty"`
	TotalSavedUSD  float64 `json:"total_saved_usd,omitempty"`
}

// PairReplay summarizes warm KV-cache survival counts for one directional pair.
type PairReplay struct {
	SuggestedStatus *KVStatus `json:"suggested_status,omitempty"`
	SuggestedReason string    `json:"suggested_reason,omitempty"`
	Profile         string    `json:"profile"`
	Pair            string    `json:"pair"`
	CurrentStatus   KVStatus  `json:"current_status"`
	Preserved       int       `json:"preserved"`
	Busted          int       `json:"busted"`
}

// ParamSuggestion proposes one bounded parameter tweak for a taper profile.
type ParamSuggestion struct {
	Profile string `json:"profile"`
	Key     string `json:"key"`
	OldVal  int    `json:"old_val"`
	NewVal  int    `json:"new_val"`
	Reason  string `json:"reason"`
	Samples int    `json:"samples"`
}

// ProposalSet aggregates deterministic, bounded updates across a catalog.
type ProposalSet struct {
	Rules  []Replay          `json:"rules,omitempty"`
	Pairs  []PairReplay      `json:"pairs,omitempty"`
	Params []ParamSuggestion `json:"params,omitempty"`
}

// HasChanges reports whether any rule, pair, or parameter update is suggested.
func (ps ProposalSet) HasChanges() bool {
	return len(ps.Rules) > 0 || len(ps.Pairs) > 0 || len(ps.Params) > 0
}

// ReplayDir loads signed receipts from root and replays them against c.
func (c *Catalog) ReplayDir(root, pin string) ([]Replay, []PairReplay, error) {
	var obs []Observation
	if err := WalkEvidence(root, pin, func(o Observation) error {
		obs = append(obs, o)
		return nil
	}); err != nil {
		return nil, nil, err
	}
	return c.ReplayObservations(obs), c.ReplayPairs(obs), nil
}

// PartitionObservations separates mixed observations into task-level outcomes
// (including legacy combined receipts), switch events, and pure KV probes.
func PartitionObservations(obs []Observation) (taskOutcomes, switches, kvProbes []Observation) {
	for _, o := range obs {
		switch {
		case o.ObservationKind == ObservationKindSwitch:
			switches = append(switches, o)
		case o.ObservationKind == ObservationKindKV || o.Outcome == ObservationKindKV:
			kvProbes = append(kvProbes, o)
		default:
			taskOutcomes = append(taskOutcomes, o)
		}
	}
	return taskOutcomes, switches, kvProbes
}

// ReplayObservations aggregates task-outcome obs against c without mutating c.
func (c *Catalog) ReplayObservations(obs []Observation) []Replay {
	return c.ReplayObservationsWithMin(obs, MinimumSamples)
}

// ReplaySwitches aggregates separated switch observations by profile,
// direction, switch_kind, action, pair, category, and cache_state.
func (c *Catalog) ReplaySwitches(obs []Observation) []SwitchReplay {
	type key struct {
		profile, dir, switchKind, action, pair, cat, cacheState string
	}
	rows := make(map[key]*SwitchReplay)
	var keys []key
	for _, o := range obs {
		if o.ObservationKind != ObservationKindSwitch {
			continue
		}
		dir := o.State.Direction
		if dir == "" {
			dir = "unknown"
		}
		k := key{
			profile:    o.Profile,
			dir:        dir,
			switchKind: o.SwitchKind,
			action:     o.Action,
			pair:       o.Pair,
			cat:        o.State.Category,
			cacheState: o.State.CacheState,
		}
		r := rows[k]
		if r == nil {
			r = &SwitchReplay{
				Profile:    k.profile,
				Direction:  k.dir,
				SwitchKind: k.switchKind,
				Action:     k.action,
				Pair:       k.pair,
				Category:   k.cat,
				CacheState: k.cacheState,
			}
			rows[k] = r
			keys = append(keys, k)
		}
		r.Count++
		if o.CachePreserved != nil {
			if *o.CachePreserved {
				r.CachePreserved++
			} else {
				r.CacheBusted++
			}
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.profile != b.profile {
			return a.profile < b.profile
		}
		if a.dir != b.dir {
			return a.dir < b.dir
		}
		if a.switchKind != b.switchKind {
			return a.switchKind < b.switchKind
		}
		if a.action != b.action {
			return a.action < b.action
		}
		if a.pair != b.pair {
			return a.pair < b.pair
		}
		if a.cat != b.cat {
			return a.cat < b.cat
		}
		return a.cacheState < b.cacheState
	})
	out := make([]SwitchReplay, 0, len(keys))
	for _, k := range keys {
		out = append(out, *rows[k])
	}
	return out
}

// ReplayObservationsWithMin aggregates task-outcome obs using minSamples as the threshold.
func (c *Catalog) ReplayObservationsWithMin(obs []Observation, minSamples int) []Replay {
	if minSamples <= 0 {
		minSamples = MinimumSamples
	}
	type key struct {
		profile, revision, action string
		state                     State
	}
	rows := make(map[key]*Replay)
	var ordered []*Replay
	for _, o := range obs {
		if o.Outcome == ObservationKindKV || o.ObservationKind == ObservationKindKV ||
			o.ObservationKind == ObservationKindSwitch || !o.State.Valid() {
			continue
		}
		k := key{o.Profile, o.Revision, o.Action, o.State}
		r := rows[k]
		if r == nil {
			cand := c.Evaluate(o.Profile, o.State)
			r = &Replay{
				Profile:        o.Profile,
				Revision:       o.Revision,
				State:          o.State,
				OriginalAction: o.Action,
				Candidate:      cand,
			}
			rows[k] = r
			ordered = append(ordered, r)
		}
		if o.CachePreserved != nil {
			if *o.CachePreserved {
				r.CachePreserved++
			} else {
				r.CacheBusted++
			}
		}
		r.Escalations += o.EscalationCount
		r.Dissents += o.DissentCount
		if o.CostValid {
			r.CostValidN++
			r.TotalCostUSD += o.CostUSD
		}
		if o.SavingsValid {
			r.SavingsValidN++
			r.TotalSavedUSD += o.SavedUSD
		}
		switch {
		case !o.Completed:
			r.Excluded++
		case o.Outcome == "accept" || o.Accepted:
			r.Accepted++
			if o.Gen1Accepted {
				r.Gen1Accepted++
			}
		case o.Outcome == "reject":
			r.Rejected++
		default:
			r.Excluded++
		}
	}

	out := make([]Replay, 0, len(rows))
	for _, r := range ordered {
		n := r.Accepted + r.Rejected
		// Never mutate the shared fallback, never block upward escalations, and
		// never extrapolate across different revisions or actions.
		if n >= minSamples && r.Profile != "default" && r.Candidate.Model == r.Profile &&
			(r.Revision == "" || r.Candidate.Digest == r.Revision) &&
			r.State.Direction == "down" && r.Candidate.Action == r.OriginalAction {
			gen1Rate := float64(r.Gen1Accepted) / float64(n)
			accRate := float64(r.Accepted) / float64(n)
			cacheN := r.CachePreserved + r.CacheBusted
			next := ""
			reason := ""
			switch {
			case (r.OriginalAction == policy.ActionStep || r.OriginalAction == policy.ActionSingleJump) &&
				(gen1Rate < 0.80 || accRate < 0.82):
				next = policy.ActionKeep
				reason = fmt.Sprintf("Learned guardrail: gen1 acceptance %.0f%% (%d/%d) below 80%% floor; keep current rung.", gen1Rate*100, r.Gen1Accepted, n)
			case r.OriginalAction == policy.ActionStep && r.State.CacheState == "warm" &&
				cacheN >= MinimumKVSamples && r.CacheBusted*5 >= cacheN*4:
				next = policy.ActionSingleJump
				reason = fmt.Sprintf("Learned KV bust: %d/%d warm step-downs busted cache; prefer single jump to avoid staircase rewrites.", r.CacheBusted, cacheN)
			case r.OriginalAction == policy.ActionKeep && r.State.CacheState == "warm" &&
				accRate >= 0.90 && cacheN >= MinimumKVMixedSamples && r.CachePreserved*20 >= cacheN*17:
				next = policy.ActionPreserveKV
				reason = fmt.Sprintf("Learned KV reuse: %d/%d warm switches preserved cache with %.0f%% acceptance.", r.CachePreserved, cacheN, accRate*100)
			}
			if next != "" && next != r.OriginalAction {
				r.SuggestedAction = &next
				r.SuggestedReason = reason
			}
		}
		out = append(out, *r)
	}
	return out
}

// ReplayPairs aggregates warm KV-cache survival counts per directional model pair.
func (c *Catalog) ReplayPairs(obs []Observation) []PairReplay {
	return c.ReplayPairsWithMin(obs, MinimumKVSamples)
}

// ReplayPairsWithMin aggregates warm KV-cache observations using minConsistent.
func (c *Catalog) ReplayPairsWithMin(obs []Observation, minConsistent int) []PairReplay {
	if minConsistent <= 0 {
		minConsistent = MinimumKVSamples
	}
	type key struct{ profile, pair string }
	rows := make(map[key]*PairReplay)
	var keys []key
	for _, o := range obs {
		if o.CachePreserved == nil || o.Pair == "" || o.State.CacheState == "cold" {
			continue
		}
		if !policy.ValidPair(o.Pair) {
			continue
		}
		prof := o.Profile
		if prof == "" || !policy.ValidID(prof) {
			from, _, _ := strings.Cut(o.Pair, "->")
			prof = c.Match(from)
		}
		k := key{prof, o.Pair}
		r := rows[k]
		if r == nil {
			from, to, _ := strings.Cut(o.Pair, "->")
			cur, _, _ := c.PairKV(from, to)
			r = &PairReplay{Profile: prof, Pair: o.Pair, CurrentStatus: cur}
			rows[k] = r
			keys = append(keys, k)
		}
		if *o.CachePreserved {
			r.Preserved++
		} else {
			r.Busted++
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].profile != keys[j].profile {
			return keys[i].profile < keys[j].profile
		}
		return keys[i].pair < keys[j].pair
	})
	out := make([]PairReplay, 0, len(keys))
	for _, k := range keys {
		r := rows[k]
		n := r.Preserved + r.Busted
		var want KVStatus
		if n >= minConsistent && r.Busted == 0 {
			want = policy.KVPreserve
		} else if n >= minConsistent && r.Preserved == 0 {
			want = policy.KVBust
		} else if n >= max(minConsistent, MinimumKVMixedSamples) {
			if r.Preserved*20 >= n*17 {
				want = policy.KVPreserve
			} else if r.Busted*20 >= n*17 {
				want = policy.KVBust
			}
		}
		if want != "" && want != r.CurrentStatus && r.Profile != "default" {
			w := want
			r.SuggestedStatus = &w
			r.SuggestedReason = fmt.Sprintf("Learned from %d warm observations (%d preserved, %d busted).", n, r.Preserved, r.Busted)
		}
		out = append(out, *r)
	}
	return out
}

// SuggestParams derives bounded scalar parameter adjustments (clamped to
// +/- MaxParamDeltaPerCycle) from aggregated replay rows.
func (c *Catalog) SuggestParams(rows []Replay, minSamples int) []ParamSuggestion {
	if minSamples <= 0 {
		minSamples = MinimumSamples
	}
	type agg struct {
		n, accepted, gen1, escalated, busted int
	}
	byProf := make(map[string]*agg)
	for _, r := range rows {
		if r.Profile == "default" || r.State.Direction != "down" {
			continue
		}
		n := r.Accepted + r.Rejected
		if n == 0 {
			continue
		}
		a := byProf[r.Profile]
		if a == nil {
			a = &agg{}
			byProf[r.Profile] = a
		}
		a.n += n
		a.accepted += r.Accepted
		a.gen1 += r.Gen1Accepted
		a.escalated += r.Escalations
		a.busted += r.CacheBusted
	}
	ids := make([]string, 0, len(byProf))
	for id := range byProf {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out []ParamSuggestion
	for _, id := range ids {
		a := byProf[id]
		if a.n < minSamples {
			continue
		}
		t, ok := c.Get(id)
		if !ok {
			continue
		}
		escRate := float64(a.escalated) / float64(a.n)
		gen1Rate := float64(a.gen1) / float64(a.n)
		// If frequent ping-pong escalations or gen1 drops occur, tighten confidence
		// and break-even margin by one bounded step.
		if escRate >= 0.25 || gen1Rate < 0.85 {
			if next := clampParamStep(t.Params.MinConfThinking, t.Params.MinConfThinking+3, 55, 90); next != t.Params.MinConfThinking {
				out = append(out, ParamSuggestion{
					Profile: id, Key: "min_conf_thinking", OldVal: t.Params.MinConfThinking, NewVal: next,
					Reason:  fmt.Sprintf("Tighten thinking taper gate (esc=%.0f%% gen1=%.0f%% n=%d).", escRate*100, gen1Rate*100, a.n),
					Samples: a.n,
				})
			}
			if next := clampParamStep(t.Params.MinConfModel, t.Params.MinConfModel+3, 60, 92); next != t.Params.MinConfModel {
				out = append(out, ParamSuggestion{
					Profile: id, Key: "min_conf_model", OldVal: t.Params.MinConfModel, NewVal: next,
					Reason:  fmt.Sprintf("Tighten model taper gate (esc=%.0f%% gen1=%.0f%% n=%d).", escRate*100, gen1Rate*100, a.n),
					Samples: a.n,
				})
			}
			if a.busted*2 >= a.n {
				if next := clampParamStep(t.Params.CacheMarginPct, t.Params.CacheMarginPct+5, 105, 200); next != t.Params.CacheMarginPct {
					out = append(out, ParamSuggestion{
						Profile: id, Key: "cache_margin_pct", OldVal: t.Params.CacheMarginPct, NewVal: next,
						Reason:  fmt.Sprintf("Raise KV break-even margin after %d/%d warm busts.", a.busted, a.n),
						Samples: a.n,
					})
				}
			}
		} else if a.n >= minSamples*2 && gen1Rate >= 0.95 && escRate <= 0.05 {
			// Very clean record: gently relax overly strict thinking confidence toward default.
			if next := clampParamStep(t.Params.MinConfThinking, t.Params.MinConfThinking-2, 60, 90); next != t.Params.MinConfThinking && t.Params.MinConfThinking > 68 {
				out = append(out, ParamSuggestion{
					Profile: id, Key: "min_conf_thinking", OldVal: t.Params.MinConfThinking, NewVal: next,
					Reason:  fmt.Sprintf("Relax thinking taper gate slightly (gen1=%.0f%% esc=%.0f%% n=%d).", gen1Rate*100, escRate*100, a.n),
					Samples: a.n,
				})
			}
		}
	}
	return out
}

func clampParamStep(oldVal, target, lo, hi int) int {
	delta := target - oldVal
	if delta > MaxParamDeltaPerCycle {
		delta = MaxParamDeltaPerCycle
	} else if delta < -MaxParamDeltaPerCycle {
		delta = -MaxParamDeltaPerCycle
	}
	v := oldVal + delta
	if v < lo {
		v = lo
	}
	if v > hi {
		v = hi
	}
	return v
}

// Propose computes all actionable, bounded updates for obs against c.
func (c *Catalog) Propose(obs []Observation, minSamples, minKVSamples int) ProposalSet {
	rows := c.ReplayObservationsWithMin(obs, minSamples)
	pairs := c.ReplayPairsWithMin(obs, minKVSamples)
	var ps ProposalSet
	for _, r := range rows {
		if r.SuggestedAction != nil {
			ps.Rules = append(ps.Rules, r)
		}
	}
	for _, p := range pairs {
		if p.SuggestedStatus != nil {
			ps.Pairs = append(ps.Pairs, p)
		}
	}
	ps.Params = c.SuggestParams(rows, minSamples)
	return ps
}

// BuildOverlay applies ps on top of c (and any existing overlay bundle),
// re-renders canonical Fari 2 source for each modified profile, validates every
// safety invariant via Bundle.Index(), and returns the overlay bundle plus the
// sorted list of changed profile IDs.
func (c *Catalog) BuildOverlay(existing *policy.Bundle, ps ProposalSet) (policy.Bundle, []string, error) {
	overlay := policy.Bundle{Schema: policy.Schema, Tapers: map[string]policy.Taper{}}
	if existing != nil {
		overlay = CloneBundle(*existing)
		if overlay.Schema == "" {
			overlay.Schema = policy.Schema
		}
		if overlay.Tapers == nil {
			overlay.Tapers = map[string]policy.Taper{}
		}
	}
	if !ps.HasChanges() {
		return overlay, nil, nil
	}

	type draft struct {
		base    policy.Taper
		exact   map[string]policy.Rule
		pairs   map[string]policy.PairRule
		params  policy.Params
		comment string
		changed bool
	}
	drafts := make(map[string]*draft)
	getDraft := func(id string) (*draft, error) {
		if id == "default" || !policy.ValidID(id) {
			return nil, fmt.Errorf("cannot modify protected or invalid taper profile %q", id)
		}
		if d, ok := drafts[id]; ok {
			return d, nil
		}
		base, ok := c.Get(id)
		if !ok {
			return nil, fmt.Errorf("unknown taper profile %q", id)
		}
		pairs := maps.Clone(base.Pairs)
		if pairs == nil {
			pairs = map[string]policy.PairRule{}
		}
		d := &draft{
			base:    base,
			exact:   base.ExpandRules(),
			pairs:   pairs,
			params:  base.Params,
			comment: extractHeaderComment(base.Source),
		}
		drafts[id] = d
		return d, nil
	}

	for _, r := range ps.Rules {
		if r.SuggestedAction == nil {
			continue
		}
		if r.State.Direction == "up" {
			return policy.Bundle{}, nil, fmt.Errorf("refusing to mutate upward escalation rule on %s", r.Profile)
		}
		d, err := getDraft(r.Profile)
		if err != nil {
			return policy.Bundle{}, nil, err
		}
		nr := policy.Rule{Action: *r.SuggestedAction, Reason: sanitizeSingleLine(r.SuggestedReason)}
		if !nr.Valid() {
			return policy.Bundle{}, nil, fmt.Errorf("invalid suggested rule for %s %s", r.Profile, r.State.Key())
		}
		if d.exact[r.State.Key()] != nr {
			d.exact[r.State.Key()] = nr
			d.changed = true
		}
	}

	for _, p := range ps.Pairs {
		if p.SuggestedStatus == nil {
			continue
		}
		d, err := getDraft(p.Profile)
		if err != nil {
			return policy.Bundle{}, nil, err
		}
		pr := policy.PairRule{Status: *p.SuggestedStatus, Reason: sanitizeSingleLine(p.SuggestedReason)}
		if !policy.ValidPair(p.Pair) || !pr.Valid() {
			return policy.Bundle{}, nil, fmt.Errorf("invalid suggested pair rule %s on %s", p.Pair, p.Profile)
		}
		if d.pairs[p.Pair] != pr {
			d.pairs[p.Pair] = pr
			d.changed = true
		}
	}

	for _, pm := range ps.Params {
		d, err := getDraft(pm.Profile)
		if err != nil {
			return policy.Bundle{}, nil, err
		}
		switch pm.Key {
		case "min_conf_thinking":
			v := clampParamStep(d.params.MinConfThinking, pm.NewVal, 50, 99)
			if v != d.params.MinConfThinking {
				d.params.MinConfThinking = v
				d.changed = true
			}
		case "min_conf_model":
			v := clampParamStep(d.params.MinConfModel, pm.NewVal, 50, 99)
			if v != d.params.MinConfModel {
				d.params.MinConfModel = v
				d.changed = true
			}
		case "min_conf_escalate":
			v := clampParamStep(d.params.MinConfEscalate, pm.NewVal, 50, 99)
			if v != d.params.MinConfEscalate {
				d.params.MinConfEscalate = v
				d.changed = true
			}
		case "cache_margin_pct":
			v := clampParamStep(d.params.CacheMarginPct, pm.NewVal, 100, 300)
			if v != d.params.CacheMarginPct {
				d.params.CacheMarginPct = v
				d.changed = true
			}
		default:
			return policy.Bundle{}, nil, fmt.Errorf("unsupported automated param %q", pm.Key)
		}
	}

	var changedIDs []string
	for id, d := range drafts {
		if !d.changed {
			continue
		}
		compact := policy.CompactRules(d.exact)
		src, err := policy.RenderFari(d.comment, d.params, compact, d.pairs)
		if err != nil {
			return policy.Bundle{}, nil, fmt.Errorf("render %s.fari: %w", id, err)
		}
		aliases := slices.Clone(d.base.Aliases)
		sort.Strings(aliases)
		var outPairs map[string]policy.PairRule
		if len(d.pairs) > 0 {
			outPairs = d.pairs
		}
		overlay.Tapers[id] = policy.Taper{
			Aliases: aliases,
			Digest:  policy.Digest(src),
			Source:  src,
			Rules:   compact,
			Pairs:   outPairs,
			Params:  d.params,
		}
		changedIDs = append(changedIDs, id)
	}
	sort.Strings(changedIDs)
	if len(changedIDs) == 0 {
		return overlay, nil, nil
	}
	if _, err := overlay.Index(); err != nil {
		return policy.Bundle{}, nil, fmt.Errorf("validate overlay bundle: %w", err)
	}
	return overlay, changedIDs, nil
}

func extractHeaderComment(src string) string {
	var lines []string
	for i, raw := range strings.Split(src, "\n") {
		if i == 0 && strings.TrimSpace(raw) == "fari 2" {
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "#") {
			lines = append(lines, strings.TrimSpace(strings.TrimPrefix(trimmed, "#")))
			continue
		}
		if trimmed == "" {
			break
		}
		break
	}
	return strings.Join(lines, "\n")
}

func sanitizeSingleLine(s string) string {
	s = strings.NewReplacer("\r", " ", "\n", " ", "\x00", "").Replace(strings.TrimSpace(s))
	if s == "" {
		return "Updated from verified observations."
	}
	if len(s) > 500 {
		s = strings.TrimSpace(s[:500])
	}
	return s
}
