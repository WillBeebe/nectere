package memrouting

import (
	"errors"
	"maps"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/memrouting/internal/rules"
)

// ProbeConfig bounds risk-directed curiosity, renewal bursts, and cooldowns.
type ProbeConfig struct {
	MaxDomains         int
	WarmupPerCandidate int
	BudgetWindowTurns  int
	MaxProbesPerWindow int
	BurstSize          int
	CooldownTurns      int
}

// DefaultProbeConfig returns bounded defaults aligned with Memoria curiosity/renewal.
func DefaultProbeConfig() ProbeConfig {
	return ProbeConfig{
		MaxDomains:         8,
		WarmupPerCandidate: 4,
		BudgetWindowTurns:  96,
		MaxProbesPerWindow: 12,
		BurstSize:          4,
		CooldownTurns:      16,
	}
}

func (c ProbeConfig) validate() (ProbeConfig, error) {
	if c == (ProbeConfig{}) {
		c = DefaultProbeConfig()
	}
	if c.MaxDomains < 1 || c.MaxDomains > 16 ||
		c.WarmupPerCandidate < 1 || c.WarmupPerCandidate > 16 ||
		c.BudgetWindowTurns < 1 || c.BudgetWindowTurns > 10000 ||
		c.MaxProbesPerWindow < 0 || c.MaxProbesPerWindow > 64 ||
		c.BurstSize < 1 || c.BurstSize > 16 ||
		c.CooldownTurns < 0 || c.CooldownTurns > 128 {
		return ProbeConfig{}, errors.New("memrouting: invalid curiosity probe configuration")
	}
	return c, nil
}

// ProbeRound is a sealed round-robin/probe ticket emitted before grades are visible.
// Only the owning ProbeScheduler can resolve this ticket.
type ProbeRound struct {
	Turn            int
	Choices         map[string]string
	ProbeDomain     string
	ProbeSource     string
	ProbeReason     string
	BudgetRemaining int
	Weight          int
	owner           *ProbeScheduler
}

type probeArm struct {
	name      string
	seen      int
	hits      int
	lastStamp int
	tail16    uint16
	recentLen uint8
	partial   int
	stage     int
}

func (a *probeArm) recentWins() int {
	return bits.OnesCount16(a.tail16)
}

type probeTopic struct {
	domain     string
	arms       []*probeArm
	lastProbe  int
	debt       int
	burstLeft  int
	burstStart int
	readyTurn  int
}

func (t *probeTopic) leaderIdx() int {
	best := 0
	for i := 1; i < len(t.arms); i++ {
		w, bw := t.arms[i].recentWins(), t.arms[best].recentWins()
		if w > bw || (w == bw && t.arms[i].name < t.arms[best].name) {
			best = i
		}
	}
	return best
}

func (t *probeTopic) stalestAltIdx(lead int) int {
	best := -1
	for i := range t.arms {
		if i == lead {
			continue
		}
		if best < 0 || t.arms[i].lastStamp < t.arms[best].lastStamp ||
			(t.arms[i].lastStamp == t.arms[best].lastStamp && t.arms[i].name < t.arms[best].name) {
			best = i
		}
	}
	return best
}

// ProbeScheduler implements sealed-choice curiosity, budget, and error-debt renewal
// probing across domains without ever exhausting its per-window probe cap.
type ProbeScheduler struct {
	mu               sync.Mutex
	cfg              ProbeConfig
	order            []string
	topics           map[string]*probeTopic
	turn             int
	signal           int
	windowStartTurn  int
	windowProbesUsed int
	trialDomain      string
	trialArm         string
	trialRemaining   int
	pending          *ProbeRound
}

// NewProbeScheduler creates a bounded ProbeScheduler with cfg.
func NewProbeScheduler(cfg ProbeConfig) (*ProbeScheduler, error) {
	valid, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	return &ProbeScheduler{
		cfg:    valid,
		topics: make(map[string]*probeTopic),
	}, nil
}

// RegisterDomain registers domain and its candidate sources before probing begins.
func (p *ProbeScheduler) RegisterDomain(domain string, sources []string) error {
	if !ValidToken(domain) || len(sources) < 2 || len(sources) > 8 {
		return errors.New("memrouting: probe domain requires 2..8 valid sources")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending != nil {
		return errors.New("memrouting: cannot register domain while round pending")
	}
	if p.topics[domain] != nil {
		return errors.New("memrouting: duplicate probe domain")
	}
	if len(p.order) >= p.cfg.MaxDomains {
		return errors.New("memrouting: max probe domains reached")
	}
	seen := make(map[string]bool, len(sources))
	sorted := slices.Clone(sources)
	slices.Sort(sorted)
	arms := make([]*probeArm, 0, len(sorted))
	for _, s := range sorted {
		if !ValidToken(s) || seen[s] {
			return errors.New("memrouting: invalid or duplicate probe source")
		}
		seen[s] = true
		arms = append(arms, &probeArm{name: s, lastStamp: -1})
	}
	p.topics[domain] = &probeTopic{domain: domain, arms: arms, lastProbe: -1}
	p.order = append(p.order, domain)
	slices.Sort(p.order)
	return nil
}

// BudgetRemaining returns remaining forced curiosity probes in the active window.
func (p *ProbeScheduler) BudgetRemaining() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.budgetRemainingLocked()
}

func (p *ProbeScheduler) budgetRemainingLocked() int {
	used := p.windowProbesUsed
	if p.turn-p.windowStartTurn >= p.cfg.BudgetWindowTurns {
		used = 0
	}
	return max(0, p.cfg.MaxProbesPerWindow-used)
}

func (p *ProbeScheduler) maxArmsLocked() int {
	m := 0
	for _, d := range p.order {
		if n := len(p.topics[d].arms); n > m {
			m = n
		}
	}
	return m
}

// OpenProbeRound seals candidate selections across all registered domains and
// at most one risk-directed or renewal curiosity probe within the budget cap.
func (p *ProbeScheduler) OpenProbeRound() (ProbeRound, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending != nil || len(p.order) == 0 {
		return ProbeRound{}, errors.New("memrouting: unavailable or unresolved probe scheduler")
	}
	if p.turn-p.windowStartTurn >= p.cfg.BudgetWindowTurns {
		p.windowStartTurn = p.turn
		p.windowProbesUsed = 0
	}
	budgetLeft := max(0, p.cfg.MaxProbesPerWindow-p.windowProbesUsed)
	choices := make(map[string]string, len(p.order))
	warmupTurns := p.cfg.WarmupPerCandidate * p.maxArmsLocked()

	q := ProbeRound{
		Turn:            p.turn,
		Choices:         choices,
		BudgetRemaining: budgetLeft,
		Weight:          min(2000, max(0, 1000+p.signal)),
		owner:           p,
	}

	if p.turn < warmupTurns {
		for _, dom := range p.order {
			t := p.topics[dom]
			choices[dom] = t.arms[p.turn%len(t.arms)].name
		}
		q.ProbeReason = "warmup"
		cp := q
		cp.Choices = maps.Clone(choices)
		p.pending = &cp
		return q, nil
	}

	leaders := make(map[string]int, len(p.order))
	for _, dom := range p.order {
		t := p.topics[dom]
		lead := t.leaderIdx()
		leaders[dom] = lead
		choices[dom] = t.arms[lead].name
	}

	if budgetLeft == 0 {
		q.ProbeReason = "budget_exhausted"
		cp := q
		cp.Choices = maps.Clone(choices)
		p.pending = &cp
		return q, nil
	}

	// 1. Error-triggered renewal bursts preempt voluntary curiosity trials.
	var burstDom string
	oldestBurst := math.MaxInt
	for _, dom := range p.order {
		t := p.topics[dom]
		if t.burstLeft > 0 && t.burstStart < oldestBurst {
			oldestBurst = t.burstStart
			burstDom = dom
		}
	}
	if burstDom != "" {
		t := p.topics[burstDom]
		alt := t.stalestAltIdx(leaders[burstDom])
		if alt >= 0 {
			p.trialDomain, p.trialArm, p.trialRemaining = "", "", 0
			q.ProbeDomain = burstDom
			q.ProbeSource = t.arms[alt].name
			q.ProbeReason = "renewal_burst"
			choices[burstDom] = q.ProbeSource
			cp := q
			cp.Choices = maps.Clone(choices)
			p.pending = &cp
			return q, nil
		}
	}

	// 2. Continue an active voluntary curiosity trial if valid.
	if p.trialRemaining > 0 && p.trialDomain != "" {
		if t := p.topics[p.trialDomain]; t != nil {
			q.ProbeDomain = p.trialDomain
			q.ProbeSource = p.trialArm
			q.ProbeReason = "curiosity_trial"
			choices[p.trialDomain] = p.trialArm
			cp := q
			cp.Choices = maps.Clone(choices)
			p.pending = &cp
			return q, nil
		}
	}

	// 3. Risk-directed budget probe: rank domains by narrow win gap + challenger staleness.
	bestDom := ""
	bestRisk := -1
	oldestProbe := math.MaxInt
	for _, dom := range p.order {
		t := p.topics[dom]
		if p.turn < t.readyTurn {
			continue
		}
		lead := t.arms[leaders[dom]]
		altIdx := t.stalestAltIdx(leaders[dom])
		if altIdx < 0 {
			continue
		}
		alt := t.arms[altIdx]
		gap := lead.recentWins() - alt.recentWins()
		age := p.turn - alt.lastStamp
		risk := max(0, 16-gap)*100 + min(age, 99)
		if risk > bestRisk || (risk == bestRisk && t.lastProbe < oldestProbe) {
			bestRisk = risk
			oldestProbe = t.lastProbe
			bestDom = dom
		}
	}
	if bestDom != "" {
		t := p.topics[bestDom]
		altIdx := t.stalestAltIdx(leaders[bestDom])
		p.trialDomain = bestDom
		p.trialArm = t.arms[altIdx].name
		p.trialRemaining = min(p.cfg.BurstSize, budgetLeft)
		q.ProbeDomain = bestDom
		q.ProbeSource = p.trialArm
		q.ProbeReason = "risk_probe"
		choices[bestDom] = q.ProbeSource
	} else {
		q.ProbeReason = "cooldown"
	}

	cp := q
	cp.Choices = maps.Clone(choices)
	p.pending = &cp
	return q, nil
}

// ResolveProbe commits verified binary outcomes for the sealed ProbeRound.
// An invalid, stale, foreign, or incomplete grade map fails without modifying state.
func (p *ProbeScheduler) ResolveProbe(q ProbeRound, hits map[string]bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending == nil || q.owner != p || q.Turn != p.pending.Turn ||
		q.ProbeDomain != p.pending.ProbeDomain || q.ProbeSource != p.pending.ProbeSource ||
		!maps.Equal(q.Choices, p.pending.Choices) {
		return errors.New("memrouting: stale, altered, or foreign probe round")
	}
	if len(hits) != len(p.pending.Choices) {
		return errors.New("memrouting: incomplete probe outcome map")
	}
	for dom := range p.pending.Choices {
		if _, ok := hits[dom]; !ok {
			return errors.New("memrouting: missing domain outcome")
		}
	}

	warmupTurns := p.cfg.WarmupPerCandidate * p.maxArmsLocked()
	if p.pending.ProbeDomain != "" {
		p.windowProbesUsed++
	}
	budgetLeft := max(0, p.cfg.MaxProbesPerWindow-p.windowProbesUsed)

	for dom, src := range p.pending.Choices {
		t := p.topics[dom]
		var arm *probeArm
		for _, a := range t.arms {
			if a.name == src {
				arm = a
				break
			}
		}
		if arm == nil {
			continue
		}
		hit := hits[dom]
		arm.seen++
		arm.lastStamp = p.turn
		arm.tail16 <<= 1
		if hit {
			arm.hits++
			arm.tail16 |= 1
			arm.partial++
		}
		if arm.recentLen < RecentWindowWidth {
			arm.recentLen++
		}
		if arm.seen%16 == 0 {
			nextSt, err := rules.NextStage(uint64(arm.stage), uint64(arm.recentWins()))
			if err == nil {
				if nextSt == 2 && arm.stage != 2 {
					p.signal = min(1000, max(-1000, p.signal+100))
				}
				arm.stage = int(nextSt)
			}
			arm.partial = 0
		}

		isProbe := dom == p.pending.ProbeDomain
		if isProbe {
			t.lastProbe = p.turn
		}
		if isProbe && dom == p.trialDomain && src == p.trialArm && p.trialRemaining > 0 {
			p.trialRemaining--
			promoted := t.arms[t.leaderIdx()].name == src
			keep, err := rules.ContinueTrial(hit, promoted, uint64(min(p.trialRemaining, budgetLeft)))
			if err != nil || !keep {
				p.trialDomain, p.trialArm, p.trialRemaining = "", "", 0
			}
		}

		if p.turn >= warmupTurns {
			if t.burstLeft > 0 {
				if isProbe {
					t.burstLeft--
					if t.burstLeft == 0 {
						t.readyTurn = p.turn + p.cfg.CooldownTurns + 1
						t.burstStart = 0
					}
				}
			} else if !isProbe && p.turn >= t.readyTurn {
				if hit {
					t.debt = max(0, t.debt-2)
				} else {
					t.debt = min(32, t.debt+3)
				}
				restart, err := rules.RestartProbe(uint64(t.debt), uint64(budgetLeft))
				if err == nil && restart {
					t.debt = 0
					t.burstLeft = p.cfg.BurstSize
					t.burstStart = p.turn + 1
				}
			}
		}
	}

	p.turn++
	p.pending = nil
	return nil
}
