package release

import (
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"
)

// RolloutAction specifies the action recommended by RolloutController.Evaluate.
type RolloutAction string

const (
	ActionNoop           RolloutAction = "noop"
	ActionFreeze         RolloutAction = "freeze"
	ActionWaitQuorum     RolloutAction = "wait_quorum"
	ActionWaitCohort     RolloutAction = "wait_cohort"
	ActionDeferBusy      RolloutAction = "defer_busy"
	ActionDrain          RolloutAction = "drain"
	ActionWaitDrain      RolloutAction = "wait_drain"
	ActionRequeueAndSwap RolloutAction = "requeue_and_swap"
	ActionSwapNow        RolloutAction = "swap_now"
)

// PeerStatus describes a remote peer's rollout and liveness state.
type PeerStatus struct {
	HostLabel      string   `json:"host_label"`
	Role           string   `json:"role,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	Online         bool     `json:"online"`
	Draining       bool     `json:"draining,omitempty"`
	CurrentVersion string   `json:"current_version,omitempty"`
	RollbackCount  int      `json:"rollback_count,omitempty"`
	ActiveTasks    int      `json:"active_tasks,omitempty"`
}

// LocalWorkState captures the local host's identity, workload, and drain progress.
type LocalWorkState struct {
	HostLabel      string        `json:"host_label"`
	Role           string        `json:"role,omitempty"`
	Tags           []string      `json:"tags,omitempty"`
	CurrentVersion string        `json:"current_version,omitempty"`
	RollbackCount  int           `json:"rollback_count,omitempty"`
	ActiveTasks    int           `json:"active_tasks,omitempty"`
	IdleDuration   time.Duration `json:"idle_duration,omitempty"`
	DrainingSince  time.Time     `json:"draining_since,omitempty"`
}

// SoakWindow represents the current rollout wave's soak timing gate.
type SoakWindow struct {
	WaveIndex int           `json:"wave_index"`
	WavePct   int           `json:"wave_pct"`
	StartedAt time.Time     `json:"started_at"`
	Duration  time.Duration `json:"duration"`
}

// Elapsed returns the elapsed duration since StartedAt (clamped >= 0).
func (w SoakWindow) Elapsed(now time.Time) time.Duration {
	if w.StartedAt.IsZero() {
		return 0
	}
	d := now.Sub(w.StartedAt)
	if d < 0 {
		return 0
	}
	return d
}

// Remaining returns the remaining soak duration before the next wave opens.
func (w SoakWindow) Remaining(now time.Time) time.Duration {
	if w.Duration <= 0 {
		return 0
	}
	if w.StartedAt.IsZero() {
		return w.Duration
	}
	rem := w.Duration - w.Elapsed(now)
	if rem < 0 {
		return 0
	}
	return rem
}

// Satisfied returns true once the soak window duration has elapsed.
func (w SoakWindow) Satisfied(now time.Time) bool {
	if w.Duration <= 0 {
		return true
	}
	if w.StartedAt.IsZero() {
		return false
	}
	return now.Sub(w.StartedAt) >= w.Duration
}

// RolloutState snapshots the RolloutController's internal wave and freeze state.
type RolloutState struct {
	TargetVersion    string        `json:"target_version"`
	Policy           RolloutPolicy `json:"policy"`
	WaveIndex        int           `json:"wave_index"`
	WaveStartedAt    time.Time     `json:"wave_started_at,omitempty"`
	RolloutStartedAt time.Time     `json:"rollout_started_at,omitempty"`
	Frozen           bool          `json:"frozen"`
	FreezeReason     string        `json:"freeze_reason,omitempty"`
	FrozenAt         time.Time     `json:"frozen_at,omitempty"`
}

// RolloutDecision describes the evaluated cohort, quorum, soak, and upgrade action.
type RolloutDecision struct {
	Action            RolloutAction `json:"action"`
	TargetVersion     string        `json:"target_version,omitempty"`
	WaveIndex         int           `json:"wave_index"`
	WavePct           int           `json:"wave_pct"`
	CohortBucket      int           `json:"cohort_bucket"`
	IsCanary          bool          `json:"is_canary"`
	QuorumMet         bool          `json:"quorum_met"`
	OnlineNonDraining int           `json:"online_non_draining"`
	FleetTotal        int           `json:"fleet_total"`
	Frozen            bool          `json:"frozen"`
	FreezeReason      string        `json:"freeze_reason,omitempty"`
	SoakRemaining     time.Duration `json:"soak_remaining,omitempty"`
	DrainTimeout      time.Duration `json:"drain_timeout,omitempty"`
	DrainRemaining    time.Duration `json:"drain_remaining,omitempty"`
	Mode              string        `json:"mode,omitempty"`
	Reason            string        `json:"reason,omitempty"`
}

// RolloutControllerConfig configures a RolloutController.
type RolloutControllerConfig struct {
	TargetVersion   string
	Policy          RolloutPolicy
	DefaultWaves    []int
	AllowStandalone bool
	MinIdleDuration time.Duration
	Now             func() time.Time
}

// RolloutController coordinates staggered canary/wave rollouts with SoakWindow
// gating, >=50% online non-draining fleet quorum checks, automatic freeze on
// any peer RollbackCount > 0, and graceful/opportunistic/fast drain modes.
type RolloutController struct {
	mu              sync.Mutex
	allowStandalone bool
	minIdle         time.Duration
	defaultWaves    []int
	nowFn           func() time.Time
	state           RolloutState
}

// NewRolloutController constructs a RolloutController from cfg.
func NewRolloutController(cfg RolloutControllerConfig) (*RolloutController, error) {
	policy := cfg.Policy.Clone()
	policy.ApplyDefaults()
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	target := strings.TrimSpace(cfg.TargetVersion)
	if target != "" {
		if err := ValidateVersion(target); err != nil {
			return nil, err
		}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	var defWaves []int
	if len(cfg.DefaultWaves) > 0 {
		defWaves = append([]int(nil), cfg.DefaultWaves...)
	}
	now := nowFn().UTC()
	var waveStart, rolloutStart time.Time
	if target != "" {
		waveStart = now
		rolloutStart = now
	}
	return &RolloutController{
		allowStandalone: cfg.AllowStandalone,
		minIdle:         cfg.MinIdleDuration,
		defaultWaves:    defWaves,
		nowFn:           nowFn,
		state: RolloutState{
			TargetVersion:    target,
			Policy:           policy,
			WaveIndex:        0,
			WaveStartedAt:    waveStart,
			RolloutStartedAt: rolloutStart,
		},
	}, nil
}

// ComputeCohortBucket deterministically assigns a host to a [0, 99] cohort bucket.
// Hosts with role == "edge" or tag "canary" join the canary cohort (bucket 0, isCanary=true);
// all other hosts use fnv32a(hostLabel) % 100.
func ComputeCohortBucket(hostLabel, role string, tags []string) (bucket int, isCanary bool) {
	if strings.EqualFold(strings.TrimSpace(role), "edge") || hasStringCI(tags, "canary") {
		return 0, true
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(strings.TrimSpace(hostLabel)))
	return int(h.Sum32() % 100), false
}

// EvaluateFleetQuorum checks whether >= ceil(50%) of known fleet peers are
// online and not draining.
func EvaluateFleetQuorum(fleet []PeerStatus, allowStandalone bool) (onlineNonDraining, total int, met bool) {
	total = len(fleet)
	if total == 0 {
		return 0, 0, allowStandalone
	}
	for _, p := range fleet {
		if p.Online && !p.Draining {
			onlineNonDraining++
		}
	}
	return onlineNonDraining, total, onlineNonDraining*2 >= total
}

// SetTarget sets or updates the rollout target version and policy.
// Changing to a new target version resets wave progression and clears prior freeze state.
func (c *RolloutController) SetTarget(targetVersion string, policy RolloutPolicy) error {
	target := strings.TrimSpace(targetVersion)
	if target != "" {
		if err := ValidateVersion(target); err != nil {
			return err
		}
	}
	p := policy.Clone()
	p.ApplyDefaults()
	if err := p.Validate(); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.nowFn().UTC()
	if target != c.state.TargetVersion {
		c.state.TargetVersion = target
		c.state.WaveIndex = 0
		c.state.Frozen = false
		c.state.FreezeReason = ""
		c.state.FrozenAt = time.Time{}
		if target != "" {
			c.state.WaveStartedAt = now
			c.state.RolloutStartedAt = now
		} else {
			c.state.WaveStartedAt = time.Time{}
			c.state.RolloutStartedAt = time.Time{}
		}
	}
	c.state.Policy = p
	return nil
}

// Unfreeze clears an active rollout freeze so wave evaluation can resume.
func (c *RolloutController) Unfreeze(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.Frozen = false
	c.state.FreezeReason = ""
	c.state.FrozenAt = time.Time{}
	if c.state.WaveStartedAt.IsZero() && c.state.TargetVersion != "" {
		c.state.WaveStartedAt = c.nowFn().UTC()
	}
	_ = reason
}

// State returns a snapshot of the RolloutController state.
func (c *RolloutController) State() RolloutState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.state
	out.Policy = c.state.Policy.Clone()
	return out
}

// Evaluate computes the rollout decision for local given the current fleet snapshot.
func (c *RolloutController) Evaluate(local LocalWorkState, fleet []PeerStatus) RolloutDecision {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn().UTC()
	bucket, isCanary := ComputeCohortBucket(local.HostLabel, local.Role, local.Tags)
	onlineNonDraining, fleetTotal, quorumMet := EvaluateFleetQuorum(fleet, c.allowStandalone)
	waves := c.effectiveWavesLocked()
	if c.state.WaveIndex >= len(waves) {
		c.state.WaveIndex = len(waves) - 1
	}
	if c.state.WaveIndex < 0 {
		c.state.WaveIndex = 0
	}

	decision := RolloutDecision{
		TargetVersion:     c.state.TargetVersion,
		WaveIndex:         c.state.WaveIndex,
		WavePct:           waves[c.state.WaveIndex],
		CohortBucket:      bucket,
		IsCanary:          isCanary,
		QuorumMet:         quorumMet,
		OnlineNonDraining: onlineNonDraining,
		FleetTotal:        fleetTotal,
		Mode:              c.state.Policy.Mode,
		DrainTimeout:      time.Duration(c.state.Policy.DrainTimeoutSec) * time.Second,
	}

	if c.state.TargetVersion == "" {
		decision.Action = ActionNoop
		decision.Reason = "no target release configured"
		return decision
	}

	if c.state.WaveStartedAt.IsZero() {
		c.state.WaveStartedAt = now
	}
	if c.state.RolloutStartedAt.IsZero() {
		c.state.RolloutStartedAt = now
	}

	// Automatic rollout freeze on any peer (or local host) RollbackCount > 0.
	if local.RollbackCount > 0 && !c.state.Frozen {
		c.state.Frozen = true
		c.state.FrozenAt = now
		c.state.FreezeReason = fmt.Sprintf("local host %q reported rollback_count=%d", local.HostLabel, local.RollbackCount)
	}
	for _, p := range fleet {
		if p.RollbackCount > 0 {
			if !c.state.Frozen {
				c.state.Frozen = true
				c.state.FrozenAt = now
				c.state.FreezeReason = fmt.Sprintf("peer %q reported rollback_count=%d", p.HostLabel, p.RollbackCount)
			}
			break
		}
	}
	if c.state.Frozen {
		decision.Action = ActionFreeze
		decision.Frozen = true
		decision.FreezeReason = c.state.FreezeReason
		decision.Reason = c.state.FreezeReason
		return decision
	}

	// Fleet quorum gate (>= 50% online non-draining).
	if !quorumMet {
		decision.Action = ActionWaitQuorum
		decision.Reason = fmt.Sprintf("fleet quorum not met (%d/%d online non-draining, need >=50%%)", onlineNonDraining, fleetTotal)
		return decision
	}

	// SoakWindow wave progression.
	soakDur := time.Duration(c.state.Policy.SoakSeconds) * time.Second
	if soakDur <= 0 {
		c.state.WaveIndex = len(waves) - 1
	} else if c.state.WaveIndex < len(waves)-1 {
		sw := SoakWindow{
			WaveIndex: c.state.WaveIndex,
			WavePct:   waves[c.state.WaveIndex],
			StartedAt: c.state.WaveStartedAt,
			Duration:  soakDur,
		}
		if sw.Satisfied(now) {
			c.state.WaveIndex++
			c.state.WaveStartedAt = now
		}
	}

	decision.WaveIndex = c.state.WaveIndex
	decision.WavePct = waves[c.state.WaveIndex]
	curWindow := SoakWindow{
		WaveIndex: c.state.WaveIndex,
		WavePct:   waves[c.state.WaveIndex],
		StartedAt: c.state.WaveStartedAt,
		Duration:  soakDur,
	}
	decision.SoakRemaining = curWindow.Remaining(now)

	// Already on target version.
	if strings.TrimSpace(local.CurrentVersion) == c.state.TargetVersion {
		decision.Action = ActionNoop
		decision.Reason = "host already running target version"
		return decision
	}

	// Deterministic cohort gate.
	if !eligibleForWave(bucket, isCanary, decision.WavePct) {
		decision.Action = ActionWaitCohort
		decision.Reason = fmt.Sprintf("cohort bucket %d waits for wave > %d%% (soak remaining %s)", bucket, decision.WavePct, decision.SoakRemaining)
		return decision
	}

	// Drain / swap policy evaluation.
	switch c.state.Policy.Mode {
	case RolloutModeOpportunisticIdle:
		if local.ActiveTasks > 0 {
			decision.Action = ActionDeferBusy
			decision.Reason = fmt.Sprintf("opportunistic_idle deferred while %d active tasks running", local.ActiveTasks)
			return decision
		}
		if c.minIdle > 0 && local.IdleDuration < c.minIdle {
			decision.Action = ActionDeferBusy
			decision.Reason = fmt.Sprintf("opportunistic_idle waiting for min idle duration (%s < %s)", local.IdleDuration, c.minIdle)
			return decision
		}
		decision.Action = ActionSwapNow
		decision.Reason = "host idle; ready to swap"
		return decision

	case RolloutModeFastRequeue:
		if local.ActiveTasks > 0 {
			decision.Action = ActionRequeueAndSwap
			decision.Reason = fmt.Sprintf("fast_requeue evicting %d active tasks before swap", local.ActiveTasks)
			return decision
		}
		decision.Action = ActionSwapNow
		decision.Reason = "host idle; ready to swap"
		return decision

	default: // RolloutModeGracefulThenRequeue
		if local.ActiveTasks <= 0 {
			decision.Action = ActionSwapNow
			decision.Reason = "host idle; ready to swap"
			return decision
		}
		drainTimeout := time.Duration(c.state.Policy.DrainTimeoutSec) * time.Second
		if local.DrainingSince.IsZero() {
			decision.Action = ActionDrain
			decision.DrainRemaining = drainTimeout
			decision.Reason = fmt.Sprintf("graceful_then_requeue starting drain (%s timeout) for %d active tasks", drainTimeout, local.ActiveTasks)
			return decision
		}
		elapsed := now.Sub(local.DrainingSince)
		if elapsed < drainTimeout {
			decision.Action = ActionWaitDrain
			decision.DrainRemaining = drainTimeout - elapsed
			decision.Reason = fmt.Sprintf("graceful_then_requeue draining (%s remaining)", decision.DrainRemaining)
			return decision
		}
		decision.Action = ActionRequeueAndSwap
		decision.DrainRemaining = 0
		decision.Reason = fmt.Sprintf("graceful_then_requeue drain timeout %s elapsed; requeuing %d tasks and swapping", drainTimeout, local.ActiveTasks)
		return decision
	}
}

func (c *RolloutController) effectiveWavesLocked() []int {
	if len(c.state.Policy.Waves) > 0 {
		return c.state.Policy.Waves
	}
	if len(c.defaultWaves) > 0 {
		return c.defaultWaves
	}
	return []int{100}
}

func eligibleForWave(bucket int, isCanary bool, wavePct int) bool {
	in := DefaultDecideWaveEligibilityInput()
	in.Bucket = uint64(max(0, bucket))
	if isCanary {
		in.IsCanary = []uint16{1}
	}
	in.WavePct = uint64(max(0, wavePct))
	res, err := DecideWaveEligibility(in)
	return err == nil && res == "yes"
}
