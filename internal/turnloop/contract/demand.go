package contract

import (
	"fmt"
	"maps"
	"strings"
	"time"
)

// DefaultWaitAgingInterval is the frozen v1 continuous runnable wait interval
// required to promote a waiting fitting request by one priority band
// (Revision 5 §5:283, cg_02_scope §4 item 2).
const DefaultWaitAgingInterval = 30 * time.Second

// DemandSpec publishes a swarm's current desired concurrency and monotonically
// increasing demand revision (Revision 5 §5:228). Publishing demand holds zero
// physical capacity and grants no entitlement.
type DemandSpec struct {
	PoolID        string         `json:"pool_id"`
	SwarmID       string         `json:"swarm_id"`
	RootSwarmID   string         `json:"root_swarm_id"`
	DemandRev     uint64         `json:"demand_rev"`
	DesiredSlots  int            `json:"desired_slots"`
	ProfileCounts map[string]int `json:"profile_counts,omitempty"`
	PriorityBand  PriorityBand   `json:"priority_band"`
	WaitSinceUTC  *time.Time     `json:"wait_since_utc,omitempty"`
	WaitSinceBoot *time.Duration `json:"wait_since_boot_ns,omitempty"`
	InputBlocked  bool           `json:"input_blocked,omitempty"`
	UpdatedAt     time.Time      `json:"updated_at"`
}

// Validate checks demand bounds and monotonic revision fields.
func (d DemandSpec) Validate() error {
	if strings.TrimSpace(d.PoolID) == "" || strings.TrimSpace(d.SwarmID) == "" || strings.TrimSpace(d.RootSwarmID) == "" {
		return fmt.Errorf("%w: demand spec requires pool_id, swarm_id, and root_swarm_id", ErrInvalidDecision)
	}
	if d.DemandRev == 0 {
		return fmt.Errorf("%w: demand_rev must be >= 1", ErrStaleDemandRevision)
	}
	if d.DesiredSlots < 0 {
		return fmt.Errorf("%w: desired_slots cannot be negative", ErrInvalidDecision)
	}
	if !d.PriorityBand.Valid() {
		return fmt.Errorf("%w: invalid priority_band %q", ErrInvalidDecision, d.PriorityBand)
	}
	if d.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: demand spec requires updated_at", ErrInvalidDecision)
	}
	sum := 0
	for pid, cnt := range d.ProfileCounts {
		if strings.TrimSpace(pid) == "" || cnt < 0 {
			return fmt.Errorf("%w: invalid profile_counts entry (%q=%d)", ErrInvalidProfile, pid, cnt)
		}
		sum += cnt
	}
	if len(d.ProfileCounts) > 0 && sum > d.DesiredSlots {
		return fmt.Errorf("%w: sum of profile_counts (%d) exceeds desired_slots (%d)", ErrInvalidDecision, sum, d.DesiredSlots)
	}
	return nil
}

// Digest returns a canonical SHA-256 digest over the substantive demand fields
// (excluding UpdatedAt transport timestamps) so identical retries replay
// idempotently while mutated terms under the same DemandRev conflict.
func (d DemandSpec) Digest() (string, error) {
	if err := d.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(struct {
		PoolID        string         `json:"pool_id"`
		SwarmID       string         `json:"swarm_id"`
		RootSwarmID   string         `json:"root_swarm_id"`
		DemandRev     uint64         `json:"demand_rev"`
		DesiredSlots  int            `json:"desired_slots"`
		ProfileCounts map[string]int `json:"profile_counts,omitempty"`
		PriorityBand  PriorityBand   `json:"priority_band"`
		InputBlocked  bool           `json:"input_blocked,omitempty"`
	}{
		PoolID:        d.PoolID,
		SwarmID:       d.SwarmID,
		RootSwarmID:   d.RootSwarmID,
		DemandRev:     d.DemandRev,
		DesiredSlots:  d.DesiredSlots,
		ProfileCounts: d.ProfileCounts,
		PriorityBand:  d.PriorityBand,
		InputBlocked:  d.InputBlocked,
	})
}

// Clone returns a deep copy of d.
func (d DemandSpec) Clone() DemandSpec {
	out := d
	if d.ProfileCounts != nil {
		out.ProfileCounts = maps.Clone(d.ProfileCounts)
	}
	if d.WaitSinceUTC != nil {
		t := *d.WaitSinceUTC
		out.WaitSinceUTC = &t
	}
	if d.WaitSinceBoot != nil {
		b := *d.WaitSinceBoot
		out.WaitSinceBoot = &b
	}
	return out
}

// DemandRevisionStatus classifies the outcome of PublishDemand.
type DemandRevisionStatus string

const (
	DemandApplied          DemandRevisionStatus = "applied"
	DemandIdempotentReplay DemandRevisionStatus = "idempotent_replay"
	DemandStaleRejected    DemandRevisionStatus = "stale_rejected"
	DemandConflict         DemandRevisionStatus = "conflict"
)

// DemandRevisionOutcome reports how a DemandSpec update was processed.
type DemandRevisionOutcome struct {
	Status     DemandRevisionStatus `json:"status"`
	CurrentRev uint64               `json:"current_rev"`
	Reason     ReasonCode           `json:"reason"`
}

// CheckDemandRevision enforces Revision 5 §5:228 monotonic demand revisions:
//   - incoming.DemandRev < current.DemandRev -> stale_rejected + ErrStaleDemandRevision
//   - incoming.DemandRev == current.DemandRev and same digest -> idempotent_replay
//   - incoming.DemandRev == current.DemandRev and different digest -> conflict + ErrRequestConflict
//   - incoming.DemandRev > current.DemandRev -> applied
func CheckDemandRevision(current *DemandSpec, incoming DemandSpec) (DemandRevisionOutcome, error) {
	inDigest, err := incoming.Digest()
	if err != nil {
		return DemandRevisionOutcome{}, err
	}
	if current == nil {
		return DemandRevisionOutcome{
			Status:     DemandApplied,
			CurrentRev: incoming.DemandRev,
			Reason:     ReasonOK,
		}, nil
	}
	curDigest, err := current.Digest()
	if err != nil {
		return DemandRevisionOutcome{}, err
	}
	if incoming.PoolID != current.PoolID || incoming.SwarmID != current.SwarmID {
		return DemandRevisionOutcome{}, fmt.Errorf("%w: demand spec pool/swarm mismatch", ErrInvalidDecision)
	}
	switch {
	case incoming.DemandRev < current.DemandRev:
		return DemandRevisionOutcome{
			Status:     DemandStaleRejected,
			CurrentRev: current.DemandRev,
			Reason:     ReasonStaleDemandRevision,
		}, fmt.Errorf("%w: incoming rev %d < current rev %d", ErrStaleDemandRevision, incoming.DemandRev, current.DemandRev)
	case incoming.DemandRev == current.DemandRev:
		if inDigest == curDigest {
			return DemandRevisionOutcome{
				Status:     DemandIdempotentReplay,
				CurrentRev: current.DemandRev,
				Reason:     ReasonOK,
			}, nil
		}
		return DemandRevisionOutcome{
			Status:     DemandConflict,
			CurrentRev: current.DemandRev,
			Reason:     ReasonRequestConflict,
		}, fmt.Errorf("%w: demand_rev %d reused with conflicting demand spec", ErrRequestConflict, incoming.DemandRev)
	default:
		return DemandRevisionOutcome{
			Status:     DemandApplied,
			CurrentRev: incoming.DemandRev,
			Reason:     ReasonOK,
		}, nil
	}
}

// ContentionPolicy freezes the v1 progress-based contention arbitration
// parameters required by Revision 5 §5:281-284 and cg_02_scope §4 item 2.
type ContentionPolicy struct {
	PolicyVersion          string        `json:"policy_version"`
	WaitAgingInterval      time.Duration `json:"wait_aging_interval_ns"`
	MaxPromotedBand        PriorityBand  `json:"max_promoted_band"`
	AllowFutureWithholding bool          `json:"allow_future_withholding"`
	AllowReviewerCarveOut  bool          `json:"allow_reviewer_carve_out"`
	AllowForcedPreemption  bool          `json:"allow_forced_preemption"`
}

// DefaultContentionPolicy returns the frozen Revision 5 v1 contention parameters.
func DefaultContentionPolicy() ContentionPolicy {
	return ContentionPolicy{
		PolicyVersion:          SchemaVersion + "/contention",
		WaitAgingInterval:      DefaultWaitAgingInterval,
		MaxPromotedBand:        PriorityUrgent,
		AllowFutureWithholding: false,
		AllowReviewerCarveOut:  false,
		AllowForcedPreemption:  false,
	}
}

// Validate enforces Revision 5 §1.5 and §5 v1 invariants (no future holding,
// no reviewer carve-out, no automatic forced preemption).
func (p ContentionPolicy) Validate() error {
	if strings.TrimSpace(p.PolicyVersion) == "" || p.WaitAgingInterval <= 0 || !p.MaxPromotedBand.Valid() {
		return fmt.Errorf("%w: invalid contention policy configuration", ErrInvalidDecision)
	}
	if p.AllowFutureWithholding {
		return fmt.Errorf("%w: future capacity withholding is forbidden in v1", ErrInvalidDecision)
	}
	if p.AllowReviewerCarveOut {
		return fmt.Errorf("%w: protected reviewer carve-out is forbidden in v1", ErrInvalidDecision)
	}
	if p.AllowForcedPreemption {
		return fmt.Errorf("%w: automatic forceful preemption is not approved in v1", ErrInvalidDecision)
	}
	return nil
}

// EffectiveBand promotes a continuously waiting, runnable request by one
// priority band per WaitAgingInterval up to MaxPromotedBand. A request blocked
// on input never ages (Revision 5 §5:283).
func (p ContentionPolicy) EffectiveBand(base PriorityBand, runnableWait time.Duration, inputBlocked bool) (PriorityBand, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	if !base.Valid() {
		return "", fmt.Errorf("%w: unknown priority band %q", ErrInvalidDecision, base)
	}
	if inputBlocked || runnableWait <= 0 {
		return base, nil
	}
	bands := AllPriorityBands()
	baseRank := base.Rank()
	maxRank := p.MaxPromotedBand.Rank()
	if baseRank >= maxRank {
		return base, nil
	}
	steps := int64(runnableWait / p.WaitAgingInterval)
	if steps <= 0 {
		return base, nil
	}
	maxSteps := int64(maxRank - baseRank)
	if steps > maxSteps {
		steps = maxSteps
	}
	return bands[baseRank+int(steps)], nil
}

// ExpansionScore computes the Revision 5 §5:282 ranking metric for extra
// parallel work: max(cpuUsedFrac, memUsedFrac) / priorityWeight (lowest first).
func (p ContentionPolicy) ExpansionScore(cpuUsedFrac, memUsedFrac float64, effectiveBand PriorityBand) (float64, error) {
	w, err := effectiveBand.Weight()
	if err != nil {
		return 0, err
	}
	if cpuUsedFrac < 0 {
		cpuUsedFrac = 0
	}
	if memUsedFrac < 0 {
		memUsedFrac = 0
	}
	dominant := max(cpuUsedFrac, memUsedFrac)
	return dominant / float64(w), nil
}
