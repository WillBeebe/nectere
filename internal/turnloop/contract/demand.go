package contract

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/resw5"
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

// Validate checks demand bounds and monotonic revision fields via Fari 5.
func (d DemandSpec) Validate() error {
	sum, badProf := 0, false
	if len(d.ProfileCounts) > 0 && len(d.ProfileCounts) <= 128 {
		keys := make([]string, 0, len(d.ProfileCounts))
		for pid := range d.ProfileCounts {
			keys = append(keys, pid)
		}
		slices.Sort(keys)
		entries := make([]resw5.ProfileCountEntry, len(keys))
		for i, pid := range keys {
			entries[i] = resw5.ProfileCountEntry{
				ValidKey: strings.TrimSpace(pid) != "",
				Count:    int64(d.ProfileCounts[pid]),
			}
		}
		if agg, err := resw5.TryAggregateProfileCounts(entries); err == nil {
			if !agg.Ok {
				if agg.ErrCode == "overflow" {
					return contractErr(agg.ErrCode, agg.Msg)
				}
				badProf = true
			} else {
				sum = int(agg.Sum)
			}
		} else {
			sum, badProf = fallbackProfileCounts(d.ProfileCounts)
		}
	} else if len(d.ProfileCounts) > 128 {
		sum, badProf = fallbackProfileCounts(d.ProfileCounts)
	}
	res := AppValidateDemandSpecCore(
		strings.TrimSpace(d.PoolID) != "" && strings.TrimSpace(d.SwarmID) != "" && strings.TrimSpace(d.RootSwarmID) != "",
		d.DemandRev, int64(d.DesiredSlots), d.PriorityBand.Valid(), d.UpdatedAt.IsZero(),
		badProf, len(d.ProfileCounts) > 0, int64(sum),
	)
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

func fallbackProfileCounts(counts map[string]int) (int, bool) {
	sum, badProf := 0, false
	for pid, cnt := range counts {
		if strings.TrimSpace(pid) == "" || cnt < 0 {
			badProf = true
			break
		}
		sum += cnt
	}
	return sum, badProf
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

// CheckDemandRevision enforces Revision 5 §5:228 monotonic demand revisions via Fari 5.
func CheckDemandRevision(current *DemandSpec, incoming DemandSpec) (DemandRevisionOutcome, error) {
	inDigest, err := incoming.Digest()
	if err != nil {
		return DemandRevisionOutcome{}, err
	}
	var hasCur bool
	var curPool, curSwarm, curDigest string
	var curRev uint64
	if current != nil {
		curDigest, err = current.Digest()
		if err != nil {
			return DemandRevisionOutcome{}, err
		}
		hasCur = true
		curPool = current.PoolID
		curSwarm = current.SwarmID
		curRev = current.DemandRev
	}
	res := AppCheckDemandRevision(
		hasCur,
		contractClampStr(curPool, 128), contractClampStr(curSwarm, 128), curRev, contractClampStr(curDigest, 128),
		contractClampStr(incoming.PoolID, 128), contractClampStr(incoming.SwarmID, 128), incoming.DemandRev, contractClampStr(inDigest, 128),
	)
	out := DemandRevisionOutcome{
		Status:     DemandRevisionStatus(res.Status),
		CurrentRev: res.CurrentRev,
		Reason:     ReasonCode(res.Reason),
	}
	if !res.Ok {
		return out, contractErr(res.ErrCode, res.Msg)
	}
	return out, nil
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

// Validate enforces Revision 5 §1.5 and §5 v1 invariants via Fari 5.
func (p ContentionPolicy) Validate() error {
	res := AppValidateContentionPolicy(
		contractClampStr(p.PolicyVersion, 128),
		int64(p.WaitAgingInterval),
		contractClampStr(string(p.MaxPromotedBand), 32),
		p.AllowFutureWithholding,
		p.AllowReviewerCarveOut,
		p.AllowForcedPreemption,
	)
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

// EffectiveBand promotes a waiting, runnable request via Fari 5.
func (p ContentionPolicy) EffectiveBand(base PriorityBand, runnableWait time.Duration, inputBlocked bool) (PriorityBand, error) {
	res := AppEffectivePriorityBand(
		contractClampStr(p.PolicyVersion, 128),
		int64(p.WaitAgingInterval),
		contractClampStr(string(p.MaxPromotedBand), 32),
		p.AllowFutureWithholding,
		p.AllowReviewerCarveOut,
		p.AllowForcedPreemption,
		contractClampStr(string(base), 32),
		int64(runnableWait),
		inputBlocked,
	)
	if !res.Ok {
		return "", fmt.Errorf("%w: %s", ErrInvalidDecision, res.ErrMsg)
	}
	return PriorityBand(res.Band), nil
}

// ExpansionScore computes the Revision 5 §5:282 ranking metric via Fari 5.
func (p ContentionPolicy) ExpansionScore(cpuUsedFrac, memUsedFrac float64, effectiveBand PriorityBand) (float64, error) {
	if err := validateFiniteFloat("cpuUsedFrac", cpuUsedFrac); err != nil {
		return 0, err
	}
	if err := validateFiniteFloat("memUsedFrac", memUsedFrac); err != nil {
		return 0, err
	}
	res := AppExpansionScore(cpuUsedFrac, memUsedFrac, contractClampStr(string(effectiveBand), 32))
	if !res.Ok {
		return 0, fmt.Errorf("%w: priority band %q", ErrInvalidDecision, effectiveBand)
	}
	return res.Score, nil
}

func validateFiniteFloat(_ string, v float64) error {
	if res, err := resw5.TryValidateFiniteFraction(v); err == nil {
		if !res.Ok {
			return contractErr(res.ErrCode, res.Msg)
		}
		return nil
	}
	if v != v || v > 1.7976931348623157e+308 || v < -1.7976931348623157e+308 {
		return fmt.Errorf("%w: non-finite fraction", ErrInvalidDecision)
	}
	return nil
}
