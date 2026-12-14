package swarm

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Compare populates q.Since and each pool's DrawdownPP and Comparison fields
// relative to previous. Percentage deltas measure observed shared allowance
// change (previous minus current) and never invent values across resets,
// replenishments, missing/invalid data, incompatible windows/units, or
// ambiguous pool matches.
func (q *QuotaReport) Compare(previous QuotaReport) error {
	if q == nil {
		return errors.New("quota report is nil")
	}

	q.Since = nil
	for i := range q.Pools {
		q.Pools[i].DrawdownPP = nil
		q.Pools[i].Comparison = ""
	}

	curSwarm := strings.TrimSpace(q.SwarmID)
	prevSwarm := strings.TrimSpace(previous.SwarmID)
	if curSwarm == "" || prevSwarm == "" {
		return fmt.Errorf("missing swarm_id: current=%q previous=%q", q.SwarmID, previous.SwarmID)
	}
	if curSwarm != prevSwarm {
		return fmt.Errorf("foreign swarm_id: current=%q previous=%q", q.SwarmID, previous.SwarmID)
	}

	curHarness := strings.TrimSpace(q.Harness)
	prevHarness := strings.TrimSpace(previous.Harness)
	if curHarness == "" || prevHarness == "" {
		return fmt.Errorf("missing harness: current=%q previous=%q", q.Harness, previous.Harness)
	}
	if !strings.EqualFold(curHarness, prevHarness) {
		return fmt.Errorf("foreign harness: current=%q previous=%q", q.Harness, previous.Harness)
	}

	if q.ObservedAt.IsZero() || previous.ObservedAt.IsZero() {
		return errors.New("missing observed_at timestamp")
	}
	if q.ObservedAt.Before(previous.ObservedAt) {
		return fmt.Errorf(
			"reversed timestamps: current=%s before previous=%s",
			q.ObservedAt.UTC().Format(time.RFC3339Nano),
			previous.ObservedAt.UTC().Format(time.RFC3339Nano),
		)
	}

	since := previous.ObservedAt
	q.Since = &since

	// Index non-inferred pools by exact provider BucketID and inferred pools by
	// stable model ID.
	prevByBucket := make(map[string][]int)
	prevInferredByModel := make(map[string][]int)
	for pi := range previous.Pools {
		p := previous.Pools[pi]
		if p.Inferred {
			for id := range poolModelIDSet(p.Models) {
				prevInferredByModel[id] = append(prevInferredByModel[id], pi)
			}
			continue
		}
		if strings.TrimSpace(p.BucketID) != "" {
			prevByBucket[p.BucketID] = append(prevByBucket[p.BucketID], pi)
		}
	}

	curBucketCount := make(map[string]int)
	curHasModels := make([]bool, len(q.Pools))
	curPrevOverlap := make([][]int, len(q.Pools))
	prevCurOverlapCount := make(map[int]int)

	for ci := range q.Pools {
		c := q.Pools[ci]
		if !c.Inferred {
			if strings.TrimSpace(c.BucketID) != "" {
				curBucketCount[c.BucketID]++
			}
			continue
		}

		models := poolModelIDSet(c.Models)
		if len(models) == 0 {
			continue
		}
		curHasModels[ci] = true

		seenPrev := make(map[int]struct{})
		for id := range models {
			for _, pi := range prevInferredByModel[id] {
				if _, ok := seenPrev[pi]; ok {
					continue
				}
				seenPrev[pi] = struct{}{}
				curPrevOverlap[ci] = append(curPrevOverlap[ci], pi)
				prevCurOverlapCount[pi]++
			}
		}
	}

	for ci := range q.Pools {
		cur := &q.Pools[ci]
		if !cur.Inferred {
			if strings.TrimSpace(cur.BucketID) == "" {
				cur.Comparison = "missing bucket id"
				continue
			}
			matches := prevByBucket[cur.BucketID]
			if len(matches) == 0 {
				cur.Comparison = "no previous pool"
				continue
			}
			if len(matches) > 1 || curBucketCount[cur.BucketID] > 1 {
				cur.Comparison = "ambiguous bucket match"
				continue
			}
			compareQuotaPool(previous.Pools[matches[0]], cur, q.ObservedAt)
			continue
		}

		if !curHasModels[ci] {
			cur.Comparison = "missing model ids"
			continue
		}
		matches := curPrevOverlap[ci]
		if len(matches) == 0 {
			cur.Comparison = "no previous pool"
			continue
		}
		if len(matches) > 1 {
			split := false
			for _, pi := range matches {
				if prevCurOverlapCount[pi] > 1 {
					split = true
					break
				}
			}
			if split {
				cur.Comparison = "ambiguous merge/split"
			} else {
				cur.Comparison = "ambiguous merge"
			}
			continue
		}
		pi := matches[0]
		if prevCurOverlapCount[pi] > 1 {
			cur.Comparison = "ambiguous split"
			continue
		}
		compareQuotaPool(previous.Pools[pi], cur, q.ObservedAt)
	}

	return nil
}

func compareQuotaPool(prev QuotaPool, cur *QuotaPool, observedAt time.Time) {
	if !sameFolded(prev.Unit, cur.Unit) {
		cur.Comparison = "incompatible unit"
		return
	}
	if !sameFolded(prev.Window, cur.Window) {
		cur.Comparison = "incompatible window"
		return
	}
	if prev.RemainingPct == nil || cur.RemainingPct == nil {
		cur.Comparison = "missing remaining pct"
		return
	}
	prevPct, curPct := *prev.RemainingPct, *cur.RemainingPct
	if !validRemainingPct(prevPct) || !validRemainingPct(curPct) {
		cur.Comparison = "invalid remaining pct"
		return
	}
	if prev.ResetAt.IsZero() || cur.ResetAt.IsZero() {
		cur.Comparison = "missing reset time"
		return
	}
	if !cur.ResetAt.Equal(prev.ResetAt) {
		if cur.ResetAt.After(prev.ResetAt) {
			cur.Comparison = "quota reset"
		} else {
			cur.Comparison = "reset time changed"
		}
		return
	}
	if !cur.ResetAt.After(observedAt) {
		cur.Comparison = "reset time passed"
		return
	}
	if curPct > prevPct {
		cur.Comparison = "quota replenished"
		return
	}

	delta := prevPct - curPct
	if delta == 0 {
		delta = 0 // normalize -0.0 to +0.0
	}
	cur.DrawdownPP = &delta
	cur.Comparison = "observed shared delta"
}

func poolModelIDSet(models []QuotaModel) map[string]struct{} {
	ids := make(map[string]struct{}, len(models))
	for _, m := range models {
		id := strings.TrimSpace(m.ID)
		if id != "" {
			ids[id] = struct{}{}
		}
	}
	return ids
}

func validRemainingPct(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v <= 100
}

func sameFolded(a, b string) bool {
	return strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(b))
}
