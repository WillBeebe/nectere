package metricmemory

import (
	"context"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

// Only map fixed dimensions. In particular, neither caller-supplied tool names
// nor the telemetry sink's Extra labels belong in the durable record.
func snapshot() m.Values {
	return project(telemetry.Default().Snapshot(), cogitamus.Stats())
}

func project(t telemetry.Snapshot, c cogitamus.RuntimeStats) m.Values {
	g, db := t.GraphLaunch, t.Nexum.DBSizeBuckets
	v := m.Values{
		Counters: map[string]uint64{
			"mcp_calls": t.MCP.TotalCalls, "mcp_errors": t.MCP.TotalErrors,
			"launches": g.Launches, "first_subsecond": g.Subsecond,
			"plan_errors": g.PlanErrors, "plan_under_100ms": g.Under100ms,
			"planner_used": g.PlannerLearning.Used, "planner_verified": g.PlannerLearning.VerifiedComparisons,
			"wake_retries": t.Wake.RetriesTotal, "wake_deferrals": t.Wake.DeferralsTotal,
			"watchdog_recoveries": t.Watchdog.ActiveRecoveries, "watchdog_escalations": t.Watchdog.ActiveEscalations,
			"comlink_reconnects": t.Comlink.Reconnects, "comlink_redials": t.Comlink.Redials,
			"flush_errors": t.Nexum.FlushDirtyErrors, "cog_votes": c.VoteRounds, "cog_divided": c.DividedVotes,
		},
		Gauges: map[string]uint64{
			"cog_inflight": uint64(max(c.InFlight, 0)), "db_lt_1m": db[telemetry.DBSizeBucket(0)], "db_lt_10m": db[telemetry.DBSizeBucket(1<<20)],
			"db_lt_100m": db[telemetry.DBSizeBucket(10<<20)], "db_lt_1g": db[telemetry.DBSizeBucket(100<<20)], "db_ge_1g": db[telemetry.DBSizeBucket(1<<30)],
		},
		Histograms: map[string][9]uint64{
			"mcp_latency": durations(t.MCP.Latency), "first_ack": durations(g.First),
			"plan_ready": durations(g.SignedPlanReady), "wake_to_step": durations(t.Wake.WakeToStep),
			"watchdog_tick": durations(t.Watchdog.TickLatency), "comlink_chunk": durations(t.Comlink.ChunkTransfers),
			"wal_flush": durations(t.Nexum.WALFlush), "dirty_flush": durations(t.Nexum.FlushDirty),
		},
	}
	v.Histograms["comlink_bytes"] = orderedBuckets(t.Comlink.ChunkBytes.Buckets, m.ByteLabels)
	var inference [9]uint64
	for _, op := range c.Operations {
		v.Counters["cog_errors"] += op.Errors
		for i, n := range durations(op.Inference) {
			inference[i] += n
		}
	}
	v.Histograms["cog_inference"] = inference
	return v
}

// The live histograms use disjoint buckets; sum and count are independently
// sampled atomics and a lifetime maximum cannot be differenced.
func durations(h telemetry.DurationHistSnapshot) [9]uint64 {
	return orderedBuckets(h.Buckets, m.DurationLabels)
}

func orderedBuckets(counts map[string]uint64, labels [m.BucketCount]string) (out [m.BucketCount]uint64) {
	for i, k := range labels {
		out[i] = counts[k]
	}
	return out
}

// cursor has a single owner. Keep the exact candidate (including timestamps)
// through an ambiguous commit; never reuse a sequence for a different sample.
type cursor struct {
	boot        string
	seq         uint64
	last, taken time.Time
	pending     *m.Sample
	read        func() m.Values
}

func (c *cursor) prepare(now time.Time, final bool) {
	start := c.last
	if c.seq == 0 {
		start = now
	}
	c.taken = now
	c.pending = &m.Sample{Boot: c.boot, Seq: c.seq, StartMS: start.UnixMilli(), EndMS: now.UnixMilli(), ElapsedMS: now.Sub(start).Milliseconds(), Values: c.read(), Final: final}
}

func (c *cursor) flush(ctx context.Context, put func(context.Context, m.Sample) error, now time.Time, final bool) error {
	// At most two writes: retry the outstanding candidate, then coalesce all
	// elapsed ticks into one fresh sample. Startup only writes the baseline.
	for {
		if c.pending == nil {
			c.prepare(now, final)
		}
		if err := put(ctx, *c.pending); err != nil {
			return err
		}
		committedFinal := c.pending.Final
		c.seq++
		c.last = c.taken
		c.pending = nil
		if committedFinal || (!final && !now.After(c.last)) {
			return nil
		}
	}
}
