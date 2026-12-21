package metricmemory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestSamplerClosedDimensions(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	x := telemetry.New()
	x.MCP.ObserveCallClass("private_tool", 2*time.Millisecond, "not_public")
	x.GraphLaunch.Start()
	x.GraphLaunch.Ack(2*time.Minute, true, true)
	x.Nexum.ObserveDBSize("db_private", 1<<20)
	var h telemetry.ByteHist
	h.Observe(16 << 20)
	h.Observe(17 << 20)
	live := x.Snapshot()
	live.Comlink.ChunkBytes = h.Snapshot()
	var d telemetry.DurationHist
	d.Observe(time.Microsecond)
	v := project(live, cogitamus.RuntimeStats{Operations: map[string]cogitamus.OperationStats{"private_op": {Inference: d.Snapshot(), Errors: 1}}})
	if err := v.Validate(); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte("private")) || bytes.Contains(b, []byte("not_public")) {
		t.Fatal("unbounded label escaped")
	}
	if v.Counters["mcp_calls"] != 1 || v.Counters["mcp_errors"] != 1 || v.Counters["cog_errors"] != 1 || v.Counters["launches"] != 1 || v.Gauges["db_lt_10m"] != 1 || v.Histograms["mcp_latency"][1] != 1 || v.Histograms["first_ack"][8] != 1 || v.Histograms["cog_inference"][0] != 1 || v.Histograms["comlink_bytes"][7] != 1 || v.Histograms["comlink_bytes"][8] != 1 {
		t.Fatalf("bad projection: %s", b)
	}
}

func TestCursorRetriesExactCandidate(t *testing.T) {
	now := time.Now()
	var calls uint64 = 100
	c := cursor{boot: strings.Repeat("a", 32), read: func() m.Values { return m.Values{Counters: map[string]uint64{"mcp_calls": calls}} }}
	var attempts []m.Sample
	put := func(_ context.Context, r m.Sample) error {
		attempts = append(attempts, r)
		if len(attempts) == 2 {
			return errors.New("lost ack")
		}
		return nil
	}
	c.prepare(now, false)
	if err := c.flush(t.Context(), put, now, false); err != nil {
		t.Fatal(err)
	}
	calls = 130
	if c.flush(t.Context(), put, now.Add(cadence), false) == nil || c.seq != 1 || !c.last.Equal(now) {
		t.Fatal("advanced without acknowledgment")
	}
	calls = 138
	if err := c.flush(t.Context(), put, now.Add(2*cadence), true); err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 4 || !reflect.DeepEqual(attempts[1], attempts[2]) || attempts[3].Seq != 2 || !attempts[3].Final || attempts[3].ElapsedMS != 30000 || attempts[3].StartMS != attempts[2].EndMS || attempts[3].Values.Counters["mcp_calls"] != 138 {
		t.Fatalf("bad retry: %+v", attempts)
	}
}
