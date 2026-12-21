package metrics

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

const (
	testBootID  = "0123456789abcdef0123456789abcdef"
	testRootKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func allCountersList() []string {
	return []string{
		"mcp_calls",
		"mcp_errors",
		"launches",
		"first_subsecond",
		"plan_errors",
		"plan_under_100ms",
		"planner_used",
		"planner_verified",
		"wake_retries",
		"wake_deferrals",
		"watchdog_recoveries",
		"watchdog_escalations",
		"comlink_reconnects",
		"comlink_redials",
		"flush_errors",
		"cog_votes",
		"cog_divided",
		"cog_errors",
	}
}

func allGaugesList() []string {
	return []string{
		"cog_inflight",
		"db_lt_1m",
		"db_lt_10m",
		"db_lt_100m",
		"db_lt_1g",
		"db_ge_1g",
	}
}

func allHistogramsList() []string {
	return []string{
		"mcp_latency",
		"first_ack",
		"plan_ready",
		"wake_to_step",
		"watchdog_tick",
		"comlink_chunk",
		"comlink_bytes",
		"wal_flush",
		"dirty_flush",
		"cog_inference",
	}
}

func fullTestValues() Values {
	counters := make(map[string]uint64, 18)
	for i, name := range allCountersList() {
		counters[name] = uint64(i + 1)
	}
	gauges := make(map[string]uint64, 6)
	for i, name := range allGaugesList() {
		gauges[name] = uint64(i)
	}
	hists := make(map[string][BucketCount]uint64, 10)
	for i, name := range allHistogramsList() {
		hists[name] = [BucketCount]uint64{uint64(i + 1), 2, 0, 1}
	}
	return Values{
		Counters:   counters,
		Gauges:     gauges,
		Histograms: hists,
	}
}

func TestAllowlistClosedSetAndUnits(t *testing.T) {
	counters := allCountersList()
	gauges := allGaugesList()
	hists := allHistogramsList()

	if len(counters) != 18 || len(gauges) != 6 || len(hists) != 10 {
		t.Fatalf("unexpected fixture sizes: counters=%d gauges=%d hists=%d", len(counters), len(gauges), len(hists))
	}

	for _, name := range counters {
		if !IsCounter(name) {
			t.Errorf("IsCounter(%q) = false, want true", name)
		}
		if IsGauge(name) || IsHistogram(name) {
			t.Errorf("counter %q leaked into gauge/histogram allowlist", name)
		}
	}
	for _, name := range gauges {
		if !IsGauge(name) {
			t.Errorf("IsGauge(%q) = false, want true", name)
		}
		if IsCounter(name) || IsHistogram(name) {
			t.Errorf("gauge %q leaked into counter/histogram allowlist", name)
		}
	}
	for _, name := range hists {
		if !IsHistogram(name) {
			t.Errorf("IsHistogram(%q) = false, want true", name)
		}
		if IsCounter(name) || IsGauge(name) {
			t.Errorf("histogram %q leaked into counter/gauge allowlist", name)
		}
		unit, ok := HistogramUnit(name)
		if !ok {
			t.Fatalf("HistogramUnit(%q) = false, want true", name)
		}
		labels, ok := HistogramLabels(name)
		if !ok {
			t.Fatalf("HistogramLabels(%q) = false, want true", name)
		}
		switch name {
		case "comlink_bytes":
			if unit != UnitBytes || labels != ByteLabels {
				t.Errorf("%q got (%q, %v), want (%q, ByteLabels)", name, unit, labels, UnitBytes)
			}
		default:
			if unit != UnitDuration || labels != DurationLabels {
				t.Errorf("%q got (%q, %v), want (%q, DurationLabels)", name, unit, labels, UnitDuration)
			}
		}
	}

	for _, bad := range []string{"", "unknown_metric", "mcpCalls", "MCP_CALLS", "custom_counter", "host_cpu"} {
		if IsCounter(bad) || IsGauge(bad) || IsHistogram(bad) {
			t.Errorf("unknown name %q unexpectedly allowlisted", bad)
		}
		if _, ok := HistogramUnit(bad); ok {
			t.Errorf("HistogramUnit(%q) = true, want false", bad)
		}
		if _, ok := HistogramLabels(bad); ok {
			t.Errorf("HistogramLabels(%q) = true, want false", bad)
		}
	}
}

func TestHistogramCountAndBucketQuantile(t *testing.T) {
	if c, ok := HistogramCount([BucketCount]uint64{}); !ok || c != 0 {
		t.Fatalf("empty HistogramCount = (%d, %v), want (0, true)", c, ok)
	}
	if _, ok := HistogramCount([BucketCount]uint64{math.MaxUint64, 1}); ok {
		t.Fatal("overflowing HistogramCount returned ok=true")
	}

	h := [BucketCount]uint64{10, 40, 45, 5} // total = 100
	if c, ok := HistogramCount(h); !ok || c != 100 {
		t.Fatalf("HistogramCount = (%d, %v), want (100, true)", c, ok)
	}

	tests := []struct {
		name   string
		h      [BucketCount]uint64
		labels [BucketCount]string
		num    uint64
		den    uint64
		want   string
		wantOK bool
	}{
		{name: "p50_exact_boundary", h: h, labels: DurationLabels, num: 50, den: 100, want: DurationLabels[1], wantOK: true},
		{name: "p51_next_bucket", h: h, labels: DurationLabels, num: 51, den: 100, want: DurationLabels[2], wantOK: true},
		{name: "p95_boundary", h: h, labels: DurationLabels, num: 95, den: 100, want: DurationLabels[2], wantOK: true},
		{name: "p99_tail", h: h, labels: DurationLabels, num: 99, den: 100, want: DurationLabels[3], wantOK: true},
		{name: "bytes_labels", h: [BucketCount]uint64{0, 0, 1}, labels: ByteLabels, num: 50, den: 100, want: ByteLabels[2], wantOK: true},
		{name: "min_quantile_clamped_to_first_nonzero", h: [BucketCount]uint64{0, 5}, labels: DurationLabels, num: 1, den: 100, want: DurationLabels[1], wantOK: true},
		{name: "max_quantile_last_nonzero", h: [BucketCount]uint64{0, 5, 0, 2}, labels: DurationLabels, num: 100, den: 100, want: DurationLabels[3], wantOK: true},
		{name: "large_total_no_mul_overflow", h: [BucketCount]uint64{math.MaxUint64 / 2, math.MaxUint64 / 2}, labels: DurationLabels, num: 95, den: 100, want: DurationLabels[1], wantOK: true},
		{name: "empty_histogram", h: [BucketCount]uint64{}, labels: DurationLabels, num: 50, den: 100, wantOK: false},
		{name: "zero_num", h: h, labels: DurationLabels, num: 0, den: 100, wantOK: false},
		{name: "zero_den", h: h, labels: DurationLabels, num: 50, den: 0, wantOK: false},
		{name: "num_gt_den", h: h, labels: DurationLabels, num: 101, den: 100, wantOK: false},
		{name: "bucket_overflow", h: [BucketCount]uint64{math.MaxUint64, 1}, labels: DurationLabels, num: 50, den: 100, wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := BucketQuantile(tc.h, tc.labels, tc.num, tc.den)
			if ok != tc.wantOK || got != tc.want {
				t.Fatalf("BucketQuantile(%v, %d/%d) = (%q, %v), want (%q, %v)", tc.h, tc.num, tc.den, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestValuesValidate(t *testing.T) {
	if err := (Values{}).Validate(); err != nil {
		t.Fatalf("empty Values.Validate failed: %v", err)
	}
	if err := fullTestValues().Validate(); err != nil {
		t.Fatalf("full Values.Validate failed: %v", err)
	}

	cases := []struct {
		name    string
		values  Values
		wantErr error
	}{
		{
			name:    "unknown_counter",
			values:  Values{Counters: map[string]uint64{"bogus": 1}},
			wantErr: ErrInvalid,
		},
		{
			name:    "gauge_in_counters",
			values:  Values{Counters: map[string]uint64{"cog_inflight": 1}},
			wantErr: ErrInvalid,
		},
		{
			name:    "unknown_gauge",
			values:  Values{Gauges: map[string]uint64{"bogus": 1}},
			wantErr: ErrInvalid,
		},
		{
			name:    "counter_in_gauges",
			values:  Values{Gauges: map[string]uint64{"mcp_calls": 1}},
			wantErr: ErrInvalid,
		},
		{
			name:    "unknown_histogram",
			values:  Values{Histograms: map[string][BucketCount]uint64{"bogus": {1}}},
			wantErr: ErrInvalid,
		},
		{
			name:    "histogram_bucket_sum_overflow",
			values:  Values{Histograms: map[string][BucketCount]uint64{"mcp_latency": {math.MaxUint64, 1}}},
			wantErr: ErrOverflow,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.values.Validate()
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Validate() err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestValuesDelta(t *testing.T) {
	prev := Values{
		Counters: map[string]uint64{
			"mcp_calls":   10,
			"mcp_errors":  3,
			"plan_errors": 0,
		},
		Gauges: map[string]uint64{
			"cog_inflight": 4,
			"db_lt_1m":     1,
		},
		Histograms: map[string][BucketCount]uint64{
			"mcp_latency": {5, 3, 2},
			"first_ack":   {0, 0},
		},
	}
	cur := Values{
		Counters: map[string]uint64{
			"mcp_calls":   17,
			"mcp_errors":  3, // unchanged -> omitted
			"plan_errors": 0,
			"launches":    2, // new series
		},
		Gauges: map[string]uint64{
			"cog_inflight": 0, // zero gauge preserved
			"db_lt_10m":    1,
		},
		Histograms: map[string][BucketCount]uint64{
			"mcp_latency":   {5, 7, 2},
			"comlink_bytes": {0, 0, 4},
		},
	}

	delta, gap := cur.Delta(prev)
	if gap {
		t.Fatal("expected gap=false for monotonic increments")
	}
	if delta.Counters["mcp_calls"] != 7 || delta.Counters["launches"] != 2 {
		t.Fatalf("unexpected counter delta: %#v", delta.Counters)
	}
	if _, exists := delta.Counters["mcp_errors"]; exists {
		t.Fatalf("unchanged counter mcp_errors should be omitted: %#v", delta.Counters)
	}
	if v, ok := delta.Gauges["cog_inflight"]; !ok || v != 0 {
		t.Fatalf("zero gauge should be carried forward: %#v", delta.Gauges)
	}
	if delta.Gauges["db_lt_10m"] != 1 {
		t.Fatalf("unexpected gauge delta: %#v", delta.Gauges)
	}
	if delta.Histograms["mcp_latency"] != ([BucketCount]uint64{0, 4, 0}) {
		t.Fatalf("unexpected mcp_latency delta: %#v", delta.Histograms["mcp_latency"])
	}
	if delta.Histograms["comlink_bytes"] != ([BucketCount]uint64{0, 0, 4}) {
		t.Fatalf("unexpected comlink_bytes delta: %#v", delta.Histograms["comlink_bytes"])
	}
	if _, exists := delta.Histograms["first_ack"]; exists {
		t.Fatalf("missing zero prev histogram should not appear or gap: %#v", delta.Histograms)
	}

	// Counter decrease and histogram decrease trigger gap without wrapping.
	restarted := Values{
		Counters: map[string]uint64{
			"mcp_calls": 4, // decreased from 17
			"launches":  5, // increased from 2
		},
		Histograms: map[string][BucketCount]uint64{
			"mcp_latency": {5, 1, 2}, // bucket 1 decreased from 7
			"wal_flush":   {0, 2},    // unaffected new series
		},
	}
	d2, gap := restarted.Delta(cur)
	if !gap {
		t.Fatal("expected gap=true on counter and histogram decreases")
	}
	if _, exists := d2.Counters["mcp_calls"]; exists {
		t.Fatalf("decreased counter should be omitted instead of wrapped: %#v", d2.Counters)
	}
	if d2.Counters["launches"] != 3 {
		t.Fatalf("unaffected counter delta = %d, want 3", d2.Counters["launches"])
	}
	if _, exists := d2.Histograms["mcp_latency"]; exists {
		t.Fatalf("decreased histogram should be omitted: %#v", d2.Histograms)
	}
	if d2.Histograms["wal_flush"] != ([BucketCount]uint64{0, 2}) {
		t.Fatalf("unaffected histogram delta = %#v, want {0,2}", d2.Histograms["wal_flush"])
	}

	// Omitted previously-nonzero counter or histogram must signal a gap.
	d3, gap := (Values{}).Delta(Values{Counters: map[string]uint64{"mcp_calls": 1}})
	if !gap || len(d3.Counters) != 0 {
		t.Fatalf("omitted nonzero counter got delta=%#v gap=%v, want empty gap=true", d3, gap)
	}
	d4, gap := (Values{}).Delta(Values{Histograms: map[string][BucketCount]uint64{"mcp_latency": {1}}})
	if !gap || len(d4.Histograms) != 0 {
		t.Fatalf("omitted nonzero histogram got delta=%#v gap=%v, want empty gap=true", d4, gap)
	}
}

func TestValuesMergeAndOverflowIsolation(t *testing.T) {
	var nilTarget *Values
	if err := nilTarget.Merge(Values{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil Merge err = %v, want ErrInvalid", err)
	}

	var agg Values
	if err := agg.Merge(Values{
		Counters:   map[string]uint64{"mcp_calls": 10},
		Gauges:     map[string]uint64{"cog_inflight": 3, "db_lt_1m": 1},
		Histograms: map[string][BucketCount]uint64{"mcp_latency": {1, 2}},
	}); err != nil {
		t.Fatalf("first Merge failed: %v", err)
	}
	if err := agg.Merge(Values{
		Counters:   map[string]uint64{"mcp_calls": 5, "launches": 2, "mcp_errors": 0},
		Gauges:     map[string]uint64{"cog_inflight": 0, "db_lt_10m": 1},
		Histograms: map[string][BucketCount]uint64{"mcp_latency": {0, 4, 1}, "first_ack": {}},
	}); err != nil {
		t.Fatalf("second Merge failed: %v", err)
	}

	if agg.Counters["mcp_calls"] != 15 || agg.Counters["launches"] != 2 {
		t.Fatalf("unexpected merged counters: %#v", agg.Counters)
	}
	if _, zeroPresent := agg.Counters["mcp_errors"]; zeroPresent {
		t.Fatalf("zero delta counter should not materialize: %#v", agg.Counters)
	}
	if v, ok := agg.Gauges["cog_inflight"]; !ok || v != 0 || agg.Gauges["db_lt_10m"] != 1 {
		t.Fatalf("gauges should reflect latest values: %#v", agg.Gauges)
	}
	if agg.Histograms["mcp_latency"] != ([BucketCount]uint64{1, 6, 1}) {
		t.Fatalf("unexpected merged histogram: %#v", agg.Histograms["mcp_latency"])
	}

	overflowCases := []struct {
		name string
		base Values
		next Values
	}{
		{
			name: "counter_overflow",
			base: Values{
				Counters: map[string]uint64{"mcp_calls": math.MaxUint64 - 2, "launches": 1},
				Gauges:   map[string]uint64{"cog_inflight": 9},
			},
			next: Values{
				Counters: map[string]uint64{"launches": 4, "mcp_calls": 3},
				Gauges:   map[string]uint64{"cog_inflight": 0},
			},
		},
		{
			name: "histogram_bucket_overflow",
			base: Values{
				Counters:   map[string]uint64{"launches": 1},
				Histograms: map[string][BucketCount]uint64{"mcp_latency": {math.MaxUint64 - 1}},
			},
			next: Values{
				Counters:   map[string]uint64{"launches": 2},
				Histograms: map[string][BucketCount]uint64{"mcp_latency": {2}},
			},
		},
		{
			name: "histogram_sum_overflow",
			base: Values{
				Counters:   map[string]uint64{"launches": 1},
				Histograms: map[string][BucketCount]uint64{"mcp_latency": {math.MaxUint64 - 5, 2}},
			},
			next: Values{
				Counters:   map[string]uint64{"launches": 2},
				Histograms: map[string][BucketCount]uint64{"mcp_latency": {0, 4}},
			},
		},
	}

	for _, tc := range overflowCases {
		t.Run(tc.name, func(t *testing.T) {
			beforeCounters := cloneMap(tc.base.Counters)
			beforeGauges := cloneMap(tc.base.Gauges)
			beforeHists := cloneHistMap(tc.base.Histograms)

			err := tc.base.Merge(tc.next)
			if !errors.Is(err, ErrOverflow) {
				t.Fatalf("Merge overflow err = %v, want ErrOverflow", err)
			}
			if !reflect.DeepEqual(tc.base.Counters, beforeCounters) ||
				!reflect.DeepEqual(tc.base.Gauges, beforeGauges) ||
				!reflect.DeepEqual(tc.base.Histograms, beforeHists) {
				t.Fatalf("Merge mutated receiver on error: got %#v", tc.base)
			}
		})
	}
}

func TestRootValidate(t *testing.T) {
	valid := Root{
		Key:      testRootKey,
		EndMS:    MaxTimestampMS,
		Tasks:    10,
		Accepted: 7,
		Elapsed:  [RootBuckets]uint64{3, 2, 1, 1}, // UnknownBucket index 3 populated
		Rework:   [RootBuckets]uint64{4, 1, 1, 1},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid Root.Validate failed: %v", err)
	}

	zero := Root{Key: testRootKey, EndMS: 1}
	if err := zero.Validate(); err != nil {
		t.Fatalf("zero-task Root.Validate failed: %v", err)
	}

	cases := []struct {
		name    string
		root    Root
		wantErr error
	}{
		{name: "short_key", root: Root{Key: "abcd", EndMS: 1}, wantErr: ErrInvalid},
		{name: "uppercase_key", root: Root{Key: strings.ToUpper(testRootKey), EndMS: 1}, wantErr: ErrInvalid},
		{name: "non_hex_key", root: Root{Key: strings.Repeat("z", 64), EndMS: 1}, wantErr: ErrInvalid},
		{name: "zero_end_ms", root: Root{Key: testRootKey, EndMS: 0}, wantErr: ErrBounds},
		{name: "negative_end_ms", root: Root{Key: testRootKey, EndMS: -5}, wantErr: ErrBounds},
		{name: "future_end_ms", root: Root{Key: testRootKey, EndMS: MaxTimestampMS + 1}, wantErr: ErrBounds},
		{
			name:    "accepted_gt_tasks",
			root:    Root{Key: testRootKey, EndMS: 1, Tasks: 2, Accepted: 3, Elapsed: [RootBuckets]uint64{3}, Rework: [RootBuckets]uint64{3}},
			wantErr: ErrBounds,
		},
		{
			name:    "elapsed_sum_mismatch",
			root:    Root{Key: testRootKey, EndMS: 1, Tasks: 5, Accepted: 3, Elapsed: [RootBuckets]uint64{2}, Rework: [RootBuckets]uint64{3}},
			wantErr: ErrBounds,
		},
		{
			name:    "rework_sum_mismatch",
			root:    Root{Key: testRootKey, EndMS: 1, Tasks: 5, Accepted: 3, Elapsed: [RootBuckets]uint64{3}, Rework: [RootBuckets]uint64{4}},
			wantErr: ErrBounds,
		},
		{
			name:    "elapsed_overflow",
			root:    Root{Key: testRootKey, EndMS: 1, Tasks: 5, Accepted: 5, Elapsed: [RootBuckets]uint64{math.MaxUint64, 1}, Rework: [RootBuckets]uint64{5}},
			wantErr: ErrOverflow,
		},
		{
			name:    "rework_overflow",
			root:    Root{Key: testRootKey, EndMS: 1, Tasks: 5, Accepted: 5, Elapsed: [RootBuckets]uint64{5}, Rework: [RootBuckets]uint64{math.MaxUint64, 1}},
			wantErr: ErrOverflow,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.root.Validate()
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Root.Validate err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestSampleValidate(t *testing.T) {
	validSamples := []struct {
		name   string
		sample Sample
	}{
		{
			name: "baseline_seq_zero",
			sample: Sample{
				Boot: testBootID, Seq: 0, StartMS: 1000, EndMS: 1000, ElapsedMS: 0,
				Values: Values{Counters: map[string]uint64{"mcp_calls": 4}},
			},
		},
		{
			name: "baseline_immediate_final",
			sample: Sample{
				Boot: testBootID, Seq: 0, StartMS: 1000, EndMS: 1000, ElapsedMS: 0, Final: true,
			},
		},
		{
			name: "contiguous_final_zero_elapsed",
			sample: Sample{
				Boot: testBootID, Seq: 1, StartMS: 1000, EndMS: 1000, ElapsedMS: 0, Final: true,
			},
		},
		{
			name: "backwards_wall_clock_valid_elapsed",
			sample: Sample{
				Boot: testBootID, Seq: 2, StartMS: 2000, EndMS: 1500, ElapsedMS: 30000,
			},
		},
		{
			name: "max_bounds",
			sample: Sample{
				Boot: testBootID, Seq: 3, StartMS: MaxTimestampMS, EndMS: MaxTimestampMS, ElapsedMS: MaxElapsedMS,
			},
		},
	}

	for _, tc := range validSamples {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := tc.sample.Validate(); err != nil {
				t.Fatalf("Sample.Validate unexpected error: %v", err)
			}
		})
	}

	invalidSamples := []struct {
		name    string
		sample  Sample
		wantErr error
	}{
		{name: "short_boot", sample: Sample{Boot: "abcd", Seq: 0, StartMS: 10, EndMS: 10}, wantErr: ErrInvalid},
		{name: "uppercase_boot", sample: Sample{Boot: strings.ToUpper(testBootID), Seq: 0, StartMS: 10, EndMS: 10}, wantErr: ErrInvalid},
		{name: "baseline_nonzero_elapsed", sample: Sample{Boot: testBootID, Seq: 0, StartMS: 10, EndMS: 10, ElapsedMS: 1}, wantErr: ErrInvalid},
		{name: "baseline_mismatched_timestamps", sample: Sample{Boot: testBootID, Seq: 0, StartMS: 10, EndMS: 11, ElapsedMS: 0}, wantErr: ErrInvalid},
		{name: "zero_start_ms", sample: Sample{Boot: testBootID, Seq: 1, StartMS: 0, EndMS: 10, ElapsedMS: 10}, wantErr: ErrBounds},
		{name: "overflow_end_ms", sample: Sample{Boot: testBootID, Seq: 1, StartMS: 10, EndMS: MaxTimestampMS + 1, ElapsedMS: 10}, wantErr: ErrBounds},
		{name: "negative_elapsed", sample: Sample{Boot: testBootID, Seq: 1, StartMS: 10, EndMS: 20, ElapsedMS: -1}, wantErr: ErrBounds},
		{name: "overflow_elapsed", sample: Sample{Boot: testBootID, Seq: 1, StartMS: 10, EndMS: 20, ElapsedMS: MaxElapsedMS + 1}, wantErr: ErrBounds},
		{
			name: "unknown_metric_in_values",
			sample: Sample{
				Boot: testBootID, Seq: 1, StartMS: 10, EndMS: 20, ElapsedMS: 10,
				Values: Values{Counters: map[string]uint64{"bogus": 1}},
			},
			wantErr: ErrInvalid,
		},
	}

	for _, tc := range invalidSamples {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := tc.sample.Validate()
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Sample.Validate err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestJSONSchemaSnakeCaseAndStrictWire(t *testing.T) {
	vals := fullTestValues()
	frameBytes, err := EncodeFrame(vals)
	if err != nil {
		t.Fatalf("EncodeFrame failed: %v", err)
	}
	if len(frameBytes) >= MaxFrameBytes {
		t.Fatalf("full frame %d bytes unexpectedly near MaxFrameBytes (%d)", len(frameBytes), MaxFrameBytes)
	}
	if d := Digest(frameBytes); len(d) != 64 || d != Digest(frameBytes) {
		t.Fatalf("unexpected Digest %q", d)
	}

	var frameObj map[string]any
	if err := json.Unmarshal(frameBytes, &frameObj); err != nil {
		t.Fatalf("json.Unmarshal(frameBytes) failed: %v", err)
	}
	if frameObj["schema"] != Schema {
		t.Fatalf("schema field = %v, want %q", frameObj["schema"], Schema)
	}
	valuesObj, ok := frameObj["values"].(map[string]any)
	if !ok {
		t.Fatalf("values object missing or wrong type: %T", frameObj["values"])
	}
	for _, key := range []string{"counters", "gauges", "histograms"} {
		if _, exists := valuesObj[key]; !exists {
			t.Fatalf("missing snake_case field %q in encoded Frame", key)
		}
	}

	decodedVals, err := DecodeFrame(frameBytes)
	if err != nil {
		t.Fatalf("DecodeFrame failed: %v", err)
	}
	if !reflect.DeepEqual(decodedVals, vals) {
		t.Fatalf("DecodeFrame roundtrip mismatch:\ngot:  %#v\nwant: %#v", decodedVals, vals)
	}

	// Report snake_case JSON tags verified cleanly.
	rep := Report{
		Values:          Values{Counters: map[string]uint64{"mcp_calls": 1}},
		Roots:           2,
		Tasks:           5,
		Accepted:        4,
		Gaps:            1,
		IncompleteBoots: 1,
		Elapsed:         [RootBuckets]uint64{1, 1, 1, 1},
		Rework:          [RootBuckets]uint64{2, 1, 0, 1},
		StartMS:         100,
		EndMS:           200,
		CoveredMS:       100,
	}
	repRaw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("json.Marshal(Report) failed: %v", err)
	}
	var repObj map[string]any
	if err := json.Unmarshal(repRaw, &repObj); err != nil {
		t.Fatalf("json.Unmarshal(Report) failed: %v", err)
	}
	for _, k := range []string{"values", "roots", "tasks", "accepted", "gaps", "incomplete_boots", "elapsed", "rework", "start_ms", "end_ms", "covered_ms"} {
		if _, exists := repObj[k]; !exists {
			t.Errorf("missing expected Report snake_case field %q", k)
		}
	}

	// Sample roundtrip and snake_case check.
	samp := Sample{
		Boot:      testBootID,
		Seq:       1,
		StartMS:   1000,
		EndMS:     2000,
		ElapsedMS: 1000,
		Values:    Values{Counters: map[string]uint64{"mcp_calls": 9}},
		Final:     true,
	}
	sampRaw, err := EncodeSample(samp)
	if err != nil {
		t.Fatalf("EncodeSample failed: %v", err)
	}
	gotSamp, err := DecodeSample(sampRaw)
	if err != nil {
		t.Fatalf("DecodeSample failed: %v", err)
	}
	if !reflect.DeepEqual(gotSamp, samp) {
		t.Fatalf("Sample roundtrip mismatch:\ngot:  %#v\nwant: %#v", gotSamp, samp)
	}

	// Root roundtrip.
	root := Root{
		Key:      testRootKey,
		EndMS:    5000,
		Tasks:    3,
		Accepted: 2,
		Elapsed:  [RootBuckets]uint64{1, 0, 0, 1},
		Rework:   [RootBuckets]uint64{2, 0, 0, 0},
	}
	rootRaw, err := EncodeRoot(root)
	if err != nil {
		t.Fatalf("EncodeRoot failed: %v", err)
	}
	gotRoot, err := DecodeRoot(rootRaw)
	if err != nil {
		t.Fatalf("DecodeRoot failed: %v", err)
	}
	if !reflect.DeepEqual(gotRoot, root) {
		t.Fatalf("Root roundtrip mismatch:\ngot:  %#v\nwant: %#v", gotRoot, root)
	}

	// Strict Frame rejection matrix.
	badFrames := []struct {
		name    string
		raw     string
		wantErr error
	}{
		{name: "wrong_schema", raw: `{"schema":"memoria-metrics-v2","values":{}}`, wantErr: ErrSchema},
		{name: "missing_schema", raw: `{"values":{}}`, wantErr: ErrSchema},
		{name: "unknown_top_field", raw: `{"schema":"memoria-metrics-v1","values":{},"extra":1}`, wantErr: ErrInvalid},
		{name: "unknown_values_field", raw: `{"schema":"memoria-metrics-v1","values":{"extra":{}}}`, wantErr: ErrInvalid},
		{name: "duplicate_top_key", raw: `{"schema":"memoria-metrics-v1","schema":"memoria-metrics-v1","values":{}}`, wantErr: ErrInvalid},
		{name: "duplicate_counter_key", raw: `{"schema":"memoria-metrics-v1","values":{"counters":{"mcp_calls":1,"mcp_calls":2}}}`, wantErr: ErrInvalid},
		{name: "null_frame", raw: `null`, wantErr: ErrInvalid},
		{name: "null_values", raw: `{"schema":"memoria-metrics-v1","values":null}`, wantErr: ErrInvalid},
		{name: "null_counters", raw: `{"schema":"memoria-metrics-v1","values":{"counters":null}}`, wantErr: ErrInvalid},
		{name: "short_histogram", raw: `{"schema":"memoria-metrics-v1","values":{"histograms":{"mcp_latency":[1,2,3,4,5,6,7,8]}}}`, wantErr: ErrInvalid},
		{name: "long_histogram", raw: `{"schema":"memoria-metrics-v1","values":{"histograms":{"mcp_latency":[1,2,3,4,5,6,7,8,9,10]}}}`, wantErr: ErrInvalid},
		{name: "negative_counter", raw: `{"schema":"memoria-metrics-v1","values":{"counters":{"mcp_calls":-1}}}`, wantErr: ErrBounds},
		{name: "float_counter", raw: `{"schema":"memoria-metrics-v1","values":{"counters":{"mcp_calls":1.5}}}`, wantErr: ErrBounds},
		{name: "empty_payload", raw: ``, wantErr: ErrBounds},
		{name: "trailing_tokens", raw: `{"schema":"memoria-metrics-v1","values":{}}{}`, wantErr: ErrInvalid},
		{name: "truncated_json", raw: `{"schema":"memoria-metrics-v1","values":`, wantErr: ErrInvalid},
		{name: "oversized_payload", raw: `{"schema":"memoria-metrics-v1","values":{}` + strings.Repeat(" ", MaxFrameBytes) + `}`, wantErr: ErrBounds},
	}

	for _, tc := range badFrames {
		t.Run("bad_frame/"+tc.name, func(t *testing.T) {
			_, err := DecodeFrame([]byte(tc.raw))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("DecodeFrame(%s) err = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	// Strict Root and Sample rejection matrix.
	badRoots := []struct {
		name    string
		raw     string
		wantErr error
	}{
		{name: "wrong_elapsed_len", raw: `{"key":"` + testRootKey + `","end_ms":1,"tasks":1,"accepted":1,"elapsed":[1,0,0],"rework":[1,0,0,0]}`, wantErr: ErrInvalid},
		{name: "unknown_field", raw: `{"key":"` + testRootKey + `","end_ms":1,"tasks":0,"accepted":0,"elapsed":[0,0,0,0],"rework":[0,0,0,0],"path":"/tmp"}`, wantErr: ErrInvalid},
		{name: "duplicate_key", raw: `{"key":"` + testRootKey + `","end_ms":1,"end_ms":2,"tasks":0,"accepted":0,"elapsed":[0,0,0,0],"rework":[0,0,0,0]}`, wantErr: ErrInvalid},
		{name: "oversized", raw: string(bytes.Repeat([]byte(" "), MaxFrameBytes+1)), wantErr: ErrBounds},
	}
	for _, tc := range badRoots {
		t.Run("bad_root/"+tc.name, func(t *testing.T) {
			_, err := DecodeRoot([]byte(tc.raw))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("DecodeRoot(%s) err = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	badSamples := []struct {
		name    string
		raw     string
		wantErr error
	}{
		{name: "unknown_field", raw: `{"boot":"` + testBootID + `","seq":0,"start_ms":1,"end_ms":1,"elapsed_ms":0,"values":{},"host":"local"}`, wantErr: ErrInvalid},
		{name: "duplicate_key", raw: `{"boot":"` + testBootID + `","seq":0,"seq":0,"start_ms":1,"end_ms":1,"elapsed_ms":0,"values":{}}`, wantErr: ErrInvalid},
		{name: "null_final", raw: `{"boot":"` + testBootID + `","seq":0,"start_ms":1,"end_ms":1,"elapsed_ms":0,"values":{},"final":null}`, wantErr: ErrInvalid},
		{name: "trailing_garbage", raw: `{"boot":"` + testBootID + `","seq":0,"start_ms":1,"end_ms":1,"elapsed_ms":0,"values":{}} 123`, wantErr: ErrInvalid},
	}
	for _, tc := range badSamples {
		t.Run("bad_sample/"+tc.name, func(t *testing.T) {
			_, err := DecodeSample([]byte(tc.raw))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("DecodeSample(%s) err = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

func cloneMap(src map[string]uint64) map[string]uint64 {
	if src == nil {
		return nil
	}
	dst := make(map[string]uint64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneHistMap(src map[string][BucketCount]uint64) map[string][BucketCount]uint64 {
	if src == nil {
		return nil
	}
	dst := make(map[string][BucketCount]uint64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
