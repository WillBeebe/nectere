// Package metrics defines the versioned wire contract, closed allowlist,
// validation rules and merge semantics for Memoria's durable metrics ledger.
// It is intentionally driver-free and uses only the Go standard library.
package metrics

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"strconv"
)

const (
	// Schema identifies the v1 canonical frame format.
	Schema = "memoria-metrics-v1"

	// MaxFrameBytes bounds the encoded JSON size of any single frame or record.
	MaxFrameBytes = 16 << 10

	// MaxTimestampMS is 9999-12-31T23:59:59.999Z in Unix milliseconds.
	MaxTimestampMS int64 = 253402300799999

	// MaxElapsedMS bounds a single monotonic interval span (366 days).
	MaxElapsedMS int64 = 366 * 24 * 60 * 60 * 1000

	// BucketCount is the fixed number of disjoint buckets in every v1 histogram.
	BucketCount = 9

	// RootBuckets is the number of elapsed and rework buckets in a Root record.
	// Bucket index 3 (UnknownBucket) records missing or unclassifiable values.
	RootBuckets = 4

	// UnknownBucket is the index for missing or unknown task measurements.
	UnknownBucket = 3
)

var (
	// ErrInvalid indicates malformed wire shape, unknown keys, or invalid identifiers.
	ErrInvalid = errors.New("metrics: invalid frame")
	// ErrSchema indicates an unrecognized or unsupported frame schema version.
	ErrSchema = errors.New("metrics: unsupported schema")
	// ErrBounds indicates a timestamp, elapsed span, or count outside permitted bounds.
	ErrBounds = errors.New("metrics: value out of bounds")
	// ErrOverflow indicates unsigned 64-bit arithmetic overflow.
	ErrOverflow = errors.New("metrics: counter overflow")
)

// Unit identifies the physical unit of a histogram series.
type Unit string

const (
	UnitCount    Unit = "count"
	UnitDuration Unit = "duration"
	UnitBytes    Unit = "bytes"
)

// DurationLabels and ByteLabels match Nectere's fixed disjoint telemetry buckets.
var (
	DurationLabels = [BucketCount]string{"<=1ms", "<=5ms", "<=25ms", "<=100ms", "<=500ms", "<=2s", "<=10s", "<=60s", ">60s"}
	ByteLabels     = [BucketCount]string{"<=256B", "<=1KB", "<=4KB", "<=16KB", "<=64KB", "<=256KB", "<=1MB", "<=16MB", ">16MB"}
)

// IsCounter reports whether name is in the closed v1 counter allowlist.
func IsCounter(name string) bool {
	switch name {
	case "mcp_calls", "mcp_errors",
		"launches", "first_subsecond",
		"plan_errors", "plan_under_100ms", "planner_used", "planner_verified",
		"wake_retries", "wake_deferrals",
		"watchdog_recoveries", "watchdog_escalations",
		"comlink_reconnects", "comlink_redials",
		"flush_errors",
		"cog_votes", "cog_divided", "cog_errors":
		return true
	}
	return false
}

// IsGauge reports whether name is in the closed v1 gauge allowlist.
func IsGauge(name string) bool {
	switch name {
	case "cog_inflight",
		"db_lt_1m", "db_lt_10m", "db_lt_100m", "db_lt_1g", "db_ge_1g":
		return true
	}
	return false
}

// IsHistogram reports whether name is in the closed v1 histogram allowlist.
func IsHistogram(name string) bool {
	_, ok := HistogramUnit(name)
	return ok
}

// HistogramUnit returns the unit of a closed-allowlist histogram.
func HistogramUnit(name string) (Unit, bool) {
	switch name {
	case "mcp_latency", "first_ack", "plan_ready", "wake_to_step",
		"watchdog_tick", "comlink_chunk", "wal_flush", "dirty_flush", "cog_inference":
		return UnitDuration, true
	case "comlink_bytes":
		return UnitBytes, true
	}
	return "", false
}

// HistogramLabels returns the bucket range labels for an allowlisted histogram.
func HistogramLabels(name string) ([BucketCount]string, bool) {
	u, ok := HistogramUnit(name)
	if !ok {
		return [BucketCount]string{}, false
	}
	if u == UnitBytes {
		return ByteLabels, true
	}
	return DurationLabels, true
}

// HistogramCount derives the total observation count by summing the disjoint buckets.
// It returns false if the sum overflows uint64.
func HistogramCount(h [BucketCount]uint64) (uint64, bool) {
	var total uint64
	for _, n := range h {
		if n > math.MaxUint64-total {
			return 0, false
		}
		total += n
	}
	return total, true
}

// BucketQuantile returns the bucket range label containing the num/den quantile
// (for example, num=95, den=100 for p95). It returns false when there are no
// observations, on invalid fractions, or on bucket sum overflow.
func BucketQuantile(h [BucketCount]uint64, labels [BucketCount]string, num, den uint64) (string, bool) {
	if den == 0 || num == 0 || num > den {
		return "", false
	}
	total, ok := HistogramCount(h)
	if !ok || total == 0 {
		return "", false
	}
	// Compute ceil(total * num / den) without uint64 overflow.
	hi, lo := bits.Mul64(total, num)
	q, r := bits.Div64(hi, lo, den)
	if r > 0 {
		q++
	}
	if q == 0 {
		q = 1
	}
	var seen uint64
	for i, n := range h {
		seen += n
		if seen >= q {
			return labels[i], true
		}
	}
	return labels[BucketCount-1], true
}

// Values holds allowlisted numeric counters, point-in-time gauges, and disjoint
// nine-bucket histograms for a snapshot, delta interval, or merged aggregate.
type Values struct {
	Counters   map[string]uint64              `json:"counters,omitempty"`
	Gauges     map[string]uint64              `json:"gauges,omitempty"`
	Histograms map[string][BucketCount]uint64 `json:"histograms,omitempty"`
}

// Validate checks that every metric key belongs to its closed v1 allowlist and
// that no histogram bucket sum overflows uint64.
func (v Values) Validate() error {
	for k := range v.Counters {
		if !IsCounter(k) {
			return fmt.Errorf("%w: unknown counter", ErrInvalid)
		}
	}
	for k := range v.Gauges {
		if !IsGauge(k) {
			return fmt.Errorf("%w: unknown gauge", ErrInvalid)
		}
	}
	for k, h := range v.Histograms {
		if !IsHistogram(k) {
			return fmt.Errorf("%w: unknown histogram", ErrInvalid)
		}
		if _, ok := HistogramCount(h); !ok {
			return fmt.Errorf("%w: histogram bucket overflow", ErrOverflow)
		}
	}
	return nil
}

// Delta computes the interval delta from cumulative snapshot prev to v.
// Gauges are carried forward as the latest sampled values from v (including 0).
// If any monotonic counter or histogram bucket decreased relative to prev, the
// affected series is rebaselined (omitted from the delta without unsigned wrap)
// and gap is returned as true.
func (v Values) Delta(prev Values) (Values, bool) {
	var out Values
	var gap bool

	for k, cur := range v.Counters {
		p := prev.Counters[k]
		if cur < p {
			gap = true
			continue
		}
		if d := cur - p; d > 0 {
			if out.Counters == nil {
				out.Counters = make(map[string]uint64)
			}
			out.Counters[k] = d
		}
	}
	for k, p := range prev.Counters {
		if p > 0 {
			if _, ok := v.Counters[k]; !ok {
				gap = true
			}
		}
	}

	if len(v.Gauges) > 0 {
		out.Gauges = make(map[string]uint64, len(v.Gauges))
		for k, g := range v.Gauges {
			out.Gauges[k] = g
		}
	}

	for k, cur := range v.Histograms {
		p := prev.Histograms[k]
		var diff [BucketCount]uint64
		var decreased, nonZero bool
		for i := range diff {
			if cur[i] < p[i] {
				decreased = true
				break
			}
			diff[i] = cur[i] - p[i]
			if diff[i] > 0 {
				nonZero = true
			}
		}
		if decreased {
			gap = true
			continue
		}
		if nonZero {
			if out.Histograms == nil {
				out.Histograms = make(map[string][BucketCount]uint64)
			}
			out.Histograms[k] = diff
		}
	}
	for k, p := range prev.Histograms {
		if _, ok := v.Histograms[k]; !ok && p != ([BucketCount]uint64{}) {
			gap = true
		}
	}

	return out, gap
}

// Merge folds a chronologically later interval delta next into v.
// Counters and histogram buckets are added with uint64 overflow checks, and
// gauges from next replace prior gauges as the latest observation.
// On any validation or overflow error, v is left unmodified.
func (v *Values) Merge(next Values) error {
	if v == nil {
		return fmt.Errorf("%w: nil target", ErrInvalid)
	}
	if err := v.Validate(); err != nil {
		return err
	}
	if err := next.Validate(); err != nil {
		return err
	}

	for k, n := range next.Counters {
		if n > math.MaxUint64-v.Counters[k] {
			return fmt.Errorf("%w: counter addition overflow", ErrOverflow)
		}
	}
	var mergedHists map[string][BucketCount]uint64
	for k, h := range next.Histograms {
		if h == ([BucketCount]uint64{}) {
			continue
		}
		cur := v.Histograms[k]
		var sum [BucketCount]uint64
		for i, n := range h {
			if n > math.MaxUint64-cur[i] {
				return fmt.Errorf("%w: histogram bucket overflow", ErrOverflow)
			}
			sum[i] = cur[i] + n
		}
		if _, ok := HistogramCount(sum); !ok {
			return fmt.Errorf("%w: histogram total overflow", ErrOverflow)
		}
		if mergedHists == nil {
			mergedHists = make(map[string][BucketCount]uint64, len(next.Histograms))
		}
		mergedHists[k] = sum
	}

	// All validation and overflow checks passed; apply atomically to *v.
	for k, n := range next.Counters {
		if n == 0 {
			continue
		}
		if v.Counters == nil {
			v.Counters = make(map[string]uint64, len(next.Counters))
		}
		v.Counters[k] += n
	}
	for k, h := range mergedHists {
		if v.Histograms == nil {
			v.Histograms = make(map[string][BucketCount]uint64, len(mergedHists))
		}
		v.Histograms[k] = h
	}
	for k, g := range next.Gauges {
		if v.Gauges == nil {
			v.Gauges = make(map[string]uint64, len(next.Gauges))
		}
		v.Gauges[k] = g
	}
	return nil
}

// Root records numeric outcomes for one eligible completed root swarm.
// Key is a 64-character lowercase hex local HMAC digest of the root identity.
// The 4th element (index 3) of Elapsed and Rework counts unknown/missing fields.
type Root struct {
	Key      string              `json:"key"`
	EndMS    int64               `json:"end_ms"`
	Tasks    uint64              `json:"tasks"`
	Accepted uint64              `json:"accepted"`
	Elapsed  [RootBuckets]uint64 `json:"elapsed"`
	Rework   [RootBuckets]uint64 `json:"rework"`
}

// Validate checks Root key format, timestamp bounds, and accepted-task invariants.
func (r Root) Validate() error {
	if !isLowerHex(r.Key, 64) {
		return fmt.Errorf("%w: invalid root key", ErrInvalid)
	}
	if r.EndMS <= 0 || r.EndMS > MaxTimestampMS {
		return fmt.Errorf("%w: timestamp out of bounds", ErrBounds)
	}
	if r.Accepted > r.Tasks {
		return fmt.Errorf("%w: accepted exceeds tasks", ErrBounds)
	}
	elapsed, ok := sum4(r.Elapsed)
	if !ok {
		return fmt.Errorf("%w: elapsed bucket overflow", ErrOverflow)
	}
	if elapsed != r.Accepted {
		return fmt.Errorf("%w: elapsed total mismatch", ErrBounds)
	}
	rework, ok := sum4(r.Rework)
	if !ok {
		return fmt.Errorf("%w: rework bucket overflow", ErrOverflow)
	}
	if rework != r.Accepted {
		return fmt.Errorf("%w: rework total mismatch", ErrBounds)
	}
	return nil
}

// Sample is one cumulative process checkpoint submitted to the local writer.
// Seq=0 is the enablement baseline; Final=true marks clean shutdown.
// Backwards wall-clock jumps (EndMS < StartMS) are tolerated when ElapsedMS is valid.
type Sample struct {
	Boot      string `json:"boot"`
	Seq       uint64 `json:"seq"`
	StartMS   int64  `json:"start_ms"`
	EndMS     int64  `json:"end_ms"`
	ElapsedMS int64  `json:"elapsed_ms"`
	Values    Values `json:"values"`
	Final     bool   `json:"final,omitempty"`
}

// Validate checks Boot format, timestamp and monotonic elapsed bounds,
// baseline constraints, and nested Values.
func (s Sample) Validate() error {
	if !isLowerHex(s.Boot, 32) {
		return fmt.Errorf("%w: invalid boot id", ErrInvalid)
	}
	if s.StartMS <= 0 || s.StartMS > MaxTimestampMS || s.EndMS <= 0 || s.EndMS > MaxTimestampMS {
		return fmt.Errorf("%w: timestamp out of bounds", ErrBounds)
	}
	if s.ElapsedMS < 0 || s.ElapsedMS > MaxElapsedMS {
		return fmt.Errorf("%w: elapsed out of bounds", ErrBounds)
	}
	if s.Seq == 0 && (s.StartMS != s.EndMS || s.ElapsedMS != 0) {
		return fmt.Errorf("%w: baseline sample must have zero span", ErrInvalid)
	}
	return s.Values.Validate()
}

// Report aggregates committed intervals and completed root records over a query window.
// Report intentionally has no custom JSON methods so callers can embed it cleanly.
type Report struct {
	Values          Values              `json:"values"`
	Roots           uint64              `json:"roots"`
	Tasks           uint64              `json:"tasks"`
	Accepted        uint64              `json:"accepted"`
	Gaps            uint64              `json:"gaps"`
	IncompleteBoots uint64              `json:"incomplete_boots"`
	Elapsed         [RootBuckets]uint64 `json:"elapsed"`
	Rework          [RootBuckets]uint64 `json:"rework"`
	StartMS         int64               `json:"start_ms,omitempty"`
	EndMS           int64               `json:"end_ms,omitempty"`
	CoveredMS       int64               `json:"covered_ms"`
}

// Frame wraps Values with the explicit v1 schema identifier for durable storage.
type Frame struct {
	Schema string `json:"schema"`
	Values Values `json:"values"`
}

// Validate checks the schema version and nested Values.
func (f Frame) Validate() error {
	if f.Schema != Schema {
		return ErrSchema
	}
	return f.Values.Validate()
}

// Digest returns the lowercase hex SHA-256 digest of raw bytes.
func Digest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// EncodeFrame validates v and marshals a canonical, size-limited versioned Frame.
func EncodeFrame(v Values) ([]byte, error) {
	if err := v.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(Frame{Schema: Schema, Values: v})
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxFrameBytes {
		return nil, fmt.Errorf("%w: frame exceeds max size", ErrBounds)
	}
	return raw, nil
}

// DecodeFrame strictly decodes and validates a versioned Frame payload.
func DecodeFrame(raw []byte) (Values, error) {
	var f Frame
	if err := f.UnmarshalJSON(raw); err != nil {
		return Values{}, err
	}
	if err := f.Validate(); err != nil {
		return Values{}, err
	}
	return f.Values, nil
}

// EncodeSample validates s and marshals a canonical, size-limited JSON Sample.
func EncodeSample(s Sample) ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxFrameBytes {
		return nil, fmt.Errorf("%w: sample exceeds max size", ErrBounds)
	}
	return raw, nil
}

// DecodeSample strictly decodes and validates a JSON Sample payload.
func DecodeSample(raw []byte) (Sample, error) {
	var s Sample
	if err := s.UnmarshalJSON(raw); err != nil {
		return Sample{}, err
	}
	if err := s.Validate(); err != nil {
		return Sample{}, err
	}
	return s, nil
}

// EncodeRoot validates r and marshals a canonical, size-limited JSON Root.
func EncodeRoot(r Root) ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxFrameBytes {
		return nil, fmt.Errorf("%w: root exceeds max size", ErrBounds)
	}
	return raw, nil
}

// DecodeRoot strictly decodes and validates a JSON Root payload.
func DecodeRoot(raw []byte) (Root, error) {
	var r Root
	if err := r.UnmarshalJSON(raw); err != nil {
		return Root{}, err
	}
	if err := r.Validate(); err != nil {
		return Root{}, err
	}
	return r, nil
}

// UnmarshalJSON enforces strict wire shape on Values: size cap, known fields,
// no duplicate keys, no null values, and exact 9-bucket histogram arrays.
func (v *Values) UnmarshalJSON(raw []byte) error {
	d, err := newStrictDecoder(raw)
	if err != nil {
		return err
	}
	out, err := decodeValues(d)
	if err != nil {
		return err
	}
	if err := expectEOF(d); err != nil {
		return err
	}
	*v = out
	return nil
}

// UnmarshalJSON enforces strict wire shape on Root: size cap, known fields,
// no duplicate keys, no null values, and exact 4-bucket arrays.
func (r *Root) UnmarshalJSON(raw []byte) error {
	d, err := newStrictDecoder(raw)
	if err != nil {
		return err
	}
	var out Root
	err = decodeObject(d, func(field string) error {
		switch field {
		case "key":
			s, err := readString(d)
			if err != nil {
				return err
			}
			out.Key = s
		case "end_ms":
			n, err := readInt64(d)
			if err != nil {
				return err
			}
			out.EndMS = n
		case "tasks":
			n, err := readUint64(d)
			if err != nil {
				return err
			}
			out.Tasks = n
		case "accepted":
			n, err := readUint64(d)
			if err != nil {
				return err
			}
			out.Accepted = n
		case "elapsed":
			arr, err := readUint64Array4(d)
			if err != nil {
				return err
			}
			out.Elapsed = arr
		case "rework":
			arr, err := readUint64Array4(d)
			if err != nil {
				return err
			}
			out.Rework = arr
		default:
			return fmt.Errorf("%w: unknown field", ErrInvalid)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := expectEOF(d); err != nil {
		return err
	}
	*r = out
	return nil
}

// UnmarshalJSON enforces strict wire shape on Sample.
func (s *Sample) UnmarshalJSON(raw []byte) error {
	d, err := newStrictDecoder(raw)
	if err != nil {
		return err
	}
	var out Sample
	err = decodeObject(d, func(field string) error {
		switch field {
		case "boot":
			str, err := readString(d)
			if err != nil {
				return err
			}
			out.Boot = str
		case "seq":
			n, err := readUint64(d)
			if err != nil {
				return err
			}
			out.Seq = n
		case "start_ms":
			n, err := readInt64(d)
			if err != nil {
				return err
			}
			out.StartMS = n
		case "end_ms":
			n, err := readInt64(d)
			if err != nil {
				return err
			}
			out.EndMS = n
		case "elapsed_ms":
			n, err := readInt64(d)
			if err != nil {
				return err
			}
			out.ElapsedMS = n
		case "values":
			v, err := decodeValues(d)
			if err != nil {
				return err
			}
			out.Values = v
		case "final":
			b, err := readBool(d)
			if err != nil {
				return err
			}
			out.Final = b
		default:
			return fmt.Errorf("%w: unknown field", ErrInvalid)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := expectEOF(d); err != nil {
		return err
	}
	*s = out
	return nil
}

// UnmarshalJSON enforces strict wire shape on Frame.
func (f *Frame) UnmarshalJSON(raw []byte) error {
	d, err := newStrictDecoder(raw)
	if err != nil {
		return err
	}
	var out Frame
	err = decodeObject(d, func(field string) error {
		switch field {
		case "schema":
			str, err := readString(d)
			if err != nil {
				return err
			}
			out.Schema = str
		case "values":
			v, err := decodeValues(d)
			if err != nil {
				return err
			}
			out.Values = v
		default:
			return fmt.Errorf("%w: unknown field", ErrInvalid)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := expectEOF(d); err != nil {
		return err
	}
	*f = out
	return nil
}

func newStrictDecoder(raw []byte) (*json.Decoder, error) {
	if len(raw) == 0 || len(raw) > MaxFrameBytes {
		return nil, fmt.Errorf("%w: payload size out of bounds", ErrBounds)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return d, nil
}

func expectEOF(d *json.Decoder) error {
	if _, err := d.Token(); err != io.EOF {
		return fmt.Errorf("%w: trailing json data", ErrInvalid)
	}
	return nil
}

func decodeObject(d *json.Decoder, onField func(key string) error) error {
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return fmt.Errorf("%w: expected json object", ErrInvalid)
	}
	seen := make(map[string]struct{})
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok {
			return fmt.Errorf("%w: expected string key", ErrInvalid)
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("%w: duplicate json key", ErrInvalid)
		}
		seen[key] = struct{}{}
		if err := onField(key); err != nil {
			return err
		}
	}
	tok, err = d.Token()
	if err != nil || tok != json.Delim('}') {
		return fmt.Errorf("%w: expected object close", ErrInvalid)
	}
	return nil
}

func decodeValues(d *json.Decoder) (Values, error) {
	var out Values
	err := decodeObject(d, func(field string) error {
		switch field {
		case "counters":
			m, err := readUint64Map(d)
			if err != nil {
				return err
			}
			out.Counters = m
		case "gauges":
			m, err := readUint64Map(d)
			if err != nil {
				return err
			}
			out.Gauges = m
		case "histograms":
			m, err := readHistogramMap(d)
			if err != nil {
				return err
			}
			out.Histograms = m
		default:
			return fmt.Errorf("%w: unknown field", ErrInvalid)
		}
		return nil
	})
	return out, err
}

func readUint64Map(d *json.Decoder) (map[string]uint64, error) {
	var out map[string]uint64
	err := decodeObject(d, func(key string) error {
		n, err := readUint64(d)
		if err != nil {
			return err
		}
		if out == nil {
			out = make(map[string]uint64)
		}
		out[key] = n
		return nil
	})
	return out, err
}

func readHistogramMap(d *json.Decoder) (map[string][BucketCount]uint64, error) {
	var out map[string][BucketCount]uint64
	err := decodeObject(d, func(key string) error {
		h, err := readUint64Array9(d)
		if err != nil {
			return err
		}
		if out == nil {
			out = make(map[string][BucketCount]uint64)
		}
		out[key] = h
		return nil
	})
	return out, err
}

func readUint64Array9(d *json.Decoder) ([BucketCount]uint64, error) {
	var out [BucketCount]uint64
	if err := readUint64Slice(d, out[:]); err != nil {
		return [BucketCount]uint64{}, err
	}
	return out, nil
}

func readUint64Array4(d *json.Decoder) ([RootBuckets]uint64, error) {
	var out [RootBuckets]uint64
	if err := readUint64Slice(d, out[:]); err != nil {
		return [RootBuckets]uint64{}, err
	}
	return out, nil
}

func readUint64Slice(d *json.Decoder, dst []uint64) error {
	tok, err := d.Token()
	if err != nil || tok != json.Delim('[') {
		return fmt.Errorf("%w: expected json array", ErrInvalid)
	}
	for i := range dst {
		if !d.More() {
			return fmt.Errorf("%w: array too short", ErrInvalid)
		}
		n, err := readUint64(d)
		if err != nil {
			return err
		}
		dst[i] = n
	}
	if d.More() {
		return fmt.Errorf("%w: array too long", ErrInvalid)
	}
	tok, err = d.Token()
	if err != nil || tok != json.Delim(']') {
		return fmt.Errorf("%w: expected array close", ErrInvalid)
	}
	return nil
}

func readUint64(d *json.Decoder) (uint64, error) {
	tok, err := d.Token()
	if err != nil {
		return 0, fmt.Errorf("%w: invalid unsigned integer", ErrInvalid)
	}
	num, ok := tok.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%w: expected unsigned integer", ErrInvalid)
	}
	s := num.String()
	if len(s) == 0 {
		return 0, fmt.Errorf("%w: empty integer", ErrInvalid)
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: non-uint64 number", ErrBounds)
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: uint64 overflow", ErrOverflow)
	}
	return v, nil
}

func readInt64(d *json.Decoder) (int64, error) {
	tok, err := d.Token()
	if err != nil {
		return 0, fmt.Errorf("%w: invalid integer", ErrInvalid)
	}
	num, ok := tok.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%w: expected integer", ErrInvalid)
	}
	s := num.String()
	if len(s) == 0 {
		return 0, fmt.Errorf("%w: empty integer", ErrInvalid)
	}
	start := 0
	if s[0] == '-' {
		start = 1
		if len(s) == 1 {
			return 0, fmt.Errorf("%w: malformed integer", ErrInvalid)
		}
	}
	for i := start; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: non-integer number", ErrBounds)
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: int64 out of bounds", ErrBounds)
	}
	return v, nil
}

func readString(d *json.Decoder) (string, error) {
	tok, err := d.Token()
	if err != nil {
		return "", fmt.Errorf("%w: invalid string", ErrInvalid)
	}
	s, ok := tok.(string)
	if !ok {
		return "", fmt.Errorf("%w: expected string", ErrInvalid)
	}
	return s, nil
}

func readBool(d *json.Decoder) (bool, error) {
	tok, err := d.Token()
	if err != nil {
		return false, fmt.Errorf("%w: invalid boolean", ErrInvalid)
	}
	b, ok := tok.(bool)
	if !ok {
		return false, fmt.Errorf("%w: expected boolean", ErrInvalid)
	}
	return b, nil
}

func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sum4(a [RootBuckets]uint64) (uint64, bool) {
	var total uint64
	for _, n := range a {
		if n > math.MaxUint64-total {
			return 0, false
		}
		total += n
	}
	return total, true
}
