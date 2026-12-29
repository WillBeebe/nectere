// Package impact provides bounded, allocation-free, in-process counters for
// Memoria operational impact telemetry (schema "memoria-impact-v1").
//
// Counters are scoped to the current process since recorder construction, are
// never persisted across restarts, and never inspect or mutate routing policy.
package impact

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// Schema identifies the wire contract version emitted by Snapshot.
	Schema = "memoria-impact-v1"
	// CoverageCurrentProcess marks counters as scoped to the active process.
	CoverageCurrentProcess = "current_process"
	// UnitEvaluations identifies the counting unit across all impact surfaces.
	UnitEvaluations = "evaluations"

	numSurfaces     = 4
	numDispositions = 7
	numReasons      = 12
)

// Surface identifies one of the four instrumented Memoria decision surfaces.
// Valid values start at 1 so zero-initialized values are detected as invalid.
type Surface uint8

const (
	SurfaceDispatch Surface = iota + 1
	SurfaceDuration
	SurfaceStartTaper
	SurfacePartner
)

// Disposition represents a mutually exclusive terminal outcome for one
// completed selector evaluation. Valid values start at 1.
type Disposition uint8

const (
	DispositionSkipped Disposition = iota + 1
	DispositionAbstained
	DispositionGuarded
	DispositionAdviceOnly
	DispositionSame
	DispositionChanged
	DispositionUnknown
)

// Reason identifies the fixed closed-allowlist explanation for a recorded
// disposition. Valid values start at 1.
type Reason uint8

const (
	ReasonOff Reason = iota + 1
	ReasonIneligible
	ReasonMissingPin
	ReasonStale
	ReasonInvalid
	ReasonTie
	ReasonLowEvidence
	ReasonGuard
	ReasonNoEffect
	ReasonHint
	ReasonDifferent
	ReasonUnavailable
)

var surfaceNames = [numSurfaces]string{
	"dispatch",
	"duration",
	"start_taper",
	"partner",
}

var dispositionNames = [numDispositions]string{
	"skipped",
	"abstained",
	"guarded",
	"advice_only",
	"same",
	"changed",
	"unknown",
}

var reasonNames = [numReasons]string{
	"off",
	"ineligible",
	"missing_pin",
	"stale",
	"invalid",
	"tie",
	"low_evidence",
	"guard",
	"no_effect",
	"hint",
	"different",
	"unavailable",
}

// AllSurfaces returns the four supported surfaces in canonical wire order.
func AllSurfaces() [numSurfaces]Surface {
	return [numSurfaces]Surface{
		SurfaceDispatch,
		SurfaceDuration,
		SurfaceStartTaper,
		SurfacePartner,
	}
}

// AllDispositions returns the seven supported dispositions in canonical order.
func AllDispositions() [numDispositions]Disposition {
	return [numDispositions]Disposition{
		DispositionSkipped,
		DispositionAbstained,
		DispositionGuarded,
		DispositionAdviceOnly,
		DispositionSame,
		DispositionChanged,
		DispositionUnknown,
	}
}

// AllReasons returns all twelve fixed reason codes in canonical order.
func AllReasons() [numReasons]Reason {
	return [numReasons]Reason{
		ReasonOff,
		ReasonIneligible,
		ReasonMissingPin,
		ReasonStale,
		ReasonInvalid,
		ReasonTie,
		ReasonLowEvidence,
		ReasonGuard,
		ReasonNoEffect,
		ReasonHint,
		ReasonDifferent,
		ReasonUnavailable,
	}
}

func (s Surface) index() (int, bool) {
	if s < SurfaceDispatch || s > SurfacePartner {
		return 0, false
	}
	return int(s - 1), true
}

// Valid reports whether s is a defined Surface value.
func (s Surface) Valid() bool {
	_, ok := s.index()
	return ok
}

// String returns the canonical wire name for s.
func (s Surface) String() string {
	i, ok := s.index()
	if !ok {
		return fmt.Sprintf("Surface(%d)", s)
	}
	return surfaceNames[i]
}

// Unit returns the canonical counting unit for s.
func (s Surface) Unit() string {
	if !s.Valid() {
		return ""
	}
	return UnitEvaluations
}

// MarshalText encodes valid Surface values as their canonical wire name.
func (s Surface) MarshalText() ([]byte, error) {
	i, ok := s.index()
	if !ok {
		return nil, fmt.Errorf("impact: invalid surface %d", s)
	}
	return []byte(surfaceNames[i]), nil
}

func (d Disposition) index() (int, bool) {
	if d < DispositionSkipped || d > DispositionUnknown {
		return 0, false
	}
	return int(d - 1), true
}

// Valid reports whether d is a defined Disposition value.
func (d Disposition) Valid() bool {
	_, ok := d.index()
	return ok
}

// String returns the canonical wire name for d.
func (d Disposition) String() string {
	i, ok := d.index()
	if !ok {
		return fmt.Sprintf("Disposition(%d)", d)
	}
	return dispositionNames[i]
}

// MarshalText encodes valid Disposition values as their canonical wire name.
func (d Disposition) MarshalText() ([]byte, error) {
	i, ok := d.index()
	if !ok {
		return nil, fmt.Errorf("impact: invalid disposition %d", d)
	}
	return []byte(dispositionNames[i]), nil
}

func (r Reason) index() (int, bool) {
	if r < ReasonOff || r > ReasonUnavailable {
		return 0, false
	}
	return int(r - 1), true
}

// Valid reports whether r is a defined Reason value.
func (r Reason) Valid() bool {
	_, ok := r.index()
	return ok
}

// String returns the canonical wire name for r.
func (r Reason) String() string {
	i, ok := r.index()
	if !ok {
		return fmt.Sprintf("Reason(%d)", r)
	}
	return reasonNames[i]
}

// MarshalText encodes valid Reason values as their canonical wire name.
func (r Reason) MarshalText() ([]byte, error) {
	i, ok := r.index()
	if !ok {
		return nil, fmt.Errorf("impact: invalid reason %d", r)
	}
	return []byte(reasonNames[i]), nil
}

// DispatchStatus conveys whether the dispatch advisor produced ranked scores
// (deferring counterfactual comparison to the selector caller) or terminated
// early with a final Disposition and Reason.
type DispatchStatus struct {
	Scored      bool
	Disposition Disposition
	Reason      Reason
}

// ReasonCount records the evaluation count for one closed-allowlist reason code.
type ReasonCount struct {
	Reason string `json:"reason"`
	Count  uint64 `json:"count"`
}

// SurfaceReport holds non-mutating point-in-time metrics for one surface.
type SurfaceReport struct {
	Surface      string        `json:"surface"`
	Unit         string        `json:"unit"`
	Evaluated    uint64        `json:"evaluated"`
	Consulted    uint64        `json:"consulted"`
	Skipped      uint64        `json:"skipped"`
	Abstained    uint64        `json:"abstained"`
	Guarded      uint64        `json:"guarded"`
	AdviceOnly   uint64        `json:"advice_only"`
	Same         uint64        `json:"same"`
	Changed      uint64        `json:"changed"`
	Unknown      uint64        `json:"unknown"`
	ChangedShare *float64      `json:"changed_share"`
	Reasons      []ReasonCount `json:"reasons"`
}

// Diagnostics exposes bounded anomaly counters when Complete is false.
type Diagnostics struct {
	InvalidEnums uint64 `json:"invalid_enums"`
	Saturated    uint64 `json:"saturated"`
}

// Report is a point-in-time, non-resetting snapshot of all impact surfaces.
type Report struct {
	Schema        string          `json:"schema"`
	StartedAtUnix int64           `json:"started_at_unix"`
	AsOfUnix      int64           `json:"as_of_unix"`
	Coverage      string          `json:"coverage"`
	Complete      bool            `json:"complete"`
	Surfaces      []SurfaceReport `json:"surfaces"`
	Diagnostics   *Diagnostics    `json:"diagnostics,omitempty"`
}

type surfaceBins struct {
	mu        sync.Mutex
	disp      [numDispositions]uint64
	reasons   [numReasons]uint64
	saturated uint64
}

// Recorder maintains fixed-size per-surface disposition and reason counters for
// a single process lifetime. All methods are nil-safe and concurrent-safe.
type Recorder struct {
	startedAtUnix int64
	invalidEnums  atomic.Uint64
	surfaces      [numSurfaces]surfaceBins
}

// New constructs a process-scoped impact Recorder initialized at start.
func New(start time.Time) *Recorder {
	return &Recorder{
		startedAtUnix: unixSeconds(start),
	}
}

func unixSeconds(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

func satAtomicInc(dst *atomic.Uint64) {
	for {
		cur := dst.Load()
		if cur == math.MaxUint64 {
			return
		}
		if dst.CompareAndSwap(cur, cur+1) {
			return
		}
	}
}

func satAdd(a, b uint64) (uint64, bool) {
	if b > math.MaxUint64-a {
		return math.MaxUint64, true
	}
	return a + b, false
}

// Record increments the bin pair (disp, reason) for surface.
// It is nil-safe, allocation-free, and performs no I/O or external locking.
// Unknown enum values or saturating uint64 bins mark subsequent snapshots incomplete.
func (r *Recorder) Record(surface Surface, disp Disposition, reason Reason) {
	if r == nil {
		return
	}
	si, okS := surface.index()
	di, okD := disp.index()
	ri, okR := reason.index()
	if !okS || !okD || !okR {
		satAtomicInc(&r.invalidEnums)
		return
	}
	sb := &r.surfaces[si]
	sb.mu.Lock()
	if sb.disp[di] == math.MaxUint64 || sb.reasons[ri] == math.MaxUint64 {
		if sb.saturated < math.MaxUint64 {
			sb.saturated++
		}
	} else {
		sb.disp[di]++
		sb.reasons[ri]++
	}
	sb.mu.Unlock()
}

// Snapshot returns an isolated, non-resetting point-in-time Report as of now.
// When called on a nil Recorder, it returns a well-formed Report with Complete=false.
func (r *Recorder) Snapshot(now time.Time) Report {
	rows := make([]SurfaceReport, numSurfaces)
	if r == nil {
		for i := range numSurfaces {
			rows[i] = SurfaceReport{
				Surface: surfaceNames[i],
				Unit:    UnitEvaluations,
				Reasons: []ReasonCount{},
			}
		}
		return Report{
			Schema:        Schema,
			StartedAtUnix: 0,
			AsOfUnix:      unixSeconds(now),
			Coverage:      CoverageCurrentProcess,
			Complete:      false,
			Surfaces:      rows,
		}
	}

	var totalSaturated uint64
	var anySumOverflow bool
	for i := range numSurfaces {
		var disp [numDispositions]uint64
		var reasons [numReasons]uint64
		var sat uint64

		sb := &r.surfaces[i]
		sb.mu.Lock()
		disp = sb.disp
		reasons = sb.reasons
		sat = sb.saturated
		sb.mu.Unlock()

		totalSaturated, _ = satAdd(totalSaturated, sat)
		row, sumOverflow := buildSurfaceReport(surfaceNames[i], disp, reasons)
		if sumOverflow {
			anySumOverflow = true
			totalSaturated, _ = satAdd(totalSaturated, 1)
		}
		rows[i] = row
	}

	invalidEnums := r.invalidEnums.Load()
	complete := invalidEnums == 0 && totalSaturated == 0 && !anySumOverflow
	var diag *Diagnostics
	if !complete {
		diag = &Diagnostics{
			InvalidEnums: invalidEnums,
			Saturated:    totalSaturated,
		}
	}

	return Report{
		Schema:        Schema,
		StartedAtUnix: r.startedAtUnix,
		AsOfUnix:      unixSeconds(now),
		Coverage:      CoverageCurrentProcess,
		Complete:      complete,
		Surfaces:      rows,
		Diagnostics:   diag,
	}
}

func buildSurfaceReport(name string, disp [numDispositions]uint64, reasons [numReasons]uint64) (SurfaceReport, bool) {
	var overflow bool
	var consulted uint64
	for i := 1; i < numDispositions; i++ {
		var ov bool
		consulted, ov = satAdd(consulted, disp[i])
		if ov {
			overflow = true
		}
	}
	evaluated, ov := satAdd(disp[0], consulted)
	if ov {
		overflow = true
	}

	same := disp[DispositionSame-1]
	changed := disp[DispositionChanged-1]
	var changedShare *float64
	if same != 0 || changed != 0 {
		v := float64(changed) / (float64(same) + float64(changed))
		changedShare = &v
	}

	reasonList := make([]ReasonCount, 0, numReasons)
	for i, n := range reasons {
		if n == 0 {
			continue
		}
		reasonList = append(reasonList, ReasonCount{
			Reason: reasonNames[i],
			Count:  n,
		})
	}

	return SurfaceReport{
		Surface:      name,
		Unit:         UnitEvaluations,
		Evaluated:    evaluated,
		Consulted:    consulted,
		Skipped:      disp[DispositionSkipped-1],
		Abstained:    disp[DispositionAbstained-1],
		Guarded:      disp[DispositionGuarded-1],
		AdviceOnly:   disp[DispositionAdviceOnly-1],
		Same:         same,
		Changed:      changed,
		Unknown:      disp[DispositionUnknown-1],
		ChangedShare: changedShare,
		Reasons:      reasonList,
	}, overflow
}
