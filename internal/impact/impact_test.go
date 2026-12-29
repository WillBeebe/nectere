package impact

import (
	"bytes"
	"encoding/json"
	"math"
	"sync"
	"testing"
	"time"
)

func TestRecorderDispositionsAndCounts(t *testing.T) {
	start := time.Unix(1700000000, 0).UTC()
	now := start.Add(5 * time.Minute)

	tests := []struct {
		name      string
		disp      Disposition
		reason    Reason
		checkRow  func(t *testing.T, row SurfaceReport)
		consulted uint64
	}{
		{
			name:      "skipped",
			disp:      DispositionSkipped,
			reason:    ReasonOff,
			consulted: 0,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.Skipped != 1 {
					t.Fatalf("Skipped = %d, want 1", row.Skipped)
				}
			},
		},
		{
			name:      "abstained missing_pin counts as consulted",
			disp:      DispositionAbstained,
			reason:    ReasonMissingPin,
			consulted: 1,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.Abstained != 1 {
					t.Fatalf("Abstained = %d, want 1", row.Abstained)
				}
			},
		},
		{
			name:      "guarded",
			disp:      DispositionGuarded,
			reason:    ReasonGuard,
			consulted: 1,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.Guarded != 1 {
					t.Fatalf("Guarded = %d, want 1", row.Guarded)
				}
			},
		},
		{
			name:      "advice_only",
			disp:      DispositionAdviceOnly,
			reason:    ReasonHint,
			consulted: 1,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.AdviceOnly != 1 {
					t.Fatalf("AdviceOnly = %d, want 1", row.AdviceOnly)
				}
			},
		},
		{
			name:      "same",
			disp:      DispositionSame,
			reason:    ReasonNoEffect,
			consulted: 1,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.Same != 1 {
					t.Fatalf("Same = %d, want 1", row.Same)
				}
				if row.ChangedShare == nil || *row.ChangedShare != 0 {
					t.Fatalf("ChangedShare = %v, want 0", row.ChangedShare)
				}
			},
		},
		{
			name:      "changed",
			disp:      DispositionChanged,
			reason:    ReasonDifferent,
			consulted: 1,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.Changed != 1 {
					t.Fatalf("Changed = %d, want 1", row.Changed)
				}
				if row.ChangedShare == nil || *row.ChangedShare != 1 {
					t.Fatalf("ChangedShare = %v, want 1", row.ChangedShare)
				}
			},
		},
		{
			name:      "unknown",
			disp:      DispositionUnknown,
			reason:    ReasonUnavailable,
			consulted: 1,
			checkRow: func(t *testing.T, row SurfaceReport) {
				if row.Unknown != 1 {
					t.Fatalf("Unknown = %d, want 1", row.Unknown)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, surf := range AllSurfaces() {
				rec := New(start)
				rec.Record(surf, tc.disp, tc.reason)
				rep := rec.Snapshot(now)

				if !rep.Complete {
					t.Fatalf("Complete = false, want true")
				}
				if rep.Schema != Schema || rep.Coverage != CoverageCurrentProcess {
					t.Fatalf("unexpected header: %+v", rep)
				}
				if rep.StartedAtUnix != start.Unix() || rep.AsOfUnix != now.Unix() {
					t.Fatalf("unexpected timestamps: started=%d as_of=%d", rep.StartedAtUnix, rep.AsOfUnix)
				}
				if len(rep.Surfaces) != 4 {
					t.Fatalf("len(Surfaces) = %d, want 4", len(rep.Surfaces))
				}

				for _, row := range rep.Surfaces {
					if row.Surface != surf.String() {
						if row.Evaluated != 0 || row.Consulted != 0 || len(row.Reasons) != 0 || row.ChangedShare != nil {
							t.Fatalf("unexpected non-zero sibling surface %q: %+v", row.Surface, row)
						}
						continue
					}
					if row.Evaluated != 1 {
						t.Fatalf("Evaluated = %d, want 1", row.Evaluated)
					}
					if row.Consulted != tc.consulted {
						t.Fatalf("Consulted = %d, want %d", row.Consulted, tc.consulted)
					}
					if row.Unit != UnitEvaluations {
						t.Fatalf("Unit = %q, want %q", row.Unit, UnitEvaluations)
					}
					if len(row.Reasons) != 1 || row.Reasons[0].Reason != tc.reason.String() || row.Reasons[0].Count != 1 {
						t.Fatalf("Reasons = %+v, want [{%s 1}]", row.Reasons, tc.reason.String())
					}
					sum := row.Skipped + row.Abstained + row.Guarded + row.AdviceOnly + row.Same + row.Changed + row.Unknown
					if sum != row.Evaluated {
						t.Fatalf("sum(dispositions)=%d != Evaluated=%d", sum, row.Evaluated)
					}
					tc.checkRow(t, row)
				}
			}
		})
	}
}

func TestRecorderInvalidValuesAndNilSafety(t *testing.T) {
	now := time.Unix(1700000100, 0).UTC()

	// Nil receiver must not panic and must emit well-formed incomplete snapshot.
	var nilRec *Recorder
	nilRec.Record(SurfaceDispatch, DispositionSame, ReasonNoEffect)
	nilRep := nilRec.Snapshot(now)
	if nilRep.Complete {
		t.Fatalf("nil snapshot Complete = true, want false")
	}
	if nilRep.Schema != Schema || nilRep.Coverage != CoverageCurrentProcess || nilRep.AsOfUnix != now.Unix() {
		t.Fatalf("unexpected nil snapshot header: %+v", nilRep)
	}
	wantOrder := []string{"dispatch", "duration", "start_taper", "partner"}
	if len(nilRep.Surfaces) != len(wantOrder) {
		t.Fatalf("len(nilRep.Surfaces) = %d, want 4", len(nilRep.Surfaces))
	}
	for i, wantSurf := range wantOrder {
		if nilRep.Surfaces[i].Surface != wantSurf {
			t.Fatalf("Surfaces[%d].Surface = %q, want %q", i, nilRep.Surfaces[i].Surface, wantSurf)
		}
		if nilRep.Surfaces[i].ChangedShare != nil {
			t.Fatalf("Surfaces[%d].ChangedShare != nil", i)
		}
		if nilRep.Surfaces[i].Reasons == nil {
			t.Fatalf("Surfaces[%d].Reasons = nil, want empty slice", i)
		}
	}

	// Zero-value and out-of-range enums mark Complete=false without polluting bins.
	badCases := []struct {
		name string
		s    Surface
		d    Disposition
		r    Reason
	}{
		{"zero_all", 0, 0, 0},
		{"zero_surface", 0, DispositionSame, ReasonNoEffect},
		{"zero_disp", SurfaceDispatch, 0, ReasonNoEffect},
		{"zero_reason", SurfaceDispatch, DispositionSame, 0},
		{"oob_surface", Surface(99), DispositionSame, ReasonNoEffect},
		{"oob_disp", SurfaceDuration, Disposition(99), ReasonLowEvidence},
		{"oob_reason", SurfacePartner, DispositionGuarded, Reason(99)},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := New(now)
			rec.Record(tc.s, tc.d, tc.r)
			rep := rec.Snapshot(now)
			if rep.Complete {
				t.Fatalf("Complete = true after invalid input %+v", tc)
			}
			if rep.Diagnostics == nil || rep.Diagnostics.InvalidEnums != 1 || rep.Diagnostics.Saturated != 0 {
				t.Fatalf("Diagnostics = %+v, want InvalidEnums=1, Saturated=0", rep.Diagnostics)
			}
			for _, row := range rep.Surfaces {
				if row.Evaluated != 0 || len(row.Reasons) != 0 {
					t.Fatalf("invalid enum polluted surface %q: %+v", row.Surface, row)
				}
			}
		})
	}
}

func TestRecorderSnapshotNonResettingNonMutatingAndIsolation(t *testing.T) {
	t0 := time.Unix(1700000000, 0).UTC()
	r1 := New(t0)
	r2 := New(t0.Add(time.Minute))

	r1.Record(SurfaceDispatch, DispositionSame, ReasonNoEffect)
	r1.Record(SurfaceDispatch, DispositionChanged, ReasonDifferent)
	r2.Record(SurfacePartner, DispositionSkipped, ReasonIneligible)

	snap1 := r1.Snapshot(t0.Add(time.Second))
	// Mutate returned slice, share pointer, and reason slice in caller.
	snap1.Surfaces[0].Changed = 999
	snap1.Surfaces[0].Evaluated = 999
	*snap1.Surfaces[0].ChangedShare = 0.99
	snap1.Surfaces[0].Reasons[0].Count = 999
	snap1.Surfaces[0] = SurfaceReport{}

	snap2 := r1.Snapshot(t0.Add(2 * time.Second))
	if snap2.Surfaces[0].Evaluated != 2 || snap2.Surfaces[0].Same != 1 || snap2.Surfaces[0].Changed != 1 {
		t.Fatalf("snapshot mutation or reset leaked: %+v", snap2.Surfaces[0])
	}
	if snap2.Surfaces[0].ChangedShare == nil || *snap2.Surfaces[0].ChangedShare != 0.5 {
		t.Fatalf("ChangedShare = %v, want 0.5", snap2.Surfaces[0].ChangedShare)
	}
	if len(snap2.Surfaces[0].Reasons) != 2 || snap2.Surfaces[0].Reasons[0].Count != 1 || snap2.Surfaces[0].Reasons[1].Count != 1 {
		t.Fatalf("Reasons mutated: %+v", snap2.Surfaces[0].Reasons)
	}
	if snap2.Surfaces[3].Evaluated != 0 {
		t.Fatalf("r2 leaked into r1 partner surface: %+v", snap2.Surfaces[3])
	}

	snapOther := r2.Snapshot(t0.Add(2 * time.Minute))
	if snapOther.Surfaces[0].Evaluated != 0 || snapOther.Surfaces[3].Skipped != 1 {
		t.Fatalf("r1 leaked into r2: %+v", snapOther.Surfaces)
	}
}

func TestRecorderOverflowSaturation(t *testing.T) {
	t0 := time.Unix(1700000000, 0).UTC()

	t.Run("disposition_bin_saturated", func(t *testing.T) {
		rec := New(t0)
		rec.surfaces[SurfaceDispatch-1].disp[DispositionChanged-1] = math.MaxUint64
		rec.Record(SurfaceDispatch, DispositionChanged, ReasonDifferent)

		rep := rec.Snapshot(t0)
		if rep.Complete {
			t.Fatalf("Complete = true after bin saturation")
		}
		if rep.Diagnostics == nil || rep.Diagnostics.Saturated != 1 {
			t.Fatalf("Diagnostics = %+v, want Saturated=1", rep.Diagnostics)
		}
		if rep.Surfaces[0].Changed != math.MaxUint64 {
			t.Fatalf("Changed = %d, want MaxUint64 (must not wrap)", rep.Surfaces[0].Changed)
		}
	})

	t.Run("reason_bin_saturated", func(t *testing.T) {
		rec := New(t0)
		rec.surfaces[SurfaceDuration-1].reasons[ReasonLowEvidence-1] = math.MaxUint64
		rec.Record(SurfaceDuration, DispositionAbstained, ReasonLowEvidence)

		rep := rec.Snapshot(t0)
		if rep.Complete {
			t.Fatalf("Complete = true after reason saturation")
		}
		if rep.Diagnostics == nil || rep.Diagnostics.Saturated != 1 {
			t.Fatalf("Diagnostics = %+v, want Saturated=1", rep.Diagnostics)
		}
		if rep.Surfaces[1].Abstained != 0 {
			t.Fatalf("Abstained = %d, want 0 when paired increment saturated", rep.Surfaces[1].Abstained)
		}
	})

	t.Run("sum_overflow_across_bins", func(t *testing.T) {
		rec := New(t0)
		rec.surfaces[SurfaceStartTaper-1].disp[DispositionAdviceOnly-1] = math.MaxUint64/2 + 1
		rec.surfaces[SurfaceStartTaper-1].disp[DispositionSame-1] = math.MaxUint64/2 + 1

		rep := rec.Snapshot(t0)
		if rep.Complete {
			t.Fatalf("Complete = true after sum overflow")
		}
		row := rep.Surfaces[2]
		if row.Consulted != math.MaxUint64 || row.Evaluated != math.MaxUint64 {
			t.Fatalf("Consulted=%d Evaluated=%d, want MaxUint64", row.Consulted, row.Evaluated)
		}
		if row.ChangedShare == nil || *row.ChangedShare != 0 {
			t.Fatalf("ChangedShare = %v, want 0 (without integer overflow)", row.ChangedShare)
		}
	})
}

func TestRecorderJSONWireContractAndZeroDenominators(t *testing.T) {
	t0 := time.Unix(1700000000, 0).UTC()
	rec := New(t0)

	// Record every single reason code across surfaces to verify ordering and wire keys.
	rec.Record(SurfaceDispatch, DispositionSkipped, ReasonOff)
	rec.Record(SurfaceDispatch, DispositionAbstained, ReasonMissingPin)
	rec.Record(SurfaceDispatch, DispositionAbstained, ReasonStale)
	rec.Record(SurfaceDispatch, DispositionAbstained, ReasonInvalid)
	rec.Record(SurfaceDispatch, DispositionAbstained, ReasonTie)
	rec.Record(SurfaceDispatch, DispositionUnknown, ReasonUnavailable)

	rec.Record(SurfaceDuration, DispositionSame, ReasonNoEffect)
	rec.Record(SurfaceDuration, DispositionChanged, ReasonDifferent)

	rec.Record(SurfaceStartTaper, DispositionAdviceOnly, ReasonHint)
	rec.Record(SurfacePartner, DispositionSkipped, ReasonIneligible)
	rec.Record(SurfacePartner, DispositionAbstained, ReasonLowEvidence)
	rec.Record(SurfacePartner, DispositionGuarded, ReasonGuard)

	b1, err := json.Marshal(rec.Snapshot(t0.Add(10 * time.Second)))
	if err != nil {
		t.Fatalf("json.Marshal #1: %v", err)
	}
	b2, err := json.Marshal(rec.Snapshot(t0.Add(10 * time.Second)))
	if err != nil {
		t.Fatalf("json.Marshal #2: %v", err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("non-deterministic JSON:\n%s\n!=\n%s", b1, b2)
	}

	var decoded map[string]any
	if err := json.Unmarshal(b1, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded["schema"] != Schema || decoded["coverage"] != CoverageCurrentProcess || decoded["complete"] != true {
		t.Fatalf("unexpected decoded top-level: %v", decoded)
	}
	if _, hasDiag := decoded["diagnostics"]; hasDiag {
		t.Fatalf("clean report should omit diagnostics, got %v", decoded["diagnostics"])
	}

	surfaces, ok := decoded["surfaces"].([]any)
	if !ok || len(surfaces) != 4 {
		t.Fatalf("surfaces = %T len=%d, want 4", decoded["surfaces"], len(surfaces))
	}
	// Dispatch has same=0, changed=0 -> changed_share must be present and JSON null (never 0 or omitted).
	dispatchRow := surfaces[0].(map[string]any)
	shareVal, hasShare := dispatchRow["changed_share"]
	if !hasShare || shareVal != nil {
		t.Fatalf("dispatch changed_share = (%v, exists=%v), want JSON null", shareVal, hasShare)
	}
	if dispatchRow["evaluated"].(float64) != 6 || dispatchRow["consulted"].(float64) != 5 {
		t.Fatalf("dispatch evaluated/consulted = %v/%v, want 6/5", dispatchRow["evaluated"], dispatchRow["consulted"])
	}

	// Verify all 12 reason codes were covered cleanly across the surfaces.
	seenReasons := map[string]bool{}
	for _, rawRow := range surfaces {
		row := rawRow.(map[string]any)
		for _, rr := range row["reasons"].([]any) {
			rm := rr.(map[string]any)
			seenReasons[rm["reason"].(string)] = true
		}
	}
	for _, wantReason := range AllReasons() {
		if !seenReasons[wantReason.String()] {
			t.Fatalf("missing reason code %q in wire test", wantReason.String())
		}
	}
}

func TestRecorderConcurrentRaceAndInvariants(t *testing.T) {
	t0 := time.Unix(1700000000, 0).UTC()
	rec := New(t0)

	const workers = 8
	const iters = 400
	var wg sync.WaitGroup
	wg.Add(workers + 2)

	surfs := AllSurfaces()
	disps := AllDispositions()
	reasons := AllReasons()

	for g := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				s := surfs[(id+i)%len(surfs)]
				d := disps[(id*3+i)%len(disps)]
				r := reasons[(id*5+i)%len(reasons)]
				rec.Record(s, d, r)
			}
		}(g)
	}
	for range 2 {
		go func() {
			defer wg.Done()
			for i := range iters {
				rep := rec.Snapshot(t0.Add(time.Duration(i) * time.Millisecond))
				for _, row := range rep.Surfaces {
					if row.Evaluated != row.Skipped+row.Consulted {
						t.Errorf("surface %q: Evaluated=%d != Skipped+Consulted (%d+%d)", row.Surface, row.Evaluated, row.Skipped, row.Consulted)
					}
					var reasonSum uint64
					for _, rc := range row.Reasons {
						reasonSum += rc.Count
					}
					if reasonSum != row.Evaluated {
						t.Errorf("surface %q: reasonSum=%d != Evaluated=%d", row.Surface, reasonSum, row.Evaluated)
					}
				}
			}
		}()
	}
	wg.Wait()

	final := rec.Snapshot(t0.Add(time.Second))
	if !final.Complete {
		t.Fatalf("final Complete = false, diagnostics = %+v", final.Diagnostics)
	}
	var total uint64
	for _, row := range final.Surfaces {
		total += row.Evaluated
	}
	if total != workers*iters {
		t.Fatalf("total evaluated = %d, want %d", total, workers*iters)
	}
}

func TestDispatchStatusContract(t *testing.T) {
	scored := DispatchStatus{Scored: true}
	if !scored.Scored {
		t.Fatal("expected Scored=true")
	}
	terminal := DispatchStatus{
		Scored:      false,
		Disposition: DispositionAbstained,
		Reason:      ReasonMissingPin,
	}
	if terminal.Scored || !terminal.Disposition.Valid() || !terminal.Reason.Valid() {
		t.Fatalf("unexpected terminal DispatchStatus: %+v", terminal)
	}
}

func BenchmarkRecorderRecord(b *testing.B) {
	rec := New(time.Unix(1700000000, 0).UTC())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.Record(SurfaceDispatch, DispositionSame, ReasonNoEffect)
	}
}

func BenchmarkRecorderRecordParallel(b *testing.B) {
	rec := New(time.Unix(1700000000, 0).UTC())
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rec.Record(SurfaceDispatch, DispositionChanged, ReasonDifferent)
		}
	})
}
