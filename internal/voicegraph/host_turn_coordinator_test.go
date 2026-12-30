package voicegraph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type memDedupStore struct {
	mu   sync.Mutex
	seen map[string]bool
}

func newMemDedupStore() *memDedupStore {
	return &memDedupStore{seen: make(map[string]bool)}
}

func (m *memDedupStore) Seen(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seen[key]
}

func (m *memDedupStore) Mark(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seen[key] = true
}

func TestHostTurnCoordinatorValidationAndAuthority(t *testing.T) {
	vs, err := NewVoiceSession("swm-host")
	if err != nil {
		t.Fatal(err)
	}
	allow := func(_ context.Context, req TurnAuthRequest) error {
		if req.SwarmID != "swm-host" || req.CallerID != "op-1" {
			return errors.New("denied")
		}
		return nil
	}

	// Constructor fails closed on missing/mismatched swarm, session, authorizer, or malformed IDs.
	otherVS, _ := NewVoiceSession("swm-other")
	for _, tc := range []struct {
		name string
		cfg  HostTurnCoordinatorConfig
		want error
	}{
		{"empty_swarm", HostTurnCoordinatorConfig{Session: vs, Authorizer: allow}, ErrUnauthorizedTurn},
		{"nil_session", HostTurnCoordinatorConfig{SwarmID: "swm-host", Authorizer: allow}, ErrUnauthorizedTurn},
		{"mismatched_session", HostTurnCoordinatorConfig{SwarmID: "swm-host", Session: otherVS, Authorizer: allow}, ErrUnauthorizedTurn},
		{"nil_authorizer", HostTurnCoordinatorConfig{SwarmID: "swm-host", Session: vs}, ErrUnauthorizedTurn},
		{"bad_session_id", HostTurnCoordinatorConfig{SwarmID: "swm-host", Session: vs, Authorizer: allow, SessionID: "bad/id"}, ErrInvalidTurnObservation},
		{"bad_turn_id", HostTurnCoordinatorConfig{SwarmID: "swm-host", Session: vs, Authorizer: allow, TurnID: "bad id"}, ErrInvalidTurnObservation},
	} {
		t.Run("new_"+tc.name, func(t *testing.T) {
			if _, err := NewHostTurnCoordinator(tc.cfg); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}

	coord, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
		SwarmID:    "swm-host",
		Session:    vs,
		Authorizer: allow,
		SessionID:  "sess-1",
		TurnID:     "turn-1",
		Epoch:      1,
	})
	if err != nil {
		t.Fatal(err)
	}

	tasks := []string{"spec", "api_build", "auth_tests", "release"}
	var effects atomic.Int32
	apply := func(FrameResult) { effects.Add(1) }

	// Invalid observations fail closed with zero effects.
	for _, tc := range []struct {
		name string
		obs  HostTurnObservation
		want error
	}{
		{"empty_kind", HostTurnObservation{Kind: "", Revision: 1, Caption: "hold spec"}, ErrInvalidTurnObservation},
		{"raw_say_kind", HostTurnObservation{Kind: ObservationKind("say"), Revision: 1, Caption: "hold spec"}, ErrInvalidTurnObservation},
		{"raw_heard_kind", HostTurnObservation{Kind: ObservationKind("heard"), Revision: 1, Caption: "hold spec"}, ErrInvalidTurnObservation},
		{"neg_revision", HostTurnObservation{Kind: ObservationFinal, Revision: -1, Caption: "hold spec"}, ErrInvalidTurnObservation},
		{"oversized_caption", HostTurnObservation{Kind: ObservationFinal, Revision: 1, Caption: strings.Repeat("a", maxHostCaptionBytes+1)}, ErrInvalidTurnObservation},
		{"invalid_utf8", HostTurnObservation{Kind: ObservationFinal, Revision: 1, Caption: "\xff\xfe"}, ErrInvalidTurnObservation},
		{"nul_byte", HostTurnObservation{Kind: ObservationFinal, Revision: 1, Caption: "hold\x00spec"}, ErrInvalidTurnObservation},
		{"wrong_session", HostTurnObservation{SessionID: "sess-2", Kind: ObservationFinal, Revision: 1, Caption: "hold spec"}, ErrVoiceStale},
		{"wrong_turn", HostTurnObservation{TurnID: "turn-2", Kind: ObservationFinal, Revision: 1, Caption: "hold spec"}, ErrVoiceStale},
		{"wrong_epoch", HostTurnObservation{Epoch: 9, Kind: ObservationFinal, Revision: 1, Caption: "hold spec"}, ErrStaleTurnEpoch},
		{"empty_final", HostTurnObservation{Kind: ObservationFinal, Revision: 1, Caption: "   "}, ErrEmptyTurnCaption},
	} {
		t.Run("obs_"+tc.name, func(t *testing.T) {
			if _, err := coord.Observe(t.Context(), "op-1", tc.obs, Continuation{}, tasks, apply); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}
	if effects.Load() != 0 {
		t.Fatalf("invalid observations produced %d effects", effects.Load())
	}

	// Partial can request preview ONLY (even when caption says "cancel that"); apply is never invoked.
	p1, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		SessionID: "sess-1", TurnID: "turn-1", Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "cancel that",
	}, Continuation{}, tasks, apply)
	if err != nil || p1.Kind != "part" || p1.Committed || p1.Canceled || effects.Load() != 0 {
		t.Fatalf("partial cancel-text unexpected: out=%+v err=%v effects=%d", p1, err, effects.Load())
	}

	// Revise preview to a real edit.
	p2, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		SessionID: "sess-1", TurnID: "turn-1", Epoch: 1, Revision: 2, Kind: ObservationPartial, Caption: "hold auth tests",
	}, p1.Continuation, tasks, apply)
	if err != nil || p2.Kind != "part" || p2.Committed || effects.Load() != 0 {
		t.Fatalf("partial 2 unexpected: out=%+v err=%v effects=%d", p2, err, effects.Load())
	}

	// Discard preview, then attempt a stale "end" carrying p2.Continuation:
	// MUST fail closed with ErrVoiceStale and NEVER become an independent "say".
	if _, err := coord.DiscardPreview(t.Context(), "revoke"); err != nil {
		t.Fatalf("DiscardPreview: %v", err)
	}
	staleEnd, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		SessionID: "sess-1", TurnID: "turn-1", Epoch: 1, Revision: 3, Kind: ObservationFinal, Caption: "hold auth tests",
	}, p2.Continuation, tasks, apply)
	if !errors.Is(err, ErrVoiceStale) || !staleEnd.Stale || staleEnd.Committed || effects.Load() != 0 {
		t.Fatalf("stale end after discard must not become say: out=%+v err=%v effects=%d", staleEnd, err, effects.Load())
	}

	// Fresh final without stale continuation succeeds as "say".
	fin, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		SessionID: "sess-1", TurnID: "turn-1", Epoch: 1, Revision: 3, Kind: ObservationFinal, Caption: "hold auth tests",
	}, Continuation{}, tasks, apply)
	if err != nil || fin.Kind != "say" || !fin.Committed || effects.Load() != 1 {
		t.Fatalf("final say unexpected: out=%+v err=%v effects=%d", fin, err, effects.Load())
	}

	// Summary omits raw caption text.
	rawSum, err := json.Marshal(coord.Summary())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawSum), "auth") || strings.Contains(string(rawSum), "hold") || strings.Contains(string(rawSum), "cancel that") {
		t.Fatalf("HostTurnSummary leaked raw caption: %s", rawSum)
	}
}

func TestHostTurnCoordinatorBoundedHistoryAndRestartDedup(t *testing.T) {
	store := newMemDedupStore()
	allow := func(context.Context, TurnAuthRequest) error { return nil }
	tasks := []string{"spec", "api_build"}

	vs1, err := NewVoiceSession("swm-restart")
	if err != nil {
		t.Fatal(err)
	}
	c1, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
		SwarmID:    "swm-restart",
		Session:    vs1,
		Authorizer: allow,
		DedupStore: store,
		SessionID:  "sess-r",
		TurnID:     "turn-1",
		Epoch:      1,
		MaxHistory: 2,
	})
	if err != nil {
		t.Fatal(err)
	}

	var effects atomic.Int32
	apply := func(FrameResult) { effects.Add(1) }

	// Commit 4 turns across epochs 1..4 so RAM ring (MaxHistory=2) evicts oldest entries.
	for i := 1; i <= 4; i++ {
		if i > 1 {
			if err := c1.ResetTurn(uint64(i), fmt.Sprintf("turn-%d", i)); err != nil {
				t.Fatalf("ResetTurn(%d): %v", i, err)
			}
		}
		out, err := c1.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: uint64(i), Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, apply)
		if err != nil || !out.Committed {
			t.Fatalf("turn %d failed: out=%+v err=%v", i, out, err)
		}
	}
	if effects.Load() != 4 {
		t.Fatalf("effects=%d, want 4", effects.Load())
	}
	if len(c1.appliedKeys) != 2 || len(c1.appliedSeq) != 2 {
		t.Fatalf("applied ledger not bounded to 2: map=%d seq=%d", len(c1.appliedKeys), len(c1.appliedSeq))
	}

	// Cancel 3 turns to confirm canceledSet is also bounded to MaxHistory=2.
	for i := 5; i <= 7; i++ {
		if err := c1.ResetTurn(uint64(i), fmt.Sprintf("turn-%d", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := c1.CancelTurn(t.Context(), "stop"); err != nil {
			t.Fatal(err)
		}
	}
	if len(c1.canceledSet) != 2 || len(c1.canceledSeq) != 2 {
		t.Fatalf("canceled ledger not bounded to 2: map=%d seq=%d", len(c1.canceledSet), len(c1.canceledSeq))
	}

	// Simulate process restart with a brand-new coordinator backed by the same TurnDedupStore,
	// replaying even the earliest RAM-evicted turn (turn-1, epoch 1, rev 1).
	vs2, err := NewVoiceSession("swm-restart")
	if err != nil {
		t.Fatal(err)
	}
	c2, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
		SwarmID:    "swm-restart",
		Session:    vs2,
		Authorizer: allow,
		DedupStore: store,
		SessionID:  "sess-r",
		TurnID:     "turn-1",
		Epoch:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	dup, err := c2.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
	}, Continuation{}, tasks, apply)
	if !errors.Is(err, ErrDuplicateTurnEffect) || !dup.Duplicate || effects.Load() != 4 {
		t.Fatalf("restart replay must be rejected via dedup store: out=%+v err=%v effects=%d", dup, err, effects.Load())
	}
}

func TestHostTurnCoordinatorUncertaintyAndReviewGate(t *testing.T) {
	allow := func(context.Context, TurnAuthRequest) error { return nil }
	tasks := []string{"spec", "ui_build", "auth_tests"}

	t.Run("mark_response_lost_blocks_blind_retry_until_inspect_and_reset", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-unc")
		c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-unc", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		var effects atomic.Int32
		c.MarkResponseLost()
		out, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, func(FrameResult) { effects.Add(1) })
		if !errors.Is(err, ErrUncertainTurnOutcome) || !out.Uncertain || effects.Load() != 0 {
			t.Fatalf("expected ErrUncertainTurnOutcome: out=%+v err=%v effects=%d", out, err, effects.Load())
		}
		insp := c.InspectTurnOutcome("t1", 1, 1)
		if !insp.OutcomeUncertain || !insp.Finalized || insp.Applied {
			t.Fatalf("unexpected inspection: %+v", insp)
		}
		// Advancing to next epoch clears active uncertainty.
		if err := c.ResetTurn(2, "t2"); err != nil {
			t.Fatal(err)
		}
		fin, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 2, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, func(FrameResult) { effects.Add(1) })
		if err != nil || !fin.Committed || effects.Load() != 1 {
			t.Fatalf("post-reset turn failed: out=%+v err=%v effects=%d", fin, err, effects.Load())
		}
	})

	t.Run("panic_during_apply_marks_uncertain_and_records_dedup", func(t *testing.T) {
		store := newMemDedupStore()
		vs, _ := NewVoiceSession("swm-panic")
		c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-panic", Session: vs, Authorizer: allow, DedupStore: store, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		var calls atomic.Int32
		func() {
			defer func() { _ = recover() }()
			_, _ = c.Observe(t.Context(), "op-1", HostTurnObservation{
				Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
			}, Continuation{}, tasks, func(FrameResult) {
				calls.Add(1)
				panic("simulated crash mid-apply")
			})
		}()
		insp := c.InspectTurnOutcome("t1", 1, 1)
		if !insp.OutcomeUncertain || !insp.Applied || !insp.Finalized {
			t.Fatalf("expected uncertain+applied+finalized after panic, got %+v", insp)
		}
		if _, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, func(FrameResult) { calls.Add(1) }); !errors.Is(err, ErrUncertainTurnOutcome) || calls.Load() != 1 {
			t.Fatalf("retry after panic must fail closed with ErrUncertainTurnOutcome: err=%v calls=%d", err, calls.Load())
		}
	})

	t.Run("pre_sign_cancel_does_not_mark_uncertain", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-pre")
		c, _ := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-pre", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := c.Observe(cctx, "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v, want context.Canceled", err)
		}
		if c.Summary().OutcomeUncertain || c.Summary().Finalized {
			t.Fatalf("pre-sign cancel must not mark uncertain/finalized: %+v", c.Summary())
		}
	})

	t.Run("require_review_holds_mismatch_and_non_reversible_in_preview", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-rev")
		c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-rev", Session: vs, Authorizer: allow, RequireReview: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		var effects atomic.Int32
		apply := func(FrameResult) { effects.Add(1) }

		// Standalone final without matching preview is held in preview for review.
		r1, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold auth tests",
		}, Continuation{}, tasks, apply)
		if err != nil || r1.Committed || !r1.ReviewRequired || r1.Kind != "part" || effects.Load() != 0 {
			t.Fatalf("expected review hold on unmatched final: out=%+v err=%v effects=%d", r1, err, effects.Load())
		}

		// Discard held preview and verify non-reversible "skip" stays held even when matching preview.
		if _, err := c.DiscardPreview(t.Context(), "discard unconfirmed"); err != nil {
			t.Fatal(err)
		}
		if err := c.ResetTurn(2, "t2"); err != nil {
			t.Fatal(err)
		}
		ps, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 2, Revision: 1, Kind: ObservationPartial, Caption: "skip ui build",
		}, Continuation{}, tasks, apply)
		if err != nil {
			t.Fatal(err)
		}
		rs, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 2, Revision: 2, Kind: ObservationFinal, Caption: "skip ui build",
		}, ps.Continuation, tasks, apply)
		if err != nil || rs.Committed || !rs.ReviewRequired || effects.Load() != 0 {
			t.Fatalf("skip must require review: out=%+v err=%v effects=%d", rs, err, effects.Load())
		}

		// Discard held skip preview and verify matching reversible preview + final commits once.
		if _, err := c.DiscardPreview(t.Context(), "discard unconfirmed"); err != nil {
			t.Fatal(err)
		}
		if err := c.ResetTurn(3, "t3"); err != nil {
			t.Fatal(err)
		}
		ph, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 3, Revision: 1, Kind: ObservationPartial, Caption: "hold auth tests",
		}, Continuation{}, tasks, apply)
		if err != nil {
			t.Fatal(err)
		}
		fh, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 3, Revision: 2, Kind: ObservationFinal, Caption: "hold auth tests",
		}, ph.Continuation, tasks, apply)
		if err != nil || !fh.Committed || fh.ReviewRequired || effects.Load() != 1 {
			t.Fatalf("matching reversible hold should commit: out=%+v err=%v effects=%d", fh, err, effects.Load())
		}
	})
}

func TestHostTurnCoordinatorConcurrentRaceAndCancelObservation(t *testing.T) {
	vs, _ := NewVoiceSession("swm-race")
	allow := func(context.Context, TurnAuthRequest) error { return nil }
	c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
		SwarmID: "swm-race", Session: vs, Authorizer: allow,
	})
	if err != nil {
		t.Fatal(err)
	}
	tasks := []string{"spec"}
	p1, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold spec",
	}, Continuation{}, tasks, nil)
	if err != nil {
		t.Fatal(err)
	}
	var winners, effects atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
				Epoch: 1, Revision: 2, Kind: ObservationFinal, Caption: "hold spec",
			}, p1.Continuation, tasks, func(FrameResult) { effects.Add(1) })
			if err == nil && out.Committed {
				winners.Add(1)
			}
			_ = c.Summary()
			_ = c.Continuation()
		}()
	}
	wg.Wait()
	if winners.Load() != 1 || effects.Load() != 1 {
		t.Fatalf("winners=%d effects=%d, want 1/1", winners.Load(), effects.Load())
	}

	// Explicit ObservationCancel seals a new turn.
	if err := c.ResetTurn(2, "t2"); err != nil {
		t.Fatal(err)
	}
	can, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 2, Revision: 1, Kind: ObservationCancel,
	}, Continuation{}, tasks, nil)
	if err != nil || !can.Canceled {
		t.Fatalf("ObservationCancel failed: out=%+v err=%v", can, err)
	}
	if _, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 2, Revision: 2, Kind: ObservationFinal, Caption: "hold spec",
	}, Continuation{}, tasks, nil); !errors.Is(err, ErrTurnCanceled) {
		t.Fatalf("post-cancel err=%v, want ErrTurnCanceled", err)
	}
}

func TestHostTurnCoordinatorContinuationLifecycle(t *testing.T) {
	allow := func(context.Context, TurnAuthRequest) error { return nil }
	tasks := []string{"spec", "api_build", "auth_tests"}

	t.Run("foreign_replacement_survives_discard_and_cancel", func(t *testing.T) {
		for _, mode := range []string{"discard", "cancel"} {
			t.Run(mode, func(t *testing.T) {
				vs, err := NewVoiceSession("swm-foreign")
				if err != nil {
					t.Fatal(err)
				}
				c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
					SwarmID: "swm-foreign", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "tA", Epoch: 1,
				})
				if err != nil {
					t.Fatal(err)
				}
				pA, err := c.Observe(t.Context(), "op-a", HostTurnObservation{
					Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold spec",
				}, Continuation{}, tasks, nil)
				if err != nil || pA.Continuation.DraftID == "" {
					t.Fatalf("pA failed: out=%+v err=%v", pA, err)
				}
				// Foreign writer B revises the session draft directly.
				fB, err := vs.Submit("part", GraphEdit{Op: "hold", Task: "api_build", Provisional: true})
				if err != nil || fB.Continuation.DraftID == pA.Continuation.DraftID {
					t.Fatalf("foreign submit B failed: frame=%+v err=%v", fB, err)
				}
				if mode == "discard" {
					out, err := c.DiscardPreview(t.Context(), "stale discard")
					if !errors.Is(err, ErrVoiceStale) || !out.Stale {
						t.Fatalf("DiscardPreview err=%v out=%+v, want ErrVoiceStale", err, out)
					}
				} else {
					out, err := c.CancelTurn(t.Context(), "stale cancel")
					if !errors.Is(err, ErrVoiceStale) || !out.Stale || !out.Canceled {
						t.Fatalf("CancelTurn err=%v out=%+v, want ErrVoiceStale+Canceled", err, out)
					}
					if _, err := c.Observe(t.Context(), "op-a", HostTurnObservation{
						Epoch: 1, Revision: 2, Kind: ObservationFinal, Caption: "hold spec",
					}, Continuation{}, tasks, nil); !errors.Is(err, ErrTurnCanceled) {
						t.Fatalf("post-cancel final err=%v, want ErrTurnCanceled", err)
					}
				}
				if c.Continuation() != (Continuation{}) {
					t.Fatalf("stale local continuation should be cleared, got %+v", c.Continuation())
				}
				draft := vs.Draft()
				if draft == nil || draft.Task != "api_build" {
					t.Fatalf("foreign draft B was clobbered: draft=%+v", draft)
				}
			})
		}
	})

	t.Run("reset_with_active_preview_closes_own_draft_and_allows_fresh_turn", func(t *testing.T) {
		vs, err := NewVoiceSession("swm-reset-preview")
		if err != nil {
			t.Fatal(err)
		}
		c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-reset-preview", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		p1, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold spec",
		}, Continuation{}, tasks, nil)
		if err != nil || vs.Draft() == nil {
			t.Fatalf("p1 failed: out=%+v err=%v draft=%+v", p1, err, vs.Draft())
		}
		if err := c.ResetTurn(2, "t2"); err != nil {
			t.Fatalf("ResetTurn with active preview failed: %v", err)
		}
		if vs.Draft() != nil || c.Continuation() != (Continuation{}) {
			t.Fatalf("expected closed draft after ResetTurn: draft=%+v cont=%+v", vs.Draft(), c.Continuation())
		}
		var effects atomic.Int32
		fin, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 2, Revision: 1, Kind: ObservationFinal, Caption: "hold auth tests",
		}, Continuation{}, tasks, func(FrameResult) { effects.Add(1) })
		if err != nil || !fin.Committed || fin.Kind != "say" || effects.Load() != 1 {
			t.Fatalf("fresh turn after reset failed: out=%+v err=%v effects=%d", fin, err, effects.Load())
		}
	})

	t.Run("reset_with_foreign_replacement_preserves_foreign_draft", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-reset-foreign")
		c, _ := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-reset-foreign", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		if _, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold spec",
		}, Continuation{}, tasks, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := vs.Submit("part", GraphEdit{Op: "hold", Task: "api_build", Provisional: true}); err != nil {
			t.Fatal(err)
		}
		if err := c.ResetTurn(2, "t2"); err != nil {
			t.Fatalf("ResetTurn err=%v", err)
		}
		if draft := vs.Draft(); draft == nil || draft.Task != "api_build" {
			t.Fatalf("foreign draft clobbered by ResetTurn: %+v", draft)
		}
	})

	t.Run("reset_refuses_and_preserves_binding_when_session_busy", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-reset-busy")
		c, _ := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-reset-busy", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		p1, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold spec",
		}, Continuation{}, tasks, nil)
		if err != nil {
			t.Fatal(err)
		}
		for range cap(vs.admitted) {
			vs.admitted <- struct{}{}
		}
		err = c.ResetTurn(2, "t2")
		for range cap(vs.admitted) {
			<-vs.admitted
		}
		if !errors.Is(err, ErrVoiceBusy) || c.Epoch() != 1 || c.Continuation() != p1.Continuation {
			t.Fatalf("busy ResetTurn: err=%v epoch=%d cont=%+v", err, c.Epoch(), c.Continuation())
		}
		if err := c.ResetTurn(2, "t2"); err != nil || vs.Draft() != nil {
			t.Fatalf("retry ResetTurn after busy cleared failed: err=%v draft=%+v", err, vs.Draft())
		}
	})

	t.Run("canceled_context_cancel_preserves_binding_blocks_finals_and_allows_cleanup", func(t *testing.T) {
		vs, err := NewVoiceSession("swm-ctx-cleanup")
		if err != nil {
			t.Fatal(err)
		}
		c, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-ctx-cleanup", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		p1, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold spec",
		}, Continuation{}, tasks, nil)
		if err != nil {
			t.Fatal(err)
		}
		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		out, err := c.CancelTurn(cctx, "aborted cancel")
		if !errors.Is(err, context.Canceled) || !out.Canceled {
			t.Fatalf("CancelTurn with canceled ctx: out=%+v err=%v, want Canceled+context.Canceled", out, err)
		}
		// Binding is preserved so the still-open session draft can be cleaned up.
		if c.Continuation() != p1.Continuation || vs.Draft() == nil {
			t.Fatalf("binding dropped or draft unexpectedly absent: cont=%+v draft=%+v", c.Continuation(), vs.Draft())
		}
		// Finals remain permanently blocked on the canceled turn.
		var effects atomic.Int32
		if _, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 1, Revision: 2, Kind: ObservationFinal, Caption: "hold spec",
		}, p1.Continuation, tasks, func(FrameResult) { effects.Add(1) }); !errors.Is(err, ErrTurnCanceled) || effects.Load() != 0 {
			t.Fatalf("final after failed cancel must be blocked: err=%v effects=%d", err, effects.Load())
		}
		// Cleanup via DiscardPreview with a live context closes the draft.
		cleanOut, err := c.DiscardPreview(t.Context(), "cleanup")
		if err != nil || cleanOut.Kind != "cancel" || vs.Draft() != nil || c.Continuation() != (Continuation{}) {
			t.Fatalf("cleanup DiscardPreview failed: out=%+v err=%v draft=%+v cont=%+v", cleanOut, err, vs.Draft(), c.Continuation())
		}
		// Next turn succeeds cleanly.
		if err := c.ResetTurn(2, "t2"); err != nil {
			t.Fatal(err)
		}
		fin, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			Epoch: 2, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, func(FrameResult) { effects.Add(1) })
		if err != nil || !fin.Committed || effects.Load() != 1 {
			t.Fatalf("fresh turn after cleanup failed: out=%+v err=%v effects=%d", fin, err, effects.Load())
		}
	})

	t.Run("cancel_after_mark_response_lost_preserves_uncertainty", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-unc-cancel")
		c, _ := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-unc-cancel", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		c.MarkResponseLost()

		// ObservationCancel must not overwrite outcomeUncertain or mark canceled.
		oc, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			SessionID: "s1", TurnID: "t1", Epoch: 1, Revision: 2, Kind: ObservationCancel,
		}, Continuation{}, tasks, nil)
		if !errors.Is(err, ErrUncertainTurnOutcome) || !oc.Uncertain || oc.Canceled {
			t.Fatalf("Observe(Cancel) after MarkResponseLost: out=%+v err=%v", oc, err)
		}
		// Direct CancelTurn must also fail with ErrUncertainTurnOutcome without flipping canceled.
		ct, err := c.CancelTurn(t.Context(), "stop")
		if !errors.Is(err, ErrUncertainTurnOutcome) || !ct.Uncertain || ct.Canceled {
			t.Fatalf("CancelTurn after MarkResponseLost: out=%+v err=%v", ct, err)
		}
		// Retry final still returns ErrUncertainTurnOutcome, not ErrTurnCanceled.
		if fin, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			SessionID: "s1", TurnID: "t1", Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, nil); !errors.Is(err, ErrUncertainTurnOutcome) || !fin.Uncertain || fin.Canceled {
			t.Fatalf("retry final after cancel: out=%+v err=%v", fin, err)
		}
		insp := c.InspectTurnOutcome("t1", 1, 1)
		if !insp.OutcomeUncertain || insp.Canceled {
			t.Fatalf("inspection after cancel must preserve uncertainty without canceled: %+v", insp)
		}
	})

	t.Run("cancel_after_committed_final_preserves_duplicate_state", func(t *testing.T) {
		vs, _ := NewVoiceSession("swm-fin-cancel")
		c, _ := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
			SwarmID: "swm-fin-cancel", Session: vs, Authorizer: allow, SessionID: "s1", TurnID: "t1", Epoch: 1,
		})
		var effects atomic.Int32
		fin, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			SessionID: "s1", TurnID: "t1", Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, func(FrameResult) { effects.Add(1) })
		if err != nil || !fin.Committed || effects.Load() != 1 {
			t.Fatalf("initial final failed: out=%+v err=%v", fin, err)
		}
		oc, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			SessionID: "s1", TurnID: "t1", Epoch: 1, Revision: 2, Kind: ObservationCancel,
		}, Continuation{}, tasks, nil)
		if !errors.Is(err, ErrDuplicateTurnEffect) || !oc.Duplicate || oc.Canceled {
			t.Fatalf("Observe(Cancel) after committed final: out=%+v err=%v", oc, err)
		}
		ct, err := c.CancelTurn(t.Context(), "stop")
		if !errors.Is(err, ErrDuplicateTurnEffect) || !ct.Duplicate || ct.Canceled {
			t.Fatalf("CancelTurn after committed final: out=%+v err=%v", ct, err)
		}
		if dup, err := c.Observe(t.Context(), "op-1", HostTurnObservation{
			SessionID: "s1", TurnID: "t1", Epoch: 1, Revision: 1, Kind: ObservationFinal, Caption: "hold spec",
		}, Continuation{}, tasks, func(FrameResult) { effects.Add(1) }); !errors.Is(err, ErrDuplicateTurnEffect) || !dup.Duplicate || dup.Canceled || effects.Load() != 1 {
			t.Fatalf("retry final after cancel: out=%+v err=%v effects=%d", dup, err, effects.Load())
		}
		insp := c.InspectTurnOutcome("t1", 1, 1)
		if !insp.Applied || insp.Canceled || !insp.Finalized {
			t.Fatalf("inspection after cancel must preserve applied without canceled: %+v", insp)
		}
	})
}
