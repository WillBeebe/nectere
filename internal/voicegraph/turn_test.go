package voicegraph

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// The old host transition is a replay oracle only. Check both initial
// stream states, including explicit overrides of inferred voice intent.
func TestVoiceTurnReplay(t *testing.T) {
	for _, pending := range []bool{false, true} {
		for _, requested := range []string{"", "part", "end", "cancel", "say", "other", "\x00", "toolong"} {
			for _, provisional := range []bool{false, true} {
				for _, op := range []string{"hold", "cancel_draft"} {
					session, err := NewVoiceSession("replay")
					if err != nil {
						t.Fatal(err)
					}
					if pending {
						if _, err := session.Submit("part", GraphEdit{Op: "pause"}); err != nil {
							t.Fatal(err)
						}
					}
					want := requested
					if want == "" {
						switch {
						case op == "cancel_draft":
							want = "cancel"
						case provisional:
							want = "part"
						case pending:
							want = "end"
						default:
							want = "say"
						}
					}
					cancel := want == "cancel"
					if (cancel || want == "end") && !pending {
						want = "say"
					} else if want == "say" && pending {
						want = "end"
					}
					edits := []GraphEdit{{Op: op, Provisional: provisional}, {Op: "resume"}}
					res, err := session.SubmitBatch(requested, edits)
					switch want {
					case "part", "say", "end", "cancel":
						if err != nil {
							t.Fatal(err)
						}
					default:
						if err == nil || (session.Draft() != nil) != pending {
							t.Fatalf("accepted or mutated on invalid %q", requested)
						}
						continue
					}
					if res.Kind != want || res.Commit != (want != "part" && !cancel) || res.Pending != (want == "part") || (session.Draft() != nil) != res.Pending || (len(res.Edits) == 1) != cancel || edits[0].Provisional != provisional {
						t.Fatalf("pending=%v kind=%q op=%s provisional=%v want %s, got %+v", pending, requested, op, provisional, want, res)
					}
					for _, ed := range res.Edits {
						if ed.Provisional != res.Pending {
							t.Fatal("edit and draft disagree")
						}
					}
				}
			}
		}
	}
}

func TestVoiceRejectedBatchPreservesDraft(t *testing.T) {
	session, err := NewVoiceSession("batch")
	if err != nil {
		t.Fatal(err)
	}
	part, err := session.Submit("part", GraphEdit{Op: "pause"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Submit("end", GraphEdit{Op: "hold", Task: strings.Repeat("a", 4096)}); err == nil {
		t.Fatal("signed truncated batch")
	}
	if session.Draft() == nil || session.Draft().Op != "pause" {
		t.Fatal("failed submission lost draft")
	}
	end, err := session.Submit("say", GraphEdit{Op: "resume"})
	if err != nil || end.Kind != "end" || end.Seq != part.Seq+1 || !end.Commit {
		t.Fatalf("failed submission consumed turn: %+v, %v", end, err)
	}
}

func TestVoiceFrameBindsAppliedFields(t *testing.T) {
	base := GraphEdit{Op: "update", Task: "x"}
	expected := encodeBatchTokens([]GraphEdit{base})
	for _, change := range []func(*GraphEdit){
		func(e *GraphEdit) { e.Purpose = "description" },
		func(e *GraphEdit) { e.AcceptanceCriteria = "tests pass" },
		func(e *GraphEdit) { e.OwnedPaths = []string{} },
		func(e *GraphEdit) { e.OwnedPaths = []string{"docs"} },
		func(e *GraphEdit) { e.Reason = "operator" },
		func(e *GraphEdit) { yes := true; e.ReadOnly = &yes },
	} {
		next := base
		change(&next)
		if slices.Equal(expected, encodeBatchTokens([]GraphEdit{next})) {
			t.Fatal("applied field omitted from signed batch")
		}
	}
}

func TestVoiceDraftOwnsMutableFields(t *testing.T) {
	s, err := NewVoiceSession("independent")
	if err != nil {
		t.Fatal(err)
	}
	yes := true
	e := GraphEdit{Op: "update", After: []string{"a"}, Before: []string{"b"}, Subtasks: []string{"c"}, Witnesses: []string{"d"}, OwnedPaths: []string{"e"}, ReadOnly: &yes}
	part, err := s.Submit("part", e)
	if err != nil {
		t.Fatal(err)
	}
	e.After[0] = "changed"
	part.Edits[0].Before[0] = "changed"
	part.Edit.Subtasks[0] = "changed"
	s.Drafts()[0].OwnedPaths[0] = "changed"
	s.Draft().Witnesses[0] = "changed"
	*s.Draft().ReadOnly = false
	d := s.Draft()
	if d.After[0] != "a" || d.Before[0] != "b" || d.Subtasks[0] != "c" || d.Witnesses[0] != "d" || d.OwnedPaths[0] != "e" || !*d.ReadOnly {
		t.Fatalf("draft changed: %+v", d)
	}
}

func TestVoiceDeliveryOrderAndAdmission(t *testing.T) {
	s, err := NewVoiceSession("serial")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered := make(chan FrameResult, 1)
	release := make(chan struct{})
	done := make(chan error, cap(s.admitted))
	go func() {
		_, err := s.Deliver(ctx, nil, "part", nil, func(frame FrameResult) {
			entered <- frame
			select {
			case <-release:
			case <-ctx.Done():
			}
		})
		done <- err
	}()
	var first FrameResult
	select {
	case first = <-entered:
	case err := <-done:
		t.Fatal("no preview", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pending, stop := context.WithCancel(ctx)
	defer stop()
	for i := 1; i < cap(s.admitted); i++ {
		go func() {
			_, err := s.Deliver(pending, nil, "end", nil, func(FrameResult) { t.Error("cancelled effect ran") })
			done <- err
		}()
	}
	for len(s.admitted) != cap(s.admitted) {
		if ctx.Err() != nil {
			t.Fatal("delivery didn't wait for prior effect")
		}
		runtime.Gosched()
	}
	if _, err := s.Deliver(ctx, nil, "end", nil, nil); !errors.Is(err, ErrVoiceBusy) {
		t.Fatalf("overload: %v", err)
	}
	stop()
	for i := 1; i < cap(s.admitted); i++ {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued request: %v", err)
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	last, err := s.SubmitBatch("end", nil)
	if err != nil || !last.Commit || last.Seq != first.Seq+1 || last.Kind != "end" {
		t.Fatalf("queued work consumed a turn: %+v %v", last, err)
	}
}

func TestVoicePositionBoundToSessionAndPrefix(t *testing.T) {
	s, err := NewVoiceSession("reused")
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewVoiceSession("reused")
	if err != nil {
		t.Fatal(err)
	}
	origin := s.Position()
	reject := func(target *VoiceSession) {
		t.Helper()
		_, err := target.Deliver(t.Context(), origin, "end", nil, func(FrameResult) { t.Error("late result was applied") })
		if !errors.Is(err, ErrVoiceStale) {
			t.Fatalf("wanted stale result, got %v", err)
		}
	}
	reject(other)
	if _, err := s.Deliver(t.Context(), origin, "part", nil, nil); err != nil {
		t.Fatal(err)
	}
	reject(s)
}

func TestVoiceContinuationTracksSessionAndLatestPart(t *testing.T) {
	newSession := func() *VoiceSession {
		t.Helper()
		s, err := NewVoiceSession("same swarm")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	preview := func(s *VoiceSession) Continuation {
		t.Helper()
		f, err := s.SubmitBatch("part", nil)
		if err != nil {
			t.Fatal(err)
		}
		return f.Continuation
	}
	s := newSession()
	first := preview(s)
	pos := s.Position()
	if err := pos.Check("part", first); err != nil {
		t.Fatal(err)
	}
	latest := preview(s)
	if err := pos.Check("end", first); !errors.Is(err, ErrVoiceStale) {
		t.Fatalf("old prefix: %v", err)
	}
	if err := s.Position().Check("end", first); !errors.Is(err, ErrVoiceStale) {
		t.Fatalf("old revision: %v", err)
	}
	if err := s.Position().Check("end", latest); err != nil {
		t.Fatal(err)
	}
	restarted := newSession()
	replacement := preview(restarted)
	if latest.StreamGeneration == replacement.StreamGeneration {
		t.Fatal("reused stream generation")
	}
	replacement.StreamGeneration = latest.StreamGeneration
	if err := restarted.Position().Check("end", replacement); !errors.Is(err, ErrVoiceStale) {
		t.Fatalf("old generation: %v", err)
	}
}
