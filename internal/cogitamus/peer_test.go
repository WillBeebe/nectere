package cogitamus

import (
	"sync"
	"testing"
)

func TestPeerStreamPoolReuseAndRotation(t *testing.T) {
	resetStreamPoolsForTest()
	defer resetStreamPoolsForTest()

	hitsBefore := poolHits.Load()
	missesBefore := poolMisses.Load()
	callsBefore := callSequence.Load()

	// Warm up one session on reader 1, then reuse it multiple times.
	seen := make(map[string]bool)
	for range 8 {
		f, err := consult(1, []uint16{exploreOp, 1, 0, 6, 0})
		if err != nil {
			t.Fatalf("consult failed: %v", err)
		}
		if f.Seq != 2 || f.Root == "" || f.ID == "" {
			t.Fatalf("unexpected frame fields: %+v", f)
		}
		if seen[f.ID] {
			t.Fatalf("duplicate frame ID %q", f.ID)
		}
		seen[f.ID] = true
	}

	if gotHits := poolHits.Load() - hitsBefore; gotHits != 7 {
		t.Fatalf("expected 7 pool hits on sequential consults, got %d", gotHits)
	}
	if gotMisses := poolMisses.Load() - missesBefore; gotMisses != 1 {
		t.Fatalf("expected 1 pool miss on cold start, got %d", gotMisses)
	}
	if gotCalls := callSequence.Load() - callsBefore; gotCalls != 1 {
		t.Fatalf("expected only 1 stream.NewV1 call sequence created, got %d", gotCalls)
	}

	// Verify session rotation when turn limit is reached.
	prevLimit := maxSessionTurns.Swap(3)
	defer maxSessionTurns.Store(prevLimit)
	resetStreamPoolsForTest()
	rotBefore := poolRotations.Load()
	for range 7 {
		f, err := consult(2, []uint16{exploreOp, 1, 0, 6, 0})
		if err != nil || f.Seq != 2 || f.ID == "" || seen[f.ID] {
			t.Fatalf("consult under rotation failed: frame=%+v err=%v", f, err)
		}
		seen[f.ID] = true
	}
	if gotRot := poolRotations.Load() - rotBefore; gotRot < 2 {
		t.Fatalf("expected at least 2 session rotations with maxSessionTurns=3 over 7 calls, got %d", gotRot)
	}
}

func TestPeerStreamPoolDiscardsDirtySessionOnMidflightError(t *testing.T) {
	resetStreamPoolsForTest()
	defer resetStreamPoolsForTest()

	// Warm one session for reader=0, vocabulary slot.
	if _, err := consult(0, []uint16{taperOp, 1, 4}); err != nil {
		t.Fatalf("warm consult failed: %v", err)
	}
	discardsBefore := poolDiscards.Load()

	// Out-of-bounds controller coordinate passes deliver(host) then fails in infer(0).
	// The partially-advanced session MUST be discarded so subsequent calls remain healthy.
	if _, err := consult(0, []uint16{taperOp, 99, 99}); err == nil {
		t.Fatal("expected invalid controller query error")
	}
	if poolDiscards.Load() <= discardsBefore {
		t.Fatal("expected dirty session discard increment after mid-flight error")
	}

	f, err := consult(0, []uint16{taperOp, 2, 5})
	if err != nil || f.Seq != 2 || f.ID == "" || f.Root == "" {
		t.Fatalf("follow-up consult after discard failed: frame=%+v err=%v", f, err)
	}
}

func TestPeerStreamPoolConcurrentRace(t *testing.T) {
	resetStreamPoolsForTest()
	defer resetStreamPoolsForTest()

	prevLimit := maxSessionTurns.Swap(16)
	defer maxSessionTurns.Store(prevLimit)
	hitsBefore := poolHits.Load()

	const (
		goroutines = 32
		iters      = 30
	)
	var (
		wg   sync.WaitGroup
		seen sync.Map
	)
	for g := range goroutines {
		wg.Go(func() {
			for i := range iters {
				switch (g + i) % 5 {
				case 0:
					f, err := consult(0, []uint16{taperOp, uint16(1 + (g+i)%7), uint16(1 + i%7)})
					if err != nil || f.Seq != 2 || f.ID == "" || f.Root == "" {
						t.Errorf("reader 0 taper failed: frame=%+v err=%v", f, err)
						return
					}
					if _, dup := seen.LoadOrStore(f.ID, true); dup {
						t.Errorf("duplicate frame ID %q", f.ID)
						return
					}
				case 1:
					reader := 1 + (g+i)%3
					f, err := consult(reader, []uint16{exploreOp, 1, 0, 6, 0})
					if err != nil || f.Seq != 2 || f.ID == "" || f.Root == "" {
						t.Errorf("reader %d explore failed: frame=%+v err=%v", reader, f, err)
						return
					}
					if _, dup := seen.LoadOrStore(f.ID, true); dup {
						t.Errorf("duplicate frame ID %q", f.ID)
						return
					}
				case 2:
					f, err := consult(0, []uint16{promoteOp, uint16(1 + i%7), uint16(1 + g%7)})
					if err != nil || f.Seq != 2 || f.ID == "" || f.Root == "" {
						t.Errorf("reader 0 promote failed: frame=%+v err=%v", f, err)
						return
					}
					if _, dup := seen.LoadOrStore(f.ID, true); dup {
						t.Errorf("duplicate frame ID %q", f.ID)
						return
					}
				case 3:
					f, err := consult(0, []uint16{taperV2Op, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1})
					if err != nil || f.Seq != 2 || f.ID == "" || f.Root == "" {
						t.Errorf("reader 0 taperV2 failed: frame=%+v err=%v", f, err)
						return
					}
					if _, dup := seen.LoadOrStore(f.ID, true); dup {
						t.Errorf("duplicate frame ID %q", f.ID)
						return
					}
				case 4:
					// Mix error recovery alongside healthy calls under race detector.
					if _, err := consult(0, []uint16{taperOp, 99, 99}); err == nil {
						t.Error("expected error for invalid controller coordinates")
						return
					}
				}
			}
		})
	}
	wg.Wait()

	if poolHits.Load()-hitsBefore == 0 {
		t.Fatal("expected pooled session hits under concurrent execution")
	}
}
