package cogitamus

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestReviewReceiptsConcurrent(t *testing.T) {
	branches := make([]Branch, 12)
	for i := range branches {
		key := fmt.Sprintf("site-%d", i)
		branches[i] = Branch{Name: key, Neighbors: []string{key}}
	}
	branches[11].Neighbors = []string{"a", "b", "c", "d", "e", "f"}
	want, err := ReviewFocus(t.Context(), branches)
	if err != nil {
		t.Fatal(err)
	}
	var seen sync.Map
	var group sync.WaitGroup
	for i := range 20 {
		group.Go(func() {
			adaptive := i%2 == 1
			r, err := ReviewWithReceipt(t.Context(), branches, adaptive)
			if err != nil || r.Errors != 0 || r.Rounds != 3 || r.Calls != len(r.Frames) {
				t.Errorf("bad receipt %+v, err %v", r, err)
				return
			}
			if adaptive {
				if r.Considered != 12 || r.Calls != 6+r.Third || !slices.Equal(r.Focus, want) {
					t.Errorf("new policy diverged from planner: %+v", r)
				}
			} else if r.Considered != 8 || r.Calls != 9 || r.Third != 0 || slices.Contains(r.Focus, branches[11].Name) {
				t.Errorf("wrong control budget: %+v", r)
			}
			for _, id := range r.Frames {
				if _, used := seen.LoadOrStore(id, true); used || id == "" {
					t.Error("missing or shared frame")
				}
			}
		})
	}
	group.Wait()
}

func TestReviewReceiptWithoutVotes(t *testing.T) {
	one := []Branch{{Name: "one", Neighbors: []string{"a"}}}
	r, err := ReviewWithReceipt(t.Context(), one, true)
	if err != nil || r.Calls != 0 || r.Errors != 0 || !slices.Equal(r.Focus, []string{"one"}) {
		t.Fatalf("sole branch %+v, err %v", r, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r, err = ReviewWithReceipt(ctx, append(one, Branch{Name: "two"}), true)
	if !errors.Is(err, context.Canceled) || r.Errors != 1 || r.Calls != 0 || len(r.Focus)+len(r.Frames) != 0 {
		t.Fatalf("cancelled review %+v, err %v", r, err)
	}
}

// Exercise the fallback even when every live example has an early majority.
func TestReviewReceiptDisagreement(t *testing.T) {
	// (degree, already seen) pairs that split the first two frozen readers.
	req := []uint16{exploreOp, 3, 2, 4, 3}
	var receipt ReviewReceipt
	got, err := voteBranch(t.Context(), req, 2, true, &receipt)
	if err != nil {
		t.Fatal(err)
	}
	want, err := chooseBranch(req, 2)
	if err != nil || got != want || receipt.Rounds != 1 || receipt.Divided != 1 ||
		receipt.Third != 1 || receipt.Calls != 3 || len(receipt.Frames) != 3 {
		t.Fatalf("fallback vote %d, want %d, err %v, receipt %+v", got, want, err, receipt)
	}
}
