package parallel

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestCollectQuorum(t *testing.T) {
	for _, tc := range []struct {
		votes         [3]int
		calls, winner int
		agreed        bool
	}{
		{[3]int{0, 0, 1}, 2, 0, true},
		{[3]int{3, 2, 2}, 3, 2, true},
		{[3]int{2, 0, 2}, 3, 2, true},
		{[3]int{2, 3, 0}, 3, 0, false},
	} {
		var calls atomic.Int32
		b, err := Collect(t.Context(), true, true, true, func(i int) (int, error) {
			calls.Add(1)
			return tc.votes[i], nil
		})
		got, ok := b.Winner(false)
		if err != nil || ok != tc.agreed || got != tc.winner || b.Calls != tc.calls || int(calls.Load()) != tc.calls {
			t.Fatalf("votes %v: got %+v winner %d/%t err %v", tc.votes, b, got, ok, err)
		}
	}
}

func TestCollectNoPartialVote(t *testing.T) {
	failure := errors.New("verification failed")
	for _, fail := range []int{0, 1, 2} {
		b, err := Collect(t.Context(), true, true, true, func(i int) (int, error) {
			if i == fail {
				return 0, failure
			}
			return i, nil
		})
		if !errors.Is(err, failure) || b.Calls != 0 {
			t.Fatalf("reader %d: %+v %v", fail, b, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b, err := Collect(ctx, true, true, true, func(i int) (int, error) {
		if i == 0 {
			cancel()
		}
		if i == 2 {
			t.Error("started third vote after cancellation")
		}
		return i, nil
	})
	if !errors.Is(err, context.Canceled) || b.Calls != 0 {
		t.Fatalf("canceled: %+v %v", b, err)
	}
	b, err = Collect(t.Context(), false, true, true, func(i int) (int, error) {
		t.Error("unauthorized vote")
		return i, nil
	})
	if err != nil || b.Calls != 0 {
		t.Fatalf("denied: %+v %v", b, err)
	}
}
