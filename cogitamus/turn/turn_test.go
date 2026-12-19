package turn

import "testing"

const (
	request   = "the first number is one the second number is two"
	corrected = request + " no make that seven"
)

func advance(t *testing.T, listener *Turn, text string, ms int, level int16) Status {
	t.Helper()
	var pcm [Samples]int16
	for i := range pcm {
		pcm[i] = level
	}
	var s Status
	for i := 0; i < ms; i += FrameMS {
		if s.Ended {
			t.Fatal("premature stop", i)
		}
		var err error
		s, err = listener.Advance(pcm[:], text)
		if err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestCorrection(t *testing.T) {
	listener, err := New(800)
	if err != nil {
		t.Fatal(err)
	}
	if s := advance(t, listener, "the first number is one", 1100, 0); s.Complete || s.Ended {
		t.Fatal(s)
	}
	advance(t, listener, request, 20, -140)
	if s := advance(t, listener, request, 640, 139); s.Provisional != (Pair{1, 2}) || s.Ended {
		t.Fatal(s)
	}
	if s := advance(t, listener, request+" no", 20, -32768); s.Complete || s.Provisional != (Pair{}) || s.Ended {
		t.Fatal(s)
	}
	advance(t, listener, corrected, 20, 140)
	if s := advance(t, listener, corrected, 800, -139); !s.Ended || s.Provisional != (Pair{1, 7}) {
		t.Fatal(s)
	}
	p, valid, err := listener.Finish(corrected)
	if err != nil || !valid || p != (Pair{1, 7}) {
		t.Fatal(p, err)
	}
	if _, _, err := listener.Finish(request); err == nil {
		t.Fatal("duplicate final accepted")
	}
	if _, err := listener.Advance(make([]int16, Samples), request); err == nil {
		t.Fatal("input after endpoint")
	}
}

func TestLateHypothesis(t *testing.T) {
	listener, err := New(240)
	if err != nil {
		t.Fatal(err)
	}
	advance(t, listener, "", 300, 0)
	if s := advance(t, listener, request, 20, 0); !s.Ended || !s.Complete {
		t.Fatal(s)
	}
	if p, ok, err := listener.Finish(request + " no"); err != nil || ok || p != (Pair{}) {
		t.Fatal("stale fallback", p, err)
	}
}

func TestIncomplete(t *testing.T) {
	listener, err := New(480)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := listener.Finish(request); err == nil {
		t.Fatal("final before endpoint")
	}
	if _, err := listener.Advance([]int16{10}, request); err == nil {
		t.Fatal("accepted short frame")
	}
	if s := advance(t, listener, "", 1600, 0); !s.Ended || s.Complete {
		t.Fatal(s)
	}
	if p, ok, err := listener.Finish(corrected); err != nil || !ok || p != (Pair{1, 7}) {
		t.Fatal("final update lost", p, err)
	}
	for _, delay := range []int{-20, 0, 241, 1620} {
		if _, err := New(delay); err == nil {
			t.Fatal("invalid delay", delay)
		}
	}
	for _, text := range []string{"", request + " ", request + " no make that zero", corrected + " no make that one", "the first number is one the second number is eight no make that one"} {
		if _, ok := Parse(text); ok {
			t.Fatal("accepted", text)
		}
	}
}
