package main

import "testing"

func TestOpening(t *testing.T) {
	positions := []position{start()}
	for depth, want := range []int{7, 49, 302, 1469, 7361} {
		var next []position
		for _, p := range positions {
			for _, m := range legal(p) {
				if m.next.side != -p.side {
					t.Fatal("side did not alternate")
				}
				next = append(next, m.next)
			}
		}
		if len(next) != want {
			t.Fatalf("depth %d: got %d, want %d", depth+1, len(next), want)
		}
		positions = next
	}
}

func TestForcedChain(t *testing.T) {
	p := position{side: 1}
	p.b[8], p.b[12], p.b[17], p.b[35] = 1, 1, -1, -1
	m := legal(p)
	if len(m) != 1 || m[0].jumps != 2 || m[0].path != [13]byte{8, 26, 44} {
		t.Fatalf("required complete double jump, found %+v", m)
	}
	if m[0].next.b != (board{12: 1, 44: 1}) {
		t.Fatal("wrong capture removal")
	}
}

func TestCaptureChoice(t *testing.T) {
	p := position{side: 1}
	p.b[19], p.b[26], p.b[28], p.b[46] = 1, -1, -1, -1
	m := legal(p)
	if len(m) != 2 || m[0].jumps != 1 || m[1].jumps != 2 {
		t.Fatal("a player may choose the shorter complete capture")
	}
}

func TestCrowningEndsCapture(t *testing.T) {
	p := position{side: 1}
	p.b[40], p.b[49], p.b[51] = 1, -1, -1
	m := legal(p)
	if len(m) != 1 || !m[0].crown || m[0].next.b != (board{58: 2, 51: -1}) {
		t.Fatal("a new king must wait until its next turn to jump backward")
	}
}

func TestBackwardMovement(t *testing.T) {
	p := position{side: 1}
	p.b[42], p.b[33] = 1, -1
	m := legal(p)
	if len(m) != 2 || m[0].jumps != 0 || m[1].jumps != 0 {
		t.Fatal("man moved backward")
	}
	p.b[42] = 2
	m = legal(p)
	if len(m) != 1 || m[0].next.b != (board{24: 2}) {
		t.Fatal("king missed backward capture")
	}
}

func TestBook(t *testing.T) {
	b := make(book)
	b.add(start(), 4)
	for p, ms := range b {
		uncached := legal(p)
		if len(ms) != len(uncached) {
			t.Fatal("opening book changed legal turns")
		}
		for i := range ms {
			if ms[i] != uncached[i] {
				t.Fatal("opening book changed legal turn")
			}
		}
	}
}
