package main

import "testing"

func TestRoundNearestEven(t *testing.T) {
	for in, want := range map[uint32]uint16{0: 0, 0x3f807fff: 0x3f80, 0x3f808000: 0x3f80, 0x3f818000: 0x3f82, 0xbf818000: 0xbf82, 0x3f808001: 0x3f81, 0x80000000: 0x8000} {
		if got := bf16(in); got != want {
			t.Errorf("%08x -> %04x, want %04x", in, got, want)
		}
	}
}
