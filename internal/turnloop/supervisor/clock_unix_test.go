//go:build linux || darwin

package supervisor

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestHostClockBootDuration(t *testing.T) {
	const sec = math.MaxInt64 / int64(time.Second)
	const nsec = math.MaxInt64 % int64(time.Second)
	for _, test := range []struct {
		sec, nsec int64
		want      time.Duration
		err       error
	}{
		{12, 34, 12*time.Second + 34, nil},
		{sec, nsec, math.MaxInt64, nil},
		{sec, nsec + 1, -1, contract.ErrOverflow},
		{-1, 0, -1, contract.ErrClockJumpDetected},
		{0, -1, -1, contract.ErrClockJumpDetected},
		{0, int64(time.Second), -1, contract.ErrClockJumpDetected},
	} {
		got, err := bootDuration(test.sec, test.nsec)
		if got != test.want || !errors.Is(err, test.err) {
			t.Errorf("bootDuration(%d, %d) = %v, %v, want %v, %v", test.sec, test.nsec, got, err, test.want, test.err)
		}
	}
}

func TestHostClockSharesBootAcrossInstances(t *testing.T) {
	first, err := NewHostClock()
	if err != nil {
		t.Fatal(err)
	}
	before := first.BootElapsed()
	second, err := NewHostClock()
	if err != nil {
		t.Fatal(err)
	}
	if first.BootID() == "" || first.BootID() != second.BootID() {
		t.Fatal("boot identity missing or changed between clock instances")
	}
	if middle, after := second.BootElapsed(), first.BootElapsed(); before <= 0 || middle < before || after < middle {
		t.Fatalf("inconsistent boot times across instances: %v, %v, %v", before, middle, after)
	}
}
