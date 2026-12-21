package swarm

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

func TestTaperModeUnicodeLowercase(t *testing.T) {
	// Unlike EqualFold, ToLower maps dotted I to i.
	for _, raw := range []string{" ACTİVE ", "LİVE", "DİSABLED"} {
		if got, want := NormalizeTaperMode(raw), origNormalizeTaperMode(raw); got != want {
			t.Errorf("NormalizeTaperMode(%q) = %q, want %q", raw, got, want)
		}
		if got, want := DefaultTreatmentPctForMode(raw), origDefaultTreatmentPctForMode(raw); got != want {
			t.Errorf("DefaultTreatmentPctForMode(%q) = %d, want %d", raw, got, want)
		}
	}
}

func TestRemoteProgressTaperInputWindows(t *testing.T) {
	n := limits.V1.InputTextBytes
	crossing := strings.Repeat("x", n-6) + "running"
	for i, snap := range []RemoteTaskProgressSnapshot{
		{Status: crossing},
		{Status: "running" + strings.Repeat("x", n)},
		{Status: strings.Repeat("x", n) + "running"},
		{Status: strings.Repeat("x", n) + "runn\x00ing"},
		{Status: crossing, Killed: true},
		{Status: crossing, ReportingWork: true},
		{Status: crossing, WaitingStepCount: 1},
		{Status: crossing, WaitingStepCount: -1},
	} {
		if got, want := remoteProgressRunnableForTaper(snap), origRemoteProgressRunnableForTaper(snap); got != want {
			t.Errorf("case %d runnable = %t, want %t", i, got, want)
		}
	}
}
