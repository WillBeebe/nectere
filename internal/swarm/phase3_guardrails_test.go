package swarm

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func TestPhase3Guardrails_TruncateTextV3Purpose(t *testing.T) {
	t.Parallel()
	seeds := []struct {
		s      string
		maxLen int
	}{
		{strings.Repeat("a", 239) + " trailing words past 240", 240},
		{"  leading and trailing spaces   ", 16},
		{strings.Repeat("🚀", 80) + " tail", 240},
		{"   \t\n  ", 240},
		{"", 240},
		{strings.Repeat("word ", 60), 240},
	}
	for _, tc := range seeds {
		got := truncateText(tc.s, tc.maxLen)
		if !utf8.ValidString(got) && utf8.ValidString(tc.s) {
			t.Fatalf("truncateText produced invalid UTF-8 from %q (maxLen=%d): %q", tc.s, tc.maxLen, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("Live Bug #10 regression: truncateText(%q, %d) returned leading/trailing whitespace: %q", tc.s, tc.maxLen, got)
		}
	}
}

// FuzzTruncateTextV3Purpose permanently guards against Live Bug #10:
// truncateText must NEVER produce leading/trailing whitespace or invalid UTF-8
// at any byte boundary (including maxLen=240 where ProtocolSpecV3 rejects
// trailing whitespace in Purpose).
func FuzzTruncateTextV3Purpose(f *testing.F) {
	f.Add(strings.Repeat("a", 239)+" trailing words past 240", 240)
	f.Add("  leading and trailing spaces   ", 16)
	f.Add(strings.Repeat("🚀", 80)+" tail", 240)
	f.Add("   \t\n  ", 240)
	f.Add("", 240)
	f.Add(strings.Repeat("word ", 60), 240)

	f.Fuzz(func(t *testing.T, s string, maxLen int) {
		if maxLen <= 0 {
			maxLen = 1
		}
		if maxLen > 512 {
			maxLen = 512
		}
		got := truncateText(s, maxLen)
		if !utf8.ValidString(got) && utf8.ValidString(s) {
			t.Fatalf("truncateText produced invalid UTF-8 from valid input %q (maxLen=%d): %q", s, maxLen, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("Live Bug #10 regression: truncateText(%q, %d) returned leading/trailing whitespace: %q", s, maxLen, got)
		}
	})
}

type errTrajLS struct {
	*testFakeLS
	trajErr error
}

func (e *errTrajLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if e.trajErr != nil {
		return nil, e.trajErr
	}
	return e.testFakeLS.GetAllCascadeTrajectories(context.Background())
}

// TestBug14_WatchdogReconcilesPendingWakesOnTrajectoriesError verifies that even
// when GetAllCascadeTrajectories fails (e.g. 20s timeout or >32 MiB response),
// watchdog.tick() still reconciles parked members with PendingWakeSeq > LastReadSeq
// instead of permanently starving local wakes.
func TestBug14_WatchdogReconcilesPendingWakesOnTrajectoriesError(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 5*time.Millisecond), withIdleWait(true))
	root := h.initSwarm("conv-bug14-coord", "Bug14 Watchdog Degraded Wake", "Reconcile pending wakes on traj error")
	_ = root.spawn("w-parked", RoleWorker, "flash-lite")

	// Mark member with an undelivered pending wake (PendingWakeSeq > LastReadSeq).
	lsSwarm, err := h.mgr.getLiveShallow(root.id)
	noErr(t, err, "getLiveShallow")
	lsSwarm.mu.Lock()
	mutateMemberForTest(lsSwarm, "w-parked", func(mem *MemberRecord) {
		mem.State = MemberStateWaiting
		mem.LastReadSeq = 1
		mem.PendingWakeSeq = 5
		mem.LastWokenSeq = 0
	})
	lsSwarm.mu.Unlock()

	h.mgr.watchdog.Stop()
	failingLS := &errTrajLS{testFakeLS: h.ls, trajErr: context.DeadlineExceeded}
	wd := newSwarmWatchdog(h.mgr, failingLS, 25*time.Millisecond)
	defer wd.Stop()

	before := h.ls.sendCalls.Load()
	wd.tick()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.ls.sendCalls.Load() > before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Bug #14 regression: watchdog did not reconcile pending wake when GetAllCascadeTrajectories failed (sendCalls stayed %d)", before)
}
