package supervisor

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestPGIDStore_SQLiteWAL_CRUD_And_Concurrency(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "child_procs.db")
	store, err := OpenPGIDStore(dbPath)
	if err != nil {
		t.Fatalf("OpenPGIDStore: %v", err)
	}

	ctx := context.Background()
	mode, err := store.JournalMode(ctx)
	if err != nil || !strings.EqualFold(mode, "wal") {
		t.Fatalf("expected WAL journal_mode, got %q err=%v", mode, err)
	}

	rec := ChildProcRecord{
		ID:           "dag-runner",
		Kind:         "sidecar",
		OwnerPID:     os.Getpid(),
		PGID:         12345,
		StartTSUnix:  1700000000,
		WorkspaceDir: "/tmp/ws-test",
	}
	if err := store.Upsert(ctx, rec); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	got, ok, err := store.Get(ctx, "dag-runner")
	if err != nil || !ok || got != rec {
		t.Fatalf("Get = (%+v, %v, %v), want %+v", got, ok, err, rec)
	}

	// Re-open to verify SQLite persistence.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	store2, err := OpenPGIDStore(dbPath)
	if err != nil {
		t.Fatalf("re-open PGIDStore: %v", err)
	}
	defer store2.Close()

	list, err := store2.List(ctx)
	if err != nil || len(list) != 1 || list[0] != rec {
		t.Fatalf("List after reopen = (%+v, %v), want [%+v]", list, err, rec)
	}

	// Concurrent Upsert/Get/List/Delete under -race.
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("worker-%d", idx)
			_ = store2.Upsert(ctx, ChildProcRecord{
				ID:          id,
				Kind:        "worker",
				OwnerPID:    os.Getpid(),
				PGID:        20000 + idx,
				StartTSUnix: time.Now().Unix(),
			})
			_, _, _ = store2.Get(ctx, id)
			_, _ = store2.List(ctx)
			_ = store2.Delete(ctx, id)
		}(i)
	}
	wg.Wait()

	if err := store2.DeleteByPGID(ctx, rec.PGID); err != nil {
		t.Fatalf("DeleteByPGID: %v", err)
	}
	list, err = store2.List(ctx)
	if err != nil || len(list) != 0 {
		t.Fatalf("expected empty table after DeleteByPGID, got %+v err=%v", list, err)
	}
}

func TestPGIDStore_RejectsSymlinks(t *testing.T) {
	dir := t.TempDir()
	realDB := filepath.Join(dir, "real.db")
	linkDB := filepath.Join(dir, "link.db")
	if err := os.WriteFile(realDB, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realDB, linkDB); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPGIDStore(linkDB); err == nil {
		t.Fatal("expected OpenPGIDStore to reject symlink dbPath")
	}
}

func TestPGIDStore_ReapOrphanPGIDs_RealAndSafetyGuards(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenPGIDStore(filepath.Join(dir, "child_procs.db"))
	if err != nil {
		t.Fatalf("OpenPGIDStore: %v", err)
	}
	defer store.Close()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Spawn a real detached orphan process group (leader + grandchild ignoring SIGTERM)
	// to verify ReapOrphanPGIDs kills the entire PGID cleanly via SIGTERM->SIGKILL.
	grandFile := filepath.Join(dir, "grandchild.pid")
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(),
		"NECTERE_SUP_TEST_HELPER=stubborn_with_grandchild",
		"NECTERE_SUP_TEST_GRANDPID_FILE="+grandFile,
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start stubborn orphan helper: %v", err)
	}
	orphanPID := cmd.Process.Pid
	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()

	// Wait for grandchild pid file so both leader and grandchild are live in orphan PGID.
	var grandPID int
	waitCondition(t, 3*time.Second, "grandchild pid file written", func() bool {
		raw, rerr := os.ReadFile(grandFile)
		if rerr != nil {
			return false
		}
		n, perr := strconv.Atoi(strings.TrimSpace(string(raw)))
		if perr != nil || n <= 1 {
			return false
		}
		grandPID = n
		return true
	})

	// Also spawn an unrelated live process whose DB StartTSUnix we'll backdate to test PID-reuse protection.
	reusedCmd := exec.Command(exe)
	reusedCmd.Env = append(os.Environ(), "NECTERE_SUP_TEST_HELPER=sleep")
	reusedCmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := reusedCmd.Start(); err != nil {
		t.Fatalf("start reused helper: %v", err)
	}
	defer func() {
		_ = syscall.Kill(-reusedCmd.Process.Pid, syscall.SIGKILL)
		_ = reusedCmd.Wait()
	}()

	ctx := context.Background()
	nowUnix := time.Now().Unix()
	deadOwnerPID := 9999999 // non-existent owner supervisor

	records := []ChildProcRecord{
		{ID: "orphan-real", Kind: "sidecar", OwnerPID: deadOwnerPID, PGID: orphanPID, StartTSUnix: nowUnix},
		{ID: "already-dead", Kind: "sidecar", OwnerPID: deadOwnerPID, PGID: 9999998, StartTSUnix: nowUnix},
		{ID: "self-owned-dead", Kind: "sidecar", OwnerPID: os.Getpid(), PGID: 9999997, StartTSUnix: nowUnix},
		{ID: "self-pgid", Kind: "sidecar", OwnerPID: deadOwnerPID, PGID: os.Getpid(), StartTSUnix: nowUnix},
		// Backdated 1 hour -> real /proc/<pid>/stat start time is > StartTSUnix + 60s -> PID reuse guard skips!
		{ID: "pid-reused", Kind: "sidecar", OwnerPID: deadOwnerPID, PGID: reusedCmd.Process.Pid, StartTSUnix: nowUnix - 3600},
	}
	for _, r := range records {
		if err := store.Upsert(ctx, r); err != nil {
			t.Fatalf("Upsert %q: %v", r.ID, err)
		}
	}

	report, err := store.ReapOrphanPGIDs(ctx, ReapOptions{
		GracePeriod: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("ReapOrphanPGIDs: %v", err)
	}
	if report.Checked != len(records) {
		t.Fatalf("Checked = %d, want %d", report.Checked, len(records))
	}
	if len(report.Reaped) != 1 || report.Reaped[0].ID != "orphan-real" {
		t.Fatalf("expected [orphan-real] reaped, got %+v", report.Reaped)
	}
	if len(report.PrunedDead) != 2 {
		t.Fatalf("expected 2 pruned dead entries (already-dead, self-owned-dead), got %+v", report.PrunedDead)
	}
	if len(report.SkippedSafety) != 2 {
		t.Fatalf("expected 2 SkippedSafety entries (self-pgid, pid-reused), got %+v", report.SkippedSafety)
	}

	// Verify real orphan leader and grandchild were both killed!
	select {
	case <-waitDone:
	case <-time.After(3 * time.Second):
		t.Fatal("orphan leader was not reaped")
	}
	waitCondition(t, 2*time.Second, "orphan grandchild killed", func() bool {
		return !isProcessAliveOS(grandPID)
	})
	// Verify PID-reused process was NOT killed!
	if !isProcessAliveOS(reusedCmd.Process.Pid) {
		t.Fatalf("PID-reuse guard failed: killed unrelated process pid=%d", reusedCmd.Process.Pid)
	}

	// Test live distinct owner_pid guard explicitly.
	if err := store.Upsert(ctx, ChildProcRecord{
		ID:          "other-live-owner",
		Kind:        "sidecar",
		OwnerPID:    reusedCmd.Process.Pid, // distinct live PID != os.Getpid()
		PGID:        9999996,
		StartTSUnix: nowUnix,
	}); err != nil {
		t.Fatal(err)
	}
	rep2, err := store.ReapOrphanPGIDs(ctx, ReapOptions{GracePeriod: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("ReapOrphanPGIDs live-owner: %v", err)
	}
	if len(rep2.SkippedLiveOwner) != 1 || rep2.SkippedLiveOwner[0].ID != "other-live-owner" {
		t.Fatalf("expected other-live-owner skipped, got %+v", rep2)
	}
	if _, ok, _ := store.Get(ctx, "other-live-owner"); !ok {
		t.Fatal("expected other-live-owner row preserved when owner is alive")
	}
}

func TestPGIDStore_UnknownStartTimeDefersCleanup(t *testing.T) {
	for _, stage := range []string{"before term", "before kill"} {
		t.Run(stage, func(t *testing.T) {
			store, err := OpenPGIDStore(filepath.Join(t.TempDir(), "children.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			ctx := context.Background()
			rec := ChildProcRecord{ID: "retry", OwnerPID: os.Getpid(), PGID: 9999998, StartTSUnix: time.Now().Unix()}
			if err := store.Upsert(ctx, rec); err != nil {
				t.Fatal(err)
			}
			var signals []syscall.Signal
			report, err := store.ReapOrphanPGIDs(ctx, ReapOptions{
				GracePeriod: time.Millisecond,
				isPGIDAlive: func(int) bool { return true },
				pgidMinStartUnix: func(int) (int64, bool) {
					if stage == "before kill" && len(signals) == 0 {
						return rec.StartTSUnix, true
					}
					return 0, false
				},
				signalPGID: func(_ int, sig syscall.Signal) error { signals = append(signals, sig); return nil },
			})
			if err != nil || len(report.SkippedSafety) != 1 || len(report.Reaped) != 0 {
				t.Fatalf("report=%+v err=%v", report, err)
			}
			if stage == "before term" && len(signals) != 0 || stage == "before kill" && (len(signals) != 1 || signals[0] != syscall.SIGTERM) {
				t.Fatalf("unexpected signals: %v", signals)
			}
			if _, ok, err := store.Get(ctx, rec.ID); err != nil || !ok {
				t.Fatalf("missing retry record: %v", err)
			}
		})
	}
}
