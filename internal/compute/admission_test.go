package compute

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestAdmissionWindow(t *testing.T) {
	j := contractTestJob()
	j.Request.DurationSeconds = 60
	w := contractPolicy(j, j.Provider).CompletionWindow
	begin, err := time.Parse(time.RFC3339Nano, *w.Earliest)
	if err != nil || begin.After(j.Deadline.Add(-120*time.Second)) || *w.Latest != j.Deadline.Format(time.RFC3339Nano) || *w.MinDurationSeconds != 1 || *w.MaxDurationSeconds != 60 {
		t.Fatal("Pactum terms exclude viable early or truncated grants")
	}
	_, key := testKeypair(t)
	clock := newTestClock(j.Deadline.Add(-500 * time.Millisecond))
	l, err := OpenLedger(LedgerConfig{Path: filepath.Join(t.TempDir(), "window.db"), Machine: testMachine("mac", Cooperative, 1000, 1024), Key: key, Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := testRequest("short", "alice", "window", 1, "mac", Cooperative, 1000, 1024, 60, 500, j.Deadline)
	if d, err := l.Reserve(t.Context(), req); err != nil || d.State != Denied || d.Reason != "less than one second left in completion window" {
		t.Fatalf("short grant: %s, %s, %v", d.State, d.Reason, err)
	}
}

func TestResequencingCannotRenewExpiredObservation(t *testing.T) {
	ctx := t.Context()
	db := openQuotaTestDB(t)
	now := time.Now().UTC()
	auth := QuotaAuthority{Account: "shared", Bucket: "pool", Provider: "mac", AllowGrant: true}
	if err := ConfigureQuotaAuthority(ctx, db, auth); err != nil {
		t.Fatal(err)
	}
	q := Telemetry{Account: auth.Account, Bucket: auth.Bucket, Provider: auth.Provider, Reset: now.Add(time.Hour), ObservedAt: now, ExpiresAt: now.Add(2 * time.Minute), Sequence: 1, Limit: 100, Used: 60}
	if err := RefreshQuota(ctx, db, q, now); err != nil {
		t.Fatal(err)
	}
	q.Sequence++
	q.Limit++
	if err := RefreshQuota(ctx, db, q, now); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("increased allowance from an old sample: %v", err)
	}
	q.Limit--
	q.ExpiresAt = now.Add(10 * time.Minute)
	later := now.Add(3 * time.Minute)
	if err := RefreshQuota(ctx, db, q, later); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("renewed stale sample: %v", err)
	}
	if err := reserveInTx(t, db, "paid", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: q.Reset, Units: 1}, later); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reservation accepted with expired sample: %v", err)
	}
	q.ObservedAt = later
	if err := RefreshQuota(ctx, db, q, later); err != nil {
		t.Fatal(err)
	}
}
