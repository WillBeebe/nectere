package compute

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/pactum"
	_ "modernc.org/sqlite"
)

func openQuotaTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "quota.db") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		_ = db.Close()
	})
	if err := initQuota(db); err != nil {
		t.Fatalf("initQuota: %v", err)
	}
	return db
}

func reserveInTx(t *testing.T, db *sql.DB, id string, paid *Allowance, now time.Time) error {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	err = reservePaid(context.Background(), tx, id, paid, now)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return nil
}

func baseTelemetry(now, reset time.Time) Telemetry {
	return Telemetry{
		Account:    "acct-claude-pro",
		Bucket:     "sonnet-5h",
		Reset:      reset,
		Provider:   "mac",
		Harness:    "mac-codex",
		Sequence:   1,
		ObservedAt: now,
		ExpiresAt:  now.Add(5 * time.Minute),
		Limit:      100,
		Used:       0,
	}
}

func TestInitQuotaIdempotentAndValidation(t *testing.T) {
	if err := initQuota(nil); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("initQuota(nil) = %v, want ErrQuotaInvalid", err)
	}
	db := openQuotaTestDB(t)
	if err := initQuota(db); err != nil {
		t.Fatalf("second initQuota failed: %v", err)
	}
}

func TestReservePaidNilAllowanceCPUOnly(t *testing.T) {
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)

	// No authority and no telemetry configured: CPU-only (nil paid) still succeeds.
	if err := reserveInTx(t, db, "cpu-job-1", nil, now); err != nil {
		t.Fatalf("reservePaid(nil) = %v, want nil", err)
	}
	// Even with nil tx, nil paid is a CPU-only no-op.
	if err := reservePaid(context.Background(), nil, "", nil, time.Time{}); err != nil {
		t.Fatalf("reservePaid(nil tx, nil paid) = %v, want nil", err)
	}
}

func TestReservePaidDefaultClosedAndLocalAuthority(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)
	allow := &Allowance{
		Account: "acct-claude-pro",
		Bucket:  "sonnet-5h",
		Reset:   reset,
		Units:   20,
	}

	// Default closed: no authority and no telemetry.
	if err := reserveInTx(t, db, "req-0", allow, now); !errors.Is(err, ErrQuotaNotAuthoritative) {
		t.Fatalf("reserve without authority = %v, want ErrQuotaNotAuthoritative", err)
	}

	// Fresh telemetry alone cannot open grants while local authority is unconfigured.
	if err := RefreshQuota(ctx, db, baseTelemetry(now, reset), now); err != nil {
		t.Fatalf("RefreshQuota: %v", err)
	}
	if err := reserveInTx(t, db, "req-1", allow, now); !errors.Is(err, ErrQuotaNotAuthoritative) {
		t.Fatalf("reserve with telemetry but no local authority = %v, want ErrQuotaNotAuthoritative", err)
	}

	// Explicitly disabled local authority stays closed.
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    allow.Account,
		Bucket:     allow.Bucket,
		Provider:   "mac",
		AllowGrant: false,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(false): %v", err)
	}
	if err := reserveInTx(t, db, "req-2", allow, now); !errors.Is(err, ErrQuotaNotAuthoritative) {
		t.Fatalf("reserve with allow_grant=false = %v, want ErrQuotaNotAuthoritative", err)
	}

	// Authority points to "elora", but only "mac" sent telemetry => missing authoritative telemetry.
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    allow.Account,
		Bucket:     allow.Bucket,
		Provider:   "elora",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
	}
	if err := reserveInTx(t, db, "req-3", allow, now); !errors.Is(err, ErrQuotaMissing) {
		t.Fatalf("reserve with mismatched provider telemetry = %v, want ErrQuotaMissing", err)
	}

	// Switch authority to "mac", exhaust "mac", then let non-authoritative "elora" send huge limit.
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    allow.Account,
		Bucket:     allow.Bucket,
		Provider:   "mac",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
	}
	gotAuth, found, err := QuotaAuthorityFor(ctx, db, allow.Account, allow.Bucket)
	if err != nil || !found || gotAuth.Provider != "mac" || !gotAuth.AllowGrant {
		t.Fatalf("QuotaAuthorityFor = (%+v, %v, %v), want mac/true", gotAuth, found, err)
	}

	// Re-sequencing the pre-authority cached "mac" observation without advancing ObservedAt
	// MUST fail closed even with no prior authoritative quota_windows record.
	qMacStale := baseTelemetry(now, reset)
	qMacStale.Sequence = 2
	qMacStale.Used = 95
	if err := RefreshQuota(ctx, db, qMacStale, now); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("RefreshQuota(mac re-sequenced at same observed_at) = %v, want ErrQuotaStale", err)
	}

	// Exhaust mac telemetry to 95/100 with a strictly newer observation timestamp.
	nowMac := now.Add(time.Second)
	qMac := baseTelemetry(nowMac, reset)
	qMac.Sequence = 2
	qMac.Used = 95
	if err := RefreshQuota(ctx, db, qMac, nowMac); err != nil {
		t.Fatalf("RefreshQuota(mac exhausted): %v", err)
	}

	// Non-authoritative "elora" reports 10000 limit, 0 used: must NOT grant or overwrite "mac".
	qElora := baseTelemetry(nowMac, reset)
	qElora.Provider = "elora"
	qElora.Limit = 10000
	qElora.Used = 0
	if err := RefreshQuota(ctx, db, qElora, nowMac); err != nil {
		t.Fatalf("RefreshQuota(elora): %v", err)
	}
	if err := reserveInTx(t, db, "req-4", allow, nowMac); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve when authoritative exhausted but non-auth has capacity = %v, want ErrQuotaExhausted", err)
	}

	// Remaining 5 units on "mac" succeed.
	small := *allow
	small.Units = 5
	if err := reserveInTx(t, db, "req-5", &small, nowMac); err != nil {
		t.Fatalf("reserve remaining 5 units = %v, want nil", err)
	}

	// Revoking authority blocks new reservations while allowing idempotent replay of req-5.
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    allow.Account,
		Bucket:     allow.Bucket,
		Provider:   "mac",
		AllowGrant: false,
	}); err != nil {
		t.Fatalf("revoke authority: %v", err)
	}
	if err := reserveInTx(t, db, "req-5", &small, now); err != nil {
		t.Fatalf("idempotent replay after revoke = %v, want nil", err)
	}
	if err := reserveInTx(t, db, "req-6", &small, now); !errors.Is(err, ErrQuotaNotAuthoritative) {
		t.Fatalf("new reserve after revoke = %v, want ErrQuotaNotAuthoritative", err)
	}
}

func TestConfigureQuotaAuthorityInvalidInputs(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)

	cases := []struct {
		name string
		ctx  context.Context
		db   *sql.DB
		cfg  QuotaAuthority
	}{
		{"nil ctx", nil, db, QuotaAuthority{Account: "a", Bucket: "b", Provider: "p", AllowGrant: true}},
		{"nil db", ctx, nil, QuotaAuthority{Account: "a", Bucket: "b", Provider: "p", AllowGrant: true}},
		{"empty account", ctx, db, QuotaAuthority{Account: "", Bucket: "b", Provider: "p", AllowGrant: true}},
		{"padded bucket", ctx, db, QuotaAuthority{Account: "a", Bucket: " b ", Provider: "p", AllowGrant: true}},
		{"allow without provider", ctx, db, QuotaAuthority{Account: "a", Bucket: "b", Provider: "", AllowGrant: true}},
		{"invalid provider when false", ctx, db, QuotaAuthority{Account: "a", Bucket: "b", Provider: "mac\n", AllowGrant: false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ConfigureQuotaAuthority(tc.ctx, tc.db, tc.cfg); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("ConfigureQuotaAuthority(%s) = %v, want ErrQuotaInvalid", tc.name, err)
			}
		})
	}
}

func TestRefreshQuotaValidationAndTimeBounds(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(2 * time.Hour)

	mutate := func(fn func(*Telemetry)) Telemetry {
		q := baseTelemetry(now, reset)
		fn(&q)
		return q
	}

	invalidCases := []struct {
		name    string
		q       Telemetry
		now     time.Time
		wantErr error
	}{
		{"empty account", mutate(func(q *Telemetry) { q.Account = "" }), now, ErrQuotaInvalid},
		{"whitespace account", mutate(func(q *Telemetry) { q.Account = " acct" }), now, ErrQuotaInvalid},
		{"empty bucket", mutate(func(q *Telemetry) { q.Bucket = "" }), now, ErrQuotaInvalid},
		{"empty provider", mutate(func(q *Telemetry) { q.Provider = "" }), now, ErrQuotaInvalid},
		{"bad harness", mutate(func(q *Telemetry) { q.Harness = "bad\tname" }), now, ErrQuotaInvalid},
		{"zero reset", mutate(func(q *Telemetry) { q.Reset = time.Time{} }), now, ErrQuotaInvalid},
		{"far future reset year", mutate(func(q *Telemetry) { q.Reset = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC) }), now, ErrQuotaInvalid},
		{"zero observed_at", mutate(func(q *Telemetry) { q.ObservedAt = time.Time{} }), now, ErrQuotaInvalid},
		{"zero expires_at", mutate(func(q *Telemetry) { q.ExpiresAt = time.Time{} }), now, ErrQuotaInvalid},
		{"zero now", baseTelemetry(now, reset), time.Time{}, ErrQuotaInvalid},
		{"zero sequence", mutate(func(q *Telemetry) { q.Sequence = 0 }), now, ErrQuotaInvalid},
		{"overflow sequence", mutate(func(q *Telemetry) { q.Sequence = uint64(math.MaxInt64) + 1 }), now, ErrQuotaInvalid},
		{"negative limit", mutate(func(q *Telemetry) { q.Limit = -1 }), now, ErrQuotaInvalid},
		{"negative used", mutate(func(q *Telemetry) { q.Used = -1 }), now, ErrQuotaInvalid},
		{"expires before observed", mutate(func(q *Telemetry) { q.ExpiresAt = q.ObservedAt }), now, ErrQuotaInvalid},
		{"ttl exceeds max", mutate(func(q *Telemetry) { q.ExpiresAt = q.ObservedAt.Add(MaxTelemetryTTL + time.Second) }), now, ErrQuotaInvalid},
		{"future observed_at", mutate(func(q *Telemetry) { q.ObservedAt = now.Add(time.Second); q.ExpiresAt = now.Add(2 * time.Minute) }), now, ErrQuotaInvalid},
		{"expired reset", mutate(func(q *Telemetry) { q.Reset = now }), now, ErrQuotaStale},
		{"expired telemetry", mutate(func(q *Telemetry) { q.ObservedAt = now.Add(-5 * time.Minute); q.ExpiresAt = now }), now, ErrQuotaStale},
		{"empty usage id", mutate(func(q *Telemetry) { q.Usage = []UsageReport{{ID: "", Units: 5}} }), now, ErrQuotaInvalid},
		{"zero usage units", mutate(func(q *Telemetry) { q.Usage = []UsageReport{{ID: "u1", Units: 0}} }), now, ErrQuotaInvalid},
		{"negative usage units", mutate(func(q *Telemetry) { q.Usage = []UsageReport{{ID: "u1", Units: -5}} }), now, ErrQuotaInvalid},
		{"conflicting usage in same batch", mutate(func(q *Telemetry) {
			q.Usage = []UsageReport{{ID: "u1", Units: 5}, {ID: "u1", Units: 6}}
		}), now, ErrQuotaConflict},
		{"usage batch overflow", mutate(func(q *Telemetry) {
			q.Usage = []UsageReport{{ID: "u1", Units: math.MaxInt64}, {ID: "u2", Units: 1}}
		}), now, ErrQuotaInvalid},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := RefreshQuota(ctx, db, tc.q, tc.now); !errors.Is(err, tc.wantErr) {
				t.Fatalf("RefreshQuota(%s) = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	// Telemetry whose ExpiresAt exceeds Reset (within MaxTelemetryTTL) is clamped to Reset.
	shortReset := now.Add(2 * time.Minute)
	qClamped := baseTelemetry(now, shortReset)
	qClamped.ExpiresAt = now.Add(5 * time.Minute)
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    qClamped.Account,
		Bucket:     qClamped.Bucket,
		Provider:   "mac",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, db, qClamped, now); err != nil {
		t.Fatalf("RefreshQuota(clamped): %v", err)
	}
	allow := &Allowance{Account: qClamped.Account, Bucket: qClamped.Bucket, Reset: shortReset, Units: 10}
	if err := reserveInTx(t, db, "before-reset", allow, now.Add(time.Minute)); err != nil {
		t.Fatalf("reserve before reset = %v, want nil", err)
	}
	if err := reserveInTx(t, db, "at-reset", allow, shortReset); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reserve at reset = %v, want ErrQuotaStale", err)
	}
}

func TestRefreshQuotaMonotonicNoReplenishmentAndFreshness(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)

	q1 := baseTelemetry(now, reset)
	q1.Sequence = 5
	q1.Limit = 100
	q1.Used = 60
	q1.ExpiresAt = now.Add(2 * time.Minute)
	q1.Usage = []UsageReport{{ID: "u1", Units: 60}}

	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    q1.Account,
		Bucket:     q1.Bucket,
		Provider:   "mac",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, db, q1, now); err != nil {
		t.Fatalf("RefreshQuota(q1): %v", err)
	}

	// Stale lower sequence attempting to replenish Used=10, Limit=500, later expiry => rejected.
	qOldSeq := q1
	qOldSeq.Sequence = 4
	qOldSeq.Limit = 500
	qOldSeq.Used = 10
	qOldSeq.ExpiresAt = now.Add(10 * time.Minute)
	qOldSeq.Usage = nil
	if err := RefreshQuota(ctx, db, qOldSeq, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("lower sequence = %v, want ErrQuotaStale", err)
	}

	// Regressed ObservedAt even with higher sequence => rejected.
	qOldObs := q1
	qOldObs.Sequence = 6
	qOldObs.ObservedAt = now.Add(-time.Second)
	qOldObs.ExpiresAt = now.Add(5 * time.Minute)
	if err := RefreshQuota(ctx, db, qOldObs, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("regressed observed_at = %v, want ErrQuotaStale", err)
	}

	// Exact duplicate sample => idempotent nil, MUST NOT extend expiry or replenish.
	if err := RefreshQuota(ctx, db, q1, now.Add(30*time.Second)); err != nil {
		t.Fatalf("exact duplicate sample = %v, want nil", err)
	}

	// Duplicate sequence trying to extend ExpiresAt => rejected.
	qDupExt := q1
	qDupExt.ExpiresAt = now.Add(4 * time.Minute)
	if err := RefreshQuota(ctx, db, qDupExt, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaConflict) {
		t.Fatalf("duplicate seq extending expiry = %v, want ErrQuotaConflict", err)
	}

	// Duplicate sequence trying to replenish Limit or lower Used => rejected.
	qDupLimit := q1
	qDupLimit.Limit = 200
	if err := RefreshQuota(ctx, db, qDupLimit, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaConflict) {
		t.Fatalf("duplicate seq raising limit = %v, want ErrQuotaConflict", err)
	}
	qDupUsed := q1
	qDupUsed.Used = 20
	if err := RefreshQuota(ctx, db, qDupUsed, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaConflict) {
		t.Fatalf("duplicate seq lowering used = %v, want ErrQuotaConflict", err)
	}

	// Duplicate sequence smuggling a brand new usage ID => rejected.
	qDupNewUsage := q1
	qDupNewUsage.Usage = []UsageReport{{ID: "u1", Units: 60}, {ID: "u-smuggled", Units: 5}}
	if err := RefreshQuota(ctx, db, qDupNewUsage, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaConflict) {
		t.Fatalf("duplicate seq adding new usage id = %v, want ErrQuotaConflict", err)
	}

	// Strictly newer sequence attempting to decrease Used => rejected (no replenishment).
	qRegressUsed := q1
	qRegressUsed.Sequence = 6
	qRegressUsed.ObservedAt = now.Add(30 * time.Second)
	qRegressUsed.ExpiresAt = now.Add(5 * time.Minute)
	qRegressUsed.Used = 50
	if err := RefreshQuota(ctx, db, qRegressUsed, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("newer seq lowering used = %v, want ErrQuotaStale", err)
	}

	// Verify none of the rejected/duplicate samples replenished quota or extended expiry:
	// At now + 1m (still fresh), 41 units must fail (only 40 left), 40 succeeds.
	allow41 := &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 41}
	if err := reserveInTx(t, db, "too-big", allow41, now.Add(time.Minute)); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve 41 with 40 left = %v, want ErrQuotaExhausted", err)
	}

	// Clock preceding observed_at fails closed.
	allow10 := &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 10}
	if err := reserveInTx(t, db, "past-clock", allow10, now.Add(-time.Second)); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reserve before observed_at = %v, want ErrQuotaStale", err)
	}

	// At exact ExpiresAt (now + 2m), telemetry is stale => fail closed.
	if err := reserveInTx(t, db, "after-exp", allow10, now.Add(2*time.Minute)); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reserve after expiry = %v, want ErrQuotaStale", err)
	}

	// Higher sequence re-using the same ObservedAt with extended ExpiresAt MUST NOT revive an expired observation.
	now2 := now.Add(3 * time.Minute)
	qRevive := q1
	qRevive.Sequence = 6
	qRevive.ObservedAt = q1.ObservedAt
	qRevive.ExpiresAt = q1.ObservedAt.Add(10 * time.Minute)
	if err := RefreshQuota(ctx, db, qRevive, now2); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("higher sequence extending expiry without advancing observed_at = %v, want ErrQuotaStale", err)
	}
	if err := reserveInTx(t, db, "still-expired", allow10, now2); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reserve after rejected expiry revival = %v, want ErrQuotaStale", err)
	}

	// Fresh strictly newer telemetry (advancing ObservedAt) re-opens grants cleanly.
	q2 := q1
	q2.Sequence = 6
	q2.ObservedAt = now2
	q2.ExpiresAt = now2.Add(5 * time.Minute)
	if err := RefreshQuota(ctx, db, q2, now2); err != nil {
		t.Fatalf("RefreshQuota(q2): %v", err)
	}
	if err := reserveInTx(t, db, "fresh-grant", allow10, now2.Add(time.Second)); err != nil {
		t.Fatalf("reserve after fresh refresh = %v, want nil", err)
	}

	// Exhaust the window (Limit=100, Used=100) at seq=7, then attempt a higher sequence (seq=8)
	// with the same ObservedAt and Expiry but Limit=200: MUST fail with ErrQuotaStale and keep
	// the exhausted window closed.
	now3 := now2.Add(30 * time.Second)
	qExhaust := q2
	qExhaust.Sequence = 7
	qExhaust.ObservedAt = now3
	qExhaust.ExpiresAt = now3.Add(5 * time.Minute)
	qExhaust.Limit = 100
	qExhaust.Used = 100
	qExhaust.Usage = []UsageReport{{ID: "u1", Units: 60}, {ID: "u2", Units: 40}}
	if err := RefreshQuota(ctx, db, qExhaust, now3); err != nil {
		t.Fatalf("RefreshQuota(exhausted): %v", err)
	}
	qHigherLimit := qExhaust
	qHigherLimit.Sequence = 8
	qHigherLimit.Limit = 200
	if err := RefreshQuota(ctx, db, qHigherLimit, now3.Add(time.Second)); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("higher sequence increasing limit without advancing observed_at = %v, want ErrQuotaStale", err)
	}
	if err := reserveInTx(t, db, "exhausted-stays-closed", allow10, now3.Add(time.Second)); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve after rejected limit increase on exhausted window = %v, want ErrQuotaExhausted", err)
	}
}

func TestQuotaDedupAcrossHarnessesAndImmutableUsageIDs(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)

	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account:    "acct-claude-pro",
		Bucket:     "sonnet-5h",
		Provider:   "mac",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}

	// Harness 1 reports u1 (with duplicate entry inside same slice).
	q1 := baseTelemetry(now, reset)
	q1.Harness = "mac-codex"
	q1.Sequence = 1
	q1.Limit = 100
	q1.Used = 20
	q1.Usage = []UsageReport{
		{ID: "u1", Harness: "mac-codex", Units: 20},
		{ID: "u1", Harness: "mac-codex", Units: 20},
	}
	if err := RefreshQuota(ctx, db, q1, now); err != nil {
		t.Fatalf("RefreshQuota(q1): %v", err)
	}

	// Harness 2 reports overlapping u1 + new u2 under the same authoritative provider.
	q2 := baseTelemetry(now.Add(10*time.Second), reset)
	q2.Harness = "mac-agy"
	q2.Sequence = 2
	q2.Limit = 100
	q2.Used = 45
	q2.Usage = []UsageReport{
		{ID: "u1", Harness: "mac-agy", Units: 20},
		{ID: "u2", Harness: "mac-agy", Units: 25},
	}
	if err := RefreshQuota(ctx, db, q2, now.Add(10*time.Second)); err != nil {
		t.Fatalf("RefreshQuota(q2): %v", err)
	}

	// Harness 3 tries to mutate immutable usage ID u1 from 20 -> 15 (must fail and roll back).
	qBad := baseTelemetry(now.Add(20*time.Second), reset)
	qBad.Harness = "elora-worker"
	qBad.Sequence = 3
	qBad.Limit = 100
	qBad.Used = 45
	qBad.Usage = []UsageReport{
		{ID: "u1", Harness: "elora-worker", Units: 15},
		{ID: "u3", Harness: "elora-worker", Units: 5},
	}
	if err := RefreshQuota(ctx, db, qBad, now.Add(20*time.Second)); !errors.Is(err, ErrQuotaConflict) {
		t.Fatalf("mutating immutable usage ID = %v, want ErrQuotaConflict", err)
	}

	// Because qBad rolled back, u3 was NOT inserted and sequence stayed at 2 (so valid seq=3 succeeds).
	q3 := baseTelemetry(now.Add(25*time.Second), reset)
	q3.Harness = "elora-worker"
	q3.Sequence = 3
	q3.Limit = 100
	q3.Used = 50
	q3.Usage = []UsageReport{
		{ID: "u1", Harness: "elora-worker", Units: 20},
		{ID: "u2", Harness: "elora-worker", Units: 25},
		{ID: "u3", Harness: "elora-worker", Units: 5},
	}
	if err := RefreshQuota(ctx, db, q3, now.Add(25*time.Second)); err != nil {
		t.Fatalf("RefreshQuota(q3 after rollback): %v", err)
	}

	// Total usage across all 3 harnesses is 50 (not 20+20+20+25+20+25+5=135), so 50 remains.
	allow50 := &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}
	if err := reserveInTx(t, db, "req-exact-50", allow50, now.Add(30*time.Second)); err != nil {
		t.Fatalf("reserve remaining 50 = %v, want nil", err)
	}
	allow1 := &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}
	if err := reserveInTx(t, db, "req-over-1", allow1, now.Add(30*time.Second)); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve 1 past limit = %v, want ErrQuotaExhausted", err)
	}
}

func TestQuotaAccountingNoDoubleChargeAndConservativeReservations(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)

	t.Run("sequential jobs reconciled by ID without double charging", func(t *testing.T) {
		db := openQuotaTestDB(t)
		q := baseTelemetry(now, reset)
		q.Limit = 100
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q.Account, Bucket: q.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q, now); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		var cumulative []UsageReport
		for i := 1; i <= 4; i++ {
			id := fmt.Sprintf("job-%d", i)
			if err := reserveInTx(t, db, id, &Allowance{
				Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 25,
			}, now.Add(time.Duration(i)*time.Second)); err != nil {
				t.Fatalf("reserve %s = %v, want nil", id, err)
			}
			cumulative = append(cumulative, UsageReport{ID: id, Units: 25})
			next := baseTelemetry(now.Add(time.Duration(i)*time.Second), reset)
			next.Sequence = uint64(i + 1)
			next.Limit = 100
			next.Used = int64(i * 25)
			next.Usage = cumulative
			if err := RefreshQuota(ctx, db, next, now.Add(time.Duration(i)*time.Second)); err != nil {
				t.Fatalf("RefreshQuota(%d): %v", i+1, err)
			}
		}

		// All 100 units consumed; 1 more unit must fail.
		if err := reserveInTx(t, db, "job-5", &Allowance{
			Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 1,
		}, now.Add(10*time.Second)); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve job-5 = %v, want ErrQuotaExhausted", err)
		}
	})

	t.Run("unreconciled reservations remain conservative on anonymous Used increase", func(t *testing.T) {
		db := openQuotaTestDB(t)
		q := baseTelemetry(now, reset)
		q.Limit = 100
		q.Used = 20
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q.Account, Bucket: q.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q, now); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reserve 30 (committed = 20 + 30 = 50).
		if err := reserveInTx(t, db, "job-unreconciled", &Allowance{
			Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 30,
		}, now); err != nil {
			t.Fatalf("reserve job-unreconciled: %v", err)
		}

		// Aggregate Used climbs to 50 with NO itemized IDs: reservation stays conservative (50 + 30 = 80).
		q2 := baseTelemetry(now.Add(10*time.Second), reset)
		q2.Sequence = 2
		q2.Limit = 100
		q2.Used = 50
		if err := RefreshQuota(ctx, db, q2, now.Add(10*time.Second)); err != nil {
			t.Fatalf("RefreshQuota(2): %v", err)
		}

		if err := reserveInTx(t, db, "job-21", &Allowance{
			Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 21,
		}, now.Add(10*time.Second)); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 21 with 20 conservative remaining = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "job-20", &Allowance{
			Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 20,
		}, now.Add(10*time.Second)); err != nil {
			t.Fatalf("reserve 20 conservative remaining = %v, want nil", err)
		}
	})

	t.Run("matched reservation underuse stays conservative and overuse captures delta", func(t *testing.T) {
		db := openQuotaTestDB(t)
		q := baseTelemetry(now, reset)
		q.Limit = 100
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q.Account, Bucket: q.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q, now); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reserve j-under=30 and j-over=20 (committed=50).
		if err := reserveInTx(t, db, "j-under", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 30}, now); err != nil {
			t.Fatalf("reserve j-under: %v", err)
		}
		if err := reserveInTx(t, db, "j-over", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 20}, now); err != nil {
			t.Fatalf("reserve j-over: %v", err)
		}

		// Report j-under=20 (under reserved 30 -> stays 30) and j-over=35 (over reserved 20 -> becomes 35).
		// Total committed = max(30,20) + max(20,35) = 65 (NOT 50+55=105 double charge, NOT 55 replenished!).
		q2 := baseTelemetry(now.Add(10*time.Second), reset)
		q2.Sequence = 2
		q2.Limit = 100
		q2.Used = 55
		q2.Usage = []UsageReport{
			{ID: "j-under", Units: 20},
			{ID: "j-over", Units: 35},
		}
		if err := RefreshQuota(ctx, db, q2, now.Add(10*time.Second)); err != nil {
			t.Fatalf("RefreshQuota(2): %v", err)
		}

		if err := reserveInTx(t, db, "too-much", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 36}, now.Add(10*time.Second)); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 36 with 35 left = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "exact-35", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 35}, now.Add(10*time.Second)); err != nil {
			t.Fatalf("reserve 35 left = %v, want nil", err)
		}
	})

	t.Run("lagging aggregate Used cannot replenish prior unitemized usage", func(t *testing.T) {
		db := openQuotaTestDB(t)
		q1 := baseTelemetry(now, reset)
		q1.Limit = 100
		q1.Used = 50 // 50 units of unitemized usage already spent before local reservations.
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q1.Account, Bucket: q1.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q1, now); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reserve r1=30 (committed = 50 + 30 = 80).
		if err := reserveInTx(t, db, "r1", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 30}, now); err != nil {
			t.Fatalf("reserve r1: %v", err)
		}

		// Lagging aggregate Used stays at 50 while r1=30 is itemized.
		// Committed MUST remain 80 (50 prior + 30 r1), NOT drop to 50.
		q2 := baseTelemetry(now.Add(10*time.Second), reset)
		q2.Sequence = 2
		q2.Limit = 100
		q2.Used = 50
		q2.Usage = []UsageReport{{ID: "r1", Units: 30}}
		if err := RefreshQuota(ctx, db, q2, now.Add(10*time.Second)); err != nil {
			t.Fatalf("RefreshQuota(2): %v", err)
		}

		// Reserve r2=15 => committed = 95.
		if err := reserveInTx(t, db, "r2", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 15}, now.Add(10*time.Second)); err != nil {
			t.Fatalf("reserve r2: %v", err)
		}
		// Only 5 units left; 6 must fail.
		if err := reserveInTx(t, db, "r3-fail", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 6}, now.Add(10*time.Second)); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 6 with 5 left = %v, want ErrQuotaExhausted", err)
		}

		// Provider catches up: Used=95 with r1=30, r2=15 => still 95 (no double charge!), so 5 fits.
		q3 := baseTelemetry(now.Add(20*time.Second), reset)
		q3.Sequence = 3
		q3.Limit = 100
		q3.Used = 95
		q3.Usage = []UsageReport{{ID: "r1", Units: 30}, {ID: "r2", Units: 15}}
		if err := RefreshQuota(ctx, db, q3, now.Add(20*time.Second)); err != nil {
			t.Fatalf("RefreshQuota(3): %v", err)
		}
		if err := reserveInTx(t, db, "r3-ok", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 5}, now.Add(20*time.Second)); err != nil {
			t.Fatalf("reserve final 5 = %v, want nil", err)
		}
	})

	t.Run("retro-itemized external usage does not double charge and blocks reusing usage ID", func(t *testing.T) {
		db := openQuotaTestDB(t)
		q1 := baseTelemetry(now, reset)
		q1.Limit = 100
		q1.Used = 50
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q1.Account, Bucket: q1.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q1, now); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		q2 := baseTelemetry(now.Add(10*time.Second), reset)
		q2.Sequence = 2
		q2.Limit = 100
		q2.Used = 50
		q2.Usage = []UsageReport{{ID: "ext-1", Units: 50}}
		if err := RefreshQuota(ctx, db, q2, now.Add(10*time.Second)); err != nil {
			t.Fatalf("RefreshQuota(2): %v", err)
		}

		// Cannot create a brand-new reservation reusing an already-recorded usage ID.
		if err := reserveInTx(t, db, "ext-1", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 10}, now.Add(10*time.Second)); !errors.Is(err, ErrQuotaConflict) {
			t.Fatalf("reserve existing usage ID = %v, want ErrQuotaConflict", err)
		}

		// 50 units remain (not 0).
		if err := reserveInTx(t, db, "local-50", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, now.Add(10*time.Second)); err != nil {
			t.Fatalf("reserve remaining 50 = %v, want nil", err)
		}
	})

	t.Run("prior reservation excess preserved alongside baseline on lagging aggregate", func(t *testing.T) {
		db := openQuotaTestDB(t)
		q1 := baseTelemetry(now, reset)
		q1.Limit = 100
		q1.Used = 0
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q1.Account, Bucket: q1.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q1, now); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reserve A=40 at t+0 (committed = 40).
		if err := reserveInTx(t, db, "A", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 40}, now); err != nil {
			t.Fatalf("reserve A: %v", err)
		}

		// Refresh Used=60 with A=10 itemized: 50 anonymous + 10 A + 30 A-excess = 90 committed.
		t1 := now.Add(10 * time.Second)
		q2 := baseTelemetry(t1, reset)
		q2.Sequence = 2
		q2.Limit = 100
		q2.Used = 60
		q2.Usage = []UsageReport{{ID: "A", Units: 10}}
		if err := RefreshQuota(ctx, db, q2, t1); err != nil {
			t.Fatalf("RefreshQuota(2): %v", err)
		}

		// Reserve B=10 at t1, reaching 100 committed (50 anonymous + 40 A + 10 B).
		if err := reserveInTx(t, db, "B", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 10}, t1); err != nil {
			t.Fatalf("reserve B: %v", err)
		}

		// Refresh Used=60 (lagging aggregate) with A=10 and B=10 itemized.
		// Committed MUST remain 100 (50 anonymous + 40 A conservative + 10 B), NOT drop to 90.
		t2 := now.Add(20 * time.Second)
		q3 := baseTelemetry(t2, reset)
		q3.Sequence = 3
		q3.Limit = 100
		q3.Used = 60
		q3.Usage = []UsageReport{{ID: "A", Units: 10}, {ID: "B", Units: 10}}
		if err := RefreshQuota(ctx, db, q3, t2); err != nil {
			t.Fatalf("RefreshQuota(3): %v", err)
		}

		if err := reserveInTx(t, db, "C-fail", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after lagging reconciliation at 100/100 = %v, want ErrQuotaExhausted", err)
		}

		// Even when provider catches up to Used=70, committed stays 100 (zero double charge, zero replenishment).
		t3 := now.Add(30 * time.Second)
		q4 := baseTelemetry(t3, reset)
		q4.Sequence = 4
		q4.Limit = 100
		q4.Used = 70
		q4.Usage = []UsageReport{{ID: "A", Units: 10}, {ID: "B", Units: 10}}
		if err := RefreshQuota(ctx, db, q4, t3); err != nil {
			t.Fatalf("RefreshQuota(4): %v", err)
		}
		if err := reserveInTx(t, db, "C-still-full", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t3); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after provider catch-up at 100/100 = %v, want ErrQuotaExhausted", err)
		}
	})

	t.Run("delayed usage report observed before reservation creation cannot reconcile reservation", func(t *testing.T) {
		db := openQuotaTestDB(t)
		t0 := now
		t1 := now.Add(1 * time.Second)
		t2 := now.Add(2 * time.Second)
		t3 := now.Add(3 * time.Second)
		t4 := now.Add(4 * time.Second)

		q1 := baseTelemetry(t0, reset)
		q1.Sequence = 1
		q1.Limit = 100
		q1.Used = 0
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q1.Account, Bucket: q1.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q1, t0); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reservation of 50 created at t+2.
		if err := reserveInTx(t, db, "delayed-id", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t2); err != nil {
			t.Fatalf("reserve delayed-id at t+2: %v", err)
		}

		// Delayed higher-sequence sample observed at t+1 (< t+2) arrives at t+3 with Used=50 and Usage ID "delayed-id".
		// Because the reported usage predates reservation creation, it MUST NOT reconcile the t+2 reservation:
		// committed = 50 (reported at t+1) + 50 (retained reservation from t+2) = 100.
		qDelayed := baseTelemetry(t1, reset)
		qDelayed.Sequence = 2
		qDelayed.ObservedAt = t1
		qDelayed.ExpiresAt = t1.Add(5 * time.Minute)
		qDelayed.Limit = 100
		qDelayed.Used = 50
		qDelayed.Usage = []UsageReport{{ID: "delayed-id", Units: 50}}
		if err := RefreshQuota(ctx, db, qDelayed, t3); err != nil {
			t.Fatalf("RefreshQuota(delayed): %v", err)
		}

		if err := reserveInTx(t, db, "extra-50", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t3); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 50 after delayed pre-reservation usage = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "extra-1", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t3); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after delayed pre-reservation usage = %v, want ErrQuotaExhausted", err)
		}

		// Repeating the same ID in a later sample observed at t+4 MUST preserve its immutable first observed_at (t+1)
		// and MUST still NOT retroactively reconcile the t+2 reservation.
		qLater := baseTelemetry(t4, reset)
		qLater.Sequence = 3
		qLater.ObservedAt = t4
		qLater.ExpiresAt = t4.Add(5 * time.Minute)
		qLater.Limit = 100
		qLater.Used = 50
		qLater.Usage = []UsageReport{{ID: "delayed-id", Units: 50}}
		if err := RefreshQuota(ctx, db, qLater, t4); err != nil {
			t.Fatalf("RefreshQuota(later): %v", err)
		}
		if err := reserveInTx(t, db, "extra-after-repeat", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t4); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after repeated delayed usage = %v, want ErrQuotaExhausted", err)
		}
	})

	t.Run("delayed aggregate telemetry predating reservation preserves baseline on lagging reconciliation", func(t *testing.T) {
		db := openQuotaTestDB(t)
		t0 := now
		t1 := now.Add(1 * time.Second)
		t2 := now.Add(2 * time.Second)
		t3 := now.Add(3 * time.Second)
		t4 := now.Add(4 * time.Second)
		t5 := now.Add(5 * time.Second)

		q1 := baseTelemetry(t0, reset)
		q1.Sequence = 1
		q1.Limit = 100
		q1.Used = 0
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: q1.Account, Bucket: q1.Bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, db, q1, t0); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reserve A=50 at t+2 (initial base_used=0).
		if err := reserveInTx(t, db, "A", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t2); err != nil {
			t.Fatalf("reserve A at t+2: %v", err)
		}

		// At t+3 ingest sequence 2 observed at t+1 (< t+2) with Used=50 and no IDs.
		// Those 50 units necessarily predate A and must advance A's baseline to 50.
		qDelayedAgg := baseTelemetry(t1, reset)
		qDelayedAgg.Sequence = 2
		qDelayedAgg.ObservedAt = t1
		qDelayedAgg.ExpiresAt = t1.Add(5 * time.Minute)
		qDelayedAgg.Limit = 100
		qDelayedAgg.Used = 50
		if err := RefreshQuota(ctx, db, qDelayedAgg, t3); err != nil {
			t.Fatalf("RefreshQuota(delayed aggregate): %v", err)
		}

		// At t+4 ingest sequence 3 with lagging Used=50 and first itemized A=50.
		// Committed MUST remain 100 (50 predating A + 50 A), NOT drop to 50.
		qReconcile := baseTelemetry(t4, reset)
		qReconcile.Sequence = 3
		qReconcile.ObservedAt = t4
		qReconcile.ExpiresAt = t4.Add(5 * time.Minute)
		qReconcile.Limit = 100
		qReconcile.Used = 50
		qReconcile.Usage = []UsageReport{{ID: "A", Units: 50}}
		if err := RefreshQuota(ctx, db, qReconcile, t4); err != nil {
			t.Fatalf("RefreshQuota(lagging reconcile): %v", err)
		}

		if err := reserveInTx(t, db, "B-50", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t4); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 50 after delayed aggregate + lagging reconciliation = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "B-1", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t4); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after delayed aggregate + lagging reconciliation = %v, want ErrQuotaExhausted", err)
		}

		// Provider catches up to Used=100: stays 100 with zero double charge.
		qCatchup := baseTelemetry(t5, reset)
		qCatchup.Sequence = 4
		qCatchup.ObservedAt = t5
		qCatchup.ExpiresAt = t5.Add(5 * time.Minute)
		qCatchup.Limit = 100
		qCatchup.Used = 100
		qCatchup.Usage = []UsageReport{{ID: "A", Units: 50}}
		if err := RefreshQuota(ctx, db, qCatchup, t5); err != nil {
			t.Fatalf("RefreshQuota(catchup): %v", err)
		}
		if err := reserveInTx(t, db, "B-after-catchup", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t5); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after catchup = %v, want ErrQuotaExhausted", err)
		}
	})

	t.Run("same-epoch re-sequencing at unchanged observed_at cannot reconcile reservation and replenish capacity", func(t *testing.T) {
		db := openQuotaTestDB(t)
		t0 := now
		t1 := now.Add(1 * time.Second)
		t2 := now.Add(2 * time.Second)
		t3 := now.Add(3 * time.Second)

		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: "acct-claude-pro", Bucket: "sonnet-5h", Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		q1 := baseTelemetry(t0, reset)
		q1.Sequence = 1
		q1.Limit = 100
		q1.Used = 0
		if err := RefreshQuota(ctx, db, q1, t0); err != nil {
			t.Fatalf("RefreshQuota(1): %v", err)
		}

		// Reserve A=50 at t1.
		if err := reserveInTx(t, db, "A", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t1); err != nil {
			t.Fatalf("reserve A=50: %v", err)
		}

		// Report Used=50 without IDs at t2: committed = 50 + 50 = 100 (0 available).
		q2 := baseTelemetry(t2, reset)
		q2.Sequence = 2
		q2.ObservedAt = t2
		q2.ExpiresAt = t2.Add(5 * time.Minute)
		q2.Limit = 100
		q2.Used = 50
		if err := RefreshQuota(ctx, db, q2, t2); err != nil {
			t.Fatalf("RefreshQuota(2): %v", err)
		}
		if err := reserveInTx(t, db, "full-check", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 at 100/100 conservative = %v, want ErrQuotaExhausted", err)
		}

		// Increment Sequence at unchanged ObservedAt=t2, expiry, limit, Used=50, adding A=50:
		// MUST be rejected (ErrQuotaStale) and MUST NOT reopen 50 units without a newer observation.
		q3Stale := q2
		q3Stale.Sequence = 3
		q3Stale.Usage = []UsageReport{{ID: "A", Units: 50}}
		if err := RefreshQuota(ctx, db, q3Stale, t2); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(seq 3 adding A=50 at unchanged observed_at) = %v, want ErrQuotaStale", err)
		}
		if err := reserveInTx(t, db, "no-reopen-50", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 50 after rejected unchanged-observed_at reconcile = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "no-reopen-1", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after rejected unchanged-observed_at reconcile = %v, want ErrQuotaExhausted", err)
		}

		// Advancing ObservedAt to t3 (> t2) reconciles A=50 cleanly and admits the remaining 50.
		q3Fresh := baseTelemetry(t3, reset)
		q3Fresh.Sequence = 3
		q3Fresh.ObservedAt = t3
		q3Fresh.ExpiresAt = t3.Add(5 * time.Minute)
		q3Fresh.Limit = 100
		q3Fresh.Used = 50
		q3Fresh.Usage = []UsageReport{{ID: "A", Units: 50}}
		if err := RefreshQuota(ctx, db, q3Fresh, t3); err != nil {
			t.Fatalf("RefreshQuota(3 advancing observed_at): %v", err)
		}
		if err := reserveInTx(t, db, "B-50", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 50}, t3); err != nil {
			t.Fatalf("reserve 50 after advancing observed_at reconcile = %v, want nil", err)
		}
		if err := reserveInTx(t, db, "C-1", &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset, Units: 1}, t3); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 past 100/100 = %v, want ErrQuotaExhausted", err)
		}
	})
}

func TestTelemetryStrictJSONDecoding(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)
	exp := now.Add(5 * time.Minute)

	validObj := fmt.Sprintf(
		`{"account":"acct-claude-pro","bucket":"sonnet-5h","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0}`,
		reset.Format(time.RFC3339Nano),
		now.Format(time.RFC3339Nano),
		exp.Format(time.RFC3339Nano),
	)

	// Valid JSON with explicit used=0 decodes cleanly and grants via RefreshQuota + reservePaid.
	var decoded Telemetry
	if err := json.Unmarshal([]byte(validObj), &decoded); err != nil {
		t.Fatalf("Unmarshal(valid used=0) = %v, want nil", err)
	}
	if decoded.Used != 0 || decoded.Limit != 100 || decoded.Sequence != 1 || decoded.Account != "acct-claude-pro" {
		t.Fatalf("decoded = %+v, unexpected fields", decoded)
	}
	db := openQuotaTestDB(t)
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: decoded.Account, Bucket: decoded.Bucket, Provider: decoded.Provider, AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, db, decoded, now); err != nil {
		t.Fatalf("RefreshQuota(decoded used=0): %v", err)
	}
	if err := reserveInTx(t, db, "json-zero-ok", &Allowance{
		Account: decoded.Account, Bucket: decoded.Bucket, Reset: reset, Units: 100,
	}, now); err != nil {
		t.Fatalf("reserve after explicit used=0 = %v, want nil", err)
	}

	// Round-trip marshal -> unmarshal including optional harness and usage slice.
	orig := baseTelemetry(now, reset)
	orig.Used = 25
	orig.Usage = []UsageReport{{ID: "u1", Harness: "mac-codex", Units: 25}}
	marshaled, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal(orig): %v", err)
	}
	var roundTrip Telemetry
	if err := json.Unmarshal(marshaled, &roundTrip); err != nil {
		t.Fatalf("Unmarshal(roundTrip): %v", err)
	}
	if roundTrip.Used != 25 || len(roundTrip.Usage) != 1 || roundTrip.Usage[0].ID != "u1" || roundTrip.Usage[0].Units != 25 {
		t.Fatalf("roundTrip mismatch: %+v", roundTrip)
	}

	// Empty usage array is valid.
	emptyUsageJSON := fmt.Sprintf(
		`{"account":"acct-claude-pro","bucket":"sonnet-5h","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":0,"used":0,"usage":[]}`,
		reset.Format(time.RFC3339Nano),
		now.Format(time.RFC3339Nano),
		exp.Format(time.RFC3339Nano),
	)
	var emptyUsage Telemetry
	if err := json.Unmarshal([]byte(emptyUsageJSON), &emptyUsage); err != nil {
		t.Fatalf("Unmarshal(empty usage + limit=0 used=0) = %v, want nil", err)
	}

	// Helper to build a JSON object with arbitrary field overrides/deletions.
	makeJSON := func(modify func(map[string]any)) []byte {
		m := map[string]any{
			"account":     "acct-claude-pro",
			"bucket":      "sonnet-5h",
			"reset":       reset.Format(time.RFC3339Nano),
			"provider":    "mac",
			"sequence":    1,
			"observed_at": now.Format(time.RFC3339Nano),
			"expires_at":  exp.Format(time.RFC3339Nano),
			"limit":       100,
			"used":        0,
		}
		modify(m)
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return b
	}

	rejectCases := []struct {
		name string
		raw  []byte
	}{
		{"omitted used", makeJSON(func(m map[string]any) { delete(m, "used") })},
		{"null used", makeJSON(func(m map[string]any) { m["used"] = nil })},
		{"omitted limit", makeJSON(func(m map[string]any) { delete(m, "limit") })},
		{"null limit", makeJSON(func(m map[string]any) { m["limit"] = nil })},
		{"omitted account", makeJSON(func(m map[string]any) { delete(m, "account") })},
		{"omitted bucket", makeJSON(func(m map[string]any) { delete(m, "bucket") })},
		{"omitted reset", makeJSON(func(m map[string]any) { delete(m, "reset") })},
		{"omitted provider", makeJSON(func(m map[string]any) { delete(m, "provider") })},
		{"omitted sequence", makeJSON(func(m map[string]any) { delete(m, "sequence") })},
		{"omitted observed_at", makeJSON(func(m map[string]any) { delete(m, "observed_at") })},
		{"omitted expires_at", makeJSON(func(m map[string]any) { delete(m, "expires_at") })},
		{"null account", makeJSON(func(m map[string]any) { m["account"] = nil })},
		{"null harness", makeJSON(func(m map[string]any) { m["harness"] = nil })},
		{"null usage", makeJSON(func(m map[string]any) { m["usage"] = nil })},
		{"null usage element", makeJSON(func(m map[string]any) { m["usage"] = []any{nil} })},
		{"unknown field", makeJSON(func(m map[string]any) { m["extra"] = 1 })},
		{"case mismatched Used field", makeJSON(func(m map[string]any) { delete(m, "used"); m["Used"] = 0 })},
		{"string used", makeJSON(func(m map[string]any) { m["used"] = "0" })},
		{"float used", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0.0}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"scientific used", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":1e2}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"negative sequence", makeJSON(func(m map[string]any) { m["sequence"] = -1 })},
		{"duplicate used key", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":60,"used":0}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"top-level null", []byte(`null`)},
		{"trailing json object", []byte(validObj + `{}`)},
		{"trailing token", []byte(validObj + ` 123`)},
		{"usage missing units", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"u1"}]}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"usage null units", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"u1","units":null}]}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"usage duplicate key", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"u1","units":60,"units":1}]}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"usage unknown key", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"u1","units":10,"extra":true}]}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"unpaired high surrogate usage ids", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"\ud800","units":60},{"id":"\ud801","units":60}]}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"unpaired low surrogate account", []byte(fmt.Sprintf(`{"account":"\udc00","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"escaped U+FFFD usage id", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"\ufffd","units":10}]}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"literal U+FFFD account", []byte(fmt.Sprintf(`{"account":"acct-\ufffd","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"raw invalid UTF-8 byte in usage id", append(append([]byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"u-`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano))), 0xff), []byte(`","units":10}]}`)...)},
		{"non-ASCII identifier", []byte(fmt.Sprintf(`{"account":"acct-é","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0}`, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano)))},
		{"oversized identifier", makeJSON(func(m map[string]any) { m["account"] = strings.Repeat("a", maxQuotaIdentifierLen+1) })},
		{"malformed timezone minute -00:60", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-12-14T03:00:00Z","expires_at":"2026-12-14T02:05:00-00:60","limit":100,"used":0}`, reset.Format(time.RFC3339Nano)))},
		{"malformed timezone minute +00:60", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-12-14T03:00:00Z","expires_at":"2026-12-14T04:05:00+00:60","limit":100,"used":0}`, reset.Format(time.RFC3339Nano)))},
		{"malformed timezone hour +24:00", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-12-14T03:00:00Z","expires_at":"2026-12-15T03:05:00+24:00","limit":100,"used":0}`, reset.Format(time.RFC3339Nano)))},
		{"non-leap feb 29 timestamp", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-02-29T03:00:00Z","expires_at":"2026-03-01T03:05:00Z","limit":100,"used":0}`, reset.Format(time.RFC3339Nano)))},
		{"trailing dot in fractional seconds", []byte(fmt.Sprintf(`{"account":"a","bucket":"b","reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-12-14T03:00:00.Z","expires_at":"2026-12-14T03:05:00Z","limit":100,"used":0}`, reset.Format(time.RFC3339Nano)))},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			var q Telemetry
			if err := q.UnmarshalJSON(tc.raw); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("Telemetry.UnmarshalJSON(%s) = %v, want ErrQuotaInvalid", tc.name, err)
			}
		})
	}

	// Valid non-UTC RFC 3339 offsets (+05:30, -08:00) and fractional seconds decode cleanly.
	validOffsetJSON := fmt.Sprintf(
		`{"account":"acct_1:sub/org@host-a.b","bucket":"sonnet-5h","reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-12-13T19:00:00.123456789-08:00","expires_at":"2026-12-14T08:35:00+05:30","limit":100,"used":0}`,
		reset.Format(time.RFC3339Nano),
	)
	var validOffset Telemetry
	if err := json.Unmarshal([]byte(validOffsetJSON), &validOffset); err != nil {
		t.Fatalf("Unmarshal(valid offsets) = %v, want nil", err)
	}

	// Admission regressions: malformed surrogate usage IDs and malformed "-00:60" expiry
	// MUST fail closed at decode/ingest and MUST NOT authorize any reservation.
	t.Run("malformed unicode usage ids and invalid offset cannot authorize admission", func(t *testing.T) {
		regDB := openQuotaTestDB(t)
		const (
			regAcct   = "acct-reg"
			regBucket = "sonnet-5h"
		)
		if err := ConfigureQuotaAuthority(ctx, regDB, QuotaAuthority{
			Account: regAcct, Bucket: regBucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}

		// 1. Two 60-unit reports with distinct unpaired surrogates "\ud800" and "\ud801":
		// must fail closed before lossy U+FFFD deduplication could drop one and admit 40 units.
		surrogateJSON := []byte(fmt.Sprintf(
			`{"account":%q,"bucket":%q,"reset":%q,"provider":"mac","sequence":1,"observed_at":%q,"expires_at":%q,"limit":100,"used":0,"usage":[{"id":"\ud800","units":60},{"id":"\ud801","units":60}]}`,
			regAcct, regBucket, reset.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), exp.Format(time.RFC3339Nano),
		))
		var qSur Telemetry
		if err := json.Unmarshal(surrogateJSON, &qSur); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("Unmarshal(unpaired surrogate usage IDs) = %v, want ErrQuotaInvalid", err)
		}
		// Direct Go calls carrying U+FFFD or invalid UTF-8 usage IDs also fail closed.
		directBad := baseTelemetry(now, reset)
		directBad.Account = regAcct
		directBad.Bucket = regBucket
		directBad.Usage = []UsageReport{{ID: "\ufffd", Units: 60}}
		if err := RefreshQuota(ctx, regDB, directBad, now); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("RefreshQuota(direct U+FFFD usage ID) = %v, want ErrQuotaInvalid", err)
		}
		directBad.Usage = []UsageReport{{ID: string([]byte{0xff}), Units: 60}}
		if err := RefreshQuota(ctx, regDB, directBad, now); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("RefreshQuota(direct invalid UTF-8 usage ID) = %v, want ErrQuotaInvalid", err)
		}

		// 2. Malformed expiry "2026-12-14T02:05:00-00:60" with observation at 03:00Z must be rejected
		// and MUST NOT authorize admission at 03:01Z.
		badOffsetJSON := []byte(fmt.Sprintf(
			`{"account":%q,"bucket":%q,"reset":%q,"provider":"mac","sequence":1,"observed_at":"2026-12-14T03:00:00Z","expires_at":"2026-12-14T02:05:00-00:60","limit":100,"used":0}`,
			regAcct, regBucket, reset.Format(time.RFC3339Nano),
		))
		var qBadOff Telemetry
		if err := json.Unmarshal(badOffsetJSON, &qBadOff); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("Unmarshal(expiry -00:60) = %v, want ErrQuotaInvalid", err)
		}

		// No valid telemetry was admitted, so reservation at 03:01Z stays closed.
		if err := reserveInTx(t, regDB, "denied-40", &Allowance{
			Account: regAcct, Bucket: regBucket, Reset: reset, Units: 40,
		}, now.Add(time.Minute)); !errors.Is(err, ErrQuotaMissing) {
			t.Fatalf("reserve after rejected malformed JSON telemetry = %v, want ErrQuotaMissing", err)
		}
	})

	// Slice containing null element must also fail closed.
	var slice []Telemetry
	if err := json.Unmarshal([]byte(`[null]`), &slice); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("json.Unmarshal([null]) = %v, want ErrQuotaInvalid", err)
	}
}

func TestQuotaAuthorityAndAllowanceStrictJSONDecoding(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)

	// Valid QuotaAuthority round-trip (both enabled and explicitly denied).
	validEnabled := QuotaAuthority{Account: "shared", Bucket: "tokens", Provider: "mac", AllowGrant: true}
	rawEnabled, err := json.Marshal(validEnabled)
	if err != nil {
		t.Fatalf("Marshal(validEnabled): %v", err)
	}
	var gotEnabled QuotaAuthority
	if err := json.Unmarshal(rawEnabled, &gotEnabled); err != nil {
		t.Fatalf("Unmarshal(validEnabled) = %v, want nil", err)
	}
	if gotEnabled != validEnabled {
		t.Fatalf("gotEnabled = %+v, want %+v", gotEnabled, validEnabled)
	}

	var gotDenied QuotaAuthority
	if err := json.Unmarshal([]byte(`{"account":"shared","bucket":"tokens","allow_grant":false}`), &gotDenied); err != nil {
		t.Fatalf("Unmarshal(validDenied without provider) = %v, want nil", err)
	}
	if gotDenied.AllowGrant || gotDenied.Provider != "" {
		t.Fatalf("gotDenied = %+v, want AllowGrant=false Provider=\"\"", gotDenied)
	}

	// Reject duplicate, case-variant, unknown, null, malformed Unicode, invalid ID, and trailing authority fields.
	badAuthorityCases := []struct {
		name string
		raw  []byte
	}{
		{"case-variant ALLOW_GRANT override", []byte(`{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":false,"ALLOW_GRANT":true}`)},
		{"duplicate allow_grant key", []byte(`{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":false,"allow_grant":true}`)},
		{"case-variant Provider key", []byte(`{"account":"shared","bucket":"tokens","Provider":"mac","allow_grant":true}`)},
		{"unknown field", []byte(`{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":true,"extra":1}`)},
		{"missing allow_grant", []byte(`{"account":"shared","bucket":"tokens","provider":"mac"}`)},
		{"null allow_grant", []byte(`{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":null}`)},
		{"string allow_grant", []byte(`{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":"true"}`)},
		{"missing account", []byte(`{"bucket":"tokens","provider":"mac","allow_grant":true}`)},
		{"null account", []byte(`{"account":null,"bucket":"tokens","provider":"mac","allow_grant":true}`)},
		{"missing bucket", []byte(`{"account":"shared","provider":"mac","allow_grant":true}`)},
		{"null bucket", []byte(`{"account":"shared","bucket":null,"provider":"mac","allow_grant":true}`)},
		{"null provider", []byte(`{"account":"shared","bucket":"tokens","provider":null,"allow_grant":false}`)},
		{"allow_grant true without provider", []byte(`{"account":"shared","bucket":"tokens","allow_grant":true}`)},
		{"allow_grant true empty provider", []byte(`{"account":"shared","bucket":"tokens","provider":"","allow_grant":true}`)},
		{"unpaired surrogate account", []byte(`{"account":"\ud800","bucket":"tokens","provider":"mac","allow_grant":true}`)},
		{"top-level null", []byte(`null`)},
		{"trailing json", []byte(`{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":false}{}`)},
	}
	for _, tc := range badAuthorityCases {
		t.Run("authority/"+tc.name, func(t *testing.T) {
			var a QuotaAuthority
			if err := a.UnmarshalJSON(tc.raw); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("QuotaAuthority.UnmarshalJSON(%s) = %v, want ErrQuotaInvalid", tc.name, err)
			}
		})
	}
	var authSlice []QuotaAuthority
	if err := json.Unmarshal([]byte(`[null]`), &authSlice); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("json.Unmarshal([null]) into []QuotaAuthority = %v, want ErrQuotaInvalid", err)
	}

	// Regression: ambiguous authority config with "allow_grant":false,"ALLOW_GRANT":true
	// MUST fail closed during decoding and MUST NOT enable paid admission even with fresh telemetry.
	t.Run("ambiguous authority JSON cannot enable admission", func(t *testing.T) {
		db := openQuotaTestDB(t)
		ambiguous := []byte(`[{"account":"shared","bucket":"tokens","provider":"mac","allow_grant":false,"ALLOW_GRANT":true}]`)
		var authorities []QuotaAuthority
		if err := json.Unmarshal(ambiguous, &authorities); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("Unmarshal(ambiguous authority) = %v, want ErrQuotaInvalid", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: "shared", Bucket: "tokens", Reset: reset, Provider: "mac",
			Sequence: 1, ObservedAt: now, ExpiresAt: now.Add(5 * time.Minute),
			Limit: 100, Used: 0,
		}, now); err != nil {
			t.Fatalf("RefreshQuota: %v", err)
		}
		if err := reserveInTx(t, db, "ambiguous-denied", &Allowance{
			Account: "shared", Bucket: "tokens", Reset: reset, Units: 10,
		}, now); !errors.Is(err, ErrQuotaNotAuthoritative) {
			t.Fatalf("reserve after rejected ambiguous authority = %v, want ErrQuotaNotAuthoritative", err)
		}
	})

	// Strict Allowance JSON decoding (round-trip + negative cases).
	validAllow := Allowance{Account: "shared", Bucket: "tokens", Reset: reset, Units: 25}
	rawAllow, err := json.Marshal(validAllow)
	if err != nil {
		t.Fatalf("Marshal(validAllow): %v", err)
	}
	var gotAllow Allowance
	if err := json.Unmarshal(rawAllow, &gotAllow); err != nil {
		t.Fatalf("Unmarshal(validAllow) = %v, want nil", err)
	}
	if gotAllow.Account != validAllow.Account || gotAllow.Bucket != validAllow.Bucket || !gotAllow.Reset.Equal(validAllow.Reset) || gotAllow.Units != validAllow.Units {
		t.Fatalf("gotAllow = %+v, want %+v", gotAllow, validAllow)
	}

	badAllowanceCases := []struct {
		name string
		raw  []byte
	}{
		{"missing units", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q}`, reset.Format(time.RFC3339Nano)))},
		{"null units", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":null}`, reset.Format(time.RFC3339Nano)))},
		{"case-variant UNITS", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":100,"UNITS":1}`, reset.Format(time.RFC3339Nano)))},
		{"duplicate units", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":100,"units":1}`, reset.Format(time.RFC3339Nano)))},
		{"float units", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":1.0}`, reset.Format(time.RFC3339Nano)))},
		{"malformed reset offset", []byte(`{"account":"shared","bucket":"tokens","reset":"2026-12-14T02:05:00-00:60","units":10}`)},
		{"unpaired surrogate account", []byte(fmt.Sprintf(`{"account":"\ud800","bucket":"tokens","reset":%q,"units":10}`, reset.Format(time.RFC3339Nano)))},
		{"unknown field", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":10,"extra":1}`, reset.Format(time.RFC3339Nano)))},
		{"top-level null", []byte(`null`)},
		{"trailing json", []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":10}{}`, reset.Format(time.RFC3339Nano)))},
	}
	for _, tc := range badAllowanceCases {
		t.Run("allowance/"+tc.name, func(t *testing.T) {
			var a Allowance
			if err := a.UnmarshalJSON(tc.raw); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("Allowance.UnmarshalJSON(%s) = %v, want ErrQuotaInvalid", tc.name, err)
			}
		})
	}

	// Symmetric MarshalJSON validation across Allowance, QuotaAuthority, UsageReport, and Telemetry.
	minusOne := time.FixedZone("UTC-1", -3600)
	t.Run("symmetric marshal rejects invalid quota structs before serialization", func(t *testing.T) {
		badAllows := []Allowance{
			{Account: "acct+team", Bucket: "pro", Reset: reset, Units: 1},
			{Account: "acct", Bucket: "bad bucket", Reset: reset, Units: 1},
			{Account: "acct", Bucket: "pro", Reset: time.Time{}, Units: 1},
			{Account: "acct", Bucket: "pro", Reset: time.Date(2201, 1, 1, 0, 0, 0, 0, time.UTC), Units: 1},
			{Account: "acct", Bucket: "pro", Reset: time.Date(2200, 12, 31, 23, 59, 59, 0, minusOne), Units: 1},
		}
		for i, a := range badAllows {
			if _, err := json.Marshal(a); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("Marshal(badAllowance[%d]) = %v, want ErrQuotaInvalid", i, err)
			}
		}

		badAuths := []QuotaAuthority{
			{Account: "acct+team", Bucket: "pro", Provider: "mac", AllowGrant: true},
			{Account: "acct", Bucket: "pro", Provider: "", AllowGrant: true},
			{Account: "acct", Bucket: "pro", Provider: "mac+bad", AllowGrant: false},
		}
		for i, a := range badAuths {
			if _, err := json.Marshal(a); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("Marshal(badQuotaAuthority[%d]) = %v, want ErrQuotaInvalid", i, err)
			}
		}

		badUsage := []UsageReport{
			{ID: "bad+id", Units: 10},
			{ID: "u1", Harness: "bad harness", Units: 10},
		}
		for i, u := range badUsage {
			if _, err := json.Marshal(u); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("Marshal(badUsageReport[%d]) = %v, want ErrQuotaInvalid", i, err)
			}
		}

		badTele := baseTelemetry(now, reset)
		badTele.Account = "acct+team"
		if _, err := json.Marshal(badTele); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("Marshal(badTelemetry account) = %v, want ErrQuotaInvalid", err)
		}
		badTele = baseTelemetry(now, time.Date(2201, 1, 1, 0, 0, 0, 0, time.UTC))
		if _, err := json.Marshal(badTele); !errors.Is(err, ErrQuotaInvalid) {
			t.Fatalf("Marshal(badTelemetry reset) = %v, want ErrQuotaInvalid", err)
		}
	})

	// Regression (#514): sub-minute zone offsets (e.g. FixedZone("odd", 30)) must normalize
	// to exact UTC instants during JSON round-trip without shifting by offset seconds,
	// preventing both expiry revival and reset-window splitting, including at max reset year 2200.
	t.Run("sub-minute zone offset round-trips losslessly without expiry revival or reset split", func(t *testing.T) {
		oddZone := time.FixedZone("odd", 30)
		obs := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
		exp := time.Date(2026, 12, 14, 3, 1, 0, 0, time.UTC)
		afterExp := time.Date(2026, 12, 14, 3, 1, 15, 0, time.UTC)
		winReset := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
		maxReset := time.Date(2200, 12, 31, 23, 59, 59, 999999999, time.UTC)

		// Verify exact Equal round-trip on max reset, expiry, and observation in oddZone.
		maxAllow := Allowance{Account: "shared", Bucket: "tokens", Reset: maxReset.In(oddZone), Units: 10}
		rawMaxAllow, err := json.Marshal(maxAllow)
		if err != nil {
			t.Fatalf("Marshal(maxAllow oddZone): %v", err)
		}
		var decMaxAllow Allowance
		if err := json.Unmarshal(rawMaxAllow, &decMaxAllow); err != nil {
			t.Fatalf("Unmarshal(maxAllow oddZone): %v", err)
		}
		if !decMaxAllow.Reset.Equal(maxReset) {
			t.Fatalf("decMaxAllow.Reset = %v, want %v", decMaxAllow.Reset, maxReset)
		}

		// 1. Expiry revival check: expired observation re-encoded in oddZone with incremented Sequence
		// MUST preserve exact UTC timestamps and fail RefreshQuota at 03:01:15Z.
		db := openQuotaTestDB(t)
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: "shared", Bucket: "tokens", Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		q1 := Telemetry{
			Account: "shared", Bucket: "tokens", Reset: winReset, Provider: "mac",
			Sequence: 1, ObservedAt: obs, ExpiresAt: exp, Limit: 100, Used: 60,
		}
		if err := RefreshQuota(ctx, db, q1, obs); err != nil {
			t.Fatalf("RefreshQuota(q1): %v", err)
		}
		qOdd := Telemetry{
			Account: "shared", Bucket: "tokens", Reset: winReset.In(oddZone), Provider: "mac",
			Sequence: 2, ObservedAt: obs.In(oddZone), ExpiresAt: exp.In(oddZone), Limit: 100, Used: 60,
		}
		rawOdd, err := json.Marshal(qOdd)
		if err != nil {
			t.Fatalf("Marshal(qOdd): %v", err)
		}
		var decOdd Telemetry
		if err := json.Unmarshal(rawOdd, &decOdd); err != nil {
			t.Fatalf("Unmarshal(qOdd): %v", err)
		}
		if !decOdd.ObservedAt.Equal(obs) || !decOdd.ExpiresAt.Equal(exp) || !decOdd.Reset.Equal(winReset) {
			t.Fatalf("oddZone round-trip shifted timestamps: got obs=%v exp=%v reset=%v, want obs=%v exp=%v reset=%v",
				decOdd.ObservedAt, decOdd.ExpiresAt, decOdd.Reset, obs, exp, winReset)
		}
		if err := RefreshQuota(ctx, db, decOdd, afterExp); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(oddZone expired revival at 03:01:15Z) = %v, want ErrQuotaStale", err)
		}
		if err := reserveInTx(t, db, "revival-denied", &Allowance{
			Account: "shared", Bucket: "tokens", Reset: winReset, Units: 10,
		}, afterExp); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("reserve after rejected oddZone revival = %v, want ErrQuotaStale", err)
		}

		// 2. Reset identity check: exhausting winReset and round-tripping Allowance + Telemetry
		// with winReset.In(oddZone) MUST NOT split into a second grantable window.
		db2 := openQuotaTestDB(t)
		if err := ConfigureQuotaAuthority(ctx, db2, QuotaAuthority{
			Account: "shared", Bucket: "tokens", Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(db2): %v", err)
		}
		if err := RefreshQuota(ctx, db2, Telemetry{
			Account: "shared", Bucket: "tokens", Reset: winReset, Provider: "mac",
			Sequence: 1, ObservedAt: obs, ExpiresAt: obs.Add(5 * time.Minute), Limit: 100, Used: 100,
		}, obs); err != nil {
			t.Fatalf("RefreshQuota(exhausted db2): %v", err)
		}
		allowOdd := Allowance{Account: "shared", Bucket: "tokens", Reset: winReset.In(oddZone), Units: 10}
		rawAllowOdd, err := json.Marshal(allowOdd)
		if err != nil {
			t.Fatalf("Marshal(allowOdd): %v", err)
		}
		var decAllowOdd Allowance
		if err := json.Unmarshal(rawAllowOdd, &decAllowOdd); err != nil {
			t.Fatalf("Unmarshal(allowOdd): %v", err)
		}
		if !decAllowOdd.Reset.Equal(winReset) {
			t.Fatalf("decAllowOdd.Reset = %v, want %v", decAllowOdd.Reset, winReset)
		}
		if err := reserveInTx(t, db2, "no-split-window", &decAllowOdd, obs.Add(time.Minute)); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve with oddZone round-tripped reset on exhausted window = %v, want ErrQuotaExhausted", err)
		}

		// 3. UTC year boundary check (#521): local years 1969/2201 that convert to UTC 1970/2200
		// MUST be accepted, while local years 1970/2200 that convert to UTC 1969/2201 MUST be rejected.
		for _, tc := range []struct {
			name     string
			resetStr string
			wantUTC  time.Time
		}{
			{"local_1969_utc_1970", "1969-12-31T20:00:00-05:00", time.Date(1970, 1, 1, 1, 0, 0, 0, time.UTC)},
			{"local_2201_utc_2200", "2201-01-01T02:00:00+05:00", time.Date(2200, 12, 31, 21, 0, 0, 0, time.UTC)},
		} {
			var a Allowance
			raw := []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":5}`, tc.resetStr))
			if err := json.Unmarshal(raw, &a); err != nil {
				t.Fatalf("Unmarshal(%s) = %v, want nil", tc.name, err)
			}
			if !a.Reset.Equal(tc.wantUTC) {
				t.Fatalf("Unmarshal(%s).Reset = %v, want %v", tc.name, a.Reset, tc.wantUTC)
			}
		}
		for _, tc := range []struct {
			name     string
			resetStr string
		}{
			{"local_1970_utc_1969", "1970-01-01T00:00:00+01:00"},
			{"local_2200_utc_2201", "2200-12-31T23:59:59-01:00"},
		} {
			var a Allowance
			raw := []byte(fmt.Sprintf(`{"account":"shared","bucket":"tokens","reset":%q,"units":5}`, tc.resetStr))
			if err := json.Unmarshal(raw, &a); !errors.Is(err, ErrQuotaInvalid) {
				t.Fatalf("Unmarshal(%s) = %v, want ErrQuotaInvalid", tc.name, err)
			}
		}
	})
}

func TestAllowanceSymmetricMarshalPreventsCorruptLedger(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)
	deadline := now.Add(10 * time.Minute)

	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "ledger.db")
	machine := fabrica.Machine{ID: "elora", CPUMilli: 4000, MemoryMiB: 4096}
	cfg := LedgerConfig{
		Path:    dbPath,
		Machine: machine,
		Key:     key,
		Now:     func() time.Time { return now },
	}
	l, err := OpenLedger(cfg)
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	makeReq := func(reqID string, paid *Allowance) Request {
		return Request{
			Job: Job{
				Request: fabrica.ReserveRequest{
					RequestID:       reqID,
					Owner:           "alice",
					AllowedMachines: []string{"elora"},
					CPUMilli:        1000,
					MemoryMiB:       1024,
					DurationSeconds: 60,
				},
				TaskID:        strings.Repeat("a", 64),
				Generation:    1,
				Provider:      "elora",
				Profile:       "build",
				Isolation:     Cooperative,
				ProfileDigest: strings.Repeat("b", 64),
				Outputs:       []string{"out.txt"},
				MaxCharge:     100,
				Deadline:      deadline,
				Paid:          paid,
			},
			Agreement: pactum.Agreement{
				Schema:          pactum.AgreementSchema,
				Revision:        1,
				AgreementDigest: "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
			},
			ProtocolID: "compute/v1",
		}
	}

	// Direct Go Reserve with invalid Allowance identifiers/resets (e.g. Account="acct+team",
	// out-of-range reset year 2201, or +25:00 offset) MUST fail BEFORE persisting any record
	// so the ledger cannot become corrupted or unready.
	invalidAllowances := []struct {
		name string
		paid *Allowance
	}{
		{"invalid_account_plus", &Allowance{Account: "acct+team", Bucket: "pro", Reset: reset, Units: 1}},
		{"invalid_bucket_space", &Allowance{Account: "acct", Bucket: "bad bucket", Reset: reset, Units: 1}},
		{"out_of_range_reset", &Allowance{Account: "acct", Bucket: "pro", Reset: time.Date(2201, 1, 1, 0, 0, 0, 0, time.UTC), Units: 1}},
		{"zero_reset", &Allowance{Account: "acct", Bucket: "pro", Reset: time.Time{}, Units: 1}},
	}
	for _, tc := range invalidAllowances {
		if _, err := l.Reserve(ctx, makeReq("bad-"+tc.name, tc.paid)); err == nil {
			t.Fatalf("Reserve(%s) = nil, want error", tc.name)
		}
	}

	// Ledger MUST remain healthy: Quote succeeds with full capacity and CPU-only Reserve succeeds.
	q, err := l.Quote(ctx)
	if err != nil {
		t.Fatalf("Quote after rejected invalid allowances = %v, want nil", err)
	}
	if q.FreeCPU != 4000 {
		t.Fatalf("FreeCPU = %d, want 4000", q.FreeCPU)
	}
	cpuDec, err := l.Reserve(ctx, makeReq("cpu-after-bad", nil))
	if err != nil || cpuDec.State != Granted || cpuDec.Fence != 1 {
		t.Fatalf("CPU-only Reserve after rejected invalid allowances = (%+v, %v), want Granted fence=1", cpuDec, err)
	}

	// Restart recovery MUST succeed cleanly without ErrCorruptLedger.
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := OpenLedger(cfg)
	if err != nil {
		t.Fatalf("reopen OpenLedger: %v", err)
	}
	defer l2.Close()
	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("reopen Ready = %v, want nil", err)
	}
	if _, err := l2.Quote(ctx); err != nil {
		t.Fatalf("reopen Quote = %v, want nil", err)
	}
	statusDec, err := l2.Status(ctx, "cpu-after-bad")
	if err != nil || statusDec.State != Granted || statusDec.Fence != 1 {
		t.Fatalf("reopen Status(cpu-after-bad) = (%+v, %v), want Granted fence=1", statusDec, err)
	}
}

func TestQuotaProviderHandoffPreservesConsumptionFloor(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	t0 := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)
	t3 := t0.Add(30 * time.Second)
	reset1 := t0.Add(5 * time.Hour)
	reset2 := t0.Add(10 * time.Hour)

	const (
		acct   = "acct-shared-handoff"
		bucket = "sonnet-5h"
	)

	// 1. Cache a still-fresh Elora sample with Used=0 BEFORE Elora is authoritative.
	qEloraCached := Telemetry{
		Account:    acct,
		Bucket:     bucket,
		Reset:      reset1,
		Provider:   "elora",
		Harness:    "elora-worker",
		Sequence:   1,
		ObservedAt: t0,
		ExpiresAt:  t0.Add(10 * time.Minute),
		Limit:      100,
		Used:       0,
	}
	if err := RefreshQuota(ctx, db, qEloraCached, t0); err != nil {
		t.Fatalf("RefreshQuota(elora cached): %v", err)
	}

	// 2. Configure Mac as authoritative and ingest a newer Mac sample with Used=100/100 (no reservations).
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: acct, Bucket: bucket, Provider: "mac", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
	}
	qMacExhausted := Telemetry{
		Account:    acct,
		Bucket:     bucket,
		Reset:      reset1,
		Provider:   "mac",
		Harness:    "mac-codex",
		Sequence:   1,
		ObservedAt: t1,
		ExpiresAt:  t1.Add(10 * time.Minute),
		Limit:      100,
		Used:       100,
	}
	if err := RefreshQuota(ctx, db, qMacExhausted, t1); err != nil {
		t.Fatalf("RefreshQuota(mac exhausted): %v", err)
	}

	// 3. Switch authority to Elora within the same reset window.
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: acct, Bucket: bucket, Provider: "elora", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
	}

	// Immediate reserve MUST fail closed (cached Elora snapshot cannot unlock grants after authority switch).
	allow1 := &Allowance{Account: acct, Bucket: bucket, Reset: reset1, Units: 1}
	if err := reserveInTx(t, db, "handoff-cached", allow1, t2); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reserve using pre-handoff cached Elora sample = %v, want ErrQuotaStale", err)
	}

	// Replaying the duplicate cached Elora sample must NOT mark it reconciled.
	if err := RefreshQuota(ctx, db, qEloraCached, t2); err != nil {
		t.Fatalf("duplicate RefreshQuota(elora cached): %v", err)
	}
	if err := reserveInTx(t, db, "handoff-after-dup", allow1, t2); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("reserve after duplicate cached Elora sample = %v, want ErrQuotaStale", err)
	}

	// Newer Elora sample with Used below Mac's established floor (100) MUST be rejected.
	qEloraLow := qEloraCached
	qEloraLow.Sequence = 2
	qEloraLow.ObservedAt = t2
	qEloraLow.ExpiresAt = t2.Add(10 * time.Minute)
	qEloraLow.Used = 50
	if err := RefreshQuota(ctx, db, qEloraLow, t2); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("RefreshQuota(elora Used=50 < floor 100) = %v, want ErrQuotaStale", err)
	}

	// Newer Elora sample with ObservedAt older than Mac's floor (t1) MUST be rejected even with Used=100.
	qEloraOldObs := qEloraLow
	qEloraOldObs.ObservedAt = t0
	qEloraOldObs.ExpiresAt = t0.Add(10 * time.Minute)
	qEloraOldObs.Used = 100
	if err := RefreshQuota(ctx, db, qEloraOldObs, t2); !errors.Is(err, ErrQuotaStale) {
		t.Fatalf("RefreshQuota(elora obs < floor obs) = %v, want ErrQuotaStale", err)
	}

	// Reconciled Elora sample carrying forward the 100/100 floor is accepted and keeps window exhausted.
	qEloraReconciled := qEloraLow
	qEloraReconciled.Used = 100
	if err := RefreshQuota(ctx, db, qEloraReconciled, t2); err != nil {
		t.Fatalf("RefreshQuota(elora reconciled 100/100): %v", err)
	}
	if err := reserveInTx(t, db, "handoff-exhausted", allow1, t2); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve after reconciled 100/100 handoff = %v, want ErrQuotaExhausted", err)
	}

	// Next reset window (reset2) starts clean under Elora without inheriting reset1's exhaustion.
	qEloraNextWindow := Telemetry{
		Account:    acct,
		Bucket:     bucket,
		Reset:      reset2,
		Provider:   "elora",
		Harness:    "elora-worker",
		Sequence:   1,
		ObservedAt: t3,
		ExpiresAt:  t3.Add(10 * time.Minute),
		Limit:      100,
		Used:       0,
	}
	if err := RefreshQuota(ctx, db, qEloraNextWindow, t3); err != nil {
		t.Fatalf("RefreshQuota(elora reset2): %v", err)
	}
	if err := reserveInTx(t, db, "reset2-ok", &Allowance{Account: acct, Bucket: bucket, Reset: reset2, Units: 25}, t3); err != nil {
		t.Fatalf("reserve on fresh reset2 under Elora = %v, want nil", err)
	}

	// Partially-used handoff on a separate bucket preserves the 40/100 floor and admits only remaining 60.
	const partialBucket = "sonnet-partial"
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: acct, Bucket: partialBucket, Provider: "mac", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(partial mac): %v", err)
	}
	if err := RefreshQuota(ctx, db, Telemetry{
		Account: acct, Bucket: partialBucket, Reset: reset1, Provider: "mac",
		Sequence: 1, ObservedAt: t1, ExpiresAt: t1.Add(10 * time.Minute), Limit: 100, Used: 40,
	}, t1); err != nil {
		t.Fatalf("RefreshQuota(partial mac): %v", err)
	}
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: acct, Bucket: partialBucket, Provider: "elora", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority(partial elora): %v", err)
	}
	if err := RefreshQuota(ctx, db, Telemetry{
		Account: acct, Bucket: partialBucket, Reset: reset1, Provider: "elora",
		Sequence: 1, ObservedAt: t2, ExpiresAt: t2.Add(10 * time.Minute), Limit: 100, Used: 40,
	}, t2); err != nil {
		t.Fatalf("RefreshQuota(partial elora reconciled): %v", err)
	}
	if err := reserveInTx(t, db, "partial-61", &Allowance{Account: acct, Bucket: partialBucket, Reset: reset1, Units: 61}, t2); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve 61 with 60 remaining after handoff = %v, want ErrQuotaExhausted", err)
	}
	if err := reserveInTx(t, db, "partial-60", &Allowance{Account: acct, Bucket: partialBucket, Reset: reset1, Units: 60}, t2); err != nil {
		t.Fatalf("reserve 60 remaining after handoff = %v, want nil", err)
	}
}

func TestQuotaProviderHandoffPreservesImmutableUsageAndReconciliation(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)
	t3 := t0.Add(30 * time.Second)
	reset := t0.Add(5 * time.Hour)

	const (
		acct   = "acct-handoff-usage"
		bucket = "sonnet-5h"
	)

	t.Run("distinct itemized usage across handoff cannot overgrant and preserves immutability while isolating non-authoritative samples", func(t *testing.T) {
		db := openQuotaTestDB(t)

		// Non-authoritative Elora tries to squat usage ID "X" with 1 unit before authority is set.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: t0, ExpiresAt: t0.Add(10 * time.Minute),
			Limit: 100, Used: 1, Usage: []UsageReport{{ID: "X", Units: 1}},
		}, t0); err != nil {
			t.Fatalf("RefreshQuota(non-auth elora squat): %v", err)
		}

		// Configure Mac as authority and record authoritative Used=60 with X=60.
		// Non-authoritative Elora's cached sample MUST NOT conflict with or poison Mac.
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "mac",
			Sequence: 1, ObservedAt: t1, ExpiresAt: t1.Add(10 * time.Minute),
			Limit: 100, Used: 60, Usage: []UsageReport{{ID: "X", Units: 60}},
		}, t1); err != nil {
			t.Fatalf("RefreshQuota(mac X=60): %v", err)
		}

		// Switch authority to Elora.
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "elora", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
		}

		// Elora attempting to mutate authoritative usage ID "X" (60 -> 20) MUST fail with ErrQuotaConflict.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 2, ObservedAt: t2, ExpiresAt: t2.Add(10 * time.Minute),
			Limit: 100, Used: 60, Usage: []UsageReport{{ID: "X", Units: 20}},
		}, t2); !errors.Is(err, ErrQuotaConflict) {
			t.Fatalf("RefreshQuota(elora mutate X=20) = %v, want ErrQuotaConflict", err)
		}

		// Elora reports fresh Used=60 and distinct Y=40: combined distinct authoritative usage is X(60)+Y(40)=100.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 2, ObservedAt: t2, ExpiresAt: t2.Add(10 * time.Minute),
			Limit: 100, Used: 60, Usage: []UsageReport{{ID: "Y", Units: 40}},
		}, t2); err != nil {
			t.Fatalf("RefreshQuota(elora Y=40): %v", err)
		}

		// Window is now at 100/100; neither 40 nor 1 additional unit may be granted.
		if err := reserveInTx(t, db, "overgrant-40", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 40}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 40 after X=60 + Y=40 across handoff = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "overgrant-1", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 1}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 after X=60 + Y=40 across handoff = %v, want ErrQuotaExhausted", err)
		}

		// Reusing prior authority's immutable usage ID "X" as a new reservation ID MUST fail with ErrQuotaConflict.
		if err := reserveInTx(t, db, "X", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 1}, t2); !errors.Is(err, ErrQuotaConflict) {
			t.Fatalf("reserve reusing prior authority usage ID X = %v, want ErrQuotaConflict", err)
		}
	})

	t.Run("reconciled reservation preserved across handoff without double charging", func(t *testing.T) {
		db := openQuotaTestDB(t)

		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "mac",
			Sequence: 1, ObservedAt: t0, ExpiresAt: t0.Add(10 * time.Minute),
			Limit: 100, Used: 0,
		}, t0); err != nil {
			t.Fatalf("RefreshQuota(mac init): %v", err)
		}

		// Reserve A=40 against Used=0 at t1.
		if err := reserveInTx(t, db, "A", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 40}, t1); err != nil {
			t.Fatalf("reserve A=40: %v", err)
		}

		// Mac reconciles A=40 at t2.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "mac",
			Sequence: 2, ObservedAt: t2, ExpiresAt: t2.Add(10 * time.Minute),
			Limit: 100, Used: 40, Usage: []UsageReport{{ID: "A", Units: 40}},
		}, t2); err != nil {
			t.Fatalf("RefreshQuota(mac reconcile A=40): %v", err)
		}

		// Switch authority to Elora and ingest fresh Used=40 WITHOUT IDs.
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "elora", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: t3, ExpiresAt: t3.Add(10 * time.Minute),
			Limit: 100, Used: 40,
		}, t3); err != nil {
			t.Fatalf("RefreshQuota(elora Used=40 no IDs): %v", err)
		}

		// Previously reconciled A MUST remain reconciled (committed=40, NOT 80): valid 60-unit reservation succeeds.
		if err := reserveInTx(t, db, "B-60", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 60}, t3); err != nil {
			t.Fatalf("reserve valid 60 units after handoff = %v, want nil", err)
		}
		if err := reserveInTx(t, db, "C-1", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 1}, t3); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 1 past 100/100 after handoff = %v, want ErrQuotaExhausted", err)
		}
	})

	t.Run("duplicate usage ID across handoff deduplicates without double charging and rejects regressed aggregate", func(t *testing.T) {
		db := openQuotaTestDB(t)

		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "mac",
			Sequence: 1, ObservedAt: t1, ExpiresAt: t1.Add(10 * time.Minute),
			Limit: 100, Used: 60, Usage: []UsageReport{{ID: "X", Units: 60}},
		}, t1); err != nil {
			t.Fatalf("RefreshQuota(mac X=60): %v", err)
		}

		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "elora", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
		}

		// Regressed non-zero aggregate Used=50 < established 60 MUST be rejected.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: t2, ExpiresAt: t2.Add(10 * time.Minute),
			Limit: 100, Used: 50,
		}, t2); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(elora regressed Used=50) = %v, want ErrQuotaStale", err)
		}

		// Re-reporting X=60 under Elora deduplicates cleanly (committed=60, NOT 120).
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: t2, ExpiresAt: t2.Add(10 * time.Minute),
			Limit: 100, Used: 60, Usage: []UsageReport{{ID: "X", Units: 60}},
		}, t2); err != nil {
			t.Fatalf("RefreshQuota(elora dedup X=60): %v", err)
		}

		if err := reserveInTx(t, db, "rem-41", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 41}, t2); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 41 with 40 remaining = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "rem-40", &Allowance{Account: acct, Bucket: bucket, Reset: reset, Units: 40}, t2); err != nil {
			t.Fatalf("reserve 40 remaining after dedup X=60 = %v, want nil", err)
		}
	})

	t.Run("zero aggregate cannot bypass established positive reported floor on authority handoff", func(t *testing.T) {
		db := openQuotaTestDB(t)

		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "mac",
			Sequence: 1, ObservedAt: t0, ExpiresAt: t0.Add(2 * time.Minute),
			Limit: 100, Used: 60, Usage: []UsageReport{{ID: "X", Units: 60}},
		}, t0); err != nil {
			t.Fatalf("RefreshQuota(mac X=60): %v", err)
		}

		// After Mac telemetry expires, switch authority to Elora.
		tAfterMacExpiry := t0.Add(3 * time.Minute)
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "elora", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
		}

		// Fresh sequence 1 with Used=0 and no Usage entries MUST fail with ErrQuotaStale
		// rather than bypassing Mac's positive reported_used_floor (60) via historical X.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: tAfterMacExpiry, ExpiresAt: tAfterMacExpiry.Add(5 * time.Minute),
			Limit: 100, Used: 0,
		}, tAfterMacExpiry); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(elora Used=0 empty after Mac Used=60) = %v, want ErrQuotaStale", err)
		}

		// Even with an itemized usage record, Used=0 MUST still not bypass an established positive reported floor.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: tAfterMacExpiry, ExpiresAt: tAfterMacExpiry.Add(5 * time.Minute),
			Limit: 100, Used: 0, Usage: []UsageReport{{ID: "Y", Units: 5}},
		}, tAfterMacExpiry); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(elora Used=0 with Y=5 after Mac Used=60) = %v, want ErrQuotaStale", err)
		}

		// Even with matching Used=60, a new authority MUST advance ObservedAt past Mac's floor (t0)
		// and cannot revive Mac's expired t0 observation by extending ExpiresAt.
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: t0, ExpiresAt: t0.Add(10 * time.Minute),
			Limit: 100, Used: 60,
		}, tAfterMacExpiry); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(elora same observed_at=t0 extending expiry) = %v, want ErrQuotaStale", err)
		}

		// Because Elora has not reconciled the positive reported floor, grants MUST remain denied.
		if err := reserveInTx(t, db, "post-handoff-denied", &Allowance{
			Account: acct, Bucket: bucket, Reset: reset, Units: 40,
		}, tAfterMacExpiry); !errors.Is(err, ErrQuotaMissing) && !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("reserve after rejected zero-aggregate handoff = %v, want ErrQuotaMissing or ErrQuotaStale", err)
		}

		// Reconciling with Used=60 succeeds and admits only the remaining 40 (and Y=5 was rolled back).
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: tAfterMacExpiry, ExpiresAt: tAfterMacExpiry.Add(5 * time.Minute),
			Limit: 100, Used: 60,
		}, tAfterMacExpiry); err != nil {
			t.Fatalf("RefreshQuota(elora reconciled Used=60): %v", err)
		}
		if err := reserveInTx(t, db, "post-reconcile-41", &Allowance{
			Account: acct, Bucket: bucket, Reset: reset, Units: 41,
		}, tAfterMacExpiry); !errors.Is(err, ErrQuotaExhausted) {
			t.Fatalf("reserve 41 after reconciled Used=60 = %v, want ErrQuotaExhausted", err)
		}
		if err := reserveInTx(t, db, "post-reconcile-40", &Allowance{
			Account: acct, Bucket: bucket, Reset: reset, Units: 40,
		}, tAfterMacExpiry); err != nil {
			t.Fatalf("reserve 40 after reconciled Used=60 = %v, want nil", err)
		}
	})

	t.Run("incoming provider cached observation newer than outgoing floor cannot be promoted by sequence increment", func(t *testing.T) {
		db := openQuotaTestDB(t)

		// Mac (authoritative) exhausts the window at t0 (Used=100, Limit=100).
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "mac", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(mac): %v", err)
		}
		if err := RefreshQuota(ctx, db, Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "mac",
			Sequence: 1, ObservedAt: t0, ExpiresAt: t0.Add(10 * time.Minute),
			Limit: 100, Used: 100,
		}, t0); err != nil {
			t.Fatalf("RefreshQuota(mac exhausted): %v", err)
		}

		// Non-authoritative Elora caches Used=100, Limit=200 at t1 (> t0).
		qEloraCached := Telemetry{
			Account: acct, Bucket: bucket, Reset: reset, Provider: "elora",
			Sequence: 1, ObservedAt: t1, ExpiresAt: t1.Add(10 * time.Minute),
			Limit: 200, Used: 100,
		}
		if err := RefreshQuota(ctx, db, qEloraCached, t1); err != nil {
			t.Fatalf("RefreshQuota(non-auth elora cached at t1): %v", err)
		}

		// Switch authority to Elora at t2 (> t1).
		if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
			Account: acct, Bucket: bucket, Provider: "elora", AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority(elora): %v", err)
		}

		// Replaying Elora's cached t1 sample with only Sequence incremented MUST be rejected
		// even though t1 > Mac's window floor t0 and Limit/ExpiresAt are unchanged.
		qEloraPromote := qEloraCached
		qEloraPromote.Sequence = 2
		if err := RefreshQuota(ctx, db, qEloraPromote, t2); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("RefreshQuota(elora promote cached t1 by seq increment) = %v, want ErrQuotaStale", err)
		}

		// Exhausted window MUST stay closed without a genuinely newer authoritative observation.
		if err := reserveInTx(t, db, "no-promotion-grant", &Allowance{
			Account: acct, Bucket: bucket, Reset: reset, Units: 1,
		}, t2); !errors.Is(err, ErrQuotaStale) {
			t.Fatalf("reserve after rejected cached promotion = %v, want ErrQuotaStale", err)
		}
	})
}

func TestReservePaidIdempotencyConflictValidationAndRollback(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)

	q := baseTelemetry(now, reset)
	q.Limit = 50
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: q.Account, Bucket: q.Bucket, Provider: "mac", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, db, q, now); err != nil {
		t.Fatalf("RefreshQuota: %v", err)
	}

	allow := &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 30}

	// Rolled-back transaction must NOT keep reservation.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := reservePaid(ctx, tx, "rolled-back", allow, now); err != nil {
		t.Fatalf("reservePaid before rollback: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// Full 50 is still available; reserve 30 and commit.
	if err := reserveInTx(t, db, "req-1", allow, now); err != nil {
		t.Fatalf("reserve req-1: %v", err)
	}

	// Exact replay of req-1 succeeds without double-charging (even though 30+30 > 50).
	if err := reserveInTx(t, db, "req-1", allow, now.Add(time.Hour)); err != nil {
		t.Fatalf("idempotent replay req-1: %v", err)
	}

	// Mutating allowance under existing req-1 fails with ErrQuotaConflict.
	diffUnits := *allow
	diffUnits.Units = 10
	if err := reserveInTx(t, db, "req-1", &diffUnits, now); !errors.Is(err, ErrQuotaConflict) {
		t.Fatalf("conflicting req-1 units = %v, want ErrQuotaConflict", err)
	}

	// Remaining 20 still fits because replay did not double-charge.
	allow20 := *allow
	allow20.Units = 20
	if err := reserveInTx(t, db, "req-2", &allow20, now); err != nil {
		t.Fatalf("reserve remaining 20: %v", err)
	}

	// Invalid reservation inputs fail closed.
	if err := reservePaid(ctx, nil, "bad-tx", allow, now); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("nil tx = %v, want ErrQuotaInvalid", err)
	}
	if err := reserveInTx(t, db, "", allow, now); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("empty id = %v, want ErrQuotaInvalid", err)
	}
	if err := reserveInTx(t, db, "zero-units", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: 0}, now); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("zero units = %v, want ErrQuotaInvalid", err)
	}
	if err := reserveInTx(t, db, "neg-units", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: -5}, now); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("neg units = %v, want ErrQuotaInvalid", err)
	}
	if err := reserveInTx(t, db, "zero-reset", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: time.Time{}, Units: 1}, now); !errors.Is(err, ErrQuotaInvalid) {
		t.Fatalf("zero reset = %v, want ErrQuotaInvalid", err)
	}
	if err := reserveInTx(t, db, "overflow", &Allowance{Account: q.Account, Bucket: q.Bucket, Reset: reset, Units: math.MaxInt64}, now); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("overflow units = %v, want ErrQuotaExhausted", err)
	}
}

func TestQuotaWindowIsolationAcrossResets(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset1 := now.Add(2 * time.Hour)
	reset2 := now.Add(7 * time.Hour)

	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: "acct-claude-pro", Bucket: "sonnet-5h", Provider: "mac", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}

	// Exhaust window 1 completely.
	q1 := baseTelemetry(now, reset1)
	q1.Limit = 40
	q1.Used = 40
	if err := RefreshQuota(ctx, db, q1, now); err != nil {
		t.Fatalf("RefreshQuota(reset1): %v", err)
	}

	// Window 2 has no telemetry yet => fails closed with ErrQuotaMissing.
	allow2 := &Allowance{Account: q1.Account, Bucket: q1.Bucket, Reset: reset2, Units: 20}
	if err := reserveInTx(t, db, "w2-missing", allow2, now); !errors.Is(err, ErrQuotaMissing) {
		t.Fatalf("reserve window 2 without telemetry = %v, want ErrQuotaMissing", err)
	}

	// Refresh window 2 => window 2 grants cleanly while window 1 stays exhausted.
	q2 := baseTelemetry(now, reset2)
	q2.Limit = 40
	q2.Used = 0
	if err := RefreshQuota(ctx, db, q2, now); err != nil {
		t.Fatalf("RefreshQuota(reset2): %v", err)
	}
	if err := reserveInTx(t, db, "w2-ok", allow2, now); err != nil {
		t.Fatalf("reserve window 2 = %v, want nil", err)
	}
	if err := reserveInTx(t, db, "w1-exhausted", &Allowance{
		Account: q1.Account, Bucket: q1.Bucket, Reset: reset1, Units: 1,
	}, now); !errors.Is(err, ErrQuotaExhausted) {
		t.Fatalf("reserve window 1 = %v, want ErrQuotaExhausted", err)
	}
}

func TestQuotaConcurrentAdmissions(t *testing.T) {
	ctx := context.Background()
	db := openQuotaTestDB(t)
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	reset := now.Add(5 * time.Hour)

	q := baseTelemetry(now, reset)
	q.Limit = 100
	if err := ConfigureQuotaAuthority(ctx, db, QuotaAuthority{
		Account: q.Account, Bucket: q.Bucket, Provider: "mac", AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, db, q, now); err != nil {
		t.Fatalf("RefreshQuota: %v", err)
	}

	const workers = 10
	var (
		wg        sync.WaitGroup
		granted   atomic.Int64
		exhausted atomic.Int64
		otherErr  atomic.Int64
	)

	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				otherErr.Add(1)
				return
			}
			err = reservePaid(ctx, tx, fmt.Sprintf("race-%d", idx), &Allowance{
				Account: q.Account,
				Bucket:  q.Bucket,
				Reset:   reset,
				Units:   40,
			}, now)
			if err == nil {
				if cErr := tx.Commit(); cErr != nil {
					otherErr.Add(1)
					return
				}
				granted.Add(1)
				return
			}
			_ = tx.Rollback()
			if errors.Is(err, ErrQuotaExhausted) {
				exhausted.Add(1)
			} else {
				otherErr.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if otherErr.Load() != 0 {
		t.Fatalf("unexpected errors during concurrent admission: %d", otherErr.Load())
	}
	if granted.Load() != 2 || exhausted.Load() != workers-2 {
		t.Fatalf("concurrent admission got granted=%d exhausted=%d, want granted=2 exhausted=%d", granted.Load(), exhausted.Load(), workers-2)
	}
}
