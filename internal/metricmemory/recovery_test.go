package metricmemory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
)

func TestFirstOpenUsesEnablementEpoch(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-time.Minute).UnixMilli()
	db, err := openAt(t.Context(), dir, start)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.PutRoot(t.Context(), testRoot(start+1)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = testStore(t, dir)
	if db.EpochMS() != start {
		t.Fatal("restart advanced collection epoch")
	}
	if err := db.PutRoot(t.Context(), testRoot(start-1)); !errors.Is(err, errInvalid) {
		t.Fatal("pre-opt-in outcome accepted")
	}
}

func TestConflictOnlyStopsProcessCheckpoints(t *testing.T) {
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	dir := t.TempDir()
	db, err := Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	epoch := db.EpochMS()
	for i := range uint64(2) {
		if err := db.Put(t.Context(), testSample(bootA, epoch, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	svc := &Service{cancel: cancel, done: make(chan struct{}), hints: make(chan string, 1)}
	defer svc.Close()
	c := &cursor{boot: bootA, read: func() m.Values { return m.Values{Counters: map[string]uint64{"mcp_calls": 99}} }}
	c.prepare(time.Now(), false)
	src := Roots{Walk: func(_ context.Context, _ string, _ []byte, emit func(m.Root) error) error {
		return emit(testRoot(epoch))
	}, Read: func(context.Context, string, string, []byte) (m.Root, bool, error) { return m.Root{}, false, nil }}
	go svc.run(ctx, dir, src, c)
	deadline := time.Now().Add(3 * time.Second)
	for {
		result, err := svc.Query(ctx, time.Hour)
		if err == nil && result.(history).Roots == 1 {
			r := result.(history)
			if !r.Health.Readable || r.Health.Stopped || !r.Health.CheckpointsStopped || r.Health.Conflicts != 1 || r.Health.EarliestMS != epoch || r.Values.Counters["mcp_calls"] != 1 {
				t.Fatalf("bad conflict isolation: %+v", r)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no independent root after conflict: %+v %v", result, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReclamationSurvivesFailedInsert(t *testing.T) {
	s := testStore(t, t.TempDir())
	ctx := t.Context()
	for i := range 140 {
		r := testRoot(s.EpochMS())
		r.Key = fmt.Sprintf("%064x", i)
		if err := s.PutRoot(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	future := time.Now().Add(retention + time.Hour)
	s.now = func() time.Time { return future }
	// Fail the incoming transaction after its maintenance batch. The next
	// writer must not face the same first 128 expired rows indefinitely.
	if err := s.write(ctx, func(*sql.Tx) error { return ErrFull }); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	var left int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM root").Scan(&left); err != nil || left != 12 {
		t.Fatalf("expired roots after failed write = %d, %v", left, err)
	}
	if err := s.PutRoot(ctx, testRoot(future.UnixMilli())); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM root").Scan(&left); err != nil || left != 1 {
		t.Fatalf("remaining roots after retry = %d, %v", left, err)
	}
}
