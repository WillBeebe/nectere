package metricmemory

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	_ "modernc.org/sqlite" // Production registration is exclusive to dag-runner.
)

const bootA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const bootB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func testStore(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(t.Context(), dir)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func testSample(boot string, base int64, seq, calls uint64) m.Sample {
	end := base + int64(seq)*1000
	elapsed := min(int64(seq), 1) * 1000
	return m.Sample{Boot: boot, Seq: seq, StartMS: end - elapsed, EndMS: end, ElapsedMS: elapsed,
		Values: m.Values{Counters: map[string]uint64{"mcp_calls": calls}, Gauges: map[string]uint64{"cog_inflight": seq}, Histograms: map[string][9]uint64{"mcp_latency": {calls}}}}
}

func testRoot(end int64) m.Root {
	return m.Root{Key: strings.Repeat("c", 64), EndMS: end, Tasks: 4, Accepted: 3, Elapsed: [4]uint64{1, 1, 0, 1}, Rework: [4]uint64{0, 1, 1, 1}}
}

func TestStoreCheckpointReplayAndRestart(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	s := testStore(t, dir)
	base := s.EpochMS()
	key := s.Key()
	if len(key) != 32 || bytes.Equal(key, make([]byte, 32)) {
		t.Fatal("Key() returned an invalid local key")
	}
	s.Key()[0]++
	for _, seq := range []uint64{0, 1, 2, 2, 3, 2, 0} {
		sample := testSample(bootA, base, seq, []uint64{0, 100, 130, 138}[seq])
		if err := s.Put(ctx, sample); err != nil {
			t.Fatalf("Put(sequence %d): %v", seq, err)
		}
	}
	for _, sample := range []m.Sample{testSample(bootA, base, 2, 129), testSample(bootA, base, 5, 150), testSample(bootB, base, 1, 7), testSample(bootA, base+1, 4, 140)} {
		if err := s.Put(ctx, sample); !errors.Is(err, ErrConflict) {
			t.Errorf("Put(%+v) = %v, want ErrConflict", sample, err)
		}
	}
	root := testRoot(base + 1500)
	if err := s.PutRoot(ctx, root); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = testStore(t, dir)
	if s.EpochMS() != base || !bytes.Equal(key, s.Key()) {
		t.Fatal("Open after restart changed the collection epoch or local key")
	}
	if err := s.PutRoot(ctx, root); err != nil {
		t.Fatalf("PutRoot(recovered): %v", err)
	}
	root.Tasks++
	if err := s.PutRoot(ctx, root); !errors.Is(err, ErrConflict) {
		t.Errorf("PutRoot(changed) = %v, want ErrConflict", err)
	}
	if err := s.Put(ctx, testSample(bootA, base, 4, 140)); !errors.Is(err, ErrConflict) {
		t.Errorf("Put(abandoned boot) = %v, want ErrConflict", err)
	}
	if err := s.Put(ctx, testSample(bootB, base+5000, 0, 0)); err != nil {
		t.Fatal(err)
	}
	last := testSample(bootB, base+5000, 1, 7)
	last.Final = true
	for range 2 {
		if err := s.Put(ctx, last); err != nil {
			t.Fatalf("Put(final): %v", err)
		}
	}
	if err := s.Put(ctx, testSample(bootB, base+5000, 2, 8)); !errors.Is(err, ErrConflict) {
		t.Errorf("Put(closed boot) = %v, want ErrConflict", err)
	}
	got, err := s.Query(ctx, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	want := m.Report{Values: testSample(bootB, base, 1, 145).Values, Roots: 1, Tasks: 4, Accepted: 3, Elapsed: root.Elapsed, Rework: root.Rework, IncompleteBoots: 1, StartMS: base, EndMS: base + 6000, CoveredMS: 4000}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Query(all) = %+v, want %+v", got, want)
	}
	got, err = s.Query(ctx, time.UnixMilli(base+5500))
	if err != nil || got.Values.Counters["mcp_calls"] != 7 || got.Roots != 0 || got.StartMS != base+5000 || got.IncompleteBoots != 0 {
		t.Errorf("Query(last half-interval) = (%+v, %v), want only the whole last interval", got, err)
	}
}

func TestStoreResetAndClockStep(t *testing.T) {
	s := testStore(t, t.TempDir())
	base := s.EpochMS()
	for i, calls := range []uint64{100, 130, 3, 8} {
		sample := testSample(bootA, base, uint64(i), calls)
		if i == 3 {
			sample.EndMS = base + 1500
		}
		if err := s.Put(t.Context(), sample); err != nil {
			t.Fatalf("Put(sequence %d): %v", i, err)
		}
	}
	got, err := s.Query(t.Context(), time.Time{})
	if err != nil || got.Values.Counters["mcp_calls"] != 35 || got.Values.Histograms["mcp_latency"][0] != 35 || got.Values.Gauges["cog_inflight"] != 2 || got.Gaps != 2 || got.CoveredMS != 3000 {
		t.Errorf("Query(after reset and clock step) = (%+v, %v), want 35 calls, gauge 2, 2 gaps, 3000ms covered", got, err)
	}
}

func TestStoreFailedCheckpointRollsBack(t *testing.T) {
	s := testStore(t, t.TempDir())
	ctx := t.Context()
	base := s.EpochMS()
	if err := s.Put(ctx, testSample(bootA, base, 0, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `CREATE TEMP TRIGGER stop BEFORE UPDATE ON checkpoint BEGIN SELECT RAISE(ABORT,'injected'); END`); err != nil {
		t.Fatal(err)
	}
	next := testSample(bootA, base, 1, 100)
	if err := s.Put(ctx, next); err == nil {
		t.Fatal("Put(injected failure) succeeded")
	}
	if got, err := s.Query(ctx, time.Time{}); err != nil || got.EndMS != 0 {
		t.Fatalf("Query(failed write) = (%+v,%v), want no intervals", got, err)
	}
	if _, err := s.db.ExecContext(ctx, `DROP TRIGGER stop`); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, next); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Query(ctx, time.Time{}); err != nil || got.Values.Counters["mcp_calls"] != 100 {
		t.Errorf("Query(retry) = (%+v,%v), want 100 calls", got, err)
	}
}

// Exit the test binary without closing the transaction or database. Exercise
// actual WAL recovery rather than just returning a Go error from a fake driver.
func TestStoreProcessExit(t *testing.T) {
	ctx := t.Context()
	if dir := os.Getenv("METRICMEMORY_CRASH_TEST_CHILD_DIR"); dir != "" {
		s := testStore(t, dir)
		if err := s.Put(ctx, testSample(bootA, s.EpochMS(), 0, 0)); err != nil {
			t.Fatal(err)
		}
		next := testSample(bootA, s.EpochMS(), 1, 100)
		if os.Getenv("METRICMEMORY_CRASH_TEST_COMMIT") == "yes" {
			if err := s.Put(ctx, next); err != nil {
				t.Fatal(err)
			}
		} else {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			body, digest, err := encode(next)
			if err != nil {
				t.Fatal(err)
			}
			if err := appendInterval(ctx, tx, next, body, digest); err != nil {
				t.Fatal(err)
			}
		}
		os.Exit(23)
	}
	for _, tc := range []struct {
		commit string
		want   uint64
	}{{"no", 0}, {"yes", 100}} {
		dir := t.TempDir()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStoreProcessExit$")
		cmd.Env = append(os.Environ(), "METRICMEMORY_CRASH_TEST_CHILD_DIR="+dir, "METRICMEMORY_CRASH_TEST_COMMIT="+tc.commit)
		out, err := cmd.CombinedOutput()
		var status *exec.ExitError
		if !errors.As(err, &status) || status.ExitCode() != 23 {
			t.Fatalf("abrupt exit (commit=%s) = %v, want code 23; output: %s", tc.commit, err, out)
		}
		s := testStore(t, dir)
		if tc.commit == "yes" {
			if err := s.Put(ctx, testSample(bootA, s.EpochMS(), 1, 100)); err != nil {
				t.Fatalf("Put(lost acknowledgement): %v", err)
			}
		}
		got, err := s.Query(ctx, time.Time{})
		if err != nil || got.Values.Counters["mcp_calls"] != tc.want || got.IncompleteBoots != 1 {
			t.Errorf("Query(after exit, commit=%s) = (%+v,%v), want %d calls and one unknown tail", tc.commit, got, err, tc.want)
		}
	}
}

func TestStoreBatchCompactionAndExpiry(t *testing.T) {
	s := testStore(t, t.TempDir())
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	s.now = func() time.Time { return now }
	base := now.UnixMilli()
	for i := range uint64(131) {
		sample := testSample(bootA, base, i, 2*i)
		sample.Final = i == 130
		if err := s.Put(ctx, sample); err != nil {
			t.Fatalf("Put(sequence %d): %v", i, err)
		}
	}
	root := testRoot(base + 1000)
	if err := s.PutRoot(ctx, root); err != nil {
		t.Fatal(err)
	}
	before, err := s.Query(ctx, time.Time{})
	if err != nil || before.Values.Counters["mcp_calls"] != 260 {
		t.Fatalf("Query(raw) = (%+v,%v), want 260 calls", before, err)
	}
	now = now.Add(49 * time.Hour)
	if _, err := s.db.ExecContext(ctx, `CREATE TEMP TRIGGER stop BEFORE DELETE ON interval BEGIN SELECT RAISE(ABORT,'injected'); END`); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRoot(ctx, root); err == nil {
		t.Fatal("PutRoot(compaction abort) succeeded")
	}
	if _, err := s.db.ExecContext(ctx, `DROP TRIGGER stop`); err != nil {
		t.Fatal(err)
	}
	for i, want := range [][2]int{{130, 0}, {2, 1}, {0, 1}} {
		var got [2]int
		if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM interval),(SELECT count(*) FROM hour)`).Scan(&got[0], &got[1]); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("(interval,hour) counts after %d passes = %v, want %v", i, got, want)
		}
		after, err := s.Query(ctx, time.Time{})
		if err != nil || !reflect.DeepEqual(after, before) {
			t.Errorf("Query(after %d compaction passes) = (%+v,%v), want %+v", i, after, err, before)
		}
		if err := s.Put(ctx, testSample(bootA, base, 1, 2)); err != nil {
			t.Fatalf("Put(old retry, pass %d): %v", i, err)
		}
	}
	if err := s.Put(ctx, testSample(bootA, base, 1, 3)); !errors.Is(err, ErrConflict) {
		t.Errorf("Put(changed compacted sample) = %v, want ErrConflict", err)
	}
	now = now.Add(30 * 24 * time.Hour)
	if got, err := s.Query(ctx, time.Time{}); err != nil || got.EndMS != 0 || got.Roots != 0 {
		t.Errorf("Query(expired before sweep) = (%+v,%v), want empty", got, err)
	}
	if err := s.PutRoot(ctx, root); err == nil {
		t.Error("PutRoot(expired) succeeded")
	}
	for range 2 {
		if err := s.Put(ctx, testSample(bootB, now.UnixMilli(), 0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	var expired int
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM hour)+(SELECT count(*) FROM root)+(SELECT count(*) FROM receipt WHERE boot=?)+(SELECT count(*) FROM checkpoint WHERE boot=?)`, bootA, bootA).Scan(&expired); err != nil || expired != 0 {
		t.Errorf("expired rows after maintenance = (%d,%v), want (0,nil)", expired, err)
	}
}

func TestStorePrivateFilesAndConnection(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "literal?_pragma=busy_timeout(1)#%name")
	s := testStore(t, dir)
	ctx := t.Context()
	if other, err := Open(ctx, dir); err == nil {
		other.Close()
		t.Fatal("Open(second writer) succeeded")
	}
	for pragma, want := range map[string]string{"journal_mode": "wal", "busy_timeout": "100", "synchronous": "2", "max_page_count": "57344", "page_size": "4096"} {
		var got string
		if err := s.db.QueryRowContext(ctx, `PRAGMA `+pragma).Scan(&got); err != nil || got != want {
			t.Errorf("PRAGMA %s = (%q,%v), want %q", pragma, got, err, want)
		}
	}
	const private = "planted-sensitive-task-text"
	sample := testSample(bootA, s.EpochMS(), 0, 0)
	sample.Values.Counters[private] = 33
	if err := s.Put(ctx, sample); err == nil || strings.Contains(err.Error(), private) {
		t.Errorf("Put(unknown field) = %v, want sanitized failure", err)
	}
	root := testRoot(s.EpochMS())
	root.Key = private
	if err := s.PutRoot(ctx, root); err == nil || strings.Contains(err.Error(), private) {
		t.Errorf("PutRoot(invalid key) = %v, want sanitized failure", err)
	}
	if err := s.PutRoot(ctx, testRoot(s.EpochMS()-1)); err == nil {
		t.Error("PutRoot(before opt-in) succeeded")
	}
	var total int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		info, err := os.Lstat(s.path + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Errorf("mode of %q = %v, want 0600", info.Name(), info.Mode())
		}
		if suffix != "-shm" {
			total += info.Size()
		}
		data, err := os.ReadFile(s.path + suffix)
		if err != nil || bytes.Contains(data, []byte(private)) {
			t.Errorf("ReadFile(%q) error = %v or leaked sensitive input", info.Name(), err)
		}
	}
	if got, err := s.Size(); err != nil || got != total {
		t.Errorf("Size() = (%d,%v), want %d", got, err, total)
	}
}

func TestStoreRefusesUnsafeFiles(t *testing.T) {
	for _, name := range []string{"memoria", "memoria/metrics", "memoria/metrics/" + databaseName, "memoria/metrics/" + databaseName + "-wal", "memoria/metrics/" + databaseName + "-shm", "memoria/metrics/" + databaseName + "-journal"} {
		dir := t.TempDir()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		target := t.TempDir()
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
		if s, err := Open(t.Context(), dir); err == nil {
			s.Close()
			t.Errorf("Open(%q symlink) succeeded", name)
		}
		if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
			t.Errorf("Open(%q symlink) touched target: %v, %v", name, entries, err)
		}
	}
}

func TestStoreRefusesUnsafeModes(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{{".", 0777}, {"memoria", 0775}, {"memoria/metrics", 0755}, {"memoria/metrics/" + databaseName, 0644}} {
		dir := t.TempDir()
		s := testStore(t, dir)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(filepath.Join(dir, tc.name), tc.mode); err != nil {
			t.Fatal(err)
		}
		if other, err := Open(t.Context(), dir); err == nil {
			other.Close()
			t.Errorf("Open(%q mode %o) succeeded", tc.name, tc.mode)
		}
	}
}

func TestStoreRefusesCorruptOrUnknownSchema(t *testing.T) {
	for _, stmt := range []string{`PRAGMA user_version=9`, `UPDATE meta SET format='future'`, `DELETE FROM meta`, `UPDATE meta SET secret=zeroblob(32)`, `DROP TABLE receipt`, `CREATE TABLE unknown(extra TEXT)`} {
		dir := t.TempDir()
		s := testStore(t, dir)
		if _, err := s.db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		before, err := os.ReadFile(s.path)
		if err != nil {
			t.Fatal(err)
		}
		other, err := Open(t.Context(), dir)
		if other != nil {
			other.Close()
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Errorf("Open(after %q) = %v, want ErrCorrupt", stmt, err)
		}
		after, err := os.ReadFile(s.path)
		if err != nil || !bytes.Equal(before, after) {
			t.Errorf("Open(after %q) changed an unsupported database; read error %v", stmt, err)
		}
	}
}

func TestStoreRejectsChangedFrame(t *testing.T) {
	s := testStore(t, t.TempDir())
	ctx := t.Context()
	if err := s.PutRoot(ctx, testRoot(s.EpochMS())); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE root SET digest=zeroblob(32)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(ctx, time.Time{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Query(changed digest) = %v, want ErrCorrupt", err)
	}
	if err := s.Put(ctx, testSample(bootA, s.EpochMS(), 0, 0)); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Put(after corruption) = %v, want ErrCorrupt", err)
	}
}

func TestStoreBusyAndCancelled(t *testing.T) {
	s := testStore(t, t.TempDir())
	ctx := t.Context()
	other, err := sql.Open("sqlite", s.path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}
	root := testRoot(s.EpochMS())
	started := time.Now()
	if err := s.PutRoot(ctx, root); !errors.Is(err, errStorage) || time.Since(started) > 2*time.Second {
		t.Errorf("PutRoot(locked) = %v after %s, want bounded retryable failure", err, time.Since(started))
	}
	if got, err := s.Query(ctx, time.Time{}); err != nil || got.Roots != 0 {
		t.Errorf("Query(locked writer) = (%+v,%v), want a committed, empty read snapshot", got, err)
	}
	if _, err := other.ExecContext(ctx, `ROLLBACK`); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.PutRoot(cancelled, root); !errors.Is(err, context.Canceled) {
		t.Errorf("PutRoot(canceled) = %v, want context.Canceled", err)
	}
	if _, err := s.Query(cancelled, time.Time{}); !errors.Is(err, context.Canceled) {
		t.Errorf("Query(canceled) = %v, want context.Canceled", err)
	}
	if err := s.PutRoot(ctx, root); err != nil {
		t.Fatalf("PutRoot(retry): %v", err)
	}
}

func TestStoreFullAndRetry(t *testing.T) {
	s := testStore(t, t.TempDir())
	ctx := t.Context()
	var pages string
	if err := s.db.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `PRAGMA max_page_count=`+pages); err != nil {
		t.Fatal(err)
	}
	base := s.EpochMS()
	for i := range uint64(100) {
		sample := testSample(bootA, base, i, i)
		err := s.Put(ctx, sample)
		if err == nil {
			continue
		}
		if !errors.Is(err, ErrFull) {
			t.Fatalf("Put(page limit) = %v, want ErrFull", err)
		}
		if _, err := s.db.ExecContext(ctx, `PRAGMA max_page_count=57344`); err != nil {
			t.Fatal(err)
		}
		if err := s.Put(ctx, sample); err != nil {
			t.Fatalf("Put(retry after full): %v", err)
		}
		if got, err := s.Query(ctx, time.Time{}); err != nil || got.Values.Counters["mcp_calls"] != i {
			t.Errorf("Query(retry after full) = (%+v,%v), want %d calls", got, err, i)
		}
		return
	}
	t.Fatal("Put(100 samples with no spare pages) never returned ErrFull")
}

func TestStorePermissionChangeStopsAccess(t *testing.T) {
	s := testStore(t, t.TempDir())
	if err := os.Chmod(s.dir.Name(), 0755); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRoot(t.Context(), testRoot(s.EpochMS())); !errors.Is(err, errPrivate) {
		t.Errorf("PutRoot(changed mode) = %v, want unsafe storage path", err)
	}
	if _, err := s.Query(t.Context(), time.Time{}); !errors.Is(err, errPrivate) {
		t.Errorf("Query(changed mode) = %v, want unsafe storage path", err)
	}
}

func TestStoreEarlyCompactionAndEqualTimestamps(t *testing.T) {
	ctx := t.Context()
	s := testStore(t, t.TempDir())
	base := time.Now().UTC().Truncate(time.Hour)
	first := testSample(bootA, base.UnixMilli(), 1, 1)
	second := testSample(bootA, base.UnixMilli(), 2, 2)
	second.EndMS, second.ElapsedMS = first.EndMS, 0
	for _, sample := range []m.Sample{testSample(bootA, base.UnixMilli(), 0, 0), first, second} {
		if err := s.Put(ctx, sample); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		early bool
		hours int
	}{{false, 0}, {true, 1}} {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := maintain(ctx, tx, base.Add(time.Hour), tc.early); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		var hours int
		if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM hour`).Scan(&hours); err != nil || hours != tc.hours {
			t.Errorf("hour count (early=%v) = (%d,%v), want %d", tc.early, hours, err, tc.hours)
		}
		got, err := s.Query(ctx, time.Time{})
		if err != nil || got.Values.Gauges["cog_inflight"] != 2 || got.Values.Counters["mcp_calls"] != 2 {
			t.Errorf("Query(equal timestamps, early=%v) = (%+v,%v), want gauge 2 and 2 calls", tc.early, got, err)
		}
	}
}
