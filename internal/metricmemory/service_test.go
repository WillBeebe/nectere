package metricmemory

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestServiceOptIn(t *testing.T) {
	for _, tc := range [][3]string{{"", "", ""}, {"yes", "", ""}, {"local", "on", ""}, {"local", "", "true"}} {
		t.Setenv("NECTERE_MEMORIA_METRICS", tc[0])
		t.Setenv("NECTERE_TELEMETRY_DISABLED", tc[1])
		t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", tc[2])
		dir := t.TempDir()
		if s := Start(dir, Roots{}); s != nil {
			s.Close()
			t.Fatal("disabled service started")
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatal("disabled service touched disk")
		}
	}
}

func TestServiceOverflowNeverBlocks(t *testing.T) {
	s := Service{hints: make(chan string, 1)}
	s.Notify("a")
	s.Notify("b")
	if s.deferred.Load() != 1 {
		t.Fatal("missing recovery hint")
	}
}

func TestServiceShutdownAndRestart(t *testing.T) {
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var root m.Root
	for boot := range 2 {
		scanned := make(chan struct{})
		source := Roots{
			Walk: func(ctx context.Context, dir string, key []byte, emit func(m.Root) error) error {
				if boot == 0 {
					root = m.Root{Key: strings.Repeat("b", 64), EndMS: time.Now().UnixMilli(), Tasks: 1, Accepted: 1, Elapsed: [4]uint64{1}, Rework: [4]uint64{1}}
				}
				defer close(scanned)
				return emit(root)
			},
			Read: func(ctx context.Context, dir, id string, key []byte) (m.Root, bool, error) { return root, true, nil },
		}
		s := Start(dir, source)
		if s == nil {
			t.Fatal("not enabled")
		}
		defer s.Close()
		select {
		case <-scanned:
		case <-time.After(5 * time.Second):
			t.Fatal("no startup reconciliation")
		}
		telemetry.Default().MCP.ObserveCall("private", time.Millisecond, nil)
		s.Notify("private")
		deadline := time.Now().Add(5 * time.Second)
		for {
			got, err := s.Query(t.Context(), time.Hour)
			if err == nil && got.(history).Roots == 1 && s.lastCommit.Load() != 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("not reconciled: %v %+v (writes=%d)", err, got, s.failures.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
		s.Close()
		if s.failures.Load() != 0 || s.conflicts.Load() != 0 {
			t.Fatalf("write failures %d conflicts %d", s.failures.Load(), s.conflicts.Load())
		}
	}
	db, err := Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r, err := db.Query(t.Context(), time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if r.Roots != 1 || r.Values.Counters["mcp_calls"] != 2 || r.IncompleteBoots != 0 {
		t.Fatalf("bad restart totals: %+v", r)
	}
}

func TestP95(t *testing.T) {
	for _, tc := range []struct {
		name string
		b    [9]uint64
		want string
	}{
		{"mcp_latency", [9]uint64{}, ""},
		{"mcp_latency", [9]uint64{19, 1}, "[0,1ms]"},
		{"mcp_latency", [9]uint64{18, 2}, "(1ms,5ms]"},
		{"comlink_bytes", [9]uint64{8: 1}, ">16MiB"},
		{"comlink_bytes", [9]uint64{^uint64(0), 1}, ""},
	} {
		if got := percentile95(tc.name, tc.b); got != tc.want {
			t.Errorf("%s p95: %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestServiceFaultHealth(t *testing.T) {
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	s := new(Service)
	s.record(ErrCorrupt)
	s.stopped.Store(true)
	got, err := s.Query(t.Context(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	h := got.(history).Health
	if h.Readable || !h.Stopped || h.Failures != 1 {
		t.Fatalf("lost failed writer health: %+v", h)
	}
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	if _, err := s.Query(t.Context(), time.Hour); err == nil {
		t.Fatal("disabled history query succeeded")
	}
}

func TestServiceSkipsIneligibleHints(t *testing.T) {
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := Service{hints: make(chan string, 1)}
	s.Notify("ignored")
	s.recoverRoots(ctx, "", nil, Roots{
		Walk: func(context.Context, string, []byte, func(m.Root) error) error { return nil },
		Read: func(context.Context, string, string, []byte) (m.Root, bool, error) {
			cancel()
			return m.Root{}, false, nil
		},
	}, make(chan m.Root))
	if s.deferred.Load() != 0 {
		t.Fatal("ineligible hint treated as a storage failure")
	}
}

func TestServiceUnsafeDirectoryStops(t *testing.T) {
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	dir := t.TempDir()
	target := t.TempDir()
	if err := os.Symlink(target, dir+"/memoria"); err != nil {
		t.Fatal(err)
	}
	s := Start(dir, Roots{})
	defer s.Close()
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatal("unsafe path should not be retried")
	}
	if entries, err := os.ReadDir(target); err != nil || len(entries) > 0 || s.failures.Load() != 1 {
		t.Fatal("unexpected writes or retries on unsafe path")
	}
}

func TestRootLoopDrainsCoalescedHintsAndCancels(t *testing.T) {
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &Service{hints: make(chan string, 4)}
	s.Notify("before")
	s.Notify("coalesced")
	calls := make(chan string, 5)
	roots := Roots{
		Walk: func(context.Context, string, []byte, func(m.Root) error) error {
			calls <- "startup"
			return nil
		},
		Read: func(ctx context.Context, _, id string, _ []byte) (m.Root, bool, error) {
			calls <- id
			if id == "blocked" {
				<-ctx.Done()
				return m.Root{}, false, ctx.Err()
			}
			return m.Root{}, false, nil
		},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.recoverRoots(ctx, "", nil, roots, nil)
	}()
	for _, want := range []string{"startup", "before", "coalesced", "blocked"} {
		if want == "blocked" {
			s.Notify(want)
		}
		select {
		case got := <-calls:
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("missing %q", want)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("root read did not stop on cancellation")
	}
}
