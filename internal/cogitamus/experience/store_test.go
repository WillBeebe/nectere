package experience

import (
	"bytes"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func observations(n int, event memoria.Event) []memoria.Event {
	events := make([]memoria.Event, n)
	for i := range events {
		events[i] = event
	}
	return events
}

func learn(t *testing.T, s *Store, id string, events []memoria.Event) {
	t.Helper()
	if err := s.Learn(id, events); err != nil {
		t.Fatal(err)
	}
}

func pin(t *testing.T, s *Store, id string) *Model {
	t.Helper()
	m, err := s.Pin(id)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func checkDistribution(t *testing.T, got, want [3]float64) {
	t.Helper()
	for i := range got {
		if math.IsNaN(got[i]) || math.Abs(got[i]-want[i]) > 1e-12 {
			t.Fatalf("distribution %v, want %v", got, want)
		}
	}
}

func TestStoreAcrossSwarmsAndRestarts(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	cold := pin(t, s, "private-swarm/cold")
	initial := cold.Forecast(0, 0)
	if initial.Version != "" || initial.Samples != 0 || initial.Evidence != 0 {
		t.Fatalf("unexpected initial forecast %+v", initial)
	}
	uniform := [3]float64{1.0 / 3, 1.0 / 3, 1.0 / 3}
	checkDistribution(t, initial.Global, uniform)
	checkDistribution(t, initial.Probabilities, uniform)

	event := func(readOnly bool, upstream int, elapsed time.Duration) memoria.Event {
		t.Helper()
		a, b := Context(readOnly, 1, upstream)
		k, err := DurationClass(elapsed)
		if err != nil {
			t.Fatal(err)
		}
		return memoria.Event{A: a, B: b, Outcome: k}
	}
	fast := event(true, 0, 30*time.Second)
	regular := event(true, 0, 2*time.Minute)
	write := event(false, 4, 2*time.Minute)
	slow := event(false, 4, 6*time.Minute)
	learn(t, s, "private-swarm/one", observations(6, fast))
	learn(t, s, "private-swarm/two", []memoria.Event{regular, regular, write, write})
	s = NewStore(dir)
	if got := pin(t, s, "private-swarm/waiting").Forecast(0, 0); got != initial {
		t.Fatalf("partial batch became visible: %+v", got)
	}
	// Two observations complete the first batch. The third starts the next.
	learn(t, s, "private-swarm/three", observations(3, slow))
	first := pin(t, s, "private-swarm/frozen")
	f := first.Forecast(0, 0)
	if f.Version == "" || f.Samples != 12 || f.Evidence != 8 {
		t.Fatalf("first publication %+v", f)
	}
	// Global counts are [6, 4, 2]. The first cell adds [6, 2, 0] to
	// twelve pseudo-observations drawn from the smoothed global frequencies.
	checkDistribution(t, f.Global, [3]float64{7.0 / 15, 5.0 / 15, 3.0 / 15})
	checkDistribution(t, f.Probabilities, [3]float64{.58, .30, .12})
	checkDistribution(t, first.Forecast(2, 2).Probabilities, [3]float64{.35, .375, .275})
	checkDistribution(t, first.Forecast(1, 1).Probabilities, f.Global)

	s = NewStore(dir)
	learn(t, s, "private-swarm/four", observations(11, slow))
	next := pin(t, s, "private-swarm/current").Forecast(2, 2)
	if next.Version == "" || next.Version == f.Version || next.Samples != 24 || next.Evidence != 16 {
		t.Fatalf("tail did not survive restart: %+v", next)
	}
	s = NewStore(dir)
	if cold.Forecast(0, 0) != initial || pin(t, s, "private-swarm/cold").Forecast(0, 0) != initial {
		t.Fatal("cold pin changed")
	}
	if first.Forecast(0, 0) != f || pin(t, s, "private-swarm/frozen").Forecast(0, 0) != f {
		t.Fatal("published pin changed")
	}
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.Contains(d.Name(), "private-swarm") {
			t.Errorf("raw identity in file name %s", d.Name())
		}
		if d.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if bytes.Contains(data, []byte("private-swarm")) {
			t.Errorf("raw identity in %s", d.Name())
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStoreIdempotentBeforeAndAfterPublication(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	a := observations(7, memoria.Event{B: 1})
	b := observations(7, memoria.Event{B: 1, Outcome: 2})
	learn(t, s, "one", a)
	checkReplay := func() {
		t.Helper()
		s := NewStore(dir)
		learn(t, s, "one", a)
		if err := s.Learn("one", b); err == nil {
			t.Fatal("accepted changed replay")
		}
	}
	checkReplay()
	learn(t, s, "two", b[:5])
	checkReplay()
	learn(t, s, "three", a[:5])
	if got := pin(t, s, "reader").Forecast(0, 1); got.Samples != 12 || got.Evidence != 12 {
		t.Fatalf("double counted a replay: %+v", got)
	}
}

func TestStoreRetryInterruptedPublication(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	lock := filepath.Join(dir, Room, ".publishing")
	if err := os.MkdirAll(lock, 0700); err != nil {
		t.Fatal(err)
	}
	events := observations(25, memoria.Event{A: 1, B: 2, Outcome: 2})
	if err := s.Learn("one", events); err == nil {
		t.Fatal("expected publication failure")
	}
	if got, err := memoria.Current(dir, Room); err != nil || got != "" {
		t.Fatalf("unexpected published version %q, err %v", got, err)
	}
	ledgerPath := filepath.Join(dir, "ledger.json")
	pending, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	s = NewStore(dir)
	learn(t, s, "one", events)
	f := pin(t, s, "reader").Forecast(1, 2)
	if f.Version == "" || f.Samples != 24 || f.Evidence != 24 {
		t.Fatalf("incorrect retry: %+v", f)
	}
	// Recreate the other crash point, after publication but before the
	// daemon's final ledger save. Recovery must recognize the same head.
	if err := os.WriteFile(ledgerPath, pending, 0600); err != nil {
		t.Fatal(err)
	}
	s = NewStore(dir)
	if got := pin(t, s, "recovered").Forecast(1, 2); got != f {
		t.Fatalf("recovery changed the publication: %+v", got)
	}
	learn(t, s, "two", events[:11])
	if got := pin(t, s, "latest").Forecast(1, 2); got.Samples != 36 || got.Evidence != 36 {
		t.Fatalf("recovery lost the partial batch: %+v", got)
	}
}

func TestStoreConcurrentReports(t *testing.T) {
	s := NewStore(t.TempDir())
	start := make(chan struct{})
	results := make(chan error, 24)
	for i := range cap(results) {
		go func() {
			<-start
			// Each unique report arrives twice in an arbitrary order.
			id := fmt.Sprintf("swarm-%d", i%12)
			events := observations(2, memoria.Event{A: i % 3})
			if err := s.Learn(id, events); err != nil {
				results <- err
				return
			}
			_, err := s.Pin(id)
			results <- err
		}()
	}
	close(start)
	for range cap(results) {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	m := pin(t, s, "reader")
	for a := range 3 {
		if got := m.Forecast(a, 0); got.Samples != 24 || got.Evidence != 8 {
			t.Fatalf("context %d after concurrent reports: %+v", a, got)
		}
	}
}
