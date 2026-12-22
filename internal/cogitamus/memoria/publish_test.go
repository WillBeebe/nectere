package memoria_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPinnedProgram(t *testing.T) {
	hash := sha256.Sum256(readFile(t, "shared.fari"))
	if got := fmt.Sprintf("tell-abc-v1-%x", hash); got != memoria.Schema {
		t.Fatalf("shared.fari schema %s, want %s", got, memoria.Schema)
	}
}

func writer(id string, outcome int) memoria.Batch {
	b := memoria.Batch{ID: id}
	for i := range b.Events {
		b.Events[i] = memoria.Event{A: 1, B: 2, Outcome: outcome}
	}
	return b
}

func checkCurrent(t *testing.T, dir, want string) {
	t.Helper()
	if got, err := memoria.Current(dir, "test"); err != nil || got != want {
		t.Fatalf("current = %q, %v, want %q", got, err, want)
	}
}

func TestPublishMatchesMemoria(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new")
	for _, tc := range []struct {
		batch           memoria.Batch
		base, want, ids string
	}{
		{writer("first", 2), "", first, "[\"first\"]"},
		{writer("second", 1), first, second, "[\"first\",\"second\"]"},
	} {
		batches := []memoria.Batch{tc.batch}
		checkCurrent(t, dir, tc.base)
		if got, err := memoria.Preview(dir, "test", tc.base, batches); err != nil || got != tc.want {
			t.Fatalf("preview = %q, %v, want %q", got, err, tc.want)
		}
		if tc.base == "" {
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("preview created store, stat returned %v", err)
			}
		}
		checkCurrent(t, dir, tc.base)
		got, err := memoria.Publish(dir, "test", tc.base, batches)
		if err != nil || got != tc.want {
			t.Fatalf("publish = %q, %v, want %q", got, err, tc.want)
		}
		checkCurrent(t, dir, tc.want)
		prefix := filepath.Join(dir, "test", got)
		if ids := string(readFile(t, prefix+".ids")); ids != tc.ids {
			t.Fatalf("registry = %s, want %s", ids, tc.ids)
		}
		if string(readFile(t, prefix+".json")) != string(readFile(t, "testdata/test/"+got+".json")) {
			t.Fatal("snapshot differs from memory.cjs")
		}
		// Simulate recovery after current was advanced but before its receipt.
		if replay, err := memoria.Preview(dir, "test", tc.base, batches); err != nil || replay != got {
			t.Fatalf("replayed preview = %q, %v, want %q", replay, err, got)
		}
	}
	if _, err := memoria.Open(os.DirFS(dir), "test", first); err != nil {
		t.Fatalf("lost previous version: %v", err)
	}
}

func TestPublishRejectsInvalidOrStaleContributions(t *testing.T) {
	dir := t.TempDir()
	a, b := writer("first", 2), writer("second", 1)
	if _, err := memoria.Publish(dir, "test", "", []memoria.Batch{a}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		room, base string
		batches    []memoria.Batch
	}{
		{"../test", "", []memoria.Batch{b}},
		{"test", "invalid", []memoria.Batch{b}},
		{"test", "", []memoria.Batch{b}},
		{"test", second, []memoria.Batch{b}},
		{"test", first, nil},
		{"test", first, []memoria.Batch{b, a}},
		{"test", first, []memoria.Batch{b, b}},
		{"test", first, []memoria.Batch{writer("bad!", 0)}},
		{"test", first, []memoria.Batch{writer("bad", -1)}},
	} {
		if _, err := memoria.Publish(dir, tc.room, tc.base, tc.batches); err == nil {
			t.Errorf("accepted invalid contribution %+v", tc)
		}
	}
	for _, bad := range []memoria.Event{{A: -1}, {B: 3}, {Outcome: 3}} {
		c := b
		c.Events[11] = bad
		if _, err := memoria.Publish(dir, "test", first, []memoria.Batch{c}); err == nil {
			t.Errorf("accepted invalid last event %+v", bad)
		}
	}
	checkCurrent(t, dir, first)
	if _, err := memoria.Publish(dir, "test", first, []memoria.Batch{b}); err != nil {
		t.Fatal(err)
	}
	checkCurrent(t, dir, second)
}

func TestPublishCorruption(t *testing.T) {
	for _, name := range []string{"current", first + ".ids", first + ".json"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if _, err := memoria.Publish(dir, "test", "", []memoria.Batch{writer("first", 2)}); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "test", name), []byte("[\"other\"]"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := memoria.Publish(dir, "test", first, []memoria.Batch{writer("second", 1)}); err == nil {
				t.Fatal("extended corrupt base")
			}
			if name == "current" {
				if _, err := memoria.Current(dir, "test"); err == nil {
					t.Fatal("accepted damaged pointer")
				}
			} else {
				checkCurrent(t, dir, first)
			}
		})
	}
}

func TestPublishLockAndSingleWinner(t *testing.T) {
	dir := t.TempDir()
	lock := filepath.Join(dir, "test", ".publishing")
	if err := os.MkdirAll(lock, 0700); err != nil {
		t.Fatal(err)
	}
	a, b := writer("first", 2), writer("second", 1)
	if _, err := memoria.Publish(dir, "test", "", []memoria.Batch{a}); err == nil {
		t.Fatal("ignored memory.cjs lock")
	}
	if err := os.Remove(lock); err != nil {
		t.Fatalf("publisher removed someone else's lock: %v", err)
	}
	want, err := memoria.Preview(dir, "test", "", []memoria.Batch{a, b})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 8)
	for range cap(results) {
		go func() {
			<-start
			_, err := memoria.Publish(dir, "test", "", []memoria.Batch{b, a})
			results <- err
		}()
	}
	close(start)
	winners := 0
	for range cap(results) {
		if <-results == nil {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d publishers won, want 1", winners)
	}
	checkCurrent(t, dir, want)
}

func TestPublishPartialWriteLeavesPreviousVisible(t *testing.T) {
	dir := t.TempDir()
	if _, err := memoria.Publish(dir, "test", "", []memoria.Batch{writer("first", 2)}); err != nil {
		t.Fatal(err)
	}
	// Force the second rename to fail after the registry has been written.
	block := filepath.Join(dir, "test", second+".json")
	if err := os.Mkdir(block, 0700); err != nil {
		t.Fatal(err)
	}
	next := []memoria.Batch{writer("second", 1)}
	if _, err := memoria.Publish(dir, "test", first, next); err == nil {
		t.Fatal("published without a snapshot")
	}
	checkCurrent(t, dir, first)
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	if _, err := memoria.Publish(dir, "test", first, next); err != nil {
		t.Fatal(err)
	}
	checkCurrent(t, dir, second)
}
