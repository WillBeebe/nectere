package codex_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testMemory(t *testing.T) *codex.Memory {
	t.Helper()
	m, err := codex.NewMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	return m
}

func TestMemoryLifecycle(t *testing.T) {
	m := testMemory(t)
	ctx := t.Context()
	hosts := m.Hosts()
	pins, err := codex.New(hosts)
	if err != nil || pins.Digest() != m.Ring().Digest() {
		t.Fatal("inconsistent public pins", err)
	}
	hosts[0].Key.Signing[0] ^= 1
	hosts[1].Key.Encryption[0] ^= 1
	if nex.Hash(hosts) == nex.Hash(m.Hosts()) {
		t.Fatal("exposed mutable host keys")
	}
	rec := codex.Record{Writer: nex.Hash("author"), Body: []byte("approved")}
	writers := []string{rec.Writer}
	session := nex.Hash([]string{pins.Digest(), rec.Writer})
	denied := errors.New("bad record")
	var revoked atomic.Bool
	verify := func(v codex.Record) error {
		if revoked.Load() || string(v.Body) == "invalid" {
			return denied
		}
		return nil
	}
	checkUnavailable := func() {
		t.Helper()
		if _, err := m.Put(ctx, rec); err == nil {
			t.Fatal("accepted a write without an open session")
		}
		if _, err := m.Get(rec.Writer); !errors.Is(err, codex.ErrMissing) || len(m.Entries()) != 0 {
			t.Fatal("read outside a session", err)
		}
	}
	checkUnavailable()
	if err := m.Bind(session, []string{rec.Writer, rec.Writer}, verify); err == nil {
		t.Fatal("accepted duplicate writers")
	}
	if err := m.Bind(session, writers, verify); err != nil {
		t.Fatal(err)
	}
	if err := m.Bind(session, writers, verify); err == nil {
		t.Fatal("bound twice")
	}
	writers[0] = nex.Hash("outsider")
	if _, err := m.Put(ctx, codex.Record{Writer: writers[0], Body: rec.Body}); err == nil {
		t.Fatal("admitted unknown writer")
	}
	if _, err := m.Put(ctx, codex.Record{Writer: rec.Writer, Body: []byte("invalid")}); !errors.Is(err, denied) {
		t.Fatal("ignored verifier", err)
	}
	entry, err := m.Put(ctx, rec)
	if err != nil || pins.Verify(session, entry) != nil {
		t.Fatal("invalid certificate", err)
	}
	want := nex.Hash(entry)
	retry, err := m.Put(ctx, rec)
	if err != nil || nex.Hash(retry) != want {
		t.Fatal("retry changed the proof", err)
	}
	if _, err := m.Put(ctx, codex.Record{Writer: rec.Writer, Body: []byte("fork")}); err == nil {
		t.Fatal("accepted a fork")
	}

	rec.Body[0] ^= 1
	entry.Certificate.Receipts[0].Signature[0] ^= 1
	got, err := m.Get(rec.Writer)
	if err != nil || nex.Hash(got) != want {
		t.Fatal("write exposed mutable aliases", err)
	}
	got.Record.Body[0] ^= 1
	got.Certificate.Receipts[1].Signature[0] ^= 1
	all := m.Entries()
	if len(all) != 1 || nex.Hash(all[0]) != want {
		t.Fatal("Get exposed mutable aliases")
	}
	all[0].Record.Body[0] ^= 1
	if nex.Hash(m.Entries()[0]) != want {
		t.Fatal("Entries exposed mutable aliases")
	}
	revoked.Store(true)
	if _, err := m.Get(rec.Writer); !errors.Is(err, denied) {
		t.Fatal("read bypassed verifier", err)
	}
	revoked.Store(false)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	checkUnavailable()
	if err := m.Bind(session, writers, verify); err == nil {
		t.Fatal("reopened a closed database")
	}
}

func TestMemoryCancellationBoundary(t *testing.T) {
	m := testMemory(t)
	rec := codex.Record{Writer: nex.Hash("author"), Body: []byte("accepted")}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := nex.Hash(m.Hosts())
	if err := m.Bind(session, []string{rec.Writer}, func(codex.Record) error {
		cancel() // deterministic cancellation during verification, after admission
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	early, stop := context.WithCancel(t.Context())
	stop()
	if _, err := m.Put(early, codex.Record{Writer: rec.Writer, Body: []byte("aborted")}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if ctx.Err() != nil || len(m.Entries()) != 0 {
		t.Fatal("canceled write reached verifier or storage")
	}
	entry, err := m.Put(ctx, rec)
	if err != nil || ctx.Err() == nil || m.Ring().Verify(session, entry) != nil {
		t.Fatal("late cancellation interrupted local replication", err)
	}
	got, err := m.Get(rec.Writer)
	if err != nil || nex.Hash(got) != nex.Hash(entry) {
		t.Fatal("acknowledged value was not readable", err)
	}
}

func TestMemoryRollsBackPartialVerification(t *testing.T) {
	for _, failures := range []int32{1, 2} {
		m := testMemory(t)
		rec := codex.Record{Writer: nex.Hash("writer"), Body: []byte("first")}
		var checks atomic.Int32
		if err := m.Bind(nex.Hash(m.Hosts()), []string{rec.Writer}, func(v codex.Record) error {
			// The gateway accepts the record. One or two owners then reject it.
			if n := checks.Add(1); n > 1 && n <= failures+1 {
				return errors.New("owner rejected record")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := m.Put(t.Context(), rec); err == nil {
			t.Fatal("partial local replication succeeded")
		}
		if _, err := m.Get(rec.Writer); !errors.Is(err, codex.ErrMissing) || len(m.Entries()) != 0 {
			t.Fatal("failed write became visible", err)
		}
		rec.Body = []byte("replacement")
		if _, err := m.Put(t.Context(), rec); err != nil {
			t.Fatal("failed write reserved the writer slot", err)
		}
	}
}

func TestMemoryConcurrentWriters(t *testing.T) {
	m := testMemory(t)
	writers := []string{nex.Hash("first"), nex.Hash("second"), nex.Hash("third")}
	session := nex.Hash(m.Hosts())
	if err := m.Bind(session, writers, func(codex.Record) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, id := range writers {
		wg.Go(func() {
			if _, err := m.Put(t.Context(), codex.Record{Writer: id, Body: []byte(id)}); err != nil {
				t.Error(err)
			}
			if _, err := m.Get(id); err != nil {
				t.Error(err)
			}
			_ = m.Entries()
		})
	}
	wg.Wait()
	slices.Sort(writers)
	entries := m.Entries()
	if len(entries) != len(writers) {
		t.Fatal("lost concurrent writer")
	}
	for i, e := range entries {
		if e.Record.Writer != writers[i] || m.Ring().Verify(session, e) != nil {
			t.Fatal("unordered or uncertified entry")
		}
	}
}
