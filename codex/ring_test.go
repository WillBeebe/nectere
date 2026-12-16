package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

type fixture struct {
	*Ring
	hosts   []Host
	stores  map[string]*Store
	session string
	record  Record
	owners  [3]string
	gateway *Store // outside the record's preference list
}

func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{session: nex.Hash("session"), record: Record{nex.Hash("writer"), []byte("proposal")}, stores: map[string]*Store{}}
	var keys []nex.Identity
	for i := range 6 {
		key, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := key.Public()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
		f.hosts = append(f.hosts, Host{pub, fmt.Sprintf("domain-%d", i%3)})
	}
	var err error
	f.Ring, err = New(f.hosts)
	if err != nil {
		t.Fatal(err)
	}
	f.owners = f.Owners(f.session, f.record.Writer)
	for _, key := range keys {
		s, err := NewStore(f.Ring, key, f.session, func(v Record) error {
			if string(v.Body) == "invalid" {
				return errors.New("invalid authorship")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		f.stores[s.id] = s
		if !slices.Contains(f.owners[:], s.id) {
			f.gateway = s
		}
	}
	return f
}

func (f *fixture) call(_ context.Context, owner string, raw []byte) ([]byte, error) {
	return f.stores[owner].Handle(f.gateway.id, raw)
}

func TestPlacement(t *testing.T) {
	f := setup(t)
	domains := map[string]string{}
	for _, h := range f.hosts {
		domains[h.Key.ID()] = h.Domain
	}
	slices.Reverse(f.hosts)
	other, err := New(f.hosts)
	if err != nil || other.Digest() != f.Digest() {
		t.Fatal("order-dependent roster", err)
	}
	for i, owners := range f.slots {
		a, b, c := domains[owners[0]], domains[owners[1]], domains[owners[2]]
		if a == "" || b == "" || c == "" || a == b || b == c || a == c || other.slots[i] != owners {
			t.Fatalf("slot %d: %v", i, owners)
		}
	}
	bad := slices.Clone(f.hosts)
	bad[0].Key.Signing = bad[1].Key.Signing
	if _, err := New(bad); err == nil {
		t.Fatal("accepted signing key alias")
	}
	for i := range bad {
		bad[i] = f.hosts[i]
		bad[i].Domain = fmt.Sprint(i % 2)
	}
	if _, err := New(bad); err == nil {
		t.Fatal("accepted two failure domains")
	}
}

func TestCertificateAndCopies(t *testing.T) {
	f := setup(t)
	result, err := f.gateway.Replicate(t.Context(), []Record{f.record}, f.call)
	if err != nil {
		t.Fatal(err)
	}
	good := result[0]
	for id, s := range f.stores {
		got := s.Entries()
		if !slices.Contains(f.owners[:], id) {
			if len(got) != 0 {
				t.Fatal("off-owner write")
			}
			continue
		}
		if len(got) != 1 || f.Verify(f.session, got[0]) != nil || nex.Hash(got[0]) != nex.Hash(good) {
			t.Fatal("missing certified proposal")
		}
		got[0].Record.Body[0] ^= 1
		got[0].Certificate.Receipts[0].Signature[0] ^= 1
		if f.Verify(f.session, s.Entries()[0]) != nil {
			t.Fatal("Entries exposed mutable aliases")
		}
	}
	if f.Verify(nex.Hash("other session"), good) == nil {
		t.Fatal("accepted foreign session")
	}
	f.hosts[0].Domain = "new"
	other, err := New(f.hosts)
	if err != nil || other.Verify(f.session, good) == nil {
		t.Fatal("accepted different roster", err)
	}

	for name, change := range map[string]func(*Entry){
		"body":          func(e *Entry) { e.Record.Body = []byte("other") },
		"rehashed body": func(e *Entry) { e.Record.Body = []byte("other"); e.Certificate.Digest = e.Record.digest() },
		"author":        func(e *Entry) { e.Record.Writer = nex.Hash("other"); e.Certificate.Writer = e.Record.Writer },
		"signature":     func(e *Entry) { e.Certificate.Receipts[0].Signature = make([]byte, 64) },
		"duplicate":     func(e *Entry) { e.Certificate.Receipts[0] = e.Certificate.Receipts[1] },
		"off-owner": func(e *Entry) {
			msg := statement{f.digest, f.session, e.Record.Writer, e.Record.digest(), f.gateway.id}
			e.Certificate.Receipts[0] = Receipt{f.gateway.id, nex.Sign(f.gateway.key, protocol+"/receipt", msg)}
			if e.Certificate.Receipts[0].Owner > e.Certificate.Receipts[1].Owner {
				slices.Reverse(e.Certificate.Receipts[:])
			}
		},
	} {
		e := good
		change(&e)
		if f.Verify(f.session, e) == nil {
			t.Errorf("verified altered %s", name)
		}
	}
}

func TestAuthenticatedRPC(t *testing.T) {
	f := setup(t)
	owner := f.stores[f.owners[0]]
	sign := func(req request) []byte {
		req.Signature = nex.Sign(f.gateway.key, protocol+"/request", req)
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	req := request{Ring: f.digest, Session: f.session, Sender: f.gateway.id, Target: owner.id, Writes: []Record{f.record}}
	valid := sign(req)
	var forged request
	if err := json.Unmarshal(valid, &forged); err != nil {
		t.Fatal(err)
	}
	forged.Writes[0].Body[0] ^= 1
	tampered, err := json.Marshal(forged)
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"forged body": tampered,
		"extra field": append(slices.Clone(valid[:len(valid)-1]), []byte(",\"X\":1}")...),
		"too large":   make([]byte, maxWireBytes+1),
	} {
		if _, err := owner.Handle(f.gateway.id, raw); err == nil {
			t.Fatalf("accepted %s", name)
		}
	}
	if _, err := owner.Handle(f.owners[1], valid); err == nil {
		t.Fatal("accepted wrong peer")
	}
	if _, err := f.gateway.Handle(f.gateway.id, valid); err == nil {
		t.Fatal("accepted wrong target")
	}
	foreign := req
	foreign.Session = nex.Hash("other session")
	if _, err := owner.Handle(f.gateway.id, sign(foreign)); err == nil {
		t.Fatal("accepted wrong session")
	}
	foreign = req
	foreign.Target = f.gateway.id
	if _, err := f.gateway.Handle(f.gateway.id, sign(foreign)); err == nil {
		t.Fatal("wrote to non-owner")
	}
	foreign = req
	foreign.Writes = []Record{{f.record.Writer, []byte("invalid")}}
	if _, err := owner.Handle(f.gateway.id, sign(foreign)); err == nil {
		t.Fatal("bypassed authorship check")
	}
	if len(owner.entries) != 0 || len(f.gateway.entries) != 0 {
		t.Fatal("failed writes touched storage")
	}
	if _, err := owner.Handle(f.gateway.id, valid); err != nil {
		t.Fatal(err)
	}
	if len(owner.Entries()) != 0 {
		t.Fatal("uncertified record exposed")
	}
}

func BenchmarkNew20Hosts(b *testing.B) {
	var hosts []Host
	for i := range 20 {
		key, err := nex.NewIdentity()
		if err != nil {
			b.Fatal(err)
		}
		pub, err := key.Public()
		if err != nil {
			b.Fatal(err)
		}
		hosts = append(hosts, Host{pub, fmt.Sprint(i)})
	}
	for b.Loop() {
		if _, err := New(hosts); err != nil {
			b.Fatal(err)
		}
	}
}

func TestQuorumAndRetry(t *testing.T) {
	f := setup(t)
	records := []Record{f.record}
	attempt := func(phase string, unavailable int) ([]Entry, error) {
		return f.gateway.Replicate(t.Context(), records, func(ctx context.Context, owner string, raw []byte) ([]byte, error) {
			var req request
			if err := json.Unmarshal(raw, &req); err != nil {
				return nil, err
			}
			affected := slices.Contains(f.owners[:unavailable], owner)
			if affected && phase == "offline" {
				return nil, errors.New("offline")
			}
			if affected && phase == "commit" && req.Commits != nil {
				return nil, errors.New("lost certificate")
			}
			reply, err := f.call(ctx, owner, raw)
			if !affected || err != nil {
				return reply, err
			}
			var res response
			if err := json.Unmarshal(reply, &res); err != nil {
				return nil, err
			}
			if phase == "receipt" && req.Writes != nil {
				res.Receipts[0].Signature[0] ^= 1
			}
			if phase == "ack" && req.Commits != nil {
				res.Confirmation[0] ^= 1
			}
			return json.Marshal(res)
		})
	}
	for _, phase := range []string{"offline", "receipt", "commit", "ack"} {
		if _, err := attempt(phase, 2); err == nil {
			t.Fatalf("replicated without two valid owners in %s", phase)
		}
	}
	for _, phase := range []string{"offline", "receipt", "commit", "ack"} {
		entries, err := attempt(phase, 1)
		if err != nil || f.Verify(f.session, entries[0]) != nil {
			t.Fatalf("one unavailable owner in %s: %v", phase, err)
		}
	}
	first, err := attempt("offline", 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := attempt("offline", 0)
	if err != nil || nex.Hash(first) != nex.Hash(second) {
		t.Fatal("non-idempotent retry", err)
	}
	fork := Record{f.record.Writer, []byte("fork")}
	if _, err := f.gateway.Replicate(t.Context(), []Record{fork}, f.call); err == nil {
		t.Fatal("certified competing proposal")
	}
}

func TestConcurrentGateways(t *testing.T) {
	f := setup(t)
	var wg sync.WaitGroup
	winners := make(chan Entry, len(f.stores))
	for _, s := range f.stores {
		wg.Go(func() {
			call := func(_ context.Context, owner string, raw []byte) ([]byte, error) {
				if owner == s.id || len(raw) > maxWireBytes {
					t.Error("unexpected external RPC")
				}
				return f.stores[owner].Handle(s.id, raw)
			}
			// Compete for the same writer, then write disjoint batches.
			fork := Record{f.record.Writer, []byte(s.id)}
			e, err := s.Replicate(t.Context(), []Record{fork}, call)
			if err == nil {
				winners <- e[0]
			}
			var records []Record
			for i := range 50 {
				size := 100
				if i < 6 {
					size = MaxBodyBytes
				}
				records = append(records, Record{nex.Hash(fmt.Sprint(s.id, i)), make([]byte, size)})
			}
			got, err := s.Replicate(t.Context(), records, call)
			if err != nil || len(got) != len(records) {
				t.Errorf("failed disjoint batch: %v", err)
			}
			_ = s.Entries()
		})
	}
	wg.Wait()
	if len(winners) > 1 {
		t.Fatal("two forks obtained a quorum")
	}
	total := 0
	for _, s := range f.stores {
		for _, e := range s.Entries() {
			if e.Record.Writer != f.record.Writer {
				total++
			}
		}
	}
	if total != 3*50*len(f.stores) {
		t.Fatalf("expected three copies of each disjoint record, got %d", total)
	}
}

func TestAdmissionAndCancellation(t *testing.T) {
	f := setup(t)
	for _, records := range [][]Record{
		{f.record, f.record},
		{{f.record.Writer, make([]byte, MaxBodyBytes+1)}},
		{{"malformed", []byte("body")}},
		{{f.record.Writer, []byte("invalid")}},
	} {
		if _, err := f.gateway.Replicate(t.Context(), records, f.call); err == nil {
			t.Fatal("accepted invalid batch")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.gateway.Replicate(ctx, []Record{f.record}, f.call); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, s := range f.stores {
		if len(s.entries) != 0 {
			t.Fatal("admission or cancellation left a write")
		}
	}
}
