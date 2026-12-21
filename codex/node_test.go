package codex_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

type network struct {
	r       *codex.Ring
	session string
	keys    []nex.Identity
	hosts   []codex.Host
	nodes   map[string]*codex.Node
}

func newNetwork(t *testing.T, writers []string, verify func(codex.Record) error) *network {
	t.Helper()
	f := &network{nodes: make(map[string]*codex.Node), session: nex.Hash("compatibility")}
	for i := 1; i <= 4; i++ {
		// Fixed test keys let us compare the v1 wire bytes with the legacy package.
		seed := bytes.Repeat([]byte{byte(i)}, 32)
		key := nex.Identity{Signing: ed25519.NewKeyFromSeed(seed), Encryption: seed}
		pub, err := key.Public()
		if err != nil {
			t.Fatal(err)
		}
		f.hosts = append(f.hosts, codex.Host{Key: pub, Domain: fmt.Sprint(i)})
		f.keys = append(f.keys, key)
	}
	r, err := codex.New(f.hosts)
	if err != nil {
		t.Fatal(err)
	}
	f.r = r
	for i, key := range f.keys {
		n, err := codex.NewNode(r, key, f.session, writers, verify)
		if err != nil {
			t.Fatal(err)
		}
		if n.ID() != f.hosts[i].Key.ID() {
			t.Fatal("wrong host identity")
		}
		f.nodes[n.ID()] = n
	}
	return f
}

func (f *network) from(local *codex.Node) codex.Call {
	return func(_ context.Context, peer string, raw []byte) ([]byte, error) {
		return f.nodes[peer].Handle(local.ID(), raw)
	}
}

func TestLegacyProof(t *testing.T) {
	rec := codex.Record{Writer: nex.Hash("writer"), Body: []byte("test record")}
	f := newNetwork(t, []string{rec.Writer}, func(codex.Record) error { return nil })
	gateway := f.nodes[f.hosts[0].Key.ID()]
	var mu sync.Mutex
	var wire []string
	out, err := gateway.Replicate(t.Context(), []codex.Record{rec}, func(ctx context.Context, peer string, raw []byte) ([]byte, error) {
		if raw[0] != 1 {
			t.Error("changed storage operation")
		}
		resp, err := f.from(gateway)(ctx, peer, raw)
		mu.Lock()
		wire = append(wire, nex.Hash([2][]byte{raw[1:], resp}))
		mu.Unlock()
		return resp, err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(wire)
	// Generated through internal/scriptum/ring before the public extraction.
	if f.r.Digest() != "d93f4f809575d0cd675ae35a10d9096c6d117639e2b874942d8f0caf17ced803" ||
		nex.Hash(out) != "d00f2fa56107da65a6192a5c81270a9d5ce5b507375004b8cca5650a3a1dc0cf" ||
		nex.Hash(wire) != "878176b63db9a4bce8dc19ba1ecf0d90a46e107008d75966aa09886b098ecc14" {
		t.Fatal("legacy placement, proof or storage wire bytes changed")
	}
}

func TestNodeRoster(t *testing.T) {
	writer := nex.Hash("writer")
	roster := []string{writer}
	verify := func(codex.Record) error { return nil }
	f := newNetwork(t, roster, verify)
	foreign := nex.Hash("other writer")
	roster[0] = foreign
	for _, ids := range [][]string{nil, {"bad ID"}, {writer, writer}, make([]string, codex.MaxWriters+1)} {
		if _, err := codex.NewNode(f.r, f.keys[0], f.session, ids, verify); err == nil {
			t.Fatal("accepted invalid roster")
		}
	}
	if _, err := codex.NewNode(f.r, f.keys[0], f.session, roster, nil); err == nil {
		t.Fatal("accepted nil verifier")
	}
	outsider, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := codex.NewNode(f.r, outsider, f.session, roster, verify); err == nil {
		t.Fatal("accepted unauthorized storage host")
	}
	gateway := f.nodes[f.hosts[0].Key.ID()]
	rec := codex.Record{Writer: foreign, Body: []byte("record")}
	if _, err := gateway.Replicate(t.Context(), []codex.Record{rec}, f.from(gateway)); err == nil {
		t.Fatal("gateway accepted unenrolled writer")
	}
	// A gateway with inconsistent enrollment cannot make the honest owners
	// store an unenrolled writer's record, even with a valid host signature.
	rogue, err := codex.NewNode(f.r, f.keys[0], f.session, roster, verify)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rogue.Replicate(t.Context(), []codex.Record{rec}, f.from(rogue)); err == nil {
		t.Fatal("owners accepted unenrolled writer")
	}
	fetch := func(session string, ids ...string) []byte {
		b, _ := json.Marshal(struct {
			Session string
			Writers []string
		}{session, ids})
		return append([]byte{2}, b...)
	}
	for _, bad := range [][]byte{fetch(f.session, foreign), fetch(f.session, writer, writer), fetch(f.session), fetch(nex.Hash("other"), writer), {9, 0}} {
		if _, err := gateway.Handle(gateway.ID(), bad); err == nil {
			t.Fatal("accepted malformed or unauthorized read")
		}
	}
	if _, err := gateway.Handle(writer, fetch(f.session, writer)); err == nil {
		t.Fatal("writer read records without a host identity")
	}
	if _, err := gateway.Handle(gateway.ID(), fetch(f.session, writer)); err != nil {
		t.Fatal("caller mutated pinned roster", err)
	}
}

func TestNodeQuorumAndReadFallback(t *testing.T) {
	rec := codex.Record{Writer: nex.Hash("author"), Body: []byte("approved value")}
	denied := errors.New("value rejected by application")
	reject := false
	f := newNetwork(t, []string{rec.Writer}, func(v codex.Record) error {
		if reject || v.Writer != rec.Writer || !bytes.Equal(v.Body, rec.Body) {
			return denied
		}
		v.Body[0] ^= 1 // callback inputs cannot mutate the stored or returned bytes
		return nil
	})
	owners := f.r.Owners(f.session, rec.Writer)
	var reader *codex.Node
	for id, n := range f.nodes {
		if !slices.Contains(owners[:], id) {
			reader = n
		}
	}
	ctx := t.Context()
	call := f.from(reader)
	offline := errors.New("offline")
	drop := func(n int) codex.Call {
		return func(ctx context.Context, id string, raw []byte) ([]byte, error) {
			if slices.Contains(owners[:n], id) {
				return nil, offline
			}
			return call(ctx, id, raw)
		}
	}
	bad := codex.Record{Writer: rec.Writer, Body: []byte("other value")}
	if _, err := reader.Replicate(ctx, []codex.Record{bad}, call); !errors.Is(err, denied) {
		t.Fatalf("ignored application verifier: %v", err)
	}
	if _, err := reader.Replicate(ctx, []codex.Record{rec}, drop(2)); err == nil {
		t.Fatal("certified with only one owner")
	}
	if got, err := reader.Gather(ctx, call); !errors.Is(err, codex.ErrMissing) || len(got) != 0 {
		t.Fatal("exposed pending record", err)
	}
	entries, err := reader.Replicate(ctx, []codex.Record{rec}, drop(1))
	if err != nil {
		t.Fatal(err)
	}
	if reader.Stored() != 0 || f.nodes[owners[0]].Stored() != 0 || f.nodes[owners[1]].Stored() != 1 || f.nodes[owners[2]].Stored() != 1 {
		t.Fatal("unexpected copy count")
	}
	reject = true
	if got, err := reader.Gather(ctx, call); !errors.Is(err, denied) || len(got) != 0 {
		t.Fatal("read bypassed application verifier", err)
	}
	reject = false
	var tried []string
	got, err := reader.Gather(ctx, func(ctx context.Context, id string, raw []byte) ([]byte, error) {
		tried = append(tried, id)
		if raw[0] != 2 {
			t.Error("changed fetch operation")
		}
		switch id {
		case owners[0]:
			return nil, offline
		case owners[1]:
			substituted := entries[0]
			substituted.Record = bad
			return json.Marshal([]codex.Entry{substituted})
		default:
			return call(ctx, id, raw)
		}
	})
	if err != nil || !slices.Equal(tried, owners[:]) || nex.Hash(got) != nex.Hash(entries) || !bytes.Equal(got[0].Record.Body, rec.Body) {
		t.Fatal("failed to recover exact certified record from third owner", err)
	}
}
