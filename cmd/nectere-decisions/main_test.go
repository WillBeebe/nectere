package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fixture struct {
	p       pins
	keys    []nex.Identity
	a, b, c decision.Node
}

func sample(t *testing.T) fixture {
	t.Helper()
	f := fixture{p: pins{Ledger: nex.Hash("ledger")}}
	for i := 0; i < 3; i++ {
		k, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := k.Public()
		if err != nil {
			t.Fatal(err)
		}
		f.keys = append(f.keys, k)
		f.p.Authors = append(f.p.Authors, pub)
	}
	f.a = f.sign(t, 0, "inner", "open", "")
	f.b = f.sign(t, 1, "outer", "respond", "", f.a.ID())
	f.c = f.sign(t, 0, "outer", "confirm", f.a.ID(), f.b.ID())
	return f
}

func (f fixture) sign(t *testing.T, signer int, scope, body, prior string, parents ...string) decision.Node {
	t.Helper()
	n, err := decision.Sign(f.keys[signer], decision.Record{
		Ledger: f.p.Ledger, Author: f.p.Authors[signer].ID(), Scope: nex.Hash(scope),
		Content: nex.Hash(body), Previous: prior, Parents: parents,
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func wire(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func invoke(t *testing.T, p pins, nodes []decision.Node, store string) (report, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pins.json")
	if err := os.WriteFile(path, wire(t, p), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err := run([]string{"-pins", path, "-store", store}, bytes.NewReader(wire(t, nodes)), &out)
	if err != nil {
		if out.Len() != 0 {
			t.Fatal("invalid graph produced a report")
		}
		return report{}, err
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if len(nodes) > 0 && strings.Contains(out.String(), nodes[0].Record.Content) {
		t.Fatal("reported a content commitment")
	}
	return r, nil
}

func TestReport(t *testing.T) {
	f := sample(t)
	f.p.Heads = map[string]string{f.c.Record.Author: f.c.ID(), f.b.Record.Author: f.b.ID()}
	nodes := []decision.Node{f.c, f.b, f.a, f.a}
	r, err := invoke(t, f.p, nodes, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Nodes != 3 || r.Added != 3 || r.Authors != 2 || r.PinnedAuthors != 3 || r.Scopes != 2 || r.Edges != 3 || r.Depth != 3 || r.CrossScope != 2 || r.Root == "" || r.Ledger != f.p.Ledger || r.Heads[f.c.Record.Author] != f.c.ID() {
		t.Fatalf("unexpected report: %+v", r)
	}
	f.p.Root = r.Root
	f.p.Heads = nil
	r2, err := invoke(t, f.p, []decision.Node{f.a, f.b, f.c}, "")
	if err != nil || r2.Root != r.Root {
		t.Fatal("reordered graph changed root", err)
	}
	f.p.Root = nex.Hash("different")
	if _, err := invoke(t, f.p, nodes, ""); err == nil {
		t.Fatal("accepted wrong root")
	}
	f.p.Root = ""
	f.p.Heads = map[string]string{f.a.Record.Author: f.a.ID()}
	if _, err := invoke(t, f.p, nodes, ""); err == nil {
		t.Fatal("accepted wrong heads")
	}
}

func TestConflicts(t *testing.T) {
	f := sample(t)
	swapped := f.a
	swapped.Record.Author = f.b.Record.Author
	other := f.sign(t, 0, "other", "fork", f.a.ID())
	for _, tc := range []struct {
		name  string
		nodes []decision.Node
		want  error
	}{
		{"missing previous", []decision.Node{f.c}, decision.ErrMissing},
		{"missing cross-scope parent", []decision.Node{f.a, f.c}, decision.ErrMissing},
		{"wrong author", []decision.Node{swapped}, decision.ErrInvalid},
		{"conflicting successors", []decision.Node{f.b, f.c, other, f.a}, decision.ErrFork},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := invoke(t, f.p, tc.nodes, "")
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	untrusted := f.p
	untrusted.Authors = f.p.Authors[1:]
	if _, err := invoke(t, untrusted, []decision.Node{f.a}, ""); !errors.Is(err, decision.ErrInvalid) {
		t.Fatal("untrusted signer accepted", err)
	}
}

func TestStrictWire(t *testing.T) {
	for _, s := range []string{
		`{"ledger":"unknown","ledger":"test"}`,
		`{"ledger":"unknown","Ledger":"test"}`,
		`{"heads":null}`, `{"ledger":"a"}{}`, `{"unknown":"test"}`, `null`,
	} {
		var p pins
		if decode(strings.NewReader(s), 200, &p) == nil {
			t.Fatal("ambiguous pin was accepted")
		}
	}
	var nodes []decision.Node
	if decode(strings.NewReader("[]"), 1, &nodes) == nil {
		t.Fatal("byte limit")
	}
}

func replica(t *testing.T) string {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("read only")
	}
	return filepath.Join(t.TempDir(), "replica.json")
}

func TestReplica(t *testing.T) {
	path := replica(t)
	f := sample(t)
	if _, err := invoke(t, f.p, []decision.Node{f.a}, path); err != nil {
		t.Fatal(err)
	}
	r, err := invoke(t, f.p, []decision.Node{f.c, f.b}, path)
	if err != nil || r.Added != 2 || r.Nodes != 3 {
		t.Fatal("incremental import", err)
	}
	previous, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("replica must be private", err)
	}
	if !bytes.Equal(bytes.TrimSpace(previous), wire(t, []decision.Node{f.a, f.b, f.c})) {
		t.Fatal("bad export order")
	}
	r2, err := invoke(t, f.p, []decision.Node{f.a, f.b}, path)
	if err != nil || r2.Added != 0 || r.Root != r2.Root {
		t.Fatal("replay changed frontier", err)
	}
	fork := f.sign(t, 0, "other", "fork", f.a.ID())
	if _, err := invoke(t, f.p, []decision.Node{fork}, path); !errors.Is(err, decision.ErrFork) {
		t.Fatal("accepted conflicting fork", err)
	}
	f.p.Heads = r.Heads
	if _, err := invoke(t, f.p, []decision.Node{f.sign(t, 1, "new", "later", f.b.ID())}, path); err == nil {
		t.Fatal("accepted unexpected heads")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(previous, after) {
		t.Fatal("failed merge changed snapshot")
	}
}

func TestConcurrentReplicaWriters(t *testing.T) {
	path := replica(t)
	f := sample(t)
	if _, err := verify(f.p, path, []decision.Node{f.a}); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, n := range []decision.Node{f.b, f.sign(t, 2, "third", "reply", "", f.a.ID())} {
		go func() { _, err := verify(f.p, path, []decision.Node{n}); results <- err }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	r, err := invoke(t, f.p, []decision.Node{}, path)
	if err != nil || r.Nodes != 3 || r.Added != 0 {
		t.Fatal("lost an append", err)
	}
}
