package wire

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

func TestTransfer(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	q, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"atlas", "lumen"} {
		if p.minds[name].pub.ID() != q.minds[name].pub.ID() {
			t.Fatalf("%s changed identity after restart", name)
		}
	}
	if p.minds["atlas"].pub.ID() == p.minds["lumen"].pub.ID() {
		t.Fatal("shared identity")
	}
	roots := map[string]bool{}
	for _, payload := range [][]byte{
		{0}, {0, 0}, []byte("🔑 → sac bleu"), bytes.Repeat([]byte{255}, maxPayload),
	} {
		for _, pair := range [][2]string{{"atlas", "lumen"}, {"lumen", "atlas"}, {"atlas", "lumen"}} {
			from, to := pair[0], pair[1]
			r, err := p.Exchange(from, to, payload)
			if err != nil {
				t.Fatal(err)
			}
			if r.From != from || r.To != to || r.Words != 1+(len(payload)+1)/2 ||
				r.Root == "" || roots[r.Root] {
				t.Fatal("invalid or repeated receipt", r)
			}
			roots[r.Root] = true
		}
	}
}

func TestWireFormat(t *testing.T) {
	raw := []byte{0x12, 0x34, 0xff}
	want := []uint16{3, 0x1234, 0xff00}
	if !slices.Equal(pack(raw), want) || !matches(want, raw) {
		t.Fatal("wire order or odd-byte padding changed")
	}
	for _, bad := range [][]uint16{
		nil, {3, 0x1234}, {3, 0x1234, 0xff01}, {4, 0x1234, 0xff00}, {3, 0x1235, 0xff00},
	} {
		if matches(bad, raw) {
			t.Fatal("accepted mismatched memory")
		}
	}
}

func TestRejectInvalidTransfers(t *testing.T) {
	p, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		from, to string
		data     []byte
	}{
		{"atlas", "lumen", nil}, {"lumen", "atlas", make([]byte, maxPayload+1)},
		{"atlas", "atlas", []byte("same")}, {"atlas", "unknown", []byte("unlisted")},
		{"unknown", "atlas", []byte("unlisted")},
	} {
		if r, err := p.Exchange(tc.from, tc.to, tc.data); err == nil || r != (Receipt{}) {
			t.Fatal("accepted invalid request")
		}
	}
	// Inconsistent sender configuration must fail before producing a receipt.
	p.minds["atlas"] = peer{key: p.minds["lumen"].key, pub: p.minds["atlas"].pub}
	if r, err := p.Exchange("atlas", "lumen", []byte("lesson")); err == nil || r != (Receipt{}) {
		t.Fatal("accepted a signer inconsistent with its pinned identity")
	}
}

func TestRejectDamagedStorage(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "peers", "identities.json")
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err == nil {
		t.Fatal("accepted readable key file")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	duplicate, err := json.Marshal(identities{p.minds["atlas"].key, p.minds["atlas"].key})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{duplicate, []byte("{"), []byte("{}")} {
		if err := os.WriteFile(path, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); err == nil {
			t.Fatal("accepted damaged identities")
		}
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, bad) {
			t.Fatal("replaced damaged key file")
		}
	}
}

func TestConcurrentOpen(t *testing.T) {
	dir := t.TempDir()
	ids := make([][2]string, 8)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			p, err := Open(dir)
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = [2]string{p.minds["atlas"].pub.ID(), p.minds["lumen"].pub.ID()}
		})
	}
	wg.Wait()
	for _, pair := range ids {
		if pair != ids[0] {
			t.Fatal("concurrent startup split the pair")
		}
	}
}
