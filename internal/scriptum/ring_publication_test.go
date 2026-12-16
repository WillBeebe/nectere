package scriptum

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/internal/scriptum/ring"
	"github.com/WillBeebe/nectere/internal/scriptum/ringtest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func publicationClaim(t *testing.T) *ringtest.Claim {
	t.Helper()
	c, err := ringtest.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestRingApprovalRequiresExactPins(t *testing.T) {
	c := publicationClaim(t)
	h, pin, err := c.Accept("patch", "evidence")
	if err != nil {
		t.Fatal(err)
	}
	owner, witness := draftPublic(t, c.Integrator), draftPublic(t, c.Witness)
	other := draftPublic(t, draftKey(t))
	alias := nex.Public{Signing: witness.Signing, Encryption: other.Encryption}
	sub := Submission{Patch: "patch", Evidence: "evidence"}
	check := func(generation uint64, writers []nex.Public, reviewer nex.Public, bodies Submission) error {
		p := plan{TaskID: c.TaskID, Generation: generation, Writers: writers}
		return verifyApproval(p, reviewer.ID(), bodies, h, pin)
	}
	writers := []nex.Public{owner, other}
	if err := check(c.Generation, writers, witness, sub); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"generation":       check(c.Generation+1, writers, witness, sub),
		"integrator":       check(c.Generation, []nex.Public{other, owner}, witness, sub),
		"wrong witness":    check(c.Generation, writers, draftPublic(t, draftKey(t)), sub),
		"self review":      check(c.Generation, []nex.Public{owner, witness}, witness, sub),
		"same signing key": check(c.Generation, []nex.Public{owner, alias}, witness, sub),
		"other patch":      check(c.Generation, writers, witness, Submission{Patch: "other", Evidence: sub.Evidence}),
		"other evidence":   check(c.Generation, writers, witness, Submission{Patch: sub.Patch, Evidence: "other"}),
	} {
		if err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestPrepareRingPublication(t *testing.T) {
	const base, want = "red blue\n", "green gold\n"
	c := publicationClaim(t)
	keys := []nex.Identity{c.Integrator, draftKey(t)}
	p := RingPlan{
		Nonce: "publication", Path: "colors", Base: digest(base), TaskID: c.TaskID, Generation: c.Generation,
		Writers: []nex.Public{draftPublic(t, keys[0]), draftPublic(t, keys[1])}, Witness: draftPublic(t, c.Witness),
	}
	hosts := []nex.Identity{draftKey(t), draftKey(t), draftKey(t)}
	for i, domain := range []string{"a", "b", "c"} {
		p.Hosts = append(p.Hosts, ring.Host{Key: draftPublic(t, hosts[i]), Domain: domain})
	}
	d, err := NewRingDraft(p, base)
	if err != nil {
		t.Fatal(err)
	}
	stores := make(map[string]*ring.Store)
	for i, host := range p.Hosts {
		stores[host.Key.ID()], err = ring.NewStore(d.Placement(), hosts[i], d.Session(), d.Verify)
		if err != nil {
			t.Fatal(err)
		}
	}
	var records []ring.Record
	for i, edit := range []Edit{
		{Revision: d.Session(), Before: "red", After: "green", Reason: "change first"},
		{Revision: d.Session(), Offset: 4, Before: "blue", After: "gold", Reason: "change second"},
	} {
		record, err := d.Sign(keys[i], edit)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	sender := p.Hosts[0].Key.ID()
	entries, err := stores[sender].Replicate(t.Context(), records, func(_ context.Context, peer string, raw []byte) ([]byte, error) {
		return stores[peer].Handle(sender, raw)
	})
	if err != nil {
		t.Fatal(err)
	}
	view, err := d.Review(entries)
	if err != nil || view.Text != want {
		t.Fatalf("reviewed %q: %v", view.Text, err)
	}
	seals := make(map[string][]byte)
	for i, key := range keys {
		seals[p.Writers[i].ID()], err = d.Confirm(key, view.Revision)
		if err != nil {
			t.Fatal(err)
		}
	}
	sub, err := d.Seal(entries, seals)
	if err != nil {
		t.Fatal(err)
	}
	h, pin, err := c.Accept(sub.Patch, sub.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareRing(p, base, view.Revision, sub, h, nex.Hash("other result")); err == nil {
		t.Fatal("accepted an unpinned result")
	}
	other := p
	other.Path = "elsewhere"
	if _, err := PrepareRing(other, base, view.Revision, sub, h, pin); err == nil {
		t.Fatal("accepted another plan")
	}
	pub, err := PrepareRing(p, base, view.Revision, sub, h, pin)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, p.Path), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("changed")
	if err := pub.Materialize(root); err == nil {
		t.Fatal("replaced a stale base")
	}
	write(base)
	if err := pub.Materialize(root); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadBase(root, p.Path); err != nil || got != want {
		t.Fatalf("published %q: %v", got, err)
	}
	write(base)
	if err := pub.Materialize(root); err == nil {
		t.Fatal("reused the same publication after restoring the base")
	}
}
