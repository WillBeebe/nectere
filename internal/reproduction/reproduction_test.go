package reproduction

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	specwitness "github.com/WillBeebe/speculum/witness"
)

func must[T any](t *testing.T, v T, err error) T {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVerificationAndDelivery(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	a, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	b, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ap, err := a.Public()
	if err != nil {
		t.Fatal(err)
	}
	bp, err := b.Public()
	if err != nil {
		t.Fatal(err)
	}
	pair := specwitness.Pair{Schema: "tessera/pair/v1", Owner: ap, Witness: bp}
	inputs := specwitness.Inputs{Source: strings.Repeat("a", 64), Recipe: strings.Repeat("b", 64)}
	request, err := specwitness.Issue(pair, inputs, a, now)
	if err != nil {
		t.Fatal(err)
	}
	p := Policy{Pair: pair, Inputs: inputs, Request: request, OwnerID: ap.ID(), WitnessID: bp.ID()}
	job, err := specwitness.Open(pair, inputs, request, now)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	owner, witness := filepath.Join(dir, "owner"), filepath.Join(dir, "witness")
	write := func(path, s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(owner, "identical")
	write(witness, "identical")
	ra, err := job.Respond(specwitness.Owner, a, owner, now)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := job.Respond(specwitness.Witness, b, witness, now)
	if err != nil {
		t.Fatal(err)
	}
	e := Evidence{Owner: &ra, Witness: &rb}
	if err := ValidatePolicy(p, now); err != nil {
		t.Fatal(err)
	}
	if r, err := Verify(p, e, owner, witness, now); err != nil || r.Verdict != "reproduced" {
		t.Fatalf("match: %+v %v", r, err)
	}
	if r, err := Verify(p, Evidence{Owner: &ra}, owner, "", now); err != nil || r.Verdict != "unavailable" {
		t.Fatalf("missing: %+v %v", r, err)
	}
	bad := rb
	bad.Payload.ArtifactSHA256 = strings.Repeat("0", 64)
	if r, err := Verify(p, Evidence{Owner: &ra, Witness: &bad}, owner, witness, now); err == nil || r.Verdict != "unverifiable" {
		t.Fatalf("bad reply: %+v %v", r, err)
	}
	if _, err := Verify(p, e, owner, owner, now); err == nil {
		t.Fatal("accepted same file")
	}
	write(witness, "different")
	if _, err := Verify(p, e, owner, witness, now); err == nil {
		t.Fatal("accepted altered artifact")
	}
	rb, err = job.Respond(specwitness.Witness, b, witness, now)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := Verify(p, Evidence{Owner: &ra, Witness: &rb}, owner, witness, now); err != nil || r.Verdict != "signed_mismatch" || r.FirstDifference == nil {
		t.Fatalf("mismatch: %+v %v", r, err)
	}
	if err := ValidatePolicy(p, now.Add(specwitness.Lifetime)); err == nil {
		t.Fatal("accepted expired request")
	}
	if err := ValidatePolicy(p, now.Add(-time.Nanosecond)); err == nil {
		t.Fatal("accepted future request")
	}
	wrong := p
	wrong.WitnessID = ap.ID()
	if err := ValidatePolicy(wrong, now); err == nil {
		t.Fatal("accepted changed identity pin")
	}
	wrong = p
	wrong.Inputs.Recipe = strings.Repeat("c", 64)
	if err := ValidatePolicy(wrong, now); err == nil {
		t.Fatal("accepted changed recipe pin")
	}
	replay, err := specwitness.Issue(pair, inputs, a, now)
	if err != nil {
		t.Fatal(err)
	}
	wrong = p
	wrong.Request = replay
	if _, err := Verify(wrong, Evidence{Owner: &ra, Witness: &rb}, owner, witness, now); err == nil {
		t.Fatal("accepted replay")
	}

	dest := filepath.Join(dir, "delivered")
	src := bytes.NewReader([]byte("different"))
	if _, err := Deliver(context.Background(), p, &bad, src, dest, now, portus.Options{}); err == nil {
		t.Fatal("accepted bad delivery reply")
	}
	if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bad reply published: %v", err)
	}
	if _, err := Deliver(context.Background(), p, &rb, src, dest, now, portus.Options{MaxBytes: 3}); !errors.Is(err, portus.ErrInterrupted) {
		t.Fatalf("interrupt: %v", err)
	}
	r, err := Deliver(context.Background(), p, &rb, src, dest, now, portus.Options{})
	if err != nil || r.ResumedBytes != 3 {
		t.Fatalf("resume: %+v %v", r, err)
	}
	if got, err := os.ReadFile(dest); err != nil || string(got) != "different" {
		t.Fatalf("delivery: %q %v", got, err)
	}
	if r2, err := Deliver(context.Background(), p, &rb, src, dest, now, portus.Options{}); err != nil || !r2.AlreadyPublished {
		t.Fatalf("idempotent existing destination: %+v %v", r2, err)
	}
	conflictDest := filepath.Join(dir, "existing-conflict")
	if err := os.WriteFile(conflictDest, []byte("keep-existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Deliver(context.Background(), p, &rb, src, conflictDest, now, portus.Options{}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("conflicting existing destination: %v", err)
	}
	if _, err := Deliver(context.Background(), p, &rb, bytes.NewReader([]byte("corrupted")), filepath.Join(dir, "bad"), now, portus.Options{}); !errors.Is(err, portus.ErrIntegrity) {
		t.Fatalf("corrupt transfer: %v", err)
	}
	if _, err := Deliver(context.Background(), p, &rb, src, filepath.Join(dir, "late"), now.Add(specwitness.Lifetime), portus.Options{}); err == nil {
		t.Fatal("accepted expired delivery")
	}
	if _, err := Deliver(context.Background(), wrong, &rb, src, filepath.Join(dir, "replay"), now, portus.Options{}); err == nil {
		t.Fatal("accepted replayed delivery")
	}
}
