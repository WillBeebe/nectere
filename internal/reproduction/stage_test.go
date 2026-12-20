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

func TestStageProofResumeAndTamper(t *testing.T) {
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
	req, err := specwitness.Issue(pair, inputs, a, now)
	if err != nil {
		t.Fatal(err)
	}
	p := Policy{Pair: pair, Inputs: inputs, Request: req, OwnerID: ap.ID(), WitnessID: bp.ID()}
	job, err := specwitness.Open(pair, inputs, req, now)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	owner, witness := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	for _, path := range []string{owner, witness} {
		if err := os.WriteFile(path, []byte("matching"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	aReply, err := job.Respond(specwitness.Owner, a, owner, now)
	if err != nil {
		t.Fatal(err)
	}
	bReply, err := job.Respond(specwitness.Witness, b, witness, now)
	if err != nil {
		t.Fatal(err)
	}
	evidence := Evidence{Owner: &aReply, Witness: &bReply}
	ctx := context.Background()
	staging := filepath.Join(dir, "stage")
	initial, err := Stage(ctx, staging, p, nil, "", "", now, portus.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckPolicy(staging, initial.ReproductionSHA256, now); err != nil {
		t.Fatal(err)
	}
	if _, err := Proof(staging, initial.ReproductionSHA256, now); err == nil {
		t.Fatal("proof without evidence")
	}
	unavailableDir := filepath.Join(dir, "unavailable")
	unavailable, err := Stage(ctx, unavailableDir, p, &Evidence{Owner: &aReply}, owner, "", now, portus.Options{})
	if !errors.Is(err, ErrNotReproduced) || unavailable.Result.Verdict != "unavailable" {
		t.Fatalf("unavailable: %+v %v", unavailable, err)
	}
	if _, err := Proof(unavailableDir, unavailable.ReproductionSHA256, now); err == nil {
		t.Fatal("unavailable proof accepted")
	}
	if _, err := Stage(ctx, unavailableDir, p, &evidence, owner, witness, now, portus.Options{}); err != nil {
		t.Fatalf("witness recovery: %v", err)
	}
	if err := os.WriteFile(witness, []byte("different"), 0600); err != nil {
		t.Fatal(err)
	}
	differentReply, err := job.Respond(specwitness.Witness, b, witness, now)
	if err != nil {
		t.Fatal(err)
	}
	mismatchDir := filepath.Join(dir, "mismatch")
	mismatch, err := Stage(ctx, mismatchDir, p, &Evidence{Owner: &aReply, Witness: &differentReply}, owner, witness, now, portus.Options{})
	if !errors.Is(err, ErrNotReproduced) || mismatch.Result.Verdict != "signed_mismatch" {
		t.Fatalf("mismatch: %+v %v", mismatch, err)
	}
	if _, err := Proof(mismatchDir, mismatch.ReproductionSHA256, now); err == nil {
		t.Fatal("mismatch proof accepted")
	}
	if err := os.WriteFile(witness, []byte("matching"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = Stage(ctx, staging, p, &evidence, owner, witness, now, portus.Options{MaxBytes: 3})
	if !errors.Is(err, portus.ErrInterrupted) {
		t.Fatalf("interrupt: %v", err)
	}
	result, err := Stage(ctx, staging, p, &evidence, owner, witness, now, portus.Options{})
	if err != nil || result.Result.Verdict != "reproduced" {
		t.Fatalf("stage: %+v %v", result, err)
	}
	if _, err := Stage(ctx, staging, p, &evidence, owner, witness, now, portus.Options{}); err != nil {
		t.Fatalf("retry: %v", err)
	}
	proof, err := Proof(staging, initial.ReproductionSHA256, now)
	if err != nil {
		t.Fatal(err)
	}
	proof2, err := Proof(staging, initial.ReproductionSHA256, now.Add(time.Second))
	if err != nil || !bytes.Equal(proof, proof2) {
		t.Fatalf("unstable proof %v", err)
	}
	if _, err := Proof(staging, initial.ReproductionSHA256, now.Add(specwitness.Lifetime)); err == nil {
		t.Fatal("expired proof")
	}
	staged := filepath.Join(staging, initial.ReproductionSHA256)
	if err := os.WriteFile(filepath.Join(staged, "owner"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Proof(staging, initial.ReproductionSHA256, now); err == nil {
		t.Fatal("tampered artifact proof")
	}
	if err := os.WriteFile(filepath.Join(staged, "policy.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPolicy(staging, initial.ReproductionSHA256, now); err == nil {
		t.Fatal("tampered policy")
	}
}
