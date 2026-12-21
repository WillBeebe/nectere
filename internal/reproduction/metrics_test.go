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

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	specwitness "github.com/WillBeebe/speculum/witness"
)

func TestTestisUsage(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "0")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "0")
	t.Setenv("NECTERE_USAGE_DIR", "")
	before := telemetry.Default().Snapshot().Usage
	checkUsage := func(wantOK, wantError uint64) {
		t.Helper()
		after := telemetry.Default().Snapshot().Usage
		ok := after["testis_ok"] - before["testis_ok"]
		failed := after["testis_error"] - before["testis_error"]
		if ok != wantOK || failed != wantError {
			t.Fatalf("Testis usage delta = (%d, %d), want (%d, %d)", ok, failed, wantOK, wantError)
		}
	}
	newIdentity := func() (nex.Identity, nex.Public) {
		t.Helper()
		id, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := id.Public()
		if err != nil {
			t.Fatal(err)
		}
		return id, pub
	}
	ownerID, ownerPub := newIdentity()
	witnessID, witnessPub := newIdentity()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pair := specwitness.Pair{Schema: "tessera/pair/v1", Owner: ownerPub, Witness: witnessPub}
	inputs := specwitness.Inputs{Source: strings.Repeat("a", 64), Recipe: strings.Repeat("b", 64)}
	request, err := specwitness.Issue(pair, inputs, ownerID, now)
	if err != nil {
		t.Fatal(err)
	}
	policy := Policy{Pair: pair, Inputs: inputs, Request: request, OwnerID: ownerPub.ID(), WitnessID: witnessPub.ID()}
	job, err := specwitness.Open(pair, inputs, request, now)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	owner, witness := filepath.Join(dir, "owner"), filepath.Join(dir, "witness")
	artifact := []byte("matching output")
	for _, path := range []string{owner, witness} {
		if err := os.WriteFile(path, artifact, 0600); err != nil {
			t.Fatal(err)
		}
	}
	ownerReply, err := job.Respond(specwitness.Owner, ownerID, owner, now)
	if err != nil {
		t.Fatal(err)
	}
	witnessReply, err := job.Respond(specwitness.Witness, witnessID, witness, now)
	if err != nil {
		t.Fatal(err)
	}
	evidence := Evidence{Owner: &ownerReply, Witness: &witnessReply}
	if result, err := Verify(policy, evidence, owner, witness, now); err != nil || result.Verdict != "reproduced" {
		t.Fatalf("reproduce: %+v, %v", result, err)
	}
	checkUsage(1, 0)
	missing := Evidence{Owner: &ownerReply}
	if result, err := Verify(policy, missing, owner, "", now); err != nil || result.Verdict != "unavailable" {
		t.Fatalf("missing witness: %+v, %v", result, err)
	}
	checkUsage(1, 1)

	ctx := context.Background()
	staging := filepath.Join(dir, "stage")
	initial, err := Stage(ctx, staging, policy, nil, "", "", now, portus.Options{})
	if err != nil {
		t.Fatal(err)
	}
	checkUsage(1, 1)
	if _, err := Proof(staging, initial.ReproductionSHA256, now); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("proof without staged evidence: %v", err)
	}
	checkUsage(1, 2)
	if _, err := Stage(ctx, staging, policy, &missing, owner, "", now, portus.Options{}); !errors.Is(err, ErrNotReproduced) {
		t.Fatalf("stage without witness: %v", err)
	}
	checkUsage(1, 3)
	if _, err := Stage(ctx, staging, policy, &evidence, owner, witness, now.Add(specwitness.Lifetime), portus.Options{}); err == nil {
		t.Fatal("staged evidence for an expired request")
	}
	checkUsage(1, 4)
	stage, err := Stage(ctx, staging, policy, &evidence, owner, witness, now, portus.Options{})
	if err != nil || stage.Result == nil || stage.Result.Verdict != "reproduced" {
		t.Fatalf("stage: %+v, %v", stage, err)
	}
	checkUsage(2, 4)
	if proof, err := Proof(staging, stage.ReproductionSHA256, now); err != nil || len(proof) == 0 {
		t.Fatalf("proof length = %d, error = %v", len(proof), err)
	}
	checkUsage(3, 4)
	if err := os.WriteFile(filepath.Join(staging, stage.ReproductionSHA256, "owner"), []byte("tampered output"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Proof(staging, stage.ReproductionSHA256, now); err == nil {
		t.Fatal("proof accepted altered staged output")
	}
	checkUsage(3, 5)

	dest := filepath.Join(dir, "delivery")
	if _, err := Deliver(ctx, policy, &ownerReply, bytes.NewReader(artifact), dest, now, portus.Options{}); err == nil {
		t.Fatal("owner reply accepted for witness delivery")
	}
	checkUsage(3, 6)
	if _, err := Deliver(ctx, policy, &witnessReply, bytes.NewReader(artifact), dest, now, portus.Options{MaxBytes: 1}); !errors.Is(err, portus.ErrInterrupted) {
		t.Fatalf("authenticated delivery interruption: %v", err)
	}
	checkUsage(4, 6)
}
