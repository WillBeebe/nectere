package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func TestTrainTargetedCogitosZeroExternalOrSQLiteDeps(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "main.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse main.go: %v", err)
	}
	for _, imp := range f.Imports {
		p := strings.Trim(imp.Path.Value, `"`)
		if strings.Contains(p, "sqlite") || p == "unsafe" || p == "C" || strings.HasPrefix(p, "net/") {
			t.Fatalf("CLI main.go must not import %q", p)
		}
		if strings.Contains(p, ".") && !strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2/internal/cogitamus/") {
			t.Fatalf("CLI main.go must not depend on external/non-cogitamus package %q", p)
		}
	}
}

func TestTrainTargetedCogitosVerifyDefaultArtifact(t *testing.T) {
	var stdout bytes.Buffer
	if err := run([]string{"--verify"}, defaultArtifactPath(), &stdout); err != nil {
		t.Fatalf("default --verify failed: %v\nstdout=%s", err, stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{"verified ", "rework_v2:", "critic_panel:", "starter_duration:", "ops_retries_excluded="} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestTrainTargetedCogitosWriteAndBitForBitVerifyRoundTrip(t *testing.T) {
	tmp := t.TempDir()
	artPath := filepath.Join(tmp, "targeted_cogitos_v1.json")

	var outA, outB bytes.Buffer
	if err := run([]string{"--out", artPath}, artPath, &outA); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	if err := run([]string{"--verify", "--target", artPath}, artPath, &outB); err != nil {
		t.Fatalf("verify after write failed: %v", err)
	}

	raw, err := os.ReadFile(artPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", artPath, err)
	}
	if !bytes.Equal(raw, training.EmbeddedArtifactJSON()) {
		t.Fatalf("temp write (%d bytes) differs bit-for-bit from embedded artifact (%d bytes)", len(raw), len(training.EmbeddedArtifactJSON()))
	}

	// Corrupt 1 bit and verify --verify fails closed WITHOUT modifying artPath.
	corrupted := slicesCopy(raw)
	corrupted[len(corrupted)-3] ^= 0x01
	if err := os.WriteFile(artPath, corrupted, 0o644); err != nil {
		t.Fatalf("write corrupted: %v", err)
	}
	if err := run([]string{"--verify", "--target", artPath}, artPath, &bytes.Buffer{}); err == nil {
		t.Fatal("--verify unexpectedly passed on 1-bit corrupted artifact")
	}
	afterCorrupt, err := os.ReadFile(artPath)
	if err != nil || !bytes.Equal(afterCorrupt, corrupted) {
		t.Fatalf("--verify mutated target artifact file")
	}

	// Missing --target must fail explicitly.
	if err := run([]string{"--verify", "--target", filepath.Join(tmp, "nonexistent.json")}, artPath, &bytes.Buffer{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing target got err=%v, want os.ErrNotExist", err)
	}
}

func TestTrainTargetedCogitosVerifyFlagDisciplineAndExternalDataset(t *testing.T) {
	tmp := t.TempDir()
	ds := training.BuildCleanSyntheticReworkDataset(training.DefaultBootstrapSeed)
	cleanPath := filepath.Join(tmp, "clean_ds.json")
	rawClean, err := json.Marshal(ds)
	if err != nil {
		t.Fatalf("marshal clean dataset: %v", err)
	}
	if err := os.WriteFile(cleanPath, rawClean, 0o644); err != nil {
		t.Fatalf("write clean dataset: %v", err)
	}

	// 1. --out MUST be rejected whenever --verify is set (without writing anything).
	forbiddenOut := filepath.Join(tmp, "forbidden_out.json")
	if err := run([]string{"--verify", "--out", forbiddenOut}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error for --verify + --out")
	}
	if _, statErr := os.Stat(forbiddenOut); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("--verify + --out unexpectedly created %s", forbiddenOut)
	}
	if err := run([]string{"--dataset", cleanPath, "--verify", "--target", filepath.Join(tmp, "missing.json"), "--out", forbiddenOut}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error for --dataset + --verify + --out")
	}
	if _, statErr := os.Stat(forbiddenOut); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("--dataset + --verify + --out unexpectedly created %s", forbiddenOut)
	}

	// 2. --target without --verify must be rejected.
	if err := run([]string{"--target", filepath.Join(tmp, "eval.json")}, filepath.Join(tmp, "unused_default.json"), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error when --target is passed without --verify")
	}

	// 3. --dataset + --verify without --target must be rejected.
	if err := run([]string{"--dataset", cleanPath, "--verify"}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error for --dataset + --verify without --target")
	}

	// 4. --dataset + --verify with nonexistent --target MUST fail (regression for gen-1 finding).
	missingTarget := filepath.Join(tmp, "nonexistent.json")
	if err := run([]string{"--dataset", cleanPath, "--verify", "--target", missingTarget}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("--dataset + --verify + nonexistent target got err=%v, want os.ErrNotExist", err)
	}

	// 5. Write clean external evaluation JSON, then verify it bit-for-bit without mutating output.
	evalPath := filepath.Join(tmp, "external_eval.json")
	var writeBuf bytes.Buffer
	if err := run([]string{"--dataset", cleanPath, "--bootstrap-resamples", "500", "--out", evalPath, "--json"}, defaultArtifactPath(), &writeBuf); err != nil {
		t.Fatalf("external dataset write failed: %v", err)
	}
	var eval training.ExternalEvaluation
	if err := json.Unmarshal(writeBuf.Bytes(), &eval); err != nil {
		t.Fatalf("unmarshal external eval JSON: %v", err)
	}
	if eval.Stats.GradedTasks != len(ds.Records) || eval.BaselineBootstrap.LogLoss.Resamples != 500 {
		t.Fatalf("unexpected external evaluation output: %+v", eval)
	}
	writtenBytes, err := os.ReadFile(evalPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", evalPath, err)
	}

	var verifyBuf bytes.Buffer
	if err := run([]string{"--dataset", cleanPath, "--bootstrap-resamples", "500", "--verify", "--target", evalPath}, defaultArtifactPath(), &verifyBuf); err != nil {
		t.Fatalf("--dataset + --verify against written target failed: %v", err)
	}
	if !strings.Contains(verifyBuf.String(), "verified_external") {
		t.Fatalf("expected verified_external summary, got %s", verifyBuf.String())
	}
	afterVerifyBytes, err := os.ReadFile(evalPath)
	if err != nil || !bytes.Equal(writtenBytes, afterVerifyBytes) {
		t.Fatal("verification altered existing external evaluation file")
	}

	// Mutate 1 byte of evalPath -> --verify must fail AND leave file untouched.
	tampered := slicesCopy(writtenBytes)
	tampered[len(tampered)-2] ^= 0x01
	if err := os.WriteFile(evalPath, tampered, 0o644); err != nil {
		t.Fatalf("write tampered evalPath: %v", err)
	}
	if err := run([]string{"--dataset", cleanPath, "--bootstrap-resamples", "500", "--verify", "--target", evalPath}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected bit-for-bit verification failure on tampered external target")
	}
	afterTamperCheck, err := os.ReadFile(evalPath)
	if err != nil || !bytes.Equal(tampered, afterTamperCheck) {
		t.Fatal("failed --verify modified tampered external file")
	}

	// 6. Inject hindsight keep->escalate label into external dataset and verify rejection.
	badDS := ds
	badDS.Records = append([]training.ExposureRecord(nil), ds.Records...)
	badRec := badDS.Records[0].Clone()
	badRec.Proposal.ProposedAction = "keep"
	badRec.Arbitration.ArbitratedAction = "keep"
	badRec.Exposure.AppliedAction = "keep"
	badRec.Outcome.TargetActionClaim = "escalate"
	badDS.Records[0] = badRec

	badPath := filepath.Join(tmp, "bad_hindsight_ds.json")
	rawBad, err := json.Marshal(badDS)
	if err != nil {
		t.Fatalf("marshal bad dataset: %v", err)
	}
	if err := os.WriteFile(badPath, rawBad, 0o644); err != nil {
		t.Fatalf("write bad dataset: %v", err)
	}
	err = run([]string{"--dataset", badPath}, defaultArtifactPath(), &bytes.Buffer{})
	if !errors.Is(err, training.ErrHindsightSelfCredit) {
		t.Fatalf("expected ErrHindsightSelfCredit on tainted dataset, got %v", err)
	}
}

func slicesCopy(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
