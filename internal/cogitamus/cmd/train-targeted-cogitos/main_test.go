package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func TestTrainTargetedCogitosZeroExternalOrSQLiteDeps(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir(.): %v", err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		checked++
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "sqlite") || p == "database/sql" || p == "unsafe" || p == "C" || strings.HasPrefix(p, "net/") {
				t.Fatalf("CLI %s must not import %q", name, p)
			}
			if strings.Contains(p, ".") && !strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2/internal/cogitamus/") {
				t.Fatalf("CLI %s must not depend on external/non-cogitamus package %q", name, p)
			}
		}
	}
	if checked < 2 {
		t.Fatalf("expected >= 2 non-test Go files checked, got %d", checked)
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

func TestTrainTargetedCogitosKeygenSecurityAndSnippet(t *testing.T) {
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "keys", "cogito.key")

	var out bytes.Buffer
	if err := run([]string{"--keygen", keyPath, "--key-id", "ops-team-1"}, defaultArtifactPath(), &out); err != nil {
		t.Fatalf("--keygen failed: %v", err)
	}

	info, err := os.Lstat(keyPath)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", keyPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("keyfile %s must not be a symlink", keyPath)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("keyfile permissions=%#o, want 0600", perm)
	}

	rawKey, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", keyPath, err)
	}
	var kf keyFilePayload
	if err := json.Unmarshal(rawKey, &kf); err != nil {
		t.Fatalf("unmarshal keyfile: %v", err)
	}
	if kf.SchemaVersion != keyFileSchemaVersion || kf.KeyID != "ops-team-1" || kf.PrivateKeySeedHex == "" || kf.PrivateKeyHex == "" {
		t.Fatalf("unexpected keyfile payload: schema=%q key_id=%q", kf.SchemaVersion, kf.KeyID)
	}

	stdout := out.String()
	// Private key material MUST NEVER be printed to stdout.
	if strings.Contains(stdout, kf.PrivateKeySeedHex) || strings.Contains(stdout, kf.PrivateKeyHex) {
		t.Fatal("--keygen leaked private key material to stdout")
	}
	for _, want := range []string{
		"key_id: ops-team-1",
		"public_key_hex: " + kf.PublicKeyHex,
		`"cogito_trust_pubkey_hex"`,
		`"cogito_trust_key_id"`,
		`NECTERE_COGITO_TRUST_PUBKEY`,
		`NECTERE_COGITO_TRUST_KEY_ID`,
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("--keygen output missing %q:\n%s", want, stdout)
		}
	}

	// Refuse overwrite without --force.
	if err := run([]string{"--keygen", keyPath, "--key-id", "ops-team-2"}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist without --force, got %v", err)
	}
	afterRefuse, err := os.ReadFile(keyPath)
	if err != nil || !bytes.Equal(rawKey, afterRefuse) {
		t.Fatal("failed overwrite modified existing keyfile")
	}

	// Allow overwrite with --force and verify --json output never leaks private key.
	var jsonOut bytes.Buffer
	if err := run([]string{"--keygen", keyPath, "--key-id", "ops-team-2", "--force", "--json"}, defaultArtifactPath(), &jsonOut); err != nil {
		t.Fatalf("--keygen --force --json failed: %v", err)
	}
	var rotated keyFilePayload
	rotatedRaw, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatalf("ReadFile rotated key: %v", err)
	}
	if err := json.Unmarshal(rotatedRaw, &rotated); err != nil {
		t.Fatalf("unmarshal rotated key: %v", err)
	}
	if rotated.PublicKeyHex == kf.PublicKeyHex || rotated.KeyID != "ops-team-2" {
		t.Fatalf("expected rotated keypair with key_id=ops-team-2")
	}
	if strings.Contains(jsonOut.String(), rotated.PrivateKeySeedHex) || strings.Contains(jsonOut.String(), rotated.PrivateKeyHex) {
		t.Fatal("--keygen --json leaked private key material")
	}
	var krep keygenReport
	if err := json.Unmarshal(jsonOut.Bytes(), &krep); err != nil {
		t.Fatalf("unmarshal keygenReport JSON: %v", err)
	}
	if krep.PublicKeyHex != rotated.PublicKeyHex || krep.KeyID != "ops-team-2" {
		t.Fatalf("unexpected keygenReport: %+v", krep)
	}

	// Refuse symlink targets even when --force is true.
	victim := filepath.Join(tmp, "victim.txt")
	if err := os.WriteFile(victim, []byte("keep-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	symKey := filepath.Join(tmp, "sym.key")
	if err := os.Symlink(victim, symKey); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"--keygen", symKey, "--force"}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrSymlinkRejected) {
		t.Fatalf("expected ErrSymlinkRejected on symlink key target, got %v", err)
	}
	if got, _ := os.ReadFile(victim); string(got) != "keep-me" {
		t.Fatal("symlink target was modified during refused --keygen")
	}

	// Invalid key-id slug must be rejected.
	if err := run([]string{"--keygen", filepath.Join(tmp, "badid.key"), "--key-id", "../evil"}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error for invalid --key-id slug")
	}
}

func TestTrainTargetedCogitosBaselineExportApplyHistoryAndVerifyOverlay(t *testing.T) {
	origActive := overlay.Active()
	t.Cleanup(func() {
		overlay.SetActive(origActive)
	})

	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "cogito.key")
	if err := run([]string{"--keygen", keyPath, "--key-id", "ops-v1"}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("--keygen: %v", err)
	}
	_, pub, _, err := loadSigningKey(keyPath)
	if err != nil {
		t.Fatalf("loadSigningKey: %v", err)
	}
	pubHex := hex.EncodeToString(pub)

	// Small local data dir (insufficient for promotion gate, plus 13 memoria events).
	dataDir := filepath.Join(tmp, "dag-data")
	writeSyntheticRunsFixture(t, dataDir, 2, 1)
	writeStarterMemoriaStore(t, dataDir)

	bundlePath := filepath.Join(tmp, "cogitos", "bundle.json")

	// 1. Without --allow-baseline-export, insufficient data MUST fail closed without emitting bundle.json.
	err = run([]string{
		"--from-data-dir", dataDir,
		"--sign-key", keyPath,
		"--emit-overlay", bundlePath,
	}, defaultArtifactPath(), &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected promotion gate abstention failure without --allow-baseline-export")
	}
	if _, statErr := os.Stat(bundlePath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("rejected promotion still created %s", bundlePath)
	}

	// 2. With --allow-baseline-export --apply-history, signed overlay & hash-chained history emit cleanly.
	var emitBuf bytes.Buffer
	if err := run([]string{
		"--from-data-dir", dataDir,
		"--sign-key", keyPath,
		"--expires-days", "14",
		"--allow-baseline-export",
		"--apply-history",
		"--emit-overlay", bundlePath,
		"--json",
	}, defaultArtifactPath(), &emitBuf); err != nil {
		t.Fatalf("--emit-overlay --allow-baseline-export --apply-history failed: %v", err)
	}
	var emitRep localTrainEmitReport
	if err := json.Unmarshal(emitBuf.Bytes(), &emitRep); err != nil {
		t.Fatalf("unmarshal emit report: %v", err)
	}
	if !emitRep.BaselineExportUsed || emitRep.UsedPromotedWeights || !emitRep.AppliedHistory || emitRep.HistorySeq != 1 {
		t.Fatalf("unexpected baseline emit report: %+v", emitRep)
	}

	// Second apply appends Seq=2 in overlay-history.jsonl.
	if err := run([]string{
		"--sign-key", keyPath,
		"--allow-baseline-export",
		"--apply-history",
		"--emit-overlay", bundlePath,
	}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("second baseline --apply-history failed: %v", err)
	}
	entries, err := overlay.VerifyHistory(bundlePath)
	if err != nil || len(entries) != 2 {
		t.Fatalf("VerifyHistory got len=%d err=%v, want 2 entries", len(entries), err)
	}

	// Re-read emitted bundle directly and compute canonical digest.
	rawBundle, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", bundlePath, err)
	}
	fileSum := sha256.Sum256(rawBundle)
	bundleHex := hex.EncodeToString(fileSum[:])

	var vBuf bytes.Buffer
	if err := run([]string{
		"--verify-overlay", bundlePath,
		"--trust-pubkey", pubHex,
		"--pin-sha256", bundleHex,
		"--key-id", "ops-v1",
		"--json",
	}, defaultArtifactPath(), &vBuf); err != nil {
		t.Fatalf("--verify-overlay failed: %v", err)
	}
	var vRep overlayVerifyReport
	if err := json.Unmarshal(vBuf.Bytes(), &vRep); err != nil {
		t.Fatalf("unmarshal verify report: %v", err)
	}
	if vRep.Status != "verified" || vRep.BundleSHA256 != bundleHex || !vRep.Signed || !vRep.HasStarterMemoria || !vRep.HasReworkV2 {
		t.Fatalf("unexpected verify report: %+v", vRep)
	}

	// Failure modes on --verify-overlay:
	// a) No trust anchors configured -> ErrUntrustedBundle
	if err := run([]string{"--verify-overlay", bundlePath}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("missing anchors got %v, want ErrUntrustedBundle", err)
	}
	// b) Wrong public key -> ErrUntrustedBundle
	wrongPub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"--verify-overlay", bundlePath, "--trust-pubkey", hex.EncodeToString(wrongPub)}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("wrong pubkey got %v, want ErrUntrustedBundle", err)
	}
	// c) Right public key + wrong key-id -> ErrUntrustedBundle
	if err := run([]string{"--verify-overlay", bundlePath, "--trust-pubkey", pubHex, "--key-id", "other-key"}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("wrong key_id got %v, want ErrUntrustedBundle", err)
	}
	// d) Right public key + wrong pin -> conjunction rule fails closed (ErrUntrustedBundle)
	if err := run([]string{"--verify-overlay", bundlePath, "--trust-pubkey", pubHex, "--pin-sha256", strings.Repeat("0", 64)}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("wrong pin got %v, want ErrUntrustedBundle", err)
	}
	// e) Symlink bundle -> ErrSymlinkRejected
	symBundle := filepath.Join(tmp, "sym-bundle.json")
	if err := os.Symlink(bundlePath, symBundle); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"--verify-overlay", symBundle, "--trust-pubkey", pubHex}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrSymlinkRejected) {
		t.Fatalf("symlink bundle got %v, want ErrSymlinkRejected", err)
	}
	// f) Tamper payload field value -> ErrInvalidBundle (digest_mismatch)
	tampered := slicesCopy(rawBundle)
	idx := bytes.Index(tampered, []byte(`"local-baseline-`))
	if idx < 0 {
		t.Fatalf("expected bundle_version marker in %s", string(rawBundle))
	}
	tampered[idx+7] = 'X'
	tamperedPath := filepath.Join(tmp, "tampered.json")
	if err := os.WriteFile(tamperedPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"--verify-overlay", tamperedPath, "--trust-pubkey", pubHex}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, overlay.ErrInvalidBundle) {
		t.Fatalf("tampered bundle got %v, want ErrInvalidBundle", err)
	}
}

func TestTrainTargetedCogitosFromDataDirPromotedPipeline(t *testing.T) {
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "cogito.key")
	if err := run([]string{"--keygen", keyPath, "--key-id", "promoted-signer"}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("--keygen: %v", err)
	}
	_, pub, _, err := loadSigningKey(keyPath)
	if err != nil {
		t.Fatalf("loadSigningKey: %v", err)
	}
	pubHex := hex.EncodeToString(pub)

	// 12 roots x 4 tasks = 48 strongly separable local runs + starter memoria store.
	dataDir := filepath.Join(tmp, "promotable-data")
	writeSyntheticRunsFixture(t, dataDir, 12, 4)
	writeStarterMemoriaStore(t, dataDir)

	// Verify dry-run --from-data-dir emits sanitized JSON summary with zero leaks.
	var dryBuf bytes.Buffer
	if err := run([]string{"--from-data-dir", dataDir, "--json"}, defaultArtifactPath(), &dryBuf); err != nil {
		t.Fatalf("dry-run --from-data-dir failed: %v", err)
	}
	if strings.Contains(dryBuf.String(), tmp) || strings.Contains(dryBuf.String(), "raw-secret-task") {
		t.Fatal("--from-data-dir leaked raw path or task identifier")
	}

	// Emit promoted signed overlay WITHOUT --allow-baseline-export.
	outBundle := filepath.Join(tmp, "promoted-bundle.json")
	var emitBuf bytes.Buffer
	if err := run([]string{
		"--from-data-dir", dataDir,
		"--sign-key", keyPath,
		"--emit-overlay", outBundle,
	}, defaultArtifactPath(), &emitBuf); err != nil {
		t.Fatalf("promoted --emit-overlay failed: %v\nstdout=%s", err, emitBuf.String())
	}
	for _, want := range []string{"promotion_gate verdict=promote promotable=true", "emitted_overlay", "mode=promoted_signed_overlay", "key_id=promoted-signer"} {
		if !strings.Contains(emitBuf.String(), want) {
			t.Fatalf("emit output missing %q:\n%s", want, emitBuf.String())
		}
	}

	// Inspect written bundle and confirm it passes both CLI --verify-overlay and startermemoria verification.
	raw, err := os.ReadFile(outBundle)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", outBundle, err)
	}
	var vOut bytes.Buffer
	if err := run([]string{"--verify-overlay", outBundle, "--trust-pubkey", pubHex}, defaultArtifactPath(), &vOut); err != nil {
		t.Fatalf("--verify-overlay on promoted bundle failed: %v", err)
	}
	if !strings.Contains(vOut.String(), "verified_overlay") || !strings.Contains(vOut.String(), "starter_memoria=true rework_v2=true") {
		t.Fatalf("unexpected verify stdout:\n%s", vOut.String())
	}

	parsed, err := overlay.ParseAndVerify(raw, overlay.WithTrustedKey("promoted-signer", pub))
	if err != nil {
		t.Fatalf("overlay.ParseAndVerify: %v", err)
	}
	if parsed.ReworkV2 == nil || parsed.ReworkV2.Samples != 48 {
		t.Fatalf("expected trained ReworkV2 with Samples=48, got %+v", parsed.ReworkV2)
	}
	if err := rework.ValidateModelV2(*parsed.ReworkV2); err != nil {
		t.Fatalf("ValidateModelV2: %v", err)
	}
	if parsed.StarterMemoria == nil || !parsed.StarterMemoria.VerifySignature(pub) {
		t.Fatal("StarterMemoria inside emitted bundle failed Ed25519 verification")
	}
}

func TestTrainTargetedCogitosFlagValidationForOverlayFlags(t *testing.T) {
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "k.key")
	if err := run([]string{"--keygen", keyPath}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}

	badInvocations := [][]string{
		{"--sign-key", keyPath},
		{"--apply-history"},
		{"--emit-overlay", filepath.Join(tmp, "b.json")},
		{"--emit-overlay", filepath.Join(tmp, "b.json"), "--sign-key", keyPath},
		{"--force"},
		{"--trust-pubkey", strings.Repeat("a", 64)},
		{"--pin-sha256", strings.Repeat("b", 64)},
		{"--verify", "--from-data-dir", tmp},
		{"--verify-overlay", filepath.Join(tmp, "b.json"), "--trust-pubkey", "not-hex"},
		{"--verify-overlay", filepath.Join(tmp, "b.json"), "--pin-sha256", "abcd"},
		{"--sign-key", keyPath, "--emit-overlay", filepath.Join(tmp, "b.json"), "--allow-baseline-export", "--expires-days", "0"},
		{"--keygen", filepath.Join(tmp, "k2.key"), "--verify"},
	}
	for i, args := range badInvocations {
		if err := run(args, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
			t.Fatalf("case[%d] args=%v unexpectedly succeeded", i, args)
		}
	}
}

func writeSyntheticRunsFixture(t *testing.T, dataDir string, numRoots, tasksPerRoot int) {
	t.Helper()
	runsDir := filepath.Join(dataDir, "runs")
	if err := os.MkdirAll(runsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for r := 0; r < numRoots; r++ {
		nodesMeta := make([]map[string]any, 0, tasksPerRoot)
		nodeStates := make(map[string]any, tasksPerRoot)
		var prevID string
		for idx := 0; idx < tasksPerRoot; idx++ {
			id := fmt.Sprintf("raw-secret-task-%02d-%02d", r, idx)
			isHighRisk := idx%2 == 1
			agent := "micro-shard-scout"
			permPolicy := "bounded_research"
			swarmFlag := false
			goal := "Read docs and list symbols"
			criteria := "Summarize README"
			outcome := "accepted"
			retryReason := ""
			attempts := 1
			var deps []map[string]string
			if isHighRisk {
				agent = "nexum-worker"
				permPolicy = "yolo"
				swarmFlag = true
				goal = "Refactor critical distributed state machine race lock and consensus protocol"
				criteria = "Must pass go test -race and farigen -build -check; zero leaks"
				outcome = "rejected"
				retryReason = "witness_dissent"
				attempts = 2
				if prevID != "" {
					deps = []map[string]string{{"node": prevID}}
				}
			}
			prevID = id
			nodesMeta = append(nodesMeta, map[string]any{
				"id":                  id,
				"agent":               agent,
				"goal":                goal,
				"acceptance_criteria": criteria,
				"permission_policy":   permPolicy,
				"swarm":               swarmFlag,
				"depends_on":          deps,
			})
			nodeStates[id] = map[string]any{
				"id":           id,
				"agent":        agent,
				"status":       "completed",
				"outcome":      outcome,
				"retry_reason": retryReason,
				"witness_id":   fmt.Sprintf("ver-test-%d", idx%2),
				"witness_role": "verifier",
				"attempts":     attempts,
				"swarm":        swarmFlag,
				"started_at":   "2026-12-22T10:00:00Z",
				"finished_at":  "2026-12-22T10:01:30Z",
			}
		}
		raw, err := json.Marshal(map[string]any{
			"run_id":        fmt.Sprintf("run-%02d", r),
			"nexum_goal_id": fmt.Sprintf("swm-local-secret-%02d", r),
			"status":        "completed",
			"pipeline":      map[string]any{"nodes": nodesMeta},
			"nodes":         nodeStates,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(runsDir, fmt.Sprintf("run-%02d.json", r)), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func writeStarterMemoriaStore(t *testing.T, dataDir string) {
	t.Helper()
	storeDir := filepath.Join(dataDir, "memoria", experience.Room)
	st := experience.NewStore(storeDir)
	var evs [13]memoria.Event
	for i := range evs {
		evs[i] = memoria.Event{A: i % 3, B: (i + 1) % 3, Outcome: i % 3}
	}
	if err := st.Learn("swarm-mem-1", evs[:]); err != nil {
		t.Fatalf("experience.Store.Learn: %v", err)
	}
}
