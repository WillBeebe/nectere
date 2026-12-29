// Command train-targeted-cogitos deterministically trains and verifies clean,
// reproducible pure-Go parameters and 5,000-resample root-clustered paired
// bootstrap evaluations for Pillar 3 targeted Cogitos (Rework Predictor v2,
// Evidence Critic conditional 2-of-3 panel, and Starter Memoria priors).
//
// Zero external dependencies, zero SQLite, zero private transcripts.
// Run:
//
//	go run ./internal/cogitamus/cmd/train-targeted-cogitos          # write canonical artifact
//	go run ./internal/cogitamus/cmd/train-targeted-cogitos --verify # bit-for-bit verification
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func main() {
	if err := run(os.Args[1:], defaultArtifactPath(), os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "train-targeted-cogitos: %v\n", err)
		os.Exit(1)
	}
}

func defaultArtifactPath() string {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return filepath.Join("internal", "cogitamus", "training", "targeted_cogitos_v1.json")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "training", "targeted_cogitos_v1.json"))
}

func run(args []string, defaultTarget string, stdout io.Writer) error {
	if stdout == nil {
		stdout = io.Discard
	}
	// Single starter-only subcommand entry point shared by B2 builder and B3 scoring.
	if len(args) > 0 && args[0] == "starter" {
		return runStarterCLI(args[1:], stdout)
	}
	fs := flag.NewFlagSet("train-targeted-cogitos", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	verify := fs.Bool("verify", false, "refit clean benchmarks and verify bit-for-bit byte equality against artifact (read-only; forbids --out)")
	outPath := fs.String("out", "", "output JSON path when training without --verify (defaults to internal/cogitamus/training/targeted_cogitos_v1.json)")
	targetPath := fs.String("target", "", "explicit artifact or evaluation JSON path to check when --verify is set")
	datasetPath := fs.String("dataset", "", "optional external clean Dataset JSON file to validate, fit, and bootstrap-evaluate")
	resamples := fs.Int("bootstrap-resamples", training.DefaultBootstrapResamples, "root-clustered paired bootstrap resamples")
	seed := fs.Uint64("seed", training.DefaultBootstrapSeed, "deterministic SplitMix64 seed")
	jsonOut := fs.Bool("json", false, "emit canonical JSON summary to stdout")

	keygenPath := fs.String("keygen", "", "generate a 0600 Ed25519 Cogito overlay signing keyfile and print Fari trust config snippet")
	force := fs.Bool("force", false, "overwrite existing non-symlink keyfile when --keygen is set")
	fromDataDir := fs.String("from-data-dir", "", "local dag_runner/data directory for anonymized exposure-graded training")
	signKeyPath := fs.String("sign-key", "", "Ed25519 keyfile path to sign emitted Cogito overlay bundle")
	emitOverlay := fs.String("emit-overlay", "", "output bundle.json path for signed nectere/cogito-overlay/v1 weights")
	keyID := fs.String("key-id", "", "Ed25519 signer key_id slug for --keygen, --emit-overlay, or --verify-overlay")
	expiresDays := fs.Int("expires-days", defaultExpiresDays, "validity lifetime in days for emitted signed overlay bundle")
	allowBaseline := fs.Bool("allow-baseline-export", false, "allow emitting a signed baseline overlay when local telemetry abstains or is omitted")
	applyHistory := fs.Bool("apply-history", false, "atomically apply emitted overlay with hash-chained overlay-history.jsonl + snapshots/")
	verifyOverlay := fs.String("verify-overlay", "", "verify an external nectere/cogito-overlay/v1 bundle offline")
	trustPubkey := fs.String("trust-pubkey", "", "64-hex Ed25519 public key trust anchor for --verify-overlay")
	pinSHA256 := fs.String("pin-sha256", "", "64-hex SHA-256 digest pin for --verify-overlay")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if *resamples < 1 {
		return fmt.Errorf("bootstrap-resamples must be >= 1, got %d", *resamples)
	}
	if *seed == 0 {
		return errors.New("seed must be non-zero for deterministic replay")
	}

	outTrim := strings.TrimSpace(*outPath)
	targetTrim := strings.TrimSpace(*targetPath)
	datasetTrim := strings.TrimSpace(*datasetPath)
	keygenTrim := strings.TrimSpace(*keygenPath)
	fromDataTrim := strings.TrimSpace(*fromDataDir)
	signKeyTrim := strings.TrimSpace(*signKeyPath)
	emitOverlayTrim := strings.TrimSpace(*emitOverlay)
	keyIDTrim := strings.TrimSpace(*keyID)
	verifyOverlayTrim := strings.TrimSpace(*verifyOverlay)
	trustPubkeyTrim := strings.TrimSpace(*trustPubkey)
	pinSHA256Trim := strings.TrimSpace(*pinSHA256)

	if keygenTrim != "" {
		if *verify || verifyOverlayTrim != "" || fromDataTrim != "" || datasetTrim != "" ||
			emitOverlayTrim != "" || signKeyTrim != "" || outTrim != "" || targetTrim != "" ||
			*applyHistory || *allowBaseline || trustPubkeyTrim != "" || pinSHA256Trim != "" {
			return errors.New("--keygen only accepts --key-id, --force, and --json")
		}
		return runKeygen(keygenTrim, keyIDTrim, *force, *jsonOut, stdout)
	}

	if verifyOverlayTrim != "" {
		if *verify || outTrim != "" || targetTrim != "" || datasetTrim != "" ||
			fromDataTrim != "" || emitOverlayTrim != "" || signKeyTrim != "" ||
			*applyHistory || *allowBaseline || *force {
			return errors.New("--verify-overlay only accepts --trust-pubkey, --pin-sha256, --key-id, and --json")
		}
		return runVerifyOverlay(verifyOverlayTrim, trustPubkeyTrim, pinSHA256Trim, keyIDTrim, *jsonOut, stdout)
	}

	if *force {
		return errors.New("--force is only valid with --keygen")
	}
	if trustPubkeyTrim != "" || pinSHA256Trim != "" {
		return errors.New("--trust-pubkey and --pin-sha256 require --verify-overlay")
	}

	if fromDataTrim != "" || emitOverlayTrim != "" || signKeyTrim != "" || *applyHistory || *allowBaseline {
		if *verify || datasetTrim != "" || targetTrim != "" {
			return errors.New("--from-data-dir and --emit-overlay cannot be combined with --verify, --target, or --dataset")
		}
		if emitOverlayTrim == "" && signKeyTrim != "" {
			return errors.New("--sign-key requires --emit-overlay")
		}
		if emitOverlayTrim == "" && *applyHistory {
			return errors.New("--apply-history requires --emit-overlay")
		}
		if emitOverlayTrim != "" && signKeyTrim == "" {
			return errors.New("--emit-overlay requires --sign-key")
		}
		if emitOverlayTrim != "" && outTrim != "" {
			return errors.New("--out cannot be combined with --emit-overlay")
		}
		if emitOverlayTrim != "" && fromDataTrim == "" && !*allowBaseline {
			return errors.New("--emit-overlay without --from-data-dir requires --allow-baseline-export")
		}
		return runFromDataDirOverlay(localEmitParams{
			dataDir:             fromDataTrim,
			signKeyPath:         signKeyTrim,
			emitOverlayPath:     emitOverlayTrim,
			keyID:               keyIDTrim,
			outPath:             outTrim,
			expiresDays:         *expiresDays,
			resamples:           *resamples,
			seed:                *seed,
			allowBaselineExport: *allowBaseline,
			applyHistory:        *applyHistory,
			jsonOut:             *jsonOut,
		}, stdout)
	}

	if keyIDTrim != "" {
		return errors.New("--key-id requires --keygen, --emit-overlay, or --verify-overlay")
	}

	// Reject incompatible verification/write flag combinations before dispatch.
	if *verify && outTrim != "" {
		return errors.New("--out cannot be used with --verify (verification is strictly read-only)")
	}
	if !*verify && targetTrim != "" {
		return errors.New("--target requires --verify")
	}
	if datasetTrim != "" && *verify && targetTrim == "" {
		return errors.New("--dataset with --verify requires --target <path>")
	}

	if datasetTrim != "" {
		return runExternalDataset(datasetTrim, *verify, targetTrim, outTrim, *resamples, *seed, *jsonOut, stdout)
	}

	art, err := training.TrainCleanTargetedCogitos(*resamples, *seed)
	if err != nil {
		return err
	}
	canon, err := art.CanonicalBytes()
	if err != nil {
		return err
	}
	digest := sha256Hex(canon)

	if *verify {
		target := targetTrim
		if target == "" {
			target = defaultTarget
			if _, embErr := training.VerifyEmbeddedArtifact(*resamples, *seed); embErr != nil {
				return embErr
			}
		}
		if err := verifyFileBytes(target, canon, digest); err != nil {
			return err
		}
		if *jsonOut {
			_, err := stdout.Write(append(canon, '\n'))
			return err
		}
		printSummary(stdout, "verified", target, digest, len(canon), art)
		return nil
	}

	dest := outTrim
	if dest == "" {
		dest = defaultTarget
	}
	if err := writeArtifactFile(dest, canon); err != nil {
		return err
	}
	if *jsonOut {
		_, err := stdout.Write(append(canon, '\n'))
		return err
	}
	printSummary(stdout, "wrote", dest, digest, len(canon), art)
	return nil
}

func runExternalDataset(
	datasetPath string,
	verify bool,
	targetPath string,
	outPath string,
	resamples int,
	seed uint64,
	jsonOut bool,
	stdout io.Writer,
) error {
	raw, err := os.ReadFile(datasetPath)
	if err != nil {
		return fmt.Errorf("read dataset %s: %w", datasetPath, err)
	}
	var ds training.Dataset
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ds); err != nil {
		return fmt.Errorf("decode dataset %s: %w", datasetPath, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return fmt.Errorf("decode dataset %s: unexpected trailing JSON data", datasetPath)
	}
	eval, err := training.EvaluateExternalDataset(ds, resamples, seed)
	if err != nil {
		return err
	}
	canon, err := json.Marshal(eval)
	if err != nil {
		return err
	}
	digest := sha256Hex(canon)

	if verify {
		if err := verifyFileBytes(targetPath, canon, digest); err != nil {
			return err
		}
	} else if outPath != "" {
		if err := writeArtifactFile(outPath, canon); err != nil {
			return err
		}
	}

	if jsonOut {
		_, err := stdout.Write(append(canon, '\n'))
		return err
	}
	status := "evaluated"
	if verify {
		status = "verified_external"
	} else if outPath != "" {
		status = "wrote_external"
	}
	fmt.Fprintf(stdout, "%s target=%s dataset=%s roots=%d tasks=%d defects=%d ops_retries_excluded=%d sha256=%s\n",
		status, nonEmpty(targetPath, outPath), eval.Stats.DatasetID, eval.Stats.RootClusters, eval.Stats.GradedTasks,
		eval.Stats.WitnessDefects, eval.Stats.OperationalRetries, digest)
	fmt.Fprintf(stdout, "bootstrap(%d): log_loss=%.4f->%.4f delta=%.4f CI95=[%.4f,%.4f] brier=%.4f->%.4f delta=%.4f\n",
		resamples,
		eval.BaselineBootstrap.LogLoss.ControlEstimate, eval.BaselineBootstrap.LogLoss.CandidateEstimate,
		eval.BaselineBootstrap.LogLoss.ObservedDelta, eval.BaselineBootstrap.LogLoss.CI95Low, eval.BaselineBootstrap.LogLoss.CI95High,
		eval.BaselineBootstrap.Brier.ControlEstimate, eval.BaselineBootstrap.Brier.CandidateEstimate,
		eval.BaselineBootstrap.Brier.ObservedDelta)
	return nil
}

func verifyFileBytes(target string, want []byte, wantDigest string) error {
	got, err := os.ReadFile(target)
	if err != nil {
		return fmt.Errorf("read target artifact %s: %w", target, err)
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("bit-for-bit verification failed for %s (got sha256=%s len=%d, want sha256=%s len=%d)",
			target, sha256Hex(got), len(got), wantDigest, len(want))
	}
	return nil
}

func writeArtifactFile(dest string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", filepath.Dir(dest), err)
	}
	if err := os.WriteFile(dest, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", dest, err)
	}
	return nil
}

func printSummary(w io.Writer, action, dest, digest string, nBytes int, art *training.TargetedCogitosArtifact) {
	fmt.Fprintf(w, "mode: CLEAN SYNTHETIC EXPOSURE-GRADED TRAINING (Proposal->Arbitration->ActualExposure->IndependentOutcome; zero private transcripts)\n")
	fmt.Fprintf(w, "%s %s (%d bytes, sha256=%s, policy_sha256=%s)\n",
		action, dest, nBytes, digest, art.PolicySHA256)
	fmt.Fprintf(w, "rework_v2: roots=%d tasks=%d defects=%d ops_retries_excluded=%d | logloss %.4f->%.4f (delta=%.4f 95%%CI=[%.4f,%.4f]) | brier %.4f->%.4f\n",
		art.ReworkStats.RootClusters, art.ReworkStats.GradedTasks, art.ReworkStats.WitnessDefects, art.ReworkStats.OperationalRetries,
		art.ReworkBootstrap.LogLoss.ControlEstimate, art.ReworkBootstrap.LogLoss.CandidateEstimate,
		art.ReworkBootstrap.LogLoss.ObservedDelta, art.ReworkBootstrap.LogLoss.CI95Low, art.ReworkBootstrap.LogLoss.CI95High,
		art.ReworkBootstrap.Brier.ControlEstimate, art.ReworkBootstrap.Brier.CandidateEstimate)
	fmt.Fprintf(w, "critic_panel: roots=%d tasks=%d defects=%d ops_retries_excluded=%d | logloss %.4f->%.4f (delta=%.4f 95%%CI=[%.4f,%.4f]) | brier %.4f->%.4f\n",
		art.CriticStats.RootClusters, art.CriticStats.GradedTasks, art.CriticStats.WitnessDefects, art.CriticStats.OperationalRetries,
		art.CriticBootstrap.LogLoss.ControlEstimate, art.CriticBootstrap.LogLoss.CandidateEstimate,
		art.CriticBootstrap.LogLoss.ObservedDelta, art.CriticBootstrap.LogLoss.CI95Low, art.CriticBootstrap.LogLoss.CI95High,
		art.CriticBootstrap.Brier.ControlEstimate, art.CriticBootstrap.Brier.CandidateEstimate)
	fmt.Fprintf(w, "starter_duration: roots=%d tasks=%d | logloss %.4f->%.4f (delta=%.4f 95%%CI=[%.4f,%.4f])\n",
		art.StarterStats.RootClusters, art.StarterStats.GradedTasks,
		art.StarterBootstrap.ControlEstimate, art.StarterBootstrap.CandidateEstimate,
		art.StarterBootstrap.ObservedDelta, art.StarterBootstrap.CI95Low, art.StarterBootstrap.CI95High)
}

func nonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return "-"
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
