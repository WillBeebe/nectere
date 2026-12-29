package main

import (
	"bytes"
	"crypto/ed25519"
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
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

const (
	maxStarterInputBytes         = 64 << 20
	maxStarterIncumbentFileBytes = 256 * 1024

	starterCandidateFileName  = "candidate_starter_bundle.json"
	starterProvenanceFileName = "candidate_provenance.json"
	starterSplitManifestFile  = "split_manifest.json"
	starterScorecardFileName  = "starter_scorecard.json"
)

type starterBuildSummary struct {
	Action                 string                               `json:"action"`
	Mode                   string                               `json:"mode"`
	OutDir                 string                               `json:"out_dir"`
	BundlePath             string                               `json:"bundle_path"`
	ProvenancePath         string                               `json:"provenance_path"`
	SplitManifestPath      string                               `json:"split_manifest_path"`
	DatasetID              string                               `json:"dataset_id"`
	SourceClass            training.StarterSourceClass          `json:"source_class"`
	ReleaseEligible        bool                                 `json:"release_eligible"`
	BundleVersion          string                               `json:"bundle_version"`
	CandidateSource        string                               `json:"candidate_source"`
	AsOfUTC                time.Time                            `json:"as_of_utc"`
	ExpiresAtUTC           time.Time                            `json:"expires_at_utc"`
	ManifestSHA256         string                               `json:"manifest_sha256"`
	InputDigest            string                               `json:"input_digest"`
	IncumbentBundleSHA256  string                               `json:"incumbent_bundle_sha256"`
	IncumbentPayloadSHA256 string                               `json:"incumbent_payload_sha256"`
	CandidateBundleSHA256  string                               `json:"candidate_bundle_sha256"`
	CandidatePayloadSHA256 string                               `json:"candidate_payload_sha256"`
	ProvenanceSHA256       string                               `json:"provenance_sha256"`
	Specialists            [4]training.StarterSpecialistSummary `json:"specialists"`
}

// runStarterCLI dispatches starter-only subcommands (`build`, `score`, and `renew`).
func runStarterCLI(args []string, stdout io.Writer) error {
	if stdout == nil {
		stdout = io.Discard
	}
	if len(args) == 0 {
		return errors.New("starter subcommand required (supported: build, score, renew)")
	}
	action := strings.TrimSpace(args[0])
	switch action {
	case "build":
		return runStarterBuildCLI(args[1:], stdout)
	case "score":
		return runStarterScoreCLI(args[1:], stdout)
	case "renew":
		return runStarterRenewCLI(args[1:], stdout)
	case "help", "-h", "--help":
		return writeStarterCLIHelp(stdout)
	default:
		if strings.HasPrefix(action, "-") {
			return runStarterBuildCLI(args, stdout)
		}
		return fmt.Errorf("unknown starter subcommand %q (supported: build, score, renew)", action)
	}
}

func writeStarterCLIHelp(w io.Writer) error {
	_, err := fmt.Fprint(w,
		"train-targeted-cogitos starter build --as-of <RFC3339-UTC> --out-dir <new-private-dir> [--split-json <path> | --observations-json <path> | --swarm-history-json <path> | --from-data-dir <dir>] [options]\n"+
			"train-targeted-cogitos starter score --split-json <path> --candidate-json <path> --provenance-json <path> (--candidate-pubkey <hex> | --candidate-sha256 <hex>) [options]\n"+
			"train-targeted-cogitos starter renew --as-of <RFC3339-UTC> --out-dir <new-private-dir> (--no-candidate | --candidate-json <path> --provenance-json <path> --scorecard-json <path> (--candidate-pubkey <hex> | --candidate-sha256 <hex>)) [options]\n",
	)
	return err
}

func runStarterScoreCLI(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("train-targeted-cogitos starter score", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	splitJSONPath := fs.String("split-json", "", "required path to sealed B1 StarterSplitResult JSON")
	candJSONPath := fs.String("candidate-json", "", "required path to B2 candidate_starter_bundle.json")
	provJSONPath := fs.String("provenance-json", "", "required path to B2 candidate_provenance.json")
	candSHA := fs.String("candidate-sha256", "", "explicit test-only 64-hex canonical candidate SHA-256 pin")
	candPubkey := fs.String("candidate-pubkey", "", "explicit test-only 64-hex Ed25519 candidate public key")
	candKeyID := fs.String("candidate-key-id", "", "optional signer key_id paired with --candidate-pubkey")

	incumbentPath := fs.String("incumbent-json", "", "optional custom incumbent StarterBundle JSON path")
	incumbentBundleSHA := fs.String("incumbent-sha256", "", "optional 64-hex incumbent canonical bundle SHA-256 pin")
	incumbentPayloadSHA := fs.String("incumbent-payload-sha256", "", "optional 64-hex incumbent payload SHA-256 pin")
	incumbentPubkey := fs.String("incumbent-pubkey", "", "optional 64-hex Ed25519 public key for signed custom incumbent")

	asOfStr := fs.String("as-of", "", "optional fixed RFC3339 UTC evaluation timestamp (defaults to provenance.as_of_utc)")
	resamples := fs.Int("resamples", training.DefaultBootstrapResamples, "paired root-pair bootstrap resamples (default 5000)")
	seed := fs.Uint64("seed", training.DefaultBootstrapSeed, "non-zero deterministic bootstrap seed")
	seedWarm := fs.Bool("seed-warm-from-prior-splits", true, "seed warm replay history with Train+Validation real counts")
	fixtureOnly := fs.Bool("fixture-only", false, "mark scorecard as fixture-only (never public release approval)")
	allowBaseline := fs.Bool("allow-baseline-export", false, "disallowed: --allow-baseline-export is not promotion evidence")
	requirePass := fs.Bool("require-pass", false, "return non-zero error unless scorecard verdict is pass")
	outDir := fs.String("out-dir", "", "optional new private directory to write starter_scorecard.json")
	jsonOut := fs.Bool("json", false, "emit canonical StarterScorecard JSON to stdout")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if *allowBaseline {
		return training.ErrBaselineExportNotPromotion
	}
	if *seed == 0 {
		return errors.New("--seed must be non-zero for deterministic replay")
	}
	if *resamples < 1 {
		return fmt.Errorf("--resamples must be >= 1, got %d", *resamples)
	}
	if strings.TrimSpace(*splitJSONPath) == "" || strings.TrimSpace(*candJSONPath) == "" || strings.TrimSpace(*provJSONPath) == "" {
		return errors.New("--split-json, --candidate-json, and --provenance-json are required")
	}

	var candTrust startermemoria.TrustAnchor
	var candVerifyOpts []startermemoria.VerifyOption
	if pin := strings.TrimSpace(*candSHA); pin != "" {
		rawPin, err := decodeHexExact(strings.ToLower(pin), sha256.Size)
		if err != nil {
			return fmt.Errorf("invalid --candidate-sha256: %w", err)
		}
		hexPin := hex.EncodeToString(rawPin)
		candTrust.PinnedDigests = append(candTrust.PinnedDigests, hexPin)
		candVerifyOpts = append(candVerifyOpts, startermemoria.WithPinnedDigest(hexPin))
	}
	if pk := strings.TrimSpace(*candPubkey); pk != "" {
		pubRaw, err := decodeHexExact(strings.ToLower(pk), ed25519.PublicKeySize)
		if err != nil {
			return fmt.Errorf("invalid --candidate-pubkey: %w", err)
		}
		pub := ed25519.PublicKey(pubRaw)
		candTrust.TrustedPublicKeys = append(candTrust.TrustedPublicKeys, pub)
		candVerifyOpts = append(candVerifyOpts, startermemoria.WithTrustedPublicKey(pub))
		if kid := strings.TrimSpace(*candKeyID); kid != "" {
			if !overlay.ValidIdentifierSlug(kid) {
				return fmt.Errorf("invalid --candidate-key-id %q: must match slug policy", kid)
			}
			if candTrust.TrustedKeys == nil {
				candTrust.TrustedKeys = make(map[string]ed25519.PublicKey)
			}
			candTrust.TrustedKeys[kid] = pub
			candVerifyOpts = append(candVerifyOpts, startermemoria.WithTrustedKey(kid, pub))
		}
	} else if strings.TrimSpace(*candKeyID) != "" {
		return errors.New("--candidate-key-id requires --candidate-pubkey")
	}
	if len(candTrust.PinnedDigests) == 0 && len(candTrust.TrustedPublicKeys) == 0 && len(candTrust.TrustedKeys) == 0 {
		return errors.New("explicit test-only trust anchor required (--candidate-pubkey or --candidate-sha256)")
	}

	var absOutDir string
	if strings.TrimSpace(*outDir) != "" {
		var err error
		absOutDir, err = validateNewPrivateStarterOutDir(*outDir)
		if err != nil {
			return err
		}
	}

	var evalUTC time.Time
	if strings.TrimSpace(*asOfStr) != "" {
		var err error
		evalUTC, err = parseRequiredUTCTime("--as-of", *asOfStr)
		if err != nil {
			return err
		}
	}

	split, err := loadStarterSplitInput(starterInputFlags{
		splitJSONPath: strings.TrimSpace(*splitJSONPath),
		seed:          *seed,
	})
	if err != nil {
		return err
	}

	provRaw, err := readRegularBoundedFile(strings.TrimSpace(*provJSONPath), maxStarterInputBytes)
	if err != nil {
		return err
	}
	prov, err := training.ParseStarterCandidateProvenanceJSON(provRaw)
	if err != nil {
		return err
	}

	candRaw, err := readRegularBoundedFile(strings.TrimSpace(*candJSONPath), maxStarterIncumbentFileBytes)
	if err != nil {
		return err
	}
	cand, err := startermemoria.ParseStarterBundle(candRaw, candVerifyOpts...)
	if err != nil {
		return fmt.Errorf("%w: %v", training.ErrStarterScorecardConflict, err)
	}

	incumbent, err := loadVerifiedIncumbentBundle(
		strings.TrimSpace(*incumbentPath),
		strings.TrimSpace(*incumbentBundleSHA),
		strings.TrimSpace(*incumbentPayloadSHA),
		strings.TrimSpace(*incumbentPubkey),
	)
	if err != nil {
		return err
	}
	var incTrust startermemoria.TrustAnchor
	if pin := strings.TrimSpace(*incumbentBundleSHA); pin != "" {
		incTrust.PinnedDigests = append(incTrust.PinnedDigests, strings.ToLower(pin))
	}
	if pk := strings.TrimSpace(*incumbentPubkey); pk != "" {
		pubRaw, pErr := decodeHexExact(strings.ToLower(pk), ed25519.PublicKeySize)
		if pErr == nil {
			incTrust.TrustedPublicKeys = append(incTrust.TrustedPublicKeys, ed25519.PublicKey(pubRaw))
		}
	}

	seedWarmVal := *seedWarm
	sc, err := training.ScoreStarterCandidate(split, cand, prov, training.StarterScorecardOptions{
		Incumbent:               incumbent,
		CandidateTrust:          candTrust,
		IncumbentTrust:          incTrust,
		EvalUTC:                 evalUTC,
		Bootstrap:               training.BootstrapConfig{Metric: training.MetricMeanDiff, Resamples: *resamples, Seed: *seed},
		SeedWarmFromPriorSplits: &seedWarmVal,
		FixtureOnly:             *fixtureOnly,
	})
	if err != nil {
		return err
	}

	canon, err := sc.CanonicalBytes()
	if err != nil {
		return err
	}

	if absOutDir != "" {
		if err := ensureDirNonSymlink(filepath.Dir(absOutDir), 0o700); err != nil {
			return err
		}
		if err := os.Mkdir(absOutDir, 0o700); err != nil {
			return fmt.Errorf("create private output directory: %w", err)
		}
		scPath := filepath.Join(absOutDir, starterScorecardFileName)
		if err := writePrivateFileAtomic(scPath, canon, 0o600, 0o700); err != nil {
			_ = os.RemoveAll(absOutDir)
			return err
		}
	}

	if *jsonOut {
		if _, err := stdout.Write(append(bytes.Clone(canon), '\n')); err != nil {
			return err
		}
	} else {
		fmt.Fprintf(stdout, "scored_starter_candidate verdict=%s can_promote=%t source_class=%s release_eligible=%t changed=%v comparisons=%d alpha=%.6f scorecard_sha256=%s reasons=%v\n",
			sc.Verdict, sc.CanPromoteRelease, sc.SourceClass, sc.ReleaseEligible,
			sc.ChangedSpecialists, sc.DeclaredComparisonCount, sc.PerComparisonAlpha, sc.ScorecardSHA256, sc.Reasons)
	}

	if *requirePass && (sc.Verdict != training.StarterVerdictPass || !sc.CanPromoteRelease) {
		return fmt.Errorf("starter scorecard verdict is %s (can_promote=%t; reasons: %s)", sc.Verdict, sc.CanPromoteRelease, strings.Join(sc.Reasons, ", "))
	}
	return nil
}

func runStarterBuildCLI(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("train-targeted-cogitos starter build", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	mode := fs.String("mode", "build", "starter operation mode (build)")
	splitJSONPath := fs.String("split-json", "", "path to sealed B1 StarterSplitResult JSON")
	obsJSONPath := fs.String("observations-json", "", "path to JSON array of StarterObservationRow records")
	historyJSONPath := fs.String("swarm-history-json", "", "path to projected ReadMemoriaHistory JSON snapshots")
	fromDataDir := fs.String("from-data-dir", "", "local dag_runner/data directory (always local-only)")

	datasetID := fs.String("dataset-id", "", "clean dataset identifier when running B1 split from raw inputs")
	sourceClass := fs.String("source-class", "", "source class (local-only or release-eligible)")
	saltHex := fs.String("salt-hex", "", "optional >=64-hex pseudonymization salt for raw history/dataDir projection")
	trainCutoff := fs.String("train-cutoff", "", "optional fixed RFC3339 UTC train cutoff")
	valCutoff := fs.String("val-cutoff", "", "optional fixed RFC3339 UTC validation cutoff")

	asOfStr := fs.String("as-of", "", "required fixed RFC3339 UTC as-of clock timestamp")
	expiresDays := fs.Int("expires-days", training.StarterCandidateDefaultExpiresDays, "candidate bundle lifetime in days")
	seed := fs.Uint64("seed", training.DefaultBootstrapSeed, "non-zero deterministic seed")
	sourceRevision := fs.String("source-revision", "", "immutable source revision recorded in provenance")
	bundleVersion := fs.String("bundle-version", "", "optional candidate bundle_version")
	candSource := fs.String("source", "", "optional candidate source label (never embedded-pinned)")

	manifestSHA := fs.String("manifest-sha256", "", "immutable 64-hex B1 manifest_sha256 pin")
	inputDigest := fs.String("input-digest", "", "immutable 64-hex B1 input_digest pin")
	incumbentPath := fs.String("incumbent-json", "", "optional custom incumbent StarterBundle JSON path")
	incumbentBundleSHA := fs.String("incumbent-sha256", "", "immutable 64-hex incumbent canonical bundle SHA-256 pin")
	incumbentPayloadSHA := fs.String("incumbent-payload-sha256", "", "immutable 64-hex incumbent payload SHA-256 pin")
	incumbentPubkey := fs.String("incumbent-pubkey", "", "optional 64-hex Ed25519 public key for signed custom incumbent")

	requireRelease := fs.Bool("require-release-eligible", false, "reject local-only corpora and require release-eligible manifest")
	signKeyPath := fs.String("sign-key", "", "optional Ed25519 signing key file path")
	keyID := fs.String("key-id", "", "Ed25519 signer key_id slug when --sign-key is set")
	outDir := fs.String("out-dir", "", "required explicit new private output directory")
	jsonOut := fs.Bool("json", false, "emit canonical JSON summary to stdout")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(*mode) != "build" {
		return fmt.Errorf("unsupported starter --mode %q (supported: build)", *mode)
	}
	if *seed == 0 {
		return errors.New("--seed must be non-zero for deterministic replay")
	}

	asOfUTC, err := parseRequiredUTCTime("--as-of", *asOfStr)
	if err != nil {
		return err
	}

	absOutDir, err := validateNewPrivateStarterOutDir(*outDir)
	if err != nil {
		return err
	}

	incumbent, err := loadVerifiedIncumbentBundle(
		strings.TrimSpace(*incumbentPath),
		strings.TrimSpace(*incumbentBundleSHA),
		strings.TrimSpace(*incumbentPayloadSHA),
		strings.TrimSpace(*incumbentPubkey),
	)
	if err != nil {
		return err
	}

	split, err := loadStarterSplitInput(starterInputFlags{
		splitJSONPath:   strings.TrimSpace(*splitJSONPath),
		obsJSONPath:     strings.TrimSpace(*obsJSONPath),
		historyJSONPath: strings.TrimSpace(*historyJSONPath),
		fromDataDir:     strings.TrimSpace(*fromDataDir),
		datasetID:       strings.TrimSpace(*datasetID),
		sourceClass:     strings.TrimSpace(*sourceClass),
		saltHex:         strings.TrimSpace(*saltHex),
		trainCutoffStr:  strings.TrimSpace(*trainCutoff),
		valCutoffStr:    strings.TrimSpace(*valCutoff),
		seed:            *seed,
	})
	if err != nil {
		return err
	}

	var priv ed25519.PrivateKey
	effKeyID := strings.TrimSpace(*keyID)
	if strings.TrimSpace(*signKeyPath) != "" {
		var loadedKeyID string
		priv, _, loadedKeyID, err = loadSigningKey(*signKeyPath)
		if err != nil {
			return err
		}
		if effKeyID == "" {
			effKeyID = loadedKeyID
		}
		if effKeyID == "" {
			effKeyID = defaultOperatorKeyID
		}
		if !overlay.ValidIdentifierSlug(effKeyID) {
			return fmt.Errorf("invalid effective key_id %q: must match slug policy", effKeyID)
		}
	} else if effKeyID != "" {
		return errors.New("--key-id requires --sign-key")
	}

	res, err := training.BuildStarterCandidate(split, training.StarterBuilderOptions{
		Incumbent:                      incumbent,
		AsOfUTC:                        asOfUTC,
		ExpiresDays:                    *expiresDays,
		Seed:                           *seed,
		BundleVersion:                  strings.TrimSpace(*bundleVersion),
		Source:                         strings.TrimSpace(*candSource),
		SourceRevision:                 strings.TrimSpace(*sourceRevision),
		ExpectedManifestSHA256:         strings.TrimSpace(*manifestSHA),
		ExpectedInputDigest:            strings.TrimSpace(*inputDigest),
		ExpectedIncumbentBundleSHA256:  strings.TrimSpace(*incumbentBundleSHA),
		ExpectedIncumbentPayloadSHA256: strings.TrimSpace(*incumbentPayloadSHA),
		RequireReleaseEligible:         *requireRelease,
		SigningKey:                     priv,
		SignerKeyID:                    effKeyID,
	})
	if err != nil {
		return err
	}

	// Re-verify signed payload path preserves signed-local compatibility checks if signed.
	if len(priv) > 0 {
		if _, err := sealSignedStarterPayload(res.Bundle.StarterPayload, priv, effKeyID); err != nil {
			return err
		}
	}

	bundlePath, provPath, manifestPath, err := writeStarterCandidateOutputs(absOutDir, res)
	if err != nil {
		return err
	}

	summary := starterBuildSummary{
		Action:                 "built_starter_candidate",
		Mode:                   "build",
		OutDir:                 absOutDir,
		BundlePath:             bundlePath,
		ProvenancePath:         provPath,
		SplitManifestPath:      manifestPath,
		DatasetID:              res.Provenance.DatasetID,
		SourceClass:            res.Provenance.SourceClass,
		ReleaseEligible:        res.Provenance.ReleaseEligible,
		BundleVersion:          res.Provenance.BundleVersion,
		CandidateSource:        res.Provenance.CandidateSource,
		AsOfUTC:                res.Provenance.AsOfUTC,
		ExpiresAtUTC:           res.Provenance.ExpiresAtUTC,
		ManifestSHA256:         res.Provenance.ManifestSHA256,
		InputDigest:            res.Provenance.InputDigest,
		IncumbentBundleSHA256:  res.Provenance.IncumbentBundleSHA256,
		IncumbentPayloadSHA256: res.Provenance.IncumbentPayloadSHA256,
		CandidateBundleSHA256:  res.Provenance.CandidateBundleSHA256,
		CandidatePayloadSHA256: res.Provenance.CandidatePayloadSHA256,
		ProvenanceSHA256:       res.Provenance.ProvenanceSHA256,
		Specialists:            res.Provenance.Specialists,
	}

	if *jsonOut {
		return writeJSONLine(stdout, summary)
	}
	fmt.Fprintf(stdout, "%s out_dir=%s source_class=%s release_eligible=%t version=%s source=%s candidate_sha256=%s provenance_sha256=%s\n",
		summary.Action, summary.OutDir, summary.SourceClass, summary.ReleaseEligible,
		summary.BundleVersion, summary.CandidateSource, summary.CandidateBundleSHA256, summary.ProvenanceSHA256)
	fmt.Fprintf(stdout, "digests: manifest_sha256=%s input_digest=%s incumbent_bundle_sha256=%s incumbent_payload_sha256=%s\n",
		summary.ManifestSHA256, summary.InputDigest, summary.IncumbentBundleSHA256, summary.IncumbentPayloadSHA256)
	for _, sp := range summary.Specialists {
		fmt.Fprintf(stdout, "specialist=%s carried=%t fitted=%d unchanged=%d tied_retained=%d roots=%d tasks=%d reason=%q\n",
			sp.Specialist, sp.CarriedForward, sp.FittedRows, sp.UnsupportedRows,
			sp.TiedRetainedRows, sp.TotalTrainRoots, sp.TotalTrainTasks, sp.CarriedForwardReason)
	}
	return nil
}

type starterInputFlags struct {
	splitJSONPath   string
	obsJSONPath     string
	historyJSONPath string
	fromDataDir     string
	datasetID       string
	sourceClass     string
	saltHex         string
	trainCutoffStr  string
	valCutoffStr    string
	seed            uint64
}

func loadStarterSplitInput(in starterInputFlags) (training.StarterSplitResult, error) {
	modes := 0
	for _, s := range []string{in.splitJSONPath, in.obsJSONPath, in.historyJSONPath, in.fromDataDir} {
		if s != "" {
			modes++
		}
	}
	if modes != 1 {
		return training.StarterSplitResult{}, errors.New("exactly one of --split-json, --observations-json, --swarm-history-json, or --from-data-dir is required")
	}

	if in.splitJSONPath != "" {
		if in.datasetID != "" || in.saltHex != "" || in.trainCutoffStr != "" || in.valCutoffStr != "" {
			return training.StarterSplitResult{}, errors.New("--dataset-id, --salt-hex, --train-cutoff, and --val-cutoff cannot be combined with --split-json")
		}
		raw, err := readRegularBoundedFile(in.splitJSONPath, maxStarterInputBytes)
		if err != nil {
			return training.StarterSplitResult{}, err
		}
		var split training.StarterSplitResult
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&split); err != nil {
			return training.StarterSplitResult{}, fmt.Errorf("decode split JSON %s: %w", in.splitJSONPath, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return training.StarterSplitResult{}, fmt.Errorf("decode split JSON %s: unexpected trailing JSON", in.splitJSONPath)
		}
		if err := split.Manifest.Validate(); err != nil {
			return training.StarterSplitResult{}, err
		}
		if in.sourceClass != "" && in.sourceClass != string(split.Manifest.SourceClass) {
			return training.StarterSplitResult{}, fmt.Errorf("%w: --source-class %q conflicts with split manifest %q",
				training.ErrStarterBuilderConflict, in.sourceClass, split.Manifest.SourceClass)
		}
		return split, nil
	}

	sc, err := resolveStarterSourceClass(in.sourceClass, in.fromDataDir != "")
	if err != nil {
		return training.StarterSplitResult{}, err
	}

	var trainCutoff, valCutoff time.Time
	if (in.trainCutoffStr == "") != (in.valCutoffStr == "") {
		return training.StarterSplitResult{}, errors.New("--train-cutoff and --val-cutoff must both be set or both omitted")
	}
	if in.trainCutoffStr != "" {
		if trainCutoff, err = parseRequiredUTCTime("--train-cutoff", in.trainCutoffStr); err != nil {
			return training.StarterSplitResult{}, err
		}
		if valCutoff, err = parseRequiredUTCTime("--val-cutoff", in.valCutoffStr); err != nil {
			return training.StarterSplitResult{}, err
		}
	}

	if in.obsJSONPath != "" {
		if in.saltHex != "" {
			return training.StarterSplitResult{}, errors.New("--salt-hex is not valid with --observations-json")
		}
		raw, err := readRegularBoundedFile(in.obsJSONPath, maxStarterInputBytes)
		if err != nil {
			return training.StarterSplitResult{}, err
		}
		var rows []training.StarterObservationRow
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&rows); err != nil {
			return training.StarterSplitResult{}, fmt.Errorf("decode observations JSON %s: %w", in.obsJSONPath, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return training.StarterSplitResult{}, fmt.Errorf("decode observations JSON %s: unexpected trailing JSON", in.obsJSONPath)
		}
		return training.BuildStarterSplit(rows, training.StarterSplitOptions{
			DatasetID:      in.datasetID,
			SourceClass:    sc,
			TrainCutoffUTC: trainCutoff,
			ValCutoffUTC:   valCutoff,
		})
	}

	salt, err := resolveDeterministicStarterSalt(in.saltHex, in.seed)
	if err != nil {
		return training.StarterSplitResult{}, err
	}
	adapterOpts := StarterAdapterOptions{
		Salt:           salt,
		DatasetID:      in.datasetID,
		SourceClass:    sc,
		TrainCutoffUTC: trainCutoff,
		ValCutoffUTC:   valCutoff,
	}

	if in.historyJSONPath != "" {
		raw, err := readRegularBoundedFile(in.historyJSONPath, maxStarterInputBytes)
		if err != nil {
			return training.StarterSplitResult{}, err
		}
		proj, err := ProjectSwarmHistoryJSON(raw, adapterOpts)
		if err != nil {
			return training.StarterSplitResult{}, err
		}
		return training.BuildStarterSplit(proj.Rows, proj.BuildSplitOptions(adapterOpts))
	}

	proj, err := ProjectDataDirStarterRows(in.fromDataDir, adapterOpts)
	if err != nil {
		return training.StarterSplitResult{}, err
	}
	return training.BuildStarterSplit(proj.Rows, proj.BuildSplitOptions(adapterOpts))
}

func resolveStarterSourceClass(raw string, isLocalDataDir bool) (training.StarterSourceClass, error) {
	if isLocalDataDir {
		if raw == string(training.StarterSourceReleaseEligible) {
			return "", training.ErrLocalOnlyReleaseRejected
		}
		if raw == "" {
			return training.StarterSourceLocalOnly, nil
		}
	}
	if raw == "" {
		return "", errors.New("--source-class (local-only or release-eligible) is required for raw observation inputs")
	}
	sc := training.StarterSourceClass(raw)
	if !sc.Valid() {
		return "", fmt.Errorf("%w: invalid --source-class %q", training.ErrStarterSplitInvalid, raw)
	}
	return sc, nil
}

func resolveDeterministicStarterSalt(saltHex string, seed uint64) ([]byte, error) {
	if saltHex != "" {
		raw, err := hex.DecodeString(saltHex)
		if err != nil {
			return nil, fmt.Errorf("invalid --salt-hex: %w", err)
		}
		if len(raw) < training.MinSaltBytes {
			return nil, fmt.Errorf("%w: --salt-hex must decode to >= %d bytes, got %d", training.ErrInvalidSalt, training.MinSaltBytes, len(raw))
		}
		return raw, nil
	}
	h := sha256.New()
	_, _ = h.Write([]byte("nectere/starter-cli-pseudonym-salt/v1:"))
	var seedBuf [8]byte
	for i := 0; i < 8; i++ {
		seedBuf[i] = byte(seed >> (8 * i))
	}
	_, _ = h.Write(seedBuf[:])
	sum := h.Sum(nil)
	return sum, nil
}

func loadVerifiedIncumbentBundle(
	incumbentPath, expectedBundleSHA, expectedPayloadSHA, pubkeyHex string,
) (*startermemoria.StarterBundle, error) {
	var pins []startermemoria.VerifyOption
	if expectedBundleSHA != "" {
		rawHex, err := decodeHexExact(strings.ToLower(expectedBundleSHA), sha256.Size)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid --incumbent-sha256: %v", training.ErrStarterBuilderConflict, err)
		}
		pins = append(pins, startermemoria.WithPinnedDigest(hex.EncodeToString(rawHex)))
	}
	if expectedPayloadSHA != "" {
		rawHex, err := decodeHexExact(strings.ToLower(expectedPayloadSHA), sha256.Size)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid --incumbent-payload-sha256: %v", training.ErrStarterBuilderConflict, err)
		}
		pins = append(pins, startermemoria.WithPinnedDigest(hex.EncodeToString(rawHex)))
	}
	if pubkeyHex != "" {
		pubRaw, err := decodeHexExact(strings.ToLower(pubkeyHex), ed25519.PublicKeySize)
		if err != nil {
			return nil, fmt.Errorf("invalid --incumbent-pubkey: %v", err)
		}
		pins = append(pins, startermemoria.WithTrustedPublicKey(ed25519.PublicKey(pubRaw)))
	}

	if incumbentPath == "" {
		emb, err := startermemoria.LoadEmbeddedStarterBundle()
		if err != nil {
			return nil, err
		}
		return emb, nil
	}
	raw, err := readRegularBoundedFile(incumbentPath, maxStarterIncumbentFileBytes)
	if err != nil {
		return nil, err
	}
	b, err := startermemoria.ParseStarterBundle(raw, pins...)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", training.ErrStarterBuilderConflict, err)
	}
	if err := b.ValidateSchema(); err != nil {
		return nil, fmt.Errorf("%w: %v", training.ErrStarterBuilderInvalid, err)
	}
	return b, nil
}

func parseRequiredUTCTime(flagName, raw string) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, fmt.Errorf("%w: %s RFC3339 UTC timestamp is required", training.ErrStarterBuilderInvalid, flagName)
	}
	t, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid %s %q: %v", training.ErrStarterBuilderInvalid, flagName, trimmed, err)
	}
	t = t.UTC()
	if t.Unix() <= 0 {
		return time.Time{}, fmt.Errorf("%w: %s must have positive unix timestamp", training.ErrStarterBuilderInvalid, flagName)
	}
	return t, nil
}

func validateNewPrivateStarterOutDir(outDir string) (string, error) {
	trimmed := strings.TrimSpace(outDir)
	if trimmed == "" {
		return "", errors.New("--out-dir is required and must name a new private directory")
	}
	if strings.ContainsRune(trimmed, 0) {
		return "", fmt.Errorf("%w: --out-dir contains null byte", training.ErrPublicSafetyViolation)
	}
	absOut, err := filepath.Abs(filepath.Clean(trimmed))
	if err != nil {
		return "", fmt.Errorf("resolve --out-dir: %w", err)
	}

	if err := checkNoSymlinksInPathHierarchy(absOut); err != nil {
		return "", err
	}

	if _, err := os.Lstat(absOut); err == nil {
		return "", fmt.Errorf("%w: output directory %s already exists (refusing overwrite; must be a new private directory)", os.ErrExist, absOut)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("stat --out-dir %s: %w", absOut, err)
	}

	resolvedOut, err := resolveWithExistingAncestor(absOut)
	if err != nil {
		return "", err
	}
	for _, candidate := range []string{absOut, resolvedOut} {
		if err := rejectProtectedStarterPath(candidate); err != nil {
			return "", err
		}
	}
	return absOut, nil
}

func checkNoSymlinksInPathHierarchy(absPath string) error {
	clean := filepath.Clean(absPath)
	vol := filepath.VolumeName(clean)
	rest := strings.TrimPrefix(clean, vol)
	parts := strings.Split(strings.TrimPrefix(rest, string(filepath.Separator)), string(filepath.Separator))
	cur := vol + string(filepath.Separator)
	for _, part := range parts {
		if part == "" {
			continue
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("lstat %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: output path component %s is a symlink", overlay.ErrSymlinkRejected, cur)
		}
		if cur != clean && !info.IsDir() {
			return fmt.Errorf("output parent path %s is not a directory", cur)
		}
	}
	return nil
}

func resolveWithExistingAncestor(absPath string) (string, error) {
	cur := absPath
	var suffix []string
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				realPath = filepath.Join(realPath, suffix[i])
			}
			return filepath.Clean(realPath), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("resolve ancestor of %s: %w", absPath, err)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(absPath), nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func rejectProtectedStarterPath(p string) error {
	clean := filepath.Clean(p)
	low := strings.ToLower(filepath.ToSlash(clean))
	if strings.HasSuffix(low, ".f32") ||
		strings.Contains(low, "starter_bundle_v1.json") ||
		strings.Contains(low, "targeted_cogitos_v1.json") ||
		strings.Contains(low, "/policy.fari") ||
		strings.Contains(low, "/policy_gen.go") {
		return fmt.Errorf("%w: refusing write to protected model or asset path %s", training.ErrStarterBuilderInvalid, p)
	}

	parts := strings.Split(strings.TrimPrefix(low, "/"), "/")
	for _, seg := range parts {
		switch seg {
		case ".gemini", "sidecars", "plugins", "dag_runner":
			return fmt.Errorf("%w: refusing write inside plugin, sidecar, or host config path %s", training.ErrStarterBuilderInvalid, p)
		}
	}
	if strings.Contains(low, "/.gemini/") || strings.Contains(low, "/.nectere/plugins") {
		return fmt.Errorf("%w: refusing write inside plugin or host config directory %s", training.ErrStarterBuilderInvalid, p)
	}

	for cur := clean; ; {
		for _, marker := range []string{"plugin.json", "sidecar.json"} {
			markerPath := filepath.Join(cur, marker)
			if _, err := os.Lstat(markerPath); err == nil {
				return fmt.Errorf("%w: refusing write inside directory containing %s (%s)", training.ErrStarterBuilderInvalid, marker, cur)
			} else if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: inspect %s: %w", training.ErrStarterBuilderInvalid, markerPath, err)
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}

	for _, dirFn := range []func() string{defaultStarterMemoriaSourceDir, defaultTrainingSourceDir} {
		if srcDir := dirFn(); srcDir != "" {
			if clean == srcDir || strings.HasPrefix(clean, srcDir+string(filepath.Separator)) {
				return fmt.Errorf("%w: refusing write inside source package directory %s", training.ErrStarterBuilderInvalid, p)
			}
		}
	}
	return nil
}

func defaultStarterMemoriaSourceDir() string {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return ""
	}
	dir := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "startermemoria"))
	if realDir, err := filepath.EvalSymlinks(dir); err == nil {
		return filepath.Clean(realDir)
	}
	return dir
}

func defaultTrainingSourceDir() string {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return ""
	}
	dir := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "training"))
	if realDir, err := filepath.EvalSymlinks(dir); err == nil {
		return filepath.Clean(realDir)
	}
	return dir
}

func writeStarterCandidateOutputs(
	absOutDir string,
	res training.StarterCandidateResult,
) (bundlePath, provPath, manifestPath string, err error) {
	if err := ensureDirNonSymlink(filepath.Dir(absOutDir), 0o700); err != nil {
		return "", "", "", err
	}
	if err := os.Mkdir(absOutDir, 0o700); err != nil {
		return "", "", "", fmt.Errorf("create private output directory %s: %w", absOutDir, err)
	}
	cleanupDir := true
	defer func() {
		if cleanupDir {
			_ = os.RemoveAll(absOutDir)
		}
	}()

	info, err := os.Lstat(absOutDir)
	if err != nil {
		return "", "", "", fmt.Errorf("verify output directory %s: %w", absOutDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", "", "", fmt.Errorf("%w: %s is not a real directory", overlay.ErrSymlinkRejected, absOutDir)
	}
	if err := os.Chmod(absOutDir, 0o700); err != nil {
		return "", "", "", fmt.Errorf("chmod 0700 %s: %w", absOutDir, err)
	}

	bundlePath = filepath.Join(absOutDir, starterCandidateFileName)
	provPath = filepath.Join(absOutDir, starterProvenanceFileName)
	manifestPath = filepath.Join(absOutDir, starterSplitManifestFile)

	if err := writePrivateFileAtomic(bundlePath, res.BundleJSON, 0o600, 0o700); err != nil {
		return "", "", "", fmt.Errorf("write %s: %w", bundlePath, err)
	}
	if err := writePrivateFileAtomic(provPath, res.ProvenanceJSON, 0o600, 0o700); err != nil {
		return "", "", "", fmt.Errorf("write %s: %w", provPath, err)
	}
	if err := writePrivateFileAtomic(manifestPath, res.SplitManifestJSON, 0o600, 0o700); err != nil {
		return "", "", "", fmt.Errorf("write %s: %w", manifestPath, err)
	}
	cleanupDir = false
	return bundlePath, provPath, manifestPath, nil
}
