package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

const (
	keyFileSchemaVersion = "nectere/cogito-signing-key/v1"
	defaultOperatorKeyID = "local-ops-v1"
	defaultExpiresDays   = 30
	maxExpiresDays       = 3650
	maxKeyFileBytes      = 64 * 1024
)

type keyFilePayload struct {
	SchemaVersion     string `json:"schema_version"`
	KeyID             string `json:"key_id"`
	PublicKeyHex      string `json:"public_key_hex"`
	PrivateKeySeedHex string `json:"private_key_seed_hex"`
	PrivateKeyHex     string `json:"private_key_hex,omitempty"`
	CreatedAtUnix     int64  `json:"created_at_unix"`
}

type keygenReport struct {
	SchemaVersion      string   `json:"schema_version"`
	KeyID              string   `json:"key_id"`
	PublicKeyHex       string   `json:"public_key_hex"`
	KeyPath            string   `json:"key_path"`
	FariDecisionParams []string `json:"fari_decision_params"`
	FariParamsJSON     string   `json:"fari_params_json"`
}

type overlayVerifyReport struct {
	Status            string                   `json:"status"`
	BundlePath        string                   `json:"bundle_path"`
	SchemaVersion     string                   `json:"schema_version"`
	BundleVersion     string                   `json:"bundle_version"`
	Source            string                   `json:"source"`
	KeyID             string                   `json:"key_id,omitempty"`
	PayloadSHA256     string                   `json:"payload_sha256"`
	BundleSHA256      string                   `json:"bundle_sha256"`
	CompatEnv         startermemoria.CompatEnv `json:"compat_env"`
	CreatedAtUnix     int64                    `json:"created_at_unix"`
	ExpiresAtUnix     int64                    `json:"expires_at_unix,omitempty"`
	Signed            bool                     `json:"signed"`
	HasStarterMemoria bool                     `json:"has_starter_memoria"`
	HasReworkV2       bool                     `json:"has_rework_v2"`
	HasEvidenceCritic bool                     `json:"has_evidence_critic"`
}

type localTrainEmitReport struct {
	ExtractSummary      training.ExtractSummary      `json:"extract_summary"`
	Promotion           training.PromotionDecision   `json:"promotion"`
	ExternalEvaluation  *training.ExternalEvaluation `json:"external_evaluation,omitempty"`
	OverlayPath         string                       `json:"overlay_path,omitempty"`
	Mode                string                       `json:"mode"`
	BundleVersion       string                       `json:"bundle_version,omitempty"`
	Source              string                       `json:"source,omitempty"`
	KeyID               string                       `json:"key_id,omitempty"`
	PayloadSHA256       string                       `json:"payload_sha256,omitempty"`
	BundleSHA256        string                       `json:"bundle_sha256,omitempty"`
	ExpiresAtUnix       int64                        `json:"expires_at_unix,omitempty"`
	HistorySeq          uint64                       `json:"history_seq,omitempty"`
	UsedPromotedWeights bool                         `json:"used_promoted_weights"`
	BaselineExportUsed  bool                         `json:"baseline_export_used"`
	AppliedHistory      bool                         `json:"applied_history"`
}

func runKeygen(keyPath, keyID string, force, jsonOut bool, stdout io.Writer) error {
	cleanPath := strings.TrimSpace(keyPath)
	if cleanPath == "" {
		return errors.New("--keygen requires a non-empty file path")
	}
	resolvedID := strings.TrimSpace(keyID)
	if resolvedID == "" {
		resolvedID = defaultOperatorKeyID
	}
	if !overlay.ValidIdentifierSlug(resolvedID) {
		return fmt.Errorf("invalid --key-id %q: must match slug policy", resolvedID)
	}

	if err := ensureWritableKeyTarget(cleanPath, force); err != nil {
		return err
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return fmt.Errorf("generate ed25519 key: %w", err)
	}
	pubHex := hex.EncodeToString(pub)

	payload := keyFilePayload{
		SchemaVersion:     keyFileSchemaVersion,
		KeyID:             resolvedID,
		PublicKeyHex:      pubHex,
		PrivateKeySeedHex: hex.EncodeToString(priv.Seed()),
		PrivateKeyHex:     hex.EncodeToString(priv),
		CreatedAtUnix:     time.Now().UTC().Unix(),
	}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal keyfile: %w", err)
	}
	raw = append(raw, '\n')

	if err := writePrivateFileAtomic(cleanPath, raw, 0o600, 0o700); err != nil {
		return fmt.Errorf("write keyfile %s: %w", cleanPath, err)
	}

	rep := keygenReport{
		SchemaVersion: keyFileSchemaVersion,
		KeyID:         resolvedID,
		PublicKeyHex:  pubHex,
		KeyPath:       cleanPath,
		FariDecisionParams: []string{
			fmt.Sprintf(`"cogito_trust_pubkey_hex" -> grant "%s" because "trusted local Cogito overlay Ed25519 public key"`, pubHex),
			fmt.Sprintf(`"cogito_trust_key_id"     -> grant "%s" because "trusted local Cogito overlay signer key_id"`, resolvedID),
		},
		FariParamsJSON: fmt.Sprintf(`"cogito_trust_pubkey_hex": %q, "cogito_trust_key_id": %q`, pubHex, resolvedID),
	}

	if jsonOut {
		return writeJSONLine(stdout, rep)
	}

	fmt.Fprintf(stdout, "generated ed25519 cogito signing key (mode 0600): %s\n", rep.KeyPath)
	fmt.Fprintf(stdout, "key_id: %s\n", rep.KeyID)
	fmt.Fprintf(stdout, "public_key_hex: %s\n\n", rep.PublicKeyHex)
	fmt.Fprintf(stdout, "# Fari 2 `decision param` snippet (default taper .fari):\n")
	for _, line := range rep.FariDecisionParams {
		fmt.Fprintf(stdout, "%s\n", line)
	}
	fmt.Fprintf(stdout, "\n# Taper bundle `default.params` JSON snippet (~/.config/nectere/model-tapers/bundle.json):\n")
	fmt.Fprintf(stdout, "\"cogito_trust_pubkey_hex\": %q,\n", rep.PublicKeyHex)
	fmt.Fprintf(stdout, "\"cogito_trust_key_id\": %q\n\n", rep.KeyID)
	fmt.Fprintf(stdout, "# Environment override equivalent:\n")
	fmt.Fprintf(stdout, "export NECTERE_COGITO_TRUST_PUBKEY=%q\n", rep.PublicKeyHex)
	fmt.Fprintf(stdout, "export NECTERE_COGITO_TRUST_KEY_ID=%q\n", rep.KeyID)
	return nil
}

func runVerifyOverlay(bundlePath, trustPubkeyArg, pinSHA256Arg, keyID string, jsonOut bool, stdout io.Writer) error {
	cleanPath := strings.TrimSpace(bundlePath)
	if cleanPath == "" {
		return errors.New("--verify-overlay requires a bundle path")
	}

	raw, err := readRegularBoundedFile(cleanPath, overlay.MaxBundleBytes)
	if err != nil {
		return err
	}

	var opts []overlay.VerifyOption
	trimKeyID := strings.TrimSpace(keyID)
	if trimKeyID != "" && !overlay.ValidIdentifierSlug(trimKeyID) {
		return fmt.Errorf("invalid --key-id %q: must match slug policy", trimKeyID)
	}

	if pubHexes, pErr := parseHex64List(trustPubkeyArg, "--trust-pubkey"); pErr != nil {
		return pErr
	} else {
		for _, pubHex := range pubHexes {
			opts = append(opts, overlay.WithTrustedKeyHex(trimKeyID, pubHex))
		}
	}

	if pinHexes, pErr := parseHex64List(pinSHA256Arg, "--pin-sha256"); pErr != nil {
		return pErr
	} else {
		for _, pinHex := range pinHexes {
			opts = append(opts, overlay.WithPinnedDigest(pinHex))
		}
	}

	opts = append(opts, overlay.WithNowUnix(time.Now().UTC().Unix()))
	bundle, err := overlay.ParseAndVerify(raw, opts...)
	if err != nil {
		return err
	}
	bundleSHA, err := bundle.CanonicalBundleSHA256()
	if err != nil {
		return err
	}

	rep := overlayVerifyReport{
		Status:            "verified",
		BundlePath:        cleanPath,
		SchemaVersion:     bundle.SchemaVersion,
		BundleVersion:     bundle.BundleVersion,
		Source:            bundle.Source,
		KeyID:             bundle.KeyID,
		PayloadSHA256:     bundle.PayloadSHA256,
		BundleSHA256:      bundleSHA,
		CompatEnv:         bundle.CompatEnv,
		CreatedAtUnix:     bundle.CreatedAtUnix,
		ExpiresAtUnix:     bundle.ExpiresAtUnix,
		Signed:            bundle.SignatureEd25519 != "",
		HasStarterMemoria: bundle.StarterMemoria != nil,
		HasReworkV2:       bundle.ReworkV2 != nil,
		HasEvidenceCritic: bundle.EvidenceCritic != nil,
	}

	if jsonOut {
		return writeJSONLine(stdout, rep)
	}

	fmt.Fprintf(stdout, "verified_overlay %s (status=%s schema=%s version=%s source=%s key_id=%s)\n",
		rep.BundlePath, rep.Status, rep.SchemaVersion, rep.BundleVersion, rep.Source, nonEmpty(rep.KeyID))
	fmt.Fprintf(stdout, "digests: payload_sha256=%s bundle_sha256=%s\n", rep.PayloadSHA256, rep.BundleSHA256)
	fmt.Fprintf(stdout, "validity: created_at_unix=%d expires_at_unix=%d compat=%s/%s/%s/%s\n",
		rep.CreatedAtUnix, rep.ExpiresAtUnix,
		rep.CompatEnv.ProtocolFamily, rep.CompatEnv.FeatureSpace, rep.CompatEnv.OSArch, rep.CompatEnv.WorkspaceMode)
	fmt.Fprintf(stdout, "sections: signed=%t starter_memoria=%t rework_v2=%t evidence_critic=%t\n",
		rep.Signed, rep.HasStarterMemoria, rep.HasReworkV2, rep.HasEvidenceCritic)
	return nil
}

type localEmitParams struct {
	dataDir             string
	signKeyPath         string
	emitOverlayPath     string
	keyID               string
	outPath             string
	expiresDays         int
	resamples           int
	seed                uint64
	allowBaselineExport bool
	applyHistory        bool
	jsonOut             bool
}

func runFromDataDirOverlay(p localEmitParams, stdout io.Writer) error {
	if p.expiresDays < 1 || p.expiresDays > maxExpiresDays {
		return fmt.Errorf("--expires-days must be in [1..%d], got %d", maxExpiresDays, p.expiresDays)
	}
	trimKeyID := strings.TrimSpace(p.keyID)
	if trimKeyID != "" && !overlay.ValidIdentifierSlug(trimKeyID) {
		return fmt.Errorf("invalid --key-id %q: must match slug policy", trimKeyID)
	}

	var (
		ds        training.Dataset
		summary   training.ExtractSummary
		counts    training.StarterCountTables
		eval      training.ExternalEvaluation
		hasEval   bool
		promotion training.PromotionDecision
		err       error
	)

	if strings.TrimSpace(p.dataDir) != "" {
		var salt [32]byte
		if _, err := rand.Read(salt[:]); err != nil {
			return fmt.Errorf("generate ephemeral salt: %w", err)
		}
		opts := training.ExtractLocalOptions{
			Salt: salt[:],
		}
		ds, summary, err = training.ExtractDatasetFromDataDir(p.dataDir, opts)
		if err != nil {
			return err
		}
		counts, _, err = training.StarterCountsFromDataDir(p.dataDir, opts)
		if err != nil {
			return err
		}
		if len(ds.Records) > 0 {
			eval, err = training.EvaluateExternalDataset(ds, p.resamples, p.seed)
			if err != nil {
				return err
			}
			hasEval = true
			promotion = training.EvaluatePromotion(eval, 0, 0)
		} else {
			promotion = training.EvaluatePromotion(training.ExternalEvaluation{
				DatasetDigest: summary.DatasetDigest,
				Stats: training.DatasetStats{
					DatasetID:    summary.DatasetID,
					PolicySHA256: training.PolicySourceSHA256(),
				},
			}, 0, 0)
		}
	} else {
		summary = training.ExtractSummary{
			SchemaVersion: training.SchemaVersion,
			DatasetID:     "baseline-export",
			PolicySHA256:  training.PolicySourceSHA256(),
		}
		promotion = training.EvaluatePromotion(training.ExternalEvaluation{
			Stats: training.DatasetStats{
				DatasetID:    summary.DatasetID,
				PolicySHA256: training.PolicySourceSHA256(),
			},
		}, 0, 0)
	}

	rep := localTrainEmitReport{
		ExtractSummary: summary,
		Promotion:      promotion,
		Mode:           "evaluated_local_data",
	}
	if hasEval {
		rep.ExternalEvaluation = &eval
	}

	if strings.TrimSpace(p.emitOverlayPath) == "" {
		if strings.TrimSpace(p.outPath) != "" {
			canon, mErr := json.MarshalIndent(rep, "", "  ")
			if mErr != nil {
				return mErr
			}
			if wErr := writeArtifactFile(p.outPath, append(canon, '\n')); wErr != nil {
				return wErr
			}
		}
		if p.jsonOut {
			return writeJSONLine(stdout, rep)
		}
		printLocalEvalSummary(stdout, rep)
		return nil
	}

	if !promotion.Promotable && !p.allowBaselineExport {
		return fmt.Errorf("promotion gate %s (%s): %s (pass --allow-baseline-export to emit a signed baseline overlay)",
			promotion.Verdict, promotion.Basis, promotion.Reason)
	}

	priv, pub, loadedKeyID, err := loadSigningKey(p.signKeyPath)
	if err != nil {
		return err
	}
	effKeyID := trimKeyID
	if effKeyID == "" {
		effKeyID = loadedKeyID
	}
	if effKeyID == "" {
		effKeyID = defaultOperatorKeyID
	}
	if !overlay.ValidIdentifierSlug(effKeyID) {
		return fmt.Errorf("invalid effective key_id %q: must match slug policy", effKeyID)
	}

	nowUnix := time.Now().UTC().Unix()
	expiresAtUnix := nowUnix + int64(p.expiresDays)*86400

	usedPromoted := promotion.Promotable && hasEval && len(eval.Fit.Weights) == rework.FeatureCountV2
	bundleVersion := fmt.Sprintf("local-%s", time.Unix(nowUnix, 0).UTC().Format("20060102-150405"))
	if !usedPromoted {
		bundleVersion = fmt.Sprintf("local-baseline-%s", time.Unix(nowUnix, 0).UTC().Format("20060102-150405"))
	}

	sb, err := buildSignedStarterBundle(counts, bundleVersion, effKeyID, nowUnix, expiresAtUnix, priv)
	if err != nil {
		return err
	}

	rwModel := rework.DefaultModelV2()
	if usedPromoted {
		var rwWeights rework.FeaturesV2
		copy(rwWeights[:], eval.Fit.Weights)
		rwModel = rework.ModelV2{
			Weights:         rwWeights,
			Temperature:     eval.Fit.Temperature,
			CalibrationBias: eval.Fit.CalibrationBias,
			BaseRate:        eval.Fit.BaseRate,
			PriorScale:      1.0,
			ChecklistBPS:    rework.DefaultChecklistThresholdBPS,
			EffortBPS:       rework.DefaultEffortThresholdBPS,
			Samples:         eval.Stats.GradedTasks,
			Revisions:       eval.Stats.WitnessDefects,
			SchemaVersion:   rework.SchemaVersionV2,
		}
		if err := rework.ValidateModelV2(rwModel); err != nil {
			if !p.allowBaselineExport {
				return fmt.Errorf("promoted rework_v2 failed overlay bounds check: %w", err)
			}
			usedPromoted = false
			rwModel = rework.DefaultModelV2()
		}
	}

	pw := critic.DefaultPanelWeights()
	bundle := overlay.Bundle{
		Payload: overlay.Payload{
			SchemaVersion:  overlay.SchemaVersion,
			BundleVersion:  bundleVersion,
			Source:         overlay.SourceSignedLocalOverlay,
			KeyID:          effKeyID,
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			StarterMemoria: sb,
			ReworkV2:       &rwModel,
			CreatedAtUnix:  nowUnix,
			ExpiresAtUnix:  expiresAtUnix,
		},
	}
	if !usedPromoted {
		bundle.EvidenceCritic = &pw
	}
	if err := overlay.SignBundle(&bundle, priv, effKeyID); err != nil {
		return err
	}

	canon, err := bundle.CanonicalBytes()
	if err != nil {
		return err
	}
	verifyOpts := []overlay.VerifyOption{
		overlay.WithTrustedKey(effKeyID, pub),
		overlay.WithNowUnix(nowUnix),
	}
	verified, err := overlay.ParseAndVerify(canon, verifyOpts...)
	if err != nil {
		return fmt.Errorf("self-verification of signed overlay failed: %w", err)
	}
	bundleSHA, err := verified.CanonicalBundleSHA256()
	if err != nil {
		return err
	}

	emitDest := strings.TrimSpace(p.emitOverlayPath)
	rep.OverlayPath = emitDest
	rep.BundleVersion = verified.BundleVersion
	rep.Source = verified.Source
	rep.KeyID = verified.KeyID
	rep.PayloadSHA256 = verified.PayloadSHA256
	rep.BundleSHA256 = bundleSHA
	rep.ExpiresAtUnix = verified.ExpiresAtUnix
	rep.UsedPromotedWeights = usedPromoted
	rep.BaselineExportUsed = !usedPromoted
	rep.AppliedHistory = p.applyHistory
	if usedPromoted {
		rep.Mode = "promoted_signed_overlay"
	} else {
		rep.Mode = "baseline_signed_overlay"
	}

	if p.applyHistory {
		reason := "baseline overlay export"
		if usedPromoted {
			reason = "promoted local overlay"
		}
		entry, _, err := overlay.ApplyOverlay(emitDest, *verified, "train-targeted-cogitos", reason, verifyOpts...)
		if err != nil {
			return err
		}
		rep.HistorySeq = entry.Seq
	} else {
		if err := ensureNotSymlinkPath(emitDest); err != nil {
			return err
		}
		if err := writePrivateFileAtomic(emitDest, canon, 0o600, 0o700); err != nil {
			return fmt.Errorf("write overlay %s: %w", emitDest, err)
		}
	}

	if p.jsonOut {
		return writeJSONLine(stdout, rep)
	}
	printLocalEvalSummary(stdout, rep)
	action := "emitted_overlay"
	if p.applyHistory {
		action = fmt.Sprintf("applied_overlay seq=%d", rep.HistorySeq)
	}
	fmt.Fprintf(stdout, "%s path=%s mode=%s version=%s key_id=%s expires_at_unix=%d\n",
		action, rep.OverlayPath, rep.Mode, rep.BundleVersion, rep.KeyID, rep.ExpiresAtUnix)
	fmt.Fprintf(stdout, "overlay_digests: payload_sha256=%s bundle_sha256=%s\n", rep.PayloadSHA256, rep.BundleSHA256)
	fmt.Fprintf(stdout, "verify_cmd: train-targeted-cogitos --verify-overlay %q --trust-pubkey %q --pin-sha256 %q\n",
		rep.OverlayPath, hex.EncodeToString(pub), rep.BundleSHA256)
	return nil
}

func buildSignedStarterBundle(
	counts training.StarterCountTables,
	bundleVersion, keyID string,
	nowUnix, expiresAtUnix int64,
	priv ed25519.PrivateKey,
) (*startermemoria.StarterBundle, error) {
	base, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		return nil, fmt.Errorf("load embedded starter bundle: %w", err)
	}
	dur := mergeDurationStarterTable(counts.Duration, base.Duration)
	rw := mergeBinaryStarterTable(counts.ReworkRisk[:], base.ReworkRisk[:])
	wake := mergeBinaryStarterTable(counts.EligibilityWake[:], base.EligibilityWake[:])
	taper := mergeBinaryStarterTable(counts.TaperCache[:], base.TaperCache[:])

	payload := startermemoria.StarterPayload{
		SchemaVersion:   startermemoria.SchemaVersion,
		BundleVersion:   bundleVersion,
		Source:          startermemoria.SourceSignedLocal,
		CompatEnv:       startermemoria.DefaultCompatEnv(),
		CreatedAtUnix:   nowUnix,
		ExpiresAtUnix:   expiresAtUnix,
		Duration:        dur,
		ReworkRisk:      toReworkRiskMatrix(rw),
		EligibilityWake: toEligibilityWakeMatrix(wake),
		TaperCache:      toTaperCacheMatrix(taper),
	}
	return sealSignedStarterPayload(payload, priv, keyID)
}

func sealSignedStarterPayload(
	payload startermemoria.StarterPayload,
	priv ed25519.PrivateKey,
	keyID string,
) (*startermemoria.StarterBundle, error) {
	if payload.Source == startermemoria.SourceEmbeddedPinned {
		return nil, fmt.Errorf("%w: cannot sign external bundle as %q", overlay.ErrInvalidBundle, startermemoria.SourceEmbeddedPinned)
	}
	sb := &startermemoria.StarterBundle{
		StarterPayload: payload,
	}
	if err := sb.Sign(priv, keyID); err != nil {
		return nil, fmt.Errorf("sign starter bundle: %w", err)
	}
	if err := sb.ValidateSchema(); err != nil {
		return nil, fmt.Errorf("validate starter bundle: %w", err)
	}
	return sb, nil
}

func mergeDurationStarterTable(
	counts [startermemoria.DurationContexts][startermemoria.DurationClasses]float64,
	base [startermemoria.DurationContexts][startermemoria.DurationClasses]float64,
) [startermemoria.DurationContexts][startermemoria.DurationClasses]float64 {
	var total float64
	var priorAdded [startermemoria.DurationContexts][startermemoria.DurationClasses]float64
	const priorMass = 2.0
	for i := range counts {
		for k := range counts[i] {
			c := counts[i][k]
			if !math.IsNaN(c) && !math.IsInf(c, 0) && c > 0 {
				total += c
				priorAdded[i][k] = c
			}
			priorAdded[i][k] += priorMass * base[i][k]
		}
	}
	if total <= 0 {
		return base
	}
	fitted := startermemoria.FitAdditiveSoftmaxDuration(priorAdded)
	const minProb = 1e-4
	for i := range fitted {
		var sum float64
		for k := range fitted[i] {
			p := fitted[i][k]
			if math.IsNaN(p) || math.IsInf(p, 0) || p < minProb {
				p = minProb
			}
			if p > 1.0-minProb {
				p = 1.0 - minProb
			}
			fitted[i][k] = p
			sum += p
		}
		if sum <= 0 || math.IsNaN(sum) || math.IsInf(sum, 0) {
			fitted[i] = base[i]
			continue
		}
		for k := range fitted[i] {
			fitted[i][k] /= sum
		}
		if startermemoria.CheckTie(fitted[i][:], startermemoria.TieEpsilon) {
			fitted[i] = base[i]
		}
	}
	return fitted
}

func mergeBinaryStarterTable(counts, base [][2]float64) [][2]float64 {
	const (
		priorMass = 2.0
		minProb   = 1e-4
	)
	out := make([][2]float64, len(base))
	copy(out, base)
	for i := range counts {
		out[i] = mergeBinaryStarterRow(counts[i], base[i], priorMass, minProb)
	}
	return out
}

func mergeBinaryStarterRow(count, base [2]float64, priorMass, minProb float64) [2]float64 {
	c0 := maxFiniteNonNeg(count[0])
	c1 := maxFiniteNonNeg(count[1])
	if c0+c1 <= 0 {
		return base
	}
	m0 := c0 + priorMass*base[0]
	m1 := c1 + priorMass*base[1]
	p0 := m0 / (m0 + m1)
	if p0 < minProb {
		p0 = minProb
	}
	if p0 > 1.0-minProb {
		p0 = 1.0 - minProb
	}
	cand := [2]float64{p0, 1.0 - p0}
	if startermemoria.CheckTie(cand[:], startermemoria.TieEpsilon) {
		return base
	}
	return cand
}

func toReworkRiskMatrix(rows [][2]float64) [startermemoria.ReworkRiskContexts][startermemoria.ReworkRiskClasses]float64 {
	var out [startermemoria.ReworkRiskContexts][startermemoria.ReworkRiskClasses]float64
	copy(out[:], rows)
	return out
}

func toEligibilityWakeMatrix(rows [][2]float64) [startermemoria.EligibilityWakeContexts][startermemoria.EligibilityWakeClasses]float64 {
	var out [startermemoria.EligibilityWakeContexts][startermemoria.EligibilityWakeClasses]float64
	copy(out[:], rows)
	return out
}

func toTaperCacheMatrix(rows [][2]float64) [startermemoria.TaperCacheContexts][startermemoria.TaperCacheClasses]float64 {
	var out [startermemoria.TaperCacheContexts][startermemoria.TaperCacheClasses]float64
	copy(out[:], rows)
	return out
}

func maxFiniteNonNeg(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	return v
}

func ensureWritableKeyTarget(path string, force bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat keyfile %s: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: keyfile path %s is a symlink", overlay.ErrSymlinkRejected, path)
	}
	if info.IsDir() {
		return fmt.Errorf("keyfile path %s is a directory", path)
	}
	if !force {
		return fmt.Errorf("keyfile %s already exists (%w); pass --force to overwrite", path, os.ErrExist)
	}
	return nil
}

func ensureNotSymlinkPath(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: path %s is a symlink", overlay.ErrSymlinkRejected, path)
	}
	if info.IsDir() {
		return fmt.Errorf("target path %s is a directory", path)
	}
	return nil
}

func writePrivateFileAtomic(target string, data []byte, filePerm, dirPerm os.FileMode) error {
	if err := ensureNotSymlinkPath(target); err != nil {
		return err
	}
	dir := filepath.Dir(target)
	if err := ensureDirNonSymlink(dir, dirPerm); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".cogito-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(filePerm); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := ensureNotSymlinkPath(target); err != nil {
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func ensureDirNonSymlink(dir string, perm os.FileMode) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: directory %s is a symlink", overlay.ErrSymlinkRejected, dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("parent path %s is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.MkdirAll(dir, perm)
}

func readRegularBoundedFile(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s", overlay.ErrSymlinkRejected, path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	if info.Size() <= 0 || info.Size() > maxBytes {
		return nil, fmt.Errorf("%s size %d out of bounds (1..%d bytes)", path, info.Size(), maxBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("%s exceeds max %d bytes", path, maxBytes)
	}
	return raw, nil
}

func loadSigningKey(path string) (ed25519.PrivateKey, ed25519.PublicKey, string, error) {
	clean := strings.TrimSpace(path)
	if clean == "" {
		return nil, nil, "", errors.New("--sign-key requires a key file path")
	}
	raw, err := readRegularBoundedFile(clean, maxKeyFileBytes)
	if err != nil {
		return nil, nil, "", err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil, "", fmt.Errorf("signing key %s is empty", clean)
	}
	if trimmed[0] == '{' {
		var kf keyFilePayload
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&kf); err != nil {
			return nil, nil, "", fmt.Errorf("decode signing key %s: invalid format", clean)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, nil, "", fmt.Errorf("decode signing key %s: trailing JSON data", clean)
		}
		if kf.SchemaVersion != keyFileSchemaVersion {
			return nil, nil, "", fmt.Errorf("unsupported signing key schema_version %q", kf.SchemaVersion)
		}
		if strings.TrimSpace(kf.KeyID) != "" && !overlay.ValidIdentifierSlug(strings.TrimSpace(kf.KeyID)) {
			return nil, nil, "", fmt.Errorf("invalid key_id in signing key %s", clean)
		}
		var priv ed25519.PrivateKey
		seedHex := strings.TrimSpace(kf.PrivateKeySeedHex)
		privHex := strings.TrimSpace(kf.PrivateKeyHex)
		switch {
		case seedHex != "":
			seedRaw, dErr := decodeHexExact(seedHex, ed25519.SeedSize)
			if dErr != nil {
				return nil, nil, "", fmt.Errorf("invalid private_key_seed_hex in %s: %w", clean, dErr)
			}
			priv = ed25519.NewKeyFromSeed(seedRaw)
			if privHex != "" {
				fullRaw, fErr := decodeHexExact(privHex, ed25519.PrivateKeySize)
				if fErr != nil || !bytes.Equal(fullRaw, priv) {
					return nil, nil, "", fmt.Errorf("private_key_hex mismatch in %s", clean)
				}
			}
		case privHex != "":
			fullRaw, fErr := decodeHexExact(privHex, ed25519.PrivateKeySize)
			if fErr != nil {
				return nil, nil, "", fmt.Errorf("invalid private_key_hex in %s: %w", clean, fErr)
			}
			priv = ed25519.NewKeyFromSeed(ed25519.PrivateKey(fullRaw).Seed())
			if !bytes.Equal(fullRaw, priv) {
				return nil, nil, "", fmt.Errorf("inconsistent private_key_hex public suffix in %s", clean)
			}
		default:
			return nil, nil, "", fmt.Errorf("signing key %s missing private key material", clean)
		}
		pub := priv.Public().(ed25519.PublicKey)
		if strings.TrimSpace(kf.PublicKeyHex) != "" {
			wantPub, pErr := decodeHexExact(strings.TrimSpace(kf.PublicKeyHex), ed25519.PublicKeySize)
			if pErr != nil || !bytes.Equal(wantPub, pub) {
				return nil, nil, "", fmt.Errorf("public_key_hex does not match private key in %s", clean)
			}
		}
		return priv, pub, strings.TrimSpace(kf.KeyID), nil
	}

	// Fallback: support raw 64-hex Ed25519 seed or 128-hex private key bytes.
	text := string(trimmed)
	switch len(text) {
	case ed25519.SeedSize * 2:
		seedRaw, err := decodeHexExact(text, ed25519.SeedSize)
		if err != nil {
			return nil, nil, "", fmt.Errorf("invalid hex seed in %s: %w", clean, err)
		}
		priv := ed25519.NewKeyFromSeed(seedRaw)
		return priv, priv.Public().(ed25519.PublicKey), "", nil
	case ed25519.PrivateKeySize * 2:
		fullRaw, err := decodeHexExact(text, ed25519.PrivateKeySize)
		if err != nil {
			return nil, nil, "", fmt.Errorf("invalid hex private key in %s: %w", clean, err)
		}
		priv := ed25519.NewKeyFromSeed(ed25519.PrivateKey(fullRaw).Seed())
		if !bytes.Equal(fullRaw, priv) {
			return nil, nil, "", fmt.Errorf("inconsistent Ed25519 key in %s", clean)
		}
		return priv, priv.Public().(ed25519.PublicKey), "", nil
	default:
		return nil, nil, "", fmt.Errorf("unsupported signing key format in %s", clean)
	}
}

func decodeHexExact(s string, wantBytes int) ([]byte, error) {
	if len(s) != wantBytes*2 {
		return nil, fmt.Errorf("expected %d hex chars, got %d", wantBytes*2, len(s))
	}
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != wantBytes {
		return nil, fmt.Errorf("invalid hex encoding")
	}
	return raw, nil
}

func parseHex64List(raw, flagName string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		item := strings.ToLower(strings.TrimSpace(part))
		if item == "" {
			return nil, fmt.Errorf("%s contains empty hex item", flagName)
		}
		if _, err := decodeHexExact(item, sha256.Size); err != nil {
			return nil, fmt.Errorf("%s: %w", flagName, err)
		}
		out = append(out, item)
	}
	return out, nil
}

func writeJSONLine(w io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(append(raw, '\n'))
	return err
}

func printLocalEvalSummary(w io.Writer, rep localTrainEmitReport) {
	s := rep.ExtractSummary
	p := rep.Promotion
	fmt.Fprintf(w, "local_extract dataset=%s roots=%d tasks=%d defects=%d ops_retries_excluded=%d files_scanned=%d symlinks_rejected=%d self_certified_skipped=%d\n",
		s.DatasetID, s.RootClusters, s.GradedTasks, s.WitnessDefects, s.OperationalRetries,
		s.FilesScanned, s.SymlinksRejected, s.SelfCertifiedSkipped)
	fmt.Fprintf(w, "promotion_gate verdict=%s promotable=%t basis=%s observed_roots=%d/%d observed_tasks=%d/%d resamples=%d log_loss_delta=%.4f ci95=[%.4f,%.4f] reason=%q\n",
		p.Verdict, p.Promotable, p.Basis, p.ObservedRoots, p.MinRoots, p.ObservedTasks, p.MinTasks,
		p.BootstrapResamples, p.LogLossDelta, p.LogLossCI95Low, p.LogLossCI95High, p.Reason)
}
