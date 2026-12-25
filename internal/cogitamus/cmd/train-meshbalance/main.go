// Command train-meshbalance deterministically trains internal/cogitamus/meshbalance/meshbalance_v1.f32
// from pure-Go synthetic priors and optional JSON/NDJSON observations, and supports
// -local-runtime export to $NECTERE_MODEL_DIR (or ~/.config/nectere/models) without dirtying git.
package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	keyFileSchemaVersion      = "nectere/cogito-signing-key/v1"
	defaultOperatorKeyID      = "local-ops-v1"
	defaultExpiresDays        = 30
	maxExpiresDays            = 3650
	maxKeyFileBytes           = 64 * 1024
	maxFutureClockSkewSeconds = 300
)

type keyFilePayload struct {
	SchemaVersion     string `json:"schema_version"`
	KeyID             string `json:"key_id"`
	PublicKeyHex      string `json:"public_key_hex"`
	PrivateKeySeedHex string `json:"private_key_seed_hex"`
	PrivateKeyHex     string `json:"private_key_hex,omitempty"`
	CreatedAtUnix     int64  `json:"created_at_unix"`
}

type cliReport struct {
	TrainReport
	ManifestPath   string `json:"manifest_path,omitempty"`
	ManifestSHA256 string `json:"manifest_sha256,omitempty"`
	KeyID          string `json:"key_id,omitempty"`
	Signed         bool   `json:"signed,omitempty"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "train-meshbalance: %v\n", err)
		os.Exit(1)
	}
}

type publishHooks struct {
	renameFile       func(oldpath, newpath string) error
	verifyRuntimeDir func(dir, modelName string, opts ...overlay.VerifyOption) ([]byte, overlay.F32LoadStatus, error)
	copyBackup       func(dst io.Writer, src io.Reader) (int64, error)
}

func run(args []string, stdout io.Writer) error {
	return runWithHooks(args, stdout, publishHooks{})
}

func runWithHooks(args []string, stdout io.Writer, hooks publishHooks) error {
	if stdout == nil {
		stdout = io.Discard
	}
	fs := flag.NewFlagSet("train-meshbalance", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	bootstrap := fs.Bool("bootstrap", true, "include pure-Go deterministic synthetic bootstrap dataset")
	jsonPath := fs.String("json", "", "optional JSON array or NDJSON observations path")
	outPath := fs.String("out", filepath.Join("internal", "cogitamus", "meshbalance", meshbalance.ModelFilename), "output .f32 model artifact path")
	localRuntime := fs.Bool("local-runtime", false, "export trained .f32 + .sha256 to $NECTERE_MODEL_DIR (or ~/.config/nectere/models) instead of the repo file")
	runtimeDir := fs.String("runtime-dir", "", "explicit runtime model directory override for -local-runtime")
	signKeyPath := fs.String("sign-key", "", "optional Ed25519 keyfile path to sign <runtime_dir>/manifest.json alongside -local-runtime")
	keyID := fs.String("key-id", "", "optional signer key_id slug for -sign-key")
	expiresDays := fs.Int("expires-days", defaultExpiresDays, "validity lifetime in days for signed runtime manifest")
	seed := fs.Uint64("seed", DefaultTrainSeed, "deterministic training PRNG seed")
	epochs := fs.Int("epochs", DefaultTrainEpochs, "training epochs")
	verify := fs.Bool("verify", false, "verify target artifact bytes match deterministic training without writing")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	outExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "out" {
			outExplicit = true
		}
	})
	signKeyTrim := strings.TrimSpace(*signKeyPath)
	keyIDTrim := strings.TrimSpace(*keyID)
	if *localRuntime && outExplicit {
		return errors.New("-local-runtime cannot be combined with -out")
	}
	if signKeyTrim != "" && !*localRuntime {
		return errors.New("-sign-key requires -local-runtime")
	}
	if keyIDTrim != "" && signKeyTrim == "" {
		return errors.New("-key-id requires -sign-key")
	}
	if *expiresDays < 1 || *expiresDays > maxExpiresDays {
		return fmt.Errorf("-expires-days must be in [1,%d], got %d", maxExpiresDays, *expiresDays)
	}

	var samples []Sample
	if *bootstrap {
		samples = append(samples, DefaultBootstrapSamples()...)
	}
	if strings.TrimSpace(*jsonPath) != "" {
		extra, err := LoadSamplesFromJSON(*jsonPath)
		if err != nil {
			return fmt.Errorf("load json %q: %w", *jsonPath, err)
		}
		samples = append(samples, extra...)
	}
	if len(samples) == 0 {
		return errors.New("0 samples loaded (enable -bootstrap or pass -json)")
	}

	raw, rep, err := TrainModel(samples, TrainConfig{
		Seed:   *seed,
		Epochs: *epochs,
	})
	if err != nil {
		return fmt.Errorf("train failed: %w", err)
	}

	targetPath := strings.TrimSpace(*outPath)
	var resolvedRTDir string
	if *localRuntime {
		dir, err := resolveRuntimeDir(*runtimeDir)
		if err != nil {
			return err
		}
		resolvedRTDir = dir
		targetPath = filepath.Join(dir, meshbalance.ModelFilename)
		rep.LocalRuntime = true
	}

	outRep := cliReport{TrainReport: rep}
	if *verify {
		cur, readErr := readRegularFileNoSymlink(targetPath, overlay.MaxF32ModelBytes)
		if readErr != nil {
			return fmt.Errorf("read %q for verification: %w", targetPath, readErr)
		}
		if !bytes.Equal(cur, raw) {
			return fmt.Errorf("drift detected in %s (want sha256=%s)", targetPath, rep.ModelSHA256)
		}
		outRep.Verified = true
	} else {
		filePerm := os.FileMode(0o644)
		dirPerm := os.FileMode(0o755)
		if *localRuntime {
			filePerm = 0o600
			dirPerm = 0o700
			shaPath := targetPath + ".sha256"
			shaLine := fmt.Sprintf("%s  %s\n", rep.ModelSHA256, meshbalance.ModelFilename)
			files := []stagedFile{
				{dst: targetPath, data: raw, perm: filePerm},
				{dst: shaPath, data: []byte(shaLine), perm: filePerm},
			}

			// Preflight existing runtime directory and manifest before writing any output files.
			var prep *preparedRuntimeManifest
			if signKeyTrim != "" {
				var prepErr error
				prep, prepErr = prepareSignedRuntimeManifest(resolvedRTDir, raw, rep.ModelSHA256, signKeyTrim, keyIDTrim, *expiresDays)
				if prepErr != nil {
					return fmt.Errorf("sign runtime manifest: %w", prepErr)
				}
				files = append(files, stagedFile{dst: prep.path, data: prep.canonBytes, perm: filePerm})
			} else if preErr := preflightExistingManifestSyntax(resolvedRTDir); preErr != nil {
				return fmt.Errorf("preflight runtime manifest: %w", preErr)
			}

			var postVerify func() error
			if prep != nil && !overlay.IsModelDirForcedBuiltin() && !overlay.IsForcedBuiltin() {
				verifyFn := hooks.verifyRuntimeDir
				if verifyFn == nil {
					verifyFn = overlay.LoadF32ModelFromDir
				}
				postVerify = func() error {
					loaded, st, vErr := verifyFn(
						resolvedRTDir,
						meshbalance.ModelFilename,
						overlay.WithTrustedKey(prep.keyID, prep.pub),
						overlay.WithNowUnix(prep.nowUnix),
					)
					if vErr != nil {
						return fmt.Errorf("self-verify runtime manifest: %w", vErr)
					}
					if !st.UsingOverride || !st.Signed || !st.Verified || st.SHA256 != rep.ModelSHA256 || !bytes.Equal(loaded, raw) {
						return fmt.Errorf("self-verify runtime manifest mismatch (override=%t signed=%t verified=%t)", st.UsingOverride, st.Signed, st.Verified)
					}
					return nil
				}
			}

			if err := publishFilesTransactional(files, dirPerm, hooks, postVerify); err != nil {
				return fmt.Errorf("write local runtime outputs: %w", err)
			}
			outRep.SHA256Path = shaPath
			if prep != nil {
				outRep.ManifestPath = prep.path
				outRep.ManifestSHA256 = prep.payloadSHA256
				outRep.KeyID = prep.keyID
				outRep.Signed = true
			}
		} else {
			if err := publishFilesTransactional([]stagedFile{{dst: targetPath, data: raw, perm: filePerm}}, dirPerm, hooks, nil); err != nil {
				return fmt.Errorf("write %q: %w", targetPath, err)
			}
		}
	}
	outRep.OutputPath = targetPath

	enc, err := json.MarshalIndent(outRep, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, string(enc))
	return err
}

func resolveRuntimeDir(explicit string) (string, error) {
	if d := strings.TrimSpace(explicit); d != "" {
		return filepath.Clean(d), nil
	}
	if overlay.IsModelDirForcedBuiltin() {
		return "", fmt.Errorf("%s is forced to builtin; pass -runtime-dir or unset builtin to export local runtime weights", meshbalance.EnvModelDir)
	}
	if dir := overlay.DefaultModelDir(); dir != "" {
		return dir, nil
	}
	return "", errors.New("cannot resolve user home directory for ~/.config/nectere/models; pass -runtime-dir")
}

type preparedRuntimeManifest struct {
	path          string
	canonBytes    []byte
	payloadSHA256 string
	keyID         string
	pub           ed25519.PublicKey
	nowUnix       int64
}

func preflightExistingManifestSyntax(runtimeDir string) error {
	if err := checkDirNotSymlinkIfExists(runtimeDir); err != nil {
		return err
	}
	manPath := filepath.Join(runtimeDir, overlay.F32ManifestFileName)
	existingRaw, readErr := readRegularFileNoSymlink(manPath, overlay.MaxF32ManifestBytes)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			return nil
		}
		return readErr
	}
	existingMan, parseErr := overlay.ParseStrictF32Manifest(existingRaw)
	if parseErr != nil {
		return fmt.Errorf("existing manifest %q is malformed: %w", manPath, parseErr)
	}
	if err := existingMan.ValidateSchema(); err != nil {
		return fmt.Errorf("existing manifest %q failed schema validation: %w", manPath, err)
	}
	if !existingMan.VerifyDigest() {
		return fmt.Errorf("existing manifest %q failed digest verification: %w", manPath, overlay.ErrInvalidBundle)
	}
	return nil
}

func prepareSignedRuntimeManifest(runtimeDir string, modelRaw []byte, modelSHA, signKeyPath, keyID string, expiresDays int) (*preparedRuntimeManifest, error) {
	if err := checkDirNotSymlinkIfExists(runtimeDir); err != nil {
		return nil, err
	}
	priv, pub, loadedKeyID, err := loadSigningKey(signKeyPath)
	if err != nil {
		return nil, err
	}
	effKeyID := strings.TrimSpace(keyID)
	if effKeyID == "" {
		effKeyID = loadedKeyID
	}
	if effKeyID == "" {
		effKeyID = defaultOperatorKeyID
	}
	if !overlay.ValidIdentifierSlug(effKeyID) {
		return nil, fmt.Errorf("invalid key_id %q: must match slug policy", effKeyID)
	}

	nowUnix := time.Now().UTC().Unix()
	createdAtUnix := nowUnix
	expiresAtUnix := nowUnix + int64(expiresDays)*86400
	compatEnv := startermemoria.DefaultCompatEnv()

	manPath := filepath.Join(runtimeDir, overlay.F32ManifestFileName)
	var entries []overlay.F32ManifestEntry
	if existingRaw, readErr := readRegularFileNoSymlink(manPath, overlay.MaxF32ManifestBytes); readErr == nil {
		existingMan, parseErr := overlay.ParseStrictF32Manifest(existingRaw)
		if parseErr != nil {
			return nil, fmt.Errorf("existing manifest %q is malformed: %w", manPath, parseErr)
		}
		if err := existingMan.ValidateSchema(); err != nil {
			return nil, fmt.Errorf("existing manifest %q failed schema validation: %w", manPath, err)
		}
		if !existingMan.VerifyDigest() {
			return nil, fmt.Errorf("existing manifest %q failed digest verification: %w", manPath, overlay.ErrInvalidBundle)
		}
		if existingMan.Source != overlay.SourceSignedLocalOverlay {
			return nil, fmt.Errorf("existing manifest %q has non-signed source %q: %w", manPath, existingMan.Source, overlay.ErrUntrustedBundle)
		}
		if existingMan.KeyID != effKeyID {
			return nil, fmt.Errorf("existing manifest %q key_id %q does not match signer %q: %w", manPath, existingMan.KeyID, effKeyID, overlay.ErrUntrustedBundle)
		}
		if !existingMan.VerifySignature(pub) {
			return nil, fmt.Errorf("existing manifest %q signature verification failed under key_id %q: %w", manPath, effKeyID, overlay.ErrUntrustedBundle)
		}
		for _, e := range existingMan.Models {
			if e.Name != meshbalance.ModelFilename {
				entries = append(entries, e)
			}
		}
		if len(entries) > 0 {
			if !existingMan.CompatEnv.Matches(compatEnv) {
				return nil, fmt.Errorf("existing manifest %q sibling entries have incompatible environment: %w", manPath, overlay.ErrIncompatibleEnv)
			}
			if existingMan.CreatedAtUnix > nowUnix+maxFutureClockSkewSeconds {
				return nil, fmt.Errorf("existing manifest %q has future created_at_unix=%d: %w", manPath, existingMan.CreatedAtUnix, overlay.ErrExpiredBundle)
			}
			if existingMan.ExpiresAtUnix > 0 && nowUnix >= existingMan.ExpiresAtUnix {
				return nil, fmt.Errorf("existing manifest %q is expired (expires_at_unix=%d <= now=%d); refusing to renew sibling entries: %w", manPath, existingMan.ExpiresAtUnix, nowUnix, overlay.ErrExpiredBundle)
			}
			// Never silently advance creation time or extend expiry of sibling entries.
			if existingMan.CreatedAtUnix < createdAtUnix {
				createdAtUnix = existingMan.CreatedAtUnix
			}
			if existingMan.ExpiresAtUnix > 0 && existingMan.ExpiresAtUnix < expiresAtUnix {
				expiresAtUnix = existingMan.ExpiresAtUnix
			}
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return nil, readErr
	}

	entries = append(entries, overlay.F32ManifestEntry{
		Name:    meshbalance.ModelFilename,
		SHA256:  modelSHA,
		Bytes:   int64(len(modelRaw)),
		Version: "local-retrain-" + time.Unix(nowUnix, 0).UTC().Format("20060102-150405"),
	})

	m := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         effKeyID,
			CompatEnv:     compatEnv,
			Models:        entries,
			CreatedAtUnix: createdAtUnix,
			ExpiresAtUnix: expiresAtUnix,
		},
	}
	if err := overlay.SignF32Manifest(&m, priv, effKeyID); err != nil {
		return nil, err
	}
	canon, err := m.CanonicalBytes()
	if err != nil {
		return nil, err
	}
	canon = append(canon, '\n')

	if err := selfVerifyStagedRuntime(modelRaw, canon, modelSHA, effKeyID, pub, nowUnix); err != nil {
		return nil, fmt.Errorf("self-verify staged runtime manifest: %w", err)
	}
	return &preparedRuntimeManifest{
		path:          manPath,
		canonBytes:    canon,
		payloadSHA256: m.PayloadSHA256,
		keyID:         effKeyID,
		pub:           pub,
		nowUnix:       nowUnix,
	}, nil
}

func selfVerifyStagedRuntime(modelRaw, manifestRaw []byte, wantModelSHA, keyID string, pub ed25519.PublicKey, nowUnix int64) error {
	parsed, err := overlay.ParseStrictF32Manifest(manifestRaw)
	if err != nil {
		return err
	}
	if err := parsed.ValidateSchema(); err != nil {
		return err
	}
	if !parsed.VerifyDigest() || !parsed.VerifySignature(pub) {
		return fmt.Errorf("staged manifest signature or digest verification failed: %w", overlay.ErrUntrustedBundle)
	}
	entry, ok := parsed.Entry(meshbalance.ModelFilename)
	if !ok || entry.SHA256 != wantModelSHA || entry.Bytes != int64(len(modelRaw)) {
		return fmt.Errorf("staged manifest entry mismatch for %s: %w", meshbalance.ModelFilename, overlay.ErrInvalidBundle)
	}
	if overlay.IsModelDirForcedBuiltin() || overlay.IsForcedBuiltin() {
		return nil
	}

	stageDir, err := os.MkdirTemp("", "meshbalance-stage-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stageDir)
	if err := os.Chmod(stageDir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(stageDir, meshbalance.ModelFilename), modelRaw, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(stageDir, overlay.F32ManifestFileName), manifestRaw, 0o600); err != nil {
		return err
	}
	loaded, st, err := overlay.LoadF32ModelFromDir(
		stageDir,
		meshbalance.ModelFilename,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(nowUnix),
	)
	if err != nil {
		return err
	}
	if !st.UsingOverride || !st.Signed || !st.Verified || st.SHA256 != wantModelSHA || !bytes.Equal(loaded, modelRaw) {
		return fmt.Errorf("staged runtime verification mismatch (override=%t signed=%t verified=%t)", st.UsingOverride, st.Signed, st.Verified)
	}
	return nil
}

func loadSigningKey(path string) (ed25519.PrivateKey, ed25519.PublicKey, string, error) {
	raw, err := readRegularFileNoSymlink(path, maxKeyFileBytes)
	if err != nil {
		return nil, nil, "", err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil, "", errors.New("empty signing keyfile")
	}
	if trimmed[0] == '{' {
		var kf keyFilePayload
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&kf); err != nil {
			return nil, nil, "", fmt.Errorf("decode signing keyfile: %w", err)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, nil, "", errors.New("trailing bytes in signing keyfile")
		}
		if kf.SchemaVersion != keyFileSchemaVersion {
			return nil, nil, "", fmt.Errorf("unsupported keyfile schema_version %q", kf.SchemaVersion)
		}
		var priv ed25519.PrivateKey
		if seedHex := strings.TrimSpace(kf.PrivateKeySeedHex); seedHex != "" {
			seed, dErr := hex.DecodeString(seedHex)
			if dErr != nil || len(seed) != ed25519.SeedSize {
				return nil, nil, "", errors.New("invalid private_key_seed_hex")
			}
			priv = ed25519.NewKeyFromSeed(seed)
		} else if privHex := strings.TrimSpace(kf.PrivateKeyHex); privHex != "" {
			keyBytes, dErr := hex.DecodeString(privHex)
			if dErr != nil || len(keyBytes) != ed25519.PrivateKeySize {
				return nil, nil, "", errors.New("invalid private_key_hex")
			}
			priv = ed25519.PrivateKey(keyBytes)
		} else {
			return nil, nil, "", errors.New("missing private key material in keyfile")
		}
		pub := priv.Public().(ed25519.PublicKey)
		return priv, pub, strings.TrimSpace(kf.KeyID), nil
	}

	rawKey, err := hex.DecodeString(string(trimmed))
	if err != nil {
		return nil, nil, "", fmt.Errorf("decode hex signing key: %w", err)
	}
	switch len(rawKey) {
	case ed25519.SeedSize:
		priv := ed25519.NewKeyFromSeed(rawKey)
		return priv, priv.Public().(ed25519.PublicKey), "", nil
	case ed25519.PrivateKeySize:
		priv := ed25519.PrivateKey(rawKey)
		return priv, priv.Public().(ed25519.PublicKey), "", nil
	default:
		return nil, nil, "", fmt.Errorf("unexpected ed25519 key length %d", len(rawKey))
	}
}

func readRegularFileNoSymlink(p string, maxBytes int64) ([]byte, error) {
	fi, err := os.Lstat(p)
	if err != nil {
		return nil, err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %w: %s", errSymlink, overlay.ErrSymlinkRejected, p)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", p)
	}
	if fi.Size() > maxBytes {
		return nil, fmt.Errorf("%s exceeds max %d bytes", p, maxBytes)
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s exceeds max %d bytes", p, maxBytes)
	}
	return data, nil
}

func ensureNotSymlinkPath(p string) error {
	fi, err := os.Lstat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %w: %s", errSymlink, overlay.ErrSymlinkRejected, p)
	}
	if fi.IsDir() {
		return fmt.Errorf("%s is a directory", p)
	}
	return nil
}

func checkDirNotSymlinkIfExists(dir string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %w: %s", errSymlink, overlay.ErrSymlinkRejected, dir)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	return nil
}

func ensureDirNonSymlink(dir string, perm os.FileMode) (bool, error) {
	fi, err := os.Lstat(dir)
	if err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("%w: %w: %s", errSymlink, overlay.ErrSymlinkRejected, dir)
		}
		if !fi.IsDir() {
			return false, fmt.Errorf("%s is not a directory", dir)
		}
		return false, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := os.MkdirAll(dir, perm); err != nil {
		return false, err
	}
	return true, nil
}

type stagedFile struct {
	dst  string
	data []byte
	perm os.FileMode
}

func backupExistingFileForRollback(dst, dir string, copyFn func(io.Writer, io.Reader) (int64, error)) (string, bool, error) {
	if copyFn == nil {
		copyFn = io.Copy
	}
	fi, err := os.Lstat(dst)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return "", false, fmt.Errorf("%w: %w: %s", errSymlink, overlay.ErrSymlinkRejected, dst)
	}
	if !fi.Mode().IsRegular() {
		return "", false, fmt.Errorf("%s is not a regular file", dst)
	}

	src, err := os.Open(dst)
	if err != nil {
		return "", false, err
	}
	defer src.Close()

	bak, err := os.CreateTemp(dir, ".meshbalance-bak-*.tmp")
	if err != nil {
		return "", false, err
	}
	bakPath := bak.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = bak.Close()
			_ = os.Remove(bakPath)
		}
	}()

	if _, err := copyFn(bak, src); err != nil {
		return "", false, err
	}
	if err := bak.Chmod(fi.Mode().Perm()); err != nil {
		return "", false, err
	}
	if err := bak.Sync(); err != nil {
		return "", false, err
	}
	if err := bak.Close(); err != nil {
		return "", false, err
	}
	cleanup = false
	return bakPath, true, nil
}

func writeTempStagedFile(dir string, data []byte, perm os.FileMode) (string, error) {
	tmp, err := os.CreateTemp(dir, ".meshbalance-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		return "", err
	}
	if _, err := tmp.Write(data); err != nil {
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	cleanup = false
	return tmpPath, nil
}

func publishFilesTransactional(
	files []stagedFile,
	dirPerm os.FileMode,
	hooks publishHooks,
	postVerify func() error,
) error {
	type prepared struct {
		dst            string
		tmpPath        string
		bakPath        string
		existed        bool
		preserveBackup bool
	}
	renameFn := hooks.renameFile
	if renameFn == nil {
		renameFn = os.Rename
	}

	seen := make(map[string]struct{}, len(files))
	for _, f := range files {
		clean := filepath.Clean(f.dst)
		if _, dup := seen[clean]; dup {
			return fmt.Errorf("duplicate staged destination %s", clean)
		}
		seen[clean] = struct{}{}
		if err := ensureNotSymlinkPath(clean); err != nil {
			return err
		}
		if err := checkDirNotSymlinkIfExists(filepath.Dir(clean)); err != nil {
			return err
		}
	}

	var createdDirs []string
	staged := make([]prepared, 0, len(files))
	committedCount := 0
	committed := false
	rolledBack := false

	rollback := func() error {
		if rolledBack {
			return nil
		}
		rolledBack = true
		var rbErrs []error
		for j := committedCount - 1; j >= 0; j-- {
			s := &staged[j]
			if s.existed {
				if s.bakPath != "" {
					if err := renameFn(s.bakPath, s.dst); err != nil {
						// Retain the sole backup copy on disk if restoring it fails.
						s.preserveBackup = true
						rbErrs = append(rbErrs, fmt.Errorf("restore %s from preserved backup %s: %w", s.dst, s.bakPath, err))
					} else {
						s.bakPath = ""
					}
				}
			} else {
				if err := os.Remove(s.dst); err != nil && !errors.Is(err, os.ErrNotExist) {
					rbErrs = append(rbErrs, fmt.Errorf("remove newly created %s: %w", s.dst, err))
				}
			}
		}
		for i := range staged {
			if staged[i].tmpPath != "" {
				_ = os.Remove(staged[i].tmpPath)
				staged[i].tmpPath = ""
			}
			if staged[i].bakPath != "" && !staged[i].preserveBackup {
				_ = os.Remove(staged[i].bakPath)
				staged[i].bakPath = ""
			}
		}
		for i := len(createdDirs) - 1; i >= 0; i-- {
			_ = os.Remove(createdDirs[i])
		}
		return errors.Join(rbErrs...)
	}

	defer func() {
		if committed {
			for i := range staged {
				if staged[i].bakPath != "" {
					_ = os.Remove(staged[i].bakPath)
					staged[i].bakPath = ""
				}
			}
			return
		}
		_ = rollback()
	}()

	for _, f := range files {
		clean := filepath.Clean(f.dst)
		dir := filepath.Dir(clean)
		created, err := ensureDirNonSymlink(dir, dirPerm)
		if err != nil {
			return err
		}
		if created && !slices.Contains(createdDirs, dir) {
			createdDirs = append(createdDirs, dir)
		}
		bakPath, existed, err := backupExistingFileForRollback(clean, dir, hooks.copyBackup)
		if err != nil {
			return err
		}
		tmpPath, err := writeTempStagedFile(dir, f.data, f.perm)
		if err != nil {
			if bakPath != "" {
				_ = os.Remove(bakPath)
			}
			return err
		}
		staged = append(staged, prepared{
			dst:     clean,
			tmpPath: tmpPath,
			bakPath: bakPath,
			existed: existed,
		})
	}

	for _, s := range staged {
		if err := ensureNotSymlinkPath(s.dst); err != nil {
			return err
		}
	}
	for i := range staged {
		if err := renameFn(staged[i].tmpPath, staged[i].dst); err != nil {
			if rbErr := rollback(); rbErr != nil {
				return errors.Join(err, rbErr)
			}
			return err
		}
		staged[i].tmpPath = ""
		committedCount = i + 1
	}

	if postVerify != nil {
		if err := postVerify(); err != nil {
			if rbErr := rollback(); rbErr != nil {
				return errors.Join(err, rbErr)
			}
			return err
		}
	}

	committed = true
	return nil
}
