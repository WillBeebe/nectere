// Command train-difficulty deterministically trains internal/cogitamus/difficulty/difficulty_v1.f32
// from pure-Go synthetic priors, JSON/NDJSON routing observations, and/or SQLite run history.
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
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/difficultytrain"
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

type cliReport struct {
	difficultytrain.TrainReport
	LocalRuntimePath string `json:"local_runtime_path,omitempty"`
	ManifestPath     string `json:"manifest_path,omitempty"`
	ManifestSHA256   string `json:"manifest_sha256,omitempty"`
	KeyID            string `json:"key_id,omitempty"`
	Signed           bool   `json:"signed,omitempty"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	if stdout == nil {
		stdout = io.Discard
	}
	fs := flag.NewFlagSet("train-difficulty", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		bootstrap    = fs.Bool("bootstrap", true, "include pure-Go deterministic synthetic bootstrap dataset")
		jsonPath     = fs.String("json", "", "optional JSON array or NDJSON observations path")
		dbPath       = fs.String("db", "", "optional SQLite run_history.db path")
		outPath      = fs.String("out", filepath.Join("internal", "cogitamus", "difficulty", "difficulty_v1.f32"), "output .f32 model artifact path")
		localRuntime = fs.Bool("local-runtime", false, "write trained difficulty_v1.f32 to Layer 3 runtime dir ($NECTERE_MODEL_DIR or ~/.config/nectere/models) without modifying git")
		signKeyPath  = fs.String("sign-key", "", "optional Ed25519 keyfile path to sign <runtime_dir>/manifest.json alongside -local-runtime")
		keyID        = fs.String("key-id", "", "optional signer key_id slug for -sign-key")
		expiresDays  = fs.Int("expires-days", defaultExpiresDays, "validity lifetime in days for signed runtime manifest")
		seed         = fs.Uint64("seed", difficultytrain.DefaultDifficultyTrainSeed, "deterministic training PRNG seed")
		epochs       = fs.Int("epochs", difficultytrain.DefaultDifficultyTrainEpochs, "training epochs")
		verify       = fs.Bool("verify", false, "verify output bytes match deterministic training without writing")
	)
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("train-difficulty: %w", err)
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
		return errors.New("train-difficulty: -local-runtime cannot be combined with -out")
	}
	if signKeyTrim != "" && !*localRuntime {
		return errors.New("train-difficulty: -sign-key requires -local-runtime")
	}
	if keyIDTrim != "" && signKeyTrim == "" {
		return errors.New("train-difficulty: -key-id requires -sign-key")
	}
	if *expiresDays < 1 || *expiresDays > maxExpiresDays {
		return fmt.Errorf("train-difficulty: -expires-days must be in [1,%d], got %d", maxExpiresDays, *expiresDays)
	}

	var samples []difficultytrain.DifficultySample
	if *bootstrap {
		samples = append(samples, difficultytrain.DefaultDifficultyBootstrapSamples()...)
	}
	if *jsonPath != "" {
		extra, err := difficultytrain.LoadDifficultySamplesFromJSON(*jsonPath)
		if err != nil {
			return fmt.Errorf("train-difficulty: load json %q: %w", *jsonPath, err)
		}
		samples = append(samples, extra...)
	}
	if *dbPath != "" {
		extra, err := difficultytrain.LoadDifficultySamplesFromSQLite(*dbPath)
		if err != nil {
			return fmt.Errorf("train-difficulty: load sqlite %q: %w", *dbPath, err)
		}
		samples = append(samples, extra...)
	}
	if len(samples) == 0 {
		return errors.New("train-difficulty: 0 samples loaded (enable -bootstrap or pass -json/-db)")
	}

	raw, rep, err := difficultytrain.TrainDifficultyModel(samples, difficultytrain.DifficultyTrainConfig{
		Seed:   *seed,
		Epochs: *epochs,
	})
	if err != nil {
		return fmt.Errorf("train-difficulty: train failed: %w", err)
	}

	targetPath := *outPath
	var runtimeDir string
	if *localRuntime {
		if overlay.IsModelDirForcedBuiltin() {
			return errors.New(`train-difficulty: NECTERE_MODEL_DIR is set to "builtin"; unset or point to a writable directory for -local-runtime`)
		}
		runtimeDir = overlay.DefaultModelDir()
		if runtimeDir == "" {
			return errors.New("train-difficulty: unable to resolve Layer 3 runtime model directory")
		}
		targetPath = filepath.Join(runtimeDir, difficulty.RuntimeModelFilename)
	}

	cliRep := cliReport{TrainReport: rep}

	if *verify {
		cur, readErr := readRegularFileNoSymlink(targetPath, overlay.MaxF32ModelBytes)
		if readErr != nil {
			return fmt.Errorf("train-difficulty: read %q for verification: %w", targetPath, readErr)
		}
		if !bytes.Equal(cur, raw) {
			return fmt.Errorf("train-difficulty: drift detected in %s (want sha256=%s)", targetPath, rep.ModelSHA256)
		}
		if *localRuntime {
			cliRep.LocalRuntimePath = targetPath
		}
	} else {
		if *localRuntime {
			if err := writeFileAtomic(targetPath, raw, 0o600, 0o700); err != nil {
				return fmt.Errorf("train-difficulty: write local runtime %q: %w", targetPath, err)
			}
			cliRep.LocalRuntimePath = targetPath
			if signKeyTrim != "" {
				manPath, manSHA, effKeyID, signErr := writeSignedRuntimeManifest(runtimeDir, rep.ModelSHA256, int64(len(raw)), signKeyTrim, keyIDTrim, *expiresDays)
				if signErr != nil {
					return fmt.Errorf("train-difficulty: sign runtime manifest: %w", signErr)
				}
				cliRep.ManifestPath = manPath
				cliRep.ManifestSHA256 = manSHA
				cliRep.KeyID = effKeyID
				cliRep.Signed = true
			}
		} else {
			if err := writeFileAtomic(targetPath, raw, 0o644, 0o755); err != nil {
				return fmt.Errorf("train-difficulty: write %q: %w", targetPath, err)
			}
		}
	}

	enc, err := json.MarshalIndent(cliRep, "", "  ")
	if err != nil {
		return fmt.Errorf("train-difficulty: marshal report: %w", err)
	}
	_, err = fmt.Fprintln(stdout, string(enc))
	return err
}

func writeSignedRuntimeManifest(runtimeDir, modelSHA string, modelBytes int64, signKeyPath, keyID string, expiresDays int) (string, string, string, error) {
	priv, pub, loadedKeyID, err := loadSigningKey(signKeyPath)
	if err != nil {
		return "", "", "", err
	}
	effKeyID := strings.TrimSpace(keyID)
	if effKeyID == "" {
		effKeyID = loadedKeyID
	}
	if effKeyID == "" {
		effKeyID = defaultOperatorKeyID
	}
	if !overlay.ValidIdentifierSlug(effKeyID) {
		return "", "", "", fmt.Errorf("invalid key_id %q: must match slug policy", effKeyID)
	}

	manPath := filepath.Join(runtimeDir, overlay.F32ManifestFileName)
	var entries []overlay.F32ManifestEntry
	if existingRaw, readErr := readRegularFileNoSymlink(manPath, overlay.MaxF32ManifestBytes); readErr == nil {
		if existingMan, parseErr := overlay.ParseStrictF32Manifest(existingRaw); parseErr == nil {
			for _, e := range existingMan.Models {
				if e.Name != difficulty.RuntimeModelFilename {
					entries = append(entries, e)
				}
			}
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return "", "", "", readErr
	}

	nowUnix := time.Now().UTC().Unix()
	entries = append(entries, overlay.F32ManifestEntry{
		Name:    difficulty.RuntimeModelFilename,
		SHA256:  modelSHA,
		Bytes:   modelBytes,
		Version: "local-retrain-" + time.Unix(nowUnix, 0).UTC().Format("20060102-150405"),
	})

	m := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         effKeyID,
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models:        entries,
			CreatedAtUnix: nowUnix,
			ExpiresAtUnix: nowUnix + int64(expiresDays)*86400,
		},
	}
	if err := overlay.SignF32Manifest(&m, priv, effKeyID); err != nil {
		return "", "", "", err
	}
	canon, err := m.CanonicalBytes()
	if err != nil {
		return "", "", "", err
	}
	canon = append(canon, '\n')
	if err := writeFileAtomic(manPath, canon, 0o600, 0o700); err != nil {
		return "", "", "", err
	}

	// Self-verify round-trip from disk to guarantee runtime loader acceptance.
	if _, _, vErr := overlay.LoadF32ModelFromDir(
		runtimeDir,
		difficulty.RuntimeModelFilename,
		overlay.WithTrustedKey(effKeyID, pub),
		overlay.WithNowUnix(nowUnix),
	); vErr != nil {
		return "", "", "", fmt.Errorf("self-verify runtime manifest: %w", vErr)
	}
	return manPath, m.PayloadSHA256, effKeyID, nil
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

func ensureNotSymlinkPath(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: path is a symlink", overlay.ErrSymlinkRejected)
	}
	if info.IsDir() {
		return errors.New("target path is a directory")
	}
	return nil
}

func ensureDirNonSymlink(dir string, perm os.FileMode) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: directory is a symlink", overlay.ErrSymlinkRejected)
		}
		if !info.IsDir() {
			return errors.New("parent path is not a directory")
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.MkdirAll(dir, perm)
}

func writeFileAtomic(target string, data []byte, filePerm, dirPerm os.FileMode) error {
	if err := ensureNotSymlinkPath(target); err != nil {
		return err
	}
	dir := filepath.Dir(target)
	if err := ensureDirNonSymlink(dir, dirPerm); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".train-difficulty-*.tmp")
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

func readRegularFileNoSymlink(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: symlink rejected", overlay.ErrSymlinkRejected)
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxBytes {
		return nil, errors.New("invalid or out-of-bounds regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes || len(raw) == 0 {
		return nil, errors.New("file size out of bounds")
	}
	return raw, nil
}
