package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
)

func TestTrainDifficultyCLIWithBootstrapJSONAndSQLite(t *testing.T) {
	dir := t.TempDir()
	outF32 := filepath.Join(dir, "difficulty_test.f32")
	jsonPath := filepath.Join(dir, "obs.json")
	dbPath := filepath.Join(dir, "run_history.db")

	if err := os.WriteFile(jsonPath, []byte(`[{"turns":5,"rework":1,"compile_ms":32000,"owned_paths":["a.go","b.go"]}]`), 0o600); err != nil {
		t.Fatalf("write json: %v", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE task_runs (turns INTEGER, compile_ms INTEGER, read_only INTEGER); INSERT INTO task_runs VALUES (1, 400, 1);`); err != nil {
		t.Fatalf("seed sqlite: %v", err)
	}
	_ = db.Close()

	cmd := exec.Command("go", "run", ".",
		"-bootstrap",
		"-json", jsonPath,
		"-db", dbPath,
		"-seed", "42",
		"-epochs", "25",
		"-out", outF32,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("train-difficulty CLI failed: %v\n%s", err, string(out))
	}
	if !strings.Contains(string(out), `"model_sha256"`) || !strings.Contains(string(out), `"samples": 742`) {
		t.Fatalf("unexpected CLI output:\n%s", string(out))
	}

	fi, err := os.Stat(outF32)
	if err != nil || fi.Size() != 4128 {
		t.Fatalf("expected 4128-byte .f32 artifact, got stat=%v err=%v", fi, err)
	}

	verifyCmd := exec.Command("go", "run", ".",
		"-bootstrap",
		"-json", jsonPath,
		"-db", dbPath,
		"-seed", "42",
		"-epochs", "25",
		"-out", outF32,
		"-verify",
	)
	if vOut, vErr := verifyCmd.CombinedOutput(); vErr != nil {
		t.Fatalf("train-difficulty -verify failed: %v\n%s", vErr, string(vOut))
	}
}

func TestTrainDifficultyLocalRuntimeExportSignedPinnedAndErrors(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		_, _ = difficulty.Reload(overlay.WithForceBuiltin(true))
		_, _ = difficulty.Reload()
	})

	repoEmbeddedPath := filepath.Join("..", "..", "difficulty", "difficulty_v1.f32")
	beforeEmbedded, err := os.ReadFile(repoEmbeddedPath)
	if err != nil {
		t.Fatalf("read repo embedded difficulty_v1.f32: %v", err)
	}

	// 1. -local-runtime exports to ~/.config/nectere/models/difficulty_v1.f32 when NECTERE_MODEL_DIR is unset.
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv(overlay.EnvModelDir, "")
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")

	var buf bytes.Buffer
	err = run([]string{"-local-runtime", "-seed", "77", "-epochs", "15"}, &buf)
	if err != nil {
		t.Fatalf("run -local-runtime default home failed: %v", err)
	}
	var rep cliReport
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal report: %v\n%s", err, buf.String())
	}
	wantPath := filepath.Join(homeDir, ".config", "nectere", "models", difficulty.RuntimeModelFilename)
	if rep.LocalRuntimePath != wantPath || rep.Signed {
		t.Fatalf("unexpected unsigned -local-runtime report: %+v", rep)
	}
	if _, statErr := os.Stat(wantPath); statErr != nil {
		t.Fatalf("expected exported model at %s: %v", wantPath, statErr)
	}

	// Verify -local-runtime -verify passes against the exported artifact.
	buf.Reset()
	if err := run([]string{"-local-runtime", "-verify", "-seed", "77", "-epochs", "15"}, &buf); err != nil {
		t.Fatalf("run -local-runtime -verify failed: %v", err)
	}

	// Confirm the checked-in repo embedded difficulty_v1.f32 was NOT modified.
	afterEmbedded, err := os.ReadFile(repoEmbeddedPath)
	if err != nil || !bytes.Equal(beforeEmbedded, afterEmbedded) {
		t.Fatalf("repo embedded difficulty_v1.f32 was mutated by -local-runtime")
	}

	// Verify difficulty.Reload admits the exported model when pinned via ModelPin.
	stPin, err := difficulty.Reload(overlay.WithModelPin(difficulty.RuntimeModelFilename, rep.ModelSHA256))
	if err != nil || !stPin.UsingOverride || stPin.SHA256 != rep.ModelSHA256 {
		t.Fatalf("difficulty.Reload with exported pin failed: st=%+v err=%v", stPin, err)
	}

	// 2. Signed export via -local-runtime -sign-key into custom $NECTERE_MODEL_DIR.
	customDir := t.TempDir()
	t.Setenv(overlay.EnvModelDir, customDir)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	keyPath := filepath.Join(t.TempDir(), "ops.key.json")
	kf := keyFilePayload{
		SchemaVersion:     keyFileSchemaVersion,
		KeyID:             "ops-train-1",
		PublicKeyHex:      hex.EncodeToString(pub),
		PrivateKeySeedHex: hex.EncodeToString(priv.Seed()),
		CreatedAtUnix:     time.Now().UTC().Unix(),
	}
	kfRaw, _ := json.MarshalIndent(kf, "", "  ")
	if err := os.WriteFile(keyPath, kfRaw, 0o600); err != nil {
		t.Fatalf("write keyfile: %v", err)
	}

	buf.Reset()
	err = run([]string{"-local-runtime", "-sign-key", keyPath, "-seed", "99", "-epochs", "15"}, &buf)
	if err != nil {
		t.Fatalf("run -local-runtime -sign-key failed: %v", err)
	}
	var signedRep cliReport
	if err := json.Unmarshal(buf.Bytes(), &signedRep); err != nil {
		t.Fatalf("unmarshal signed report: %v\n%s", err, buf.String())
	}
	if !signedRep.Signed || signedRep.KeyID != "ops-train-1" ||
		signedRep.ManifestPath != filepath.Join(customDir, overlay.F32ManifestFileName) ||
		signedRep.ManifestSHA256 == "" {
		t.Fatalf("unexpected signed -local-runtime report: %+v", signedRep)
	}

	stSig, err := difficulty.Reload(overlay.WithTrustedKey("ops-train-1", pub))
	if err != nil || !stSig.UsingOverride || !stSig.Signed || stSig.SHA256 != signedRep.ModelSHA256 {
		t.Fatalf("difficulty.Reload signed runtime export failed: st=%+v err=%v", stSig, err)
	}

	// 3. Reject conflicting flags and NECTERE_MODEL_DIR=builtin on -local-runtime.
	if err := run([]string{"-local-runtime", "-out", filepath.Join(t.TempDir(), "x.f32")}, &buf); err == nil {
		t.Fatal("expected error combining -local-runtime and -out")
	}
	t.Setenv(overlay.EnvModelDir, "builtin")
	if err := run([]string{"-local-runtime"}, &buf); err == nil {
		t.Fatal("expected error when NECTERE_MODEL_DIR=builtin with -local-runtime")
	}

	// 4. Reject symlink target in customDir.
	symDir := t.TempDir()
	t.Setenv(overlay.EnvModelDir, symDir)
	outside := filepath.Join(t.TempDir(), "outside.f32")
	_ = os.WriteFile(outside, []byte("x"), 0o600)
	if err := os.Symlink(outside, filepath.Join(symDir, difficulty.RuntimeModelFilename)); err == nil {
		if err := run([]string{"-local-runtime", "-epochs", "5"}, &buf); !errors.Is(err, overlay.ErrSymlinkRejected) {
			t.Fatalf("expected symlink rejection on -local-runtime target, got %v", err)
		}
	}
}
