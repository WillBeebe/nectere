package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/modelpack"
)

func TestCLIVerifyAndResolveOffline(t *testing.T) {
	root := t.TempDir()
	bootstrap := []byte("bootstrap-model-payload")
	sum := sha256.Sum256(bootstrap)
	hash := hex.EncodeToString(sum[:])

	embedPath := "internal/cogitamus/plan.f32"
	fullModel := filepath.Join(root, filepath.FromSlash(embedPath))
	if err := os.MkdirAll(filepath.Dir(fullModel), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fullModel, bootstrap, 0o644); err != nil {
		t.Fatal(err)
	}

	baseOverlay := filepath.Join(root, "internal", "mcp", "schedgen", "overlay.json")
	if err := os.MkdirAll(filepath.Dir(baseOverlay), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baseOverlay, []byte(`{"Replace":{"internal/mcp/fari_embed.go":""}}`), 0o644); err != nil {
		t.Fatal(err)
	}

	lf := modelpack.Lockfile{
		SchemaVersion: modelpack.SchemaVersion,
		Models: []modelpack.Entry{
			{
				EmbedPath:       embedPath,
				SHA256:          hash,
				Bytes:           int64(len(bootstrap)),
				URL:             "",
				ModelVersion:    "bootstrap-v1",
				BootstrapSHA256: hash,
			},
		},
	}
	lockData, err := json.MarshalIndent(lf, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(root, "models.lock.json")
	if err := os.WriteFile(lockPath, lockData, 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"verify", "-lock", lockPath, "-root", root}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("verify failed (code=%d): stderr=%s", code, stderr.String())
	}

	outOverlay := filepath.Join(root, ".cache", "models", "overlay.json")
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{
		"resolve",
		"-lock", lockPath,
		"-root", root,
		"-cache", filepath.Join(root, ".cache", "models"),
		"-base-overlay", baseOverlay,
		"-out", outOverlay,
		"-offline",
		"-json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("resolve failed (code=%d): stderr=%s", code, stderr.String())
	}

	var res modelpack.Resolution
	if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
		t.Fatalf("parse json output: %v (raw=%s)", err, stdout.String())
	}
	if len(res.Entries) != 1 || res.Entries[0].Source != modelpack.SourceBootstrap {
		t.Fatalf("unexpected resolution entries: %+v", res.Entries)
	}
	if v, ok := res.Replace["internal/mcp/fari_embed.go"]; !ok || v != "" {
		t.Fatalf("base overlay entry missing: %+v", res.Replace)
	}

	// Conflicting absolute path in base overlay must fail CLI resolve.
	conflictOverlay := filepath.Join(root, "conflict-overlay.json")
	conflictJSON, err := json.Marshal(modelpack.GoOverlay{Replace: map[string]string{
		filepath.ToSlash(filepath.Join(root, "internal", "cogitamus", "plan.f32")): "other.f32",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(conflictOverlay, conflictJSON, 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{
		"resolve",
		"-lock", lockPath,
		"-root", root,
		"-cache", filepath.Join(root, ".cache", "models"),
		"-base-overlay", conflictOverlay,
		"-out", outOverlay,
		"-offline",
	}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("expected non-zero exit code on absolute overlay collision, got 0")
	}

	// Unexpected positional arguments must fail CLI verify with exit code 2.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"verify", "-lock", lockPath, "-root", root, "extra"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("expected exit code 2 for extra positional arg, got %d", code)
	}
}
