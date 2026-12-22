package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/release"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	code := run(args, &outBuf, &errBuf)
	return code, outBuf.String(), errBuf.String()
}

func TestVersionAndUsage(t *testing.T) {
	code, out, errOut := runCLI(t, "--version")
	if code != 0 || out != "nectere-rel "+activeconv.BinaryVersion+"\n" || errOut != "" {
		t.Fatalf("unexpected --version result: code=%d out=%q err=%q", code, out, errOut)
	}
	code, _, _ = runCLI(t, "unknown-cmd")
	if code == 0 {
		t.Fatal("expected non-zero exit code for unknown subcommand")
	}
}

func TestKeygenPackReproducibleSignVerifyInspect(t *testing.T) {
	tmp := t.TempDir()
	privPath := filepath.Join(tmp, "keys", "release-root.key")
	pubPath := filepath.Join(tmp, "keys", "release-root.pub")

	// 1. Keygen
	code, out, errOut := runCLI(t, "keygen", "--out-priv", privPath, "--out-pub", pubPath, "--json")
	if code != 0 {
		t.Fatalf("keygen failed (%d): %s", code, errOut)
	}
	var kgOut map[string]any
	if err := json.Unmarshal([]byte(out), &kgOut); err != nil {
		t.Fatalf("parse keygen JSON: %v\n%s", err, out)
	}
	privInfo, err := os.Stat(privPath)
	if err != nil || privInfo.Mode().Perm() != 0o600 {
		t.Fatalf("private key mode = %v (err=%v), want 0600", privInfo.Mode().Perm(), err)
	}
	privRaw, err := os.ReadFile(privPath)
	if err != nil {
		t.Fatalf("read private key: %v", err)
	}
	if strings.Contains(out, strings.TrimSpace(string(privRaw))) {
		t.Fatal("keygen output leaked private key material")
	}

	// 2. Pack reproducible tarballs and multi-platform manifest upsert.
	binDir := filepath.Join(tmp, "bin-linux-amd64")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runnerBytes := []byte("#!/bin/sh\necho dag-runner v1.3.0\n")
	supBytes := []byte("#!/bin/sh\necho nectere-sup v1.3.0\n")
	if err := os.WriteFile(filepath.Join(binDir, "dag-runner"), runnerBytes, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "nectere-sup"), supBytes, 0o755); err != nil {
		t.Fatal(err)
	}

	assetsDir := filepath.Join(tmp, "assets")
	if err := os.MkdirAll(filepath.Join(assetsDir, "agents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(assetsDir, "agents", "agent.md"), []byte("# agent\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	tar1 := filepath.Join(tmp, "dist", "nectere-v1.3.0-linux-amd64.tar.gz")
	tar2 := filepath.Join(tmp, "dist", "nectere-v1.3.0-linux-amd64-copy.tar.gz")
	manifestPath := filepath.Join(tmp, "dist", "release-manifest.json")

	code, _, errOut = runCLI(t, "pack",
		"--version", "v1.3.0",
		"--channel", "stable",
		"--git-sha", "abc123def456",
		"--platform", "linux/amd64",
		"--bin-dir", binDir,
		"--assets-dir", assetsDir,
		"--out-tar", tar1,
		"--url", "https://releases.example.com/stable/nectere-v1.3.0-linux-amd64.tar.gz",
		"--manifest", manifestPath,
	)
	if code != 0 {
		t.Fatalf("pack #1 failed (%d): %s", code, errOut)
	}

	// Mutate source mtime and re-pack: tarball bytes MUST be identical.
	future := time.Now().Add(2 * time.Hour)
	_ = os.Chtimes(filepath.Join(binDir, "dag-runner"), future, future)
	_ = os.Chtimes(filepath.Join(assetsDir, "agents", "agent.md"), future, future)

	code, _, errOut = runCLI(t, "pack",
		"--version", "v1.3.0",
		"--channel", "stable",
		"--git-sha", "abc123def456",
		"--platform", "linux/amd64",
		"--bin-dir", binDir,
		"--assets-dir", assetsDir,
		"--out-tar", tar2,
		"--url", "https://releases.example.com/stable/nectere-v1.3.0-linux-amd64.tar.gz",
	)
	if code != 0 {
		t.Fatalf("pack #2 failed (%d): %s", code, errOut)
	}

	b1, err := os.ReadFile(tar1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := os.ReadFile(tar2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("tarballs are not reproducible across runs (len %d vs %d)", len(b1), len(b2))
	}

	// Upsert darwin/arm64 into the same manifest.
	binArm := filepath.Join(tmp, "bin-darwin-arm64")
	if err := os.MkdirAll(binArm, 0o755); err != nil {
		t.Fatal(err)
	}
	armBytes := []byte("#!/bin/sh\necho dag-runner darwin/arm64\n")
	if err := os.WriteFile(filepath.Join(binArm, "dag-runner"), armBytes, 0o755); err != nil {
		t.Fatal(err)
	}
	tarArm := filepath.Join(tmp, "dist", "nectere-v1.3.0-darwin-arm64.tar.gz")
	code, _, errOut = runCLI(t, "pack",
		"--version", "v1.3.0",
		"--channel", "stable",
		"--git-sha", "abc123def456",
		"--platform", "darwin/arm64",
		"--bin-dir", binArm,
		"--out-tar", tarArm,
		"--url", "https://releases.example.com/stable/nectere-v1.3.0-darwin-arm64.tar.gz",
		"--manifest", manifestPath,
	)
	if code != 0 {
		t.Fatalf("pack darwin/arm64 upsert failed (%d): %s", code, errOut)
	}

	// Reject version mismatch when upserting into existing manifest.
	code, _, _ = runCLI(t, "pack",
		"--version", "v9.9.9",
		"--channel", "stable",
		"--git-sha", "abc123def456",
		"--platform", "linux/arm64",
		"--bin-dir", binArm,
		"--out-tar", filepath.Join(tmp, "dist", "mismatch.tar.gz"),
		"--manifest", manifestPath,
	)
	if code == 0 {
		t.Fatal("expected pack upsert with mismatched version to fail")
	}

	// Verify manifest contents & default rollout policy.
	rawManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	m, err := release.ParseManifestJSON(rawManifest)
	if err != nil {
		t.Fatalf("ParseManifestJSON: %v", err)
	}
	if len(m.Platforms) != 2 {
		t.Fatalf("expected 2 platforms, got %d", len(m.Platforms))
	}
	if m.Rollout.Mode != release.RolloutModeGracefulThenRequeue || m.Rollout.DrainTimeoutSec != 180 || m.Rollout.SoakSeconds != 300 {
		t.Fatalf("unexpected default rollout policy: %+v", m.Rollout)
	}
	runnerSum := sha256.Sum256(runnerBytes)
	if got := m.Platforms["linux/amd64"].Binaries["bin/dag-runner"]; got != hex.EncodeToString(runnerSum[:]) {
		t.Fatalf("unexpected bin/dag-runner sha256: got %q, want %x", got, runnerSum)
	}

	// 3. Detached sign (must not mutate manifest) & verify (file path, file: prefix, inline hex).
	sigPath := manifestPath + ".sig"
	beforeSign, _ := os.ReadFile(manifestPath)
	code, _, errOut = runCLI(t, "sign", "--manifest", manifestPath, "--key", privPath, "--out-sig", sigPath)
	if code != 0 {
		t.Fatalf("sign failed (%d): %s", code, errOut)
	}
	afterSign, _ := os.ReadFile(manifestPath)
	if !bytes.Equal(beforeSign, afterSign) {
		t.Fatal("detached sign mutated manifest JSON")
	}

	pubRaw, _ := os.ReadFile(pubPath)
	pubHex := strings.TrimSpace(string(pubRaw))
	for _, pubSpec := range []string{pubPath, "file:" + pubPath, pubHex} {
		code, _, errOut = runCLI(t, "verify",
			"--manifest", manifestPath,
			"--sig", sigPath,
			"--pub", pubSpec,
			"--tarball", tar1,
			"--platform", "linux/amd64",
		)
		if code != 0 {
			t.Fatalf("verify failed with pub=%q (%d): %s", pubSpec, code, errOut)
		}
	}

	// Sign using inline hex key + verify darwin/arm64 tarball.
	sigPath2 := filepath.Join(tmp, "dist", "inline.sig")
	code, _, errOut = runCLI(t, "sign", "--manifest", manifestPath, "--key", strings.TrimSpace(string(privRaw)), "--out-sig", sigPath2)
	if code != 0 {
		t.Fatalf("sign with inline key failed (%d): %s", code, errOut)
	}
	code, _, errOut = runCLI(t, "verify",
		"--manifest", manifestPath,
		"--sig", sigPath2,
		"--pub", pubPath,
		"--tarball", tarArm,
		"--platform", "darwin/arm64",
	)
	if code != 0 {
		t.Fatalf("verify darwin/arm64 failed (%d): %s", code, errOut)
	}

	// 4. Inspect (manifest + tarball, JSON and text).
	code, out, errOut = runCLI(t, "inspect", "--manifest", manifestPath, "--tarball", tar1, "--json")
	if code != 0 {
		t.Fatalf("inspect --json failed (%d): %s", code, errOut)
	}
	var insp map[string]any
	if err := json.Unmarshal([]byte(out), &insp); err != nil {
		t.Fatalf("parse inspect JSON: %v", err)
	}
	if insp["has_detached_sig"] != true || insp["manifest_sha256"] == "" {
		t.Fatalf("unexpected inspect JSON: %+v", insp)
	}

	code, textOut, errOut := runCLI(t, "inspect", "--manifest", manifestPath)
	if code != 0 || !strings.Contains(textOut, "v1.3.0") || !strings.Contains(textOut, "graceful_then_requeue") {
		t.Fatalf("inspect text unexpected (%d): out=%q err=%q", code, textOut, errOut)
	}
}

func TestVerifyTamperAndKeyRejection(t *testing.T) {
	tmp := t.TempDir()
	privPath := filepath.Join(tmp, "root.key")
	pubPath := filepath.Join(tmp, "root.pub")
	otherPriv := filepath.Join(tmp, "other.key")
	otherPub := filepath.Join(tmp, "other.pub")

	if code, _, errOut := runCLI(t, "keygen", "--out-priv", privPath, "--out-pub", pubPath); code != 0 {
		t.Fatalf("keygen 1: %s", errOut)
	}
	if code, _, errOut := runCLI(t, "keygen", "--out-priv", otherPriv, "--out-pub", otherPub); code != 0 {
		t.Fatalf("keygen 2: %s", errOut)
	}

	binDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "dag-runner"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	plat := runtime.GOOS + "/" + runtime.GOARCH
	tarPath := filepath.Join(tmp, "bundle.tar.gz")
	manifestPath := filepath.Join(tmp, "release-manifest.json")
	sigPath := manifestPath + ".sig"

	if code, _, errOut := runCLI(t, "pack",
		"--version", "v1.4.0",
		"--channel", "canary",
		"--git-sha", "feedbeef",
		"--platform", plat,
		"--bin-dir", binDir,
		"--out-tar", tarPath,
		"--manifest", manifestPath,
	); code != 0 {
		t.Fatalf("pack: %s", errOut)
	}
	if code, _, errOut := runCLI(t, "sign", "--manifest", manifestPath, "--key", privPath, "--out-sig", sigPath); code != 0 {
		t.Fatalf("sign: %s", errOut)
	}

	// Baseline succeeds (including default platform detection when --platform omitted).
	if code, _, errOut := runCLI(t, "verify", "--manifest", manifestPath, "--sig", sigPath, "--pub", pubPath, "--tarball", tarPath); code != 0 {
		t.Fatalf("baseline verify failed: %s", errOut)
	}

	// Case 1: Wrong public key rejected.
	if code, _, _ := runCLI(t, "verify", "--manifest", manifestPath, "--sig", sigPath, "--pub", otherPub); code == 0 {
		t.Fatal("expected verify with wrong public key to fail")
	}

	// Case 2: Tampered manifest JSON rejected.
	tamperedManifest := filepath.Join(tmp, "tampered-manifest.json")
	rawM, _ := os.ReadFile(manifestPath)
	mutated := strings.Replace(string(rawM), `"canary"`, `"stable"`, 1)
	_ = os.WriteFile(tamperedManifest, []byte(mutated), 0o644)
	if code, _, _ := runCLI(t, "verify", "--manifest", tamperedManifest, "--sig", sigPath, "--pub", pubPath); code == 0 {
		t.Fatal("expected verify with tampered manifest to fail")
	}

	// Case 3: Tampered signature rejected.
	tamperedSig := filepath.Join(tmp, "tampered.sig")
	rawSig, _ := os.ReadFile(sigPath)
	bSig := bytes.TrimSpace(rawSig)
	if bSig[0] == 'a' {
		bSig[0] = 'b'
	} else {
		bSig[0] = 'a'
	}
	_ = os.WriteFile(tamperedSig, bSig, 0o644)
	if code, _, _ := runCLI(t, "verify", "--manifest", manifestPath, "--sig", tamperedSig, "--pub", pubPath); code == 0 {
		t.Fatal("expected verify with tampered signature to fail")
	}

	// Case 4: Tampered tarball rejected.
	tamperedTar := filepath.Join(tmp, "tampered.tar.gz")
	writeSimpleTarGz(t, tamperedTar, "bin/dag-runner", []byte("#!/bin/sh\necho pwned\n"))
	if code, _, _ := runCLI(t, "verify", "--manifest", manifestPath, "--sig", sigPath, "--pub", pubPath, "--tarball", tamperedTar); code == 0 {
		t.Fatal("expected verify with tampered tarball to fail")
	}

	// Case 5: Missing signature when not embedded rejected fail-closed.
	if code, _, _ := runCLI(t, "verify", "--manifest", manifestPath, "--pub", pubPath); code == 0 {
		t.Fatal("expected verify without signature to fail closed")
	}

	// Case 6: --embed sign + verify without --sig succeeds, and rejects wrong key.
	embedManifest := filepath.Join(tmp, "embed-manifest.json")
	_ = os.WriteFile(embedManifest, rawM, 0o644)
	if code, _, errOut := runCLI(t, "sign", "--manifest", embedManifest, "--key", privPath, "--embed"); code != 0 {
		t.Fatalf("sign --embed failed: %s", errOut)
	}
	if code, _, errOut := runCLI(t, "verify", "--manifest", embedManifest, "--pub", otherPub+","+pubPath, "--tarball", tarPath); code != 0 {
		t.Fatalf("verify embedded with key rotation failed: %s", errOut)
	}
}

func writeSimpleTarGz(t *testing.T, outPath, name string, body []byte) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{
		Name:     name,
		Typeflag: tar.TypeReg,
		Size:     int64(len(body)),
		Mode:     0o755,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatal(err)
	}
	_ = tw.Close()
	_ = gz.Close()
	if err := os.WriteFile(outPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
