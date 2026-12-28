package buildbroker

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type tarTestEntry struct {
	name     string
	typeflag byte
	mode     int64
	body     []byte
	linkname string
}

func buildTestTar(t *testing.T, useGzip bool, entries []tarTestEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	var tw *tar.Writer
	var gw *gzip.Writer
	if useGzip {
		gw = gzip.NewWriter(&buf)
		tw = tar.NewWriter(gw)
	} else {
		tw = tar.NewWriter(&buf)
	}

	for _, ent := range entries {
		tf := ent.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		mode := ent.mode
		if mode == 0 {
			if tf == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		hdr := &tar.Header{
			Name:     ent.name,
			Typeflag: tf,
			Mode:     mode,
			Size:     int64(len(ent.body)),
			Linkname: ent.linkname,
			Format:   tar.FormatPAX,
		}
		if tf != tar.TypeReg && tf != tar.TypeRegA {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("WriteHeader(%q): %v", ent.name, err)
		}
		if len(ent.body) > 0 && (tf == tar.TypeReg || tf == tar.TypeRegA) {
			if _, err := tw.Write(ent.body); err != nil {
				t.Fatalf("Write(%q): %v", ent.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	if gw != nil {
		if err := gw.Close(); err != nil {
			t.Fatalf("gzip Close: %v", err)
		}
	}
	return buf.Bytes()
}

func TestSandboxZeroInternalDeps(t *testing.T) {
	fset := token.NewFileSet()
	for _, fname := range []string{"broker.go", "validation.go", "fingerprint.go", "receipt.go", "sandbox_runner.go"} {
		f, err := parser.ParseFile(fset, fname, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", fname, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2") {
				t.Fatalf("%s must have zero internal package deps, found %q", fname, p)
			}
			if strings.Contains(p, "modernc.org/sqlite") {
				t.Fatalf("%s must not directly import %q", fname, p)
			}
		}
	}
}

func TestEd25519ReceiptV1CompatibilityAndBundleDigests(t *testing.T) {
	t.Setenv(EnvSandboxRemoteGoCacheRoot, t.TempDir())
	priv, pub, err := GenerateSigningKeyPair()
	if err != nil {
		t.Fatalf("GenerateSigningKeyPair: %v", err)
	}

	// 1. Existing v1 receipt without InputBundleSHA256 or OutputArtifactSHA256.
	v1 := ExecutionReceipt{
		Domain:        ExecutionReceiptDomain,
		RunnerID:      "sandbox-v1",
		WorkspaceKey:  "/repo/v1",
		BaseCommitSHA: "deadbeef",
		TreeSHA256:    strings.Repeat("a", 64),
		CommandArgv:   []string{"go", "test", "-p", "2", "./..."},
		ExitCode:      0,
		StdoutSHA256:  strings.Repeat("b", 64),
		StdoutTail:    "ok\n",
		DurationMs:    12,
		TimestampUTC:  time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC),
	}
	canonicalV1, err := v1.CanonicalSigningBytes()
	if err != nil {
		t.Fatalf("v1 CanonicalSigningBytes: %v", err)
	}
	if bytes.Contains(canonicalV1, []byte("input_bundle_sha256")) || bytes.Contains(canonicalV1, []byte("output_artifact_sha256")) {
		t.Fatalf("v1 canonical signing bytes must omit empty bundle/output fields: %s", string(canonicalV1))
	}
	signedV1, err := SignExecutionReceipt(priv, v1)
	if err != nil {
		t.Fatalf("SignExecutionReceipt(v1): %v", err)
	}
	if err := VerifyExecutionReceipt(signedV1, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(v1): %v", err)
	}
	wireV1, err := json.Marshal(signedV1)
	if err != nil {
		t.Fatal(err)
	}
	var decodedV1 ExecutionReceipt
	if err := json.Unmarshal(wireV1, &decodedV1); err != nil {
		t.Fatal(err)
	}
	if err := VerifyExecutionReceipt(decodedV1, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(v1 JSON): %v", err)
	}

	// 2. Receipt with valid InputBundleSHA256 + OutputArtifactSHA256.
	inSum := sha256.Sum256([]byte("input-bundle"))
	outSum := sha256.Sum256([]byte("output-artifact"))
	inHex := hex.EncodeToString(inSum[:])
	outHex := hex.EncodeToString(outSum[:])

	v2 := v1.Clone()
	v2.InputBundleSHA256 = inHex
	v2.OutputArtifactSHA256 = outHex
	signedV2, err := SignExecutionReceipt(priv, v2)
	if err != nil {
		t.Fatalf("SignExecutionReceipt(v2): %v", err)
	}
	if err := VerifyExecutionReceipt(signedV2, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(v2): %v", err)
	}
	clonedV2 := signedV2.Clone()
	if clonedV2.InputBundleSHA256 != inHex || clonedV2.OutputArtifactSHA256 != outHex {
		t.Fatalf("Clone did not preserve bundle digests: %+v", clonedV2)
	}

	wireV2, err := json.Marshal(signedV2)
	if err != nil {
		t.Fatal(err)
	}
	var decodedV2 ExecutionReceipt
	if err := json.Unmarshal(wireV2, &decodedV2); err != nil {
		t.Fatal(err)
	}
	if err := VerifyExecutionReceipt(decodedV2, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(v2 JSON): %v", err)
	}

	// 3. Tamper rejection for valid-hex mutations (signature failure) and malformed digests (validation failure).
	tamperIn := signedV2.Clone()
	tamperIn.InputBundleSHA256 = flipFirstHexChar(tamperIn.InputBundleSHA256)
	if err := VerifyExecutionReceipt(tamperIn, pub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("1-byte InputBundleSHA256 tamper expected ErrInvalidSignature, got %v", err)
	}

	tamperOut := signedV2.Clone()
	tamperOut.OutputArtifactSHA256 = flipFirstHexChar(tamperOut.OutputArtifactSHA256)
	if err := VerifyExecutionReceipt(tamperOut, pub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("1-byte OutputArtifactSHA256 tamper expected ErrInvalidSignature, got %v", err)
	}

	stripped := signedV2.Clone()
	stripped.OutputArtifactSHA256 = ""
	if err := VerifyExecutionReceipt(stripped, pub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("stripped OutputArtifactSHA256 expected ErrInvalidSignature, got %v", err)
	}

	badDigests := []string{
		strings.Repeat("A", 64), // uppercase
		strings.Repeat("a", 63), // too short
		strings.Repeat("a", 65), // too long
		strings.Repeat("g", 64), // non-hex
		" " + strings.Repeat("a", 63),
	}
	for _, bad := range badDigests {
		rIn := signedV2.Clone()
		rIn.InputBundleSHA256 = bad
		if err := rIn.ValidateFields(); !errors.Is(err, ErrInvalidReceipt) {
			t.Fatalf("bad InputBundleSHA256 %q expected ErrInvalidReceipt, got %v", bad, err)
		}
		rOut := signedV2.Clone()
		rOut.OutputArtifactSHA256 = bad
		if err := rOut.ValidateFields(); !errors.Is(err, ErrInvalidReceipt) {
			t.Fatalf("bad OutputArtifactSHA256 %q expected ErrInvalidReceipt, got %v", bad, err)
		}
	}
}

func flipFirstHexChar(s string) string {
	if s[0] == '0' {
		return "1" + s[1:]
	}
	return "0" + s[1:]
}

func TestSandboxBundleSafety(t *testing.T) {
	badCases := []struct {
		name      string
		bundleTar []byte
		maxBytes  int64
		maxFiles  int
	}{
		{
			name:      "empty_bundle",
			bundleTar: nil,
		},
		{
			name:      "corrupt_tar",
			bundleTar: []byte("not-a-valid-tar-archive"),
		},
		{
			name:      "corrupt_gzip",
			bundleTar: []byte{0x1f, 0x8b, 0x08, 0x00, 0xde, 0xad, 0xbe, 0xef},
		},
		{
			name: "dotdot_escape",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "../escape.txt", body: []byte("pwn")},
			}),
		},
		{
			name: "nested_dotdot_escape",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "sub/../../escape.txt", body: []byte("pwn")},
			}),
		},
		{
			name: "absolute_path",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "/etc/passwd", body: []byte("pwn")},
			}),
		},
		{
			name: "backslash_traversal",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: `sub\..\escape.txt`, body: []byte("pwn")},
			}),
		},
		{
			name: "escaping_relative_symlink",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "escape_link", typeflag: tar.TypeSymlink, linkname: "../outside"},
			}),
		},
		{
			name: "escaping_bounce_symlink",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "sub/bounce", typeflag: tar.TypeSymlink, linkname: "../../work/file.txt"},
			}),
		},
		{
			name: "absolute_symlink",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "abs_link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
			}),
		},
		{
			name: "chained_symlink_loop",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "a", typeflag: tar.TypeSymlink, linkname: "b"},
				{name: "b", typeflag: tar.TypeSymlink, linkname: "a"},
			}),
		},
		{
			name: "chained_symlink_prefix_loop",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "a", typeflag: tar.TypeSymlink, linkname: "b/c"},
				{name: "b", typeflag: tar.TypeSymlink, linkname: "a/d"},
			}),
		},
		{
			name: "chained_escaping_symlink_via_root_alias",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "a/b/c/root", typeflag: tar.TypeSymlink, linkname: "../../.."},
				{name: "escape", typeflag: tar.TypeSymlink, linkname: "a/b/c/root/../../../etc/passwd"},
			}),
		},
		{
			name: "chained_escaping_symlink_reverse_order",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "escape", typeflag: tar.TypeSymlink, linkname: "a/b/c/root/../../../etc/passwd"},
				{name: "a/b/c/root", typeflag: tar.TypeSymlink, linkname: "../../.."},
			}),
		},
		{
			name: "chained_escaping_symlink_named_go_mod",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "a/b/c/root", typeflag: tar.TypeSymlink, linkname: "../../.."},
				{name: "go.mod", typeflag: tar.TypeSymlink, linkname: "a/b/c/root/../../../etc/passwd"},
			}),
		},
		{
			name: "chained_escaping_symlink_nested_bounce",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "sub/up", typeflag: tar.TypeSymlink, linkname: ".."},
				{name: "escape", typeflag: tar.TypeSymlink, linkname: "sub/up/../outside"},
			}),
		},
		{
			name: "chained_escaping_symlink_multi_hop_dot_alias",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "d1/d2/s1", typeflag: tar.TypeSymlink, linkname: "../s2"},
				{name: "d1/s2", typeflag: tar.TypeSymlink, linkname: "../s3"},
				{name: "s3", typeflag: tar.TypeSymlink, linkname: "."},
				{name: "escape", typeflag: tar.TypeSymlink, linkname: "d1/d2/s1/../etc/passwd"},
			}),
		},
		{
			name: "write_through_symlink_ancestor",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "sub", typeflag: tar.TypeDir},
				{name: "dirlink", typeflag: tar.TypeSymlink, linkname: "sub"},
				{name: "dirlink/pwn.txt", body: []byte("pwn")},
			}),
		},
		{
			name: "hardlink_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "a.txt", body: []byte("ok")},
				{name: "b.txt", typeflag: tar.TypeLink, linkname: "a.txt"},
			}),
		},
		{
			name: "fifo_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "pipe.fifo", typeflag: tar.TypeFifo, mode: 0o644},
			}),
		},
		{
			name: "char_device_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "null_dev", typeflag: tar.TypeChar, mode: 0o644},
			}),
		},
		{
			name: "block_device_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "blk_dev", typeflag: tar.TypeBlock, mode: 0o644},
			}),
		},
		{
			name: "setuid_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "suid.bin", mode: 0o4755, body: []byte("x")},
			}),
		},
		{
			name: "setgid_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "sgid.bin", mode: 0o2755, body: []byte("x")},
			}),
		},
		{
			name: "oversized_bytes_rejected",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "big.bin", body: bytes.Repeat([]byte("A"), 256)},
			}),
			maxBytes: 128,
		},
		{
			name: "oversized_gzip_rejected",
			bundleTar: buildTestTar(t, true, []tarTestEntry{
				{name: "big.bin", body: bytes.Repeat([]byte("B"), 4096)},
			}),
			maxBytes: 128,
		},
		{
			name: "max_files_exceeded",
			bundleTar: buildTestTar(t, false, []tarTestEntry{
				{name: "f1.txt", body: []byte("1")},
				{name: "f2.txt", body: []byte("2")},
				{name: "f3.txt", body: []byte("3")},
			}),
			maxFiles: 2,
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			maxB := tc.maxBytes
			if maxB <= 0 {
				maxB = DefaultSandboxMaxBundleBytes
			}
			maxF := tc.maxFiles
			if maxF <= 0 {
				maxF = DefaultSandboxMaxFiles
			}
			workDir := t.TempDir()
			err := extractSandboxBundle(workDir, tc.bundleTar, maxB, maxF)
			if !errors.Is(err, ErrSandboxBundleInvalid) {
				t.Fatalf("extractSandboxBundle(%s) expected ErrSandboxBundleInvalid, got %v", tc.name, err)
			}
			if _, lerr := os.Lstat(filepath.Join(workDir, "escape")); lerr == nil {
				t.Fatalf("extractSandboxBundle(%s) left escaping symlink on disk", tc.name)
			}

			// Also verify SandboxExecutor.Run rejects via ErrSandboxBundleInvalid when Linux + unshare binary exist.
			if runtime.GOOS == "linux" {
				if _, lpErr := exec.LookPath(DefaultSandboxUnshareBinary); lpErr == nil {
					ex, exErr := NewSandboxExecutor(SandboxConfig{
						MaxBundleBytes: maxB,
						MaxFiles:       maxF,
					})
					if exErr != nil {
						t.Fatalf("NewSandboxExecutor: %v", exErr)
					}
					_, _, runErr := ex.Run(context.Background(), SandboxRunRequest{
						BundleTar: tc.bundleTar,
						Argv:      []string{"go", "version"},
					})
					if !errors.Is(runErr, ErrSandboxBundleInvalid) {
						t.Fatalf("Run(%s) expected ErrSandboxBundleInvalid, got %v", tc.name, runErr)
					}
				}
			}
		})
	}

	// Valid .tar.gz with subdirectory and safe intra-bundle relative and chained symlinks.
	goodBundle := buildTestTar(t, true, []tarTestEntry{
		{name: ".", typeflag: tar.TypeDir, mode: 0o755},
		{name: "sub", typeflag: tar.TypeDir, mode: 0o755},
		{name: "sub/nested", typeflag: tar.TypeDir, mode: 0o755},
		{name: "sub/hello.txt", body: []byte("hello-sandbox\n"), mode: 0o644},
		{name: "sub/nested/deep.txt", body: []byte("deep-ok\n"), mode: 0o644},
		{name: "run.sh", body: []byte("#!/bin/sh\n"), mode: 0o755},
		{name: "hello.link", typeflag: tar.TypeSymlink, linkname: "sub/hello.txt"},
		{name: "dir", typeflag: tar.TypeSymlink, linkname: "sub/nested"},
		{name: "alias.link", typeflag: tar.TypeSymlink, linkname: "dir/../nested/deep.txt"},
		{name: "sub/up", typeflag: tar.TypeSymlink, linkname: ".."},
		{name: "up_alias.link", typeflag: tar.TypeSymlink, linkname: "sub/up/sub/nested/deep.txt"},
	})
	goodWork := t.TempDir()
	if err := extractSandboxBundle(goodWork, goodBundle, DefaultSandboxMaxBundleBytes, DefaultSandboxMaxFiles); err != nil {
		t.Fatalf("extractSandboxBundle(good): %v", err)
	}
	got, err := os.ReadFile(filepath.Join(goodWork, "hello.link"))
	if err != nil || string(got) != "hello-sandbox\n" {
		t.Fatalf("read intra-bundle symlink: got %q err=%v", string(got), err)
	}
	gotDeep, err := os.ReadFile(filepath.Join(goodWork, "alias.link"))
	if err != nil || string(gotDeep) != "deep-ok\n" {
		t.Fatalf("read safe chained symlink alias.link: got %q err=%v", string(gotDeep), err)
	}
	gotUp, err := os.ReadFile(filepath.Join(goodWork, "up_alias.link"))
	if err != nil || string(gotUp) != "deep-ok\n" {
		t.Fatalf("read safe chained symlink up_alias.link: got %q err=%v", string(gotUp), err)
	}
	st, err := os.Stat(filepath.Join(goodWork, "run.sh"))
	if err != nil || st.Mode().Perm() != 0o755 {
		t.Fatalf("run.sh perms = %v err=%v, want 0755", st.Mode().Perm(), err)
	}
}

func TestSandboxOutputAndManifestChainedSymlinkSafety(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlinks required")
	}

	parentDir := t.TempDir()
	workDir := filepath.Join(parentDir, "work")
	if err := os.MkdirAll(filepath.Join(workDir, "a", "b", "c"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(workDir, "sub", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(parentDir, "outside.txt")
	if err := os.WriteFile(outsideFile, []byte("secret-outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	decoyFile := filepath.Join(workDir, "outside.txt")
	if err := os.WriteFile(decoyFile, []byte("decoy-inside"), 0o644); err != nil {
		t.Fatal(err)
	}
	nestedFile := filepath.Join(workDir, "sub", "nested", "ok.txt")
	if err := os.WriteFile(nestedFile, []byte("nested-ok"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink("../../..", filepath.Join(workDir, "a", "b", "c", "root")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a/b/c/root/../outside.txt", filepath.Join(workDir, "escape.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(workDir, "sub", "up")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("sub/up/../../outside.txt", filepath.Join(workDir, "decoy_bypass.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".", filepath.Join(workDir, "self_root")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("sub/nested", filepath.Join(workDir, "dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("dir/../nested/ok.txt", filepath.Join(workDir, "safe_chain.txt")); err != nil {
		t.Fatal(err)
	}

	for _, escName := range []string{"escape.txt", "decoy_bypass.txt", "self_root"} {
		_, _, err := readSandboxOutputArtifact(workDir, escName, 4096)
		if !errors.Is(err, ErrSandboxOutputMissing) || !errors.Is(err, ErrPathTraversal) {
			t.Fatalf("readSandboxOutputArtifact(%s) expected ErrSandboxOutputMissing+ErrPathTraversal, got %v", escName, err)
		}
	}

	gotBytes, gotSum, err := readSandboxOutputArtifact(workDir, "safe_chain.txt", 4096)
	if err != nil {
		t.Fatalf("readSandboxOutputArtifact(safe_chain.txt) failed: %v", err)
	}
	wantSum := sha256.Sum256([]byte("nested-ok"))
	if string(gotBytes) != "nested-ok" || gotSum != hex.EncodeToString(wantSum[:]) {
		t.Fatalf("safe_chain.txt got (%q, %s), want (%q, %x)", string(gotBytes), gotSum, "nested-ok", wantSum)
	}

	if runtime.GOOS != "linux" {
		return
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required for runtime chained symlink sandbox tests")
	}

	t.Setenv(EnvSandboxRemoteGoCacheRoot, t.TempDir())
	priv, pub, err := GenerateSigningKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(t.TempDir(), "unshare-chain.log")
	shim := writeMockUnshareShim(t, logPath, false)
	ex, err := NewSandboxExecutor(SandboxConfig{
		RunnerID:      "chain-tester",
		SignerPriv:    priv,
		UnshareBinary: shim,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Runtime-created chained escaping symlink for OutputRelPath must fail closed.
	escBundle := buildTestTar(t, false, []tarTestEntry{
		{name: "run.py", body: []byte(`import os, pathlib
pathlib.Path("a/b/c").mkdir(parents=True, exist_ok=True)
os.symlink("../../..", "a/b/c/root")
os.symlink("a/b/c/root/../../../etc/passwd", "escape.bin")
`)},
	})
	_, _, escErr := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar:     escBundle,
		Argv:          []string{"python3", "run.py"},
		OutputRelPath: "escape.bin",
	})
	if !errors.Is(escErr, ErrSandboxOutputMissing) || !errors.Is(escErr, ErrPathTraversal) {
		t.Fatalf("runtime chained escaping output expected ErrSandboxOutputMissing+ErrPathTraversal, got %v", escErr)
	}

	// Runtime-created sub/up/../../decoy.bin must fail closed even when workDir/decoy.bin exists.
	decoyBundle := buildTestTar(t, false, []tarTestEntry{
		{name: "run.py", body: []byte(`import os, pathlib
pathlib.Path("sub").mkdir(parents=True, exist_ok=True)
pathlib.Path("decoy.bin").write_bytes(b"decoy")
os.symlink("..", "sub/up")
os.symlink("sub/up/../../decoy.bin", "out.bin")
`)},
	})
	_, _, decoyErr := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar:     decoyBundle,
		Argv:          []string{"python3", "run.py"},
		OutputRelPath: "out.bin",
	})
	if !errors.Is(decoyErr, ErrSandboxOutputMissing) || !errors.Is(decoyErr, ErrPathTraversal) {
		t.Fatalf("runtime decoy bypass output expected ErrSandboxOutputMissing+ErrPathTraversal, got %v", decoyErr)
	}

	// Runtime-created escaping go.mod symlink must not read host /etc/passwd in outer ComputePkgClosureHash,
	// and runtime-created FIFO must not block outer TreeSHA256 computation.
	goModBundle := buildTestTar(t, false, []tarTestEntry{
		{name: "run.py", body: []byte(`import os, pathlib
deep = pathlib.Path("a/b/c/d/e/f/g/h/i/j")
deep.mkdir(parents=True, exist_ok=True)
os.symlink("../../../../../../../../../..", deep / "root")
os.symlink("a/b/c/d/e/f/g/h/i/j/root/../../../../../../../../../../etc/passwd", "go.mod")
os.mkfifo("pipe.fifo")
pathlib.Path("out.txt").write_bytes(b"safe-out")
`)},
	})
	argv := []string{"python3", "run.py"}
	receipt, outBytes, runErr := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar:     goModBundle,
		Argv:          argv,
		OutputRelPath: "out.txt",
	})
	if runErr != nil {
		t.Fatalf("Run with runtime escaping go.mod and FIFO failed: %v", runErr)
	}
	if string(outBytes) != "safe-out" {
		t.Fatalf("outBytes = %q, want safe-out", string(outBytes))
	}
	if err := VerifyExecutionReceipt(receipt, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt: %v", err)
	}
	emptyClosure, err := ComputePkgClosureHash(context.Background(), t.TempDir(), argv)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.PkgClosureHash != emptyClosure {
		t.Fatalf("PkgClosureHash = %q, expected safe empty-manifest hash %q (must not read escaping go.mod)", receipt.PkgClosureHash, emptyClosure)
	}
}

func TestSandboxCommandEnvAndOutputPathValidation(t *testing.T) {
	ex, err := NewSandboxExecutor(SandboxConfig{
		RunnerID: "test-validator",
	})
	if err != nil {
		t.Fatalf("NewSandboxExecutor: %v", err)
	}
	validTar := buildTestTar(t, false, []tarTestEntry{
		{name: "ok.txt", body: []byte("ok")},
	})

	badArgvs := [][]string{
		nil,
		{"sh", "-c", "id"},
		{"bash", "-c", "id"},
		{"curl", "https://example.com"},
		{"/usr/bin/python3", "-V"},
		{"./go", "version"},
		{"go", "test", "../escape"},
	}
	for _, argv := range badArgvs {
		_, _, rErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar: validTar,
			Argv:      argv,
		})
		if rErr == nil {
			t.Fatalf("expected disallowed argv %v to fail closed", argv)
		}
	}

	forbiddenEnvs := []map[string]string{
		{"GOROOT": "/tmp/evil"},
		{"LD_PRELOAD": "/tmp/evil.so"},
		{"LD_LIBRARY_PATH": "/tmp/evil"},
		{"LD_ORIGIN_PATH": "/tmp/evil"},
		{"DYLD_INSERT_LIBRARIES": "/tmp/evil.dylib"},
		{"DYLD_LIBRARY_PATH": "/tmp/evil"},
		{"GIT_SSH": "/tmp/evil"},
		{"GIT_SSH_COMMAND": "sh"},
		{"BASH_ENV": "/tmp/evil.sh"},
		{"ENV": "/tmp/evil.sh"},
		{"PATH": "/tmp/evil/bin"},
		{"HOME": "/tmp/evil-home"},
		{"TMPDIR": "/tmp/evil-tmp"},
		{"GOCACHE": "/tmp/evil-gocache"},
		{"GOMODCACHE": "/tmp/evil-mod"},
		{"GOPROXY": "https://attacker.invalid"},
		{"GOENV": "/tmp/evil.env"},
		{"GOTOOLCHAIN": "go1.99.0"},
		{"CGO_CFLAGS": "-fplugin=/tmp/evil.so"},
		{"NODE_OPTIONS": "--require=/tmp/evil.js"},
		{"PYTHONPATH": "/tmp/evil"},
		{"BAD=KEY": "1"},
	}
	for _, envMap := range forbiddenEnvs {
		_, _, rErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar: validTar,
			Argv:      []string{"go", "version"},
			ExtraEnv:  envMap,
		})
		if !errors.Is(rErr, ErrForbiddenEnv) {
			t.Fatalf("ExtraEnv %v expected ErrForbiddenEnv, got %v", envMap, rErr)
		}
	}

	badOutputs := []string{
		"../outside",
		"/etc/passwd",
		"sub/../../etc/passwd",
		`sub\out.txt`,
		"dir/",
		".",
	}
	for _, outPath := range badOutputs {
		_, _, rErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar:     validTar,
			Argv:          []string{"go", "version"},
			OutputRelPath: outPath,
		})
		if !errors.Is(rErr, ErrSandboxOutputMissing) || !errors.Is(rErr, ErrPathTraversal) {
			t.Fatalf("OutputRelPath %q expected ErrSandboxOutputMissing+ErrPathTraversal, got %v", outPath, rErr)
		}
	}
}

func TestSandboxUnavailableFailClosed(t *testing.T) {
	validTar := buildTestTar(t, false, []tarTestEntry{
		{name: "hello.txt", body: []byte("hi")},
	})

	// 1. Missing UnshareBinary must fail closed with ErrSandboxUnavailable (no unsandboxed fallback).
	exMissing, err := NewSandboxExecutor(SandboxConfig{
		UnshareBinary: filepath.Join(t.TempDir(), "does-not-exist-unshare"),
	})
	if err != nil {
		t.Fatalf("NewSandboxExecutor: %v", err)
	}
	_, _, err = exMissing.Run(context.Background(), SandboxRunRequest{
		BundleTar: validTar,
		Argv:      []string{"go", "version"},
	})
	if !errors.Is(err, ErrSandboxUnavailable) {
		t.Fatalf("missing UnshareBinary expected ErrSandboxUnavailable, got %v", err)
	}

	if runtime.GOOS != "linux" {
		return
	}

	// 2. Fake unshare failing with EPERM on userns creation must wrap ErrSandboxUnavailable.
	fakeUnshare := filepath.Join(t.TempDir(), "unshare-perm-denied")
	script := "#!/bin/sh\necho 'unshare: unshare failed: Operation not permitted' >&2\nexit 1\n"
	if err := os.WriteFile(fakeUnshare, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	exBlocked, err := NewSandboxExecutor(SandboxConfig{
		UnshareBinary: fakeUnshare,
	})
	if err != nil {
		t.Fatalf("NewSandboxExecutor(fakeBlocked): %v", err)
	}
	_, _, err = exBlocked.Run(context.Background(), SandboxRunRequest{
		BundleTar: validTar,
		Argv:      []string{"go", "version"},
	})
	if !errors.Is(err, ErrSandboxUnavailable) {
		t.Fatalf("blocked unshare expected ErrSandboxUnavailable, got %v", err)
	}
	if !strings.Contains(err.Error(), "Operation not permitted") {
		t.Fatalf("expected stderr wrapped in error, got: %v", err)
	}
}

func TestSandboxSignerKeyCustodyInOuterProcess(t *testing.T) {
	outerKeyDir := filepath.Join(t.TempDir(), "outer-custody")
	if err := os.MkdirAll(outerKeyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(outerKeyDir, "broker_ed25519.key")
	priv, pub, err := LoadOrCreateSigningKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey: %v", err)
	}
	info, err := os.Stat(keyPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("keyPath mode = %v err=%v, want 0600", info.Mode().Perm(), err)
	}
	if _, badErr := NewSandboxExecutor(SandboxConfig{SignerPriv: ed25519.PrivateKey([]byte("too-short"))}); !errors.Is(badErr, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for short SignerPriv, got %v", badErr)
	}

	vendorDir := t.TempDir()
	ex, err := NewSandboxExecutor(SandboxConfig{
		SignerPriv:     priv,
		VendorCacheDir: vendorDir,
	})
	if err != nil {
		t.Fatalf("NewSandboxExecutor: %v", err)
	}
	if !bytes.Equal(ex.PublicKey(), pub) {
		t.Fatal("executor PublicKey does not match persisted keypair")
	}

	tmpHome := filepath.Join(t.TempDir(), "home")
	tmpDir := filepath.Join(t.TempDir(), "tmp")
	tmpGoCache := filepath.Join(tmpHome, ".cache", "go-build")
	workDir := t.TempDir()
	envList, err := ex.buildSandboxEnv(workDir, tmpHome, tmpDir, tmpGoCache, nil)
	if err != nil {
		t.Fatalf("buildSandboxEnv: %v", err)
	}
	seedHex := hex.EncodeToString(priv.Seed())
	privHex := hex.EncodeToString(priv)
	joinedEnv := strings.Join(envList, "\n")
	for _, secret := range []string{seedHex, privHex, keyPath, outerKeyDir} {
		if strings.Contains(joinedEnv, secret) {
			t.Fatalf("sandbox env leaked outer custody material %q", secret)
		}
	}
}

func TestSandboxLiveUnshareExecutionAndNetworkIsolation(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("linux-only test (got %s)", runtime.GOOS)
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required for live unshare network isolation test")
	}

	// Start a TCP listener in the outer parent network namespace.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()
	var outerAccepted atomic.Int32
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			outerAccepted.Add(1)
			_ = c.Close()
		}
	}()
	tcpPort := ln.Addr().(*net.TCPAddr).Port

	// Persist Ed25519 signing key strictly in a restricted outer directory (0700 dir / 0600 key).
	outerDir := filepath.Join(t.TempDir(), "outer-keys")
	if err := os.MkdirAll(outerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(outerDir, "signer.key")
	priv, pub, err := LoadOrCreateSigningKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey: %v", err)
	}
	seedHex := hex.EncodeToString(priv.Seed())

	// Poison outer parent environment to verify SandboxExecutor scrubs it completely.
	canaryVal := "outer-secret-canary-value"
	t.Setenv("SANDBOX_PARENT_CANARY", canaryVal)
	t.Setenv("LD_PRELOAD", "/nonexistent/outer-evil.so")

	pyScript := fmt.Sprintf(`import hashlib, os, pathlib, socket, sys

env_dump = "\n".join(f"{k}={v}" for k, v in os.environ.items())
assert %q not in os.environ, "parent canary env leaked"
assert "LD_PRELOAD" not in os.environ, "LD_PRELOAD leaked"
assert %q not in env_dump, "signer seed hex leaked into env"
assert %q not in env_dump, "outer key path leaked into env"
assert not os.path.exists("signer.key"), "signer key copied into workdir"

for target in [("127.0.0.1", %d), ("1.1.1.1", 80)]:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(1.0)
    try:
        s.connect(target)
        s.close()
        sys.stderr.write(f"unexpected TCP connect success to {target}\n")
        sys.exit(99)
    except OSError:
        s.close()

out_dir = pathlib.Path("out")
out_dir.mkdir(parents=True, exist_ok=True)
payload = b"isolated-witness-enclave-artifact\n"
(out_dir / "result.bin").write_bytes(payload)
print("sandbox-tcp-blocked-ok", hashlib.sha256(payload).hexdigest())
`, "SANDBOX_PARENT_CANARY", seedHex, keyPath, tcpPort)

	bundle := buildTestTar(t, true, []tarTestEntry{
		{name: "probe.py", body: []byte(pyScript), mode: 0o644},
	})
	wantBundleSum := sha256.Sum256(bundle)
	wantBundleHex := hex.EncodeToString(wantBundleSum[:])

	ex, err := NewSandboxExecutor(SandboxConfig{
		RunnerID:     "enclave-live",
		WorkspaceKey: "live-netns-test",
		SignerPriv:   priv,
	})
	if err != nil {
		t.Fatalf("NewSandboxExecutor: %v", err)
	}

	receipt, outBytes, err := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar:     bundle,
		Argv:          []string{"python3", "probe.py"},
		OutputRelPath: "out/result.bin",
	})
	if errors.Is(err, ErrSandboxUnavailable) {
		if outerAccepted.Load() != 0 {
			t.Fatalf("outer TCP listener accepted %d connections despite ErrSandboxUnavailable", outerAccepted.Load())
		}
		if len(receipt.Signature) != 0 || outBytes != nil {
			t.Fatalf("ErrSandboxUnavailable must not return a signed receipt or output bytes")
		}
		t.Logf("live unshare unavailable on host kernel/container: %v", err)
		t.Skipf("skipping live unshare netns test: host kernel/sandbox blocks user namespaces: %v", err)
	}
	if err != nil {
		t.Fatalf("live sandbox Run failed: %v (tail=%q)", err, receipt.StdoutTail)
	}

	if outerAccepted.Load() != 0 {
		t.Fatalf("outer TCP listener accepted %d connections from inside isolated netns", outerAccepted.Load())
	}
	if receipt.ExitCode != 0 {
		t.Fatalf("unexpected ExitCode=%d tail=%q", receipt.ExitCode, receipt.StdoutTail)
	}
	if err := VerifyExecutionReceipt(receipt, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt: %v", err)
	}
	wantArtifact := []byte("isolated-witness-enclave-artifact\n")
	wantOutSum := sha256.Sum256(wantArtifact)
	wantOutHex := hex.EncodeToString(wantOutSum[:])

	if !bytes.Equal(outBytes, wantArtifact) {
		t.Fatalf("output bytes = %q, want %q", string(outBytes), string(wantArtifact))
	}
	if receipt.InputBundleSHA256 != wantBundleHex {
		t.Fatalf("InputBundleSHA256 = %q, want %q", receipt.InputBundleSHA256, wantBundleHex)
	}
	if receipt.OutputArtifactSHA256 != wantOutHex {
		t.Fatalf("OutputArtifactSHA256 = %q, want %q", receipt.OutputArtifactSHA256, wantOutHex)
	}

	// Empty OutputRelPath binds OutputArtifactSHA256 = InputBundleSHA256.
	receiptNoOut, bytesNoOut, err := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar: bundle,
		Argv:      []string{"python3", "probe.py"},
	})
	if err != nil {
		t.Fatalf("live Run(empty OutputRelPath): %v", err)
	}
	if bytesNoOut != nil || receiptNoOut.OutputArtifactSHA256 != wantBundleHex {
		t.Fatalf("expected nil bytes and OutputArtifactSHA256==InputBundleSHA256, got bytes=%d out=%q", len(bytesNoOut), receiptNoOut.OutputArtifactSHA256)
	}
	if err := VerifyExecutionReceipt(receiptNoOut, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(empty OutputRelPath): %v", err)
	}

	// Non-zero exit returns ErrSandboxExecutionFailed AND signed receipt with ExitCode == 7.
	failReceipt, failOut, failErr := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar: bundle,
		Argv:      []string{"python3", "-c", "import sys; print('fail-marker'); sys.exit(7)"},
	})
	if !errors.Is(failErr, ErrSandboxExecutionFailed) {
		t.Fatalf("non-zero exit expected ErrSandboxExecutionFailed, got %v", failErr)
	}
	if failOut != nil || failReceipt.ExitCode != 7 {
		t.Fatalf("expected nil output and ExitCode=7, got out=%v ExitCode=%d", failOut, failReceipt.ExitCode)
	}
	if err := VerifyExecutionReceipt(failReceipt, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(non-zero): %v", err)
	}

	// Escaping symlink created inside sandbox for OutputRelPath must fail closed.
	_, _, escErr := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar:     bundle,
		Argv:          []string{"python3", "-c", `import os; os.symlink("/etc/passwd", "escape.txt")`},
		OutputRelPath: "escape.txt",
	})
	if !errors.Is(escErr, ErrSandboxOutputMissing) {
		t.Fatalf("escaping output symlink expected ErrSandboxOutputMissing, got %v", escErr)
	}
}

func writeMockUnshareShim(t *testing.T, logPath string, failMountProc bool) string {
	t.Helper()
	shimPath := filepath.Join(t.TempDir(), "mock-unshare")
	procBlock := ""
	if failMountProc {
		procBlock = `
		--mount-proc)
			echo "unshare: mount /proc failed: Operation not permitted" >&2
			exit 1
			;;`
	} else {
		procBlock = `
		--mount-proc)
			shift
			;;`
	}
	script := fmt.Sprintf(`#!/bin/sh
set -eu
printf 'ARGS:' >> %q
for a in "$@"; do
	printf ' %%s' "$a" >> %q
done
printf '\n' >> %q
while [ "$#" -gt 0 ]; do
	case "$1" in
		--user|--map-root-user|--net|--pid|--fork)
			shift
			;;%s
		--)
			shift
			break
			;;
		-*)
			echo "unexpected flag $1" >&2
			exit 2
			;;
		*)
			break
			;;
	esac
done
exec "$@"
`, logPath, logPath, logPath, procBlock)
	if err := os.WriteFile(shimPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock unshare shim: %v", err)
	}
	return shimPath
}

func TestSandboxExecutorOrchestrationWithMockUnshare(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("linux-only test (got %s)", runtime.GOOS)
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required for mock unshare orchestration test")
	}

	outerDir := filepath.Join(t.TempDir(), "outer-keys")
	if err := os.MkdirAll(outerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(outerDir, "signer.key")
	priv, pub, err := LoadOrCreateSigningKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey: %v", err)
	}
	seedHex := hex.EncodeToString(priv.Seed())

	vendorDir := filepath.Join(t.TempDir(), "vendor-ro")
	if err := os.MkdirAll(vendorDir, 0o555); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(vendorDir, 0o755) }()

	t.Setenv("SANDBOX_PARENT_SECRET", "must-be-scrubbed")
	t.Setenv("GOROOT", "/tmp/poisoned-goroot")
	t.Setenv(EnvSandboxRemoteGoCacheRoot, t.TempDir())

	t.Run("full_receipt_custody_and_vendor_cache", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "unshare.log")
		shim := writeMockUnshareShim(t, logPath, false)
		stickyRoot := t.TempDir()

		ex, err := NewSandboxExecutor(SandboxConfig{
			RunnerID:          "enclave-mock",
			WorkspaceKey:      "ws-custody",
			BaseCommitSHA:     "abc123",
			SignerPriv:        priv,
			VendorCacheDir:    vendorDir,
			RemoteGoCacheRoot: stickyRoot,
			MaxOutputBytes:    4096,
			UnshareBinary:     shim,
		})
		if err != nil {
			t.Fatalf("NewSandboxExecutor: %v", err)
		}

		pyCode := fmt.Sprintf(`import os, pathlib
env_str = "\n".join(f"{k}={v}" for k, v in os.environ.items())
assert "SANDBOX_PARENT_SECRET" not in os.environ
assert "GOROOT" not in os.environ
assert %q not in env_str
assert %q not in env_str
assert os.environ["PATH"] == %q
assert os.environ["GOMODCACHE"] == %q
assert os.environ["GOFLAGS"] == "-v -mod=readonly"
assert os.environ["GOCACHE"].startswith(%q)
assert pathlib.Path("input.txt").read_text() == "source-payload"
pathlib.Path("dist").mkdir(exist_ok=True)
pathlib.Path("dist/out.bin").write_bytes(b"built-artifact-bytes")
print("mock-run-ok")
`, seedHex, keyPath, DefaultSandboxPATH, vendorDir, stickyRoot)

		bundle := buildTestTar(t, true, []tarTestEntry{
			{name: "input.txt", body: []byte("source-payload")},
			{name: "build.py", body: []byte(pyCode)},
		})
		wantBundleSum := sha256.Sum256(bundle)
		wantBundleHex := hex.EncodeToString(wantBundleSum[:])

		receipt, outBytes, err := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar:     bundle,
			Argv:          []string{"python3", "build.py"},
			OutputRelPath: "dist/out.bin",
			ExtraEnv:      map[string]string{"GOFLAGS": "-v"},
		})
		if err != nil {
			t.Fatalf("Run failed: %v (tail=%q)", err, receipt.StdoutTail)
		}

		if err := VerifyExecutionReceipt(receipt, pub); err != nil {
			t.Fatalf("VerifyExecutionReceipt: %v", err)
		}
		wantOut := []byte("built-artifact-bytes")
		wantOutSum := sha256.Sum256(wantOut)
		if !bytes.Equal(outBytes, wantOut) {
			t.Fatalf("outBytes = %q, want %q", string(outBytes), string(wantOut))
		}
		if receipt.InputBundleSHA256 != wantBundleHex {
			t.Fatalf("InputBundleSHA256 = %q, want %q", receipt.InputBundleSHA256, wantBundleHex)
		}
		if receipt.OutputArtifactSHA256 != hex.EncodeToString(wantOutSum[:]) {
			t.Fatalf("OutputArtifactSHA256 mismatch: %q", receipt.OutputArtifactSHA256)
		}
		if len(receipt.TreeSHA256) != 64 || receipt.BaseCommitSHA != "abc123" || receipt.WorkspaceKey != "ws-custody" {
			t.Fatalf("unexpected receipt metadata: %+v", receipt)
		}

		// Verify unshare flags recorded in shim log.
		rawLog, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		logText := string(rawLog)
		for _, flag := range []string{"--user", "--map-root-user", "--net", "--pid", "--fork", "--mount-proc"} {
			if !strings.Contains(logText, flag) {
				t.Fatalf("expected unshare flag %s in log:\n%s", flag, logText)
			}
		}

		// Verify default GOFLAGS=-mod=readonly and go env inside sandbox when ExtraEnv omits GOFLAGS.
		goEnvReceipt, goEnvBytes, goEnvErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar: bundle,
			Argv:      []string{"go", "env", "GOMODCACHE", "GOFLAGS", "GOENV", "GOTOOLCHAIN"},
		})
		if goEnvErr != nil {
			t.Fatalf("go env failed: %v", goEnvErr)
		}
		if goEnvBytes != nil || goEnvReceipt.OutputArtifactSHA256 != wantBundleHex {
			t.Fatalf("expected nil bytes and OutputArtifactSHA256==InputBundleSHA256")
		}
		goEnvLines := strings.Split(strings.TrimSuffix(goEnvReceipt.StdoutTail, "\n"), "\n")
		if len(goEnvLines) != 4 || goEnvLines[0] != vendorDir || goEnvLines[1] != "-mod=readonly" || goEnvLines[2] != "" || goEnvLines[3] != "local" {
			t.Fatalf("unexpected go env lines: %#v (raw=%q)", goEnvLines, goEnvReceipt.StdoutTail)
		}
		if err := VerifyExecutionReceipt(goEnvReceipt, pub); err != nil {
			t.Fatalf("VerifyExecutionReceipt(go env): %v", err)
		}

		// Verify GOFLAGS cannot override -mod=readonly when VendorCacheDir is set.
		_, _, modErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar: bundle,
			Argv:      []string{"python3", "build.py"},
			ExtraEnv:  map[string]string{"GOFLAGS": "-mod=mod"},
		})
		if !errors.Is(modErr, ErrForbiddenEnv) {
			t.Fatalf("GOFLAGS=-mod=mod expected ErrForbiddenEnv, got %v", modErr)
		}
	})

	t.Run("mount_proc_fallback_retains_user_and_net", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "unshare-fallback.log")
		shim := writeMockUnshareShim(t, logPath, true)

		ex, err := NewSandboxExecutor(SandboxConfig{
			SignerPriv:    priv,
			UnshareBinary: shim,
		})
		if err != nil {
			t.Fatal(err)
		}

		bundle := buildTestTar(t, false, []tarTestEntry{
			{name: "data.txt", body: []byte("abc")},
		})
		receipt, outBytes, err := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar:     bundle,
			Argv:          []string{"python3", "-c", `import pathlib; pathlib.Path("res.txt").write_text("fallback-ok")`},
			OutputRelPath: "res.txt",
		})
		if err != nil {
			t.Fatalf("Run with mount-proc fallback failed: %v", err)
		}
		if string(outBytes) != "fallback-ok" {
			t.Fatalf("outBytes = %q, want fallback-ok", string(outBytes))
		}
		if err := VerifyExecutionReceipt(receipt, pub); err != nil {
			t.Fatalf("VerifyExecutionReceipt: %v", err)
		}

		rawLog, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
		if len(lines) < 3 {
			t.Fatalf("expected probe(--mount-proc) + probe(no-mount-proc) + exec, got %d lines:\n%s", len(lines), string(rawLog))
		}
		lastLine := lines[len(lines)-1]
		for _, reqFlag := range []string{"--user", "--map-root-user", "--net", "--pid", "--fork"} {
			if !strings.Contains(lastLine, reqFlag) {
				t.Fatalf("fallback execution missing mandatory flag %s: %s", reqFlag, lastLine)
			}
		}
		if strings.Contains(lastLine, "--mount-proc") {
			t.Fatalf("fallback execution should not pass --mount-proc: %s", lastLine)
		}
	})

	t.Run("nonzero_exit_output_errors_and_timeout", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "unshare-errors.log")
		shim := writeMockUnshareShim(t, logPath, false)

		ex, err := NewSandboxExecutor(SandboxConfig{
			SignerPriv:     priv,
			MaxOutputBytes: 64,
			Timeout:        2 * time.Second,
			UnshareBinary:  shim,
		})
		if err != nil {
			t.Fatal(err)
		}
		bundle := buildTestTar(t, false, []tarTestEntry{
			{name: "seed.txt", body: []byte("seed")},
		})

		// Non-zero exit produces signed receipt with ExitCode=7 + ErrSandboxExecutionFailed.
		failReceipt, failOut, failErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar: bundle,
			Argv:      []string{"python3", "-c", `import sys; print("stderr-msg", file=sys.stderr); sys.exit(7)`},
		})
		if !errors.Is(failErr, ErrSandboxExecutionFailed) {
			t.Fatalf("expected ErrSandboxExecutionFailed, got %v", failErr)
		}
		if failOut != nil || failReceipt.ExitCode != 7 {
			t.Fatalf("expected nil output and ExitCode=7, got %v %d", failOut, failReceipt.ExitCode)
		}
		if err := VerifyExecutionReceipt(failReceipt, pub); err != nil {
			t.Fatalf("VerifyExecutionReceipt(non-zero): %v", err)
		}

		// Missing output artifact.
		_, _, missErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar:     bundle,
			Argv:          []string{"python3", "-c", "print('ok')"},
			OutputRelPath: "missing.bin",
		})
		if !errors.Is(missErr, ErrSandboxOutputMissing) {
			t.Fatalf("missing output expected ErrSandboxOutputMissing, got %v", missErr)
		}

		// Escaping symlink created at runtime for output artifact.
		_, _, escErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar:     bundle,
			Argv:          []string{"python3", "-c", `import os; os.symlink("/etc/passwd", "escape.bin")`},
			OutputRelPath: "escape.bin",
		})
		if !errors.Is(escErr, ErrSandboxOutputMissing) {
			t.Fatalf("escaping output expected ErrSandboxOutputMissing, got %v", escErr)
		}

		// Output artifact exceeding MaxOutputBytes.
		_, _, bigErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar:     bundle,
			Argv:          []string{"python3", "-c", `import pathlib; pathlib.Path("big.bin").write_bytes(b"X" * 128)`},
			OutputRelPath: "big.bin",
		})
		if !errors.Is(bigErr, ErrSandboxOutputMissing) {
			t.Fatalf("oversized output expected ErrSandboxOutputMissing, got %v", bigErr)
		}

		// Timeout enforcement.
		_, _, toErr := ex.Run(context.Background(), SandboxRunRequest{
			BundleTar: bundle,
			Argv:      []string{"python3", "-c", "import time; time.sleep(5)"},
			Timeout:   150 * time.Millisecond,
		})
		if !errors.Is(toErr, context.DeadlineExceeded) {
			t.Fatalf("timeout expected context.DeadlineExceeded, got %v", toErr)
		}
	})
}

func TestSandboxStickyRemoteGoCache(t *testing.T) {
	// 1. Validate fail-closed config rejection for traversal, relative path, NUL, and symlink.
	if _, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheRoot: "relative/path"}); !errors.Is(err, ErrForbiddenEnv) {
		t.Fatalf("relative RemoteGoCacheRoot err = %v, want ErrForbiddenEnv", err)
	}
	if _, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheRoot: "/tmp/../escape"}); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("traversal RemoteGoCacheRoot err = %v, want ErrPathTraversal", err)
	}
	if _, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheDir: "/tmp/bad\x00path"}); !errors.Is(err, ErrForbiddenEnv) {
		t.Fatalf("NUL RemoteGoCacheDir err = %v, want ErrForbiddenEnv", err)
	}
	symParent := t.TempDir()
	symLink := filepath.Join(symParent, "cache-link")
	if err := os.Symlink(t.TempDir(), symLink); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheRoot: symLink}); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("symlink RemoteGoCacheRoot err = %v, want ErrPathTraversal", err)
	}

	// 2. Unit-test resolution across repo fingerprints, templates, env overrides, and opt-out.
	root := t.TempDir()
	ex, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	dirA, err := ex.resolveStickyGoCache("nectere-repo-fp/v1:0123456789abcdef9999", "/tmp/fallback")
	if err != nil || dirA != filepath.Join(root, "0123456789abcdef") {
		t.Fatalf("resolve repo A = (%q, %v)", dirA, err)
	}
	dirB, err := ex.resolveStickyGoCache("nectere-repo-fp/v1:fedcba98765432101111", "/tmp/fallback")
	if err != nil || dirB != filepath.Join(root, "fedcba9876543210") || dirA == dirB {
		t.Fatalf("resolve repo B = (%q, %v)", dirB, err)
	}

	tmplDir := filepath.Join(t.TempDir(), "go-<repo_fp_short>")
	exTmpl, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheDir: tmplDir})
	if err != nil {
		t.Fatal(err)
	}
	gotTmpl, err := exTmpl.resolveStickyGoCache("nectere-repo-fp/v1:aabbccddeeff0011", "/tmp/fallback")
	if err != nil || !strings.HasSuffix(gotTmpl, "go-aabbccddeeff0011") {
		t.Fatalf("template resolution = (%q, %v)", gotTmpl, err)
	}

	exDisabled, err := NewSandboxExecutor(SandboxConfig{RemoteGoCacheRoot: root, DisableRemoteGoCache: true})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := exDisabled.resolveStickyGoCache("repo-a", "/tmp/ephemeral"); err != nil || got != "/tmp/ephemeral" {
		t.Fatalf("DisableRemoteGoCache = (%q, %v), want /tmp/ephemeral", got, err)
	}
	t.Setenv(EnvSandboxRemoteGoCache, "off")
	exEnvOff, err := NewSandboxExecutor(SandboxConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := exEnvOff.resolveStickyGoCache("repo-a", "/tmp/ephemeral"); err != nil || got != "/tmp/ephemeral" {
		t.Fatalf("NECTERE_REMOTE_GOCACHE=off = (%q, %v), want /tmp/ephemeral", got, err)
	}

	if runtime.GOOS != "linux" {
		return
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required")
	}

	// 3. End-to-end persistence across two sandbox invocations for the same repo, isolated from a second repo.
	t.Setenv(EnvSandboxRemoteGoCache, "")
	t.Setenv(EnvSandboxRemoteGoCacheRoot, "")
	stickyRoot := t.TempDir()
	priv, _, err := GenerateSigningKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(t.TempDir(), "unshare-cache.log")
	shim := writeMockUnshareShim(t, logPath, false)
	exRun, err := NewSandboxExecutor(SandboxConfig{
		RunnerID:          "sticky-cache-tester",
		SignerPriv:        priv,
		RemoteGoCacheRoot: stickyRoot,
		UnshareBinary:     shim,
	})
	if err != nil {
		t.Fatal(err)
	}

	writeBundle := buildTestTar(t, false, []tarTestEntry{
		{name: "step.py", body: []byte(`import os, pathlib
p = pathlib.Path(os.environ["GOCACHE"]) / "warm-marker.txt"
if p.exists():
    print("CACHE_HIT:" + p.read_text())
else:
    p.write_text("warm-v1")
    print("CACHE_MISS")
`)},
	})
	rec1, _, err := exRun.Run(context.Background(), SandboxRunRequest{
		BundleTar:    writeBundle,
		WorkspaceKey: "nectere-repo-fp/v1:1111222233334444",
		Argv:         []string{"python3", "step.py"},
	})
	if err != nil || !strings.Contains(rec1.StdoutTail, "CACHE_MISS") {
		t.Fatalf("run 1 = (%q, %v), want CACHE_MISS", rec1.StdoutTail, err)
	}
	rec2, _, err := exRun.Run(context.Background(), SandboxRunRequest{
		BundleTar:    writeBundle,
		WorkspaceKey: "nectere-repo-fp/v1:1111222233334444",
		Argv:         []string{"python3", "step.py"},
	})
	if err != nil || !strings.Contains(rec2.StdoutTail, "CACHE_HIT:warm-v1") {
		t.Fatalf("run 2 = (%q, %v), want CACHE_HIT:warm-v1", rec2.StdoutTail, err)
	}
	// Different repo must NOT see repo 1's warm cache marker.
	recOther, _, err := exRun.Run(context.Background(), SandboxRunRequest{
		BundleTar:    writeBundle,
		WorkspaceKey: "nectere-repo-fp/v1:5555666677778888",
		Argv:         []string{"python3", "step.py"},
	})
	if err != nil || !strings.Contains(recOther.StdoutTail, "CACHE_MISS") {
		t.Fatalf("other repo run = (%q, %v), want isolated CACHE_MISS", recOther.StdoutTail, err)
	}
}

func TestSandboxExecutorSilentNonZeroExitSurfacesDiagnostic(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux sandbox test")
	}
	const emptySHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	priv, pub, err := GenerateSigningKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	shimPath := filepath.Join(t.TempDir(), "silent-fail-unshare")
	script := `#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    true|*/true) exit 0 ;;
  esac
done
exit 1
`
	if err := os.WriteFile(shimPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	ex, err := NewSandboxExecutor(SandboxConfig{
		RunnerID:      "silent-sandbox-tester",
		SignerPriv:    priv,
		UnshareBinary: shimPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	bundle := buildTestTar(t, false, []tarTestEntry{{name: "go.mod", body: []byte("module example.com/silent\n\ngo 1.22\n")}})
	rcpt, _, runErr := ex.Run(context.Background(), SandboxRunRequest{
		BundleTar: bundle,
		Argv:      []string{"go", "test", "./..."},
	})
	if !errors.Is(runErr, ErrSandboxExecutionFailed) {
		t.Fatalf("expected ErrSandboxExecutionFailed, got %v", runErr)
	}
	if !strings.Contains(runErr.Error(), "exited with status 1") {
		t.Fatalf("expected non-empty diagnostic in error, got %v", runErr)
	}
	if rcpt.ExitCode != 1 || strings.TrimSpace(rcpt.StdoutTail) == "" || rcpt.StdoutBytes == 0 || rcpt.StdoutSHA256 == emptySHA {
		t.Fatalf("sandbox silent exit-1 produced blank stdout receipt: %+v", rcpt)
	}
	if err := VerifyExecutionReceipt(rcpt, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(sandbox silent): %v", err)
	}
}
