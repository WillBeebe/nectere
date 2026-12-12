package release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type tarSpecEntry struct {
	Name     string
	Typeflag byte
	Body     []byte
	Linkname string
	Mode     int64
}

func writeTestTarGz(t *testing.T, path string, entries []tarSpecEntry) (string, int64) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		mode := e.Mode
		if mode == 0 {
			switch e.Typeflag {
			case tar.TypeDir:
				mode = 0o755
			case tar.TypeSymlink:
				mode = 0o777
			default:
				mode = 0o644
			}
		}
		hdr := &tar.Header{
			Name:     e.Name,
			Typeflag: e.Typeflag,
			Size:     int64(len(e.Body)),
			Linkname: e.Linkname,
			Mode:     mode,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("tar WriteHeader(%s): %v", e.Name, err)
		}
		if len(e.Body) > 0 {
			if _, err := tw.Write(e.Body); err != nil {
				t.Fatalf("tar Write(%s): %v", e.Name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	data := buf.Bytes()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), int64(len(data))
}

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestEd25519KeysAndSigningVerification(t *testing.T) {
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair() error = %v", err)
	}
	dir := t.TempDir()
	privPath := filepath.Join(dir, "release.key")
	pubPath := filepath.Join(dir, "release.pub")
	if err := SavePrivateKey(privPath, priv); err != nil {
		t.Fatalf("SavePrivateKey: %v", err)
	}
	if err := SavePublicKey(pubPath, pub); err != nil {
		t.Fatalf("SavePublicKey: %v", err)
	}
	info, err := os.Stat(privPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("private key mode = %v, want 0600 (err=%v)", info.Mode().Perm(), err)
	}

	loadedPriv, err := LoadPrivateKey(privPath)
	if err != nil {
		t.Fatalf("LoadPrivateKey: %v", err)
	}
	loadedPub, err := LoadPublicKey(pubPath)
	if err != nil {
		t.Fatalf("LoadPublicKey: %v", err)
	}

	// Verify PEM & ParsePublicKeySpec support.
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatalf("MarshalPKIXPublicKey: %v", err)
	}
	pemPub := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}))
	parsedPEM, err := ParsePublicKey(pemPub)
	if err != nil || !bytes.Equal(parsedPEM, pub) {
		t.Fatalf("ParsePublicKey(PEM) failed: %v", err)
	}
	specKeys, err := ParsePublicKeySpec("file:" + pubPath + "," + base64.StdEncoding.EncodeToString(pub))
	if err != nil || len(specKeys) != 2 {
		t.Fatalf("ParsePublicKeySpec failed: len=%d err=%v", len(specKeys), err)
	}

	// Embedded signature sign & verify roundtrip.
	m := sampleManifest(t)
	signed, err := SignManifest(m, loadedPriv)
	if err != nil {
		t.Fatalf("SignManifest: %v", err)
	}
	if err := VerifyManifest(signed, loadedPub); err != nil {
		t.Fatalf("VerifyManifest: %v", err)
	}

	// Detached signature (hex and base64) without mutating manifest.
	sig, err := SignManifestDetached(m, loadedPriv)
	if err != nil {
		t.Fatalf("SignManifestDetached: %v", err)
	}
	sigHex, err := EncodeSignatureHex(sig)
	if err != nil {
		t.Fatalf("EncodeSignatureHex: %v", err)
	}
	rawJSON, err := m.MarshalJSONIndent()
	if err != nil {
		t.Fatalf("MarshalJSONIndent: %v", err)
	}
	verified, err := VerifyManifestJSON(rawJSON, []byte(sigHex+"\n"), loadedPub)
	if err != nil {
		t.Fatalf("VerifyManifestJSON(hex): %v", err)
	}
	if verified.Version != m.Version {
		t.Fatalf("verified version = %q, want %q", verified.Version, m.Version)
	}
	if err := VerifyManifestDetached(m, []byte(base64.StdEncoding.EncodeToString(sig)), loadedPub); err != nil {
		t.Fatalf("VerifyManifestDetached(base64): %v", err)
	}

	// Tamper rejection.
	tampered := signed.Clone()
	tampered.Channel = "canary"
	if err := VerifyManifest(tampered, loadedPub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature on tampered manifest, got %v", err)
	}

	// Wrong public key rejection & fail-closed on empty keys.
	otherPub, _, _ := GenerateKeyPair()
	if err := VerifyManifest(signed, otherPub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature with wrong key, got %v", err)
	}
	if err := VerifyManifest(signed); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey with empty trusted keys, got %v", err)
	}

	// Announcement signing & tamper rejection.
	ann, err := NewReleaseAnnouncement(signed, "https://releases.example.com/stable/release-manifest.json")
	if err != nil {
		t.Fatalf("NewReleaseAnnouncement: %v", err)
	}
	signedAnn, err := SignAnnouncement(ann, loadedPriv)
	if err != nil {
		t.Fatalf("SignAnnouncement: %v", err)
	}
	if err := VerifyAnnouncement(signedAnn, loadedPub); err != nil {
		t.Fatalf("VerifyAnnouncement: %v", err)
	}
	badAnn := signedAnn.Clone()
	badAnn.Version = "v9.9.9"
	if err := VerifyAnnouncement(badAnn, loadedPub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature on tampered announcement, got %v", err)
	}
}

func TestExtractAndVerifyBundleSuccessWithIntraBundleSymlinks(t *testing.T) {
	dir := t.TempDir()
	tarPath := filepath.Join(dir, "bundle.tar.gz")
	execBytes := []byte("#!/bin/sh\necho nectere-exec\n")
	supBytes := []byte("#!/bin/sh\necho nectere-sup\n")

	tarSHA, tarSize := writeTestTarGz(t, tarPath, []tarSpecEntry{
		{Name: ".", Typeflag: tar.TypeDir},
		{Name: "bin", Typeflag: tar.TypeDir},
		// Put symlink before target to ensure tar entry order independence.
		{Name: "bin/nectere-actuator", Typeflag: tar.TypeSymlink, Linkname: "nectere-exec"},
		{Name: "bin/nectere-exec", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
		{Name: "nectere-sup", Typeflag: tar.TypeReg, Body: supBytes, Mode: 0o755},
		{Name: "role-alias", Typeflag: tar.TypeSymlink, Linkname: "bin/nectere-exec"},
		{Name: "README.txt", Typeflag: tar.TypeReg, Body: []byte("release notes\n"), Mode: 0o644},
	})

	inspSHA, inspSize, inspBins, err := InspectBundle(tarPath)
	if err != nil {
		t.Fatalf("InspectBundle: %v", err)
	}
	if inspSHA != tarSHA || inspSize != tarSize {
		t.Fatalf("InspectBundle mismatch: (%s,%d) vs (%s,%d)", inspSHA, inspSize, tarSHA, tarSize)
	}
	if inspBins["bin/nectere-actuator"] != shaHex(execBytes) || inspBins["role-alias"] != shaHex(execBytes) {
		t.Fatalf("InspectBundle failed to resolve symlink binaries: %+v", inspBins)
	}

	rootDir := filepath.Join(dir, "releases")
	expected := PlatformBundle{
		SHA256: tarSHA,
		Size:   tarSize,
		Binaries: map[string]string{
			"nectere-exec":     shaHex(execBytes),
			"nectere-actuator": shaHex(execBytes),
			"nectere-sup":      shaHex(supBytes),
			"role-alias":       shaHex(execBytes),
		},
	}

	versionDir, err := ExtractAndVerifyBundle(tarPath, rootDir, "v1.3.0", expected)
	if err != nil {
		t.Fatalf("ExtractAndVerifyBundle: %v", err)
	}
	if !strings.HasSuffix(versionDir, filepath.Join("versions", "v1.3.0")) {
		t.Fatalf("unexpected versionDir: %q", versionDir)
	}
	execInfo, err := os.Stat(filepath.Join(versionDir, "bin", "nectere-exec"))
	if err != nil || execInfo.Mode().Perm() != 0o555 {
		t.Fatalf("binary permissions = %v (err=%v), want 0555", execInfo.Mode().Perm(), err)
	}

	// Staging directory should have no leftover temp dirs.
	stagingEntries, err := os.ReadDir(filepath.Join(rootDir, "staging"))
	if err != nil || len(stagingEntries) != 0 {
		t.Fatalf("expected clean staging dir, got %v (err=%v)", stagingEntries, err)
	}

	// Activate v1.3.0 then v1.3.1 atomically and check current/lkg symlinks.
	if _, err := ActivateVersion(rootDir, "v1.3.0"); err != nil {
		t.Fatalf("ActivateVersion v1.3.0: %v", err)
	}
	if _, err := ExtractAndVerifyBundle(tarPath, rootDir, "v1.3.1", expected); err != nil {
		t.Fatalf("ExtractAndVerifyBundle v1.3.1: %v", err)
	}
	if _, err := ActivateVersion(rootDir, "v1.3.1"); err != nil {
		t.Fatalf("ActivateVersion v1.3.1: %v", err)
	}
	curTarget, err := os.Readlink(filepath.Join(rootDir, "current"))
	if err != nil || curTarget != "versions/v1.3.1" {
		t.Fatalf("current symlink = %q (err=%v), want versions/v1.3.1", curTarget, err)
	}
	lkgTarget, err := os.Readlink(filepath.Join(rootDir, "lkg"))
	if err != nil || lkgTarget != "versions/v1.3.0" {
		t.Fatalf("lkg symlink = %q (err=%v), want versions/v1.3.0", lkgTarget, err)
	}
}

func TestExtractAndVerifyBundleBlocksAttacksAndTampering(t *testing.T) {
	execBytes := []byte("binary-content")
	execSHA := shaHex(execBytes)

	cases := []struct {
		name      string
		entries   []tarSpecEntry
		alterSpec func(*PlatformBundle)
		opts      []ExtractOptions
		wantErr   error
	}{
		{
			name: "path_traversal",
			entries: []tarSpecEntry{
				{Name: "../outside", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			wantErr: ErrPathTraversal,
		},
		{
			name: "nested_traversal",
			entries: []tarSpecEntry{
				{Name: "bin/../../outside", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			wantErr: ErrPathTraversal,
		},
		{
			name: "absolute_path",
			entries: []tarSpecEntry{
				{Name: "/tmp/pwn", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			wantErr: ErrPathTraversal,
		},
		{
			name: "escaping_symlink",
			entries: []tarSpecEntry{
				{Name: "bin/evil", Typeflag: tar.TypeSymlink, Linkname: "../../etc/passwd"},
			},
			wantErr: ErrEscapingSymlink,
		},
		{
			name: "absolute_symlink",
			entries: []tarSpecEntry{
				{Name: "bin/evil", Typeflag: tar.TypeSymlink, Linkname: "/bin/sh"},
			},
			wantErr: ErrEscapingSymlink,
		},
		{
			name: "symlink_bounce_escape",
			entries: []tarSpecEntry{
				{Name: "bin/evil", Typeflag: tar.TypeSymlink, Linkname: "../../outside/file"},
			},
			wantErr: ErrEscapingSymlink,
		},
		{
			name: "symlink_parent_dir_write",
			entries: []tarSpecEntry{
				{Name: "sub", Typeflag: tar.TypeSymlink, Linkname: "other"},
				{Name: "sub/payload", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			wantErr: ErrEscapingSymlink,
		},
		{
			name: "symlink_loop",
			entries: []tarSpecEntry{
				{Name: "a", Typeflag: tar.TypeSymlink, Linkname: "b"},
				{Name: "b", Typeflag: tar.TypeSymlink, Linkname: "a"},
			},
			wantErr: ErrEscapingSymlink,
		},
		{
			name: "fifo_entry",
			entries: []tarSpecEntry{
				{Name: "pipe", Typeflag: tar.TypeFifo},
			},
			wantErr: ErrUnsafeArchiveEntry,
		},
		{
			name: "tarball_sha_mismatch",
			entries: []tarSpecEntry{
				{Name: "nectere-exec", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			alterSpec: func(b *PlatformBundle) {
				b.SHA256 = strings.Repeat("0", 64)
			},
			wantErr: ErrHashMismatch,
		},
		{
			name: "binary_sha_mismatch",
			entries: []tarSpecEntry{
				{Name: "nectere-exec", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			alterSpec: func(b *PlatformBundle) {
				b.Binaries = map[string]string{"nectere-exec": strings.Repeat("f", 64)}
			},
			wantErr: ErrHashMismatch,
		},
		{
			name: "missing_declared_binary",
			entries: []tarSpecEntry{
				{Name: "other-file", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			alterSpec: func(b *PlatformBundle) {
				b.Binaries = map[string]string{"nectere-exec": execSHA}
			},
			wantErr: ErrMissingBinary,
		},
		{
			name: "max_files_limit",
			entries: []tarSpecEntry{
				{Name: "f1", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
				{Name: "f2", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
			},
			opts:    []ExtractOptions{{MaxFiles: 1, MaxBytes: 1 << 20}},
			wantErr: ErrUnsafeArchiveEntry,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tarPath := filepath.Join(dir, "bad.tar.gz")
			tarSHA, tarSize := writeTestTarGz(t, tarPath, tc.entries)
			rootDir := filepath.Join(dir, "releases")

			spec := PlatformBundle{
				SHA256: tarSHA,
				Size:   tarSize,
			}
			if tc.alterSpec != nil {
				tc.alterSpec(&spec)
			}

			_, err := ExtractAndVerifyBundle(tarPath, rootDir, "v1.3.0", spec, tc.opts...)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ExtractAndVerifyBundle() err = %v, want %v", err, tc.wantErr)
			}
			if _, statErr := os.Stat(filepath.Join(rootDir, "versions", "v1.3.0")); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("versions/v1.3.0 must not exist on failed extraction (statErr=%v)", statErr)
			}
			if entries, _ := os.ReadDir(filepath.Join(rootDir, "staging")); len(entries) != 0 {
				t.Fatalf("staging must be cleaned on failed extraction, found %v", entries)
			}
		})
	}
}

func TestConcurrentExtractAndActivateRaceSafe(t *testing.T) {
	dir := t.TempDir()
	tarPath := filepath.Join(dir, "bundle.tar.gz")
	execBytes := []byte("nectere-exec-concurrent")
	tarSHA, tarSize := writeTestTarGz(t, tarPath, []tarSpecEntry{
		{Name: "nectere-exec", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
	})
	rootDir := filepath.Join(dir, "releases")
	spec := PlatformBundle{
		SHA256:   tarSHA,
		Size:     tarSize,
		Binaries: map[string]string{"nectere-exec": shaHex(execBytes)},
	}
	if _, err := ExtractAndVerifyBundle(tarPath, rootDir, "v1.3.0", spec); err != nil {
		t.Fatalf("ExtractAndVerifyBundle v1.3.0: %v", err)
	}
	if _, err := ExtractAndVerifyBundle(tarPath, rootDir, "v1.3.1", spec); err != nil {
		t.Fatalf("ExtractAndVerifyBundle v1.3.1: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ver := "v1.3.0"
			if idx%2 == 1 {
				ver = "v1.3.1"
			}
			if _, err := ActivateVersion(rootDir, ver); err != nil {
				t.Errorf("ActivateVersion(%s): %v", ver, err)
			}
		}(i)
	}
	wg.Wait()
	var _ = ed25519.PublicKeySize
}
