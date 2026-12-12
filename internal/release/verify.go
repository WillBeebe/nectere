package release

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
)

var atomicTmpSeq atomic.Uint64

const (
	// DefaultMaxBundleFiles caps extracted tar entries to mitigate archive bombs.
	DefaultMaxBundleFiles = 4096

	// DefaultMaxExtractedBytes caps total uncompressed extracted bytes (1 GiB).
	DefaultMaxExtractedBytes int64 = 1 << 30
)

var (
	// ErrInvalidKey indicates a malformed or wrong-length Ed25519 key.
	ErrInvalidKey = errors.New("release: invalid Ed25519 key")
	// ErrInvalidSignature indicates Ed25519 signature verification failed.
	ErrInvalidSignature = errors.New("release: invalid Ed25519 signature")
	// ErrPathTraversal indicates an archive entry attempted path traversal or absolute write.
	ErrPathTraversal = errors.New("release: archive path traversal rejected")
	// ErrEscapingSymlink indicates an archive symlink points outside the bundle root.
	ErrEscapingSymlink = errors.New("release: escaping symlink rejected")
	// ErrHashMismatch indicates a tarball or binary SHA-256 digest mismatch.
	ErrHashMismatch = errors.New("release: SHA-256 checksum mismatch")
	// ErrSizeMismatch indicates an archive file size mismatch.
	ErrSizeMismatch = errors.New("release: archive size mismatch")
	// ErrMissingBinary indicates an expected binary was missing from the bundle.
	ErrMissingBinary = errors.New("release: expected binary missing from bundle")
	// ErrUnsafeArchiveEntry indicates an unsupported or unsafe tar entry (device, fifo, etc).
	ErrUnsafeArchiveEntry = errors.New("release: unsupported or unsafe archive entry")
)

// GenerateKeyPair generates a fresh Ed25519 release signing keypair.
func GenerateKeyPair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("release: generate Ed25519 keypair: %w", err)
	}
	return pub, priv, nil
}

// KeyID returns the short 16-hex-character fingerprint of an Ed25519 public key.
func KeyID(pub ed25519.PublicKey) string {
	if len(pub) != ed25519.PublicKeySize {
		return ""
	}
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

// EncodePublicKeyHex encodes a 32-byte Ed25519 public key as lowercase hex.
func EncodePublicKeyHex(pub ed25519.PublicKey) (string, error) {
	if len(pub) != ed25519.PublicKeySize {
		return "", fmt.Errorf("%w: expected %d-byte public key, got %d", ErrInvalidKey, ed25519.PublicKeySize, len(pub))
	}
	return hex.EncodeToString(pub), nil
}

// EncodePrivateKeyHex encodes an Ed25519 private key as its 32-byte seed in lowercase hex.
func EncodePrivateKeyHex(priv ed25519.PrivateKey) (string, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return "", fmt.Errorf("%w: expected %d-byte private key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(priv))
	}
	return hex.EncodeToString(priv.Seed()), nil
}

// ParsePublicKey parses an Ed25519 public key from hex, base64, or PKIX PEM.
func ParsePublicKey(raw string) (ed25519.PublicKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty public key", ErrInvalidKey)
	}
	if strings.Contains(trimmed, "-----BEGIN ") {
		block, _ := pem.Decode([]byte(trimmed))
		if block == nil {
			return nil, fmt.Errorf("%w: invalid PEM public key", ErrInvalidKey)
		}
		parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%w: parse PKIX public key: %v", ErrInvalidKey, err)
		}
		pub, ok := parsed.(ed25519.PublicKey)
		if !ok || len(pub) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%w: PEM key is not Ed25519 public key", ErrInvalidKey)
		}
		return append(ed25519.PublicKey(nil), pub...), nil
	}
	if dec, err := hex.DecodeString(trimmed); err == nil && len(dec) == ed25519.PublicKeySize {
		return ed25519.PublicKey(dec), nil
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if dec, err := enc.DecodeString(trimmed); err == nil && len(dec) == ed25519.PublicKeySize {
			return ed25519.PublicKey(dec), nil
		}
	}
	return nil, fmt.Errorf("%w: unrecognized public key format", ErrInvalidKey)
}

// ParsePrivateKey parses an Ed25519 private key from hex seed/key, base64 seed/key, or PKCS8 PEM.
func ParsePrivateKey(raw string) (ed25519.PrivateKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty private key", ErrInvalidKey)
	}
	if strings.Contains(trimmed, "-----BEGIN ") {
		block, _ := pem.Decode([]byte(trimmed))
		if block == nil {
			return nil, fmt.Errorf("%w: invalid PEM private key", ErrInvalidKey)
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%w: parse PKCS8 private key: %v", ErrInvalidKey, err)
		}
		priv, ok := parsed.(ed25519.PrivateKey)
		if !ok || len(priv) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("%w: PEM key is not Ed25519 private key", ErrInvalidKey)
		}
		return append(ed25519.PrivateKey(nil), priv...), nil
	}
	if dec, err := hex.DecodeString(trimmed); err == nil {
		if priv, ok := privateKeyFromBytes(dec); ok {
			return priv, nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if dec, err := enc.DecodeString(trimmed); err == nil {
			if priv, ok := privateKeyFromBytes(dec); ok {
				return priv, nil
			}
		}
	}
	return nil, fmt.Errorf("%w: unrecognized private key format", ErrInvalidKey)
}

func privateKeyFromBytes(b []byte) (ed25519.PrivateKey, bool) {
	switch len(b) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(b), true
	case ed25519.PrivateKeySize:
		return append(ed25519.PrivateKey(nil), b...), true
	default:
		return nil, false
	}
}

// ParsePublicKeySpec parses a comma-separated list of Ed25519 public keys
// where each entry may be an inline hex/base64/PEM key or "file:<path>".
func ParsePublicKeySpec(spec string) ([]ed25519.PublicKey, error) {
	var keys []ed25519.PublicKey
	for _, part := range strings.Split(spec, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if strings.HasPrefix(item, "file:") {
			path := strings.TrimSpace(strings.TrimPrefix(item, "file:"))
			pub, err := LoadPublicKey(path)
			if err != nil {
				return nil, err
			}
			keys = append(keys, pub)
			continue
		}
		pub, err := ParsePublicKey(item)
		if err != nil {
			return nil, err
		}
		keys = append(keys, pub)
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: no public keys found in spec", ErrInvalidKey)
	}
	return keys, nil
}

// SavePublicKey atomically writes a hex-encoded Ed25519 public key to path.
func SavePublicKey(path string, pub ed25519.PublicKey) error {
	hexKey, err := EncodePublicKeyHex(pub)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, []byte(hexKey+"\n"), 0o644)
}

// SavePrivateKey atomically writes a hex-encoded Ed25519 private key seed to path with 0600 mode.
func SavePrivateKey(path string, priv ed25519.PrivateKey) error {
	hexSeed, err := EncodePrivateKeyHex(priv)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, []byte(hexSeed+"\n"), 0o600)
}

// LoadPublicKey loads an Ed25519 public key from path (hex, base64, PEM, or raw 32 bytes).
func LoadPublicKey(path string) (ed25519.PublicKey, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("release: read public key %s: %w", path, err)
	}
	if len(raw) == ed25519.PublicKeySize {
		return append(ed25519.PublicKey(nil), raw...), nil
	}
	return ParsePublicKey(string(raw))
}

// LoadPrivateKey loads an Ed25519 private key from path (hex, base64, PEM, or raw 32/64 bytes).
func LoadPrivateKey(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("release: read private key %s: %w", path, err)
	}
	if priv, ok := privateKeyFromBytes(raw); ok {
		return priv, nil
	}
	return ParsePrivateKey(string(raw))
}

// LoadOrCreateSigningKey loads an Ed25519 private key from path or atomically creates one.
func LoadOrCreateSigningKey(path string) (ed25519.PrivateKey, ed25519.PublicKey, error) {
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return nil, nil, fmt.Errorf("%w: signing key path is required", ErrInvalidKey)
	}
	if priv, err := LoadPrivateKey(clean); err == nil {
		return priv, priv.Public().(ed25519.PublicKey), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		return nil, nil, err
	}
	if err := SavePrivateKey(clean, priv); err != nil {
		return nil, nil, err
	}
	return priv, pub, nil
}

// ParseSignature decodes a 64-byte Ed25519 signature from raw bytes, hex, or base64.
func ParseSignature(raw []byte) ([]byte, error) {
	if len(raw) == ed25519.SignatureSize {
		return append([]byte(nil), raw...), nil
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty signature", ErrInvalidSignature)
	}
	if dec, err := hex.DecodeString(trimmed); err == nil && len(dec) == ed25519.SignatureSize {
		return dec, nil
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if dec, err := enc.DecodeString(trimmed); err == nil && len(dec) == ed25519.SignatureSize {
			return dec, nil
		}
	}
	return nil, fmt.Errorf("%w: unrecognized signature encoding (len=%d)", ErrInvalidSignature, len(raw))
}

// EncodeSignatureHex encodes a 64-byte Ed25519 signature as lowercase hex.
func EncodeSignatureHex(sig []byte) (string, error) {
	if len(sig) != ed25519.SignatureSize {
		return "", fmt.Errorf("%w: expected %d-byte signature, got %d", ErrInvalidSignature, ed25519.SignatureSize, len(sig))
	}
	return hex.EncodeToString(sig), nil
}

// SignManifest normalizes m, binds KeyID if unset, and signs the domain-separated
// canonical manifest payload with priv.
func SignManifest(m Manifest, priv ed25519.PrivateKey) (Manifest, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return Manifest{}, fmt.Errorf("%w: expected %d-byte private key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(priv))
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return Manifest{}, fmt.Errorf("%w: derive public key failed", ErrInvalidKey)
	}
	out := m.Clone()
	out.ApplyDefaults()
	if out.KeyID == "" {
		out.KeyID = KeyID(pub)
	}
	msg, err := out.SigningBytes()
	if err != nil {
		return Manifest{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	return out, nil
}

// SignManifestDetached computes a detached 64-byte Ed25519 signature over m
// without mutating m (matching `nectere-rel sign --manifest ... --out-sig ...`).
func SignManifestDetached(m Manifest, priv ed25519.PrivateKey) ([]byte, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: expected %d-byte private key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(priv))
	}
	msg, err := m.SigningBytes()
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(priv, msg), nil
}

// VerifyManifest verifies m's structure and embedded Ed25519 signature against trustedKeys.
// Fail-closed: requires at least one valid trusted public key.
func VerifyManifest(m Manifest, trustedKeys ...ed25519.PublicKey) error {
	if len(trustedKeys) == 0 {
		return fmt.Errorf("%w: no trusted public keys configured", ErrInvalidKey)
	}
	if err := m.Validate(); err != nil {
		return err
	}
	msg, err := m.SigningBytes()
	if err != nil {
		return err
	}
	return verifyBytesWithTrustedKeys(msg, m.Signature, m.KeyID, trustedKeys)
}

// VerifyManifestDetached verifies m using an explicit detached signature (raw, hex, or base64).
func VerifyManifestDetached(m Manifest, sig []byte, trustedKeys ...ed25519.PublicKey) error {
	parsedSig, err := ParseSignature(sig)
	if err != nil {
		return err
	}
	clone := m.Clone()
	if len(clone.Signature) > 0 && subtle.ConstantTimeCompare(clone.Signature, parsedSig) != 1 {
		return fmt.Errorf("%w: detached signature disagrees with embedded manifest signature", ErrInvalidSignature)
	}
	clone.Signature = parsedSig
	return VerifyManifest(clone, trustedKeys...)
}

// VerifyManifestJSON parses manifestJSON, attaches optional detachedSigRaw (if non-empty),
// and verifies the Ed25519 signature fail-closed against trustedKeys.
func VerifyManifestJSON(manifestJSON, detachedSigRaw []byte, trustedKeys ...ed25519.PublicKey) (Manifest, error) {
	m, err := ParseManifestJSON(manifestJSON)
	if err != nil {
		return Manifest{}, err
	}
	if len(strings.TrimSpace(string(detachedSigRaw))) > 0 {
		parsedSig, sigErr := ParseSignature(detachedSigRaw)
		if sigErr != nil {
			return Manifest{}, sigErr
		}
		if len(m.Signature) > 0 && subtle.ConstantTimeCompare(m.Signature, parsedSig) != 1 {
			return Manifest{}, fmt.Errorf("%w: detached signature disagrees with embedded manifest signature", ErrInvalidSignature)
		}
		m.Signature = parsedSig
	}
	if err := VerifyManifest(m, trustedKeys...); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// SignAnnouncement signs a ReleaseAnnouncement with priv under AnnouncementSignDomain.
func SignAnnouncement(a ReleaseAnnouncement, priv ed25519.PrivateKey) (ReleaseAnnouncement, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return ReleaseAnnouncement{}, fmt.Errorf("%w: expected %d-byte private key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(priv))
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return ReleaseAnnouncement{}, fmt.Errorf("%w: derive public key failed", ErrInvalidKey)
	}
	out := a.Clone()
	if out.KeyID == "" {
		out.KeyID = KeyID(pub)
	}
	msg, err := out.SigningBytes()
	if err != nil {
		return ReleaseAnnouncement{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := out.MarshalCompact(); err != nil {
		return ReleaseAnnouncement{}, err
	}
	return out, nil
}

// VerifyAnnouncement validates a ReleaseAnnouncement and verifies its Ed25519 signature against trustedKeys.
func VerifyAnnouncement(a ReleaseAnnouncement, trustedKeys ...ed25519.PublicKey) error {
	if len(trustedKeys) == 0 {
		return fmt.Errorf("%w: no trusted public keys configured", ErrInvalidKey)
	}
	if err := a.Validate(); err != nil {
		return err
	}
	if len(a.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: announcement signature must be %d bytes", ErrInvalidSignature, ed25519.SignatureSize)
	}
	msg, err := a.SigningBytes()
	if err != nil {
		return err
	}
	return verifyBytesWithTrustedKeys(msg, a.Signature, a.KeyID, trustedKeys)
}

func verifyBytesWithTrustedKeys(msg, sig []byte, keyID string, trustedKeys []ed25519.PublicKey) error {
	if len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid signature length %d", ErrInvalidSignature, len(sig))
	}
	matchedKeyID := false
	validKeyCount := 0
	for _, pub := range trustedKeys {
		if len(pub) != ed25519.PublicKeySize {
			return fmt.Errorf("%w: expected %d-byte public key, got %d", ErrInvalidKey, ed25519.PublicKeySize, len(pub))
		}
		validKeyCount++
		if keyID != "" && KeyID(pub) != keyID {
			continue
		}
		matchedKeyID = true
		if ed25519.Verify(pub, msg, sig) {
			return nil
		}
	}
	if validKeyCount == 0 {
		return fmt.Errorf("%w: no valid trusted public keys", ErrInvalidKey)
	}
	if keyID != "" && !matchedKeyID {
		return fmt.Errorf("%w: unknown signing key_id %q", ErrInvalidSignature, keyID)
	}
	return ErrInvalidSignature
}

// FileSHA256 computes the lowercase hex SHA-256 digest and byte size of path.
func FileSHA256(path string) (string, int64, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return "", 0, err
	}
	defer f.Close()

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// InspectBundle computes a .tar.gz bundle's SHA-256, byte size, and per-binary SHA-256 map.
// Executable regular files and intra-bundle symlinks targeting regular executables are included.
func InspectBundle(bundlePath string) (string, int64, map[string]string, error) {
	tarSHA, tarSize, err := FileSHA256(bundlePath)
	if err != nil {
		return "", 0, nil, err
	}
	f, err := os.Open(filepath.Clean(bundlePath))
	if err != nil {
		return "", 0, nil, err
	}
	defer f.Close()

	gz, err := gzip.NewReader(bufio.NewReader(f))
	if err != nil {
		return "", 0, nil, fmt.Errorf("release: open gzip bundle: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	regDigests := make(map[string]string)
	regModes := make(map[string]int64)
	symlinks := make(map[string]string)
	entryCount := 0
	var totalBytes int64

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", 0, nil, fmt.Errorf("release: read tar entry: %w", err)
		}
		entryCount++
		if entryCount > DefaultMaxBundleFiles {
			return "", 0, nil, fmt.Errorf("%w: archive exceeds max entries (%d)", ErrUnsafeArchiveEntry, DefaultMaxBundleFiles)
		}
		clean, isRoot, err := sanitizeTarEntryName(hdr.Name)
		if err != nil {
			return "", 0, nil, err
		}
		if isRoot {
			if hdr.Typeflag != tar.TypeDir {
				return "", 0, nil, fmt.Errorf("%w: root entry must be directory", ErrUnsafeArchiveEntry)
			}
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 || totalBytes+hdr.Size > DefaultMaxExtractedBytes {
				return "", 0, nil, fmt.Errorf("%w: archive extracted size exceeds bound", ErrUnsafeArchiveEntry)
			}
			totalBytes += hdr.Size
			h := sha256.New()
			n, copyErr := io.Copy(h, io.LimitReader(tr, hdr.Size+1))
			if copyErr != nil {
				return "", 0, nil, fmt.Errorf("release: read %s: %w", clean, copyErr)
			}
			if n != hdr.Size {
				return "", 0, nil, fmt.Errorf("%w: truncated or oversized entry %s", ErrUnsafeArchiveEntry, clean)
			}
			regDigests[clean] = hex.EncodeToString(h.Sum(nil))
			regModes[clean] = hdr.Mode
		case tar.TypeSymlink:
			if _, err := validateIntraBundleSymlink(clean, hdr.Linkname); err != nil {
				return "", 0, nil, err
			}
			symlinks[clean] = hdr.Linkname
		case tar.TypeLink:
			targetClean, err := CleanSafeRelPath(hdr.Linkname)
			if err != nil {
				return "", 0, nil, fmt.Errorf("%w: hardlink %s -> %s: %v", ErrPathTraversal, clean, hdr.Linkname, err)
			}
			digest, ok := regDigests[targetClean]
			if !ok {
				return "", 0, nil, fmt.Errorf("%w: hardlink target %s missing", ErrUnsafeArchiveEntry, targetClean)
			}
			regDigests[clean] = digest
			regModes[clean] = regModes[targetClean]
		default:
			return "", 0, nil, fmt.Errorf("%w: entry %s has unsupported type %q", ErrUnsafeArchiveEntry, clean, hdr.Typeflag)
		}
	}

	binaries := make(map[string]string)
	for rel, digest := range regDigests {
		if regModes[rel]&0o111 != 0 {
			binaries[rel] = digest
		}
	}
	for rel := range symlinks {
		resolved, err := resolveLexicalSymlinkMap(rel, symlinks)
		if err != nil {
			return "", 0, nil, err
		}
		if digest, ok := regDigests[resolved]; ok && regModes[resolved]&0o111 != 0 {
			binaries[rel] = digest
		}
	}
	return tarSHA, tarSize, binaries, nil
}

// ExtractOptions configures safety bounds for ExtractAndVerifyBundle.
type ExtractOptions struct {
	MaxFiles int
	MaxBytes int64
}

// ExtractAndVerifyBundle verifies bundlePath's size and tarball SHA-256, safely
// extracts the tar.gz archive into a staging directory under rootDir/staging
// (blocking path traversal, absolute paths, and escaping symlinks while allowing
// intra-bundle relative symlinks such as role -> nectere-exec), verifies every
// declared binary SHA-256, and atomically renames staging -> rootDir/versions/<version>.
func ExtractAndVerifyBundle(bundlePath, rootDir, version string, expected PlatformBundle, opts ...ExtractOptions) (string, error) {
	if err := ValidateVersion(version); err != nil {
		return "", err
	}
	normExpected := expected.Clone()
	if !isValidSHA256Hex(normExpected.SHA256) {
		return "", fmt.Errorf("%w: invalid expected bundle sha256 %q", ErrInvalidManifest, expected.SHA256)
	}
	if normExpected.Size < 0 {
		return "", fmt.Errorf("%w: negative expected size %d", ErrInvalidManifest, normExpected.Size)
	}
	for name, digest := range normExpected.Binaries {
		if _, err := CleanSafeRelPath(name); err != nil {
			return "", fmt.Errorf("%w: invalid binary name %q: %v", ErrInvalidManifest, name, err)
		}
		if !isValidSHA256Hex(digest) {
			return "", fmt.Errorf("%w: invalid binary %q sha256 %q", ErrInvalidManifest, name, digest)
		}
	}

	cfg := ExtractOptions{
		MaxFiles: DefaultMaxBundleFiles,
		MaxBytes: DefaultMaxExtractedBytes,
	}
	if len(opts) > 0 {
		if opts[0].MaxFiles > 0 {
			cfg.MaxFiles = opts[0].MaxFiles
		}
		if opts[0].MaxBytes > 0 {
			cfg.MaxBytes = opts[0].MaxBytes
		}
	}

	actualSHA, actualSize, err := FileSHA256(bundlePath)
	if err != nil {
		return "", fmt.Errorf("release: hash bundle %s: %w", bundlePath, err)
	}
	if normExpected.Size > 0 && actualSize != normExpected.Size {
		return "", fmt.Errorf("%w: got %d bytes, expected %d", ErrSizeMismatch, actualSize, normExpected.Size)
	}
	if subtle.ConstantTimeCompare([]byte(actualSHA), []byte(normExpected.SHA256)) != 1 {
		return "", fmt.Errorf("%w: tarball got %s, expected %s", ErrHashMismatch, actualSHA, normExpected.SHA256)
	}

	stagingRoot := filepath.Join(rootDir, "staging")
	versionsRoot := filepath.Join(rootDir, "versions")
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		return "", fmt.Errorf("release: create staging dir: %w", err)
	}
	if err := os.MkdirAll(versionsRoot, 0o755); err != nil {
		return "", fmt.Errorf("release: create versions dir: %w", err)
	}

	stagingDir, err := os.MkdirTemp(stagingRoot, fmt.Sprintf("%s.tmp-%d-", version, os.Getpid()))
	if err != nil {
		return "", fmt.Errorf("release: create temp staging dir: %w", err)
	}
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = removeTreeWritable(stagingDir)
		}
	}()

	if err := extractTarGzSafe(bundlePath, stagingDir, cfg, normExpected.Binaries); err != nil {
		return "", err
	}
	if err := VerifyStagedVersion(stagingDir, normExpected); err != nil {
		return "", err
	}

	versionDir := filepath.Join(versionsRoot, version)
	if err := atomicReplaceDir(stagingDir, versionDir, stagingRoot, version); err != nil {
		return "", err
	}
	cleanupStaging = false
	return versionDir, nil
}

// VerifyStagedVersion verifies that all symlinks in versionDir stay strictly
// inside versionDir and that every binary declared in expected.Binaries exists
// inside versionDir and matches its expected SHA-256 digest.
func VerifyStagedVersion(versionDir string, expected PlatformBundle) error {
	normExpected := expected.Clone()
	absRoot, err := filepath.Abs(versionDir)
	if err != nil {
		return err
	}
	if info, err := os.Lstat(absRoot); err != nil {
		return err
	} else if !info.IsDir() {
		return fmt.Errorf("%w: staged path %s is not a directory", ErrUnsafeArchiveEntry, absRoot)
	}

	// Verify every symlink inside versionDir remains contained inside versionDir.
	if err := verifyAllSymlinksContained(absRoot); err != nil {
		return err
	}

	for binName, wantSHA := range normExpected.Binaries {
		if !isValidSHA256Hex(wantSHA) {
			return fmt.Errorf("%w: invalid binary %q expected sha256", ErrInvalidManifest, binName)
		}
		resolvedAbs, err := ResolveBundleBinary(absRoot, binName)
		if err != nil {
			return err
		}
		gotSHA, _, err := FileSHA256(resolvedAbs)
		if err != nil {
			return fmt.Errorf("release: hash binary %s: %w", binName, err)
		}
		if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(wantSHA)) != 1 {
			return fmt.Errorf("%w: binary %s got %s, expected %s", ErrHashMismatch, binName, gotSHA, wantSHA)
		}
	}
	return nil
}

// ResolveBundleBinary safely locates binName inside versionDir (checking exact
// relative path first, then bin/<binName> for bare names) while following only
// intra-bundle symlinks that stay inside versionDir.
func ResolveBundleBinary(versionDir, binName string) (string, error) {
	clean, err := CleanSafeRelPath(binName)
	if err != nil {
		return "", fmt.Errorf("%w: binary %q: %v", ErrPathTraversal, binName, err)
	}
	absRoot, err := filepath.Abs(versionDir)
	if err != nil {
		return "", err
	}
	candidates := []string{clean}
	if !strings.Contains(clean, "/") {
		candidates = append(candidates, path.Join("bin", clean))
	}
	for _, cand := range candidates {
		resolved, resErr := resolveWithinRoot(absRoot, cand)
		if resErr == nil {
			info, statErr := os.Stat(resolved)
			if statErr == nil && info.Mode().IsRegular() {
				return resolved, nil
			}
			continue
		}
		if errors.Is(resErr, ErrEscapingSymlink) || errors.Is(resErr, ErrPathTraversal) {
			return "", resErr
		}
	}
	return "", fmt.Errorf("%w: %s", ErrMissingBinary, binName)
}

// ActivateVersion atomically updates <rootDir>/current -> versions/<version>
// (preserving any existing current target as <rootDir>/lkg when distinct).
func ActivateVersion(rootDir, version string) (string, error) {
	if err := ValidateVersion(version); err != nil {
		return "", err
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return "", err
	}
	versionDir := filepath.Join(absRoot, "versions", version)
	info, err := os.Stat(versionDir)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("release: cannot activate missing version %s", version)
	}

	currentLink := filepath.Join(absRoot, "current")
	lkgLink := filepath.Join(absRoot, "lkg")
	relTarget := filepath.ToSlash(filepath.Join("versions", version))

	if prevTarget, err := os.Readlink(currentLink); err == nil && prevTarget != "" && prevTarget != relTarget {
		if _, statErr := os.Stat(filepath.Join(absRoot, prevTarget)); statErr == nil {
			_ = atomicSymlink(prevTarget, lkgLink)
		}
	}
	if err := atomicSymlink(relTarget, currentLink); err != nil {
		return "", err
	}
	return currentLink, nil
}

func extractTarGzSafe(bundlePath, stagingDir string, cfg ExtractOptions, declaredBinaries map[string]string) error {
	f, err := os.Open(filepath.Clean(bundlePath))
	if err != nil {
		return err
	}
	defer f.Close()

	gz, err := gzip.NewReader(bufio.NewReader(f))
	if err != nil {
		return fmt.Errorf("release: invalid gzip archive: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	entryCount := 0
	var totalBytes int64
	seen := make(map[string]struct{})
	symlinks := make(map[string]string)

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("release: read tar header: %w", err)
		}
		entryCount++
		if entryCount > cfg.MaxFiles {
			return fmt.Errorf("%w: entry count exceeds limit %d", ErrUnsafeArchiveEntry, cfg.MaxFiles)
		}

		clean, isRoot, err := sanitizeTarEntryName(hdr.Name)
		if err != nil {
			return err
		}
		if isRoot {
			if hdr.Typeflag != tar.TypeDir {
				return fmt.Errorf("%w: archive root entry must be a directory", ErrUnsafeArchiveEntry)
			}
			continue
		}
		if _, dup := seen[clean]; dup {
			if hdr.Typeflag != tar.TypeDir {
				return fmt.Errorf("%w: duplicate archive entry %s", ErrUnsafeArchiveEntry, clean)
			}
			continue
		}
		seen[clean] = struct{}{}

		if err := ensureNoSymlinkAncestors(stagingDir, clean); err != nil {
			return err
		}
		dst := filepath.Join(stagingDir, filepath.FromSlash(clean))

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 || totalBytes+hdr.Size > cfg.MaxBytes {
				return fmt.Errorf("%w: extracted bytes exceed limit %d", ErrUnsafeArchiveEntry, cfg.MaxBytes)
			}
			totalBytes += hdr.Size
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			if _, lerr := os.Lstat(dst); lerr == nil {
				return fmt.Errorf("%w: refusing to overwrite %s", ErrUnsafeArchiveEntry, clean)
			}
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			n, copyErr := io.Copy(out, io.LimitReader(tr, hdr.Size+1))
			closeErr := out.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			if n != hdr.Size {
				return fmt.Errorf("%w: entry %s size mismatch (%d != %d)", ErrUnsafeArchiveEntry, clean, n, hdr.Size)
			}
			mode := os.FileMode(0o644)
			if hdr.Mode&0o111 != 0 || isDeclaredBinaryPath(clean, declaredBinaries) {
				mode = 0o555
			}
			if err := os.Chmod(dst, mode); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if _, err := validateIntraBundleSymlink(clean, hdr.Linkname); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			if err := os.Symlink(hdr.Linkname, dst); err != nil {
				return err
			}
			symlinks[clean] = hdr.Linkname
		case tar.TypeLink:
			targetClean, err := CleanSafeRelPath(hdr.Linkname)
			if err != nil {
				return fmt.Errorf("%w: hardlink %s -> %s: %v", ErrPathTraversal, clean, hdr.Linkname, err)
			}
			if err := ensureNoSymlinkAncestors(stagingDir, targetClean); err != nil {
				return err
			}
			targetAbs := filepath.Join(stagingDir, filepath.FromSlash(targetClean))
			info, err := os.Lstat(targetAbs)
			if err != nil || !info.Mode().IsRegular() {
				return fmt.Errorf("%w: hardlink target %s must be an existing regular file", ErrUnsafeArchiveEntry, targetClean)
			}
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			if err := os.Link(targetAbs, dst); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: unsupported tar entry type %q for %s", ErrUnsafeArchiveEntry, hdr.Typeflag, clean)
		}
	}

	for rel := range symlinks {
		if _, err := resolveLexicalSymlinkMap(rel, symlinks); err != nil {
			return err
		}
	}
	return nil
}

func sanitizeTarEntryName(raw string) (clean string, isRoot bool, err error) {
	if raw == "" || strings.IndexByte(raw, 0) >= 0 || strings.ContainsRune(raw, '\\') {
		return "", false, fmt.Errorf("%w: unsafe path %q", ErrPathTraversal, raw)
	}
	if strings.HasPrefix(raw, "/") || (len(raw) >= 2 && raw[1] == ':') {
		return "", false, fmt.Errorf("%w: absolute path %q forbidden", ErrPathTraversal, raw)
	}
	if slices.Contains(strings.Split(raw, "/"), "..") {
		return "", false, fmt.Errorf("%w: traversal segment '..' in %q", ErrPathTraversal, raw)
	}
	c := path.Clean(raw)
	if c == "." {
		return ".", true, nil
	}
	if c == ".." || strings.HasPrefix(c, "../") || strings.HasPrefix(c, "/") {
		return "", false, fmt.Errorf("%w: path escapes root %q", ErrPathTraversal, raw)
	}
	return c, false, nil
}

func validateIntraBundleSymlink(relLinkPath, linkTarget string) (string, error) {
	if linkTarget == "" || strings.IndexByte(linkTarget, 0) >= 0 || strings.ContainsRune(linkTarget, '\\') {
		return "", fmt.Errorf("%w: unsafe symlink target %q", ErrEscapingSymlink, linkTarget)
	}
	if strings.HasPrefix(linkTarget, "/") || filepath.IsAbs(linkTarget) || (len(linkTarget) >= 2 && linkTarget[1] == ':') {
		return "", fmt.Errorf("%w: absolute symlink target %q", ErrEscapingSymlink, linkTarget)
	}
	linkDir := path.Dir(relLinkPath)
	resolved := path.Clean(path.Join(linkDir, linkTarget))
	if resolved == ".." || strings.HasPrefix(resolved, "../") || strings.HasPrefix(resolved, "/") {
		return "", fmt.Errorf("%w: symlink %s -> %q escapes bundle root", ErrEscapingSymlink, relLinkPath, linkTarget)
	}
	// Also walk linkTarget segments explicitly from linkDir to forbid stepping
	// outside root and bouncing back in (e.g. "../../bundle/file").
	depth := 0
	if linkDir != "." {
		depth = len(strings.Split(linkDir, "/"))
	}
	for _, seg := range strings.Split(linkTarget, "/") {
		switch seg {
		case "", ".":
		case "..":
			depth--
			if depth < 0 {
				return "", fmt.Errorf("%w: symlink %s -> %q traverses above root", ErrEscapingSymlink, relLinkPath, linkTarget)
			}
		default:
			depth++
		}
	}
	return resolved, nil
}

func resolveLexicalSymlinkMap(start string, symlinks map[string]string) (string, error) {
	cur := start
	for hop := 0; hop < 40; hop++ {
		target, isLink := symlinks[cur]
		if !isLink {
			return cur, nil
		}
		next, err := validateIntraBundleSymlink(cur, target)
		if err != nil {
			return "", err
		}
		cur = next
	}
	return "", fmt.Errorf("%w: symlink loop starting at %s", ErrEscapingSymlink, start)
}

func ensureNoSymlinkAncestors(rootDir, relPath string) error {
	dir := path.Dir(relPath)
	if dir == "." || dir == "" {
		return nil
	}
	cur := rootDir
	for _, seg := range strings.Split(dir, "/") {
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: parent component %s is a symlink", ErrEscapingSymlink, cur)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: parent component %s is not a directory", ErrUnsafeArchiveEntry, cur)
		}
	}
	return nil
}

func verifyAllSymlinksContained(absRoot string) error {
	return filepath.WalkDir(absRoot, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink == 0 {
			return nil
		}
		rel, err := filepath.Rel(absRoot, p)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		target, err := os.Readlink(p)
		if err != nil {
			return err
		}
		if _, err := validateIntraBundleSymlink(relSlash, target); err != nil {
			return err
		}
		if _, err = resolveWithinRoot(absRoot, relSlash); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	})
}

// resolveWithinRoot resolves relPath inside absRoot step-by-step, enforcing
// that every symlink target stays strictly inside absRoot without escaping.
func resolveWithinRoot(absRoot, relPath string) (string, error) {
	clean, err := CleanSafeRelPath(relPath)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrPathTraversal, err)
	}
	curRel := clean
	for hop := 0; hop < 40; hop++ {
		segs := strings.Split(curRel, "/")
		rebuilt := ""
		restarted := false
		for i, seg := range segs {
			if rebuilt == "" {
				rebuilt = seg
			} else {
				rebuilt = rebuilt + "/" + seg
			}
			full := filepath.Join(absRoot, filepath.FromSlash(rebuilt))
			info, err := os.Lstat(full)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return "", err
				}
				return "", err
			}
			if info.Mode()&os.ModeSymlink != 0 {
				target, rerr := os.Readlink(full)
				if rerr != nil {
					return "", rerr
				}
				nextBase, verr := validateIntraBundleSymlink(rebuilt, target)
				if verr != nil {
					return "", verr
				}
				rest := ""
				if i+1 < len(segs) {
					rest = strings.Join(segs[i+1:], "/")
				}
				if rest != "" {
					curRel = path.Clean(nextBase + "/" + rest)
				} else {
					curRel = nextBase
				}
				if curRel == "." || curRel == ".." || strings.HasPrefix(curRel, "../") {
					return "", fmt.Errorf("%w: resolved path %q escapes root", ErrEscapingSymlink, curRel)
				}
				restarted = true
				break
			}
		}
		if !restarted {
			full := filepath.Join(absRoot, filepath.FromSlash(curRel))
			return full, nil
		}
	}
	return "", fmt.Errorf("%w: symlink resolution exceeded hop limit for %s", ErrEscapingSymlink, relPath)
}

func isDeclaredBinaryPath(cleanRel string, binaries map[string]string) bool {
	if _, ok := binaries[cleanRel]; ok {
		return true
	}
	if strings.HasPrefix(cleanRel, "bin/") {
		base := strings.TrimPrefix(cleanRel, "bin/")
		if !strings.Contains(base, "/") {
			if _, ok := binaries[base]; ok {
				return true
			}
		}
	}
	return false
}

func atomicReplaceDir(srcDir, dstDir, stagingRoot, version string) error {
	if _, err := os.Lstat(dstDir); errors.Is(err, os.ErrNotExist) {
		return os.Rename(srcDir, dstDir)
	} else if err != nil {
		return err
	}

	backupDir := filepath.Join(stagingRoot, fmt.Sprintf(".old-%s-%d-%d", version, os.Getpid(), atomicTmpSeq.Add(1)))
	_ = removeTreeWritable(backupDir)

	if err := os.Rename(dstDir, backupDir); err != nil {
		return fmt.Errorf("release: backup existing version dir: %w", err)
	}
	if err := os.Rename(srcDir, dstDir); err != nil {
		_ = os.Rename(backupDir, dstDir)
		return fmt.Errorf("release: rename staging to version dir: %w", err)
	}
	_ = removeTreeWritable(backupDir)
	return nil
}

func removeTreeWritable(dir string) error {
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o755)
		} else if d.Type()&os.ModeSymlink == 0 {
			_ = os.Chmod(p, 0o644)
		}
		return nil
	})
	return os.RemoveAll(dir)
}

func atomicSymlink(target, linkPath string) error {
	dir := filepath.Dir(linkPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmpLink := filepath.Join(dir, fmt.Sprintf(".%s.tmp-%d-%d", filepath.Base(linkPath), os.Getpid(), atomicTmpSeq.Add(1)))
	_ = os.Remove(tmpLink)
	if err := os.Symlink(target, tmpLink); err != nil {
		return err
	}
	if err := os.Rename(tmpLink, linkPath); err != nil {
		_ = os.Remove(tmpLink)
		return err
	}
	return nil
}

func writeFileAtomic(targetPath string, data []byte, mode os.FileMode) error {
	clean := filepath.Clean(targetPath)
	dir := filepath.Dir(clean)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(clean)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, clean); err != nil {
		return err
	}
	cleanup = false
	return nil
}
