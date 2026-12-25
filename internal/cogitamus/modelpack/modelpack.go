// Package modelpack implements Layers 1 and 2 of Nectere's 3-layer .f32 model
// weight packaging: a pure-Go models.lock.json schema, SHA-256-verifying
// artifact fetcher and local cache (.cache/models/), offline synthetic
// bootstrap fallback, and go build -overlay merging with schedgen's overlay.
package modelpack

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// SchemaVersion is the current supported models.lock.json schema version.
const SchemaVersion = 1

// Lockfile is the committed text manifest pinning .f32 model artifacts.
type Lockfile struct {
	SchemaVersion int     `json:"schema_version"`
	Models        []Entry `json:"models"`
}

// Entry pins a single embedded .f32 model weight file.
type Entry struct {
	EmbedPath       string             `json:"embed_path"`
	SHA256          string             `json:"sha256"`
	Bytes           int64              `json:"bytes"`
	URL             string             `json:"url"`
	ModelVersion    string             `json:"model_version"`
	TrainMetrics    map[string]float64 `json:"train_metrics,omitempty"`
	BootstrapSHA256 string             `json:"bootstrap_sha256"`
}

// GoOverlay matches the JSON schema accepted by `go build -overlay`.
type GoOverlay struct {
	Replace map[string]string `json:"Replace"`
}

// Source indicates how a model entry was satisfied during resolution.
type Source string

const (
	SourceBootstrap         Source = "bootstrap"
	SourceBootstrapFallback Source = "bootstrap_fallback"
	SourceCache             Source = "cache"
	SourceFetched           Source = "fetched"
)

// ResolvedEntry records the resolution outcome for a single lockfile entry.
type ResolvedEntry struct {
	EmbedPath   string `json:"embed_path"`
	SHA256      string `json:"sha256"`
	Bytes       int64  `json:"bytes"`
	Source      Source `json:"source"`
	OverlayPath string `json:"overlay_path,omitempty"`
	Warning     string `json:"warning,omitempty"`
}

// Resolution summarizes a full lockfile resolution and overlay merge.
type Resolution struct {
	Entries     []ResolvedEntry   `json:"entries"`
	OverlayPath string            `json:"overlay_path,omitempty"`
	Replace     map[string]string `json:"replace"`
}

// ResolveOptions configures lockfile resolution and overlay generation.
type ResolveOptions struct {
	RepoRoot             string
	CacheDir             string
	BaseOverlayPath      string
	OutOverlayPath       string
	Offline              bool
	AllowOfflineFallback bool
	HTTPClient           *http.Client
}

// ErrChecksumMismatch indicates a fetched or cached artifact failed SHA-256 verification.
var ErrChecksumMismatch = errors.New("modelpack: sha256 mismatch")

// ErrSizeMismatch indicates a fetched or cached artifact failed byte-length verification.
var ErrSizeMismatch = errors.New("modelpack: byte size mismatch")

// ErrOverlayConflict indicates the base overlay maps a path owned by models.lock.json.
var ErrOverlayConflict = errors.New("modelpack: base overlay conflicts with locked model path")

// ErrSymlinkNotAllowed indicates a symlink was encountered where a regular file is required.
var ErrSymlinkNotAllowed = errors.New("modelpack: symlink not allowed")

// LoadLockfile reads, parses, and validates a models.lock.json file.
func LoadLockfile(lockPath string) (*Lockfile, error) {
	data, err := os.ReadFile(lockPath)
	if err != nil {
		return nil, fmt.Errorf("read lockfile %s: %w", lockPath, err)
	}
	var lf Lockfile
	if err := json.Unmarshal(data, &lf); err != nil {
		return nil, fmt.Errorf("parse lockfile %s: %w", lockPath, err)
	}
	if err := lf.Validate(); err != nil {
		return nil, fmt.Errorf("validate lockfile %s: %w", lockPath, err)
	}
	return &lf, nil
}

// Validate checks schema invariants on a Lockfile.
func (lf *Lockfile) Validate() error {
	if lf == nil {
		return errors.New("nil lockfile")
	}
	if lf.SchemaVersion != SchemaVersion {
		return fmt.Errorf("unsupported schema_version %d (want %d)", lf.SchemaVersion, SchemaVersion)
	}
	if len(lf.Models) == 0 {
		return errors.New("lockfile contains no models")
	}
	seen := make(map[string]struct{}, len(lf.Models))
	for i, e := range lf.Models {
		if err := validateEntry(e); err != nil {
			return fmt.Errorf("models[%d] (%q): %w", i, e.EmbedPath, err)
		}
		if _, dup := seen[e.EmbedPath]; dup {
			return fmt.Errorf("duplicate embed_path %q", e.EmbedPath)
		}
		seen[e.EmbedPath] = struct{}{}
	}
	return nil
}

func validateEntry(e Entry) error {
	if e.EmbedPath == "" {
		return errors.New("embed_path is required")
	}
	if strings.ContainsRune(e.EmbedPath, '\x00') {
		return fmt.Errorf("embed_path %q contains NUL byte", e.EmbedPath)
	}
	if strings.HasPrefix(e.EmbedPath, "/") || strings.Contains(e.EmbedPath, "\\") || filepath.VolumeName(filepath.FromSlash(e.EmbedPath)) != "" {
		return fmt.Errorf("embed_path %q must be a relative slash path", e.EmbedPath)
	}
	cleaned := path.Clean(e.EmbedPath)
	if cleaned != e.EmbedPath || cleaned == "." || strings.HasPrefix(cleaned, "../") || cleaned == ".." {
		return fmt.Errorf("embed_path %q must be clean and stay within repo root", e.EmbedPath)
	}
	if !isHexSHA256(e.SHA256) {
		return fmt.Errorf("invalid sha256 %q", e.SHA256)
	}
	if !isHexSHA256(e.BootstrapSHA256) {
		return fmt.Errorf("invalid bootstrap_sha256 %q", e.BootstrapSHA256)
	}
	if e.Bytes <= 0 {
		return fmt.Errorf("bytes must be > 0 (got %d)", e.Bytes)
	}
	if strings.TrimSpace(e.ModelVersion) == "" {
		return errors.New("model_version is required")
	}
	return nil
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// HashFile returns the lowercase hex SHA-256 digest and byte size of path.
func HashFile(filePath string) (string, int64, error) {
	f, err := os.Open(filePath)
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

// VerifyFile checks that filePath is a regular file (never a symlink) matching
// expectedSHA256 and, if expectedBytes > 0, also matching expectedBytes.
func VerifyFile(filePath, expectedSHA256 string, expectedBytes int64) (int64, error) {
	info, err := os.Lstat(filePath)
	if err != nil {
		return 0, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("%w: %s", ErrSymlinkNotAllowed, filePath)
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("modelpack: %s is not a regular file", filePath)
	}
	sum, n, err := HashFile(filePath)
	if err != nil {
		return 0, err
	}
	if expectedBytes > 0 && n != expectedBytes {
		return n, fmt.Errorf("%w: %s has %d bytes, want %d", ErrSizeMismatch, filePath, n, expectedBytes)
	}
	if sum != expectedSHA256 {
		return n, fmt.Errorf("%w: %s has sha256 %s, want %s", ErrChecksumMismatch, filePath, sum, expectedSHA256)
	}
	return n, nil
}

// verifyBootstrapFile rejects symlinks at any path component inside repoRoot
// before verifying SHA-256 (and expectedBytes when > 0) of the bootstrap file.
func verifyBootstrapFile(repoRoot, embedPath, expectedSHA256 string, expectedBytes int64) (int64, error) {
	cur := repoRoot
	for _, seg := range strings.Split(embedPath, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return 0, fmt.Errorf("invalid embed_path segment %q", seg)
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if err != nil {
			return 0, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return 0, fmt.Errorf("%w: %s", ErrSymlinkNotAllowed, cur)
		}
	}
	return VerifyFile(cur, expectedSHA256, expectedBytes)
}

// VerifyBootstrap checks that every entry's checked-in bootstrap .f32 file
// exists as a regular non-symlink file under repoRoot and matches its bootstrap_sha256.
func VerifyBootstrap(repoRoot string, lf *Lockfile) error {
	if err := lf.Validate(); err != nil {
		return err
	}
	if repoRoot == "" {
		repoRoot = "."
	}
	for _, e := range lf.Models {
		var expectedBytes int64
		if e.SHA256 == e.BootstrapSHA256 {
			expectedBytes = e.Bytes
		}
		if _, err := verifyBootstrapFile(repoRoot, e.EmbedPath, e.BootstrapSHA256, expectedBytes); err != nil {
			return fmt.Errorf("bootstrap %s: %w", e.EmbedPath, err)
		}
	}
	return nil
}

// Resolve resolves all models in lf, fetches and SHA-256-verifies any non-bootstrap
// artifacts into opts.CacheDir (falling back to the verified bootstrap when offline),
// and merges the resulting replacements with opts.BaseOverlayPath.
func Resolve(ctx context.Context, lf *Lockfile, opts ResolveOptions) (*Resolution, error) {
	if err := lf.Validate(); err != nil {
		return nil, err
	}
	repoRoot := opts.RepoRoot
	if repoRoot == "" {
		repoRoot = "."
	}
	cacheDir := opts.CacheDir
	if cacheDir == "" {
		cacheDir = filepath.Join(repoRoot, ".cache", "models")
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}

	replacements := make(map[string]string)
	entries := make([]ResolvedEntry, 0, len(lf.Models))

	for _, e := range lf.Models {
		// Layer 1 fast path: target artifact is identical to the checked-in bootstrap.
		if e.SHA256 == e.BootstrapSHA256 {
			n, err := verifyBootstrapFile(repoRoot, e.EmbedPath, e.BootstrapSHA256, e.Bytes)
			if err != nil {
				return nil, fmt.Errorf("verify bootstrap %s: %w", e.EmbedPath, err)
			}
			entries = append(entries, ResolvedEntry{
				EmbedPath: e.EmbedPath,
				SHA256:    e.BootstrapSHA256,
				Bytes:     n,
				Source:    SourceBootstrap,
			})
			continue
		}

		// Layer 2 cache check.
		cachePath := filepath.Join(cacheDir, e.SHA256+".f32")
		if n, err := VerifyFile(cachePath, e.SHA256, e.Bytes); err == nil {
			relOrAbs := overlayTargetPath(repoRoot, cachePath)
			replacements[e.EmbedPath] = relOrAbs
			entries = append(entries, ResolvedEntry{
				EmbedPath:   e.EmbedPath,
				SHA256:      e.SHA256,
				Bytes:       n,
				Source:      SourceCache,
				OverlayPath: relOrAbs,
			})
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("verify cache %s: %w", e.EmbedPath, err)
		}

		// Offline mode or empty URL (when fallback allowed): fall back to verified Layer 1 bootstrap.
		trimmedURL := strings.TrimSpace(e.URL)
		if opts.Offline || (trimmedURL == "" && opts.AllowOfflineFallback) {
			n, err := verifyBootstrapFile(repoRoot, e.EmbedPath, e.BootstrapSHA256, 0)
			if err != nil {
				return nil, fmt.Errorf("offline bootstrap fallback %s: %w", e.EmbedPath, err)
			}
			reason := "offline mode"
			if !opts.Offline {
				reason = "no artifact url configured"
			}
			entries = append(entries, ResolvedEntry{
				EmbedPath: e.EmbedPath,
				SHA256:    e.BootstrapSHA256,
				Bytes:     n,
				Source:    SourceBootstrapFallback,
				Warning:   fmt.Sprintf("using bootstrap (%s)", reason),
			})
			continue
		}
		if trimmedURL == "" {
			return nil, fmt.Errorf("resolve %s: no artifact url configured and offline fallback disabled", e.EmbedPath)
		}

		// Fetch and verify into cacheDir.
		n, err := fetchAndVerify(ctx, client, trimmedURL, cachePath, e.SHA256, e.Bytes)
		if err != nil {
			// Never silently fall back on a cryptographic or size mismatch.
			if errors.Is(err, ErrChecksumMismatch) || errors.Is(err, ErrSizeMismatch) {
				return nil, fmt.Errorf("fetch %s: %w", e.EmbedPath, err)
			}
			if !opts.AllowOfflineFallback {
				return nil, fmt.Errorf("fetch %s: %w", e.EmbedPath, err)
			}
			bn, berr := verifyBootstrapFile(repoRoot, e.EmbedPath, e.BootstrapSHA256, 0)
			if berr != nil {
				return nil, fmt.Errorf("fetch %s failed (%v) and bootstrap fallback failed: %w", e.EmbedPath, err, berr)
			}
			entries = append(entries, ResolvedEntry{
				EmbedPath: e.EmbedPath,
				SHA256:    e.BootstrapSHA256,
				Bytes:     bn,
				Source:    SourceBootstrapFallback,
				Warning:   fmt.Sprintf("fetch failed (%v); using bootstrap", err),
			})
			continue
		}

		relOrAbs := overlayTargetPath(repoRoot, cachePath)
		replacements[e.EmbedPath] = relOrAbs
		entries = append(entries, ResolvedEntry{
			EmbedPath:   e.EmbedPath,
			SHA256:      e.SHA256,
			Bytes:       n,
			Source:      SourceFetched,
			OverlayPath: relOrAbs,
		})
	}

	lockedPaths := make([]string, 0, len(lf.Models))
	for _, e := range lf.Models {
		lockedPaths = append(lockedPaths, e.EmbedPath)
	}
	merged, err := mergeOverlay(repoRoot, opts.BaseOverlayPath, lockedPaths, replacements)
	if err != nil {
		return nil, err
	}
	if opts.OutOverlayPath != "" {
		if err := WriteOverlay(opts.OutOverlayPath, merged); err != nil {
			return nil, err
		}
	}

	return &Resolution{
		Entries:     entries,
		OverlayPath: opts.OutOverlayPath,
		Replace:     merged.Replace,
	}, nil
}

func overlayTargetPath(repoRoot, target string) string {
	absRoot, err1 := filepath.Abs(repoRoot)
	absTarget, err2 := filepath.Abs(target)
	if err1 == nil && err2 == nil {
		if rel, err := filepath.Rel(absRoot, absTarget); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return filepath.ToSlash(rel)
		}
		return filepath.ToSlash(absTarget)
	}
	return filepath.ToSlash(target)
}

func fetchAndVerify(ctx context.Context, client *http.Client, rawURL, destPath, expectedSHA256 string, expectedBytes int64) (int64, error) {
	parsedURL, err := url.Parse(rawURL)
	if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" {
		return 0, fmt.Errorf("invalid model artifact url %q", rawURL)
	}
	if info, statErr := os.Lstat(destPath); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return 0, fmt.Errorf("%w: %s", ErrSymlinkNotAllowed, destPath)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return 0, fmt.Errorf("stat cache path %s: %w", destPath, statErr)
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return 0, fmt.Errorf("create cache dir: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("http get: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("http status %d for %s", resp.StatusCode, rawURL)
	}

	tmp, err := os.CreateTemp(filepath.Dir(destPath), ".modelpack-*.tmp")
	if err != nil {
		return 0, fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), resp.Body)
	if closeErr := tmp.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	if err != nil {
		return 0, fmt.Errorf("download body: %w", err)
	}
	if expectedBytes > 0 && n != expectedBytes {
		return n, fmt.Errorf("%w: downloaded %d bytes from %s, want %d", ErrSizeMismatch, n, rawURL, expectedBytes)
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if sum != expectedSHA256 {
		return n, fmt.Errorf("%w: downloaded sha256 %s from %s, want %s", ErrChecksumMismatch, sum, rawURL, expectedSHA256)
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		return 0, fmt.Errorf("chmod temp file: %w", err)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return 0, fmt.Errorf("commit cache file: %w", err)
	}
	cleanup = false
	return n, nil
}

// MergeOverlay loads baseOverlayPath (if non-empty and present) and merges
// modelReplacements into its Replace map without mutating the base file.
func MergeOverlay(baseOverlayPath string, modelReplacements map[string]string) (*GoOverlay, error) {
	return MergeOverlayInRoot("", baseOverlayPath, modelReplacements)
}

// MergeOverlayInRoot loads baseOverlayPath and merges modelReplacements into its
// Replace map while canonicalizing relative and absolute paths against repoRoot.
func MergeOverlayInRoot(repoRoot, baseOverlayPath string, modelReplacements map[string]string) (*GoOverlay, error) {
	locked := make([]string, 0, len(modelReplacements))
	for k := range modelReplacements {
		locked = append(locked, k)
	}
	sort.Strings(locked)
	return mergeOverlay(repoRoot, baseOverlayPath, locked, modelReplacements)
}

type canonicalKey struct {
	canonAbs   string
	canonReal  string
	displayKey string
}

func resolveOverlayRoots(repoRoot string) (absRoot, realRoot string, err error) {
	if repoRoot == "" {
		repoRoot = "."
	}
	absNative, err := filepath.Abs(repoRoot)
	if err != nil {
		return "", "", fmt.Errorf("resolve repo root %q: %w", repoRoot, err)
	}
	absNative = filepath.Clean(absNative)
	absRoot = filepath.ToSlash(absNative)
	if resolved, err := filepath.EvalSymlinks(absNative); err == nil {
		resolved = filepath.Clean(resolved)
		if r := filepath.ToSlash(resolved); r != absRoot {
			realRoot = r
		}
	}
	return absRoot, realRoot, nil
}

func canonicalizeOverlayKey(absRoot, realRoot, raw string) (canonicalKey, error) {
	if raw == "" || strings.ContainsRune(raw, '\x00') {
		return canonicalKey{}, fmt.Errorf("invalid overlay key %q", raw)
	}
	slashed := strings.ReplaceAll(raw, "\\", "/")
	isAbs := strings.HasPrefix(slashed, "/") || filepath.IsAbs(filepath.FromSlash(slashed))
	if isAbs {
		cleaned := cleanAbsoluteSlashPath(slashed)
		if cleaned == "/" || cleaned == "" {
			return canonicalKey{}, fmt.Errorf("invalid overlay key %q", raw)
		}
		return canonicalKey{
			canonAbs:   cleaned,
			displayKey: cleaned,
		}, nil
	}
	display := path.Clean(slashed)
	if display == "." || display == "" || display == ".." {
		return canonicalKey{}, fmt.Errorf("invalid overlay key %q", raw)
	}
	canonAbs := cleanAbsoluteSlashPath(strings.TrimRight(absRoot, "/") + "/" + slashed)
	var canonReal string
	if realRoot != "" {
		canonReal = cleanAbsoluteSlashPath(strings.TrimRight(realRoot, "/") + "/" + slashed)
	}
	return canonicalKey{
		canonAbs:   canonAbs,
		canonReal:  canonReal,
		displayKey: display,
	}, nil
}

func cleanAbsoluteSlashPath(slashed string) string {
	native := filepath.FromSlash(slashed)
	if filepath.VolumeName(native) != "" {
		return filepath.ToSlash(filepath.Clean(native))
	}
	return path.Clean(slashed)
}

func addLockedKeyVariants(lockedSet map[string]struct{}, ck canonicalKey) {
	lockedSet[ck.canonAbs] = struct{}{}
	if ck.canonReal != "" {
		lockedSet[ck.canonReal] = struct{}{}
	}
	if resolved, err := filepath.EvalSymlinks(filepath.FromSlash(ck.canonAbs)); err == nil {
		lockedSet[cleanAbsoluteSlashPath(filepath.ToSlash(resolved))] = struct{}{}
	}
}

func isLockedKeyConflict(lockedSet map[string]struct{}, ck canonicalKey) bool {
	if _, ok := lockedSet[ck.canonAbs]; ok {
		return true
	}
	if ck.canonReal != "" {
		if _, ok := lockedSet[ck.canonReal]; ok {
			return true
		}
	}
	if resolved, err := filepath.EvalSymlinks(filepath.FromSlash(ck.canonAbs)); err == nil {
		if _, ok := lockedSet[cleanAbsoluteSlashPath(filepath.ToSlash(resolved))]; ok {
			return true
		}
	}
	return false
}

func mergeOverlay(repoRoot, baseOverlayPath string, lockedPaths []string, modelReplacements map[string]string) (*GoOverlay, error) {
	absRoot, realRoot, err := resolveOverlayRoots(repoRoot)
	if err != nil {
		return nil, err
	}
	merged := &GoOverlay{
		Replace: make(map[string]string),
	}
	lockedSet := make(map[string]struct{}, len(lockedPaths)*2)
	for _, p := range lockedPaths {
		ck, err := canonicalizeOverlayKey(absRoot, realRoot, p)
		if err != nil {
			return nil, fmt.Errorf("locked path %q: %w", p, err)
		}
		addLockedKeyVariants(lockedSet, ck)
	}
	if baseOverlayPath != "" {
		data, err := os.ReadFile(baseOverlayPath)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("read base overlay %s: %w", baseOverlayPath, err)
			}
		} else {
			var base GoOverlay
			if err := json.Unmarshal(data, &base); err != nil {
				return nil, fmt.Errorf("parse base overlay %s: %w", baseOverlayPath, err)
			}
			baseKeys := make([]string, 0, len(base.Replace))
			for k := range base.Replace {
				baseKeys = append(baseKeys, k)
			}
			sort.Strings(baseKeys)
			seenBase := make(map[string]string, len(baseKeys))
			for _, k := range baseKeys {
				v := base.Replace[k]
				if strings.ContainsRune(v, '\x00') {
					return nil, fmt.Errorf("base overlay value for %q contains NUL byte", k)
				}
				ck, err := canonicalizeOverlayKey(absRoot, realRoot, k)
				if err != nil {
					return nil, fmt.Errorf("base overlay key %q: %w", k, err)
				}
				if isLockedKeyConflict(lockedSet, ck) {
					return nil, fmt.Errorf("%w: base overlay maps %q", ErrOverlayConflict, k)
				}
				if prev, dup := seenBase[ck.canonAbs]; dup {
					return nil, fmt.Errorf("%w: base overlay maps duplicate canonical path %q (%q and %q)", ErrOverlayConflict, ck.canonAbs, prev, k)
				}
				seenBase[ck.canonAbs] = k
				merged.Replace[ck.displayKey] = v
			}
		}
	}
	keys := make([]string, 0, len(modelReplacements))
	for k := range modelReplacements {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	seenModels := make(map[string]string, len(keys))
	for _, k := range keys {
		v := modelReplacements[k]
		if strings.ContainsRune(v, '\x00') {
			return nil, fmt.Errorf("model replacement value for %q contains NUL byte", k)
		}
		ck, err := canonicalizeOverlayKey(absRoot, realRoot, k)
		if err != nil {
			return nil, fmt.Errorf("model replacement key %q: %w", k, err)
		}
		if prev, dup := seenModels[ck.canonAbs]; dup {
			return nil, fmt.Errorf("%w: duplicate model replacement canonical path %q (%q and %q)", ErrOverlayConflict, ck.canonAbs, prev, k)
		}
		seenModels[ck.canonAbs] = k
		if _, exists := merged.Replace[ck.displayKey]; exists {
			return nil, fmt.Errorf("%w: overlay already maps %q", ErrOverlayConflict, ck.displayKey)
		}
		merged.Replace[ck.displayKey] = v
	}
	return merged, nil
}

// WriteOverlay atomically writes overlay as indented JSON to outPath.
func WriteOverlay(outPath string, overlay *GoOverlay) error {
	if overlay == nil {
		return errors.New("nil overlay")
	}
	if strings.TrimSpace(outPath) == "" {
		return errors.New("empty overlay output path")
	}
	toWrite := overlay
	if overlay.Replace == nil {
		toWrite = &GoOverlay{Replace: map[string]string{}}
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return fmt.Errorf("create overlay dir: %w", err)
	}
	data, err := json.MarshalIndent(toWrite, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal overlay: %w", err)
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(filepath.Dir(outPath), ".overlay-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp overlay: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp overlay: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp overlay: %w", err)
	}
	if err := os.Rename(tmpPath, outPath); err != nil {
		return fmt.Errorf("commit overlay %s: %w", outPath, err)
	}
	cleanup = false
	return nil
}
