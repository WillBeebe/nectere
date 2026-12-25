package modelpack

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func writeTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestLockfileValidate(t *testing.T) {
	validHash := sha256Hex([]byte("bootstrap-bytes"))
	valid := &Lockfile{
		SchemaVersion: SchemaVersion,
		Models: []Entry{
			{
				EmbedPath:       "internal/cogitamus/plan.f32",
				SHA256:          validHash,
				Bytes:           15,
				URL:             "",
				ModelVersion:    "bootstrap-v1",
				BootstrapSHA256: validHash,
			},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid lockfile, got error: %v", err)
	}

	cases := []struct {
		name string
		lf   *Lockfile
	}{
		{
			name: "bad schema version",
			lf:   &Lockfile{SchemaVersion: 99, Models: valid.Models},
		},
		{
			name: "empty models",
			lf:   &Lockfile{SchemaVersion: SchemaVersion},
		},
		{
			name: "path traversal",
			lf: &Lockfile{
				SchemaVersion: SchemaVersion,
				Models: []Entry{{
					EmbedPath:       "../outside.f32",
					SHA256:          validHash,
					Bytes:           15,
					ModelVersion:    "v1",
					BootstrapSHA256: validHash,
				}},
			},
		},
		{
			name: "invalid sha256",
			lf: &Lockfile{
				SchemaVersion: SchemaVersion,
				Models: []Entry{{
					EmbedPath:       "internal/cogitamus/plan.f32",
					SHA256:          "not-a-sha",
					Bytes:           15,
					ModelVersion:    "v1",
					BootstrapSHA256: validHash,
				}},
			},
		},
		{
			name: "duplicate embed_path",
			lf: &Lockfile{
				SchemaVersion: SchemaVersion,
				Models:        []Entry{valid.Models[0], valid.Models[0]},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.lf.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestResolveFetchCacheAndOverlayMerge(t *testing.T) {
	repoRoot := t.TempDir()
	bootstrapBytes := []byte("synthetic-bootstrap-f32")
	trainedBytes := []byte("telemetry-trained-weights-f32-v2")

	embedPath := "internal/cogitamus/difficulty/difficulty_v1.f32"
	writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)

	baseOverlayPath := filepath.Join(repoRoot, "internal", "mcp", "schedgen", "overlay.json")
	writeTestFile(t, baseOverlayPath, []byte(`{
  "Replace": {
    "internal/mcp/fari_embed.go": "",
    "internal/mcp/node_sched_desc.go": "dist/.fari/node_sched_desc.go"
  }
}`))

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(trainedBytes)
	}))
	defer srv.Close()

	lf := &Lockfile{
		SchemaVersion: SchemaVersion,
		Models: []Entry{
			{
				EmbedPath:       embedPath,
				SHA256:          sha256Hex(trainedBytes),
				Bytes:           int64(len(trainedBytes)),
				URL:             srv.URL + "/difficulty_v1.f32",
				ModelVersion:    "trained-v2",
				TrainMetrics:    map[string]float64{"val_loss": 0.12},
				BootstrapSHA256: sha256Hex(bootstrapBytes),
			},
		},
	}

	cacheDir := filepath.Join(repoRoot, ".cache", "models")
	outOverlay := filepath.Join(cacheDir, "overlay.json")

	res1, err := Resolve(context.Background(), lf, ResolveOptions{
		RepoRoot:             repoRoot,
		CacheDir:             cacheDir,
		BaseOverlayPath:      baseOverlayPath,
		OutOverlayPath:       outOverlay,
		AllowOfflineFallback: true,
		HTTPClient:           srv.Client(),
	})
	if err != nil {
		t.Fatalf("first resolve failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 HTTP hit, got %d", hits.Load())
	}
	if len(res1.Entries) != 1 || res1.Entries[0].Source != SourceFetched {
		t.Fatalf("expected SourceFetched, got %+v", res1.Entries)
	}

	// Verify merged overlay preserves schedgen entries and adds model replacement.
	rawOverlay, err := os.ReadFile(outOverlay)
	if err != nil {
		t.Fatalf("read merged overlay: %v", err)
	}
	var parsed GoOverlay
	if err := json.Unmarshal(rawOverlay, &parsed); err != nil {
		t.Fatalf("parse merged overlay: %v", err)
	}
	if v, ok := parsed.Replace["internal/mcp/fari_embed.go"]; !ok || v != "" {
		t.Fatalf("schedgen deletion entry lost: %+v", parsed.Replace)
	}
	if parsed.Replace["internal/mcp/node_sched_desc.go"] != "dist/.fari/node_sched_desc.go" {
		t.Fatalf("schedgen replace entry lost: %+v", parsed.Replace)
	}
	wantRel := ".cache/models/" + sha256Hex(trainedBytes) + ".f32"
	if parsed.Replace[embedPath] != wantRel {
		t.Fatalf("expected overlay replacement %q, got %q", wantRel, parsed.Replace[embedPath])
	}

	// Second resolve must hit cache with zero additional HTTP calls.
	res2, err := Resolve(context.Background(), lf, ResolveOptions{
		RepoRoot:        repoRoot,
		CacheDir:        cacheDir,
		BaseOverlayPath: baseOverlayPath,
		OutOverlayPath:  outOverlay,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("second resolve failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected cache hit with still 1 HTTP hit, got %d", hits.Load())
	}
	if res2.Entries[0].Source != SourceCache {
		t.Fatalf("expected SourceCache, got %+v", res2.Entries[0])
	}
}

func TestResolveRejectsSHA256Mismatch(t *testing.T) {
	repoRoot := t.TempDir()
	bootstrapBytes := []byte("bootstrap-bytes")
	expectedBytes := []byte("expected-trained-bytes")
	tamperedBytes := []byte("tampered-trained-bytes")

	embedPath := "internal/cogitamus/plan.f32"
	writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(tamperedBytes)
	}))
	defer srv.Close()

	lf := &Lockfile{
		SchemaVersion: SchemaVersion,
		Models: []Entry{
			{
				EmbedPath:       embedPath,
				SHA256:          sha256Hex(expectedBytes),
				Bytes:           int64(len(expectedBytes)),
				URL:             srv.URL + "/plan.f32",
				ModelVersion:    "v2",
				BootstrapSHA256: sha256Hex(bootstrapBytes),
			},
		},
	}

	cacheDir := filepath.Join(repoRoot, ".cache", "models")
	_, err := Resolve(context.Background(), lf, ResolveOptions{
		RepoRoot:             repoRoot,
		CacheDir:             cacheDir,
		AllowOfflineFallback: true, // must STILL reject checksum mismatch
		HTTPClient:           srv.Client(),
	})
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}

	// Ensure tampered artifact was not committed to cache.
	if _, statErr := os.Stat(filepath.Join(cacheDir, sha256Hex(expectedBytes)+".f32")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("tampered file must not exist in cache, statErr=%v", statErr)
	}
}

func TestResolveOfflineAndNetworkFallback(t *testing.T) {
	repoRoot := t.TempDir()
	bootstrapBytes := []byte("bootstrap-fallback-bytes")
	remoteBytes := []byte("remote-trained-bytes")

	embedPath := "internal/cogitamus/arbiter.f32"
	writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)

	lf := &Lockfile{
		SchemaVersion: SchemaVersion,
		Models: []Entry{
			{
				EmbedPath:       embedPath,
				SHA256:          sha256Hex(remoteBytes),
				Bytes:           int64(len(remoteBytes)),
				URL:             "http://127.0.0.1:1/unreachable.f32",
				ModelVersion:    "v2",
				BootstrapSHA256: sha256Hex(bootstrapBytes),
			},
		},
	}

	// Explicit offline mode falls back to verified bootstrap without overlay entry.
	resOffline, err := Resolve(context.Background(), lf, ResolveOptions{
		RepoRoot: repoRoot,
		CacheDir: filepath.Join(repoRoot, ".cache", "models"),
		Offline:  true,
	})
	if err != nil {
		t.Fatalf("offline resolve failed: %v", err)
	}
	if resOffline.Entries[0].Source != SourceBootstrapFallback {
		t.Fatalf("expected SourceBootstrapFallback, got %+v", resOffline.Entries[0])
	}
	if _, replaced := resOffline.Replace[embedPath]; replaced {
		t.Fatalf("offline bootstrap fallback should not add overlay replacement: %+v", resOffline.Replace)
	}

	// Unreachable URL with AllowOfflineFallback also falls back to bootstrap.
	resNet, err := Resolve(context.Background(), lf, ResolveOptions{
		RepoRoot:             repoRoot,
		CacheDir:             filepath.Join(repoRoot, ".cache", "models"),
		AllowOfflineFallback: true,
	})
	if err != nil {
		t.Fatalf("network fallback resolve failed: %v", err)
	}
	if resNet.Entries[0].Source != SourceBootstrapFallback {
		t.Fatalf("expected SourceBootstrapFallback on network error, got %+v", resNet.Entries[0])
	}
}

func TestResolveRejectsCorruptAndTruncatedCacheOffline(t *testing.T) {
	bootstrapBytes := []byte("bootstrap-valid-bytes")
	targetBytes := []byte("expected-cached-bytes")
	wrongSameLen := []byte("tampered-cached-bytes")
	truncatedBytes := []byte("short")

	embedPath := "internal/cogitamus/arbiter.f32"
	targetHash := sha256Hex(targetBytes)
	lf := &Lockfile{
		SchemaVersion: SchemaVersion,
		Models: []Entry{
			{
				EmbedPath:       embedPath,
				SHA256:          targetHash,
				Bytes:           int64(len(targetBytes)),
				URL:             "",
				ModelVersion:    "v2",
				BootstrapSHA256: sha256Hex(bootstrapBytes),
			},
		},
	}

	t.Run("corrupt same-length cache offline", func(t *testing.T) {
		repoRoot := t.TempDir()
		writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)
		cacheDir := filepath.Join(repoRoot, ".cache", "models")
		writeTestFile(t, filepath.Join(cacheDir, targetHash+".f32"), wrongSameLen)

		_, err := Resolve(context.Background(), lf, ResolveOptions{
			RepoRoot: repoRoot,
			CacheDir: cacheDir,
			Offline:  true,
		})
		if !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("expected ErrChecksumMismatch for corrupt offline cache, got %v", err)
		}
	})

	t.Run("truncated cache offline", func(t *testing.T) {
		repoRoot := t.TempDir()
		writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)
		cacheDir := filepath.Join(repoRoot, ".cache", "models")
		writeTestFile(t, filepath.Join(cacheDir, targetHash+".f32"), truncatedBytes)

		_, err := Resolve(context.Background(), lf, ResolveOptions{
			RepoRoot: repoRoot,
			CacheDir: cacheDir,
			Offline:  true,
		})
		if !errors.Is(err, ErrSizeMismatch) {
			t.Fatalf("expected ErrSizeMismatch for truncated offline cache, got %v", err)
		}
	})
}

func TestResolveRejectsConflictingBaseOverlayMappings(t *testing.T) {
	bootstrapBytes := []byte("bootstrap-valid-bytes")
	remoteBytes := []byte("remote-trained-bytes")
	embedPath := "internal/cogitamus/arbiter.f32"

	cases := []struct {
		name        string
		lf          *Lockfile
		baseOverlay string
		offline     bool
	}{
		{
			name: "bootstrap path replaced by base overlay",
			lf: &Lockfile{
				SchemaVersion: SchemaVersion,
				Models: []Entry{{
					EmbedPath:       embedPath,
					SHA256:          sha256Hex(bootstrapBytes),
					Bytes:           int64(len(bootstrapBytes)),
					ModelVersion:    "bootstrap-v1",
					BootstrapSHA256: sha256Hex(bootstrapBytes),
				}},
			},
			baseOverlay: `{"Replace":{"internal/cogitamus/arbiter.f32":"other.f32","internal/mcp/fari_embed.go":""}}`,
		},
		{
			name: "offline fallback path deleted by base overlay",
			lf: &Lockfile{
				SchemaVersion: SchemaVersion,
				Models: []Entry{{
					EmbedPath:       embedPath,
					SHA256:          sha256Hex(remoteBytes),
					Bytes:           int64(len(remoteBytes)),
					ModelVersion:    "v2",
					BootstrapSHA256: sha256Hex(bootstrapBytes),
				}},
			},
			baseOverlay: `{"Replace":{"internal/cogitamus/arbiter.f32":""}}`,
			offline:     true,
		},
		{
			name: "normalized equivalent key collision",
			lf: &Lockfile{
				SchemaVersion: SchemaVersion,
				Models: []Entry{{
					EmbedPath:       embedPath,
					SHA256:          sha256Hex(bootstrapBytes),
					Bytes:           int64(len(bootstrapBytes)),
					ModelVersion:    "bootstrap-v1",
					BootstrapSHA256: sha256Hex(bootstrapBytes),
				}},
			},
			baseOverlay: `{"Replace":{"./internal/cogitamus//arbiter.f32":"other.f32"}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repoRoot := t.TempDir()
			writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)
			baseOverlayPath := filepath.Join(repoRoot, "internal", "mcp", "schedgen", "overlay.json")
			writeTestFile(t, baseOverlayPath, []byte(tc.baseOverlay))

			_, err := Resolve(context.Background(), tc.lf, ResolveOptions{
				RepoRoot:        repoRoot,
				CacheDir:        filepath.Join(repoRoot, ".cache", "models"),
				BaseOverlayPath: baseOverlayPath,
				Offline:         tc.offline,
			})
			if !errors.Is(err, ErrOverlayConflict) {
				t.Fatalf("expected ErrOverlayConflict, got %v", err)
			}
		})
	}
}

func TestResolveRejectsAbsoluteAndTraversalBaseOverlayCollisions(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	bootstrapBytes := []byte("bootstrap-valid-bytes")
	remoteBytes := []byte("remote-trained-bytes")
	embedPath := "internal/cogitamus/arbiter.f32"

	makeLockfile := func(offlineFallback bool) *Lockfile {
		targetBytes := bootstrapBytes
		if offlineFallback {
			targetBytes = remoteBytes
		}
		return &Lockfile{
			SchemaVersion: SchemaVersion,
			Models: []Entry{{
				EmbedPath:       embedPath,
				SHA256:          sha256Hex(targetBytes),
				Bytes:           int64(len(targetBytes)),
				ModelVersion:    "v2",
				BootstrapSHA256: sha256Hex(bootstrapBytes),
			}},
		}
	}

	cases := []struct {
		name            string
		offlineFallback bool
		buildBase       func(t *testing.T, repoRoot string) map[string]string
	}{
		{
			name:            "absolute path against offline bootstrap fallback",
			offlineFallback: true,
			buildBase: func(t *testing.T, repoRoot string) map[string]string {
				return map[string]string{
					filepath.ToSlash(filepath.Join(repoRoot, "internal", "cogitamus", "arbiter.f32")): "other.f32",
					"internal/mcp/fari_embed.go": "",
				}
			},
		},
		{
			name:            "absolute deletion against layer 1 bootstrap",
			offlineFallback: false,
			buildBase: func(t *testing.T, repoRoot string) map[string]string {
				return map[string]string{
					filepath.ToSlash(filepath.Join(repoRoot, "internal", "cogitamus", "arbiter.f32")): "",
				}
			},
		},
		{
			name:            "absolute path with dot and double slash and dotdot segments",
			offlineFallback: true,
			buildBase: func(t *testing.T, repoRoot string) map[string]string {
				dirtyAbs := filepath.ToSlash(repoRoot) + "/./internal/cogitamus//difficulty/../arbiter.f32"
				return map[string]string{dirtyAbs: "other.f32"}
			},
		},
		{
			name:            "relative dot-slash variant against offline bootstrap",
			offlineFallback: true,
			buildBase: func(t *testing.T, _ string) map[string]string {
				return map[string]string{"./internal/cogitamus/arbiter.f32": "other.f32"}
			},
		},
		{
			name:            "relative parent traversal re-entering repo root",
			offlineFallback: true,
			buildBase: func(t *testing.T, repoRoot string) map[string]string {
				reenter := "../" + filepath.Base(repoRoot) + "/internal/cogitamus/arbiter.f32"
				return map[string]string{reenter: "other.f32"}
			},
		},
		{
			name:            "backslash relative and absolute variants",
			offlineFallback: true,
			buildBase: func(t *testing.T, _ string) map[string]string {
				return map[string]string{`internal\cogitamus\arbiter.f32`: "other.f32"}
			},
		},
		{
			name:            "backslash absolute variant",
			offlineFallback: true,
			buildBase: func(t *testing.T, repoRoot string) map[string]string {
				return map[string]string{
					strings.ReplaceAll(filepath.Join(repoRoot, "internal", "cogitamus", "arbiter.f32"), "/", `\`): "other.f32",
				}
			},
		},
		{
			name:            "duplicate normalized keys inside base overlay",
			offlineFallback: true,
			buildBase: func(t *testing.T, _ string) map[string]string {
				return map[string]string{
					"internal/mcp/node_sched_desc.go":   "a.go",
					"./internal/mcp//node_sched_desc.go": "b.go",
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repoRoot := t.TempDir()
			if absRepo, err := filepath.Abs(repoRoot); err == nil && absRepo == cwd {
				t.Fatalf("expected temp repoRoot %q distinct from cwd %q", absRepo, cwd)
			}
			writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)

			baseOverlayPath := filepath.Join(repoRoot, "internal", "mcp", "schedgen", "overlay.json")
			payload, err := json.Marshal(GoOverlay{Replace: tc.buildBase(t, repoRoot)})
			if err != nil {
				t.Fatalf("marshal base overlay: %v", err)
			}
			writeTestFile(t, baseOverlayPath, payload)

			_, err = Resolve(context.Background(), makeLockfile(tc.offlineFallback), ResolveOptions{
				RepoRoot:        repoRoot,
				CacheDir:        filepath.Join(repoRoot, ".cache", "models"),
				BaseOverlayPath: baseOverlayPath,
				Offline:         tc.offlineFallback,
			})
			if !errors.Is(err, ErrOverlayConflict) {
				t.Fatalf("expected ErrOverlayConflict, got %v", err)
			}
		})
	}

	t.Run("symlinked repo root absolute collision", func(t *testing.T) {
		parent := t.TempDir()
		realRoot := filepath.Join(parent, "real-repo")
		linkRoot := filepath.Join(parent, "link-repo")
		writeTestFile(t, filepath.Join(realRoot, filepath.FromSlash(embedPath)), bootstrapBytes)
		if err := os.Symlink(realRoot, linkRoot); err != nil {
			t.Skipf("symlinks unsupported: %v", err)
		}
		baseOverlayPath := filepath.Join(parent, "overlay.json")
		payload, err := json.Marshal(GoOverlay{Replace: map[string]string{
			filepath.ToSlash(filepath.Join(realRoot, "internal", "cogitamus", "arbiter.f32")): "other.f32",
		}})
		if err != nil {
			t.Fatalf("marshal base overlay: %v", err)
		}
		writeTestFile(t, baseOverlayPath, payload)

		_, err = Resolve(context.Background(), makeLockfile(true), ResolveOptions{
			RepoRoot:        linkRoot,
			CacheDir:        filepath.Join(linkRoot, ".cache", "models"),
			BaseOverlayPath: baseOverlayPath,
			Offline:         true,
		})
		if !errors.Is(err, ErrOverlayConflict) {
			t.Fatalf("expected ErrOverlayConflict via symlinked repo root, got %v", err)
		}
	})

	t.Run("MergeOverlayInRoot rejects absolute collision and canonicalizes non-conflicting keys", func(t *testing.T) {
		repoRoot := t.TempDir()
		baseOverlayPath := filepath.Join(repoRoot, "overlay.json")
		writeTestFile(t, baseOverlayPath, []byte(`{"Replace":{"./internal/mcp//fari_embed.go":""}}`))

		merged, err := MergeOverlayInRoot(repoRoot, baseOverlayPath, map[string]string{
			"internal/cogitamus/arbiter.f32": ".cache/models/abc.f32",
		})
		if err != nil {
			t.Fatalf("expected clean merge, got %v", err)
		}
		if v, ok := merged.Replace["internal/mcp/fari_embed.go"]; !ok || v != "" {
			t.Fatalf("expected canonical key in merged.Replace, got %+v", merged.Replace)
		}
		if _, messy := merged.Replace["./internal/mcp//fari_embed.go"]; messy {
			t.Fatalf("expected non-canonical key not to remain in merged.Replace: %+v", merged.Replace)
		}

		conflictOverlayPath := filepath.Join(repoRoot, "conflict.json")
		conflictPayload, _ := json.Marshal(GoOverlay{Replace: map[string]string{
			filepath.ToSlash(filepath.Join(repoRoot, "internal", "cogitamus", "arbiter.f32")): "other.f32",
		}})
		writeTestFile(t, conflictOverlayPath, conflictPayload)
		_, err = MergeOverlayInRoot(repoRoot, conflictOverlayPath, map[string]string{
			"internal/cogitamus/arbiter.f32": ".cache/models/abc.f32",
		})
		if !errors.Is(err, ErrOverlayConflict) {
			t.Fatalf("expected ErrOverlayConflict from MergeOverlayInRoot, got %v", err)
		}
	})
}

func TestResolveAndVerifyRejectSymlinkTraversal(t *testing.T) {
	payload := []byte("bootstrap-valid-bytes")
	embedPath := "internal/cogitamus/arbiter.f32"
	hash := sha256Hex(payload)

	t.Run("symlinked bootstrap file", func(t *testing.T) {
		outside := filepath.Join(t.TempDir(), "outside.f32")
		writeTestFile(t, outside, payload)

		repoRoot := t.TempDir()
		target := filepath.Join(repoRoot, filepath.FromSlash(embedPath))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Symlink(outside, target); err != nil {
			t.Skipf("symlinks unsupported: %v", err)
		}

		lf := &Lockfile{
			SchemaVersion: SchemaVersion,
			Models: []Entry{{
				EmbedPath:       embedPath,
				SHA256:          hash,
				Bytes:           int64(len(payload)),
				ModelVersion:    "bootstrap-v1",
				BootstrapSHA256: hash,
			}},
		}
		if err := VerifyBootstrap(repoRoot, lf); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("expected ErrSymlinkNotAllowed from VerifyBootstrap, got %v", err)
		}
		if _, err := Resolve(context.Background(), lf, ResolveOptions{RepoRoot: repoRoot, Offline: true}); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("expected ErrSymlinkNotAllowed from Resolve, got %v", err)
		}
	})

	t.Run("symlinked bootstrap directory", func(t *testing.T) {
		outsideDir := t.TempDir()
		writeTestFile(t, filepath.Join(outsideDir, "arbiter.f32"), payload)

		repoRoot := t.TempDir()
		if err := os.MkdirAll(filepath.Join(repoRoot, "internal"), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(repoRoot, "internal", "cogitamus")); err != nil {
			t.Skipf("symlinks unsupported: %v", err)
		}
		lf := &Lockfile{
			SchemaVersion: SchemaVersion,
			Models: []Entry{{
				EmbedPath:       embedPath,
				SHA256:          hash,
				Bytes:           int64(len(payload)),
				ModelVersion:    "bootstrap-v1",
				BootstrapSHA256: hash,
			}},
		}
		if err := VerifyBootstrap(repoRoot, lf); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("expected ErrSymlinkNotAllowed for symlinked dir, got %v", err)
		}
	})

	t.Run("symlinked cache file rejected offline", func(t *testing.T) {
		trained := []byte("trained-model-payload")
		outside := filepath.Join(t.TempDir(), "outside-cache.f32")
		writeTestFile(t, outside, trained)

		repoRoot := t.TempDir()
		writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), payload)
		cacheDir := filepath.Join(repoRoot, ".cache", "models")
		if err := os.MkdirAll(cacheDir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		trainedHash := sha256Hex(trained)
		if err := os.Symlink(outside, filepath.Join(cacheDir, trainedHash+".f32")); err != nil {
			t.Skipf("symlinks unsupported: %v", err)
		}

		lf := &Lockfile{
			SchemaVersion: SchemaVersion,
			Models: []Entry{{
				EmbedPath:       embedPath,
				SHA256:          trainedHash,
				Bytes:           int64(len(trained)),
				ModelVersion:    "v2",
				BootstrapSHA256: hash,
			}},
		}
		if _, err := Resolve(context.Background(), lf, ResolveOptions{
			RepoRoot: repoRoot,
			CacheDir: cacheDir,
			Offline:  true,
		}); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("expected ErrSymlinkNotAllowed for symlinked cache file, got %v", err)
		}
	})
}

func TestResolveEmptyURLAndMissingBootstrapEdgeCases(t *testing.T) {
	bootstrapBytes := []byte("bootstrap-valid-bytes")
	remoteBytes := []byte("remote-trained-bytes")
	embedPath := "internal/cogitamus/arbiter.f32"

	lf := &Lockfile{
		SchemaVersion: SchemaVersion,
		Models: []Entry{{
			EmbedPath:       embedPath,
			SHA256:          sha256Hex(remoteBytes),
			Bytes:           int64(len(remoteBytes)),
			URL:             "",
			ModelVersion:    "v2",
			BootstrapSHA256: sha256Hex(bootstrapBytes),
		}},
	}

	t.Run("empty url fails when offline fallback disabled", func(t *testing.T) {
		repoRoot := t.TempDir()
		writeTestFile(t, filepath.Join(repoRoot, filepath.FromSlash(embedPath)), bootstrapBytes)
		_, err := Resolve(context.Background(), lf, ResolveOptions{
			RepoRoot:             repoRoot,
			CacheDir:             filepath.Join(repoRoot, ".cache", "models"),
			Offline:              false,
			AllowOfflineFallback: false,
		})
		if err == nil {
			t.Fatal("expected error for empty URL when AllowOfflineFallback=false, got nil")
		}
	})

	t.Run("missing bootstrap fails during offline fallback", func(t *testing.T) {
		repoRoot := t.TempDir()
		_, err := Resolve(context.Background(), lf, ResolveOptions{
			RepoRoot: repoRoot,
			CacheDir: filepath.Join(repoRoot, ".cache", "models"),
			Offline:  true,
		})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected os.ErrNotExist for missing bootstrap, got %v", err)
		}
	})
}
