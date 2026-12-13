package release

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func buildSignedTestRelease(t *testing.T, dir, version, channel, baseURL string) (Manifest, []byte, string, []byte) {
	t.Helper()
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	_ = pub
	execBytes := []byte("#!/bin/sh\necho nectere " + version + "\n")
	tarName := TarballFilename(version, runtime.GOOS, runtime.GOARCH)
	tarPath := filepath.Join(dir, tarName)
	tarSHA, tarSize := writeTestTarGz(t, tarPath, []tarSpecEntry{
		{Name: "bin", Typeflag: tar.TypeDir},
		{Name: "bin/nectere-exec", Typeflag: tar.TypeReg, Body: execBytes, Mode: 0o755},
		{Name: "bin/nectere-actuator", Typeflag: tar.TypeSymlink, Linkname: "nectere-exec"},
	})
	plat := runtime.GOOS + "/" + runtime.GOARCH
	m := Manifest{
		Schema:    ManifestSchemaVersion,
		Version:   version,
		Channel:   channel,
		GitSHA:    "abc12345",
		BuiltAt:   time.Date(2026, 12, 12, 22, 0, 0, 0, time.UTC),
		MinProtoV: 2,
		Rollout:   DefaultRolloutPolicy(),
		Platforms: map[string]PlatformBundle{
			plat: {
				URL:    strings.TrimRight(baseURL, "/") + "/" + tarName,
				URLs:   []string{"gs://example-bucket/releases/" + tarName},
				SHA256: tarSHA,
				Size:   tarSize,
				Binaries: map[string]string{
					"nectere-exec":     shaHex(execBytes),
					"nectere-actuator": shaHex(execBytes),
				},
			},
		},
	}
	m.ApplyDefaults()
	sig, err := SignManifestDetached(m, priv)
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
	return m, rawJSON, sigHex, pub
}

func TestHTTPSourceETagAndResumableRangeAndProxy(t *testing.T) {
	dir := t.TempDir()
	var srvURL string
	var manifestBytes []byte
	var sigHex string
	var m Manifest
	var rangeCalls atomic.Int32
	var etag = `"v1-manifest"`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stable/release-manifest.json":
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(manifestBytes)
		case "/stable/release-manifest.json.sig":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(sigHex))
		case "/fallback/release-manifest.json":
			w.Header().Set("ETag", `"fallback"`)
			_, _ = w.Write(manifestBytes)
		default:
			tarPath := filepath.Join(dir, filepath.Base(r.URL.Path))
			data, err := os.ReadFile(tarPath)
			if err != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"tar-etag-1"`)
			if rng := r.Header.Get("Range"); rng != "" {
				rangeCalls.Add(1)
				var start int
				if _, err := fmt.Sscanf(rng, "bytes=%d-", &start); err == nil && start >= 0 && start < len(data) {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(data)-1, len(data)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(data[start:])
					return
				}
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	var pub []byte
	m, manifestBytes, sigHex, pub = buildSignedTestRelease(t, dir, "v1.3.0", "stable", srvURL)
	src, err := NewHTTPSource(HTTPSourceConfig{BaseURL: srvURL})
	if err != nil {
		t.Fatalf("NewHTTPSource: %v", err)
	}

	ctx := context.Background()
	res, err := src.FetchManifest(ctx, "stable", "")
	if err != nil {
		t.Fatalf("FetchManifest: %v", err)
	}
	if err := VerifyManifest(res.Manifest, pub); err != nil {
		t.Fatalf("VerifyManifest: %v", err)
	}
	if res.ETag != etag {
		t.Fatalf("ETag = %q, want %q", res.ETag, etag)
	}

	// Second fetch with matching ETag returns ErrNotModified.
	if _, err := src.FetchManifest(ctx, "stable", res.ETag); !errors.Is(err, ErrNotModified) {
		t.Fatalf("expected ErrNotModified, got %v", err)
	}

	// Test resumable Range download by seeding a truncated .part file.
	plat := runtime.GOOS + "/" + runtime.GOARCH
	bundle := m.Platforms[plat]
	tarFull, err := os.ReadFile(filepath.Join(dir, TarballFilename("v1.3.0", runtime.GOOS, runtime.GOARCH)))
	if err != nil {
		t.Fatalf("ReadFile tar: %v", err)
	}
	destPath := filepath.Join(t.TempDir(), "downloaded.tar.gz")
	half := len(tarFull) / 2
	if err := os.WriteFile(destPath+".part", tarFull[:half], 0o644); err != nil {
		t.Fatalf("seed .part: %v", err)
	}
	dlRes, err := src.DownloadBundle(ctx, bundle, destPath)
	if err != nil {
		t.Fatalf("DownloadBundle resume: %v", err)
	}
	if !dlRes.Resumed || rangeCalls.Load() == 0 {
		t.Fatalf("expected resumed Range download, got Resumed=%v rangeCalls=%d", dlRes.Resumed, rangeCalls.Load())
	}
	if dlRes.SHA256 != bundle.SHA256 || dlRes.Size != bundle.Size {
		t.Fatalf("downloaded hash/size mismatch: (%s,%d) vs (%s,%d)", dlRes.SHA256, dlRes.Size, bundle.SHA256, bundle.Size)
	}

	// Verify HTTP_PROXY env var is honored by DefaultHTTPClient.
	var proxiedHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxiedHits.Add(1)
		if strings.HasSuffix(r.URL.Path, ".sig") {
			_, _ = w.Write([]byte(sigHex))
			return
		}
		w.Header().Set("ETag", `"proxy-etag"`)
		_, _ = w.Write(manifestBytes)
	}))
	defer proxySrv.Close()
	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("NO_PROXY", "")
	proxySrc, err := NewHTTPSource(HTTPSourceConfig{BaseURL: "http://releases.example.invalid"})
	if err != nil {
		t.Fatalf("NewHTTPSource proxy: %v", err)
	}
	if _, err := proxySrc.FetchManifest(ctx, "stable", ""); err != nil {
		t.Fatalf("proxy FetchManifest: %v", err)
	}
	if proxiedHits.Load() == 0 {
		t.Fatal("expected HTTP_PROXY to intercept request")
	}

	// Verify NO_PROXY bypasses proxy for matching hosts.
	t.Setenv("NO_PROXY", "127.0.0.1,localhost")
	resBypass, err := src.FetchManifest(ctx, "stable", "")
	if err != nil {
		t.Fatalf("NO_PROXY FetchManifest: %v", err)
	}
	if resBypass.ETag != etag {
		t.Fatalf("NO_PROXY ETag = %q, want %q", resBypass.ETag, etag)
	}
}

func TestGCSSourceHTTPAndCLIHook(t *testing.T) {
	if b, o, ok := ParseGCSURI("gs://my-bucket/releases/v1/file.tar.gz"); !ok || b != "my-bucket" || o != "releases/v1/file.tar.gz" {
		t.Fatalf("ParseGCSURI failed: b=%q o=%q ok=%v", b, o, ok)
	}
	if _, _, ok := ParseGCSURI("gs://my-bucket/../secret"); ok {
		t.Fatal("expected ParseGCSURI to reject traversal")
	}

	dir := t.TempDir()
	m, manifestBytes, sigHex, pub := buildSignedTestRelease(t, dir, "v1.3.0", "stable", "gs://example-bucket/releases")
	tarName := TarballFilename("v1.3.0", runtime.GOOS, runtime.GOARCH)
	tarData, err := os.ReadFile(filepath.Join(dir, tarName))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// HTTP mode with Bearer token check and ETag.
	var authSeen atomic.Int32
	gcsHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer test-gcs-token" {
			authSeen.Add(1)
		}
		switch r.URL.Path {
		case "/example-bucket/releases/stable/release-manifest.json":
			if r.Header.Get("If-None-Match") == `"gcs-etag-1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"gcs-etag-1"`)
			_, _ = w.Write(manifestBytes)
		case "/example-bucket/releases/stable/release-manifest.json.sig":
			_, _ = w.Write([]byte(sigHex))
		case "/example-bucket/releases/" + tarName:
			_, _ = w.Write(tarData)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gcsHTTP.Close()

	src, err := NewGCSSource(GCSSourceConfig{
		URI:        "gs://example-bucket/releases",
		APIBaseURL: gcsHTTP.URL,
		TokenFunc:  func(context.Context) (string, error) { return "test-gcs-token", nil },
	})
	if err != nil {
		t.Fatalf("NewGCSSource: %v", err)
	}
	ctx := context.Background()
	res, err := src.FetchManifest(ctx, "stable", "")
	if err != nil {
		t.Fatalf("GCSSource.FetchManifest: %v", err)
	}
	if authSeen.Load() == 0 {
		t.Fatal("expected Bearer token on GCS HTTP request")
	}
	if err := VerifyManifest(res.Manifest, pub); err != nil {
		t.Fatalf("VerifyManifest from GCS: %v", err)
	}
	if _, err := src.FetchManifest(ctx, "stable", res.ETag); !errors.Is(err, ErrNotModified) {
		t.Fatalf("expected ErrNotModified from GCS HTTP, got %v", err)
	}

	plat := runtime.GOOS + "/" + runtime.GOARCH
	destHTTP := filepath.Join(t.TempDir(), tarName)
	if _, err := src.DownloadBundle(ctx, m.Platforms[plat], destHTTP); err != nil {
		t.Fatalf("GCSSource.DownloadBundle HTTP: %v", err)
	}

	// CLI hook mode (gcloud storage cat/cp).
	var seenArgs [][]string
	cliSrc, err := NewGCSSource(GCSSourceConfig{
		URI:    "gs://example-bucket/releases",
		UseCLI: true,
		CLIBin: "gcloud",
		CLIRunner: func(_ context.Context, args []string) ([]byte, error) {
			seenArgs = append(seenArgs, append([]string(nil), args...))
			if len(args) >= 3 && args[0] == "storage" && args[1] == "cat" {
				if strings.HasSuffix(args[2], ".sig") {
					return []byte(sigHex), nil
				}
				return manifestBytes, nil
			}
			if len(args) >= 4 && args[0] == "storage" && args[1] == "cp" {
				return nil, os.WriteFile(args[3], tarData, 0o644)
			}
			return nil, fmt.Errorf("unexpected cli args: %v", args)
		},
	})
	if err != nil {
		t.Fatalf("NewGCSSource CLI: %v", err)
	}
	cliRes, err := cliSrc.FetchManifest(ctx, "stable", "")
	if err != nil {
		t.Fatalf("GCSSource CLI FetchManifest: %v", err)
	}
	if err := VerifyManifest(cliRes.Manifest, pub); err != nil {
		t.Fatalf("VerifyManifest from GCS CLI: %v", err)
	}
	destCLI := filepath.Join(t.TempDir(), tarName)
	if _, err := cliSrc.DownloadBundle(ctx, m.Platforms[plat], destCLI); err != nil {
		t.Fatalf("GCSSource CLI DownloadBundle: %v", err)
	}
	if len(seenArgs) < 3 {
		t.Fatalf("expected >=3 CLI hook calls, got %d", len(seenArgs))
	}
}

func TestDirSourceAndChainSourceFallback(t *testing.T) {
	mirrorDir := t.TempDir()
	m, manifestBytes, sigHex, pub := buildSignedTestRelease(t, mirrorDir, "v1.3.0", "stable", "https://releases.example.com/artifacts")
	channelDir := filepath.Join(mirrorDir, "stable")
	if err := os.MkdirAll(channelDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(channelDir, ManifestFilename), manifestBytes, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(channelDir, ManifestSigFilename), []byte(sigHex), 0o644); err != nil {
		t.Fatalf("write sig: %v", err)
	}

	dirSrc, err := NewDirSource(DirSourceConfig{RootDir: mirrorDir})
	if err != nil {
		t.Fatalf("NewDirSource: %v", err)
	}
	ctx := context.Background()
	res, err := dirSrc.FetchManifest(ctx, "stable", "")
	if err != nil {
		t.Fatalf("DirSource.FetchManifest: %v", err)
	}
	if err := VerifyManifest(res.Manifest, pub); err != nil {
		t.Fatalf("VerifyManifest from DirSource: %v", err)
	}
	if _, err := dirSrc.FetchManifest(ctx, "stable", res.ETag); !errors.Is(err, ErrNotModified) {
		t.Fatalf("expected ErrNotModified from DirSource, got %v", err)
	}

	// Failing HTTP primary falls back to DirSource in ChainSource.
	deadHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	deadHTTP.Close()
	httpSrc, err := NewHTTPSource(HTTPSourceConfig{BaseURL: deadHTTP.URL})
	if err != nil {
		t.Fatalf("NewHTTPSource: %v", err)
	}

	chain := NewChainSource(httpSrc, dirSrc)
	chainRes, err := chain.FetchManifest(ctx, "stable", "")
	if err != nil {
		t.Fatalf("ChainSource.FetchManifest: %v", err)
	}
	if chainRes.SourceName != "dir" {
		t.Fatalf("SourceName = %q, want dir", chainRes.SourceName)
	}

	plat := runtime.GOOS + "/" + runtime.GOARCH
	destPath := filepath.Join(t.TempDir(), "bundle.tar.gz")
	dl, err := chain.DownloadBundle(ctx, m.Platforms[plat], destPath)
	if err != nil {
		t.Fatalf("ChainSource.DownloadBundle: %v", err)
	}
	if dl.SourceName != "dir" || dl.SHA256 != m.Platforms[plat].SHA256 {
		t.Fatalf("unexpected ChainSource download result: %+v", dl)
	}

	// Block symlink escape in DirSource.
	outsideFile := filepath.Join(t.TempDir(), "outside.tar.gz")
	_ = os.WriteFile(outsideFile, []byte("secret"), 0o644)
	_ = os.Symlink(outsideFile, filepath.Join(mirrorDir, "escape.tar.gz"))
	escapeBundle := PlatformBundle{
		URL:    "escape.tar.gz",
		SHA256: shaHex([]byte("secret")),
		Size:   6,
	}
	if _, err := dirSrc.DownloadBundle(ctx, escapeBundle, filepath.Join(t.TempDir(), "out.tar.gz")); err == nil {
		t.Fatal("expected DirSource to reject symlink escaping RootDir")
	}

	// Verify URI chain factory.
	parsedChain, err := NewChainSourceFromURIs([]string{deadHTTP.URL + "," + mirrorDir})
	if err != nil {
		t.Fatalf("NewChainSourceFromURIs: %v", err)
	}
	if _, err := parsedChain.FetchManifest(ctx, "stable", ""); err != nil {
		t.Fatalf("parsedChain FetchManifest: %v", err)
	}
}
