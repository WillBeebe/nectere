package release

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultMaxManifestBytes caps downloaded manifest payloads (4 MiB).
	DefaultMaxManifestBytes int64 = 4 << 20

	// DefaultHTTPTimeout is the default request timeout for HTTP/GCS manifest fetches.
	DefaultHTTPTimeout = 30 * time.Second

	// DefaultGCSAPIBaseURL is the public GCS HTTP endpoint.
	DefaultGCSAPIBaseURL = "https://storage.googleapis.com"
)

var (
	// ErrNotModified indicates the remote manifest matches the supplied ETag.
	ErrNotModified = errors.New("release: manifest not modified")
	// ErrManifestNotFound indicates no manifest existed at the source.
	ErrManifestNotFound = errors.New("release: manifest not found")
	// ErrUnsupportedSourceScheme indicates a source cannot handle any bundle URL scheme.
	ErrUnsupportedSourceScheme = errors.New("release: unsupported bundle url scheme for source")
)

// FetchManifestResult holds a fetched manifest and cache metadata.
type FetchManifestResult struct {
	Manifest   Manifest
	RawJSON    []byte
	RawSig     []byte
	ETag       string
	SourceName string
}

// DownloadResult describes a verified bundle download written to DestPath.
type DownloadResult struct {
	DestPath   string
	BytesRead  int64
	Resumed    bool
	SHA256     string
	Size       int64
	SourceName string
}

// ReleaseSource fetches release manifests and platform bundle archives.
type ReleaseSource interface {
	Name() string
	FetchManifest(ctx context.Context, channel string, ifNoneMatch string) (FetchManifestResult, error)
	DownloadBundle(ctx context.Context, bundle PlatformBundle, destPath string) (DownloadResult, error)
}

// DefaultHTTPClient returns an *http.Client honoring standard proxy env vars
// (HTTP_PROXY, HTTPS_PROXY, NO_PROXY, and lowercase equivalents).
func DefaultHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = DefaultHTTPTimeout
	}
	transport := &http.Transport{
		Proxy:                 proxyFromEnv,
		MaxIdleConns:          16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
}

func proxyFromEnv(req *http.Request) (*url.URL, error) {
	if req == nil || req.URL == nil {
		return nil, nil
	}
	host := strings.ToLower(strings.TrimSpace(req.URL.Hostname()))
	if host != "" && noProxyMatches(host, firstEnv("NO_PROXY", "no_proxy")) {
		return nil, nil
	}
	var rawProxy string
	switch strings.ToLower(req.URL.Scheme) {
	case "https":
		rawProxy = firstEnv("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
	case "http":
		rawProxy = firstEnv("HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy")
	default:
		return http.ProxyFromEnvironment(req)
	}
	if rawProxy == "" {
		return nil, nil
	}
	if !strings.Contains(rawProxy, "://") {
		rawProxy = "http://" + rawProxy
	}
	return url.Parse(rawProxy)
}

func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func noProxyMatches(host, noProxy string) bool {
	if strings.TrimSpace(noProxy) == "" {
		return false
	}
	ip := net.ParseIP(host)
	for _, raw := range strings.Split(noProxy, ",") {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p == "*" {
			return true
		}
		if ip != nil {
			if _, cidr, err := net.ParseCIDR(p); err == nil && cidr.Contains(ip) {
				return true
			}
		}
		// Strip optional :port in NO_PROXY pattern.
		if h, _, err := net.SplitHostPort(p); err == nil {
			p = h
		}
		trimmed := strings.TrimPrefix(p, ".")
		if host == trimmed || strings.HasSuffix(host, "."+trimmed) {
			return true
		}
	}
	return false
}

// HTTPSourceConfig configures an HTTP/HTTPS release source.
type HTTPSourceConfig struct {
	Name             string
	BaseURL          string
	ManifestURL      string
	Client           *http.Client
	Headers          map[string]string
	UserAgent        string
	Timeout          time.Duration
	MaxManifestBytes int64
}

// HTTPSource fetches manifests (with ETag If-None-Match) and bundles (with
// resumable Range GET) over HTTP/HTTPS while honoring proxy environment vars.
type HTTPSource struct {
	name             string
	baseURL          string
	manifestURL      string
	client           *http.Client
	headers          map[string]string
	userAgent        string
	maxManifestBytes int64
}

// NewHTTPSource constructs an HTTPSource from cfg.
func NewHTTPSource(cfg HTTPSourceConfig) (*HTTPSource, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	manifestURL := strings.TrimSpace(cfg.ManifestURL)
	if base == "" && manifestURL == "" {
		return nil, errors.New("release: HTTPSource requires BaseURL or ManifestURL")
	}
	client := cfg.Client
	if client == nil {
		client = DefaultHTTPClient(cfg.Timeout)
	}
	maxManifest := cfg.MaxManifestBytes
	if maxManifest <= 0 {
		maxManifest = DefaultMaxManifestBytes
	}
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = "http"
	}
	ua := strings.TrimSpace(cfg.UserAgent)
	if ua == "" {
		ua = "nectere-release/1"
	}
	var hdrs map[string]string
	if len(cfg.Headers) > 0 {
		hdrs = make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			hdrs[k] = v
		}
	}
	return &HTTPSource{
		name:             name,
		baseURL:          base,
		manifestURL:      manifestURL,
		client:           client,
		headers:          hdrs,
		userAgent:        ua,
		maxManifestBytes: maxManifest,
	}, nil
}

// Name returns the source identifier.
func (s *HTTPSource) Name() string { return s.name }

// FetchManifest fetches release-manifest.json (+ optional .sig) using If-None-Match.
func (s *HTTPSource) FetchManifest(ctx context.Context, channel string, ifNoneMatch string) (FetchManifestResult, error) {
	candidates := s.manifestCandidateURLs(channel)
	var lastErr error
	for _, mURL := range candidates {
		res, status, err := fetchHTTPManifest(ctx, s.client, s.name, mURL, ifNoneMatch, s.headers, s.userAgent, s.maxManifestBytes, nil)
		if err == nil {
			return res, nil
		}
		if errors.Is(err, ErrNotModified) {
			return FetchManifestResult{}, ErrNotModified
		}
		lastErr = err
		if status != http.StatusNotFound {
			return FetchManifestResult{}, err
		}
	}
	if lastErr != nil {
		return FetchManifestResult{}, lastErr
	}
	return FetchManifestResult{}, ErrManifestNotFound
}

func (s *HTTPSource) manifestCandidateURLs(channel string) []string {
	ch := strings.TrimSpace(channel)
	if s.manifestURL != "" {
		if strings.Contains(s.manifestURL, "{channel}") {
			if ch == "" {
				ch = DefaultChannel
			}
			return []string{strings.ReplaceAll(s.manifestURL, "{channel}", url.PathEscape(ch))}
		}
		return []string{s.manifestURL}
	}
	var urls []string
	if ch != "" {
		urls = append(urls, s.baseURL+"/"+url.PathEscape(ch)+"/"+ManifestFilename)
	}
	urls = append(urls, s.baseURL+"/"+ManifestFilename)
	return urls
}

// DownloadBundle downloads the platform bundle via resumable HTTP Range GET and
// verifies its Size and SHA256 before committing destPath.
func (s *HTTPSource) DownloadBundle(ctx context.Context, bundle PlatformBundle, destPath string) (DownloadResult, error) {
	var httpURLs []string
	for _, raw := range bundle.AllURLs() {
		resolved, ok := s.resolveBundleURL(raw)
		if ok {
			httpURLs = append(httpURLs, resolved)
		}
	}
	if len(httpURLs) == 0 {
		return DownloadResult{}, fmt.Errorf("%w: %s", ErrUnsupportedSourceScheme, s.name)
	}
	var errs []error
	for _, u := range httpURLs {
		if err := ctx.Err(); err != nil {
			return DownloadResult{}, err
		}
		res, err := downloadHTTPBundle(ctx, s.client, s.name, u, destPath, bundle.SHA256, bundle.Size, s.headers, s.userAgent, nil)
		if err == nil {
			return res, nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", u, err))
	}
	return DownloadResult{}, errors.Join(errs...)
}

func (s *HTTPSource) resolveBundleURL(raw string) (string, bool) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		return raw, true
	case "":
		if s.baseURL != "" && !strings.HasPrefix(raw, "/") {
			return s.baseURL + "/" + strings.TrimLeft(raw, "./"), true
		}
	}
	return "", false
}

// GCSSourceConfig configures a public GCS release source using gs:// URIs via
// public GCS HTTP endpoints and/or gcloud/gsutil CLI hooks (zero internal corp paths).
type GCSSourceConfig struct {
	Name             string
	URI              string // Optional gs://bucket/prefix
	Bucket           string
	Prefix           string
	APIBaseURL       string // Defaults to https://storage.googleapis.com
	HTTPClient       *http.Client
	TokenFunc        func(context.Context) (string, error)
	UseCLI           bool
	AllowCLIFallback bool
	CLIBin           string // "gcloud" (default) or "gsutil"
	CLIRunner        func(ctx context.Context, args []string) ([]byte, error)
	MaxManifestBytes int64
}

// GCSSource fetches manifests and bundles from Google Cloud Storage (gs://)
// using either standard HTTPS (with ETag + Range) or a public gcloud/gsutil CLI hook.
type GCSSource struct {
	name             string
	bucket           string
	prefix           string
	apiBaseURL       string
	client           *http.Client
	tokenFunc        func(context.Context) (string, error)
	useCLI           bool
	allowCLIFallback bool
	cliBin           string
	cliRunner        func(ctx context.Context, args []string) ([]byte, error)
	maxManifestBytes int64
}

// ParseGCSURI parses a gs://bucket/object URI, rejecting traversal segments.
func ParseGCSURI(raw string) (bucket, object string, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "gs://") {
		return "", "", false
	}
	rest := strings.TrimPrefix(trimmed, "gs://")
	rest = strings.TrimLeft(rest, "/")
	if rest == "" {
		return "", "", false
	}
	parts := strings.SplitN(rest, "/", 2)
	bucket = strings.TrimSpace(parts[0])
	if bucket == "" || strings.ContainsAny(bucket, " \t\r\n\\") || bucket == "." || bucket == ".." {
		return "", "", false
	}
	if len(parts) == 2 {
		obj := strings.TrimLeft(parts[1], "/")
		if obj != "" {
			cleanObj, err := CleanSafeRelPath(obj)
			if err != nil {
				return "", "", false
			}
			object = cleanObj
		}
	}
	return bucket, object, true
}

// NewGCSSource constructs a GCSSource from cfg.
func NewGCSSource(cfg GCSSourceConfig) (*GCSSource, error) {
	bucket := strings.TrimSpace(cfg.Bucket)
	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	if strings.TrimSpace(cfg.URI) != "" {
		b, p, ok := ParseGCSURI(cfg.URI)
		if !ok {
			return nil, fmt.Errorf("release: invalid gs:// URI %q", cfg.URI)
		}
		bucket = b
		prefix = strings.Trim(p, "/")
	}
	if bucket == "" && !cfg.UseCLI && cfg.CLIRunner == nil {
		// Bucket can still be omitted if bundle URLs carry explicit gs://bucket/obj,
		// unless FetchManifest is invoked without bucket. Allow empty only when manifest won't use default bucket.
	}
	apiBase := strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/")
	if apiBase == "" {
		apiBase = DefaultGCSAPIBaseURL
	}
	client := cfg.HTTPClient
	if client == nil {
		client = DefaultHTTPClient(DefaultHTTPTimeout)
	}
	cliBin := strings.TrimSpace(cfg.CLIBin)
	if cliBin == "" {
		cliBin = "gcloud"
	}
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = "gcs"
	}
	maxManifest := cfg.MaxManifestBytes
	if maxManifest <= 0 {
		maxManifest = DefaultMaxManifestBytes
	}
	return &GCSSource{
		name:             name,
		bucket:           bucket,
		prefix:           prefix,
		apiBaseURL:       apiBase,
		client:           client,
		tokenFunc:        cfg.TokenFunc,
		useCLI:           cfg.UseCLI,
		allowCLIFallback: cfg.AllowCLIFallback,
		cliBin:           cliBin,
		cliRunner:        cfg.CLIRunner,
		maxManifestBytes: maxManifest,
	}, nil
}

// Name returns the source identifier.
func (s *GCSSource) Name() string { return s.name }

// FetchManifest fetches release-manifest.json (+ optional .sig) from GCS.
func (s *GCSSource) FetchManifest(ctx context.Context, channel string, ifNoneMatch string) (FetchManifestResult, error) {
	if s.bucket == "" {
		return FetchManifestResult{}, errors.New("release: GCSSource requires Bucket or gs:// URI for FetchManifest")
	}
	objects := s.manifestCandidateObjects(channel)
	if s.useCLI {
		return s.fetchManifestCLI(ctx, objects, ifNoneMatch)
	}

	var lastErr error
	for _, obj := range objects {
		u := s.objectHTTPURL(s.bucket, obj)
		res, status, err := fetchHTTPManifest(ctx, s.client, s.name, u, ifNoneMatch, nil, "nectere-release/1", s.maxManifestBytes, s.tokenFunc)
		if err == nil {
			return res, nil
		}
		if errors.Is(err, ErrNotModified) {
			return FetchManifestResult{}, ErrNotModified
		}
		lastErr = err
		if (status == http.StatusUnauthorized || status == http.StatusForbidden) && s.allowCLIFallback {
			return s.fetchManifestCLI(ctx, objects, ifNoneMatch)
		}
		if status != http.StatusNotFound {
			return FetchManifestResult{}, err
		}
	}
	if lastErr != nil {
		return FetchManifestResult{}, lastErr
	}
	return FetchManifestResult{}, ErrManifestNotFound
}

func (s *GCSSource) manifestCandidateObjects(channel string) []string {
	ch := strings.TrimSpace(channel)
	var list []string
	join := func(parts ...string) string {
		var nonEmpty []string
		for _, p := range parts {
			p = strings.Trim(p, "/")
			if p != "" {
				nonEmpty = append(nonEmpty, p)
			}
		}
		return strings.Join(nonEmpty, "/")
	}
	if ch != "" {
		list = append(list, join(s.prefix, ch, ManifestFilename))
	}
	list = append(list, join(s.prefix, ManifestFilename))
	return list
}

func (s *GCSSource) objectHTTPURL(bucket, object string) string {
	segs := strings.Split(strings.TrimLeft(object, "/"), "/")
	escaped := make([]string, len(segs))
	for i, seg := range segs {
		escaped[i] = url.PathEscape(seg)
	}
	return s.apiBaseURL + "/" + url.PathEscape(bucket) + "/" + strings.Join(escaped, "/")
}

func (s *GCSSource) fetchManifestCLI(ctx context.Context, objects []string, ifNoneMatch string) (FetchManifestResult, error) {
	var lastErr error
	for _, obj := range objects {
		gsURI := fmt.Sprintf("gs://%s/%s", s.bucket, obj)
		rawJSON, err := s.runCLICat(ctx, gsURI)
		if err != nil {
			lastErr = err
			continue
		}
		if int64(len(rawJSON)) > s.maxManifestBytes {
			return FetchManifestResult{}, fmt.Errorf("%w: manifest exceeds %d bytes", ErrInvalidManifest, s.maxManifestBytes)
		}
		var rawSig []byte
		if sigBytes, sigErr := s.runCLICat(ctx, gsURI+".sig"); sigErr == nil {
			rawSig = sigBytes
		}
		etag := contentETag(rawJSON, rawSig)
		if ifNoneMatch != "" && etag == strings.TrimSpace(ifNoneMatch) {
			return FetchManifestResult{}, ErrNotModified
		}
		m, err := parseManifestWithOptionalSig(rawJSON, rawSig)
		if err != nil {
			return FetchManifestResult{}, err
		}
		return FetchManifestResult{
			Manifest:   m,
			RawJSON:    rawJSON,
			RawSig:     rawSig,
			ETag:       etag,
			SourceName: s.name,
		}, nil
	}
	if lastErr != nil {
		return FetchManifestResult{}, lastErr
	}
	return FetchManifestResult{}, ErrManifestNotFound
}

// DownloadBundle downloads a bundle from gs:// URIs (or relative object names under Bucket/Prefix).
func (s *GCSSource) DownloadBundle(ctx context.Context, bundle PlatformBundle, destPath string) (DownloadResult, error) {
	type target struct {
		bucket string
		object string
		gsURI  string
	}
	var targets []target
	for _, raw := range bundle.AllURLs() {
		if b, obj, ok := ParseGCSURI(raw); ok && obj != "" {
			targets = append(targets, target{bucket: b, object: obj, gsURI: fmt.Sprintf("gs://%s/%s", b, obj)})
			continue
		}
		if s.bucket != "" && !strings.Contains(raw, "://") {
			if cleanRel, err := CleanSafeRelPath(strings.TrimLeft(raw, "./")); err == nil {
				obj := cleanRel
				if s.prefix != "" {
					obj = s.prefix + "/" + cleanRel
				}
				targets = append(targets, target{bucket: s.bucket, object: obj, gsURI: fmt.Sprintf("gs://%s/%s", s.bucket, obj)})
			}
		}
	}
	if len(targets) == 0 {
		return DownloadResult{}, fmt.Errorf("%w: %s", ErrUnsupportedSourceScheme, s.name)
	}

	var errs []error
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return DownloadResult{}, err
		}
		if !s.useCLI {
			u := s.objectHTTPURL(t.bucket, t.object)
			res, err := downloadHTTPBundle(ctx, s.client, s.name, u, destPath, bundle.SHA256, bundle.Size, nil, "nectere-release/1", s.tokenFunc)
			if err == nil {
				return res, nil
			}
			if !s.allowCLIFallback {
				errs = append(errs, fmt.Errorf("%s: %w", t.gsURI, err))
				continue
			}
		}
		res, err := s.downloadBundleCLI(ctx, t.gsURI, destPath, bundle.SHA256, bundle.Size)
		if err == nil {
			return res, nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", t.gsURI, err))
	}
	return DownloadResult{}, errors.Join(errs...)
}

func (s *GCSSource) downloadBundleCLI(ctx context.Context, gsURI, destPath, expectedSHA string, expectedSize int64) (DownloadResult, error) {
	partPath := destPath + ".part"
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return DownloadResult{}, err
	}
	if s.cliRunner != nil {
		args := s.cliArgs("cp", gsURI, partPath)
		data, err := s.cliRunner(ctx, args)
		if err != nil {
			return DownloadResult{}, err
		}
		if len(data) > 0 {
			if _, statErr := os.Stat(partPath); errors.Is(statErr, os.ErrNotExist) {
				if err := os.WriteFile(partPath, data, 0o644); err != nil {
					return DownloadResult{}, err
				}
			}
		}
	} else {
		args := s.cliArgs("cp", gsURI, partPath)
		cmd := exec.CommandContext(ctx, s.cliBin, args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return DownloadResult{}, fmt.Errorf("release: %s %s failed: %w: %s", s.cliBin, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
		}
	}
	return finalizeDownloadedPart(partPath, destPath, s.name, expectedSHA, expectedSize, false, 0)
}

func (s *GCSSource) runCLICat(ctx context.Context, gsURI string) ([]byte, error) {
	args := s.cliArgs("cat", gsURI)
	if s.cliRunner != nil {
		return s.cliRunner(ctx, args)
	}
	cmd := exec.CommandContext(ctx, s.cliBin, args...)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("release: %s %s failed: %w", s.cliBin, strings.Join(args, " "), err)
	}
	return out, nil
}

func (s *GCSSource) cliArgs(op string, rest ...string) []string {
	var args []string
	if strings.Contains(strings.ToLower(filepath.Base(s.cliBin)), "gcloud") {
		args = append(args, "storage", op)
	} else {
		args = append(args, op)
	}
	return append(args, rest...)
}

// DirSourceConfig configures a local or mounted filesystem mirror source.
type DirSourceConfig struct {
	Name             string
	RootDir          string
	MaxManifestBytes int64
}

// DirSource serves manifests and bundles from a local or mounted directory mirror.
type DirSource struct {
	name             string
	rootDir          string
	maxManifestBytes int64
}

// NewDirSource constructs a DirSource rooted at cfg.RootDir.
func NewDirSource(cfg DirSourceConfig) (*DirSource, error) {
	root := strings.TrimSpace(cfg.RootDir)
	if root == "" {
		return nil, errors.New("release: DirSource requires RootDir")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = "dir"
	}
	maxManifest := cfg.MaxManifestBytes
	if maxManifest <= 0 {
		maxManifest = DefaultMaxManifestBytes
	}
	return &DirSource{
		name:             name,
		rootDir:          absRoot,
		maxManifestBytes: maxManifest,
	}, nil
}

// Name returns the source identifier.
func (s *DirSource) Name() string { return s.name }

// FetchManifest reads release-manifest.json (+ optional .sig) from the directory mirror.
func (s *DirSource) FetchManifest(ctx context.Context, channel string, ifNoneMatch string) (FetchManifestResult, error) {
	if err := ctx.Err(); err != nil {
		return FetchManifestResult{}, err
	}
	candidates := s.manifestCandidates(channel)
	for _, rel := range candidates {
		fullPath, err := s.containedPath(rel)
		if err != nil {
			continue
		}
		info, err := os.Stat(fullPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return FetchManifestResult{}, err
		}
		if info.Size() > s.maxManifestBytes {
			return FetchManifestResult{}, fmt.Errorf("%w: manifest exceeds %d bytes", ErrInvalidManifest, s.maxManifestBytes)
		}
		rawJSON, err := os.ReadFile(fullPath)
		if err != nil {
			return FetchManifestResult{}, err
		}
		var rawSig []byte
		if sigBytes, sigErr := os.ReadFile(fullPath + ".sig"); sigErr == nil {
			rawSig = sigBytes
		} else if !errors.Is(sigErr, os.ErrNotExist) {
			return FetchManifestResult{}, sigErr
		}
		etag := contentETag(rawJSON, rawSig)
		if ifNoneMatch != "" && etag == strings.TrimSpace(ifNoneMatch) {
			return FetchManifestResult{}, ErrNotModified
		}
		m, err := parseManifestWithOptionalSig(rawJSON, rawSig)
		if err != nil {
			return FetchManifestResult{}, err
		}
		return FetchManifestResult{
			Manifest:   m,
			RawJSON:    rawJSON,
			RawSig:     rawSig,
			ETag:       etag,
			SourceName: s.name,
		}, nil
	}
	return FetchManifestResult{}, ErrManifestNotFound
}

func (s *DirSource) manifestCandidates(channel string) []string {
	ch := strings.TrimSpace(channel)
	var out []string
	if ch != "" {
		if clean, err := CleanSafeRelPath(ch); err == nil {
			out = append(out, path.Join(clean, ManifestFilename))
		}
	}
	out = append(out, ManifestFilename)
	return out
}

// DownloadBundle locates the bundle inside RootDir, copies it to destPath,
// and verifies Size and SHA256.
func (s *DirSource) DownloadBundle(ctx context.Context, bundle PlatformBundle, destPath string) (DownloadResult, error) {
	if err := ctx.Err(); err != nil {
		return DownloadResult{}, err
	}
	srcPath, ok := s.resolveBundlePath(bundle)
	if !ok {
		return DownloadResult{}, fmt.Errorf("%w: bundle not found in %s", os.ErrNotExist, s.rootDir)
	}
	partPath := destPath + ".part"
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return DownloadResult{}, err
	}
	in, err := os.Open(srcPath)
	if err != nil {
		return DownloadResult{}, err
	}
	defer in.Close()

	out, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return DownloadResult{}, err
	}
	n, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		_ = os.Remove(partPath)
		return DownloadResult{}, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(partPath)
		return DownloadResult{}, closeErr
	}
	return finalizeDownloadedPart(partPath, destPath, s.name, bundle.SHA256, bundle.Size, false, n)
}

func (s *DirSource) resolveBundlePath(bundle PlatformBundle) (string, bool) {
	for _, raw := range bundle.AllURLs() {
		for _, relCand := range s.candidateRelPaths(raw) {
			abs, err := s.containedPath(relCand)
			if err != nil {
				continue
			}
			if info, statErr := os.Stat(abs); statErr == nil && info.Mode().IsRegular() {
				return abs, true
			}
		}
	}
	return "", false
}

func (s *DirSource) candidateRelPaths(raw string) []string {
	var out []string
	add := func(cand string) {
		c := strings.TrimLeft(strings.TrimSpace(cand), "/")
		if c == "" {
			return
		}
		if clean, err := CleanSafeRelPath(c); err == nil {
			out = append(out, clean)
		}
	}
	if u, err := url.Parse(raw); err == nil && u.Scheme != "" {
		switch strings.ToLower(u.Scheme) {
		case "file":
			if rel, relErr := filepath.Rel(s.rootDir, filepath.Clean(u.Path)); relErr == nil {
				add(filepath.ToSlash(rel))
			}
			add(path.Base(u.Path))
		default:
			add(u.Path)
			add(path.Base(u.Path))
		}
		return out
	}
	add(raw)
	add(path.Base(raw))
	return out
}

func (s *DirSource) containedPath(rel string) (string, error) {
	clean, err := CleanSafeRelPath(rel)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrPathTraversal, err)
	}
	joined := filepath.Join(s.rootDir, filepath.FromSlash(clean))
	resolvedRoot, err := filepath.EvalSymlinks(s.rootDir)
	if err != nil {
		resolvedRoot = s.rootDir
	}
	resolvedPath, err := filepath.EvalSymlinks(joined)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return joined, nil
		}
		return "", err
	}
	r, err := filepath.Rel(resolvedRoot, resolvedPath)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: path escapes root %s", ErrPathTraversal, s.rootDir)
	}
	return resolvedPath, nil
}

// ChainSource tries multiple ReleaseSource backends in order until one succeeds.
type ChainSource struct {
	sources []ReleaseSource
}

// NewChainSource creates a fallback ReleaseSource over sources.
func NewChainSource(sources ...ReleaseSource) *ChainSource {
	filtered := make([]ReleaseSource, 0, len(sources))
	for _, src := range sources {
		if src != nil {
			filtered = append(filtered, src)
		}
	}
	return &ChainSource{sources: filtered}
}

// Name returns a descriptive name for the chain.
func (c *ChainSource) Name() string {
	names := make([]string, len(c.sources))
	for i, s := range c.sources {
		names[i] = s.Name()
	}
	return "chain(" + strings.Join(names, ",") + ")"
}

// FetchManifest queries sources in order, returning ErrNotModified immediately if
// the primary/current source confirms the ETag is unchanged, or falling back on errors.
func (c *ChainSource) FetchManifest(ctx context.Context, channel string, ifNoneMatch string) (FetchManifestResult, error) {
	if len(c.sources) == 0 {
		return FetchManifestResult{}, errors.New("release: ChainSource has no backends configured")
	}
	var errs []error
	for _, src := range c.sources {
		if err := ctx.Err(); err != nil {
			return FetchManifestResult{}, err
		}
		res, err := src.FetchManifest(ctx, channel, ifNoneMatch)
		if err == nil {
			return res, nil
		}
		if errors.Is(err, ErrNotModified) {
			return FetchManifestResult{}, ErrNotModified
		}
		errs = append(errs, fmt.Errorf("%s: %w", src.Name(), err))
	}
	return FetchManifestResult{}, errors.Join(errs...)
}

// DownloadBundle tries sources in order until a bundle downloads and passes verification.
func (c *ChainSource) DownloadBundle(ctx context.Context, bundle PlatformBundle, destPath string) (DownloadResult, error) {
	if len(c.sources) == 0 {
		return DownloadResult{}, errors.New("release: ChainSource has no backends configured")
	}
	var errs []error
	for _, src := range c.sources {
		if err := ctx.Err(); err != nil {
			return DownloadResult{}, err
		}
		res, err := src.DownloadBundle(ctx, bundle, destPath)
		if err == nil {
			return res, nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", src.Name(), err))
	}
	return DownloadResult{}, errors.Join(errs...)
}

// NewSourceFromURI creates the appropriate ReleaseSource for a single URI
// (https://, http://, gs://bucket/prefix, file:///path, or local /path).
func NewSourceFromURI(rawURI string) (ReleaseSource, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return nil, errors.New("release: empty source URI")
	}
	if strings.HasPrefix(trimmed, "gs://") {
		return NewGCSSource(GCSSourceConfig{URI: trimmed})
	}
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return NewHTTPSource(HTTPSourceConfig{BaseURL: trimmed})
	}
	if strings.HasPrefix(trimmed, "file://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return nil, err
		}
		return NewDirSource(DirSourceConfig{RootDir: u.Path})
	}
	return NewDirSource(DirSourceConfig{RootDir: trimmed})
}

// NewChainSourceFromURIs creates a ChainSource (or single source) from URI strings.
func NewChainSourceFromURIs(uris []string) (ReleaseSource, error) {
	var sources []ReleaseSource
	for _, raw := range uris {
		for _, part := range strings.Split(raw, ",") {
			item := strings.TrimSpace(part)
			if item == "" {
				continue
			}
			src, err := NewSourceFromURI(item)
			if err != nil {
				return nil, err
			}
			sources = append(sources, src)
		}
	}
	if len(sources) == 0 {
		return nil, errors.New("release: no source URIs provided")
	}
	if len(sources) == 1 {
		return sources[0], nil
	}
	return NewChainSource(sources...), nil
}

func fetchHTTPManifest(
	ctx context.Context,
	client *http.Client,
	sourceName string,
	manifestURL string,
	ifNoneMatch string,
	headers map[string]string,
	userAgent string,
	maxBytes int64,
	tokenFunc func(context.Context) (string, error),
) (FetchManifestResult, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if err != nil {
		return FetchManifestResult{}, 0, err
	}
	applyHTTPHeaders(ctx, req, headers, userAgent, tokenFunc)
	if strings.TrimSpace(ifNoneMatch) != "" {
		req.Header.Set("If-None-Match", strings.TrimSpace(ifNoneMatch))
	}
	resp, err := client.Do(req)
	if err != nil {
		return FetchManifestResult{}, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified {
		return FetchManifestResult{}, resp.StatusCode, ErrNotModified
	}
	if resp.StatusCode != http.StatusOK {
		return FetchManifestResult{}, resp.StatusCode, fmt.Errorf("release: GET %s returned HTTP %d", manifestURL, resp.StatusCode)
	}
	rawJSON, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return FetchManifestResult{}, resp.StatusCode, err
	}
	if int64(len(rawJSON)) > maxBytes {
		return FetchManifestResult{}, resp.StatusCode, fmt.Errorf("%w: manifest exceeds %d bytes", ErrInvalidManifest, maxBytes)
	}
	etag := strings.TrimSpace(resp.Header.Get("ETag"))

	var rawSig []byte
	sigReq, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL+".sig", nil)
	if err == nil {
		applyHTTPHeaders(ctx, sigReq, headers, userAgent, tokenFunc)
		if sigResp, sigErr := client.Do(sigReq); sigErr == nil {
			func() {
				defer sigResp.Body.Close()
				if sigResp.StatusCode == http.StatusOK {
					rawSig, _ = io.ReadAll(io.LimitReader(sigResp.Body, 4096))
				}
			}()
		}
	}

	if etag == "" {
		etag = contentETag(rawJSON, rawSig)
	}
	m, err := parseManifestWithOptionalSig(rawJSON, rawSig)
	if err != nil {
		return FetchManifestResult{}, resp.StatusCode, err
	}
	return FetchManifestResult{
		Manifest:   m,
		RawJSON:    rawJSON,
		RawSig:     rawSig,
		ETag:       etag,
		SourceName: sourceName,
	}, resp.StatusCode, nil
}

func downloadHTTPBundle(
	ctx context.Context,
	client *http.Client,
	sourceName string,
	bundleURL string,
	destPath string,
	expectedSHA string,
	expectedSize int64,
	headers map[string]string,
	userAgent string,
	tokenFunc func(context.Context) (string, error),
) (DownloadResult, error) {
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return DownloadResult{}, err
	}
	partPath := destPath + ".part"
	etagPath := partPath + ".etag"
	normSHA := strings.ToLower(strings.TrimSpace(expectedSHA))

	var offset int64
	if info, err := os.Stat(partPath); err == nil && info.Mode().IsRegular() {
		offset = info.Size()
		if expectedSize > 0 && offset == expectedSize {
			if gotSHA, gotSize, shaErr := FileSHA256(partPath); shaErr == nil && subtle.ConstantTimeCompare([]byte(gotSHA), []byte(normSHA)) == 1 {
				_ = os.Remove(etagPath)
				if err := os.Rename(partPath, destPath); err != nil {
					return DownloadResult{}, err
				}
				return DownloadResult{
					DestPath:   destPath,
					BytesRead:  0,
					Resumed:    true,
					SHA256:     gotSHA,
					Size:       gotSize,
					SourceName: sourceName,
				}, nil
			}
			_ = os.Remove(partPath)
			_ = os.Remove(etagPath)
			offset = 0
		} else if expectedSize > 0 && offset > expectedSize {
			_ = os.Remove(partPath)
			_ = os.Remove(etagPath)
			offset = 0
		}
	}

	for attempt := 0; attempt < 2; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, bundleURL, nil)
		if err != nil {
			return DownloadResult{}, err
		}
		applyHTTPHeaders(ctx, req, headers, userAgent, tokenFunc)
		if offset > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
			if savedETag, etagErr := os.ReadFile(etagPath); etagErr == nil {
				if et := strings.TrimSpace(string(savedETag)); et != "" {
					req.Header.Set("If-Range", et)
				}
			}
		}

		resp, err := client.Do(req)
		if err != nil {
			return DownloadResult{}, err
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && offset > 0 {
			resp.Body.Close()
			_ = os.Remove(partPath)
			_ = os.Remove(etagPath)
			offset = 0
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			return DownloadResult{}, fmt.Errorf("release: GET %s returned HTTP %d", bundleURL, resp.StatusCode)
		}

		resumed := false
		var out *os.File
		if resp.StatusCode == http.StatusPartialContent && offset > 0 {
			if err := verifyContentRangeOffset(resp.Header.Get("Content-Range"), offset); err != nil {
				resp.Body.Close()
				_ = os.Remove(partPath)
				_ = os.Remove(etagPath)
				offset = 0
				continue
			}
			out, err = os.OpenFile(partPath, os.O_WRONLY|os.O_APPEND, 0o644)
			resumed = true
		} else {
			if et := strings.TrimSpace(resp.Header.Get("ETag")); et != "" {
				_ = os.WriteFile(etagPath, []byte(et), 0o644)
			} else {
				_ = os.Remove(etagPath)
			}
			out, err = os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		}
		if err != nil {
			resp.Body.Close()
			return DownloadResult{}, err
		}

		n, copyErr := io.Copy(out, resp.Body)
		closeErr := out.Close()
		resp.Body.Close()
		if copyErr != nil {
			return DownloadResult{}, copyErr
		}
		if closeErr != nil {
			return DownloadResult{}, closeErr
		}
		return finalizeDownloadedPart(partPath, destPath, sourceName, normSHA, expectedSize, resumed, n)
	}
	return DownloadResult{}, fmt.Errorf("release: download %s exhausted range retries", bundleURL)
}

func finalizeDownloadedPart(partPath, destPath, sourceName, expectedSHA string, expectedSize int64, resumed bool, bytesRead int64) (DownloadResult, error) {
	etagPath := partPath + ".etag"
	actualSHA, actualSize, err := FileSHA256(partPath)
	if err != nil {
		return DownloadResult{}, err
	}
	if expectedSize > 0 && actualSize != expectedSize {
		_ = os.Remove(partPath)
		_ = os.Remove(etagPath)
		return DownloadResult{}, fmt.Errorf("%w: got %d bytes, expected %d", ErrSizeMismatch, actualSize, expectedSize)
	}
	normExpected := strings.ToLower(strings.TrimSpace(expectedSHA))
	if normExpected != "" && subtle.ConstantTimeCompare([]byte(actualSHA), []byte(normExpected)) != 1 {
		_ = os.Remove(partPath)
		_ = os.Remove(etagPath)
		return DownloadResult{}, fmt.Errorf("%w: download got %s, expected %s", ErrHashMismatch, actualSHA, normExpected)
	}
	_ = os.Remove(etagPath)
	if err := os.Rename(partPath, destPath); err != nil {
		return DownloadResult{}, err
	}
	return DownloadResult{
		DestPath:   destPath,
		BytesRead:  bytesRead,
		Resumed:    resumed,
		SHA256:     actualSHA,
		Size:       actualSize,
		SourceName: sourceName,
	}, nil
}

func verifyContentRangeOffset(hdr string, expectedOffset int64) error {
	trimmed := strings.TrimSpace(hdr)
	if !strings.HasPrefix(trimmed, "bytes ") {
		return fmt.Errorf("release: invalid Content-Range %q", hdr)
	}
	spec := strings.TrimPrefix(trimmed, "bytes ")
	slash := strings.IndexByte(spec, '/')
	if slash >= 0 {
		spec = spec[:slash]
	}
	dash := strings.IndexByte(spec, '-')
	if dash <= 0 {
		return fmt.Errorf("release: invalid Content-Range range %q", hdr)
	}
	start, err := strconv.ParseInt(strings.TrimSpace(spec[:dash]), 10, 64)
	if err != nil || start != expectedOffset {
		return fmt.Errorf("release: Content-Range start %q != requested %d", hdr, expectedOffset)
	}
	return nil
}

func applyHTTPHeaders(ctx context.Context, req *http.Request, headers map[string]string, userAgent string, tokenFunc func(context.Context) (string, error)) {
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if userAgent != "" && req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", userAgent)
	}
	if tokenFunc != nil {
		if tok, err := tokenFunc(ctx); err == nil && strings.TrimSpace(tok) != "" {
			req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(tok))
		}
	}
}

func parseManifestWithOptionalSig(rawJSON, rawSig []byte) (Manifest, error) {
	m, err := ParseManifestJSON(rawJSON)
	if err != nil {
		return Manifest{}, err
	}
	if len(strings.TrimSpace(string(rawSig))) > 0 {
		parsedSig, sigErr := ParseSignature(rawSig)
		if sigErr != nil {
			return Manifest{}, sigErr
		}
		if len(m.Signature) > 0 && subtle.ConstantTimeCompare(m.Signature, parsedSig) != 1 {
			return Manifest{}, fmt.Errorf("%w: detached signature disagrees with embedded manifest signature", ErrInvalidSignature)
		}
		m.Signature = parsedSig
	}
	return m, nil
}

func contentETag(rawJSON, rawSig []byte) string {
	h := sha256.New()
	_, _ = h.Write(rawJSON)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(rawSig)
	return `"` + hex.EncodeToString(h.Sum(nil)) + `"`
}
