package buildbroker

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	// DefaultSandboxMaxBundleBytes caps extracted source bundle payload bytes (64 MiB).
	DefaultSandboxMaxBundleBytes int64 = 64 << 20
	// DefaultSandboxMaxFiles caps total archive entries unpacked per sandbox run.
	DefaultSandboxMaxFiles = 8192
	// DefaultSandboxMaxOutputBytes caps read output artifact bytes (64 MiB).
	DefaultSandboxMaxOutputBytes int64 = 64 << 20
	// DefaultSandboxTimeout is the default execution timeout for SandboxExecutor.Run.
	DefaultSandboxTimeout = DefaultTimeout
	// DefaultSandboxUnshareBinary is the default Linux unshare executable name.
	DefaultSandboxUnshareBinary = "unshare"
	// DefaultSandboxPATH is the minimal scrubbed PATH exposed inside the sandbox.
	DefaultSandboxPATH = "/usr/local/go/bin:/usr/bin:/bin"
	// EnvSandboxRemoteGoCache overrides the sticky per-repo GOCACHE path (supports
	// <repo_fp_short> / {repo_fp_short} placeholders; set to "off" or "0" to force ephemeral).
	EnvSandboxRemoteGoCache = "NECTERE_REMOTE_GOCACHE"
	// EnvSandboxRemoteGoCacheRoot overrides the parent directory for sticky per-repo caches.
	EnvSandboxRemoteGoCacheRoot = "NECTERE_REMOTE_GOCACHE_ROOT"

	defaultSandboxRemoteGoCacheSubdir = "nectere-go-build"
	sandboxProbeTimeout               = 5 * time.Second
	maxSymlinkHops                    = 40
)

var (
	// ErrSandboxUnavailable indicates the host OS, kernel user/net namespaces, or unshare binary
	// cannot provide an isolated networkless sandbox.
	ErrSandboxUnavailable = errors.New("buildbroker: sandbox unavailable")
	// ErrSandboxBundleInvalid indicates the supplied source bundle tar failed integrity or safety checks.
	ErrSandboxBundleInvalid = errors.New("buildbroker: invalid sandbox bundle")
	// ErrSandboxExecutionFailed indicates the sandboxed command ran and exited with a non-zero exit code.
	ErrSandboxExecutionFailed = errors.New("buildbroker: sandbox execution failed")
	// ErrSandboxOutputMissing indicates the requested output artifact path is missing, escaped workspace,
	// or exceeded configured size limits.
	ErrSandboxOutputMissing = errors.New("buildbroker: sandbox output missing or invalid")
)

// SandboxConfig configures an isolated Witness Enclave SandboxExecutor.
type SandboxConfig struct {
	RunnerID             string
	WorkspaceKey         string
	BaseCommitSHA        string
	SignerPriv           ed25519.PrivateKey
	VendorCacheDir       string
	RemoteGoCacheDir     string
	RemoteGoCacheRoot    string
	DisableRemoteGoCache bool
	MaxBundleBytes       int64
	MaxFiles             int
	MaxOutputBytes       int64
	Timeout              time.Duration
	UnshareBinary        string
	NowFn                func() time.Time
}

// SandboxRunRequest describes a single sandboxed execution over an unpacked source bundle.
type SandboxRunRequest struct {
	BundleTar     []byte
	Argv          []string
	ExtraEnv      map[string]string
	OutputRelPath string
	WorkspaceKey  string
	BaseCommitSHA string
	Timeout       time.Duration
}

// SandboxExecutor executes allowlisted commands inside an unprivileged networkless Linux
// namespace sandbox over a freshly unpacked ephemeral workspace, keeping Ed25519 signing
// strictly in the outer parent process.
type SandboxExecutor struct {
	runnerID             string
	workspaceKey         string
	baseCommitSHA        string
	signerPriv           ed25519.PrivateKey
	signerPub            ed25519.PublicKey
	vendorCacheDir       string
	remoteGoCacheDir     string
	remoteGoCacheRoot    string
	disableRemoteGoCache bool
	maxBundleBytes       int64
	maxFiles             int
	maxOutputBytes       int64
	timeout              time.Duration
	unshareBinary        string
	nowFn                func() time.Time
}

// NewSandboxExecutor constructs a fail-closed SandboxExecutor.
// When cfg.SignerPriv is omitted, a fresh Ed25519 keypair is generated in memory.
func NewSandboxExecutor(cfg SandboxConfig) (*SandboxExecutor, error) {
	var (
		priv ed25519.PrivateKey
		pub  ed25519.PublicKey
		err  error
	)
	if len(cfg.SignerPriv) > 0 {
		if len(cfg.SignerPriv) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("%w: expected %d-byte signing key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(cfg.SignerPriv))
		}
		priv = append(ed25519.PrivateKey(nil), cfg.SignerPriv...)
		pub, _ = priv.Public().(ed25519.PublicKey)
	} else {
		priv, pub, err = GenerateSigningKeyPair()
		if err != nil {
			return nil, err
		}
	}

	vendorDir := strings.TrimSpace(cfg.VendorCacheDir)
	if vendorDir != "" {
		var vErr error
		vendorDir, vErr = validateVendorCacheDir(vendorDir)
		if vErr != nil {
			return nil, vErr
		}
	}
	remoteGoCacheDir := strings.TrimSpace(cfg.RemoteGoCacheDir)
	if remoteGoCacheDir != "" {
		var cErr error
		remoteGoCacheDir, cErr = validateRemoteGoCacheTemplate(remoteGoCacheDir)
		if cErr != nil {
			return nil, cErr
		}
	}
	remoteGoCacheRoot := strings.TrimSpace(cfg.RemoteGoCacheRoot)
	if remoteGoCacheRoot != "" {
		var cErr error
		remoteGoCacheRoot, cErr = validateRemoteGoCacheDir(remoteGoCacheRoot, false)
		if cErr != nil {
			return nil, cErr
		}
	}

	maxBundleBytes := cfg.MaxBundleBytes
	if maxBundleBytes <= 0 {
		maxBundleBytes = DefaultSandboxMaxBundleBytes
	}
	maxFiles := cfg.MaxFiles
	if maxFiles <= 0 {
		maxFiles = DefaultSandboxMaxFiles
	}
	maxOutputBytes := cfg.MaxOutputBytes
	if maxOutputBytes <= 0 {
		maxOutputBytes = DefaultSandboxMaxOutputBytes
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultSandboxTimeout
	}

	unshareBin := strings.TrimSpace(cfg.UnshareBinary)
	if unshareBin == "" {
		unshareBin = DefaultSandboxUnshareBinary
	}
	if strings.IndexByte(unshareBin, 0) >= 0 {
		return nil, fmt.Errorf("%w: unshare binary contains NUL byte", ErrSandboxUnavailable)
	}

	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	runnerID := strings.TrimSpace(cfg.RunnerID)
	if runnerID == "" {
		host, _ := os.Hostname()
		host = strings.TrimSpace(host)
		if host == "" {
			host = "sandbox"
		}
		runnerID = host + "-" + publicKeyFingerprint(pub)
	}

	wsKey := strings.TrimSpace(cfg.WorkspaceKey)
	if wsKey == "" {
		wsKey = "sandbox:" + runnerID
	}

	return &SandboxExecutor{
		runnerID:             runnerID,
		workspaceKey:         wsKey,
		baseCommitSHA:        strings.TrimSpace(cfg.BaseCommitSHA),
		signerPriv:           priv,
		signerPub:            pub,
		vendorCacheDir:       vendorDir,
		remoteGoCacheDir:     remoteGoCacheDir,
		remoteGoCacheRoot:    remoteGoCacheRoot,
		disableRemoteGoCache: cfg.DisableRemoteGoCache,
		maxBundleBytes:       maxBundleBytes,
		maxFiles:             maxFiles,
		maxOutputBytes:       maxOutputBytes,
		timeout:              timeout,
		unshareBinary:        unshareBin,
		nowFn:                nowFn,
	}, nil
}

// PublicKey returns a copy of the Ed25519 public key used to verify receipts from this executor.
func (e *SandboxExecutor) PublicKey() ed25519.PublicKey {
	if e == nil {
		return nil
	}
	return bytes.Clone(e.signerPub)
}

// RunnerID returns the stable runner identifier embedded in signed receipts.
func (e *SandboxExecutor) RunnerID() string {
	if e == nil {
		return ""
	}
	return e.runnerID
}

// Run unpacks req.BundleTar into a fresh 0700 ephemeral directory, runs req.Argv inside a
// networkless unprivileged Linux namespace sandbox via unshare, reads and hashes any requested
// OutputRelPath in the outer process, and returns an Ed25519-signed ExecutionReceipt binding
// both InputBundleSHA256 and OutputArtifactSHA256.
func (e *SandboxExecutor) Run(ctx context.Context, req SandboxRunRequest) (ExecutionReceipt, []byte, error) {
	if e == nil {
		return ExecutionReceipt{}, nil, ErrSandboxUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ExecutionReceipt{}, nil, err
	}

	// a. Compute InputBundleSHA256 strictly in the outer parent process.
	if len(req.BundleTar) == 0 {
		return ExecutionReceipt{}, nil, fmt.Errorf("%w: bundle tar is empty", ErrSandboxBundleInvalid)
	}
	bundleSum := sha256.Sum256(req.BundleTar)
	inputBundleSHA256 := hex.EncodeToString(bundleSum[:])

	// Pre-validate OutputRelPath, Argv, and ExtraEnv fail-closed before workspace creation.
	cleanOutputRel := ""
	if strings.TrimSpace(req.OutputRelPath) != "" || req.OutputRelPath != "" {
		var err error
		cleanOutputRel, err = validateSandboxOutputRelPath(req.OutputRelPath)
		if err != nil {
			return ExecutionReceipt{}, nil, err
		}
	}
	if err := preValidateSandboxArgv(req.Argv); err != nil {
		return ExecutionReceipt{}, nil, err
	}
	if err := validateSandboxExtraEnvKeys(req.ExtraEnv); err != nil {
		return ExecutionReceipt{}, nil, err
	}

	// b. Verify Linux OS and resolve unshare binary fail-closed (no unsandboxed fallback).
	if runtime.GOOS != "linux" {
		return ExecutionReceipt{}, nil, fmt.Errorf("%w: linux namespaces required (got %s)", ErrSandboxUnavailable, runtime.GOOS)
	}
	unsharePath, err := exec.LookPath(e.unshareBinary)
	if err != nil {
		return ExecutionReceipt{}, nil, fmt.Errorf("%w: unshare binary %q not found: %v", ErrSandboxUnavailable, e.unshareBinary, err)
	}

	// c. Create isolated 0700 temp root with work/, home/, tmp/, and home/.cache/go-build/.
	tmpRoot, err := os.MkdirTemp("", "buildbroker-sandbox-*")
	if err != nil {
		return ExecutionReceipt{}, nil, fmt.Errorf("buildbroker: create sandbox temp root: %w", err)
	}
	defer func() {
		makeSandboxTreeWritable(tmpRoot)
		_ = os.RemoveAll(tmpRoot)
	}()
	if err := os.Chmod(tmpRoot, 0o700); err != nil {
		return ExecutionReceipt{}, nil, fmt.Errorf("buildbroker: chmod sandbox temp root: %w", err)
	}

	wsKey := strings.TrimSpace(req.WorkspaceKey)
	if wsKey == "" {
		wsKey = e.workspaceKey
	}

	workDir := filepath.Join(tmpRoot, "work")
	tmpHome := filepath.Join(tmpRoot, "home")
	tmpDir := filepath.Join(tmpRoot, "tmp")
	tmpGoCache := filepath.Join(tmpHome, ".cache", "go-build")
	effGoCache, err := e.resolveStickyGoCache(wsKey, tmpGoCache)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}
	dirs := []string{workDir, tmpHome, tmpDir}
	if effGoCache == tmpGoCache {
		dirs = append(dirs, tmpGoCache)
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return ExecutionReceipt{}, nil, fmt.Errorf("buildbroker: mkdir sandbox dir %s: %w", d, err)
		}
	}

	if err := extractSandboxBundle(workDir, req.BundleTar, e.maxBundleBytes, e.maxFiles); err != nil {
		return ExecutionReceipt{}, nil, err
	}

	normArgv, err := validateAndNormalizeArgv(workDir, tmpHome, req.Argv)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}
	childEnv, err := e.buildSandboxEnv(workDir, tmpHome, tmpDir, effGoCache, req.ExtraEnv)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}

	effTimeout := e.timeout
	if req.Timeout > 0 && req.Timeout < effTimeout {
		effTimeout = req.Timeout
	}
	execCtx, cancelTimeout := context.WithTimeout(ctx, effTimeout)
	defer cancelTimeout()

	// Probe namespace availability (and --mount-proc fallback inside containers) before running req.Argv.
	useMountProc, probed, err := probeUnshareNamespaces(execCtx, unsharePath, workDir, childEnv)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}

	// d. Execute allowlisted argv inside user+net+pid namespace (never drop --user or --net).
	unshareArgs := buildUnshareCommandArgs(useMountProc, normArgv)
	cmd := exec.CommandContext(execCtx, unsharePath, unshareArgs...)
	cmd.Dir = workDir
	cmd.Env = childEnv
	cmd.Stdin = nil
	cmd.ExtraFiles = nil

	writer := newBoundedTailHashWriter(MaxStdoutTailBytes)
	cmd.Stdout = writer
	cmd.Stderr = writer
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 2 * time.Second

	start := time.Now()
	runErr := cmd.Run()
	durMs := max(int64(0), time.Since(start).Milliseconds())

	// e. Capture bounded stdout/stderr tail and full SHA-256.
	stdoutSHA256, stdoutTail, stdoutBytes, stdoutTruncated := writer.finalize()

	if ctxErr := execCtx.Err(); ctxErr != nil {
		return ExecutionReceipt{}, nil, ctxErr
	}

	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
			if !probed && isUnshareNamespaceFailure(stdoutTail) {
				return ExecutionReceipt{}, nil, fmt.Errorf("%w: %s", ErrSandboxUnavailable, strings.TrimSpace(stdoutTail))
			}
		} else {
			return ExecutionReceipt{}, nil, fmt.Errorf("%w: exec %s: %v", ErrSandboxUnavailable, unsharePath, runErr)
		}
	}

	// g. Compute workspace tree hash and pkg closure hash safely in the outer process.
	detectedBase, treeSHA256, err := computeSandboxWorkspaceTreeHash(ctx, workDir)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}
	pkgClosureHash, err := computeSandboxPkgClosureHash(ctx, workDir, normArgv, e.maxBundleBytes)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}

	baseCommit := strings.TrimSpace(req.BaseCommitSHA)
	if baseCommit == "" {
		baseCommit = e.baseCommitSHA
	}
	if baseCommit == "" {
		baseCommit = detectedBase
	}

	// f. Require exit_code == 0, while signing non-zero exit receipts for custody auditability.
	if exitCode != 0 {
		if strings.TrimSpace(stdoutTail) == "" {
			cmdLabel := "command"
			if len(normArgv) > 0 && strings.TrimSpace(normArgv[0]) != "" {
				cmdLabel = strings.Join(normArgv, " ")
			}
			diag := fmt.Sprintf("buildbroker: sandbox %s exited with status %d (no stdout/stderr output)\n", cmdLabel, exitCode)
			normOut := ExecOutputFromBytes(exitCode, []byte(diag), durMs)
			stdoutSHA256 = normOut.StdoutSHA256
			stdoutTail = normOut.StdoutTail
			stdoutBytes = normOut.StdoutBytes
			stdoutTruncated = normOut.StdoutTruncated
		}
		outDigest := ""
		if cleanOutputRel == "" {
			outDigest = inputBundleSHA256
		}
		unsigned := ExecutionReceipt{
			Domain:               ExecutionReceiptDomain,
			RunnerID:             e.runnerID,
			WorkspaceKey:         wsKey,
			BaseCommitSHA:        baseCommit,
			TreeSHA256:           treeSHA256,
			PkgClosureHash:       pkgClosureHash,
			InputBundleSHA256:    inputBundleSHA256,
			OutputArtifactSHA256: outDigest,
			CommandArgv:          normArgv,
			ExitCode:             exitCode,
			StdoutSHA256:         stdoutSHA256,
			StdoutTail:           stdoutTail,
			StdoutBytes:          stdoutBytes,
			StdoutTruncated:      stdoutTruncated,
			DurationMs:           durMs,
			TimestampUTC:         e.nowFn().UTC(),
		}
		signed, signErr := SignExecutionReceipt(e.signerPriv, unsigned)
		if signErr != nil {
			return ExecutionReceipt{}, nil, signErr
		}
		detail := strings.TrimSpace(stdoutTail)
		if len(detail) > 512 {
			raw := []byte(detail[:512])
			for i := max(0, len(raw)-utf8.UTFMax+1); i < len(raw); i++ {
				if utf8.RuneStart(raw[i]) && !utf8.FullRune(raw[i:]) {
					raw = raw[:i]
					break
				}
			}
			detail = strings.ToValidUTF8(string(raw), "\ufffd") + "..."
		}
		return signed, nil, fmt.Errorf("%w: command exited with code %d: %s", ErrSandboxExecutionFailed, exitCode, detail)
	}

	// Read and hash OutputRelPath safely (or bind OutputArtifactSHA256 = InputBundleSHA256 if empty).
	var (
		outputBytes          []byte
		outputArtifactSHA256 string
	)
	if cleanOutputRel == "" {
		outputArtifactSHA256 = inputBundleSHA256
	} else {
		outputBytes, outputArtifactSHA256, err = readSandboxOutputArtifact(workDir, cleanOutputRel, e.maxOutputBytes)
		if err != nil {
			return ExecutionReceipt{}, nil, err
		}
	}

	// h. Sign ExecutionReceipt strictly in the outer parent process.
	unsigned := ExecutionReceipt{
		Domain:               ExecutionReceiptDomain,
		RunnerID:             e.runnerID,
		WorkspaceKey:         wsKey,
		BaseCommitSHA:        baseCommit,
		TreeSHA256:           treeSHA256,
		PkgClosureHash:       pkgClosureHash,
		InputBundleSHA256:    inputBundleSHA256,
		OutputArtifactSHA256: outputArtifactSHA256,
		CommandArgv:          normArgv,
		ExitCode:             0,
		StdoutSHA256:         stdoutSHA256,
		StdoutTail:           stdoutTail,
		StdoutBytes:          stdoutBytes,
		StdoutTruncated:      stdoutTruncated,
		DurationMs:           durMs,
		TimestampUTC:         e.nowFn().UTC(),
	}
	signed, err := SignExecutionReceipt(e.signerPriv, unsigned)
	if err != nil {
		return ExecutionReceipt{}, nil, err
	}
	return signed, outputBytes, nil
}

func validateVendorCacheDir(raw string) (string, error) {
	if strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: vendor cache dir contains NUL byte", ErrForbiddenEnv)
	}
	if hasDotDotSegment(raw) {
		return "", fmt.Errorf("%w: vendor cache dir contains path traversal: %q", ErrPathTraversal, raw)
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("%w: invalid vendor cache dir %q: %v", ErrForbiddenEnv, raw, err)
	}
	clean := filepath.Clean(abs)
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("%w: stat vendor cache dir %q: %v", ErrForbiddenEnv, clean, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: vendor cache dir %q is not a directory", ErrForbiddenEnv, clean)
	}
	return clean, nil
}

func shortRepoCacheKey(wsKey string) string {
	trimmed := strings.TrimSpace(wsKey)
	trimmed = strings.TrimPrefix(trimmed, "nectere-repo-fp/v1:")
	if len(trimmed) >= 16 {
		prefix := strings.ToLower(trimmed[:16])
		isHex := true
		for i := range len(prefix) {
			c := prefix[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				isHex = false
				break
			}
		}
		if isHex {
			return prefix
		}
	}
	sum := sha256.Sum256([]byte(strings.TrimSpace(wsKey)))
	return hex.EncodeToString(sum[:8])
}

func validateRemoteGoCacheTemplate(raw string) (string, error) {
	if strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: remote go cache path contains NUL byte", ErrForbiddenEnv)
	}
	if hasDotDotSegment(raw) {
		return "", fmt.Errorf("%w: remote go cache path contains traversal: %q", ErrPathTraversal, raw)
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("%w: remote go cache path must be absolute: %q", ErrForbiddenEnv, raw)
	}
	return raw, nil
}

func validateRemoteGoCacheDir(raw string, ensure bool) (string, error) {
	if _, err := validateRemoteGoCacheTemplate(raw); err != nil {
		return "", err
	}
	clean := filepath.Clean(raw)
	if info, err := os.Lstat(clean); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: remote go cache dir %q must not be a symlink", ErrPathTraversal, clean)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%w: remote go cache dir %q is not a directory", ErrForbiddenEnv, clean)
		}
		return clean, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("%w: stat remote go cache dir %q: %v", ErrForbiddenEnv, clean, err)
	}
	if ensure {
		if err := os.MkdirAll(clean, 0o700); err != nil {
			return "", fmt.Errorf("buildbroker: create sticky remote go cache %q: %w", clean, err)
		}
		if info, err := os.Lstat(clean); err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", fmt.Errorf("%w: invalid sticky remote go cache dir %q", ErrPathTraversal, clean)
		}
	}
	return clean, nil
}

func expandRemoteGoCacheTemplate(tmpl, shortFP string) string {
	out := strings.ReplaceAll(tmpl, "<repo_fp_short>", shortFP)
	return strings.ReplaceAll(out, "{repo_fp_short}", shortFP)
}

func (e *SandboxExecutor) resolveStickyGoCache(wsKey, fallback string) (string, error) {
	if e.disableRemoteGoCache {
		return fallback, nil
	}
	shortFP := shortRepoCacheKey(wsKey)
	if e.remoteGoCacheDir != "" {
		return validateRemoteGoCacheDir(expandRemoteGoCacheTemplate(e.remoteGoCacheDir, shortFP), true)
	}
	if envDir := strings.TrimSpace(os.Getenv(EnvSandboxRemoteGoCache)); envDir != "" {
		low := strings.ToLower(envDir)
		if low == "off" || low == "0" || low == "false" {
			return fallback, nil
		}
		return validateRemoteGoCacheDir(expandRemoteGoCacheTemplate(envDir, shortFP), true)
	}
	if e.remoteGoCacheRoot != "" {
		return validateRemoteGoCacheDir(filepath.Join(e.remoteGoCacheRoot, shortFP), true)
	}
	if envRoot := strings.TrimSpace(os.Getenv(EnvSandboxRemoteGoCacheRoot)); envRoot != "" {
		return validateRemoteGoCacheDir(filepath.Join(envRoot, shortFP), true)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return fallback, nil
	}
	dir, err := validateRemoteGoCacheDir(filepath.Join(home, ".cache", defaultSandboxRemoteGoCacheSubdir, shortFP), true)
	if err != nil {
		// Fall back cleanly to ephemeral cache when default $HOME/.cache is unwritable.
		return fallback, nil
	}
	return dir, nil
}

func preValidateSandboxArgv(argv []string) error {
	if len(argv) == 0 {
		return fmt.Errorf("%w: argv cannot be empty", ErrInvalidCommand)
	}
	if !IsAllowedCommand(argv[0]) {
		return fmt.Errorf("%w: executable %q is not in allowlist", ErrInvalidCommand, argv[0])
	}
	for i, arg := range argv {
		if strings.IndexByte(arg, 0) >= 0 {
			return fmt.Errorf("%w: NUL byte in argv[%d]", ErrForbiddenFlag, i)
		}
		if i > 0 && hasDotDotSegment(arg) {
			return fmt.Errorf("%w: traversal segment '..' rejected in %q", ErrPathTraversal, arg)
		}
	}
	return nil
}

func isSandboxForbiddenEnvKey(upper string) bool {
	if isForbiddenEnvKey(upper) {
		return true
	}
	if strings.HasPrefix(upper, "LD_") || strings.HasPrefix(upper, "DYLD_") || strings.HasPrefix(upper, "BASH_FUNC_") {
		return true
	}
	switch upper {
	case "PATH", "HOME", "TMPDIR", "TMP", "TEMP",
		"XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME",
		"GOCACHE", "GOMODCACHE", "GOPATH",
		"SSH_ASKPASS", "SSH_AUTH_SOCK",
		"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
		"SSL_CERT_FILE", "SSL_CERT_DIR",
		"HOSTALIASES", "LOCPATH", "GCONV_PATH", "NLSPATH",
		"PERL5LIB", "PERLLIB", "RUBYLIB", "LUA_PATH", "LUA_CPATH":
		return true
	}
	return false
}

func validateSandboxExtraEnvKeys(extraEnv map[string]string) error {
	for k, v := range extraEnv {
		if k == "" || strings.ContainsAny(k, "=\x00\r\n \t") {
			return fmt.Errorf("%w: invalid environment variable key %q", ErrForbiddenEnv, k)
		}
		if strings.IndexByte(v, 0) >= 0 {
			return fmt.Errorf("%w: NUL byte in environment variable %q", ErrForbiddenEnv, k)
		}
		upper := strings.ToUpper(k)
		if !isSafeGoOfflineEnv(upper, v) && isSandboxForbiddenEnvKey(upper) {
			return fmt.Errorf("%w: forbidden environment variable %q", ErrForbiddenEnv, k)
		}
	}
	return nil
}

func (e *SandboxExecutor) buildSandboxEnv(workDir, tmpHome, tmpDir, tmpGoCache string, extraEnv map[string]string) ([]string, error) {
	if err := validateSandboxExtraEnvKeys(extraEnv); err != nil {
		return nil, err
	}

	envMap := map[string]string{
		"HOME":        tmpHome,
		"TMPDIR":      tmpDir,
		"PATH":        DefaultSandboxPATH,
		"GOCACHE":     tmpGoCache,
		"GOENV":       "off",
		"GOTOOLCHAIN": "local",
		"GOMAXPROCS":  strconv.Itoa(DefaultGOMAXPROCS),
	}
	if e.vendorCacheDir != "" {
		envMap["GOMODCACHE"] = e.vendorCacheDir
		envMap["GOFLAGS"] = "-mod=readonly"
	}

	for k, v := range extraEnv {
		upper := strings.ToUpper(k)
		switch upper {
		case "GOPROXY", "GOENV", "GOTOOLCHAIN":
			envMap[upper] = v
		case "GOMAXPROCS":
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil || n < 1 {
				return nil, fmt.Errorf("%w: invalid GOMAXPROCS %q", ErrForbiddenEnv, v)
			}
			if n > DefaultGOMAXPROCS {
				n = DefaultGOMAXPROCS
			}
			envMap["GOMAXPROCS"] = strconv.Itoa(n)
		case "GOFLAGS":
			if err := validateGOFLAGS(workDir, v); err != nil {
				return nil, err
			}
			if e.vendorCacheDir != "" {
				toks, _ := splitQuotedFields(v)
				for _, tok := range toks {
					low := strings.ToLower(tok)
					if low == "-mod" || strings.HasPrefix(low, "-mod=") {
						if low != "-mod=readonly" {
							return nil, fmt.Errorf("%w: GOFLAGS cannot override -mod=readonly when VendorCacheDir is set", ErrForbiddenEnv)
						}
					}
				}
				if strings.TrimSpace(v) == "" {
					envMap["GOFLAGS"] = "-mod=readonly"
				} else {
					envMap["GOFLAGS"] = v + " -mod=readonly"
				}
			} else {
				envMap["GOFLAGS"] = v
			}
		default:
			envMap[k] = v
		}
	}

	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+envMap[k])
	}
	return out, nil
}

func buildUnshareCommandArgs(useMountProc bool, commandArgv []string) []string {
	args := make([]string, 0, 6+len(commandArgv))
	args = append(args, "--user", "--map-root-user", "--net", "--pid", "--fork")
	if useMountProc {
		args = append(args, "--mount-proc")
	}
	args = append(args, commandArgv...)
	return args
}

func resolveUnshareProbeTarget() string {
	if p, err := exec.LookPath("true"); err == nil && p != "" {
		return p
	}
	for _, cand := range []string{"/bin/true", "/usr/bin/true"} {
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand
		}
	}
	return ""
}

func probeUnshareNamespaces(ctx context.Context, unsharePath, workDir string, env []string) (useMountProc bool, probed bool, err error) {
	probeTarget := resolveUnshareProbeTarget()
	if probeTarget == "" {
		// Fall back cleanly if `true` is unavailable; direct run still uses full unshare isolation.
		return true, false, nil
	}

	runProbe := func(mountProc bool) (string, error) {
		pCtx, cancel := context.WithTimeout(ctx, sandboxProbeTimeout)
		defer cancel()
		args := buildUnshareCommandArgs(mountProc, []string{probeTarget})
		cmd := exec.CommandContext(pCtx, unsharePath, args...)
		cmd.Dir = workDir
		cmd.Env = env
		cmd.Stdin = nil
		cmd.ExtraFiles = nil
		var buf bytes.Buffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process != nil && cmd.Process.Pid > 0 {
				return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
			return nil
		}
		cmd.WaitDelay = time.Second
		pErr := cmd.Run()
		if pCtx.Err() != nil && ctx.Err() != nil {
			return buf.String(), ctx.Err()
		}
		return strings.TrimSpace(buf.String()), pErr
	}

	outA, errA := runProbe(true)
	if errA == nil {
		return true, true, nil
	}
	if ctx.Err() != nil {
		return false, true, ctx.Err()
	}

	if isProcMountFailure(outA) {
		outB, errB := runProbe(false)
		if errB == nil {
			return false, true, nil
		}
		if ctx.Err() != nil {
			return false, true, ctx.Err()
		}
		detail := outB
		if detail == "" {
			detail = errB.Error()
		}
		return false, true, fmt.Errorf("%w: %s", ErrSandboxUnavailable, detail)
	}

	detail := outA
	if detail == "" {
		detail = errA.Error()
	}
	return false, true, fmt.Errorf("%w: %s", ErrSandboxUnavailable, detail)
}

func isProcMountFailure(stderr string) bool {
	lower := strings.ToLower(stderr)
	if strings.Contains(lower, "unshare failed") ||
		strings.Contains(lower, "uid_map") ||
		strings.Contains(lower, "gid_map") ||
		strings.Contains(lower, "setgroups") {
		return false
	}
	return strings.Contains(lower, "mount") && strings.Contains(lower, "proc")
}

func isUnshareNamespaceFailure(stderr string) bool {
	lower := strings.ToLower(stderr)
	return strings.Contains(lower, "unshare:") ||
		strings.Contains(lower, "unshare failed") ||
		strings.Contains(lower, "uid_map") ||
		strings.Contains(lower, "gid_map") ||
		strings.Contains(lower, "setgroups")
}

func validateSandboxOutputRelPath(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("%w: %w: output path is empty", ErrSandboxOutputMissing, ErrPathTraversal)
	}
	if strings.IndexByte(raw, 0) >= 0 || strings.ContainsRune(raw, '\\') {
		return "", fmt.Errorf("%w: %w: unsafe characters in output path %q", ErrSandboxOutputMissing, ErrPathTraversal, raw)
	}
	if strings.HasPrefix(raw, "/") || filepath.IsAbs(raw) || (len(raw) >= 2 && raw[1] == ':') {
		return "", fmt.Errorf("%w: %w: absolute output path %q forbidden", ErrSandboxOutputMissing, ErrPathTraversal, raw)
	}
	if strings.HasSuffix(raw, "/") {
		return "", fmt.Errorf("%w: %w: output path %q cannot end with '/'", ErrSandboxOutputMissing, ErrPathTraversal, raw)
	}
	if slices.Contains(strings.Split(raw, "/"), "..") {
		return "", fmt.Errorf("%w: %w: traversal segment '..' in output path %q", ErrSandboxOutputMissing, ErrPathTraversal, raw)
	}
	clean := path.Clean(raw)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", fmt.Errorf("%w: %w: invalid relative output path %q", ErrSandboxOutputMissing, ErrPathTraversal, raw)
	}
	return clean, nil
}

func isStrictSubpath(baseDir, target string) bool {
	rel, err := filepath.Rel(baseDir, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

func readSandboxOutputArtifact(workDir, cleanRel string, maxOutputBytes int64) ([]byte, string, error) {
	resolvedRel, err := resolveSandboxPathWithinRoot(workDir, cleanRel)
	if err != nil {
		return nil, "", err
	}
	origAbs := filepath.Join(workDir, filepath.FromSlash(cleanRel))
	targetAbs := filepath.Join(workDir, filepath.FromSlash(resolvedRel))

	evalWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		return nil, "", fmt.Errorf("%w: resolve workspace root: %v", ErrSandboxOutputMissing, err)
	}
	evalOrig, err := filepath.EvalSymlinks(origAbs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", fmt.Errorf("%w: %s not found", ErrSandboxOutputMissing, cleanRel)
		}
		return nil, "", fmt.Errorf("%w: resolve output %q: %v", ErrSandboxOutputMissing, cleanRel, err)
	}
	if !isStrictSubpath(evalWork, evalOrig) {
		return nil, "", fmt.Errorf("%w: %w: output %q resolves outside sandbox workspace", ErrSandboxOutputMissing, ErrPathTraversal, cleanRel)
	}

	evalTarget, err := filepath.EvalSymlinks(targetAbs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", fmt.Errorf("%w: %s not found", ErrSandboxOutputMissing, cleanRel)
		}
		return nil, "", fmt.Errorf("%w: resolve target %q: %v", ErrSandboxOutputMissing, cleanRel, err)
	}
	if !isStrictSubpath(evalWork, evalTarget) {
		return nil, "", fmt.Errorf("%w: %w: output %q resolves outside sandbox workspace", ErrSandboxOutputMissing, ErrPathTraversal, cleanRel)
	}
	if evalOrig != evalTarget {
		return nil, "", fmt.Errorf("%w: %w: output %q resolution mismatch", ErrSandboxOutputMissing, ErrPathTraversal, cleanRel)
	}

	linfo, lerr := os.Lstat(targetAbs)
	if lerr != nil {
		if errors.Is(lerr, os.ErrNotExist) {
			return nil, "", fmt.Errorf("%w: %s not found", ErrSandboxOutputMissing, cleanRel)
		}
		return nil, "", fmt.Errorf("%w: stat output %q: %v", ErrSandboxOutputMissing, cleanRel, lerr)
	}
	if !linfo.Mode().IsRegular() {
		return nil, "", fmt.Errorf("%w: output %q is not a regular file", ErrSandboxOutputMissing, cleanRel)
	}

	f, err := os.Open(evalTarget)
	if err != nil {
		return nil, "", fmt.Errorf("%w: open output %q: %v", ErrSandboxOutputMissing, cleanRel, err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return nil, "", fmt.Errorf("%w: stat open output %q: %v", ErrSandboxOutputMissing, cleanRel, err)
	}
	if !fi.Mode().IsRegular() || !os.SameFile(linfo, fi) {
		return nil, "", fmt.Errorf("%w: output %q is not a regular file", ErrSandboxOutputMissing, cleanRel)
	}
	if fi.Size() > maxOutputBytes {
		return nil, "", fmt.Errorf("%w: output %q (%d bytes) exceeds limit %d", ErrSandboxOutputMissing, cleanRel, fi.Size(), maxOutputBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxOutputBytes+1))
	if err != nil {
		return nil, "", fmt.Errorf("%w: read output %q: %v", ErrSandboxOutputMissing, cleanRel, err)
	}
	if int64(len(data)) > maxOutputBytes {
		return nil, "", fmt.Errorf("%w: output %q exceeds limit %d", ErrSandboxOutputMissing, cleanRel, maxOutputBytes)
	}
	sum := sha256.Sum256(data)
	return data, hex.EncodeToString(sum[:]), nil
}

func resolveSandboxPathWithinRoot(absRoot, cleanRel string) (string, error) {
	wrap := func(err error) error {
		return fmt.Errorf("%w: %w", ErrSandboxOutputMissing, err)
	}
	return resolveSandboxSegments(cleanRel, false, wrap, func(rel string, hasRemaining bool) (bool, string, error) {
		full := filepath.Join(absRoot, filepath.FromSlash(rel))
		info, err := os.Lstat(full)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, "", fmt.Errorf("%w: %s not found", ErrSandboxOutputMissing, cleanRel)
			}
			return false, "", fmt.Errorf("%w: lstat %q: %v", ErrSandboxOutputMissing, rel, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			target, rErr := os.Readlink(full)
			if rErr != nil {
				return false, "", fmt.Errorf("%w: readlink %q: %v", ErrSandboxOutputMissing, rel, rErr)
			}
			return true, target, nil
		}
		if hasRemaining && !info.IsDir() {
			return false, "", fmt.Errorf("%w: %s not found (non-directory component %q)", ErrSandboxOutputMissing, cleanRel, rel)
		}
		return false, "", nil
	})
}

var sandboxManifestFiles = []string{"go.mod", "go.sum", "go.work", "go.work.sum", "package.json", "Cargo.toml", "Cargo.lock", "pyproject.toml", "Makefile"}

func computeSandboxPkgClosureHash(ctx context.Context, workDir string, canonicalArgv []string, maxBytes int64) (string, error) {
	type manifestDigest struct {
		name string
		sum  [sha256.Size]byte
	}
	var safeDigests []manifestDigest
	allSafe := true
	for _, name := range sandboxManifestFiles {
		if _, err := os.Lstat(filepath.Join(workDir, name)); errors.Is(err, os.ErrNotExist) {
			continue
		}
		data, _, err := readSandboxOutputArtifact(workDir, name, maxBytes)
		if err != nil {
			allSafe = false
			continue
		}
		safeDigests = append(safeDigests, manifestDigest{
			name: name,
			sum:  sha256.Sum256(data),
		})
	}
	if allSafe {
		return ComputePkgClosureHash(ctx, workDir, canonicalArgv)
	}

	h := sha256.New()
	writeLenField(h, "pkg-closure-v1")
	for _, m := range safeDigests {
		writeLenField(h, m.name)
		_, _ = h.Write(m.sum[:])
	}
	writeUint32(h, uint32(len(canonicalArgv)))
	for _, arg := range canonicalArgv {
		writeLenField(h, arg)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func computeSandboxWorkspaceTreeHash(ctx context.Context, workDir string) (string, string, error) {
	hasSpecial := false
	_ = filepath.WalkDir(workDir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type()&(os.ModeNamedPipe|os.ModeSocket|os.ModeDevice|os.ModeCharDevice) != 0 {
			hasSpecial = true
			return fs.SkipAll
		}
		return nil
	})
	if !hasSpecial {
		return ComputeWorkspaceTreeHash(ctx, workDir)
	}

	h := sha256.New()
	writeLenField(h, "dir-walk-v1")
	err := filepath.WalkDir(workDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == workDir {
			return nil
		}
		name := d.Name()
		if d.IsDir() && (name == ".git" || name == "node_modules") {
			return filepath.SkipDir
		}
		rel, err := filepath.Rel(workDir, p)
		if err != nil {
			return err
		}
		writeLenField(h, filepath.ToSlash(rel))
		if d.IsDir() {
			writeLenField(h, "DIR")
			return nil
		}
		if d.Type()&(os.ModeNamedPipe|os.ModeSocket|os.ModeDevice|os.ModeCharDevice) != 0 {
			writeLenField(h, "SPECIAL")
			return nil
		}
		writePathContentDigest(h, p)
		return nil
	})
	if err != nil {
		return "", "", fmt.Errorf("buildbroker: walk workspace %q: %w", workDir, err)
	}
	return "", hex.EncodeToString(h.Sum(nil)), nil
}

type pendingSandboxSymlink struct {
	rel    string
	dst    string
	target string
}

func extractSandboxBundle(workDir string, bundleTar []byte, maxBytes int64, maxFiles int) error {
	if len(bundleTar) == 0 {
		return fmt.Errorf("%w: empty bundle", ErrSandboxBundleInvalid)
	}
	// Bound total uncompressed tar stream bytes to guard against gzip/sparse bombs while
	// allowing valid tar headers and 512-byte padding overhead up to maxFiles.
	overhead := int64(maxFiles)*4096 + (1 << 20)
	if maxFiles > 0 && int64(maxFiles) > (math.MaxInt64-(1<<20))/4096 {
		overhead = math.MaxInt64 - maxBytes - 1
	}
	maxStreamBytes := maxBytes + overhead
	if maxStreamBytes < maxBytes || maxStreamBytes >= math.MaxInt64 {
		maxStreamBytes = math.MaxInt64 - 1
	}

	var (
		rawReader io.Reader = bytes.NewReader(bundleTar)
		gzReader  *gzip.Reader
	)
	if len(bundleTar) >= 2 && bundleTar[0] == 0x1f && bundleTar[1] == 0x8b {
		var err error
		gzReader, err = gzip.NewReader(rawReader)
		if err != nil {
			return fmt.Errorf("%w: invalid gzip bundle: %v", ErrSandboxBundleInvalid, err)
		}
		defer func() {
			if gzReader != nil {
				_ = gzReader.Close()
			}
		}()
		rawReader = gzReader
	}

	limitedStream := &io.LimitedReader{R: rawReader, N: maxStreamBytes + 1}
	tr := tar.NewReader(limitedStream)

	entryCount := 0
	var totalBytes int64
	seenKinds := make(map[string]byte)
	symlinks := make(map[string]string)
	var pendingSymlinks []pendingSandboxSymlink

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if limitedStream.N <= 0 {
				return fmt.Errorf("%w: bundle uncompressed stream exceeds safety bound", ErrSandboxBundleInvalid)
			}
			return fmt.Errorf("%w: read tar header: %v", ErrSandboxBundleInvalid, err)
		}

		entryCount++
		if entryCount > maxFiles {
			return fmt.Errorf("%w: file count exceeds limit %d", ErrSandboxBundleInvalid, maxFiles)
		}

		if hdr.Mode&(0o4000|0o2000) != 0 || hdr.FileInfo().Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 {
			return fmt.Errorf("%w: setuid/setgid mode bits forbidden on %q", ErrSandboxBundleInvalid, hdr.Name)
		}
		if err := validateTarHeaderModeType(hdr); err != nil {
			return err
		}
		if strings.HasSuffix(hdr.Name, "/") && hdr.Typeflag != tar.TypeDir {
			return fmt.Errorf("%w: non-directory entry %q cannot end with '/'", ErrSandboxBundleInvalid, hdr.Name)
		}

		clean, isRoot, err := sanitizeSandboxTarPath(hdr.Name)
		if err != nil {
			return err
		}
		if isRoot {
			if hdr.Typeflag != tar.TypeDir {
				return fmt.Errorf("%w: archive root entry must be a directory", ErrSandboxBundleInvalid)
			}
			continue
		}

		if prevKind, dup := seenKinds[clean]; dup {
			if !(hdr.Typeflag == tar.TypeDir && prevKind == tar.TypeDir) {
				return fmt.Errorf("%w: duplicate archive entry %q", ErrSandboxBundleInvalid, clean)
			}
			continue
		}

		if err := ensureSandboxEntryAncestors(workDir, clean, seenKinds); err != nil {
			return err
		}
		dst := filepath.Join(workDir, filepath.FromSlash(clean))

		switch hdr.Typeflag {
		case tar.TypeDir:
			if info, lerr := os.Lstat(dst); lerr == nil {
				if !info.IsDir() {
					return fmt.Errorf("%w: directory entry %q conflicts with existing non-directory", ErrSandboxBundleInvalid, clean)
				}
			} else if !errors.Is(lerr, os.ErrNotExist) {
				return fmt.Errorf("%w: lstat %q: %v", ErrSandboxBundleInvalid, clean, lerr)
			} else {
				if err := createSandboxParentDirs(workDir, clean, seenKinds); err != nil {
					return err
				}
				if err := os.MkdirAll(dst, 0o755); err != nil {
					return fmt.Errorf("%w: mkdir %q: %v", ErrSandboxBundleInvalid, clean, err)
				}
			}
			seenKinds[clean] = tar.TypeDir

		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 || hdr.Size > maxBytes-totalBytes {
				return fmt.Errorf("%w: extracted bytes exceed limit %d", ErrSandboxBundleInvalid, maxBytes)
			}
			totalBytes += hdr.Size
			if err := createSandboxParentDirs(workDir, clean, seenKinds); err != nil {
				return err
			}
			if _, lerr := os.Lstat(dst); lerr == nil {
				return fmt.Errorf("%w: refusing to overwrite existing entry %q", ErrSandboxBundleInvalid, clean)
			}
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
			if err != nil {
				return fmt.Errorf("%w: create %q: %v", ErrSandboxBundleInvalid, clean, err)
			}
			n, copyErr := io.Copy(out, io.LimitReader(tr, hdr.Size+1))
			closeErr := out.Close()
			if copyErr != nil {
				return fmt.Errorf("%w: write %q: %v", ErrSandboxBundleInvalid, clean, copyErr)
			}
			if closeErr != nil {
				return fmt.Errorf("%w: close %q: %v", ErrSandboxBundleInvalid, clean, closeErr)
			}
			if n != hdr.Size {
				return fmt.Errorf("%w: entry %q size mismatch (%d != %d)", ErrSandboxBundleInvalid, clean, n, hdr.Size)
			}
			mode := os.FileMode(0o644)
			if hdr.Mode&0o100 != 0 {
				mode = 0o755
			}
			if err := os.Chmod(dst, mode); err != nil {
				return fmt.Errorf("%w: chmod %q: %v", ErrSandboxBundleInvalid, clean, err)
			}
			seenKinds[clean] = tar.TypeReg

		case tar.TypeSymlink:
			if err := validateSandboxLinkTargetSyntax(clean, hdr.Linkname); err != nil {
				return fmt.Errorf("%w: %v", ErrSandboxBundleInvalid, err)
			}
			if err := createSandboxParentDirs(workDir, clean, seenKinds); err != nil {
				return err
			}
			if _, lerr := os.Lstat(dst); lerr == nil {
				return fmt.Errorf("%w: refusing to overwrite existing entry %q with symlink", ErrSandboxBundleInvalid, clean)
			}
			symlinks[clean] = hdr.Linkname
			seenKinds[clean] = tar.TypeSymlink
			pendingSymlinks = append(pendingSymlinks, pendingSandboxSymlink{
				rel:    clean,
				dst:    dst,
				target: hdr.Linkname,
			})

		case tar.TypeLink:
			return fmt.Errorf("%w: hardlink entry %q -> %q is forbidden", ErrSandboxBundleInvalid, clean, hdr.Linkname)

		case tar.TypeChar, tar.TypeBlock, tar.TypeFifo:
			return fmt.Errorf("%w: device/FIFO entry %q (type %q) is forbidden", ErrSandboxBundleInvalid, clean, hdr.Typeflag)

		default:
			return fmt.Errorf("%w: unsupported tar entry type %q for %q", ErrSandboxBundleInvalid, hdr.Typeflag, clean)
		}
	}

	if gzReader != nil {
		err := gzReader.Close()
		gzReader = nil
		if err != nil {
			return fmt.Errorf("%w: corrupt gzip trailer: %v", ErrSandboxBundleInvalid, err)
		}
	}

	if len(symlinks) > 0 {
		linkNames := make([]string, 0, len(symlinks))
		for rel := range symlinks {
			linkNames = append(linkNames, rel)
		}
		sort.Strings(linkNames)
		for _, rel := range linkNames {
			if _, err := resolveSandboxSymlinkMap(rel, symlinks); err != nil {
				return err
			}
		}
		for _, sym := range pendingSymlinks {
			if err := os.Symlink(sym.target, sym.dst); err != nil {
				return fmt.Errorf("%w: create symlink %q: %v", ErrSandboxBundleInvalid, sym.rel, err)
			}
		}
	}
	return nil
}

func validateTarHeaderModeType(hdr *tar.Header) error {
	fmtBits := hdr.Mode & 0o170000
	if fmtBits == 0 {
		return nil
	}
	switch hdr.Typeflag {
	case tar.TypeReg, tar.TypeRegA:
		if fmtBits != 0o100000 {
			return fmt.Errorf("%w: non-regular mode bits %#o on %q", ErrSandboxBundleInvalid, hdr.Mode, hdr.Name)
		}
	case tar.TypeDir:
		if fmtBits != 0o040000 {
			return fmt.Errorf("%w: non-directory mode bits %#o on %q", ErrSandboxBundleInvalid, hdr.Mode, hdr.Name)
		}
	case tar.TypeSymlink:
		if fmtBits != 0o120000 {
			return fmt.Errorf("%w: non-symlink mode bits %#o on %q", ErrSandboxBundleInvalid, hdr.Mode, hdr.Name)
		}
	}
	return nil
}

func sanitizeSandboxTarPath(raw string) (clean string, isRoot bool, err error) {
	if raw == "" || strings.IndexByte(raw, 0) >= 0 || strings.ContainsRune(raw, '\\') {
		return "", false, fmt.Errorf("%w: unsafe archive entry path %q", ErrSandboxBundleInvalid, raw)
	}
	if strings.HasPrefix(raw, "/") || (len(raw) >= 2 && raw[1] == ':') {
		return "", false, fmt.Errorf("%w: absolute archive path %q forbidden", ErrSandboxBundleInvalid, raw)
	}
	if slices.Contains(strings.Split(raw, "/"), "..") {
		return "", false, fmt.Errorf("%w: path traversal segment '..' in %q", ErrSandboxBundleInvalid, raw)
	}
	c := path.Clean(raw)
	if c == "." {
		return ".", true, nil
	}
	if c == ".." || strings.HasPrefix(c, "../") || strings.HasPrefix(c, "/") {
		return "", false, fmt.Errorf("%w: archive path %q escapes root", ErrSandboxBundleInvalid, raw)
	}
	return c, false, nil
}

func validateSandboxLinkTargetSyntax(relLinkPath, linkTarget string) error {
	if linkTarget == "" || strings.IndexByte(linkTarget, 0) >= 0 || strings.ContainsRune(linkTarget, '\\') {
		return fmt.Errorf("unsafe symlink target %q for %q", linkTarget, relLinkPath)
	}
	if strings.HasPrefix(linkTarget, "/") || filepath.IsAbs(linkTarget) || (len(linkTarget) >= 2 && linkTarget[1] == ':') {
		return fmt.Errorf("absolute symlink target %q forbidden on %q", linkTarget, relLinkPath)
	}
	return nil
}

func splitSandboxSlashSegments(p string) []string {
	if p == "" {
		return nil
	}
	raw := strings.Split(p, "/")
	out := make([]string, 0, len(raw))
	for _, seg := range raw {
		if seg == "" || seg == "." {
			continue
		}
		out = append(out, seg)
	}
	return out
}

type sandboxSegmentLookup func(rel string, hasRemaining bool) (isSymlink bool, target string, err error)

func resolveSandboxSegments(start string, allowRoot bool, wrapErr func(error) error, lookup sandboxSegmentLookup) (string, error) {
	if start == "" || start == "." {
		return "", wrapErr(fmt.Errorf("%w: invalid relative path %q", ErrPathTraversal, start))
	}
	curParts := make([]string, 0, 8)
	pending := splitSandboxSlashSegments(start)
	hops := 0

	for len(pending) > 0 {
		seg := pending[0]
		pending = pending[1:]
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(curParts) == 0 {
				return "", wrapErr(fmt.Errorf("%w: path %q escapes sandbox root", ErrPathTraversal, start))
			}
			curParts = curParts[:len(curParts)-1]
			continue
		}

		nextRel := seg
		if len(curParts) > 0 {
			nextRel = strings.Join(curParts, "/") + "/" + seg
		}
		isLink, target, err := lookup(nextRel, len(pending) > 0)
		if err != nil {
			return "", err
		}
		if isLink {
			hops++
			if hops > maxSymlinkHops {
				return "", wrapErr(fmt.Errorf("%w: symlink resolution exceeded %d hops for %q", ErrPathTraversal, maxSymlinkHops, start))
			}
			if err := validateSandboxLinkTargetSyntax(nextRel, target); err != nil {
				return "", wrapErr(fmt.Errorf("%w: %v", ErrPathTraversal, err))
			}
			targetSegs := splitSandboxSlashSegments(target)
			if len(targetSegs) > 0 {
				nextPending := make([]string, 0, len(targetSegs)+len(pending))
				nextPending = append(nextPending, targetSegs...)
				nextPending = append(nextPending, pending...)
				pending = nextPending
			}
			continue
		}
		curParts = append(curParts, seg)
	}

	if len(curParts) == 0 {
		if allowRoot {
			return ".", nil
		}
		return "", wrapErr(fmt.Errorf("%w: path %q resolves to workspace root", ErrPathTraversal, start))
	}
	return strings.Join(curParts, "/"), nil
}

func resolveSandboxSymlinkMap(start string, symlinks map[string]string) (string, error) {
	wrap := func(err error) error {
		return fmt.Errorf("%w: %w", ErrSandboxBundleInvalid, err)
	}
	return resolveSandboxSegments(start, true, wrap, func(rel string, _ bool) (bool, string, error) {
		target, isLink := symlinks[rel]
		return isLink, target, nil
	})
}

func ensureSandboxEntryAncestors(rootDir, relPath string, seenKinds map[string]byte) error {
	dir := path.Dir(relPath)
	if dir == "." || dir == "" {
		return nil
	}
	curRel := ""
	curAbs := rootDir
	for _, seg := range strings.Split(dir, "/") {
		if curRel == "" {
			curRel = seg
		} else {
			curRel = curRel + "/" + seg
		}
		if kind, ok := seenKinds[curRel]; ok {
			if kind == tar.TypeSymlink {
				return fmt.Errorf("%w: parent component %q is a symlink", ErrSandboxBundleInvalid, seg)
			}
			if kind != tar.TypeDir {
				return fmt.Errorf("%w: parent component %q is not a directory", ErrSandboxBundleInvalid, seg)
			}
		}
		curAbs = filepath.Join(curAbs, seg)
		info, err := os.Lstat(curAbs)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("%w: lstat ancestor %q: %v", ErrSandboxBundleInvalid, curAbs, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: parent component %q is a symlink", ErrSandboxBundleInvalid, seg)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: parent component %q is not a directory", ErrSandboxBundleInvalid, seg)
		}
	}
	return nil
}

func createSandboxParentDirs(rootDir, relPath string, seenKinds map[string]byte) error {
	dir := path.Dir(relPath)
	if dir == "." || dir == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Join(rootDir, filepath.FromSlash(dir)), 0o755); err != nil {
		return fmt.Errorf("%w: mkdir parent for %q: %v", ErrSandboxBundleInvalid, relPath, err)
	}
	curRel := ""
	for _, seg := range strings.Split(dir, "/") {
		if curRel == "" {
			curRel = seg
		} else {
			curRel = curRel + "/" + seg
		}
		if _, ok := seenKinds[curRel]; !ok {
			seenKinds[curRel] = tar.TypeDir
		}
	}
	return nil
}

func makeSandboxTreeWritable(root string) {
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if info, sErr := d.Info(); sErr == nil {
			if d.IsDir() {
				_ = os.Chmod(p, info.Mode().Perm()|0o700)
			} else {
				_ = os.Chmod(p, info.Mode().Perm()|0o200)
			}
		}
		return nil
	})
}
