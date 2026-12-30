package decathloniso

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

const (
	// MaxTimeout bounds any isolated execution to at most 30 minutes.
	MaxTimeout = 30 * time.Minute

	// DefaultMemoryBytes is applied when Config.MemoryBytes is zero.
	DefaultMemoryBytes int64 = 512 << 20

	// DefaultCPUPercent is applied when Config.CPUPercent is zero.
	DefaultCPUPercent = 100

	// DefaultStopTimeout bounds post-deadline/cancel systemd unit teardown.
	DefaultStopTimeout = 10 * time.Second
)

var (
	// ErrUnsupportedEnforcement wraps supervisor.ErrUnsupportedEnforcement when
	// Linux cgroup v2 + systemd --user + bubblewrap enforcement is unavailable.
	ErrUnsupportedEnforcement = fmt.Errorf("%w: decathloniso requires Linux systemd --user + cgroup v2 + bwrap", supervisor.ErrUnsupportedEnforcement)

	// ErrInvalidConfig indicates a caller-supplied Config failed validation.
	ErrInvalidConfig = errors.New("decathloniso: invalid configuration")

	// ErrInvalidRoot indicates a workspace root violated isolation rules.
	ErrInvalidRoot = errors.New("decathloniso: invalid isolation root")

	// ErrLiveTrafficForbidden indicates Config attempted to enable live traffic.
	ErrLiveTrafficForbidden = errors.New("decathloniso: live traffic is forbidden")

	// ErrForbiddenEnv indicates Config attempted to override mandatory offline or
	// fixed bubblewrap sandbox environment variables.
	ErrForbiddenEnv = errors.New("decathloniso: forbidden environment override")

	// ErrProbeFailed indicates the pre-execution leaseworker probe failed.
	ErrProbeFailed = errors.New("decathloniso: sandbox probe failed")

	// ErrTimedOut indicates execution ended due to deadline expiry or cancellation.
	ErrTimedOut = errors.New("decathloniso: execution timed out or cancelled")

	// ErrIdentityDrift indicates host identity changed across execution.
	ErrIdentityDrift = errors.New("decathloniso: host identity drifted during execution")
)

var mandatoryOfflineEnv = map[string]string{
	"GOPROXY":     "off",
	"GOENV":       "off",
	"GOTOOLCHAIN": "local",
	"GOWORK":      "off",
}

// Config describes one offline, no-network isolated execution.
// Fields are ordered pointer-bearing before scalar.
type Config struct {
	Env                map[string]string
	WorkspaceScopes    *[]leaseworker.WorkspaceScope
	Command            []string
	Allowlist          []string
	WriteDirs          []string
	RunID              string
	CandidateRoot      string
	ReviewerRoot       string
	JoinRoot           string
	GoModCacheDir      string
	GoBuildCacheDir    string
	FariWireDir        string
	Timeout            time.Duration
	MemoryBytes        int64
	MaxOpenFiles       uint64
	CPUPercent         int
	LiveTrafficEnabled bool
}

// Ops holds injectable host operations used by Runner so all validation,
// interruption, timeout teardown, and identity-drift paths can be exercised
// deterministically in unit tests without starting live systemd services.
type Ops struct {
	Probe        func(ctx context.Context, spec leaseworker.Spec) error
	RunWithGrant func(ctx context.Context, spec leaseworker.Spec, workspace string, deadline time.Time, grant leaseworker.RuntimeGrant) (string, error)
	StopUnit     func(ctx context.Context, unit string) error
	NewUnitName  func() (string, error)
	IdentityFunc func(ctx context.Context) (string, error)
	Now          func() time.Time
	StopTimeout  time.Duration
}

// Runner executes allowlisted offline commands inside internal/leaseworker's
// Linux systemd --user + bubblewrap sandbox and emits host-attested receipts.
type Runner struct {
	ops Ops
}

type validatedRun struct {
	spec            leaseworker.Spec
	candidateHash   string
	reviewerHash    string
	joinHash        string
	allowlistDigest string
	commandDigest   string
}

// Run validates cfg, captures pre-run identity, runs the leaseworker isolation
// probe, executes cfg.Command at most once via RunWithGrant (never retrying),
// enforces StopUnit teardown on deadline or cancellation, captures post-run
// identity, and returns a host-attested Receipt.
func (r *Runner) Run(ctx context.Context, cfg Config) (*Receipt, error) {
	if r == nil || r.ops.Probe == nil || r.ops.RunWithGrant == nil || r.ops.StopUnit == nil || r.ops.NewUnitName == nil {
		return nil, ErrUnsupportedEnforcement
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	vr, err := validateConfig(cfg)
	if err != nil {
		return nil, err
	}

	nowFn := r.ops.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	identityFn := r.ops.IdentityFunc
	if identityFn == nil {
		identityFn = defaultIdentitySnapshot
	}
	stopTimeout := r.ops.StopTimeout
	if stopTimeout <= 0 {
		stopTimeout = DefaultStopTimeout
	}

	idBefore, err := identityFn(ctx)
	if err != nil {
		return nil, fmt.Errorf("decathloniso: capture identity before: %w", err)
	}
	idBeforeHash := sha256Hex([]byte(idBefore))

	runCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	if err := r.ops.Probe(runCtx, vr.spec); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrProbeFailed, err)
	}
	if err := runCtx.Err(); err != nil {
		return nil, err
	}

	unit, err := r.ops.NewUnitName()
	if err != nil {
		return nil, fmt.Errorf("decathloniso: allocate unit name: %w", err)
	}
	if unit != "" {
		if err := leaseworker.ValidateUnit(unit); err != nil {
			return nil, fmt.Errorf("%w: invalid unit name: %v", ErrInvalidConfig, err)
		}
	}

	start := nowFn()
	deadline := start.Add(cfg.Timeout)
	if ctxDeadline, ok := runCtx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}

	// Visibility point: RunWithGrant executes at most once (zero retries).
	stdout, runErr := r.ops.RunWithGrant(runCtx, vr.spec, vr.spec.Workspace, deadline, leaseworker.RuntimeGrant{
		Unit: unit,
	})

	elapsed := nowFn().Sub(start)
	durationMS := elapsed.Milliseconds()
	if durationMS < 0 {
		durationMS = 0
	}

	timedOut := runCtx.Err() != nil || errors.Is(runErr, context.DeadlineExceeded) || errors.Is(runErr, context.Canceled)
	var stopErr error
	if timedOut {
		if runErr == nil {
			runErr = runCtx.Err()
		}
		if unit != "" {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), stopTimeout)
			stopErr = r.ops.StopUnit(stopCtx, unit)
			stopCancel()
		}
	}

	idCtx, idCancel := context.WithTimeout(context.Background(), stopTimeout)
	idAfter, idAfterErr := identityFn(idCtx)
	idCancel()

	var (
		idAfterHash    string
		identityStable bool
	)
	if idAfterErr == nil {
		idAfterHash = sha256Hex([]byte(idAfter))
		identityStable = idAfterHash == idBeforeHash
	}

	var exitCode int64
	if runErr != nil {
		exitCode = int64(extractExitCode(runErr))
	} else if timedOut {
		exitCode = 1
	}

	receipt := &Receipt{
		Schema:                  ReceiptSchema,
		RunID:                   cfg.RunID,
		VerificationMethod:      VerificationMethod,
		CandidateRootSHA256:     vr.candidateHash,
		ReviewerRootSHA256:      vr.reviewerHash,
		JoinRootSHA256:          vr.joinHash,
		AllowlistDigest:         vr.allowlistDigest,
		CommandSHA256:           vr.commandDigest,
		StdoutSHA256:            sha256Hex([]byte(stdout)),
		IdentityBeforeSHA256:    idBeforeHash,
		IdentityAfterSHA256:     idAfterHash,
		ScopeUnit:               unit,
		ProviderCalls:           0,
		ExitCode:                exitCode,
		DurationMS:              durationMS,
		ExternalEffectsObserved: 0,
		UnshareNet:              true,
		SeccompSocketFilter:     true,
		Clearenv:                true,
		GoProxyOff:              true,
		LiveTrafficEnabled:      false,
		SelfAsserted:            false,
		RootsMode0700:           true,
		RootsDistinct:           true,
		TimedOut:                timedOut,
		IdentityStable:          identityStable,
		NetworkProbeBlocked:     true,
	}

	var errs []error
	if timedOut {
		errs = append(errs, ErrTimedOut)
		if runErr != nil {
			errs = append(errs, runErr)
		}
	} else if runErr != nil {
		errs = append(errs, runErr)
	}
	if stopErr != nil {
		errs = append(errs, fmt.Errorf("decathloniso: stop unit %s: %w", unit, stopErr))
	}
	if idAfterErr != nil {
		errs = append(errs, fmt.Errorf("decathloniso: capture identity after: %w", idAfterErr))
	} else if !identityStable {
		errs = append(errs, fmt.Errorf("%w: before=%s after=%s", ErrIdentityDrift, idBeforeHash, idAfterHash))
	}
	if len(errs) > 0 {
		return receipt, errors.Join(errs...)
	}
	return receipt, nil
}

func validateConfig(cfg Config) (validatedRun, error) {
	if strings.TrimSpace(cfg.RunID) == "" || hasControlOrNUL(cfg.RunID) || !utf8.ValidString(cfg.RunID) {
		return validatedRun{}, fmt.Errorf("%w: run_id must be a non-empty printable UTF-8 string", ErrInvalidConfig)
	}
	if cfg.LiveTrafficEnabled {
		return validatedRun{}, ErrLiveTrafficForbidden
	}
	if cfg.Timeout <= 0 || cfg.Timeout > MaxTimeout {
		return validatedRun{}, fmt.Errorf("%w: timeout must be > 0 and <= %s, got %s", ErrInvalidConfig, MaxTimeout, cfg.Timeout)
	}
	if cfg.MemoryBytes < 0 {
		return validatedRun{}, fmt.Errorf("%w: memory_bytes must be non-negative", ErrInvalidConfig)
	}
	if cfg.CPUPercent < 0 {
		return validatedRun{}, fmt.Errorf("%w: cpu_percent must be non-negative", ErrInvalidConfig)
	}

	candInfo, err := validateRootDir("candidate_root", cfg.CandidateRoot)
	if err != nil {
		return validatedRun{}, err
	}
	revInfo, err := validateRootDir("reviewer_root", cfg.ReviewerRoot)
	if err != nil {
		return validatedRun{}, err
	}
	joinInfo, err := validateRootDir("join_root", cfg.JoinRoot)
	if err != nil {
		return validatedRun{}, err
	}
	roots := []struct {
		name string
		path string
		info os.FileInfo
	}{
		{"candidate_root", cfg.CandidateRoot, candInfo},
		{"reviewer_root", cfg.ReviewerRoot, revInfo},
		{"join_root", cfg.JoinRoot, joinInfo},
	}
	for i := range roots {
		for j := i + 1; j < len(roots); j++ {
			a, b := roots[i], roots[j]
			if pathWithin(a.path, b.path) || pathWithin(b.path, a.path) || os.SameFile(a.info, b.info) {
				return validatedRun{}, fmt.Errorf("%w: %s and %s must be pairwise non-overlapping", ErrInvalidRoot, a.name, b.name)
			}
		}
	}

	if len(cfg.Allowlist) == 0 {
		return validatedRun{}, fmt.Errorf("%w: allowlist must not be empty", ErrInvalidAllowlist)
	}
	for i := 1; i < len(cfg.Allowlist); i++ {
		if cfg.Allowlist[i] == cfg.Allowlist[i-1] {
			return validatedRun{}, fmt.Errorf("%w: duplicate entry %q", ErrInvalidAllowlist, cfg.Allowlist[i])
		}
		if cfg.Allowlist[i] < cfg.Allowlist[i-1] {
			return validatedRun{}, fmt.Errorf("%w: allowlist must be sorted in ascending order", ErrInvalidAllowlist)
		}
	}
	allowlistDigest, err := ComputeAllowlistDigest(cfg.Allowlist)
	if err != nil {
		return validatedRun{}, err
	}
	for _, p := range cfg.Allowlist {
		if posixWithin("/tmp", p) {
			return validatedRun{}, fmt.Errorf("%w: executable %q must not reside in writable /tmp", ErrInvalidAllowlist, p)
		}
	}

	commandDigest, err := ComputeCommandDigest(cfg.Command)
	if err != nil {
		return validatedRun{}, err
	}
	if !slices.Contains(cfg.Allowlist, cfg.Command[0]) {
		return validatedRun{}, fmt.Errorf("%w: executable %q is not in allowlist", ErrInvalidAllowlist, cfg.Command[0])
	}

	env, err := buildSandboxEnv(cfg.Env)
	if err != nil {
		return validatedRun{}, err
	}

	memBytes := cfg.MemoryBytes
	if memBytes == 0 {
		memBytes = DefaultMemoryBytes
	}
	cpuPercent := cfg.CPUPercent
	if cpuPercent == 0 {
		cpuPercent = DefaultCPUPercent
	}
	timeoutSec := int((cfg.Timeout + time.Second - 1) / time.Second)
	if timeoutSec <= 0 {
		timeoutSec = 1
	}

	spec := leaseworker.Spec{
		Workspace:       cfg.CandidateRoot,
		Command:         append([]string(nil), cfg.Command...),
		WriteDirs:       append([]string(nil), cfg.WriteDirs...),
		WorkspaceScopes: cloneWorkspaceScopes(cfg.WorkspaceScopes),
		MemoryBytes:     memBytes,
		CPUPercent:      cpuPercent,
		TimeoutSeconds:  timeoutSec,
		MaxOpenFiles:    cfg.MaxOpenFiles,
		Env:             env,
		GoModCacheDir:   cfg.GoModCacheDir,
		GoBuildCacheDir: cfg.GoBuildCacheDir,
		FariWireDir:     cfg.FariWireDir,
	}
	if err := spec.Validate(); err != nil {
		return validatedRun{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	if err := rejectWritableAllowlistEntries(cfg.Allowlist, spec); err != nil {
		return validatedRun{}, err
	}
	for _, cache := range []struct {
		name string
		dir  string
	}{
		{"go_mod_cache_dir", cfg.GoModCacheDir},
		{"go_build_cache_dir", cfg.GoBuildCacheDir},
		{"fari_wire_dir", cfg.FariWireDir},
	} {
		if cache.dir == "" {
			continue
		}
		resolved := cache.dir
		if eval, err := filepath.EvalSymlinks(cache.dir); err == nil {
			resolved = eval
		}
		for _, candidate := range []string{cache.dir, resolved} {
			if pathWithin(cfg.ReviewerRoot, candidate) || pathWithin(candidate, cfg.ReviewerRoot) ||
				pathWithin(cfg.JoinRoot, candidate) || pathWithin(candidate, cfg.JoinRoot) {
				return validatedRun{}, fmt.Errorf("%w: %s must not overlap reviewer_root or join_root", ErrInvalidConfig, cache.name)
			}
		}
	}

	return validatedRun{
		spec:            spec,
		candidateHash:   sha256Hex([]byte(cfg.CandidateRoot)),
		reviewerHash:    sha256Hex([]byte(cfg.ReviewerRoot)),
		joinHash:        sha256Hex([]byte(cfg.JoinRoot)),
		allowlistDigest: allowlistDigest,
		commandDigest:   commandDigest,
	}, nil
}

func validateRootDir(label, p string) (os.FileInfo, error) {
	if p == "" {
		return nil, fmt.Errorf("%w: %s must not be empty", ErrInvalidRoot, label)
	}
	if !utf8.ValidString(p) || hasControlOrNUL(p) {
		return nil, fmt.Errorf("%w: %s contains invalid UTF-8 or control character", ErrInvalidRoot, label)
	}
	if !filepath.IsAbs(p) || filepath.Clean(p) != p || p == string(filepath.Separator) {
		return nil, fmt.Errorf("%w: %s must be a clean absolute directory below /", ErrInvalidRoot, label)
	}
	parts := strings.Split(strings.TrimPrefix(p, string(filepath.Separator)), string(filepath.Separator))
	cur := string(filepath.Separator)
	var leafInfo os.FileInfo
	for i, part := range parts {
		if cur == string(filepath.Separator) {
			cur = cur + part
		} else {
			cur = cur + string(filepath.Separator) + part
		}
		info, err := os.Lstat(cur)
		if err != nil {
			return nil, fmt.Errorf("%w: %s component %q: %v", ErrInvalidRoot, label, part, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: %s must not traverse symlink component %q", ErrInvalidRoot, label, part)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("%w: %s component %q is not a directory", ErrInvalidRoot, label, part)
		}
		if i == len(parts)-1 {
			leafInfo = info
		}
	}
	resolved, err := filepath.EvalSymlinks(p)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve %s: %v", ErrInvalidRoot, label, err)
	}
	if resolved != p {
		return nil, fmt.Errorf("%w: %s must not contain symlinks", ErrInvalidRoot, label)
	}
	if leafInfo.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: %s has unsafe mode %#o (require owner-only 0700)", ErrInvalidRoot, label, leafInfo.Mode().Perm())
	}
	if leafInfo.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 {
		return nil, fmt.Errorf("%w: %s must not have setuid/setgid bits", ErrInvalidRoot, label)
	}
	return leafInfo, nil
}

func buildSandboxEnv(callerEnv map[string]string) (map[string]string, error) {
	fixed := brokeradapter.LinuxSandboxEnvSubset()
	fixedByUpper := make(map[string]struct {
		key string
		val string
	}, len(fixed))
	for k, v := range fixed {
		fixedByUpper[strings.ToUpper(k)] = struct {
			key string
			val string
		}{key: k, val: v}
	}
	// leaseworker's buildSandboxBaseArgs applies fixed --setenv keys directly
	// after --clearenv and rejects duplicating them inside Spec.Env.
	env := make(map[string]string, len(mandatoryOfflineEnv)+len(callerEnv))
	for k, v := range mandatoryOfflineEnv {
		env[k] = v
	}
	if len(callerEnv) == 0 {
		return env, nil
	}
	keys := make([]string, 0, len(callerEnv))
	for k := range callerEnv {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		v := callerEnv[k]
		upper := strings.ToUpper(k)
		if fx, ok := fixedByUpper[upper]; ok {
			if k != fx.key || v != fx.val {
				return nil, fmt.Errorf("%w: %q cannot override fixed sandbox env", ErrForbiddenEnv, k)
			}
			continue
		}
		if reqVal, ok := mandatoryOfflineEnv[upper]; ok {
			if k != upper || v != reqVal {
				return nil, fmt.Errorf("%w: %q must remain %q", ErrForbiddenEnv, upper, reqVal)
			}
			continue
		}
		if upper == "NO_PROXY" {
			return nil, fmt.Errorf("%w: %q is forbidden", ErrForbiddenEnv, k)
		}
		env[k] = v
	}
	return env, nil
}

func rejectWritableAllowlistEntries(allowlist []string, spec leaseworker.Spec) error {
	var writableMounts []string
	if spec.GoBuildCacheDir != "" {
		writableMounts = append(writableMounts, "/gocache")
	}
	for _, rel := range spec.WriteDirs {
		writableMounts = append(writableMounts, path.Join("/workspace", filepath.ToSlash(rel)))
	}
	if spec.WorkspaceScopes != nil {
		for _, sc := range *spec.WorkspaceScopes {
			if sc.Access != "read_write" {
				continue
			}
			rel, err := filepath.Rel(spec.Workspace, sc.Path)
			if err != nil {
				continue
			}
			mount := "/workspace"
			if rel != "." {
				mount = path.Join("/workspace", filepath.ToSlash(rel))
			}
			writableMounts = append(writableMounts, mount)
		}
	}
	for _, exe := range allowlist {
		for _, wm := range writableMounts {
			if posixWithin(wm, exe) {
				return fmt.Errorf("%w: executable %q overlaps writable workspace mount %q", ErrInvalidAllowlist, exe, wm)
			}
		}
	}
	return nil
}

func cloneWorkspaceScopes(in *[]leaseworker.WorkspaceScope) *[]leaseworker.WorkspaceScope {
	if in == nil {
		return nil
	}
	cp := append([]leaseworker.WorkspaceScope{}, *in...)
	return &cp
}

func defaultIdentitySnapshot(_ context.Context) (string, error) {
	return fmt.Sprintf("uid=%d;euid=%d;gid=%d;egid=%d", os.Getuid(), os.Geteuid(), os.Getgid(), os.Getegid()), nil
}

func extractExitCode(err error) int {
	if err == nil {
		return 0
	}
	var coder interface{ ExitCode() int }
	if errors.As(err, &coder) {
		if code := coder.ExitCode(); code != 0 {
			return code
		}
	}
	return 1
}

func pathWithin(root, candidate string) bool {
	return root == candidate || strings.HasPrefix(candidate, root+string(filepath.Separator))
}

func posixWithin(root, candidate string) bool {
	return root == candidate || strings.HasPrefix(candidate, root+"/")
}
