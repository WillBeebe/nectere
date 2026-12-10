package comlinkbridge

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/worktree"
)

const (
	CodeSyncModeNone      = "none"
	CodeSyncModeGitBundle = "git_bundle"
	CodeSyncModeGitRef    = "git_ref"

	CodeSyncDirectionIn  = "in"
	CodeSyncDirectionOut = "out"

	EnvComlinkGitRemote          = "NECTERE_COMLINK_GIT_REMOTE"
	EnvComlinkGitRefThresholdKB  = "NECTERE_COMLINK_GIT_REF_THRESHOLD_KB"
	DefaultGitRefThresholdKB     = 256
	EnvComlinkMaxRepoTips        = "NECTERE_COMLINK_MAX_REPO_TIPS"
	MaxRepoSyncTips              = 16
	EnvComlinkDefaultGitDir      = "NECTERE_COMLINK_DEFAULT_GIT_DIR"
	EnvComlinkRepoRoots          = "NECTERE_COMLINK_REPO_ROOTS"
	maxProbeWorkspaceURIs        = 8
	maxRepoSearchRoots           = 16
	maxRepoSearchEntries         = 64
)

// RepoSearchRootsFromEnv returns deduplicated existing directory roots searched
// for fingerprint-matched local git clones during cross-host repo_sync_probe
// and inbound task resolution. Honors NECTERE_COMLINK_REPO_ROOTS (OS path-list
// separated); when unset, defaults to existing ~/repos, ~/src, and ~/code dirs.
func RepoSearchRootsFromEnv() []string {
	var rawRoots []string
	if env := strings.TrimSpace(os.Getenv(EnvComlinkRepoRoots)); env != "" {
		rawRoots = filepath.SplitList(env)
	} else if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		rawRoots = []string{
			filepath.Join(home, "repos"),
			filepath.Join(home, "src"),
			filepath.Join(home, "code"),
		}
	}
	seen := make(map[string]struct{}, len(rawRoots))
	out := make([]string, 0, len(rawRoots))
	for _, r := range rawRoots {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		abs, err := filepath.Abs(r)
		if err != nil {
			continue
		}
		abs = filepath.Clean(abs)
		if _, dup := seen[abs]; dup {
			continue
		}
		st, err := os.Stat(abs)
		if err != nil || !st.IsDir() {
			continue
		}
		seen[abs] = struct{}{}
		out = append(out, abs)
		if len(out) >= maxRepoSearchRoots {
			break
		}
	}
	return out
}

func safeURIPathBasename(rawURI string) string {
	p := workspaceURIToLocalPath(rawURI)
	if p == "" {
		return ""
	}
	base := filepath.Base(filepath.Clean(p))
	if base == "" || base == "." || base == ".." || strings.ContainsAny(base, "/\\\x00") {
		return ""
	}
	return base
}

func resolveRepoByFingerprintInSearchRoots(ctx context.Context, wantFP string, wsURIs, roots []string) string {
	wantFP = strings.TrimSpace(wantFP)
	if wantFP == "" || len(roots) == 0 {
		return ""
	}
	checked := make(map[string]struct{}, 16)
	checkCandidate := func(cand string) string {
		cand = filepath.Clean(cand)
		if _, dup := checked[cand]; dup {
			return ""
		}
		checked[cand] = struct{}{}
		if _, err := os.Stat(filepath.Join(cand, ".git")); err != nil {
			return ""
		}
		if dir, fp := resolveLocalGitRepoDir(ctx, cand); dir != "" && fp == wantFP {
			return dir
		}
		return ""
	}
	// Pass 1: check exact repo basenames derived from workspace URI hints (cross-user portability).
	limit := len(wsURIs)
	if limit > maxProbeWorkspaceURIs {
		limit = maxProbeWorkspaceURIs
	}
	for i := 0; i < limit; i++ {
		base := safeURIPathBasename(wsURIs[i])
		if base == "" {
			continue
		}
		for _, root := range roots {
			if dir := checkCandidate(filepath.Join(root, base)); dir != "" {
				return dir
			}
		}
	}
	// Pass 2: bounded 1-level scan across search roots for renamed clones sharing root-commit fingerprint.
	scanned := 0
	for _, root := range roots {
		if ctx != nil && ctx.Err() != nil {
			return ""
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() && e.Type()&os.ModeSymlink == 0 {
				continue
			}
			name := e.Name()
			if name == "" || strings.HasPrefix(name, ".") {
				continue
			}
			cand := filepath.Join(root, name)
			if _, dup := checked[cand]; dup {
				continue
			}
			if _, err := os.Stat(filepath.Join(cand, ".git")); err != nil {
				continue
			}
			scanned++
			if dir := checkCandidate(cand); dir != "" {
				return dir
			}
			if scanned >= maxRepoSearchEntries {
				return ""
			}
		}
	}
	return ""
}

// GitRefThresholdBytesFromEnv returns the incremental git_bundle byte size above which
// PrepareCodeSync automatically promotes sync to CodeSyncModeGitRef when both peers
// advertise git_ref support (NECTERE_COMLINK_GIT_REF_THRESHOLD_KB, default 256 KiB).
func GitRefThresholdBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkGitRefThresholdKB))
	if raw == "" {
		return DefaultGitRefThresholdKB * 1024
	}
	kb, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || kb < 1 {
		return DefaultGitRefThresholdKB * 1024
	}
	return kb * 1024
}

// MaxRepoSyncTipsFromEnv returns the max commit tips exchanged during on-demand
// repo_sync_probe / repo_sync_heads negotiation (NECTERE_COMLINK_MAX_REPO_TIPS,
// default 16, clamped to [16, 128]).
func MaxRepoSyncTipsFromEnv() int {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkMaxRepoTips))
	if raw == "" {
		return MaxRepoSyncTips
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return MaxRepoSyncTips
	}
	if n < MaxRepoSyncTips {
		return MaxRepoSyncTips
	}
	if n > 128 {
		return 128
	}
	return n
}

var (
	// ErrBundleTooLarge is returned when an incremental git bundle exceeds
	// NECTERE_COMLINK_MAX_TRANSFER_MB and opt-in git_ref fallback is not enabled on both hosts.
	ErrBundleTooLarge = errors.New("comlinkbridge: git bundle exceeds NECTERE_COMLINK_MAX_TRANSFER_MB")
	// ErrNoCommonGitBase is returned when no common ancestor exists between peers
	// and opt-in git_ref fallback is not enabled on both hosts.
	ErrNoCommonGitBase = errors.New("comlinkbridge: no common git base commit between peers")
	// ErrDirtyWorktree is returned when the sender worktree has uncommitted or untracked
	// changes and autoCheckpoint was not explicitly requested.
	ErrDirtyWorktree = errors.New("comlinkbridge: git worktree has uncommitted or untracked changes")
	// ErrInvalidGitSpec is returned on invalid SHA, ref name, remote name, or branch name.
	ErrInvalidGitSpec = errors.New("comlinkbridge: invalid git sync specification")
	// ErrGitRefRemoteDisabled is returned when git_ref mode is requested without
	// explicit NECTERE_COMLINK_GIT_REMOTE opt-in on both peers.
	ErrGitRefRemoteDisabled = errors.New("comlinkbridge: git_ref requires NECTERE_COMLINK_GIT_REMOTE on both peers")

	gitSHARegex      = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
	gitRefNameRegex  = regexp.MustCompile(`^refs/nectere/[a-zA-Z0-9_-]{1,64}/[a-zA-Z0-9_-]{1,64}/g[0-9]{1,6}/(in|out)$`)
	gitRemoteRegex   = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)
	gitSegmentRegex  = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	gitBranchRegex   = regexp.MustCompile(`^[a-zA-Z0-9._/-]{1,128}$`)
	gitBundleRefSafe = regexp.MustCompile(`^(HEAD|refs/(nectere/tmp/[a-zA-Z0-9._-]+|heads/[a-zA-Z0-9._/-]+))$`)

	// hardenedGitFlags reuses worktree.UntrustedGitFlags and is prepended to EVERY
	// git subprocess invocation to neutralize repository-controlled hooks, fsmonitor,
	// symlinks, ext:: protocol, submodules, and LFS filters.
	hardenedGitFlags = worktree.UntrustedGitFlags

	gitCommonDirLocksMu sync.Mutex
	gitCommonDirLocks   = make(map[string]*sync.Mutex)

	// testGitArgObserver is an optional test-only observer for verifying RCE flags on every git call.
	testGitArgObserverMu sync.RWMutex
	testGitArgObserver   func(args []string)
)

// CodeSyncSpec describes the hybrid Option E2 code-sync handoff carried on v2 Comlink frames.
type CodeSyncSpec struct {
	Mode            string `json:"mode"` // "none" | "git_bundle" | "git_ref"
	RepoFingerprint string `json:"repo_fingerprint,omitempty"`
	BaseSHA         string `json:"base_sha,omitempty"`
	CommitSHA       string `json:"commit_sha,omitempty"`
	RefName         string `json:"ref_name,omitempty"`
	TransferID      string `json:"transfer_id,omitempty"`
}

// PrepareCodeSyncRequest configures sender-side code-sync packaging (dispatch or return).
type PrepareCodeSyncRequest struct {
	Mode                     string // "none" | "git_bundle" (default) | "git_ref"
	RepoDir                  string
	SwarmID                  string
	TaskName                 string
	Generation               int
	Direction                string // "in" (dispatch) | "out" (return)
	PeerTips                 []string
	ScopedPaths              []string // optional: check/snapshot only these repo-relative paths without mutating HEAD or .git/index
	AutoCheckpoint           bool
	CheckpointMessage        string
	MaxBundleBytes           int64  // defaults to MaxTransferBytesFromEnv()
	LocalGitRemote           string // defaults to os.Getenv(NECTERE_COMLINK_GIT_REMOTE)
	PeerSupportsGitRefRemote bool
	DisableGitRefFallback    bool // if true, never fall back to git_ref even when both hosts support it
}

// PreparedCodeSync holds the wire CodeSyncSpec plus optional git bundle payload bytes.
type PreparedCodeSync struct {
	Spec        CodeSyncSpec
	BundleBytes []byte // nil on mode="none", mode="git_ref", or zero-commit fast-path
}

// ApplyCodeSyncRequest configures receiver-side verification and checkout of a CodeSyncSpec.
type ApplyCodeSyncRequest struct {
	RepoDir        string
	SwarmID        string
	TaskName       string
	Generation     int
	Spec           CodeSyncSpec
	BundleBytes    []byte
	TargetBranch   string // optional: checkout -B <TargetBranch> at verified CommitSHA
	MaxBundleBytes int64  // defaults to MaxTransferBytesFromEnv()
	LocalGitRemote string // defaults to os.Getenv(NECTERE_COMLINK_GIT_REMOTE)
}

// ValidateGitSHA validates a lowercase hex SHA-1 (40 chars) or SHA-256 (64 chars) object ID.
func ValidateGitSHA(sha string) error {
	if !gitSHARegex.MatchString(sha) {
		return fmt.Errorf("%w: invalid git SHA %q", ErrInvalidGitSpec, sha)
	}
	return nil
}

// ValidateGitRefName validates a disjoint generation-scoped Nectere code-sync ref:
// refs/nectere/<swarmID>/<taskName>/g<gen>/(in|out).
func ValidateGitRefName(ref string) error {
	if !gitRefNameRegex.MatchString(ref) {
		return fmt.Errorf("%w: invalid disjoint git ref %q", ErrInvalidGitSpec, ref)
	}
	return nil
}

// ValidateGitRemoteName validates NECTERE_COMLINK_GIT_REMOTE as a bare configured
// remote name (never a raw URL, path, option flag, or ext:: transport).
func ValidateGitRemoteName(remote string) error {
	if !gitRemoteRegex.MatchString(remote) || strings.HasPrefix(remote, "-") || strings.Contains(remote, "..") {
		return fmt.Errorf("%w: invalid git remote name %q", ErrInvalidGitSpec, remote)
	}
	return nil
}

// ValidateGitBranchName validates a safe target branch name for git checkout -B.
func ValidateGitBranchName(branch string) error {
	if !gitBranchRegex.MatchString(branch) ||
		strings.HasPrefix(branch, "-") ||
		strings.HasPrefix(branch, "/") ||
		strings.HasSuffix(branch, "/") ||
		strings.HasSuffix(branch, ".lock") ||
		strings.Contains(branch, "..") ||
		strings.Contains(branch, "//") ||
		strings.Contains(branch, "@{") {
		return fmt.Errorf("%w: invalid git branch name %q", ErrInvalidGitSpec, branch)
	}
	return nil
}

func validateGitRefComponents(swarmID, taskName string, generation int) error {
	if !gitSegmentRegex.MatchString(swarmID) {
		return fmt.Errorf("%w: invalid swarm_id %q for git ref", ErrInvalidGitSpec, swarmID)
	}
	if !gitSegmentRegex.MatchString(taskName) {
		return fmt.Errorf("%w: invalid task_name %q for git ref", ErrInvalidGitSpec, taskName)
	}
	if generation < 0 || generation > 999999 {
		return fmt.Errorf("%w: invalid generation %d for git ref", ErrInvalidGitSpec, generation)
	}
	return nil
}

// BuildDisjointRefName constructs and validates refs/nectere/<swarmID>/<taskName>/g<gen>/(in|out).
func BuildDisjointRefName(swarmID, taskName string, generation int, direction string) (string, error) {
	if err := validateGitRefComponents(swarmID, taskName, generation); err != nil {
		return "", err
	}
	if direction != CodeSyncDirectionIn && direction != CodeSyncDirectionOut {
		return "", fmt.Errorf("%w: invalid code-sync direction %q (want in or out)", ErrInvalidGitSpec, direction)
	}
	ref := fmt.Sprintf("refs/nectere/%s/%s/g%d/%s", swarmID, taskName, generation, direction)
	if err := ValidateGitRefName(ref); err != nil {
		return "", err
	}
	return ref, nil
}

func buildIsolatedBundleFetchRef(swarmID, taskName string, generation int) (string, error) {
	if err := validateGitRefComponents(swarmID, taskName, generation); err != nil {
		return "", err
	}
	return fmt.Sprintf("refs/nectere/in/%s/%s/g%d", swarmID, taskName, generation), nil
}

// HardenedGitArgs prepends all RCE-hardening -c flags (worktree.UntrustedGitFlags)
// to a git subcommand invocation.
func HardenedGitArgs(args ...string) []string {
	out := make([]string, 0, len(worktree.UntrustedGitFlags)+len(args))
	out = append(out, worktree.UntrustedGitFlags...)
	out = append(out, args...)
	return out
}

func runHardenedGit(ctx context.Context, repoDir string, args ...string) (string, error) {
	fullArgs := HardenedGitArgs(args...)
	testGitArgObserverMu.RLock()
	obs := testGitArgObserver
	testGitArgObserverMu.RUnlock()
	if obs != nil {
		cp := append([]string(nil), fullArgs...)
		obs(cp)
	}

	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Dir = repoDir
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), []string{"GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1"})
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		return "", fmt.Errorf("git %s: %w (%s)", args[0], err, msg)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func resolveGitCommonDir(ctx context.Context, repoDir string) (string, error) {
	out, err := runHardenedGit(ctx, repoDir, "rev-parse", "--path-format=absolute", "--git-common-dir", "--")
	if err != nil {
		return "", err
	}
	// rev-parse with trailing "--" emits "--" on a second line; take the first line.
	lines := strings.Split(out, "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) == "" {
		return "", fmt.Errorf("resolve git common dir: empty output")
	}
	return filepath.Clean(strings.TrimSpace(lines[0])), nil
}

func lockGitCommonDir(ctx context.Context, repoDir string) (func(), error) {
	commonDir, err := resolveGitCommonDir(ctx, repoDir)
	if err != nil {
		return nil, err
	}
	gitCommonDirLocksMu.Lock()
	mu := gitCommonDirLocks[commonDir]
	if mu == nil {
		mu = &sync.Mutex{}
		gitCommonDirLocks[commonDir] = mu
	}
	gitCommonDirLocksMu.Unlock()

	mu.Lock()
	return mu.Unlock, nil
}

// ValidateConfiguredGitRemote verifies remote matches ^[a-zA-Z0-9._-]+$, exists as a
// configured remote in repoDir, and does not use the forbidden ext:: transport.
func ValidateConfiguredGitRemote(ctx context.Context, repoDir, remote string) error {
	if err := ValidateGitRemoteName(remote); err != nil {
		return err
	}
	remoteURL, err := runHardenedGit(ctx, repoDir, "remote", "get-url", "--", remote)
	if err != nil {
		return fmt.Errorf("%w: remote %q is not configured: %v", ErrInvalidGitSpec, remote, err)
	}
	lower := strings.ToLower(strings.TrimSpace(remoteURL))
	if lower == "" || strings.HasPrefix(lower, "ext::") || strings.Contains(lower, "ext::") {
		return fmt.Errorf("%w: remote %q has forbidden URL scheme", ErrInvalidGitSpec, remote)
	}
	return nil
}

// ComputeRepoFingerprint computes a stable SHA-256 fingerprint from the repository's
// root commits by delegating to worktree.RepoIdentity so local and Comlink peers
// compute identical "nectere-repo-fp/v1:" fingerprints.
func ComputeRepoFingerprint(ctx context.Context, repoDir string) (string, error) {
	_, _, _, _, fp, err := worktree.RepoIdentity(ctx, repoDir)
	if err != nil {
		return "", err
	}
	return fp, nil
}

// RepoTips returns the repo fingerprint and up to maxTips (capped at <= 16) recent commit SHAs
// for on-demand repo_sync_probe / repo_sync_heads negotiation (never stuffed into heartbeats).
func RepoTips(ctx context.Context, repoDir string, maxTips int) (string, []string, error) {
	capTips := MaxRepoSyncTipsFromEnv()
	if maxTips <= 0 || maxTips > capTips {
		maxTips = capTips
	}
	fp, err := ComputeRepoFingerprint(ctx, repoDir)
	if err != nil {
		return "", nil, err
	}
	out, err := runHardenedGit(ctx, repoDir, "rev-list", fmt.Sprintf("--max-count=%d", maxTips), "HEAD", "--")
	if err != nil {
		return "", nil, err
	}
	seen := make(map[string]struct{}, maxTips)
	tips := make([]string, 0, maxTips)
	for _, line := range strings.Split(out, "\n") {
		sha := strings.TrimSpace(line)
		if sha == "" || ValidateGitSHA(sha) != nil {
			continue
		}
		if _, dup := seen[sha]; dup {
			continue
		}
		seen[sha] = struct{}{}
		tips = append(tips, sha)
		if len(tips) >= maxTips {
			break
		}
	}
	return fp, tips, nil
}

// IsWorktreeDirty reports whether repoDir has staged, unstaged, or untracked changes.
func IsWorktreeDirty(ctx context.Context, repoDir string) (bool, error) {
	out, err := runHardenedGit(ctx, repoDir, "status", "--porcelain", "--")
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(out) != "", nil
}

func resolveCommitSHA(ctx context.Context, repoDir, rev string) (string, error) {
	out, err := runHardenedGit(ctx, repoDir, "rev-parse", "--verify", "--end-of-options", rev+"^{commit}", "--")
	if err != nil {
		return "", err
	}
	lines := strings.Split(out, "\n")
	if len(lines) == 0 {
		return "", fmt.Errorf("%w: empty commit resolution for %q", ErrInvalidGitSpec, rev)
	}
	sha := strings.TrimSpace(lines[0])
	if err := ValidateGitSHA(sha); err != nil {
		return "", err
	}
	return sha, nil
}

// FindCommonBase finds the newest common ancestor between local HEAD and up to 16 peerTips.
// Returns ErrNoCommonGitBase if none of peerTips share history with HEAD.
func FindCommonBase(ctx context.Context, repoDir string, peerTips []string) (string, error) {
	if len(peerTips) == 0 {
		return "", ErrNoCommonGitBase
	}
	limit := len(peerTips)
	if capTips := MaxRepoSyncTipsFromEnv(); limit > capTips {
		limit = capTips
	}
	for i := 0; i < limit; i++ {
		tip := strings.TrimSpace(peerTips[i])
		if err := ValidateGitSHA(tip); err != nil {
			return "", err
		}
		if _, err := resolveCommitSHA(ctx, repoDir, tip); err != nil {
			continue
		}
		base, err := runHardenedGit(ctx, repoDir, "merge-base", "--", "HEAD", tip)
		if err != nil {
			continue
		}
		base = strings.TrimSpace(base)
		if ValidateGitSHA(base) == nil {
			return base, nil
		}
	}
	return "", ErrNoCommonGitBase
}

// PrepareCodeSync executes sender-side hybrid Option E2 code synchronization:
//   - "none": no-op.
//   - "git_bundle" (default): checks dirty tree (fail closed unless AutoCheckpoint),
//     uses zero-commit fast-path when commonBase == CommitSHA (TransferID=""),
//     materializes temporary ref refs/nectere/tmp/<id> (handling detached HEAD),
//     packs incremental <commonBase>..refs/nectere/tmp/<id>, enforces MaxBundleBytes,
//     and falls back to "git_ref" ONLY when BOTH hosts explicitly configured NECTERE_COMLINK_GIT_REMOTE.
//   - "git_ref": explicit opt-in push to disjoint leaf ref refs/nectere/<swarm>/<task>/g<gen>/(in|out).
func PrepareCodeSync(ctx context.Context, req PrepareCodeSyncRequest) (*PreparedCodeSync, error) {
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = CodeSyncModeGitBundle
	}
	switch mode {
	case CodeSyncModeNone:
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{Mode: CodeSyncModeNone},
		}, nil
	case CodeSyncModeGitBundle, CodeSyncModeGitRef:
	default:
		return nil, fmt.Errorf("%w: unsupported code sync mode %q", ErrInvalidGitSpec, mode)
	}

	if strings.TrimSpace(req.RepoDir) == "" {
		return nil, fmt.Errorf("%w: repo_dir is required", ErrInvalidGitSpec)
	}
	if req.Direction == "" {
		req.Direction = CodeSyncDirectionIn
	}
	if err := validateGitRefComponents(req.SwarmID, req.TaskName, req.Generation); err != nil {
		return nil, err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	localRemote := strings.TrimSpace(req.LocalGitRemote)
	if localRemote == "" {
		localRemote = strings.TrimSpace(os.Getenv(EnvComlinkGitRemote))
	}

	unlock, err := lockGitCommonDir(ctx, req.RepoDir)
	if err != nil {
		return nil, err
	}
	defer unlock()

	var headSHA string
	if len(req.ScopedPaths) > 0 {
		cleanScoped, sErr := sanitizeSyncScopedPaths(req.ScopedPaths)
		if sErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidGitSpec, sErr)
		}
		dirtyPaths, hasUnmerged, dErr := worktree.DirtyPaths(ctx, req.RepoDir)
		if dErr != nil {
			return nil, dErr
		}
		if hasUnmerged {
			return nil, fmt.Errorf("%w: repository has unmerged index entries or in-progress git operation", ErrDirtyWorktree)
		}
		matchedDirty := filterDirtyByScopedPaths(dirtyPaths, cleanScoped)
		if len(matchedDirty) > 0 {
			if !req.AutoCheckpoint {
				return nil, fmt.Errorf("%w: scoped paths dirty: %s", ErrDirtyWorktree, strings.Join(matchedDirty, ", "))
			}
			msg := strings.TrimSpace(req.CheckpointMessage)
			if msg == "" {
				msg = fmt.Sprintf("nectere: auto-checkpoint %s/%s/g%d", req.SwarmID, req.TaskName, req.Generation)
			}
			snapSHA, _, snapErr := worktree.BuildScopedSnapshotCommit(ctx, req.RepoDir, "HEAD", cleanScoped, msg, worktree.UntrustedGitFlags)
			if snapErr != nil {
				return nil, fmt.Errorf("auto-checkpoint scoped snapshot: %w", snapErr)
			}
			headSHA = snapSHA
		} else {
			headSHA, err = resolveCommitSHA(ctx, req.RepoDir, "HEAD")
			if err != nil {
				return nil, err
			}
		}
	} else {
		// Fail closed on dirty working tree unless caller explicitly opted into auto-checkpoint.
		dirty, err := IsWorktreeDirty(ctx, req.RepoDir)
		if err != nil {
			return nil, err
		}
		if dirty {
			if !req.AutoCheckpoint {
				return nil, ErrDirtyWorktree
			}
			msg := strings.TrimSpace(req.CheckpointMessage)
			if msg == "" {
				msg = fmt.Sprintf("nectere: auto-checkpoint %s/%s/g%d", req.SwarmID, req.TaskName, req.Generation)
			}
			if _, err := runHardenedGit(ctx, req.RepoDir, "add", "-A", "--", "."); err != nil {
				return nil, fmt.Errorf("auto-checkpoint stage: %w", err)
			}
			if _, err := runHardenedGit(ctx, req.RepoDir, "commit", "--no-verify", "-m", msg, "--"); err != nil {
				return nil, fmt.Errorf("auto-checkpoint commit: %w", err)
			}
		}
		headSHA, err = resolveCommitSHA(ctx, req.RepoDir, "HEAD")
		if err != nil {
			return nil, err
		}
	}
	fp, err := ComputeRepoFingerprint(ctx, req.RepoDir)
	if err != nil {
		return nil, err
	}

	canUseGitRef := localRemote != "" && req.PeerSupportsGitRefRemote

	if mode == CodeSyncModeGitRef {
		if !canUseGitRef {
			return nil, ErrGitRefRemoteDisabled
		}
		commonBase, _ := FindCommonBase(ctx, req.RepoDir, req.PeerTips)
		return pushDisjointGitRefLocked(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, commonBase, headSHA)
	}

	// Default mode: "git_bundle"
	commonBase, baseErr := FindCommonBase(ctx, req.RepoDir, req.PeerTips)
	if baseErr != nil {
		if errors.Is(baseErr, ErrNoCommonGitBase) && !req.DisableGitRefFallback && canUseGitRef {
			return pushDisjointGitRefLocked(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, "", headSHA)
		}
		return nil, baseErr
	}

	// Zero-commit fast-path: skip git bundle create (which exits 128 on empty ranges)
	// and return TransferID="" so receiver branches directly at verified CommitSHA.
	if commonBase == headSHA {
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{
				Mode:            CodeSyncModeGitBundle,
				RepoFingerprint: fp,
				BaseSHA:         commonBase,
				CommitSHA:       headSHA,
				TransferID:      "",
			},
		}, nil
	}

	// Materialize temporary ref refs/nectere/tmp/<id> (handles detached HEAD cleanly).
	tmpRef := "refs/nectere/tmp/" + generateRandomHex(8)
	if _, err := runHardenedGit(ctx, req.RepoDir, "update-ref", "--", tmpRef, headSHA); err != nil {
		return nil, fmt.Errorf("materialize temp ref: %w", err)
	}
	defer func() {
		_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", tmpRef)
	}()

	tmpDir, err := os.MkdirTemp("", "nectere-git-bundle-*")
	if err != nil {
		return nil, fmt.Errorf("create bundle temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	bundlePath := filepath.Join(tmpDir, "delta.bundle")

	revRange := fmt.Sprintf("%s..%s", commonBase, tmpRef)
	if _, err := runHardenedGit(ctx, req.RepoDir, "bundle", "create", bundlePath, revRange, "--"); err != nil {
		return nil, fmt.Errorf("git bundle create: %w", err)
	}
	info, err := os.Stat(bundlePath)
	if err != nil {
		return nil, err
	}
	gitRefThreshold := GitRefThresholdBytesFromEnv()
	if !req.DisableGitRefFallback && canUseGitRef && (info.Size() > gitRefThreshold || info.Size() > maxBytes) {
		return pushDisjointGitRefLocked(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, commonBase, headSHA)
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, info.Size(), maxBytes)
	}
	bundleBytes, err := os.ReadFile(bundlePath)
	if err != nil {
		return nil, err
	}
	transferID := "gitb-" + generateRandomHex(12)
	return &PreparedCodeSync{
		Spec: CodeSyncSpec{
			Mode:            CodeSyncModeGitBundle,
			RepoFingerprint: fp,
			BaseSHA:         commonBase,
			CommitSHA:       headSHA,
			TransferID:      transferID,
		},
		BundleBytes: bundleBytes,
	}, nil
}

func pushDisjointGitRefLocked(ctx context.Context, repoDir, localRemote, swarmID, taskName string, generation int, direction, fp, commonBase, headSHA string) (*PreparedCodeSync, error) {
	if err := ValidateConfiguredGitRemote(ctx, repoDir, localRemote); err != nil {
		return nil, err
	}
	refName, err := BuildDisjointRefName(swarmID, taskName, generation, direction)
	if err != nil {
		return nil, err
	}
	tmpRef := "refs/nectere/tmp/" + generateRandomHex(8)
	if _, err := runHardenedGit(ctx, repoDir, "update-ref", "--", tmpRef, headSHA); err != nil {
		return nil, fmt.Errorf("materialize temp ref for push: %w", err)
	}
	defer func() {
		_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", tmpRef)
	}()

	refspec := fmt.Sprintf("+%s:%s", tmpRef, refName)
	if _, err := runHardenedGit(ctx, repoDir, "push", "--", localRemote, refspec); err != nil {
		return nil, fmt.Errorf("git push disjoint ref %s: %w", refName, err)
	}
	return &PreparedCodeSync{
		Spec: CodeSyncSpec{
			Mode:            CodeSyncModeGitRef,
			RepoFingerprint: fp,
			BaseSHA:         commonBase,
			CommitSHA:       headSHA,
			RefName:         refName,
		},
	}, nil
}

// ApplyCodeSync verifies and unpacks a CodeSyncSpec into repoDir under a per-commonDir mutex,
// verifying commit SHAs via isolated refs (NEVER reading .git/FETCH_HEAD).
func ApplyCodeSync(ctx context.Context, req ApplyCodeSyncRequest) error {
	mode := strings.TrimSpace(req.Spec.Mode)
	if mode == "" || mode == CodeSyncModeNone {
		return nil
	}
	if strings.TrimSpace(req.RepoDir) == "" {
		return fmt.Errorf("%w: repo_dir is required", ErrInvalidGitSpec)
	}
	if err := ValidateGitSHA(req.Spec.CommitSHA); err != nil {
		return err
	}
	if req.Spec.BaseSHA != "" {
		if err := ValidateGitSHA(req.Spec.BaseSHA); err != nil {
			return err
		}
	}
	if req.TargetBranch != "" {
		if err := ValidateGitBranchName(req.TargetBranch); err != nil {
			return err
		}
	}
	isolatedRef, err := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation)
	if err != nil {
		return err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}

	unlock, err := lockGitCommonDir(ctx, req.RepoDir)
	if err != nil {
		return err
	}
	defer unlock()

	switch mode {
	case CodeSyncModeGitBundle:
		// Zero-commit fast-path: verify CommitSHA exists locally and branch directly.
		if req.Spec.TransferID == "" && len(req.BundleBytes) == 0 {
			resolved, err := resolveCommitSHA(ctx, req.RepoDir, req.Spec.CommitSHA)
			if err != nil {
				return fmt.Errorf("zero-commit fast-path verify %s: %w", req.Spec.CommitSHA, err)
			}
			if resolved != req.Spec.CommitSHA {
				return fmt.Errorf("%w: resolved commit %s != expected %s", ErrInvalidGitSpec, resolved, req.Spec.CommitSHA)
			}
			if req.TargetBranch != "" {
				if _, err := runHardenedGit(ctx, req.RepoDir, "checkout", "-B", req.TargetBranch, resolved, "--"); err != nil {
					return fmt.Errorf("checkout %s: %w", req.TargetBranch, err)
				}
			}
			return nil
		}

		if len(req.BundleBytes) == 0 {
			return fmt.Errorf("%w: empty git bundle payload", ErrInvalidGitSpec)
		}
		if int64(len(req.BundleBytes)) > maxBytes {
			return fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(req.BundleBytes), maxBytes)
		}

		tmpDir, err := os.MkdirTemp("", "nectere-git-unpack-*")
		if err != nil {
			return fmt.Errorf("create unpack temp dir: %w", err)
		}
		defer os.RemoveAll(tmpDir)
		bundlePath := filepath.Join(tmpDir, "in.bundle")
		if err := os.WriteFile(bundlePath, req.BundleBytes, 0o600); err != nil {
			return err
		}

		// Inspect bundle heads BEFORE fetching!
		headsOut, err := runHardenedGit(ctx, req.RepoDir, "bundle", "list-heads", "--", bundlePath)
		if err != nil {
			return fmt.Errorf("git bundle list-heads: %w", err)
		}
		var matchedRef string
		for _, line := range strings.Split(headsOut, "\n") {
			fields := strings.Fields(strings.TrimSpace(line))
			if len(fields) != 2 {
				continue
			}
			headSHA, headRef := fields[0], fields[1]
			if headSHA == req.Spec.CommitSHA && gitBundleRefSafe.MatchString(headRef) {
				matchedRef = headRef
				break
			}
		}
		if matchedRef == "" {
			return fmt.Errorf("%w: git bundle does not advertise expected commit %s on a safe ref", ErrInvalidGitSpec, req.Spec.CommitSHA)
		}

		refspec := fmt.Sprintf("+%s:%s", matchedRef, isolatedRef)
		if _, err := runHardenedGit(ctx, req.RepoDir, "fetch", "--no-tags", "--", bundlePath, refspec); err != nil {
			return fmt.Errorf("git fetch bundle: %w", err)
		}
		verifiedSHA, err := resolveCommitSHA(ctx, req.RepoDir, isolatedRef)
		if err != nil {
			return fmt.Errorf("verify isolated ref %s: %w", isolatedRef, err)
		}
		if verifiedSHA != req.Spec.CommitSHA {
			_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", isolatedRef)
			return fmt.Errorf("%w: isolated ref %s resolved to %s != expected %s", ErrInvalidGitSpec, isolatedRef, verifiedSHA, req.Spec.CommitSHA)
		}
		if req.TargetBranch != "" {
			if _, err := runHardenedGit(ctx, req.RepoDir, "checkout", "-B", req.TargetBranch, isolatedRef, "--"); err != nil {
				return fmt.Errorf("checkout %s: %w", req.TargetBranch, err)
			}
		}
		return nil

	case CodeSyncModeGitRef:
		if err := ValidateGitRefName(req.Spec.RefName); err != nil {
			return err
		}
		localRemote := strings.TrimSpace(req.LocalGitRemote)
		if localRemote == "" {
			localRemote = strings.TrimSpace(os.Getenv(EnvComlinkGitRemote))
		}
		if localRemote == "" {
			return ErrGitRefRemoteDisabled
		}
		if err := ValidateConfiguredGitRemote(ctx, req.RepoDir, localRemote); err != nil {
			return err
		}
		refspec := fmt.Sprintf("+%s:%s", req.Spec.RefName, isolatedRef)
		if _, err := runHardenedGit(ctx, req.RepoDir, "fetch", "--no-tags", "--", localRemote, refspec); err != nil {
			return fmt.Errorf("git fetch remote ref %s: %w", req.Spec.RefName, err)
		}
		verifiedSHA, err := resolveCommitSHA(ctx, req.RepoDir, isolatedRef)
		if err != nil {
			return fmt.Errorf("verify isolated ref %s: %w", isolatedRef, err)
		}
		if verifiedSHA != req.Spec.CommitSHA {
			_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", isolatedRef)
			return fmt.Errorf("%w: remote ref %s resolved to %s != expected %s", ErrInvalidGitSpec, req.Spec.RefName, verifiedSHA, req.Spec.CommitSHA)
		}
		if req.TargetBranch != "" {
			if _, err := runHardenedGit(ctx, req.RepoDir, "checkout", "-B", req.TargetBranch, isolatedRef, "--"); err != nil {
				return fmt.Errorf("checkout %s: %w", req.TargetBranch, err)
			}
		}
		return nil

	default:
		return fmt.Errorf("%w: unsupported code sync mode %q", ErrInvalidGitSpec, mode)
	}
}

// CleanupGitRef deletes a disjoint Nectere ref locally and (if remoteName is set) on the staging remote.
func CleanupGitRef(ctx context.Context, repoDir, remoteName, refName string) error {
	if err := ValidateGitRefName(refName); err != nil {
		return err
	}
	unlock, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return err
	}
	defer unlock()

	_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", refName)
	remoteName = strings.TrimSpace(remoteName)
	if remoteName != "" {
		if err := ValidateConfiguredGitRemote(ctx, repoDir, remoteName); err != nil {
			return err
		}
		if _, err := runHardenedGit(ctx, repoDir, "push", "--", remoteName, ":"+refName); err != nil {
			return fmt.Errorf("delete remote ref %s: %w", refName, err)
		}
	}
	return nil
}

// SweepOrphanGitRefs prunes stale refs/nectere/* refs whose commit timestamp is older than ttl
// relative to now (local refs and optionally matching remote disjoint refs).
func SweepOrphanGitRefs(ctx context.Context, repoDir, remoteName string, ttl time.Duration, now time.Time) ([]string, error) {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if now.IsZero() {
		now = time.Now()
	}
	unlock, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return nil, err
	}
	defer unlock()

	remoteName = strings.TrimSpace(remoteName)
	if remoteName != "" {
		if err := ValidateConfiguredGitRemote(ctx, repoDir, remoteName); err != nil {
			return nil, err
		}
	}

	out, err := runHardenedGit(ctx, repoDir, "for-each-ref", "--format=%(refname) %(committerdate:unix)", "--", "refs/nectere/")
	if err != nil {
		return nil, err
	}
	cutoff := now.Add(-ttl).Unix()
	var deleted []string
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) != 2 {
			continue
		}
		refName := fields[0]
		ts, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || ts > cutoff {
			continue
		}
		// Only prune refs under refs/nectere/ matching our disjoint or isolated/tmp conventions.
		if !strings.HasPrefix(refName, "refs/nectere/") {
			continue
		}
		if _, err := runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", refName); err == nil {
			deleted = append(deleted, refName)
		}
		if remoteName != "" && ValidateGitRefName(refName) == nil {
			_, _ = runHardenedGit(ctx, repoDir, "push", "--", remoteName, ":"+refName)
		}
	}
	return deleted, nil
}

func sanitizeSyncScopedPattern(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty path pattern")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	}
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "file://") {
		return "", fmt.Errorf("invalid path pattern %q: URI/absolute paths are forbidden", raw)
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return "", fmt.Errorf("invalid path pattern %q: absolute paths are forbidden", raw)
	}
	if len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return "", fmt.Errorf("invalid path pattern %q: drive-qualified absolute paths are forbidden", raw)
	}
	slash := strings.ReplaceAll(s, `\`, "/")
	rawSegs := strings.Split(slash, "/")
	nonEmptySegs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == ".." {
			return "", fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg == "" || seg == "." {
			continue
		}
		nonEmptySegs = append(nonEmptySegs, seg)
	}
	if len(nonEmptySegs) == 0 {
		return ".", nil
	}
	for len(nonEmptySegs) > 0 && (nonEmptySegs[len(nonEmptySegs)-1] == "**" || nonEmptySegs[len(nonEmptySegs)-1] == "*") {
		nonEmptySegs = nonEmptySegs[:len(nonEmptySegs)-1]
	}
	if len(nonEmptySegs) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: wildcard matches entire repository (pass explicit \".\")", raw)
	}
	literal := make([]string, 0, len(nonEmptySegs))
	for _, seg := range nonEmptySegs {
		if strings.ContainsAny(seg, "*?[{") {
			break
		}
		literal = append(literal, seg)
	}
	if len(literal) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: leading wildcard matches entire repository (pass literal prefix or \".\")", raw)
	}
	return strings.Join(literal, "/"), nil
}

func sanitizeSyncScopedPaths(paths []string) ([]string, error) {
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		canon, err := sanitizeSyncScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[canon]; !ok {
			seen[canon] = struct{}{}
			out = append(out, canon)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("scoped_paths must contain at least one valid path")
	}
	sort.Strings(out)
	return out, nil
}

func syncPathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func filterDirtyByScopedPaths(dirtyPaths, scopedPaths []string) []string {
	if len(dirtyPaths) == 0 || len(scopedPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var matched []string
	for _, dp := range dirtyPaths {
		if dp == "" {
			continue
		}
		for _, sp := range scopedPaths {
			if syncPathsOverlap(dp, sp) {
				if _, ok := seen[dp]; !ok {
					seen[dp] = struct{}{}
					matched = append(matched, dp)
				}
				break
			}
		}
	}
	sort.Strings(matched)
	return matched
}
