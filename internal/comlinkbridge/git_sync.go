package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/url"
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
	CodeSyncModeNone       = "none"
	CodeSyncModeGitBundle  = "git_bundle"
	CodeSyncModeGitRef     = "git_ref"
	CodeSyncModePacketMesh = "packet_mesh"

	CodeSyncDirectionIn  = "in"
	CodeSyncDirectionOut = "out"

	EnvComlinkGitRemote               = "NECTERE_COMLINK_GIT_REMOTE"
	EnvComlinkAllowPublicGitRefRemote = "NECTERE_COMLINK_ALLOW_PUBLIC_GIT_REF_REMOTE"
	EnvComlinkInteractiveGitSchemes   = "NECTERE_COMLINK_INTERACTIVE_GIT_SCHEMES"
	EnvComlinkGitRefThresholdKB       = "NECTERE_COMLINK_GIT_REF_THRESHOLD_KB"
	DefaultGitRefThresholdKB          = 256
	EnvComlinkMaxRepoTips             = "NECTERE_COMLINK_MAX_REPO_TIPS"
	MaxRepoSyncTips                   = 16
	EnvComlinkDefaultGitDir           = "NECTERE_COMLINK_DEFAULT_GIT_DIR"
	EnvComlinkRepoRoots               = "NECTERE_COMLINK_REPO_ROOTS"
	maxProbeWorkspaceURIs             = 8
	maxRepoSearchRoots                = 16
	maxRepoSearchEntries              = 64

	// maxPriorOutSeedScan bounds how many prior generations ResolvePriorCleanOutRef
	// probes (newest first) so a pathological generation counter never fans out into
	// an unbounded number of git subprocesses.
	maxPriorOutSeedScan = 256
	// seedShortSHALen is the abbreviated commit length rendered in seed log lines and
	// the remote worker pre-seed prompt note.
	seedShortSHALen = 12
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
	// DefaultArtifactExcludePaths lists repo-relative build artifact directory prefixes
	// excluded by default from workspace snapshots and reverse code_sync bundles so
	// compiled Go binaries never trigger ErrBundleTooLarge.
	DefaultArtifactExcludePaths = []string{"bin/", "dist/", "sidecars/"}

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

	gitSHARegex        = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
	gitRefNameRegex    = regexp.MustCompile(`^refs/nectere/[a-zA-Z0-9_-]{1,64}/[a-zA-Z0-9_-]{1,64}/g[0-9]{1,6}/(in|out)$`)
	gitRemoteRegex     = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)
	gitSegmentRegex    = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	gitBranchRegex     = regexp.MustCompile(`^[a-zA-Z0-9._/-]{1,128}$`)
	gitBundleRefSafe   = regexp.MustCompile(`^(HEAD|refs/(nectere/tmp/[a-zA-Z0-9._-]+|heads/[a-zA-Z0-9._/-]+))$`)
	swarmIDTimestampRe = regexp.MustCompile(`^swm-(\d{8}-\d{6})-[0-9a-fA-F]+$`)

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
	Mode               string `json:"mode"` // "none" | "git_bundle" | "git_ref" | "packet_mesh"
	RepoFingerprint    string `json:"repo_fingerprint,omitempty"`
	BaseSHA            string `json:"base_sha,omitempty"`
	CommitSHA          string `json:"commit_sha,omitempty"`
	RefName            string `json:"ref_name,omitempty"`
	TransferID         string `json:"transfer_id,omitempty"`
	RelMount           string `json:"rel_mount,omitempty"`
	PacketStreamID     string `json:"packet_stream_id,omitempty"`
	PacketMerkleRoot   string `json:"packet_merkle_root,omitempty"`
	PacketTotalPackets uint64 `json:"packet_total_packets,omitempty"`
	PacketAuthorPubHex string `json:"packet_author_pub_hex,omitempty"`
	BundleSHA256       string `json:"bundle_sha256,omitempty"`
	// SeedRef / SeedGeneration are stamped on forward (Direction="in") task_dispatch specs
	// when a gen+1 worktree is pre-seeded from the prior clean deliverable ref
	// refs/nectere/<swarm>/<task>/g<SeedGeneration>/out; CommitSHA is then that deliverable
	// commit instead of the parent's base HEAD. Both are empty/zero on unseeded specs.
	SeedRef        string `json:"seed_ref,omitempty"`
	SeedGeneration int    `json:"seed_generation,omitempty"`
}

// PriorOutSeed identifies the newest prior clean deliverable ref that a gen+1 task
// dispatch can be pre-seeded from.
type PriorOutSeed struct {
	RefName    string // refs/nectere/<swarm>/<task>/g<Generation>/out
	CommitSHA  string // verified commit the ref resolves to
	Generation int    // prior generation that produced the deliverable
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
	TargetRev                string   // optional: explicit git rev/ref/SHA to bundle (e.g., refs/nectere/.../out); skips dirty checks and leaves HEAD/.git/index untouched
	ScopedPaths              []string // optional: check/snapshot only these repo-relative paths without mutating HEAD or .git/index
	ExcludePaths             []string // optional: repo-relative prefixes excluded from dirty checks and snapshots (e.g. bin/, dist/, sidecars/)
	AutoCheckpoint           bool
	NonMutatingCheckpoint    bool // when true (even with empty ScopedPaths), snapshot dirty changes via ephemeral GIT_INDEX_FILE instead of mutating HEAD/.git/index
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
	RepoDir         string
	SwarmID         string
	TaskName        string
	Generation      int
	Spec            CodeSyncSpec
	BundleBytes     []byte
	PacketMesh      PacketMeshFetcher // optional: used when Spec.Mode == CodeSyncModePacketMesh and BundleBytes is empty
	PacketAuthorPub ed25519.PublicKey // optional: pinned author key overriding/verifying Spec.PacketAuthorPubHex
	BundleSHA256    string            // optional: expected hex SHA-256 of the unpacked git bundle
	TargetBranch    string            // optional: checkout -B <TargetBranch> at verified CommitSHA
	MaxBundleBytes  int64             // defaults to MaxTransferBytesFromEnv()
	LocalGitRemote  string            // defaults to os.Getenv(NECTERE_COMLINK_GIT_REMOTE)
}

// PublishBundleToPacketMeshRequest publishes a prepared CodeSync git bundle
// over a PacketMeshFetcher stream with Kind PacketKindBundle.
type PublishBundleToPacketMeshRequest struct {
	Fetcher           PacketMeshFetcher
	Prepared          *PreparedCodeSync
	SwarmID           string
	TaskName          string
	Generation        int
	Direction         string
	StreamID          string
	AuthorID          string
	AuthorPriv        ed25519.PrivateKey
	AuthorPub         ed25519.PublicKey
	MTU               int
	Peers             []string
	LocalOnly         bool
	ReplicationFactor int
}

// FetchBundleFromPacketMeshRequest retrieves and cryptographically verifies a
// PacketKindBundle stream before any bundle bytes touch disk.
type FetchBundleFromPacketMeshRequest struct {
	Fetcher              PacketMeshFetcher
	SwarmID              string
	Spec                 CodeSyncSpec
	ExpectedAuthorPub    ed25519.PublicKey
	ExpectedBundleSHA256 string
	MaxBundleBytes       int64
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
	return runHardenedGitWithStdin(ctx, repoDir, "", args...)
}

func runHardenedGitWithStdin(ctx context.Context, repoDir, stdinData string, args ...string) (string, error) {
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
	if stdinData != "" {
		cmd.Stdin = strings.NewReader(stdinData)
	}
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

func allowPublicGitRefRemoteFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvComlinkAllowPublicGitRefRemote))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func isPublicGitHostURL(rawURL string) bool {
	s := strings.ToLower(strings.TrimSpace(rawURL))
	if s == "" || strings.HasPrefix(s, "/") || strings.HasPrefix(s, ".") {
		return false
	}
	var host string
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return false
		}
		host = u.Hostname()
	} else if colon := strings.IndexByte(s, ':'); colon > 0 {
		authority := s[:colon]
		if at := strings.LastIndexByte(authority, '@'); at >= 0 {
			authority = authority[at+1:]
		}
		if strings.ContainsAny(authority, "/\\") {
			return false
		}
		host = authority
	}
	host = strings.TrimSuffix(strings.TrimSpace(host), ".")
	switch host {
	case "github.com", "gitlab.com", "bitbucket.org", "codeberg.org":
		return true
	default:
		return false
	}
}

// ValidateGitRefPushRemote verifies remote is safe for pushing pre-merge refs/nectere/*
// snapshots. In addition to ValidateConfiguredGitRemote, it rejects known public Git
// hosting domains unless NECTERE_COMLINK_ALLOW_PUBLIC_GIT_REF_REMOTE is explicitly enabled.
func ValidateGitRefPushRemote(ctx context.Context, repoDir, remote string) error {
	if err := ValidateConfiguredGitRemote(ctx, repoDir, remote); err != nil {
		return err
	}
	if allowPublicGitRefRemoteFromEnv() {
		return nil
	}
	remoteURL, err := runHardenedGit(ctx, repoDir, "remote", "get-url", "--", remote)
	if err != nil {
		return fmt.Errorf("%w: remote %q is not configured: %v", ErrInvalidGitSpec, remote, err)
	}
	if isPublicGitHostURL(remoteURL) {
		return fmt.Errorf("%w: remote %q targets public git host; use a private staging remote or set %s=true", ErrInvalidGitSpec, remote, EnvComlinkAllowPublicGitRefRemote)
	}
	return nil
}

// isInteractiveAuthGitRemote reports whether remote uses an interactive auth
// transport (built-in corp-auth:// or any scheme listed in NECTERE_COMLINK_INTERACTIVE_GIT_SCHEMES)
// that commonly fails on headless remote worker hosts without an active interactive auth session.
// For such remotes, PrepareCodeSync keeps transfers on E2EE Comlink git_bundle up to maxBytes
// rather than promoting at the small DefaultGitRefThresholdKB (256 KB) threshold.
func isInteractiveAuthGitRemote(ctx context.Context, repoDir, remote string) bool {
	if ValidateGitRemoteName(remote) != nil {
		return false
	}
	remoteURL, err := runHardenedGit(ctx, repoDir, "remote", "get-url", "--", remote)
	if err != nil {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(remoteURL))
	if strings.HasPrefix(lower, "corp-auth://") {
		return true
	}
	if extra := strings.TrimSpace(os.Getenv(EnvComlinkInteractiveGitSchemes)); extra != "" {
		for _, tok := range strings.Split(extra, ",") {
			scheme := strings.ToLower(strings.TrimSpace(tok))
			scheme = strings.TrimSuffix(scheme, "://")
			scheme = strings.TrimSuffix(scheme, ":")
			if scheme != "" && strings.HasPrefix(lower, scheme+"://") {
				return true
			}
		}
	}
	return false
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
// Uses a single batched `git cat-file --batch-check` followed by a single `git merge-base`
// call (at most 2 git subprocesses instead of up to 32).
// Returns ErrNoCommonGitBase if none of peerTips share history with HEAD.
func FindCommonBase(ctx context.Context, repoDir string, peerTips []string) (string, error) {
	return findCommonBaseForRev(ctx, repoDir, "HEAD", peerTips)
}

func findCommonBaseForRev(ctx context.Context, repoDir, targetRev string, peerTips []string) (string, error) {
	if len(peerTips) == 0 {
		return "", ErrNoCommonGitBase
	}
	targetRev = strings.TrimSpace(targetRev)
	if targetRev == "" {
		targetRev = "HEAD"
	}
	limit := len(peerTips)
	if capTips := MaxRepoSyncTipsFromEnv(); limit > capTips {
		limit = capTips
	}
	var batchIn strings.Builder
	batchIn.Grow(limit * 52)
	seenIn := make(map[string]struct{}, limit)
	for i := 0; i < limit; i++ {
		tip := strings.TrimSpace(peerTips[i])
		if err := ValidateGitSHA(tip); err != nil {
			return "", err
		}
		if _, dup := seenIn[tip]; dup {
			continue
		}
		seenIn[tip] = struct{}{}
		batchIn.WriteString(tip)
		batchIn.WriteString("^{commit}\n")
	}
	if batchIn.Len() == 0 {
		return "", ErrNoCommonGitBase
	}

	checkOut, err := runHardenedGitWithStdin(ctx, repoDir, batchIn.String(), "cat-file", "--batch-check=%(objecttype) %(objectname)", "--")
	if err != nil {
		return "", ErrNoCommonGitBase
	}
	present := make([]string, 0, len(seenIn))
	seenPresent := make(map[string]struct{}, len(seenIn))
	for _, line := range strings.Split(checkOut, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[0] != "commit" {
			continue
		}
		sha := strings.TrimSpace(fields[1])
		if ValidateGitSHA(sha) != nil {
			continue
		}
		if _, dup := seenPresent[sha]; dup {
			continue
		}
		seenPresent[sha] = struct{}{}
		present = append(present, sha)
	}
	if len(present) == 0 {
		return "", ErrNoCommonGitBase
	}

	mergeArgs := make([]string, 0, 3+len(present))
	mergeArgs = append(mergeArgs, "merge-base", "--", targetRev)
	mergeArgs = append(mergeArgs, present...)
	baseOut, err := runHardenedGit(ctx, repoDir, mergeArgs...)
	if err != nil {
		return "", ErrNoCommonGitBase
	}
	for _, line := range strings.Split(baseOut, "\n") {
		base := strings.TrimSpace(line)
		if ValidateGitSHA(base) == nil {
			return base, nil
		}
	}
	return "", ErrNoCommonGitBase
}

// shortSeedSHA abbreviates a validated commit SHA for log lines and prompt notes.
func shortSeedSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > seedShortSHALen {
		return sha[:seedShortSHALen]
	}
	return sha
}

// ValidateCodeSyncSeed verifies the optional gen+1 seed provenance carried on a forward
// CodeSyncSpec. SeedRef and SeedGeneration must be set together, SeedGeneration must be a
// strictly prior generation (1 <= SeedGeneration < generation), and SeedRef must be exactly
// refs/nectere/<swarmID>/<taskName>/g<SeedGeneration>/out. Because the validated ref is
// rebuilt from regex-constrained components, it is safe to render into a worker prompt.
// Unseeded specs (both fields empty/zero) are always valid.
func ValidateCodeSyncSeed(spec CodeSyncSpec, swarmID, taskName string, generation int) error {
	seedRef := strings.TrimSpace(spec.SeedRef)
	if seedRef == "" && spec.SeedGeneration == 0 {
		return nil
	}
	if seedRef == "" || spec.SeedGeneration < 1 {
		return fmt.Errorf("%w: code_sync seed requires both seed_ref and seed_generation (ref=%q gen=%d)", ErrInvalidGitSpec, spec.SeedRef, spec.SeedGeneration)
	}
	if spec.SeedGeneration >= generation {
		return fmt.Errorf("%w: code_sync seed generation %d is not prior to dispatch generation %d", ErrInvalidGitSpec, spec.SeedGeneration, generation)
	}
	wantRef, err := BuildDisjointRefName(swarmID, taskName, spec.SeedGeneration, CodeSyncDirectionOut)
	if err != nil {
		return err
	}
	if spec.SeedRef != wantRef {
		return fmt.Errorf("%w: code_sync seed_ref %q does not match expected %q", ErrInvalidGitSpec, spec.SeedRef, wantRef)
	}
	return nil
}

func resolveTreeSHA(ctx context.Context, repoDir, rev string) (string, error) {
	out, err := runHardenedGit(ctx, repoDir, "rev-parse", "--verify", "--end-of-options", rev+"^{tree}", "--")
	if err != nil {
		return "", err
	}
	lines := strings.Split(out, "\n")
	if len(lines) == 0 {
		return "", fmt.Errorf("%w: empty tree resolution for %q", ErrInvalidGitSpec, rev)
	}
	sha := strings.TrimSpace(lines[0])
	if err := ValidateGitSHA(sha); err != nil {
		return "", err
	}
	return sha, nil
}

// ResolvePriorCleanOutRef returns the newest prior clean deliverable ref
// refs/nectere/<swarmID>/<taskName>/g<prev>/out for prev = generation-1 down to 1, or
// (nil, nil) when generation <= 1 or no usable prior deliverable exists (the caller then
// seeds from base HEAD exactly as a gen=1 dispatch does).
//
// A prior generation is skipped when:
//   - its out ref is absent or does not `git rev-parse --verify` to a commit. Remote
//     workers only return reverse code_sync on completed/attempted outcomes, so prior
//     failed_safely and timed-out attempts never leave an out ref behind;
//   - its out commit shares no history with HEAD (not a deliverable of this checkout);
//   - its out commit is already contained in HEAD, or its tree is identical to the tree
//     of its merge-base with HEAD (an empty-diff attempt): seeding from it would add
//     nothing over base HEAD and could roll the worker back to a stale base.
//
// It never mutates the repository (read-only rev-parse / merge-base probes).
func ResolvePriorCleanOutRef(ctx context.Context, repoDir, swarmID, taskName string, generation int) (*PriorOutSeed, error) {
	if generation <= 1 || strings.TrimSpace(repoDir) == "" {
		return nil, nil
	}
	if err := validateGitRefComponents(swarmID, taskName, generation); err != nil {
		return nil, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	headSHA, err := resolveCommitSHA(ctx, repoDir, "HEAD")
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, nil
	}
	probes := 0
	for prev := generation - 1; prev >= 1 && probes < maxPriorOutSeedScan; prev-- {
		probes++
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		prevRef, rErr := BuildDisjointRefName(swarmID, taskName, prev, CodeSyncDirectionOut)
		if rErr != nil || prevRef == "" {
			continue
		}
		outSHA, shaErr := resolveCommitSHA(ctx, repoDir, prevRef)
		if shaErr != nil || outSHA == "" {
			continue // absent ref: prior failed_safely / timed-out attempt (or never dispatched remotely)
		}
		if outSHA == headSHA {
			continue // nothing beyond base HEAD
		}
		baseOut, mbErr := runHardenedGit(ctx, repoDir, "merge-base", "--", headSHA, outSHA)
		if mbErr != nil {
			continue // unrelated history
		}
		mergeBase := ""
		for _, line := range strings.Split(baseOut, "\n") {
			if cand := strings.TrimSpace(line); ValidateGitSHA(cand) == nil {
				mergeBase = cand
				break
			}
		}
		if mergeBase == "" || mergeBase == outSHA {
			continue // already contained in HEAD (landed or empty attempt)
		}
		outTree, tErr := resolveTreeSHA(ctx, repoDir, outSHA)
		if tErr != nil {
			continue
		}
		baseTree, tErr := resolveTreeSHA(ctx, repoDir, mergeBase)
		if tErr != nil {
			continue
		}
		if outTree == baseTree {
			continue // empty-diff attempt
		}
		return &PriorOutSeed{RefName: prevRef, CommitSHA: outSHA, Generation: prev}, nil
	}
	return nil, nil
}

// PrepareCodeSync executes sender-side hybrid Option E2 code synchronization:
//   - "none": no-op.
//   - "git_bundle" (default): checks dirty tree (fail closed unless AutoCheckpoint),
//     uses zero-commit fast-path when commonBase == CommitSHA (TransferID=""),
//     materializes temporary ref refs/nectere/tmp/<id> (handling detached HEAD),
//     packs incremental <commonBase>..refs/nectere/tmp/<id>, enforces MaxBundleBytes,
//     and falls back to "git_ref" ONLY when BOTH hosts explicitly configured NECTERE_COMLINK_GIT_REMOTE.
//     When that size-based git_ref promotion push is declined by the remote (e.g. GH007
//     email-privacy rejection, read-only/offline remote, server hook error) and the bundle
//     still fits MaxBundleBytes, it logs and returns the already-built git_bundle instead of
//     aborting, so the transfer stays on E2EE Comlink.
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
	case CodeSyncModeGitBundle, CodeSyncModeGitRef, CodeSyncModePacketMesh:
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
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock) }
	defer releaseLock()

	var headSHA string
	cleanExcluded, exErr := sanitizeSyncExcludePaths(req.ExcludePaths)
	if exErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidGitSpec, exErr)
	}
	if targetRev := strings.TrimSpace(req.TargetRev); targetRev != "" {
		headSHA, err = resolveCommitSHA(ctx, req.RepoDir, targetRev)
		if err != nil {
			return nil, fmt.Errorf("resolve target_rev %q: %w", targetRev, err)
		}
	} else if len(req.ScopedPaths) > 0 || req.NonMutatingCheckpoint {
		isExplicitScope := len(req.ScopedPaths) > 0
		cleanScoped := []string{"."}
		if isExplicitScope {
			var sErr error
			cleanScoped, sErr = sanitizeSyncScopedPaths(req.ScopedPaths)
			if sErr != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidGitSpec, sErr)
			}
		}
		dirtyPaths, hasUnmerged, dErr := worktree.DirtyPaths(ctx, req.RepoDir)
		if dErr != nil {
			return nil, dErr
		}
		if hasUnmerged {
			return nil, fmt.Errorf("%w: repository has unmerged index entries or in-progress git operation", ErrDirtyWorktree)
		}
		matchedDirty := filterDirtyByScopedPaths(dirtyPaths, cleanScoped)
		if len(cleanExcluded) > 0 {
			matchedDirty = filterOutExcludedSyncPaths(matchedDirty, cleanExcluded)
		}
		if len(matchedDirty) > 0 {
			if !req.AutoCheckpoint {
				if isExplicitScope {
					return nil, fmt.Errorf("%w: scoped paths dirty: %s", ErrDirtyWorktree, strings.Join(matchedDirty, ", "))
				}
				return nil, fmt.Errorf("%w: workspace dirty: %s", ErrDirtyWorktree, strings.Join(matchedDirty, ", "))
			}
			msg := strings.TrimSpace(req.CheckpointMessage)
			if msg == "" {
				msg = fmt.Sprintf("nectere: auto-checkpoint %s/%s/g%d", req.SwarmID, req.TaskName, req.Generation)
			}
			snapshotScope := snapshotScopeForFilteredDirty(cleanScoped, matchedDirty, cleanExcluded)
			snapSHA, _, snapErr := worktree.BuildScopedSnapshotCommit(ctx, req.RepoDir, "HEAD", snapshotScope, msg, worktree.UntrustedGitFlags)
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
		commonBase, _ := findCommonBaseForRev(ctx, req.RepoDir, headSHA, req.PeerTips)
		releaseLock()
		return pushDisjointGitRef(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, commonBase, headSHA)
	}

	// Default mode: "git_bundle" (or explicit "packet_mesh" bundle transport)
	isPacketMesh := mode == CodeSyncModePacketMesh
	canFallbackGitRef := !isPacketMesh && canUseGitRef && ValidateGitRefPushRemote(ctx, req.RepoDir, localRemote) == nil
	commonBase, baseErr := findCommonBaseForRev(ctx, req.RepoDir, headSHA, req.PeerTips)
	if baseErr != nil {
		if !isPacketMesh && errors.Is(baseErr, ErrNoCommonGitBase) && !req.DisableGitRefFallback && canFallbackGitRef {
			releaseLock()
			return pushDisjointGitRef(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, "", headSHA)
		}
		return nil, baseErr
	}

	// Zero-commit fast-path: skip git bundle create (which exits 128 on empty ranges)
	// and return TransferID="" so receiver branches directly at verified CommitSHA.
	if commonBase == headSHA {
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{
				Mode:            mode,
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
	deleteTmpRef := func() {
		_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", tmpRef)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-git-bundle-*")
	if err != nil {
		deleteTmpRef()
		return nil, fmt.Errorf("create bundle temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	bundlePath := filepath.Join(tmpDir, "delta.bundle")

	revRange := fmt.Sprintf("%s..%s", commonBase, tmpRef)
	_, bundleErr := runHardenedGit(ctx, req.RepoDir, "bundle", "create", bundlePath, revRange, "--")
	deleteTmpRef()
	if bundleErr != nil {
		return nil, fmt.Errorf("git bundle create: %w", bundleErr)
	}
	info, err := os.Stat(bundlePath)
	if err != nil {
		return nil, err
	}
	gitRefThreshold := GitRefThresholdBytesFromEnv()
	preferBundle := isInteractiveAuthGitRemote(ctx, req.RepoDir, localRemote)
	promoteToGitRef := info.Size() > maxBytes || (!preferBundle && info.Size() > gitRefThreshold)
	if !isPacketMesh && !req.DisableGitRefFallback && canFallbackGitRef && promoteToGitRef {
		releaseLock()
		pushed, pushErr := pushDisjointGitRef(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, commonBase, headSHA)
		if pushErr == nil {
			return pushed, nil
		}
		// The git_ref promotion is only an optimization while the bundle still fits the Comlink
		// transfer cap. A declined push (GH007 email-privacy rejection, read-only or offline
		// remote, server-side hook error) must not abort the sync: fall back to the bundle that
		// was already built above. Oversized bundles have no Comlink fallback and stay fail-closed.
		if info.Size() > maxBytes || (ctx != nil && ctx.Err() != nil) {
			return nil, pushErr
		}
		log.Printf("[comlinkbridge/git_sync] git_ref promotion push declined (swarm=%s task=%s gen=%d dir=%s remote=%s): %v; falling back to git_bundle over Comlink (%d bytes <= %d)",
			req.SwarmID, req.TaskName, req.Generation, req.Direction, localRemote, pushErr, info.Size(), maxBytes)
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, info.Size(), maxBytes)
	}
	bundleBytes, err := os.ReadFile(bundlePath)
	if err != nil {
		return nil, err
	}
	if isPacketMesh {
		bundleSum := sha256.Sum256(bundleBytes)
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{
				Mode:            CodeSyncModePacketMesh,
				RepoFingerprint: fp,
				BaseSHA:         commonBase,
				CommitSHA:       headSHA,
				BundleSHA256:    hex.EncodeToString(bundleSum[:]),
			},
			BundleBytes: bundleBytes,
		}, nil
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

func pushDisjointGitRef(ctx context.Context, repoDir, localRemote, swarmID, taskName string, generation int, direction, fp, commonBase, headSHA string) (*PreparedCodeSync, error) {
	if err := ValidateGitRefPushRemote(ctx, repoDir, localRemote); err != nil {
		return nil, err
	}
	refName, err := BuildDisjointRefName(swarmID, taskName, generation, direction)
	if err != nil {
		return nil, err
	}
	tmpRef := "refs/nectere/tmp/" + generateRandomHex(8)
	unlockCreate, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return nil, err
	}
	_, createErr := runHardenedGit(ctx, repoDir, "update-ref", "--", tmpRef, headSHA)
	unlockCreate()
	if createErr != nil {
		return nil, fmt.Errorf("materialize temp ref for push: %w", createErr)
	}
	defer func() {
		cleanupBase := context.Background()
		if ctx != nil {
			cleanupBase = context.WithoutCancel(ctx)
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(cleanupBase, 5*time.Second)
		defer cleanupCancel()
		if unlockDel, lErr := lockGitCommonDir(cleanupCtx, repoDir); lErr == nil {
			_, _ = runHardenedGit(cleanupCtx, repoDir, "update-ref", "-d", "--", tmpRef)
			unlockDel()
		}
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
	// Gen+1 seed provenance is rendered into the remote worker prompt, so reject any spec
	// whose seed_ref is not exactly this task's strictly-prior g<prev>/out ref.
	if err := ValidateCodeSyncSeed(req.Spec, req.SwarmID, req.TaskName, req.Generation); err != nil {
		return err
	}
	isolatedRef, err := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation)
	if err != nil {
		return err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}

	var (
		packetMeshBundle []byte
		packetMeshZero   bool
	)
	if mode == CodeSyncModePacketMesh {
		packetMeshZero = req.Spec.PacketStreamID == "" && req.Spec.TransferID == "" && len(req.BundleBytes) == 0
		if !packetMeshZero {
			if len(req.BundleBytes) > 0 {
				var verErr error
				packetMeshBundle, verErr = verifyPreFetchedPacketMeshBundle(req.Spec, req.BundleBytes, req.BundleSHA256, req.PacketAuthorPub, maxBytes)
				if verErr != nil {
					return verErr
				}
			} else {
				var fetchErr error
				packetMeshBundle, fetchErr = FetchBundleFromPacketMesh(ctx, FetchBundleFromPacketMeshRequest{
					Fetcher:              req.PacketMesh,
					SwarmID:              req.SwarmID,
					Spec:                 req.Spec,
					ExpectedAuthorPub:    req.PacketAuthorPub,
					ExpectedBundleSHA256: req.BundleSHA256,
					MaxBundleBytes:       maxBytes,
				})
				if fetchErr != nil {
					return fetchErr
				}
			}
		}
	}

	if mode == CodeSyncModeGitRef {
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
		fetchRef := "refs/nectere/tmp/fetch-" + generateRandomHex(8)
		fetchRefDeleted := false
		defer func() {
			if fetchRefDeleted {
				return
			}
			cleanupBase := context.Background()
			if ctx != nil {
				cleanupBase = context.WithoutCancel(ctx)
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(cleanupBase, 5*time.Second)
			defer cleanupCancel()
			if unlockDel, lErr := lockGitCommonDir(cleanupCtx, req.RepoDir); lErr == nil {
				_, _ = runHardenedGit(cleanupCtx, req.RepoDir, "update-ref", "-d", "--", fetchRef)
				unlockDel()
			}
		}()
		refspec := fmt.Sprintf("+%s:%s", req.Spec.RefName, fetchRef)
		if _, err := runHardenedGit(ctx, req.RepoDir, "fetch", "--no-tags", "--no-write-fetch-head", "--", localRemote, refspec); err != nil {
			return fmt.Errorf("git fetch remote ref %s: %w", req.Spec.RefName, err)
		}
		verifiedSHA, err := resolveCommitSHA(ctx, req.RepoDir, fetchRef)
		if err != nil {
			return fmt.Errorf("verify fetched ref %s: %w", fetchRef, err)
		}
		if verifiedSHA != req.Spec.CommitSHA {
			return fmt.Errorf("%w: remote ref %s resolved to %s != expected %s", ErrInvalidGitSpec, req.Spec.RefName, verifiedSHA, req.Spec.CommitSHA)
		}
		unlockApply, err := lockGitCommonDir(ctx, req.RepoDir)
		if err != nil {
			return err
		}
		defer unlockApply()
		if _, err := runHardenedGit(ctx, req.RepoDir, "update-ref", "--", isolatedRef, verifiedSHA); err != nil {
			return fmt.Errorf("update isolated ref %s: %w", isolatedRef, err)
		}
		_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", fetchRef)
		fetchRefDeleted = true
		if req.TargetBranch != "" {
			if _, err := runHardenedGit(ctx, req.RepoDir, "checkout", "-B", req.TargetBranch, verifiedSHA, "--"); err != nil {
				return fmt.Errorf("checkout %s: %w", req.TargetBranch, err)
			}
		}
		return nil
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
			return verifyAndCheckoutCommitLocked(ctx, req.RepoDir, req.Spec.CommitSHA, req.TargetBranch)
		}
		return applyGitBundleBytesLocked(ctx, req.RepoDir, isolatedRef, req.Spec.CommitSHA, req.TargetBranch, req.BundleBytes, maxBytes)

	case CodeSyncModePacketMesh:
		if packetMeshZero {
			return verifyAndCheckoutCommitLocked(ctx, req.RepoDir, req.Spec.CommitSHA, req.TargetBranch)
		}
		return applyGitBundleBytesLocked(ctx, req.RepoDir, isolatedRef, req.Spec.CommitSHA, req.TargetBranch, packetMeshBundle, maxBytes)

	default:
		return fmt.Errorf("%w: unsupported code sync mode %q", ErrInvalidGitSpec, mode)
	}
}

func verifyAndCheckoutCommitLocked(ctx context.Context, repoDir, expectedSHA, targetBranch string) error {
	resolved, err := resolveCommitSHA(ctx, repoDir, expectedSHA)
	if err != nil {
		return fmt.Errorf("zero-commit fast-path verify %s: %w", expectedSHA, err)
	}
	if resolved != expectedSHA {
		return fmt.Errorf("%w: resolved commit %s != expected %s", ErrInvalidGitSpec, resolved, expectedSHA)
	}
	if targetBranch != "" {
		if _, err := runHardenedGit(ctx, repoDir, "checkout", "-B", targetBranch, resolved, "--"); err != nil {
			return fmt.Errorf("checkout %s: %w", targetBranch, err)
		}
	}
	return nil
}

func applyGitBundleBytesLocked(ctx context.Context, repoDir, isolatedRef, expectedSHA, targetBranch string, bundleBytes []byte, maxBytes int64) error {
	if len(bundleBytes) == 0 {
		return fmt.Errorf("%w: empty git bundle payload", ErrInvalidGitSpec)
	}
	if int64(len(bundleBytes)) > maxBytes {
		return fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(bundleBytes), maxBytes)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-git-unpack-*")
	if err != nil {
		return fmt.Errorf("create unpack temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	bundlePath := filepath.Join(tmpDir, "in.bundle")
	if err := os.WriteFile(bundlePath, bundleBytes, 0o600); err != nil {
		return err
	}

	// Inspect bundle heads BEFORE fetching!
	headsOut, err := runHardenedGit(ctx, repoDir, "bundle", "list-heads", "--", bundlePath)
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
		if headSHA == expectedSHA && gitBundleRefSafe.MatchString(headRef) {
			matchedRef = headRef
			break
		}
	}
	if matchedRef == "" {
		return fmt.Errorf("%w: git bundle does not advertise expected commit %s on a safe ref", ErrInvalidGitSpec, expectedSHA)
	}

	refspec := fmt.Sprintf("+%s:%s", matchedRef, isolatedRef)
	if _, err := runHardenedGit(ctx, repoDir, "fetch", "--no-tags", "--", bundlePath, refspec); err != nil {
		return fmt.Errorf("git fetch bundle: %w", err)
	}
	verifiedSHA, err := resolveCommitSHA(ctx, repoDir, isolatedRef)
	if err != nil {
		return fmt.Errorf("verify isolated ref %s: %w", isolatedRef, err)
	}
	if verifiedSHA != expectedSHA {
		_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", isolatedRef)
		return fmt.Errorf("%w: isolated ref %s resolved to %s != expected %s", ErrInvalidGitSpec, isolatedRef, verifiedSHA, expectedSHA)
	}
	if targetBranch != "" {
		if _, err := runHardenedGit(ctx, repoDir, "checkout", "-B", targetBranch, isolatedRef, "--"); err != nil {
			return fmt.Errorf("checkout %s: %w", targetBranch, err)
		}
	}
	return nil
}

func derivePacketMeshBundleStreamID(swarmID, taskName string, generation int, direction, commitSHA, bundleSHA256 string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00%s\x00%s\x00%s", swarmID, taskName, generation, direction, commitSHA, bundleSHA256)
	sum := h.Sum(nil)
	return fmt.Sprintf("csbundle-%s-%s-g%d-%s",
		sanitizePacketMeshStreamPart(swarmID, "swarm", 12),
		sanitizePacketMeshStreamPart(taskName, "task", 16),
		generation,
		hex.EncodeToString(sum[:8]),
	)
}

func sanitizePacketMeshStreamPart(s, fallback string, maxLen int) string {
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < maxLen; i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return fallback
	}
	return out
}

func resolvePacketAuthorPubKey(specHex string, override ed25519.PublicKey) (ed25519.PublicKey, error) {
	if len(override) > 0 {
		if err := validateEd25519PublicKey(override); err != nil {
			return nil, fmt.Errorf("%w: invalid expected author public key: %v", ErrPacketUntrusted, err)
		}
	}
	trimmedHex := strings.ToLower(strings.TrimSpace(specHex))
	var specPub ed25519.PublicKey
	if trimmedHex != "" {
		raw, err := hex.DecodeString(trimmedHex)
		if err != nil {
			return nil, fmt.Errorf("%w: malformed packet_author_pub_hex: %v", ErrPacketUntrusted, err)
		}
		if err := validateEd25519PublicKey(ed25519.PublicKey(raw)); err != nil {
			return nil, fmt.Errorf("%w: invalid packet_author_pub_hex: %v", ErrPacketUntrusted, err)
		}
		specPub = ed25519.PublicKey(raw)
	}
	if len(override) > 0 && len(specPub) > 0 && !bytes.Equal(override, specPub) {
		return nil, fmt.Errorf("%w: expected author public key does not match CodeSyncSpec packet_author_pub_hex", ErrPacketUntrusted)
	}
	if len(override) > 0 {
		return append(ed25519.PublicKey(nil), override...), nil
	}
	if len(specPub) > 0 {
		return specPub, nil
	}
	return nil, fmt.Errorf("%w: packet_author_pub_hex or ExpectedAuthorPub is required", ErrPacketUntrusted)
}

func resolveExpectedBundleSHA256(specHex, overrideHex string) (string, error) {
	specNorm := strings.ToLower(strings.TrimSpace(specHex))
	overrideNorm := strings.ToLower(strings.TrimSpace(overrideHex))
	if specNorm != "" && !isValidSHA256Hex(specNorm) {
		return "", fmt.Errorf("%w: invalid bundle_sha256 %q", ErrInvalidGitSpec, specHex)
	}
	if overrideNorm != "" && !isValidSHA256Hex(overrideNorm) {
		return "", fmt.Errorf("%w: invalid expected bundle_sha256 %q", ErrInvalidGitSpec, overrideHex)
	}
	if specNorm != "" && overrideNorm != "" && specNorm != overrideNorm {
		return "", fmt.Errorf("%w: expected bundle sha256 %s != spec %s", ErrTransferChecksumMismatch, overrideNorm, specNorm)
	}
	if overrideNorm != "" {
		return overrideNorm, nil
	}
	if specNorm != "" {
		return specNorm, nil
	}
	return "", fmt.Errorf("%w: bundle_sha256 is required for packet_mesh code sync", ErrInvalidGitSpec)
}

func verifyPreFetchedPacketMeshBundle(spec CodeSyncSpec, bundleBytes []byte, overrideBundleSHA string, overrideAuthorPub ed25519.PublicKey, maxBytes int64) ([]byte, error) {
	if len(bundleBytes) == 0 {
		return nil, fmt.Errorf("%w: empty packet_mesh git bundle payload", ErrInvalidGitSpec)
	}
	if int64(len(bundleBytes)) > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(bundleBytes), maxBytes)
	}
	if root := strings.ToLower(strings.TrimSpace(spec.PacketMerkleRoot)); root != "" && !isValidSHA256Hex(root) {
		return nil, fmt.Errorf("%w: invalid packet_merkle_root %q", ErrInvalidGitSpec, spec.PacketMerkleRoot)
	}
	if strings.TrimSpace(spec.PacketAuthorPubHex) != "" || len(overrideAuthorPub) > 0 {
		if _, err := resolvePacketAuthorPubKey(spec.PacketAuthorPubHex, overrideAuthorPub); err != nil {
			return nil, err
		}
	}
	expectedSHA, err := resolveExpectedBundleSHA256(spec.BundleSHA256, overrideBundleSHA)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(bundleBytes)
	actualSHA := hex.EncodeToString(sum[:])
	if actualSHA != expectedSHA {
		return nil, fmt.Errorf("%w: bundle sha256 %s != expected %s", ErrTransferChecksumMismatch, actualSHA, expectedSHA)
	}
	return bundleBytes, nil
}

// PublishBundleToPacketMesh publishes a prepared CodeSync git bundle over a
// PacketMeshFetcher as PacketKindBundle and stamps PacketStreamID,
// PacketMerkleRoot, PacketTotalPackets, PacketAuthorPubHex, and BundleSHA256
// onto the returned CodeSyncSpec.
func PublishBundleToPacketMesh(ctx context.Context, req PublishBundleToPacketMeshRequest) (CodeSyncSpec, error) {
	if req.Prepared == nil {
		return CodeSyncSpec{}, fmt.Errorf("%w: prepared code sync is required", ErrInvalidGitSpec)
	}
	spec := req.Prepared.Spec
	if err := ValidateGitSHA(spec.CommitSHA); err != nil {
		return CodeSyncSpec{}, err
	}
	if spec.BaseSHA != "" {
		if err := ValidateGitSHA(spec.BaseSHA); err != nil {
			return CodeSyncSpec{}, err
		}
	}
	spec.Mode = CodeSyncModePacketMesh
	spec.TransferID = ""

	if len(req.Prepared.BundleBytes) == 0 {
		return spec, nil
	}
	if req.Fetcher == nil {
		return CodeSyncSpec{}, fmt.Errorf("%w: PacketMeshFetcher is required", ErrInvalidGitSpec)
	}
	if len(req.AuthorPriv) != ed25519.PrivateKeySize {
		return CodeSyncSpec{}, fmt.Errorf("%w: valid Ed25519 author private key is required", ErrInvalidGitSpec)
	}
	pub, ok := req.AuthorPriv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return CodeSyncSpec{}, fmt.Errorf("%w: derive author public key", ErrInvalidGitSpec)
	}
	if len(req.AuthorPub) > 0 && !bytes.Equal(req.AuthorPub, pub) {
		return CodeSyncSpec{}, fmt.Errorf("%w: AuthorPub does not match AuthorPriv", ErrPacketUntrusted)
	}

	bundleSum := sha256.Sum256(req.Prepared.BundleBytes)
	bundleHex := hex.EncodeToString(bundleSum[:])
	if specHex := strings.ToLower(strings.TrimSpace(spec.BundleSHA256)); specHex != "" {
		if !isValidSHA256Hex(specHex) {
			return CodeSyncSpec{}, fmt.Errorf("%w: invalid bundle_sha256 %q", ErrInvalidGitSpec, spec.BundleSHA256)
		}
		if specHex != bundleHex {
			return CodeSyncSpec{}, fmt.Errorf("%w: bundle sha256 %s != prepared %s", ErrTransferChecksumMismatch, bundleHex, specHex)
		}
	}
	spec.BundleSHA256 = bundleHex

	authorID := strings.TrimSpace(req.AuthorID)
	if authorID == "" {
		authorID = PacketAuthorID(pub)
	}
	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		direction := strings.TrimSpace(req.Direction)
		if direction == "" {
			direction = CodeSyncDirectionIn
		}
		streamID = derivePacketMeshBundleStreamID(req.SwarmID, req.TaskName, req.Generation, direction, spec.CommitSHA, bundleHex)
	}
	if !validPacketToken(streamID, false) {
		return CodeSyncSpec{}, fmt.Errorf("%w: invalid packet_stream_id %q", ErrInvalidGitSpec, streamID)
	}

	var gen uint64
	if req.Generation > 0 {
		gen = uint64(req.Generation)
	}
	pubRes, err := req.Fetcher.PublishStream(ctx, PublishStreamRequest{
		StreamID:          streamID,
		SwarmID:           req.SwarmID,
		TaskID:            req.TaskName,
		Generation:        gen,
		Kind:              PacketKindBundle,
		MTU:               req.MTU,
		AuthorID:          authorID,
		AuthorPriv:        req.AuthorPriv,
		Payload:           req.Prepared.BundleBytes,
		Peers:             req.Peers,
		LocalOnly:         req.LocalOnly,
		ReplicationFactor: req.ReplicationFactor,
	})
	if err != nil {
		return CodeSyncSpec{}, err
	}
	if !isValidSHA256Hex(strings.ToLower(pubRes.Seal.MerkleRoot)) {
		return CodeSyncSpec{}, fmt.Errorf("%w: publish returned invalid merkle root %q", ErrPacketMerkleProof, pubRes.Seal.MerkleRoot)
	}
	if !strings.EqualFold(pubRes.Seal.TotalSHA256, bundleHex) {
		return CodeSyncSpec{}, fmt.Errorf("%w: published seal sha256 %s != bundle sha256 %s", ErrTransferChecksumMismatch, pubRes.Seal.TotalSHA256, bundleHex)
	}

	spec.PacketStreamID = pubRes.StreamID
	spec.PacketMerkleRoot = strings.ToLower(pubRes.Seal.MerkleRoot)
	spec.PacketTotalPackets = pubRes.TotalPackets
	spec.PacketAuthorPubHex = hex.EncodeToString(pub)
	return spec, nil
}

// FetchBundleFromPacketMesh fetches a PacketKindBundle stream over
// PacketMeshFetcher and verifies exact MerkleRoot, PacketTotalPackets,
// Ed25519 author signature, and BundleSHA256 in memory before returning bytes.
func FetchBundleFromPacketMesh(ctx context.Context, req FetchBundleFromPacketMeshRequest) ([]byte, error) {
	if req.Fetcher == nil {
		return nil, fmt.Errorf("%w: PacketMeshFetcher is required", ErrInvalidGitSpec)
	}
	if mode := strings.TrimSpace(req.Spec.Mode); mode != CodeSyncModePacketMesh {
		return nil, fmt.Errorf("%w: expected mode %q, got %q", ErrInvalidGitSpec, CodeSyncModePacketMesh, mode)
	}
	streamID := strings.TrimSpace(req.Spec.PacketStreamID)
	if streamID == "" || !validPacketToken(streamID, false) {
		return nil, fmt.Errorf("%w: valid packet_stream_id is required", ErrInvalidGitSpec)
	}
	expectedRoot := strings.ToLower(strings.TrimSpace(req.Spec.PacketMerkleRoot))
	if !isValidSHA256Hex(expectedRoot) {
		return nil, fmt.Errorf("%w: valid packet_merkle_root is required", ErrPacketMerkleProof)
	}
	expectedBundleSHA, err := resolveExpectedBundleSHA256(req.Spec.BundleSHA256, req.ExpectedBundleSHA256)
	if err != nil {
		return nil, err
	}
	expectedPub, err := resolvePacketAuthorPubKey(req.Spec.PacketAuthorPubHex, req.ExpectedAuthorPub)
	if err != nil {
		return nil, err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}

	res, err := req.Fetcher.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           req.SwarmID,
		StreamID:          streamID,
		ExpectedAuthorPub: expectedPub,
		ExpectedRoot:      expectedRoot,
		ExpectedTotal:     req.Spec.PacketTotalPackets,
		WaitForSeal:       true,
	})
	if err != nil {
		return nil, err
	}
	if !res.Verified || res.Seal == nil {
		return nil, fmt.Errorf("%w: fetched packet_mesh stream %q is not cryptographically verified", ErrPacketSeal, streamID)
	}
	if res.Seal.Kind != PacketKindBundle {
		return nil, fmt.Errorf("%w: expected packet kind %q, got %q", ErrInvalidGitSpec, PacketKindBundle, res.Seal.Kind)
	}
	if req.Spec.PacketTotalPackets > 0 && res.Seal.TotalPackets != req.Spec.PacketTotalPackets {
		return nil, fmt.Errorf("%w: total_packets %d != expected %d", ErrInvalidGitSpec, res.Seal.TotalPackets, req.Spec.PacketTotalPackets)
	}
	if !strings.EqualFold(res.Seal.MerkleRoot, expectedRoot) {
		return nil, fmt.Errorf("%w: seal merkle_root %s != expected %s", ErrPacketMerkleProof, res.Seal.MerkleRoot, expectedRoot)
	}
	if len(res.Payload) == 0 {
		return nil, fmt.Errorf("%w: empty bundle payload for stream %q", ErrInvalidGitSpec, streamID)
	}
	if int64(len(res.Payload)) > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(res.Payload), maxBytes)
	}
	if !strings.EqualFold(res.Seal.TotalSHA256, expectedBundleSHA) {
		return nil, fmt.Errorf("%w: seal sha256 %s != expected %s", ErrTransferChecksumMismatch, res.Seal.TotalSHA256, expectedBundleSHA)
	}
	sum := sha256.Sum256(res.Payload)
	actualSHA := hex.EncodeToString(sum[:])
	if actualSHA != expectedBundleSHA {
		return nil, fmt.Errorf("%w: fetched bundle sha256 %s != expected %s", ErrTransferChecksumMismatch, actualSHA, expectedBundleSHA)
	}
	return res.Payload, nil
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

func gitRefSwarmID(refName string) string {
	parts := strings.Split(refName, "/")
	if len(parts) < 3 || parts[0] != "refs" || parts[1] != "nectere" {
		return ""
	}
	if parts[2] == "tmp" {
		return ""
	}
	if parts[2] == "in" {
		if len(parts) < 4 {
			return ""
		}
		return parts[3]
	}
	return parts[2]
}

func swarmIDTimestamp(swarmID string) (time.Time, bool) {
	m := swarmIDTimestampRe.FindStringSubmatch(swarmID)
	if len(m) != 2 {
		return time.Time{}, false
	}
	ts, err := time.Parse("20060102-150405", m[1])
	if err != nil {
		return time.Time{}, false
	}
	return ts.UTC(), true
}

// SweepOrphanGitRefs prunes stale refs/nectere/* refs older than ttl relative to now
// (local refs and optionally matching or remote-only expired disjoint refs).
func SweepOrphanGitRefs(ctx context.Context, repoDir, remoteName string, ttl time.Duration, now time.Time) ([]string, error) {
	return SweepOrphanGitRefsWithActive(ctx, repoDir, remoteName, ttl, now, nil)
}

// SweepOrphanGitRefsWithActive prunes stale refs/nectere/* refs older than ttl relative to now
// while preserving any ref whose swarm ID is present in activeSwarmIDs. When remoteName is set,
// it also removes expired remote-only disjoint refs whose swarm ID encodes a UTC timestamp.
func SweepOrphanGitRefsWithActive(ctx context.Context, repoDir, remoteName string, ttl time.Duration, now time.Time, activeSwarmIDs map[string]bool) ([]string, error) {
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
	localDeleted := make(map[string]bool)
	localCandidates := make(map[string]bool)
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
		if !strings.HasPrefix(refName, "refs/nectere/") {
			continue
		}
		if sid := gitRefSwarmID(refName); sid != "" && activeSwarmIDs[sid] {
			continue
		}
		if _, err := runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", refName); err == nil {
			deleted = append(deleted, refName)
			localDeleted[refName] = true
		}
		if remoteName != "" && ValidateGitRefName(refName) == nil {
			localCandidates[refName] = true
		}
	}
	if remoteName != "" {
		var remoteDeleteSpecs []string
		if lsOut, lsErr := runHardenedGit(ctx, repoDir, "ls-remote", "--", remoteName, "refs/nectere/*"); lsErr == nil {
			for _, line := range strings.Split(lsOut, "\n") {
				fields := strings.Fields(strings.TrimSpace(line))
				if len(fields) != 2 {
					continue
				}
				refName := fields[1]
				if ValidateGitRefName(refName) != nil {
					continue
				}
				if localCandidates[refName] {
					remoteDeleteSpecs = append(remoteDeleteSpecs, ":"+refName)
					continue
				}
				sid := gitRefSwarmID(refName)
				if sid == "" || activeSwarmIDs[sid] {
					continue
				}
				ts, ok := swarmIDTimestamp(sid)
				if !ok || ts.Unix() > cutoff {
					continue
				}
				remoteDeleteSpecs = append(remoteDeleteSpecs, ":"+refName)
			}
		}
		const batchSize = 40
		for i := 0; i < len(remoteDeleteSpecs); i += batchSize {
			end := min(i+batchSize, len(remoteDeleteSpecs))
			args := append([]string{"push", "--", remoteName}, remoteDeleteSpecs[i:end]...)
			if _, pushErr := runHardenedGit(ctx, repoDir, args...); pushErr == nil {
				for _, spec := range remoteDeleteSpecs[i:end] {
					refName := strings.TrimPrefix(spec, ":")
					if !localDeleted[refName] {
						deleted = append(deleted, "remote:"+refName)
					}
				}
			}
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

func sanitizeSyncExcludePaths(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, err := sanitizeSyncScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		if canon == "." {
			return nil, errors.New("exclude_paths cannot exclude entire repository (\".\")")
		}
		if _, ok := seen[canon]; !ok {
			seen[canon] = struct{}{}
			out = append(out, canon)
		}
	}
	sort.Strings(out)
	return out, nil
}

func filterOutExcludedSyncPaths(paths, excludePrefixes []string) []string {
	if len(paths) == 0 || len(excludePrefixes) == 0 {
		return paths
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		excluded := false
		for _, ex := range excludePrefixes {
			if p == ex || strings.HasPrefix(p, ex+"/") {
				excluded = true
				break
			}
		}
		if !excluded {
			out = append(out, p)
		}
	}
	return out
}

func snapshotScopeForFilteredDirty(cleanScoped, matchedDirty, cleanExcluded []string) []string {
	if len(cleanExcluded) == 0 {
		return cleanScoped
	}
	for _, p := range matchedDirty {
		if strings.ContainsAny(p, "*?[{") {
			// Fall back to cleanScoped only if any glob-containing dirty path could be broadened.
			return cleanScoped
		}
	}
	return matchedDirty
}

// PrepareWorkspaceSnapshotRequest configures a fail-closed, non-mutating workspace
// snapshot across either ScopedPaths or the full workspace (when ScopedPaths is empty),
// never mutating parent HEAD or .git/index.
type PrepareWorkspaceSnapshotRequest struct {
	Mode                     string // "none" | "git_bundle" (default) | "git_ref"
	RepoDir                  string
	SwarmID                  string
	TaskName                 string
	Generation               int
	Direction                string // "in" (default) | "out"
	PeerTips                 []string
	ScopedPaths              []string // empty defaults to "." (whole workspace, subject to ExcludePaths)
	ExcludePaths             []string // repo-relative path prefixes excluded from dirty checks and snapshots
	ExcludeDefaultArtifacts  bool     // when true, appends DefaultArtifactExcludePaths (bin/, dist/, sidecars/)
	AutoCheckpoint           bool     // opt-in for dirty ScopedPaths snapshot
	AutoCheckpointWorkspace  bool     // opt-in for dirty full-workspace snapshot when ScopedPaths is empty
	CheckpointMessage        string
	MaxBundleBytes           int64
	LocalGitRemote           string
	PeerSupportsGitRefRemote bool
	DisableGitRefFallback    bool
}

// PrepareWorkspaceSnapshot packages uncommitted and committed repository state
// without touching RepoDir's HEAD, .git/index, or working tree. Fails closed with
// ErrDirtyWorktree when dirty non-excluded files exist without checkpoint opt-in.
func PrepareWorkspaceSnapshot(ctx context.Context, req PrepareWorkspaceSnapshotRequest) (*PreparedCodeSync, error) {
	exclude := append([]string(nil), req.ExcludePaths...)
	if req.ExcludeDefaultArtifacts {
		exclude = append(exclude, DefaultArtifactExcludePaths...)
	}
	autoCP := req.AutoCheckpointWorkspace
	if len(req.ScopedPaths) > 0 {
		autoCP = req.AutoCheckpoint || req.AutoCheckpointWorkspace
	}
	return PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:                     req.Mode,
		RepoDir:                  req.RepoDir,
		SwarmID:                  req.SwarmID,
		TaskName:                 req.TaskName,
		Generation:               req.Generation,
		Direction:                req.Direction,
		PeerTips:                 req.PeerTips,
		ScopedPaths:              req.ScopedPaths,
		ExcludePaths:             exclude,
		AutoCheckpoint:           autoCP,
		NonMutatingCheckpoint:    true,
		CheckpointMessage:        req.CheckpointMessage,
		MaxBundleBytes:           req.MaxBundleBytes,
		LocalGitRemote:           req.LocalGitRemote,
		PeerSupportsGitRefRemote: req.PeerSupportsGitRefRemote,
		DisableGitRefFallback:    req.DisableGitRefFallback,
	})
}

func sanitizeMultiRepoRelMount(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty rel_mount")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", fmt.Errorf("invalid rel_mount %q: contains NUL byte", raw)
	}
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "file://") || strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return "", fmt.Errorf("invalid rel_mount %q: absolute or URI paths are forbidden", raw)
	}
	if len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return "", fmt.Errorf("invalid rel_mount %q: drive-qualified paths are forbidden", raw)
	}
	slash := strings.ReplaceAll(s, `\`, "/")
	segs := strings.Split(slash, "/")
	cleanSegs := make([]string, 0, len(segs))
	for _, seg := range segs {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." || seg == ".git" || strings.ContainsAny(seg, "*?[{") {
			return "", fmt.Errorf("invalid rel_mount %q: forbidden path segment %q", raw, seg)
		}
		cleanSegs = append(cleanSegs, seg)
	}
	if len(cleanSegs) == 0 {
		return "", fmt.Errorf("invalid rel_mount %q: resolves to workspace root", raw)
	}
	return strings.Join(cleanSegs, "/"), nil
}

// MultiRepoSyncEntry configures one repository packaged in PrepareMultiRepoCodeSync.
type MultiRepoSyncEntry struct {
	RelMount                 string // relative mount dir under remote ws/ (defaults to filepath.Base(RepoDir))
	Mode                     string
	RepoDir                  string
	PeerTips                 []string
	ScopedPaths              []string
	ExcludePaths             []string
	ExcludeDefaultArtifacts  bool
	AutoCheckpoint           bool
	AutoCheckpointWorkspace  bool
	CheckpointMessage        string
	MaxBundleBytes           int64
	LocalGitRemote           string
	PeerSupportsGitRefRemote bool
	DisableGitRefFallback    bool
}

// PrepareMultiRepoCodeSyncRequest configures sender-side multi-repository packaging.
type PrepareMultiRepoCodeSyncRequest struct {
	SwarmID    string
	TaskName   string
	Generation int
	Direction  string // "in" (default) | "out"
	Entries    []MultiRepoSyncEntry
}

// PreparedMultiRepoSyncEntry pairs a normalized mount path with its PreparedCodeSync.
type PreparedMultiRepoSyncEntry struct {
	RelMount string
	RepoDir  string
	Prepared *PreparedCodeSync
}

// PreparedMultiRepoCodeSync holds ordered per-repo CodeSyncSpecs and bundle payloads.
type PreparedMultiRepoCodeSync struct {
	Specs   []CodeSyncSpec
	Entries []PreparedMultiRepoSyncEntry
}

// PrepareMultiRepoCodeSync packages one or more git repositories (e.g. nectere
// plus sibling ../nexum) without mutating any repository HEAD or .git/index.
func PrepareMultiRepoCodeSync(ctx context.Context, req PrepareMultiRepoCodeSyncRequest) (*PreparedMultiRepoCodeSync, error) {
	if len(req.Entries) == 0 {
		return nil, fmt.Errorf("%w: multi-repo code sync requires at least one entry", ErrInvalidGitSpec)
	}
	dir := strings.TrimSpace(req.Direction)
	if dir == "" {
		dir = CodeSyncDirectionIn
	}
	if _, err := BuildDisjointRefName(req.SwarmID, req.TaskName, req.Generation, dir); err != nil {
		return nil, err
	}

	normMounts := make([]string, len(req.Entries))
	for i, entry := range req.Entries {
		if strings.TrimSpace(entry.RepoDir) == "" {
			return nil, fmt.Errorf("%w: entry[%d] repo_dir is required", ErrInvalidGitSpec, i)
		}
		rawMount := strings.TrimSpace(entry.RelMount)
		if rawMount == "" {
			rawMount = filepath.Base(filepath.Clean(entry.RepoDir))
		}
		cleanMount, err := sanitizeMultiRepoRelMount(rawMount)
		if err != nil {
			return nil, fmt.Errorf("%w: entry[%d]: %v", ErrInvalidGitSpec, i, err)
		}
		for j := 0; j < i; j++ {
			if syncPathsOverlap(normMounts[j], cleanMount) {
				return nil, fmt.Errorf("%w: overlapping rel_mount paths %q and %q", ErrInvalidGitSpec, normMounts[j], cleanMount)
			}
		}
		normMounts[i] = cleanMount
	}

	out := &PreparedMultiRepoCodeSync{
		Specs:   make([]CodeSyncSpec, 0, len(req.Entries)),
		Entries: make([]PreparedMultiRepoSyncEntry, 0, len(req.Entries)),
	}
	for i, entry := range req.Entries {
		prep, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
			Mode:                     entry.Mode,
			RepoDir:                  entry.RepoDir,
			SwarmID:                  req.SwarmID,
			TaskName:                 req.TaskName,
			Generation:               req.Generation,
			Direction:                dir,
			PeerTips:                 entry.PeerTips,
			ScopedPaths:              entry.ScopedPaths,
			ExcludePaths:             entry.ExcludePaths,
			ExcludeDefaultArtifacts:  entry.ExcludeDefaultArtifacts,
			AutoCheckpoint:           entry.AutoCheckpoint,
			AutoCheckpointWorkspace:  entry.AutoCheckpointWorkspace,
			CheckpointMessage:        entry.CheckpointMessage,
			MaxBundleBytes:           entry.MaxBundleBytes,
			LocalGitRemote:           entry.LocalGitRemote,
			PeerSupportsGitRefRemote: entry.PeerSupportsGitRefRemote,
			DisableGitRefFallback:    entry.DisableGitRefFallback,
		})
		if err != nil {
			return nil, fmt.Errorf("prepare multi-repo entry %q: %w", normMounts[i], err)
		}
		prep.Spec.RelMount = normMounts[i]
		out.Specs = append(out.Specs, prep.Spec)
		out.Entries = append(out.Entries, PreparedMultiRepoSyncEntry{
			RelMount: normMounts[i],
			RepoDir:  entry.RepoDir,
			Prepared: prep,
		})
	}
	return out, nil
}

// MultiRepoApplyEntry configures one repository mount in ApplyMultiRepoCodeSync.
type MultiRepoApplyEntry struct {
	RelMount       string // relative mount under WorkspaceRoot (defaults to Spec.RelMount or filepath.Base(RepoDir))
	RepoDir        string // base local git repository checkout
	Spec           CodeSyncSpec
	BundleBytes    []byte
	TargetBranch   string
	MaxBundleBytes int64
	LocalGitRemote string
}

// ApplyMultiRepoCodeSyncRequest configures receiver-side multi-repo unpack and optional
// transient go.work generation under WorkspaceRoot.
type ApplyMultiRepoCodeSyncRequest struct {
	WorkspaceRoot    string // parent workspace dir holding <RelMount>/ detached worktrees + go.work
	SwarmID          string
	TaskName         string
	Generation       int
	Entries          []MultiRepoApplyEntry
	WriteGoWork      bool                       // explicitly write transient <WorkspaceRoot>/go.work
	SkipGoWork       bool                       // disable go.work generation even with >=2 Go modules
	ExtraReplaces    map[string]string          // optional module -> path replaces for non-workspace modules
	OverlayBaseCache *worktree.OverlayBaseCache // optional shared immutable lowerdir cache for fuse-overlayfs mounts
	BackendMode      string                     // optional worktree backend override: auto | overlay | worktree
}

// AppliedMultiRepoMount describes one materialized repository directory.
type AppliedMultiRepoMount struct {
	RelMount       string
	BaseRepoDir    string
	MountDir       string
	RepoFP         string
	CommitSHA      string
	Worktree       bool
	Backend        string
	OverlaySlotDir string
	ReleaseBase    func()
}

// AppliedMultiRepoCodeSync describes the materialized multi-repo workspace and optional go.work.
type AppliedMultiRepoCodeSync struct {
	WorkspaceRoot string
	GoWorkPath    string
	Mounts        []AppliedMultiRepoMount
}

// ApplyMultiRepoCodeSync unpacks one or more CodeSyncSpecs into isolated detached worktrees
// under WorkspaceRoot/<RelMount> (or directly into RepoDir when WorkspaceRoot is empty),
// verifies fingerprints and commit SHAs fail-closed (rolling back all created worktrees
// on any error), and materializes a transient go.work overriding local replace directives
// without dirtying any tracked go.mod.
func ApplyMultiRepoCodeSync(ctx context.Context, req ApplyMultiRepoCodeSyncRequest) (*AppliedMultiRepoCodeSync, error) {
	if len(req.Entries) == 0 {
		return nil, fmt.Errorf("%w: multi-repo apply requires at least one entry", ErrInvalidGitSpec)
	}
	if err := validateGitRefComponents(req.SwarmID, req.TaskName, req.Generation); err != nil {
		return nil, err
	}

	wsRoot := strings.TrimSpace(req.WorkspaceRoot)
	if wsRoot != "" {
		if abs, err := filepath.Abs(wsRoot); err == nil {
			wsRoot = filepath.Clean(abs)
		} else {
			wsRoot = filepath.Clean(wsRoot)
		}
	}

	normMounts := make([]string, len(req.Entries))
	for i, entry := range req.Entries {
		if strings.TrimSpace(entry.RepoDir) == "" {
			return nil, fmt.Errorf("%w: entry[%d] repo_dir is required", ErrInvalidGitSpec, i)
		}
		if wsRoot != "" {
			rawMount := strings.TrimSpace(entry.RelMount)
			if rawMount == "" {
				rawMount = strings.TrimSpace(entry.Spec.RelMount)
			}
			if rawMount == "" {
				rawMount = filepath.Base(filepath.Clean(entry.RepoDir))
			}
			cleanMount, err := sanitizeMultiRepoRelMount(rawMount)
			if err != nil {
				return nil, fmt.Errorf("%w: entry[%d]: %v", ErrInvalidGitSpec, i, err)
			}
			for j := 0; j < i; j++ {
				if syncPathsOverlap(normMounts[j], cleanMount) {
					return nil, fmt.Errorf("%w: overlapping rel_mount paths %q and %q", ErrInvalidGitSpec, normMounts[j], cleanMount)
				}
			}
			normMounts[i] = cleanMount
		}
	}

	applied := &AppliedMultiRepoCodeSync{
		WorkspaceRoot: wsRoot,
		Mounts:        make([]AppliedMultiRepoMount, 0, len(req.Entries)),
	}
	rollback := func() {
		CleanupAppliedMultiRepoWorktrees(applied)
	}

	for i, entry := range req.Entries {
		baseRepoDir := filepath.Clean(strings.TrimSpace(entry.RepoDir))
		if abs, err := filepath.Abs(baseRepoDir); err == nil {
			baseRepoDir = filepath.Clean(abs)
		}
		localFP, fpErr := ComputeRepoFingerprint(ctx, baseRepoDir)
		if fpErr != nil {
			rollback()
			return nil, fmt.Errorf("compute repo fingerprint for %s: %w", baseRepoDir, fpErr)
		}
		if wantFP := strings.TrimSpace(entry.Spec.RepoFingerprint); wantFP != "" && localFP != wantFP {
			rollback()
			return nil, fmt.Errorf("%w: repo fingerprint mismatch for %s: local=%s incoming=%s", ErrInvalidGitSpec, baseRepoDir, localFP, wantFP)
		}

		mountDir := baseRepoDir
		isWT := false
		backendUsed := worktree.BackendWorktree
		overlaySlotDir := ""
		var releaseBase func()
		specMode := strings.TrimSpace(entry.Spec.Mode)
		hasSync := specMode != "" && specMode != CodeSyncModeNone
		overlayApplied := false

		if wsRoot != "" {
			mountDir = filepath.Join(wsRoot, filepath.FromSlash(normMounts[i]))
			isWT = true
			effBackend := worktree.ResolveBackendMode()
			if strings.TrimSpace(req.BackendMode) != "" {
				effBackend = worktree.NormalizeBackendMode(req.BackendMode)
			}
			if req.OverlayBaseCache != nil && effBackend != worktree.BackendWorktree && strings.TrimSpace(entry.TargetBranch) == "" {
				targetSHA := ""
				isoRefToClean := ""
				if hasSync {
					if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
						RepoDir:        baseRepoDir,
						SwarmID:        req.SwarmID,
						TaskName:       req.TaskName,
						Generation:     req.Generation,
						Spec:           entry.Spec,
						BundleBytes:    entry.BundleBytes,
						TargetBranch:   "",
						MaxBundleBytes: entry.MaxBundleBytes,
						LocalGitRemote: entry.LocalGitRemote,
					}); err != nil {
						rollback()
						return nil, fmt.Errorf("apply code_sync for mount %q: %w", normMounts[i], err)
					}
					targetSHA = entry.Spec.CommitSHA
					if isoRef, rErr := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation); rErr == nil {
						isoRefToClean = isoRef
					}
				} else {
					var err error
					targetSHA, err = resolveCommitSHA(ctx, baseRepoDir, "HEAD")
					if err != nil {
						rollback()
						return nil, fmt.Errorf("resolve base HEAD for mount %q: %w", normMounts[i], err)
					}
				}
				slotDir := filepath.Join(filepath.Dir(wsRoot), "overlay-slots", fmt.Sprintf("m-%02d-%s", i, sanitizeIDToken(normMounts[i])))
				ovRes, ovErr := worktree.ProvisionOverlayGitWorktree(ctx, worktree.ProvisionOverlayWorktreeRequest{
					BaseRepoDir:   baseRepoDir,
					RepoFP:        localFP,
					CommitSHA:     targetSHA,
					SlotDir:       slotDir,
					MergedDir:     mountDir,
					GitFlags:      worktree.UntrustedGitFlags,
					AllowSymlinks: false,
					LockCommonGitDir: func(lctx context.Context) (func(), error) {
						return lockGitCommonDir(lctx, baseRepoDir)
					},
					BaseCache: req.OverlayBaseCache,
				})
				if isoRefToClean != "" {
					if uLock, lErr := lockGitCommonDir(ctx, baseRepoDir); lErr == nil {
						_, _ = runHardenedGit(ctx, baseRepoDir, "update-ref", "-d", "--", isoRefToClean)
						uLock()
					}
				}
				if ovErr == nil {
					backendUsed = worktree.BackendOverlay
					overlaySlotDir = ovRes.SlotDir
					releaseBase = ovRes.ReleaseBase
					overlayApplied = true
				} else if effBackend == worktree.BackendOverlay {
					rollback()
					return nil, fmt.Errorf("provision fuse-overlayfs mount %q: %w", normMounts[i], ovErr)
				}
			}
			if !overlayApplied {
				unlock, err := lockGitCommonDir(ctx, baseRepoDir)
				if err != nil {
					rollback()
					return nil, fmt.Errorf("lock base repo %s: %w", baseRepoDir, err)
				}
				baseHeadSHA, err := resolveCommitSHA(ctx, baseRepoDir, "HEAD")
				if err == nil {
					err = os.MkdirAll(filepath.Dir(mountDir), 0o700)
				}
				if err == nil {
					_, err = runHardenedGit(ctx, baseRepoDir, "worktree", "add", "--detach", "--", mountDir, baseHeadSHA)
				}
				unlock()
				if err != nil {
					_ = os.RemoveAll(mountDir)
					rollback()
					return nil, fmt.Errorf("create detached worktree %s: %w", mountDir, err)
				}
			}
		}

		mountRec := AppliedMultiRepoMount{
			RelMount:       normMounts[i],
			BaseRepoDir:    baseRepoDir,
			MountDir:       mountDir,
			RepoFP:         localFP,
			Worktree:       isWT,
			Backend:        backendUsed,
			OverlaySlotDir: overlaySlotDir,
			ReleaseBase:    releaseBase,
		}
		applied.Mounts = append(applied.Mounts, mountRec)

		if hasSync && !overlayApplied {
			if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
				RepoDir:        mountDir,
				SwarmID:        req.SwarmID,
				TaskName:       req.TaskName,
				Generation:     req.Generation,
				Spec:           entry.Spec,
				BundleBytes:    entry.BundleBytes,
				TargetBranch:   entry.TargetBranch,
				MaxBundleBytes: entry.MaxBundleBytes,
				LocalGitRemote: entry.LocalGitRemote,
			}); err != nil {
				rollback()
				return nil, fmt.Errorf("apply code_sync for mount %q: %w", normMounts[i], err)
			}
			if isWT && strings.TrimSpace(entry.TargetBranch) == "" {
				if _, err := runHardenedGit(ctx, mountDir, "checkout", "--detach", entry.Spec.CommitSHA, "--"); err != nil {
					rollback()
					return nil, fmt.Errorf("checkout synced commit %s in mount %q: %w", entry.Spec.CommitSHA, normMounts[i], err)
				}
				resolvedHead, err := resolveCommitSHA(ctx, mountDir, "HEAD")
				if err != nil || resolvedHead != entry.Spec.CommitSHA {
					rollback()
					return nil, fmt.Errorf("verify mount %q HEAD=%s (want %s): %v", normMounts[i], resolvedHead, entry.Spec.CommitSHA, err)
				}
				if isoRef, rErr := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation); rErr == nil && isoRef != "" {
					if uLock, lErr := lockGitCommonDir(ctx, mountDir); lErr == nil {
						_, _ = runHardenedGit(ctx, mountDir, "update-ref", "-d", "--", isoRef)
						uLock()
					}
				}
			}
		}
		headSHA, err := resolveCommitSHA(ctx, mountDir, "HEAD")
		if err != nil {
			rollback()
			return nil, fmt.Errorf("resolve final HEAD for mount %q: %w", normMounts[i], err)
		}
		applied.Mounts[len(applied.Mounts)-1].CommitSHA = headSHA
	}

	if wsRoot != "" && !req.SkipGoWork {
		var goModDirs []string
		hasLocalReplace := false
		for _, m := range applied.Mounts {
			goModPath := filepath.Join(m.MountDir, "go.mod")
			if st, err := os.Stat(goModPath); err == nil && !st.IsDir() {
				goModDirs = append(goModDirs, m.MountDir)
				if parsed, pErr := parseGoModInfo(goModPath); pErr == nil && len(parsed.localReplaces) > 0 {
					hasLocalReplace = true
				}
			}
		}
		if len(goModDirs) > 0 && (req.WriteGoWork || len(goModDirs) >= 2 || len(req.ExtraReplaces) > 0 || hasLocalReplace) {
			res, err := WriteTransientGoWork(wsRoot, goModDirs, req.ExtraReplaces)
			if err != nil {
				rollback()
				return nil, fmt.Errorf("write transient go.work: %w", err)
			}
			applied.GoWorkPath = res.GoWorkPath
		}
	}
	return applied, nil
}

// CleanupAppliedMultiRepoWorktrees removes detached git worktrees and transient go.work
// artifacts materialized by ApplyMultiRepoCodeSync without mutating base checkouts.
func CleanupAppliedMultiRepoWorktrees(applied *AppliedMultiRepoCodeSync) {
	if applied == nil {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, m := range applied.Mounts {
		if !m.Worktree || strings.TrimSpace(m.MountDir) == "" {
			continue
		}
		wtPath := filepath.Clean(m.MountDir)
		baseRepo := strings.TrimSpace(m.BaseRepoDir)
		if m.Backend == worktree.BackendOverlay {
			var lockFn func(context.Context) (func(), error)
			if baseRepo != "" {
				lockFn = func(lctx context.Context) (func(), error) {
					return lockGitCommonDir(lctx, baseRepo)
				}
			}
			_ = worktree.TeardownOverlayGitWorktree(cleanCtx, worktree.TeardownOverlayWorktreeRequest{
				BaseRepoDir:      baseRepo,
				SlotDir:          m.OverlaySlotDir,
				MergedDir:        wtPath,
				GitFlags:         worktree.UntrustedGitFlags,
				LockCommonGitDir: lockFn,
				ReleaseBase:      m.ReleaseBase,
			})
			continue
		}
		if baseRepo != "" {
			if unlock, err := lockGitCommonDir(cleanCtx, baseRepo); err == nil {
				if _, rErr := runHardenedGit(cleanCtx, baseRepo, "worktree", "remove", "--force", "--", wtPath); rErr != nil {
					_ = os.RemoveAll(wtPath)
					_, _ = runHardenedGit(cleanCtx, baseRepo, "worktree", "prune")
				}
				unlock()
			} else {
				_ = os.RemoveAll(wtPath)
			}
		} else {
			_ = os.RemoveAll(wtPath)
		}
	}
	if strings.TrimSpace(applied.WorkspaceRoot) != "" {
		_ = os.Remove(filepath.Join(filepath.Dir(filepath.Clean(applied.WorkspaceRoot)), "overlay-slots"))
	}
	if strings.TrimSpace(applied.GoWorkPath) != "" {
		_ = os.Remove(applied.GoWorkPath)
		_ = os.Remove(applied.GoWorkPath + ".sum")
	}
	if wsRoot := strings.TrimSpace(applied.WorkspaceRoot); wsRoot != "" {
		_ = os.Remove(filepath.Join(wsRoot, "go.work"))
		_ = os.Remove(filepath.Join(wsRoot, "go.work.sum"))
		_ = os.Remove(wsRoot)
		_ = os.Remove(filepath.Dir(wsRoot))
	}
}

// TransientGoWorkResult summarizes a generated transient go.work workspace file.
type TransientGoWorkResult struct {
	GoWorkPath         string
	GoVersion          string
	UsedModules        []string
	ModuleNames        map[string]string
	OverriddenReplaces []string
}

type parsedGoModReplace struct {
	oldMod    string
	newTarget string
}

type parsedGoMod struct {
	modulePath    string
	goVersion     string
	localReplaces []parsedGoModReplace
}

// WriteTransientGoWork writes a transient go.work file inside workDir (outside tracked git
// repositories) referencing all Go modules in moduleDirs, overriding local absolute or
// sibling relative replace directives (such as ../nexum or /abs/path/nexum) in go.mod
// without modifying or dirtying any tracked go.mod file.
func WriteTransientGoWork(workDir string, moduleDirs []string, extraReplaces map[string]string) (*TransientGoWorkResult, error) {
	workDir = strings.TrimSpace(workDir)
	if workDir == "" {
		return nil, fmt.Errorf("%w: work_dir is required for go.work", ErrInvalidGitSpec)
	}
	absWorkDir, err := filepath.Abs(workDir)
	if err != nil {
		return nil, fmt.Errorf("resolve go.work dir %q: %w", workDir, err)
	}
	absWorkDir = filepath.Clean(absWorkDir)
	if err := os.MkdirAll(absWorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("create go.work dir %q: %w", absWorkDir, err)
	}

	candidates := moduleDirs
	if len(candidates) == 0 {
		if entries, err := os.ReadDir(absWorkDir); err == nil {
			for _, e := range entries {
				if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
					candidates = append(candidates, filepath.Join(absWorkDir, e.Name()))
				}
			}
		}
	}

	seenDirs := make(map[string]struct{}, len(candidates))
	validDirs := make([]string, 0, len(candidates))
	moduleNames := make(map[string]string, len(candidates))
	dirByMod := make(map[string]string, len(candidates))
	var parsedList []parsedGoMod
	maxGoVer := "1.26.0"
	hasExplicitGoVer := false

	for _, rawDir := range candidates {
		trimmed := strings.TrimSpace(rawDir)
		if trimmed == "" {
			continue
		}
		absDir, aErr := filepath.Abs(trimmed)
		if aErr != nil {
			continue
		}
		absDir = filepath.Clean(absDir)
		if _, dup := seenDirs[absDir]; dup {
			continue
		}
		goModPath := filepath.Join(absDir, "go.mod")
		st, sErr := os.Stat(goModPath)
		if sErr != nil || st.IsDir() {
			continue
		}
		parsed, pErr := parseGoModInfo(goModPath)
		if pErr != nil {
			return nil, fmt.Errorf("parse %s: %w", goModPath, pErr)
		}
		seenDirs[absDir] = struct{}{}
		validDirs = append(validDirs, absDir)
		if parsed.modulePath != "" {
			moduleNames[absDir] = parsed.modulePath
			if _, exists := dirByMod[parsed.modulePath]; !exists {
				dirByMod[parsed.modulePath] = absDir
			}
		}
		if parsed.goVersion != "" {
			if !hasExplicitGoVer || compareGoVersions(parsed.goVersion, maxGoVer) > 0 {
				maxGoVer = parsed.goVersion
				hasExplicitGoVer = true
			}
		}
		parsedList = append(parsedList, parsed)
	}
	if len(validDirs) == 0 {
		return nil, fmt.Errorf("%w: no Go module directories with go.mod found under %s", ErrInvalidGitSpec, absWorkDir)
	}
	sort.Strings(validDirs)

	usedModules := make([]string, 0, len(validDirs))
	for _, absDir := range validDirs {
		usedModules = append(usedModules, formatGoWorkPath(absWorkDir, absDir))
	}

	overriddenSet := make(map[string]struct{})
	replaceLines := make(map[string]string)

	for _, parsed := range parsedList {
		for _, rep := range parsed.localReplaces {
			if _, inWorkspace := dirByMod[rep.oldMod]; inWorkspace {
				// Workspace `use (...)` resolves this module directly to the mounted worktree,
				// overriding go.mod's local replace without dirtying tracked go.mod.
				overriddenSet[rep.oldMod] = struct{}{}
				continue
			}
			if target, ok := extraReplaces[rep.oldMod]; ok && strings.TrimSpace(target) != "" {
				resolved, rErr := resolveGoWorkReplaceTarget(absWorkDir, target)
				if rErr != nil {
					return nil, rErr
				}
				replaceLines[rep.oldMod] = resolved
				overriddenSet[rep.oldMod] = struct{}{}
			}
		}
	}
	for mod, target := range extraReplaces {
		mod = strings.TrimSpace(mod)
		target = strings.TrimSpace(target)
		if mod == "" || target == "" {
			continue
		}
		if _, inWorkspace := dirByMod[mod]; inWorkspace {
			// Go forbids unversioned `replace` of a workspace `use` module; `use` already wins.
			overriddenSet[mod] = struct{}{}
			continue
		}
		resolved, rErr := resolveGoWorkReplaceTarget(absWorkDir, target)
		if rErr != nil {
			return nil, rErr
		}
		replaceLines[mod] = resolved
		overriddenSet[mod] = struct{}{}
	}

	overridden := make([]string, 0, len(overriddenSet))
	for mod := range overriddenSet {
		overridden = append(overridden, mod)
	}
	sort.Strings(overridden)

	var b strings.Builder
	b.WriteString("// Code generated by Nectere transient workspace materializer; DO NOT COMMIT.\n")
	fmt.Fprintf(&b, "go %s\n\n", maxGoVer)
	b.WriteString("use (\n")
	for _, u := range usedModules {
		fmt.Fprintf(&b, "\t%s\n", u)
	}
	b.WriteString(")\n")
	if len(replaceLines) > 0 {
		mods := make([]string, 0, len(replaceLines))
		for mod := range replaceLines {
			mods = append(mods, mod)
		}
		sort.Strings(mods)
		b.WriteString("\nreplace (\n")
		for _, mod := range mods {
			fmt.Fprintf(&b, "\t%s => %s\n", mod, replaceLines[mod])
		}
		b.WriteString(")\n")
	}

	goWorkPath := filepath.Join(absWorkDir, "go.work")
	tmp, err := os.CreateTemp(absWorkDir, ".go.work.tmp-*")
	if err != nil {
		return nil, fmt.Errorf("create temp go.work: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(b.String()); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, goWorkPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("install transient go.work: %w", err)
	}

	return &TransientGoWorkResult{
		GoWorkPath:         goWorkPath,
		GoVersion:          maxGoVer,
		UsedModules:        usedModules,
		ModuleNames:        moduleNames,
		OverriddenReplaces: overridden,
	}, nil
}

func formatGoWorkPath(absWorkDir, absTarget string) string {
	rel, err := filepath.Rel(absWorkDir, absTarget)
	if err == nil && rel != "" && rel != "." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != ".." {
		return "./" + filepath.ToSlash(rel)
	}
	return filepath.Clean(absTarget)
}

func resolveGoWorkReplaceTarget(absWorkDir, rawTarget string) (string, error) {
	t := strings.TrimSpace(rawTarget)
	if t == "" {
		return "", fmt.Errorf("%w: empty go.work replace target", ErrInvalidGitSpec)
	}
	absTarget, err := filepath.Abs(t)
	if err != nil {
		return "", fmt.Errorf("%w: resolve go.work replace target %q: %v", ErrInvalidGitSpec, t, err)
	}
	absTarget = filepath.Clean(absTarget)
	return formatGoWorkPath(absWorkDir, absTarget), nil
}

func parseGoModInfo(goModPath string) (parsedGoMod, error) {
	raw, err := os.ReadFile(goModPath)
	if err != nil {
		return parsedGoMod{}, err
	}
	var res parsedGoMod
	inReplaceBlock := false
	for _, rawLine := range strings.Split(string(raw), "\n") {
		line := strings.TrimSpace(stripGoModComment(rawLine))
		if line == "" {
			continue
		}
		if inReplaceBlock {
			if line == ")" {
				inReplaceBlock = false
				continue
			}
			if rep, ok := parseGoModReplaceClause(line); ok {
				res.localReplaces = append(res.localReplaces, rep)
			}
			continue
		}
		if line == "replace" || strings.HasPrefix(line, "replace ") || strings.HasPrefix(line, "replace\t") || strings.HasPrefix(line, "replace(") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, "replace"))
			if rest == "(" {
				inReplaceBlock = true
				continue
			}
			if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
				inner := strings.TrimSpace(rest[1 : len(rest)-1])
				if rep, ok := parseGoModReplaceClause(inner); ok {
					res.localReplaces = append(res.localReplaces, rep)
				}
				continue
			}
			if rep, ok := parseGoModReplaceClause(rest); ok {
				res.localReplaces = append(res.localReplaces, rep)
			}
			continue
		}
		toks := splitGoModTokens(line)
		if len(toks) >= 2 && toks[0] == "module" {
			res.modulePath = toks[1]
		} else if len(toks) >= 2 && toks[0] == "go" {
			res.goVersion = toks[1]
		}
	}
	return res, nil
}

func parseGoModReplaceClause(clause string) (parsedGoModReplace, bool) {
	arrowIdx := strings.Index(clause, "=>")
	if arrowIdx < 0 {
		return parsedGoModReplace{}, false
	}
	left := splitGoModTokens(clause[:arrowIdx])
	right := splitGoModTokens(clause[arrowIdx+2:])
	if len(left) == 0 || len(right) == 0 {
		return parsedGoModReplace{}, false
	}
	oldMod := left[0]
	newTarget := right[0]
	if !isLocalGoModReplaceTarget(newTarget) {
		return parsedGoModReplace{}, false
	}
	return parsedGoModReplace{oldMod: oldMod, newTarget: newTarget}, true
}

func isLocalGoModReplaceTarget(target string) bool {
	if target == "" {
		return false
	}
	if strings.HasPrefix(target, "/") ||
		strings.HasPrefix(target, "./") ||
		strings.HasPrefix(target, "../") ||
		strings.HasPrefix(target, `.\`) ||
		strings.HasPrefix(target, `..\`) ||
		filepath.IsAbs(target) {
		return true
	}
	return len(target) >= 2 && ((target[0] >= 'a' && target[0] <= 'z') || (target[0] >= 'A' && target[0] <= 'Z')) && target[1] == ':'
}

func stripGoModComment(line string) string {
	var quote byte
	for i := 0; i < len(line); i++ {
		c := line[i]
		if quote != 0 {
			if c == '\\' && quote == '"' && i+1 < len(line) {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '`' {
			quote = c
			continue
		}
		if c == '/' && i+1 < len(line) && line[i+1] == '/' {
			return line[:i]
		}
	}
	return line
}

func splitGoModTokens(s string) []string {
	var toks []string
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r') {
			i++
		}
		if i >= len(s) {
			break
		}
		if s[i] == '"' || s[i] == '`' {
			q := s[i]
			i++
			start := i
			var b strings.Builder
			for i < len(s) {
				if q == '"' && s[i] == '\\' && i+1 < len(s) {
					b.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == q {
					break
				}
				b.WriteByte(s[i])
				i++
			}
			if i == start && b.Len() == 0 {
				toks = append(toks, "")
			} else {
				toks = append(toks, b.String())
			}
			if i < len(s) && s[i] == q {
				i++
			}
			continue
		}
		start := i
		for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\r' {
			i++
		}
		toks = append(toks, s[start:i])
	}
	return toks
}

func compareGoVersions(a, b string) int {
	pa := parseGoVerNums(a)
	pb := parseGoVerNums(b)
	for i := 0; i < 3; i++ {
		if pa[i] < pb[i] {
			return -1
		}
		if pa[i] > pb[i] {
			return 1
		}
	}
	return 0
}

func parseGoVerNums(v string) [3]int {
	var nums [3]int
	v = strings.TrimPrefix(strings.TrimSpace(v), "go")
	for i, part := range strings.SplitN(v, ".", 3) {
		if i >= 3 {
			break
		}
		digits := part
		for j := 0; j < len(digits); j++ {
			if digits[j] < '0' || digits[j] > '9' {
				digits = digits[:j]
				break
			}
		}
		if digits != "" {
			if n, err := strconv.Atoi(digits); err == nil {
				nums[i] = n
			}
		}
	}
	return nums
}
