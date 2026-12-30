package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const (
	CodeSyncModeNone       = "none"
	CodeSyncModeGitBundle  = "git_bundle"
	CodeSyncModeGitRef     = "git_ref"
	CodeSyncModePacketMesh = "packet_mesh"

	CodeSyncDirectionIn  = "in"
	CodeSyncDirectionOut = "out"

	EnvComlinkGitRemote                     = "NECTERE_COMLINK_GIT_REMOTE"
	EnvComlinkAllowPublicGitRefRemote       = "NECTERE_COMLINK_ALLOW_PUBLIC_GIT_REF_REMOTE"
	EnvComlinkInteractiveGitSchemes         = "NECTERE_COMLINK_INTERACTIVE_GIT_SCHEMES"
	EnvComlinkGitRefThresholdKB             = "NECTERE_COMLINK_GIT_REF_THRESHOLD_KB"
	DefaultGitRefThresholdKB                = 256
	EnvComlinkMaxRepoTips                   = "NECTERE_COMLINK_MAX_REPO_TIPS"
	MaxRepoSyncTips                         = 16
	EnvComlinkDefaultGitDir                 = "NECTERE_COMLINK_DEFAULT_GIT_DIR"
	EnvComlinkRepoRoots                     = "NECTERE_COMLINK_REPO_ROOTS"
	EnvComlinkColdBootstrapRepos            = "NECTERE_COMLINK_COLD_BOOTSTRAP_REPOS"
	EnvComlinkColdBootstrapSend             = "NECTERE_COMLINK_COLD_BOOTSTRAP_SEND"
	EnvComlinkRepoCacheDir                  = "NECTERE_COMLINK_REPO_CACHE_DIR"
	EnvComlinkRepoCacheMaxBytes             = "NECTERE_COMLINK_REPO_CACHE_MAX_BYTES"
	DefaultRepoCacheMaxBytes          int64 = 10 << 30 // 10 GiB
	maxProbeWorkspaceURIs                   = 8
	maxRepoSearchRoots                      = 16
	maxRepoSearchEntries                    = 64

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
			filepath.Join(home, "repos", "Catena"),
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

// collectRepoContainerDirs returns up to maxRepoSearchRoots immediate
// non-hidden subdirectories of roots that are not themselves git repositories
// (for example, a ~/repos/Catena container holding sibling repo clones).
func collectRepoContainerDirs(roots []string) []string {
	var containerDirs []string
	seenContainer := make(map[string]struct{}, 8)
	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			name := e.Name()
			if name == "" || strings.HasPrefix(name, ".") || name == "node_modules" || name == "worktrees" {
				continue
			}
			sub := filepath.Join(root, name)
			if _, err := os.Stat(filepath.Join(sub, ".git")); err == nil {
				continue
			}
			if _, dup := seenContainer[sub]; !dup {
				seenContainer[sub] = struct{}{}
				containerDirs = append(containerDirs, sub)
				if len(containerDirs) >= maxRepoSearchRoots {
					return containerDirs
				}
			}
		}
	}
	return containerDirs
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
	// Pass 1: check exact repo basenames derived from workspace URI hints (cross-user portability),
	// including 1-level nested multi-repo container directories (e.g. ~/repos/Catena/<repo>).
	limit := len(wsURIs)
	if limit > maxProbeWorkspaceURIs {
		limit = maxProbeWorkspaceURIs
	}
	containerDirs := collectRepoContainerDirs(roots)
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
		for _, cdir := range containerDirs {
			if dir := checkCandidate(filepath.Join(cdir, base)); dir != "" {
				return dir
			}
		}
	}
	// Pass 2: bounded scan across search roots and 1-level container dirs for renamed clones sharing root-commit fingerprint.
	scanned := 0
	scanDirs := append(append([]string(nil), roots...), containerDirs...)
	for _, root := range scanDirs {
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

	gitSHARegex             = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
	repoFingerprintHexRegex = regexp.MustCompile(`^[0-9a-f]{64}$`)
	gitRefNameRegex         = regexp.MustCompile(`^refs/nectere/[a-zA-Z0-9_-]{1,64}/[a-zA-Z0-9_-]{1,64}/g[0-9]{1,6}/(in|out)$`)
	gitRemoteRegex          = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)
	gitSegmentRegex         = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	gitBranchRegex          = regexp.MustCompile(`^[a-zA-Z0-9._/-]{1,128}$`)
	gitBundleRefSafe        = regexp.MustCompile(`^(HEAD|refs/(nectere/tmp/[a-zA-Z0-9._-]+|heads/[a-zA-Z0-9._/-]+))$`)
	swarmIDTimestampRe      = regexp.MustCompile(`^swm-(\d{8}-\d{6})-[0-9a-fA-F]+$`)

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
	Mode                string `json:"mode"` // "none" | "git_bundle" | "git_ref" | "packet_mesh"
	RepoFingerprint     string `json:"repo_fingerprint,omitempty"`
	BaseSHA             string `json:"base_sha,omitempty"`
	CommitSHA           string `json:"commit_sha,omitempty"`
	RefName             string `json:"ref_name,omitempty"`
	TransferID          string `json:"transfer_id,omitempty"`
	RelMount            string `json:"rel_mount,omitempty"`
	PacketStreamID      string `json:"packet_stream_id,omitempty"`
	PacketMerkleRoot    string `json:"packet_merkle_root,omitempty"`
	PacketTotalPackets  uint64 `json:"packet_total_packets,omitempty"`
	PacketAuthorPubHex  string `json:"packet_author_pub_hex,omitempty"`
	BundleSHA256        string `json:"bundle_sha256,omitempty"`
	ChildRepoPrefix     string `json:"child_repo_prefix,omitempty"`
	FromMultiRepoParent bool   `json:"from_multi_repo_parent,omitempty"`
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
	BaseSHA                  string // optional: true parent base commit SHA propagated on CodeSyncSpec.BaseSHA (while PeerTips commonBase still bounds git bundle deltas)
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
	// AllowFullSeed permits creating a prerequisite-free bundle of commits reachable
	// from the target commit (never --all) when Direction == "in" and PeerTips is empty
	// after an explicit authorized repo_missing probe reply. Suppresses automatic git_ref promotion.
	AllowFullSeed bool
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

// ValidateRepoFingerprint validates a canonical 64-character lowercase hex
// repository fingerprint (SHA-256 digest of sorted root commits).
func ValidateRepoFingerprint(fp string) error {
	if !repoFingerprintHexRegex.MatchString(fp) {
		return fmt.Errorf("%w: invalid repo fingerprint %q", ErrInvalidGitSpec, fp)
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
	// GIT_OPTIONAL_LOCKS=0: read-only probes (status) must never take a worktree's
	// index.lock for an opportunistic index refresh while an agent commits there.
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), []string{"GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_OPTIONAL_LOCKS=0"})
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
