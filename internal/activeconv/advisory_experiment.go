package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

// AdvisoryMode controls rollout stage for an advisory experiment rule.
type AdvisoryMode string

const (
	AdvisoryOff    AdvisoryMode = "off"
	AdvisoryShadow AdvisoryMode = "shadow"
	AdvisoryWarn   AdvisoryMode = "advisory"
	AdvisoryAuto   AdvisoryMode = "auto"

	EnvAdvWorktree = "NECTERE_ADV_WORKTREE"

	// DefaultWorktreeCleanupMode matches FileLengthAdvice/LeaveNoTraceAdvice by
	// shipping on by default (opt out via NECTERE_ADV_WORKTREE=off|shadow|advisory):
	// hooks emit a deduplicated SessionStart reminder and dag-runner safely prunes
	// only clean, merged Nectere-managed orphans and prunable admin metadata.
	DefaultWorktreeCleanupMode = AdvisoryAuto

	AdvisoryShadowDirName  = "advisory_shadow"
	WorktreeHygieneDirName = "worktree_hygiene"
	MaxShadowLogBytes      = 2 << 20

	maxGitDirWalkDepth = 64
	maxGitFileBytes    = 64 << 10
)

var shadowLogMu sync.Mutex

// ParseAdvisoryMode reads envKey and parses off/shadow/advisory/auto modes,
// falling back to defaultMode when empty or unrecognized.
func ParseAdvisoryMode(envKey string, defaultMode AdvisoryMode) AdvisoryMode {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(envKey))) {
	case "0", "false", "off":
		return AdvisoryOff
	case "shadow":
		return AdvisoryShadow
	case "1", "true", "advisory":
		return AdvisoryWarn
	case "auto", "active":
		return AdvisoryAuto
	default:
		return defaultMode
	}
}

// EmitsAdvisory reports whether the mode surfaces user/agent-visible advice.
func (m AdvisoryMode) EmitsAdvisory() bool {
	res, err := AdvisoryModeEmits(AdvisoryModeEmitsInput{Rollout: faritext.Exact(string(m))})
	return err == nil && res.Visible
}

// AllowsAuto reports whether the mode permits safe automated remediation.
func (m AdvisoryMode) AllowsAuto() bool {
	res, err := AdvisoryModeAllowsAuto(AdvisoryModeAllowsAutoInput{Rollout: faritext.Exact(string(m))})
	return err == nil && res.Allowed
}

// ShortKeyHash returns the lowercase hex encoding of the first 12 bytes
// (24 hex chars) of SHA-256 over the trimmed key.
func ShortKeyHash(key string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(key)))
	return hex.EncodeToString(sum[:12])
}

// IsActiveMemberStatus reports whether a swarm membership status in active_convs
// metadata is still active (non-terminal).
func IsActiveMemberStatus(status string) bool {
	return isActiveMemberStatus(status)
}

// ShadowEvent records one structured advisory/shadow experiment observation.
// Callers must never populate raw sensitive paths, raw conversation IDs, or secret bytes.
type ShadowEvent struct {
	Timestamp       string         `json:"ts"`
	Rule            string         `json:"rule"`
	Surface         string         `json:"surface"`
	Mode            AdvisoryMode   `json:"mode"`
	Emitted         bool           `json:"emitted"`
	Acted           bool           `json:"acted,omitempty"`
	RepoHash        string         `json:"repo_hash,omitempty"`
	RepoName        string         `json:"repo_name,omitempty"`
	ConvHash        string         `json:"conv_hash,omitempty"`
	Host            string         `json:"host,omitempty"`
	Counts          map[string]int `json:"counts,omitempty"`
	ElapsedUS       int64          `json:"elapsed_us,omitempty"`
	BudgetExhausted bool           `json:"budget_exhausted,omitempty"`
}

func isValidShadowRule(rule string) bool {
	if len(rule) == 0 || len(rule) > 64 {
		return false
	}
	for i := 0; i < len(rule); i++ {
		c := rule[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func openShadowLogFile(path string) (*os.File, os.FileInfo, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.EMLINK) {
			return nil, nil, fmt.Errorf("advisory_shadow path %q is a symlink", path)
		}
		return nil, nil, fmt.Errorf("open advisory_shadow log %q: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("stat advisory_shadow log %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("advisory_shadow path %q is not a regular file", path)
	}
	return f, info, nil
}

// AppendShadowEvent appends one JSONL ShadowEvent under
// <baseDir>/advisory_shadow/<rule>.jsonl with symlink checks, 0600 permissions,
// and single-backup rotation at MaxShadowLogBytes.
func AppendShadowEvent(baseDir, rule, rawConvID string, ev ShadowEvent) error {
	baseDir = strings.TrimSpace(baseDir)
	if baseDir == "" || rule == "" || (rawConvID != "" && IsSyntheticConvID(rawConvID)) {
		return nil
	}
	if !isValidShadowRule(rule) {
		return fmt.Errorf("invalid advisory_shadow rule %q", rule)
	}
	if strings.TrimSpace(ev.Timestamp) == "" {
		ev.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	ev.Rule = rule
	if rawConvID != "" {
		ev.ConvHash = ShortKeyHash(rawConvID)
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal shadow event: %w", err)
	}
	line = append(line, '\n')

	shadowLogMu.Lock()
	defer shadowLogMu.Unlock()

	dir := filepath.Join(baseDir, AdvisoryShadowDirName)
	if _, err := checkNonSymlinkDir(dir, AdvisoryShadowDirName, true); err != nil {
		return err
	}
	logPath := filepath.Join(dir, rule+".jsonl")
	f, info, err := openShadowLogFile(logPath)
	if err != nil {
		return err
	}
	if info.Size() >= MaxShadowLogBytes {
		if cerr := f.Close(); cerr != nil {
			return fmt.Errorf("close advisory_shadow log %q before rotate: %w", logPath, cerr)
		}
		if rerr := os.Rename(logPath, logPath+".1"); rerr != nil {
			return fmt.Errorf("rotate advisory_shadow log %q: %w", logPath, rerr)
		}
		f, _, err = openShadowLogFile(logPath)
		if err != nil {
			return err
		}
	}
	_, werr := f.Write(line)
	cerr := f.Close()
	if werr != nil {
		return fmt.Errorf("write advisory_shadow log %q: %w", logPath, werr)
	}
	if cerr != nil {
		return fmt.Errorf("close advisory_shadow log %q: %w", logPath, cerr)
	}
	return nil
}

func readFirstLineCapped(path string, limit int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return "", err
	}
	line, _, _ := strings.Cut(string(raw), "\n")
	return strings.TrimSpace(line), nil
}

// IsLinkedGitWorktree reports whether dir is the root of a linked Git worktree
// (a non-symlink regular .git file pointing to a gitdir with a commondir file)
// without spawning subprocesses.
func IsLinkedGitWorktree(dir string) bool {
	norm := NormalizeWorkspaceKey(dir)
	if norm == "" {
		return false
	}
	cur := filepath.FromSlash(norm)
	dotGit := filepath.Join(cur, ".git")
	st, err := os.Lstat(dotGit)
	if err != nil || st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return false
	}
	line, err := readFirstLineCapped(dotGit, maxGitFileBytes)
	if err != nil {
		return false
	}
	rest, ok := strings.CutPrefix(line, "gitdir:")
	if !ok {
		return false
	}
	gd := strings.TrimSpace(rest)
	if gd == "" {
		return false
	}
	if !filepath.IsAbs(gd) {
		gd = filepath.Join(cur, gd)
	}
	cd, err := readFirstLineCapped(filepath.Join(filepath.Clean(gd), "commondir"), maxGitFileBytes)
	return err == nil && cd != ""
}

// ResolveCommonGitDir walks up at most 64 directories from NormalizeWorkspaceKey(dir)
// without spawning subprocesses, resolving .git directories, gitdir pointer files,
// and linked-worktree commondir files.
func ResolveCommonGitDir(dir string) string {
	norm := NormalizeWorkspaceKey(dir)
	if norm == "" {
		return ""
	}
	cur := filepath.FromSlash(norm)
	for range maxGitDirWalkDepth {
		dotGit := filepath.Join(cur, ".git")
		st, err := os.Stat(dotGit)
		if err == nil {
			var gitDir string
			if st.IsDir() {
				gitDir = dotGit
			} else if st.Mode().IsRegular() {
				line, rerr := readFirstLineCapped(dotGit, maxGitFileBytes)
				if rerr != nil {
					return ""
				}
				rest, ok := strings.CutPrefix(line, "gitdir:")
				if !ok {
					return ""
				}
				gd := strings.TrimSpace(rest)
				if gd == "" {
					return ""
				}
				if !filepath.IsAbs(gd) {
					gd = filepath.Join(cur, gd)
				}
				gitDir = filepath.Clean(gd)
			} else {
				return ""
			}
			if cd, cerr := readFirstLineCapped(filepath.Join(gitDir, "commondir"), maxGitFileBytes); cerr == nil && cd != "" {
				if !filepath.IsAbs(cd) {
					cd = filepath.Join(gitDir, cd)
				}
				return NormalizeWorkspaceKey(cd)
			}
			return NormalizeWorkspaceKey(gitDir)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return ""
}

// WorktreeHygieneShard stores the latest per-repository leftover-worktree audit summary.
type WorktreeHygieneShard struct {
	CommonGitDir   string    `json:"common_git_dir"`
	RepoName       string    `json:"repo_name"`
	UpdatedAt      time.Time `json:"updated_at"`
	Fingerprint    string    `json:"fingerprint"`
	ManagedClean   int       `json:"managed_clean,omitempty"`
	UnmanagedClean int       `json:"unmanaged_clean,omitempty"`
	PrunableMeta   int       `json:"prunable_meta,omitempty"`
	Dirty          int       `json:"dirty,omitempty"`
	Unmerged       int       `json:"unmerged,omitempty"`
	StaleMeta      int       `json:"stale_meta,omitempty"`
	EmptyDirs      int       `json:"empty_dirs,omitempty"`
}

// ActionableTotal returns the total count of actionable leftover-worktree items.
func (s WorktreeHygieneShard) ActionableTotal() int {
	return s.ManagedClean + s.UnmanagedClean + s.PrunableMeta + s.Dirty + s.Unmerged + s.StaleMeta + s.EmptyDirs
}

// WorktreeHygieneDir returns <baseDir>/worktree_hygiene, or "" when baseDir is empty.
func WorktreeHygieneDir(baseDir string) string {
	if baseDir = strings.TrimSpace(baseDir); baseDir == "" {
		return ""
	}
	return filepath.Join(baseDir, WorktreeHygieneDirName)
}

// WorktreeHygieneShardPath returns the shard path for commonGitDir under baseDir.
func WorktreeHygieneShardPath(baseDir, commonGitDir string) string {
	dir, norm := WorktreeHygieneDir(baseDir), NormalizeWorkspaceKey(commonGitDir)
	if dir == "" || norm == "" {
		return ""
	}
	return filepath.Join(dir, sha256JSONName(norm))
}

// ReadWorktreeHygieneShard reads a per-repo hygiene shard using O_NOFOLLOW and
// rejects symlinks or common_git_dir mismatches.
func ReadWorktreeHygieneShard(baseDir, commonGitDir string) (WorktreeHygieneShard, bool, error) {
	norm := NormalizeWorkspaceKey(commonGitDir)
	if strings.TrimSpace(baseDir) == "" || norm == "" {
		return WorktreeHygieneShard{}, false, nil
	}
	if exists, err := checkNonSymlinkDir(WorktreeHygieneDir(baseDir), WorktreeHygieneDirName, false); err != nil || !exists {
		return WorktreeHygieneShard{}, false, err
	}
	target := WorktreeHygieneShardPath(baseDir, norm)
	shard, exists, err := readJSONShard[WorktreeHygieneShard](target, "worktree hygiene shard")
	if err != nil || !exists {
		return WorktreeHygieneShard{}, false, err
	}
	if NormalizeWorkspaceKey(shard.CommonGitDir) != norm {
		return WorktreeHygieneShard{}, false, fmt.Errorf("worktree hygiene shard %q common_git_dir mismatch: got %q, want %q", target, shard.CommonGitDir, norm)
	}
	return shard, true, nil
}

// WriteWorktreeHygieneShard atomically writes a per-repo hygiene shard with mode 0600.
func WriteWorktreeHygieneShard(baseDir string, shard WorktreeHygieneShard) error {
	norm := NormalizeWorkspaceKey(shard.CommonGitDir)
	if norm == "" {
		return errors.New("worktree hygiene common_git_dir is required")
	}
	dir := WorktreeHygieneDir(baseDir)
	if dir == "" {
		return errors.New("worktree hygiene base dir is required")
	}
	shard.CommonGitDir = norm
	if shard.UpdatedAt.IsZero() {
		shard.UpdatedAt = time.Now().UTC()
	}
	return writeCheckedJSONShard(dir, WorktreeHygieneShardPath(baseDir, norm), WorktreeHygieneDirName, "worktree hygiene shard", shard)
}

// RemoveWorktreeHygieneShard removes a per-repo hygiene shard after non-symlink verification.
func RemoveWorktreeHygieneShard(baseDir, commonGitDir string) error {
	norm := NormalizeWorkspaceKey(commonGitDir)
	if strings.TrimSpace(baseDir) == "" || norm == "" {
		return nil
	}
	return removeJSONShard(WorktreeHygieneDir(baseDir), WorktreeHygieneShardPath(baseDir, norm), WorktreeHygieneDirName)
}

// PruneWorktreeHygieneShards removes orphaned repo shard .json files (and temp files)
// under <baseDir>/worktree_hygiene whose commonGitDir is not in keepCommonGitDirs,
// and seen_*.json hook dedup files untouched for seenShardMaxAge (7 days).
const seenShardMaxAge = 7 * 24 * time.Hour

func PruneWorktreeHygieneShards(baseDir string, keepCommonGitDirs map[string]struct{}) error {
	dir := WorktreeHygieneDir(baseDir)
	if dir == "" {
		return nil
	}
	if exists, err := checkNonSymlinkDir(dir, WorktreeHygieneDirName, false); err != nil || !exists {
		return err
	}
	keepNames := make(map[string]struct{}, len(keepCommonGitDirs))
	for cd := range keepCommonGitDirs {
		if norm := NormalizeWorkspaceKey(cd); norm != "" {
			keepNames[sha256JSONName(norm)] = struct{}{}
		}
	}
	return pruneJSONShards(dir, WorktreeHygieneDirName, "", func(name, _ string, isTmp bool) (bool, error) {
		if strings.HasPrefix(name, "seen_") {
			// Hook dedup files: drop ones untouched for seenShardMaxAge.
			fi, err := os.Lstat(filepath.Join(dir, name))
			return err == nil && fi.Mode().IsRegular() && time.Since(fi.ModTime()) > seenShardMaxAge, nil
		}
		if isTmp {
			return true, nil
		}
		_, keep := keepNames[name]
		return !keep, nil
	})
}

// WorktreeCleanupAdvice formats a concise single-line cleanup advisory for shard,
// returning "" when shard has no actionable items.
func WorktreeCleanupAdvice(shard WorktreeHygieneShard) string {
	if shard.ActionableTotal() == 0 {
		return ""
	}
	repo := strings.TrimSpace(strings.NewReplacer("\r", " ", "\n", " ").Replace(shard.RepoName))
	if repo == "" && strings.TrimSpace(shard.CommonGitDir) != "" {
		clean := filepath.FromSlash(NormalizeWorkspaceKey(shard.CommonGitDir))
		if filepath.Base(clean) == ".git" {
			repo = filepath.Base(filepath.Dir(clean))
		} else {
			repo = filepath.Base(clean)
		}
	}
	if repo == "" || repo == "." || repo == "/" {
		repo = "repo"
	}
	buckets := []struct {
		n     int
		label string
	}{
		{shard.ManagedClean, "managed clean"},
		{shard.UnmanagedClean, "unmanaged clean"},
		{shard.PrunableMeta, "prunable metadata"},
		{shard.Dirty, "dirty"},
		{shard.Unmerged, "unmerged"},
		{shard.StaleMeta, "stale metadata"},
		{shard.EmptyDirs, "empty dirs"},
	}
	parts := make([]string, 0, len(buckets))
	for _, b := range buckets {
		if b.n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", b.n, b.label))
		}
	}
	return fmt.Sprintf("Repo %s has leftover worktrees (%s). Run `dag-ctl worktree list` or `dag-ctl worktree prune --dry-run`; immediately remove clean, merged scratch worktrees you created (`git worktree remove <path> && git worktree prune`) and review dirty, unmerged, or peer-owned ones manually.", repo, strings.Join(parts, ", "))
}
