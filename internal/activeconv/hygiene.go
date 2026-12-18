package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Hygiene practices extend the worktree_cleanup advisory pattern to other
// leftovers agents create on a host (Go caches, temp dirs, swarm state).
// The daemon and dag-ctl write one host-wide shard; hooks only read it.
const (
	EnvAdvGoCache        = "NECTERE_ADV_GOCACHE"
	EnvAdvGoTmp          = "NECTERE_ADV_GOTMP"
	EnvHygieneAdvisories = "NECTERE_HYGIENE_ADVISORIES"

	HygieneDirName       = "hygiene"
	HostHygieneShardName = "host.json"
	HeldPathsName        = "held.json"
	ReclaimsLogName      = "reclaims.jsonl"

	HostHygieneSchema = 1
	maxReclaimLogSize = 2 << 20
)

// Hygiene class names shared by the census, shard and surfaces.
const (
	HygieneClassGoCache       = "go_cache"
	HygieneClassGoTmp         = "go_tmp"
	HygieneClassRemoteGoCache = "remote_go_cache"
	HygieneClassMemberTmp     = "member_tmp"
	HygieneClassGitObjects    = "git_objects"
	HygieneClassSwarmState    = "swarm_state"
	HygieneClassDetectors     = "detectors"
)

// HygieneClass summarizes one leftover class on a host.
type HygieneClass struct {
	Name             string       `json:"name"`
	Mode             AdvisoryMode `json:"mode"`
	Bytes            int64        `json:"bytes,omitempty"`
	Items            int          `json:"items,omitempty"`
	ReclaimableBytes int64        `json:"reclaimable_bytes,omitempty"`
	ReclaimableItems int          `json:"reclaimable_items,omitempty"`
	BudgetBytes      int64        `json:"budget_bytes,omitempty"`
	Skipped          int          `json:"skipped,omitempty"`
	Partial          bool         `json:"partial,omitempty"`
	Note             string       `json:"note,omitempty"`
}

// HostHygieneShard is the latest host-wide hygiene census.
type HostHygieneShard struct {
	Schema         int            `json:"schema"`
	Host           string         `json:"host,omitempty"`
	UpdatedAt      time.Time      `json:"updated_at"`
	Surface        string         `json:"surface,omitempty"`
	Fingerprint    string         `json:"fingerprint,omitempty"`
	DiskPath       string         `json:"disk_path,omitempty"`
	DiskFreeBytes  uint64         `json:"disk_free_bytes,omitempty"`
	DiskTotalBytes uint64         `json:"disk_total_bytes,omitempty"`
	Classes        []HygieneClass `json:"classes,omitempty"`
}

// Class returns the named class summary.
func (s HostHygieneShard) Class(name string) (HygieneClass, bool) {
	for _, c := range s.Classes {
		if c.Name == name {
			return c, true
		}
	}
	return HygieneClass{}, false
}

// ReclaimableTotal sums reclaimable bytes across classes.
func (s HostHygieneShard) ReclaimableTotal() int64 {
	var total int64
	for _, c := range s.Classes {
		total += c.ReclaimableBytes
	}
	return total
}

// ComputeFingerprint derives a stable fingerprint from material class state.
// Byte counts are bucketed to 1 GiB so routine churn does not re-arm advice.
func (s HostHygieneShard) ComputeFingerprint() string {
	h := sha256.New()
	classes := slices.Clone(s.Classes)
	slices.SortFunc(classes, func(a, b HygieneClass) int { return strings.Compare(a.Name, b.Name) })
	for _, c := range classes {
		fmt.Fprintf(h, "%s|%s|%d|%d|%d\n", c.Name, c.Mode, c.ReclaimableBytes>>30, c.ReclaimableItems, c.Bytes>>30)
	}
	if s.DiskTotalBytes > 0 {
		fmt.Fprintf(h, "disk|%d\n", s.DiskFreeBytes*20/s.DiskTotalBytes) // 5% buckets
	}
	return hex.EncodeToString(h.Sum(nil)[:12])
}

// HygieneDir returns <baseDir>/hygiene, or "" when baseDir is empty.
func HygieneDir(baseDir string) string {
	if baseDir = strings.TrimSpace(baseDir); baseDir == "" {
		return ""
	}
	return filepath.Join(baseDir, HygieneDirName)
}

// HostHygieneShardPath returns <baseDir>/hygiene/host.json.
func HostHygieneShardPath(baseDir string) string {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, HostHygieneShardName)
}

// ReadHostHygieneShard reads the host shard with symlink rejection.
func ReadHostHygieneShard(baseDir string) (HostHygieneShard, bool, error) {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return HostHygieneShard{}, false, nil
	}
	if exists, err := checkNonSymlinkDir(dir, HygieneDirName, false); err != nil || !exists {
		return HostHygieneShard{}, false, err
	}
	return readJSONShard[HostHygieneShard](HostHygieneShardPath(baseDir), "host hygiene shard")
}

// WriteHostHygieneShard atomically writes the host shard (mode 0600).
func WriteHostHygieneShard(baseDir string, shard HostHygieneShard) error {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return errors.New("hygiene base dir is required")
	}
	if shard.Schema == 0 {
		shard.Schema = HostHygieneSchema
	}
	if shard.UpdatedAt.IsZero() {
		shard.UpdatedAt = time.Now().UTC()
	}
	if shard.Fingerprint == "" {
		shard.Fingerprint = shard.ComputeFingerprint()
	}
	return writeCheckedJSONShard(dir, HostHygieneShardPath(baseDir), HygieneDirName, "host hygiene shard", shard)
}

// HeldPath is a path an active swarm or run still owns. External cleaners
// must never delete a held path.
type HeldPath struct {
	Path    string `json:"path"`
	Kind    string `json:"kind"` // worktree, member_tmp, run_tmp, swarm_state
	SwarmID string `json:"swarm_id,omitempty"`
}

// HeldPaths is published by the daemon for external cleaners.
type HeldPaths struct {
	Schema    int        `json:"schema"`
	UpdatedAt time.Time  `json:"updated_at"`
	Paths     []HeldPath `json:"paths"`
}

// HeldPathsPath returns <baseDir>/hygiene/held.json.
func HeldPathsPath(baseDir string) string {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, HeldPathsName)
}

// WriteHeldPaths atomically writes held.json.
func WriteHeldPaths(baseDir string, held HeldPaths) error {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return errors.New("hygiene base dir is required")
	}
	if held.Schema == 0 {
		held.Schema = 1
	}
	if held.UpdatedAt.IsZero() {
		held.UpdatedAt = time.Now().UTC()
	}
	return writeCheckedJSONShard(dir, HeldPathsPath(baseDir), HygieneDirName, "held paths", held)
}

// ReadHeldPaths reads held.json with symlink rejection.
func ReadHeldPaths(baseDir string) (HeldPaths, bool, error) {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return HeldPaths{}, false, nil
	}
	if exists, err := checkNonSymlinkDir(dir, HygieneDirName, false); err != nil || !exists {
		return HeldPaths{}, false, err
	}
	return readJSONShard[HeldPaths](HeldPathsPath(baseDir), "held paths")
}

// ReclaimRecord is one audited deletion (or dry-run would-delete).
type ReclaimRecord struct {
	Timestamp string       `json:"ts"`
	Class     string       `json:"class"`
	Mode      AdvisoryMode `json:"mode"`
	DryRun    bool         `json:"dry_run,omitempty"`
	Actor     string       `json:"actor"` // dag-runner, dag-ctl, disk-guard
	Surface   string       `json:"surface,omitempty"`
	Items     int          `json:"items"`
	Bytes     int64        `json:"bytes"`
	Skipped   int          `json:"skipped,omitempty"`
	Cutoff    string       `json:"cutoff,omitempty"`
	Root      string       `json:"root,omitempty"`
	Signature string       `json:"signature,omitempty"`
	SignerKey string       `json:"signer_key,omitempty"`
}

// AppendReclaimRecord appends rec to <baseDir>/hygiene/reclaims.jsonl with
// symlink checks, 0600 permissions and single-backup rotation.
func AppendReclaimRecord(baseDir string, rec ReclaimRecord) error {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return nil
	}
	if strings.TrimSpace(rec.Timestamp) == "" {
		rec.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal reclaim record: %w", err)
	}
	line = append(line, '\n')

	shadowLogMu.Lock()
	defer shadowLogMu.Unlock()
	if _, err := checkNonSymlinkDir(dir, HygieneDirName, true); err != nil {
		return err
	}
	logPath := filepath.Join(dir, ReclaimsLogName)
	f, info, err := openShadowLogFile(logPath)
	if err != nil {
		return err
	}
	if info.Size() >= maxReclaimLogSize {
		_ = f.Close()
		if err := os.Rename(logPath, logPath+".1"); err != nil {
			return fmt.Errorf("rotate reclaim log: %w", err)
		}
		if f, _, err = openShadowLogFile(logPath); err != nil {
			return err
		}
	}
	_, werr := f.Write(line)
	cerr := f.Close()
	return errors.Join(werr, cerr)
}

// ReadReclaimRecords reads up to max most recent records (current file and backup).
func ReadReclaimRecords(baseDir string, max int) ([]ReclaimRecord, error) {
	dir := HygieneDir(baseDir)
	if dir == "" {
		return nil, nil
	}
	var out []ReclaimRecord
	for _, name := range []string{ReclaimsLogName + ".1", ReclaimsLogName} {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			continue
		}
		dec := json.NewDecoder(f)
		for dec.More() {
			var r ReclaimRecord
			if dec.Decode(&r) != nil {
				break
			}
			out = append(out, r)
		}
		_ = f.Close()
	}
	if max > 0 && len(out) > max {
		out = out[len(out)-max:]
	}
	return out, nil
}

// HygieneAdvice formats one advisory line for the shard, or "" when nothing
// is actionable. goWorkspace reports whether the session workspace has a
// go.mod or go.work; Go cache advice is only shown there or when disk is low.
func HygieneAdvice(shard HostHygieneShard, goWorkspace bool) string {
	if strings.TrimSpace(os.Getenv(EnvHygieneAdvisories)) == "0" {
		return ""
	}
	lowDisk := shard.DiskTotalBytes > 0 && shard.DiskFreeBytes*100/shard.DiskTotalBytes < 15
	var parts []string
	for _, c := range shard.Classes {
		if !c.Mode.EmitsAdvisory() || c.ReclaimableBytes <= 0 && c.ReclaimableItems <= 0 {
			continue
		}
		if (c.Name == HygieneClassGoCache || c.Name == HygieneClassGoTmp) && !goWorkspace && !lowDisk {
			continue
		}
		label := strings.ReplaceAll(c.Name, "_", " ")
		switch {
		case c.ReclaimableBytes > 0 && c.ReclaimableItems > 0:
			parts = append(parts, fmt.Sprintf("%s %s in %d item(s)", label, FormatBytes(c.ReclaimableBytes), c.ReclaimableItems))
		case c.ReclaimableBytes > 0:
			parts = append(parts, fmt.Sprintf("%s %s", label, FormatBytes(c.ReclaimableBytes)))
		default:
			parts = append(parts, fmt.Sprintf("%s %d item(s)", label, c.ReclaimableItems))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	prefix := "Host has reclaimable leftovers"
	if lowDisk {
		prefix = fmt.Sprintf("Disk is low (%s free) and the host has reclaimable leftovers", FormatBytes(int64(shard.DiskFreeBytes)))
	}
	return fmt.Sprintf("%s: %s. Run `dag-ctl hygiene status`, then `dag-ctl hygiene reclaim --dry-run`. Never delete files you did not create.", prefix, strings.Join(parts, ", "))
}

// LeaveNoTraceAdvice is the worker kickoff rule, shared like FileLengthAdvice.
func LeaveNoTraceAdvice() string {
	if strings.TrimSpace(os.Getenv(EnvHygieneAdvisories)) == "0" {
		return ""
	}
	return "Leave no trace. Before you report, remove what you created outside your owned paths: temp dirs, scratch worktrees or clones, build outputs and background processes. If something has to stay, name it and say why in your report. Run builds and tests through `nex_verify_run` when you can; it shares results and cleans up after itself. Never delete anything you did not create."
}

// MergedWorktreeAdvice is the default-on coordinator closeout rule for linked
// scratch worktrees, mirroring FileLengthAdvice and LeaveNoTraceAdvice.
// Returns "" when NECTERE_HYGIENE_ADVISORIES=0 or NECTERE_ADV_WORKTREE=off.
func MergedWorktreeAdvice(linkedPaths ...string) string {
	if strings.TrimSpace(os.Getenv(EnvHygieneAdvisories)) == "0" ||
		ParseAdvisoryMode(EnvAdvWorktree, DefaultWorktreeCleanupMode) == AdvisoryOff {
		return ""
	}
	var paths []string
	for _, raw := range linkedPaths {
		p := strings.TrimSpace(strings.NewReplacer("\r", "", "\n", "").Replace(raw))
		if p == "" {
			continue
		}
		clean := filepath.Clean(p)
		if !slices.Contains(paths, clean) {
			paths = append(paths, clean)
		}
	}
	target := ""
	if len(paths) > 0 {
		quoted := make([]string, len(paths))
		for i, p := range paths {
			quoted[i] = "`" + p + "`"
		}
		target = " (" + strings.Join(quoted, ", ") + ")"
	}
	return fmt.Sprintf("Worktree cleanup: after landing changes from a linked scratch worktree you created%s — via merge, or rebase verified patch-identical with `git cherry` — confirm it is clean and immediately remove it (`git worktree remove <path> && git worktree prune`) and delete the merged local branch. Do not leave merged scratch worktrees behind or wait to be asked. Leave dirty, unmerged, or peer-owned worktrees untouched.", target)
}

// FormatBytes renders n with a binary unit (B, KiB, MiB, GiB, TiB).
func FormatBytes(n int64) string {
	if n < 1024 {
		return strconv.FormatInt(n, 10) + " B"
	}
	units := []string{"KiB", "MiB", "GiB", "TiB"}
	v := float64(n) / 1024
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	if v >= 100 {
		return fmt.Sprintf("%.0f %s", v, units[i])
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}
