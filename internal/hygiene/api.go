// Package hygiene measures and reclaims leftovers that agents create on a
// host: Go build cache growth, dead Go temp dirs, member temp roots, remote
// sticky caches, git object bloat and stale swarm state.
//
// It is imported by dag-runner (for directories the daemon owns) and dag-ctl
// (for host paths, run as the user). Every deletion passes the safety checks
// in safety.go and is appended to <plugin_data>/hygiene/reclaims.jsonl.
//
// This file is the shared contract. Implementations live in sibling files.
package hygiene

import (
	"context"
	"errors"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

// Mode is the rollout stage of a rule (off, shadow, advisory, auto).
type Mode = activeconv.AdvisoryMode

// ErrUnsafePath is returned when a path fails the deletion safety checks.
var ErrUnsafePath = errors.New("hygiene: unsafe path")

// Env describes the host the census runs against. Zero fields are resolved
// from the process environment by ResolveEnv.
type Env struct {
	Home          string
	TempDir       string // system temp dir scanned for Go leftovers (default os.TempDir())
	GoCache       string // GOCACHE (go env GOCACHE semantics, without spawning go)
	RemoteGoCache string // NECTERE_REMOTE_GOCACHE_ROOT or ~/.cache/nectere-go-build
	ScratchRoot   string // broker/member scratch root (default /tmp/nx-<uid>)
	PluginDataDir string // where the shard, held paths and logs are written
	ProcRoot      string // default /proc
	UID           int
	Now           func() time.Time
}

// ResolveEnv fills zero fields of e from the environment.
func ResolveEnv(e Env) Env { return resolveEnv(e) }

// Policy holds per-class modes, budgets and age floors.
type Policy struct {
	GoCacheMode           Mode
	GoCacheMaxBytes       int64         // NECTERE_GOCACHE_MAX_GB (default 20 GiB)
	GoCacheMinAge         time.Duration // NECTERE_GOCACHE_MIN_AGE (default 3h)
	GoTmpMode             Mode
	GoTmpMinAge           time.Duration // NECTERE_GOTMP_MIN_AGE (default 2h)
	MemberTmpMode         Mode
	RemoteGoCacheMode     Mode
	RemoteGoCacheMaxBytes int64         // per repo cache (default 10 GiB)
	RemoteGoCacheUnused   time.Duration // drop caches unused this long (default 14d)
	GitObjectsMode        Mode          // advisory ceiling except Nectere-owned clones
	SwarmStateMode        Mode
	DetectorsMode         Mode // shadow ceiling
}

// PolicyFromEnv parses modes and budgets from NECTERE_* variables.
func PolicyFromEnv() Policy { return policyFromEnv() }

// TrimOptions configures TrimGoCache.
type TrimOptions struct {
	MaxBytes int64
	MinAge   time.Duration
	DryRun   bool
	Now      time.Time
}

// TrimResult reports what TrimGoCache removed (or would remove).
type TrimResult struct {
	TotalBefore int64
	TotalAfter  int64
	Files       int
	Bytes       int64
	Skipped     int
	Cutoff      time.Time // mtime of the newest removed entry
	Partial     bool      // context ended early
}

// GoCacheStats is a census of a Go build cache directory.
type GoCacheStats struct {
	Dir             string
	Bytes           int64
	Files           int
	OldestMTime     time.Time
	ReclaimForBytes int64 // bytes TrimGoCache would remove under the policy
}

// ScanGoCache measures a Go build cache (only <00..ff>/*-a and *-d files).
func ScanGoCache(ctx context.Context, dir string, o TrimOptions) (GoCacheStats, error) {
	return scanGoCacheStats(ctx, dir, o)
}

// TrimGoCache deletes least-recently-used entries until the cache fits
// 90% of MaxBytes, never removing entries newer than Now-MinAge.
func TrimGoCache(ctx context.Context, dir string, o TrimOptions) (TrimResult, error) {
	return trimGoCache(ctx, dir, o)
}

// ReapOptions configures ReapGoTemp and similar temp reapers.
type ReapOptions struct {
	MinAge   time.Duration
	DryRun   bool
	Now      time.Time
	ProcRoot string
	UID      int
}

// ReapResult reports reaped (or would-reap) directories.
type ReapResult struct {
	Dirs    int
	Bytes   int64
	Skipped int
	Paths   []string
	Partial bool
}

// ScanGoTemp lists dead go-build<digits> and Test<Name><digits> dirs in tmpDir.
func ScanGoTemp(ctx context.Context, tmpDir string, o ReapOptions) (ReapResult, error) {
	o.DryRun = true
	return reapGoTemp(ctx, tmpDir, o)
}

// ReapGoTemp removes dead Go temp dirs in tmpDir.
func ReapGoTemp(ctx context.Context, tmpDir string, o ReapOptions) (ReapResult, error) {
	return reapGoTemp(ctx, tmpDir, o)
}

// SafetyEnv configures CheckDeletable.
type SafetyEnv struct {
	Home         string
	UID          int
	AllowedRoots []string // a path must be strictly inside one of these
	ProcRoot     string
}

// CheckDeletable returns nil only when path is absolute, strictly inside an
// allowed root, owned by UID, not a symlink, not on the protected list, and
// not in use by any process (cwd, exe or open-file prefix under /proc).
func CheckDeletable(path string, env SafetyEnv) error { return checkDeletable(path, env) }

// ProtectedPaths returns the paths that are never deleted (mirrors
// cloudtop-disk-guard: ~/memory, Jetski brain/conversations/memory/
// sidecar_data, conversation_summaries.db, ~/repos, ~/Downloads, ...).
func ProtectedPaths(home string) []string { return protectedPaths(home) }

// ProcessesUsing lists PIDs whose cwd or exe is inside dir.
func ProcessesUsing(procRoot, dir string) ([]int, error) { return processesUsing(procRoot, dir) }

// RemoveTreeSafely makes dir writable and removes it after CheckDeletable.
// When killInside is true and removal fails, it signals only processes whose
// cwd is inside dir (never by name) and retries once.
func RemoveTreeSafely(dir string, env SafetyEnv, killInside bool) (int64, error) {
	return removeTreeSafely(dir, env, killInside)
}

// SwarmActivity is a minimal view of a swarm for detectors and attribution.
type SwarmActivity struct {
	SwarmID   string
	Status    string // active, completed, cancelled, pruned
	UpdatedAt time.Time
	StateDir  string // <dataDir>/swarms/<id>, when known
}

// RuleContext is passed to each rule.
type RuleContext struct {
	Env     Env
	Policy  Policy
	Surface string
	Actor   string
	// Busy reports whether the build broker or active swarms make
	// destructive reclaim unsafe right now (nil means never busy).
	Busy func() bool
	// Held lists paths active swarms still own; rules must skip them.
	Held []activeconv.HeldPath
	// Swarms is populated by the daemon (or by dag-ctl from the daemon API).
	Swarms []SwarmActivity
	// DataDir is the daemon data dir holding swarms/ (optional).
	DataDir string
}

// ReclaimResult is one rule's reclaim outcome.
type ReclaimResult struct {
	Items   int
	Bytes   int64
	Skipped int
	Cutoff  time.Time
	Root    string
	Partial bool
}

// Rule is one hygiene practice. New practices are new Rule values that
// register themselves from their own file with RegisterRule in init().
type Rule struct {
	Name    string // activeconv.HygieneClass* name
	Order   int    // execution order (lower first)
	ModeOf  func(Policy) Mode
	Ceiling Mode // highest mode this rule may run at
	Scan    func(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error)
	Reclaim func(ctx context.Context, rc *RuleContext, dryRun bool) (ReclaimResult, error) // nil = advisory only
}

// RegisterRule adds a rule to the default registry (call from init()).
func RegisterRule(r Rule) { registerRule(r) }

// DefaultRules returns the registered rules sorted by Order, then Name.
func DefaultRules() []Rule { return defaultRules() }

// RunOptions configures Run.
type RunOptions struct {
	Env     Env
	Policy  *Policy  // nil = PolicyFromEnv()
	Rules   []Rule   // nil = DefaultRules()
	Classes []string // empty = all
	Surface string   // daemon_boot, daemon_periodic, cli_scan, cli_reclaim, disk_guard
	Actor   string   // dag-runner, dag-ctl, disk-guard
	Reclaim bool     // run Reclaim for rules whose effective mode is auto (or forced)
	Force   bool     // dag-ctl reclaim: treat explicit classes as auto, still capped by Ceiling
	DryRun  bool
	Busy    func() bool
	Held    []activeconv.HeldPath
	Swarms  []SwarmActivity
	DataDir string
	Budget  time.Duration // total time budget (default 30s)
	// Signer, when non-nil, signs each ReclaimRecord before it is appended.
	Signer func(rec *activeconv.ReclaimRecord) error
}

// RunReport is the outcome of one census/reclaim pass.
type RunReport struct {
	Shard     activeconv.HostHygieneShard
	Reclaimed []activeconv.ReclaimRecord
	Errors    []string
}

// Run executes the selected rules, writes the host shard (when
// Env.PluginDataDir is set), appends shadow events and reclaim records, and
// serializes concurrent runs with a lock file under the hygiene dir.
func Run(ctx context.Context, opts RunOptions) (RunReport, error) { return run(ctx, opts) }
