// Package activeconv provides zero-dependency active-conversation metadata,
// fast sidecar runtime discovery, and restart-safe HMAC caller authentication
// shared by cmd/nectere-hook and internal/mcp without pulling internal/swarm
// or Nexum cryptographic dependencies.
package activeconv

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	CallerConvField      = "_caller_conv_id"
	CallerStepField      = "_caller_step_idx"
	CallerSigField       = "_caller_sig"
	CallerExecTokenField = "_caller_exec_token"

	// ExecConvIDPrefix marks synthetic conversation IDs belonging to Style #3
	// executable agents ("exec:<swarm_id>:<member_name>") which have no local
	// Antigravity session or active_convs hook shard on disk.
	ExecConvIDPrefix = "exec:"

	// ExecAuthEnvelopeVersion is the current schema version for ExecAuthEnvelope.
	ExecAuthEnvelopeVersion = 1

	// Subprocess environment keys used to pass Style #3 executable auth metadata.
	EnvExecAuthEnvelope  = "NECTERE_EXEC_AUTH_ENVELOPE"
	EnvExecSidecarURL    = "NECTERE_SIDECAR_URL"
	EnvExecToken         = "NECTERE_EXEC_TOKEN"
	EnvExecSwarmID       = "NECTERE_SWARM_ID"
	EnvExecMemberName    = "NECTERE_MEMBER_NAME"
	EnvExecRole          = "NECTERE_MEMBER_ROLE"
	EnvExecPublicID      = "NECTERE_PUBLIC_ID"
	EnvExecConvID        = "NECTERE_CONV_ID"
	EnvExecWorkspaceRoot = "NECTERE_WORKSPACE_ROOT"

	// ActiveConvsDirName is the sharded per-conversation metadata directory under baseDir.
	ActiveConvsDirName = "active_convs"

	// PreviousTokenGrace is the default grace period during which signatures
	// created with a prior sidecar token remain accepted after a hot restart.
	PreviousTokenGrace = 60 * time.Second
)

var shardTmpSeq atomic.Uint64

// ErrInvalidCallerSig is returned when an MCP tool call carries a forged or
// mismatched HMAC caller identity stamp.
var ErrInvalidCallerSig = errors.New("nectere mcp: invalid caller identity signature")

// ErrInvalidExecAuthEnvelope is returned when a Style #3 executable auth
// envelope is malformed, missing required member-binding fields, or targets a
// non-loopback sidecar URL.
var ErrInvalidExecAuthEnvelope = errors.New("nectere execauth: invalid Style #3 executable auth envelope")

// SwarmMetaEntry tracks a conversation's watermark and pending-action state
// within a single active swarm.
type SwarmMetaEntry struct {
	SwarmID          string `json:"swarm_id"`
	MemberName       string `json:"member_name"`
	Role             string `json:"role"`
	Status           string `json:"status"`
	Depth            int    `json:"depth"`
	ParentSwarmID    string `json:"parent_swarm_id,omitempty"`
	RelevantBoardSeq uint64 `json:"relevant_board_seq,omitempty"`
	BoardSeq         uint64 `json:"board_seq,omitempty"`
	LastSeenSeq      uint64 `json:"last_seen_seq,omitempty"`
	HasPendingAction bool   `json:"has_pending_action,omitempty"`
}

// Meta is the lightweight per-conversation record stored in
// active_convs/<sha256>.json (and legacy active_convs.json). JSON tags remain
// strictly backward-compatible with swarm.ActiveConvMeta while supporting
// multi-swarm watermark gating so PreInvocation can skip HTTP POSTs on quiet
// turns in O(1).
type Meta struct {
	ConversationID   string           `json:"conversation_id,omitempty"`
	SwarmID          string           `json:"swarm_id"`
	MemberName       string           `json:"member_name"`
	Role             string           `json:"role"`
	Status           string           `json:"status"`
	BoardSeq         uint64           `json:"board_seq,omitempty"`
	LastSeenSeq      uint64           `json:"last_seen_seq,omitempty"`
	HasPendingAction bool             `json:"has_pending_action,omitempty"`
	Swarms           []SwarmMetaEntry `json:"swarms,omitempty"`
	AnyUnread        bool             `json:"any_unread,omitempty"`
	AnyPendingAction bool             `json:"any_pending_action,omitempty"`
}

// RuntimeInfo is written by dag-runner to PLUGIN_DATA/runtime.json (and mirrored
// to ANTIGRAVITY_EXECUTABLE_DATA_DIR/runtime.json) so nectere-mcp, nectere-hook,
// and dag-ctl discover the sidecar cleanly inside the sandbox boundary.
type RuntimeInfo struct {
	Port                   int       `json:"port"`
	Token                  string    `json:"token"`
	PreviousToken          string    `json:"previous_token,omitempty"`
	PreviousTokenExpiresAt time.Time `json:"previous_token_expires_at,omitempty"`
	HMACKey                string    `json:"hmac_key,omitempty"`
	PID                    int       `json:"pid"`
	PIDNamespaced          bool      `json:"pid_namespaced,omitempty"`
	StartedAt              time.Time `json:"started_at"`
}

// EffectiveHMACKey returns the persisted HMAC key if present, falling back to
// the sidecar bearer Token for backward compatibility.
func (r *RuntimeInfo) EffectiveHMACKey() string {
	if r == nil {
		return ""
	}
	if k := strings.TrimSpace(r.HMACKey); k != "" {
		return k
	}
	return strings.TrimSpace(r.Token)
}

// knownAppDataDirs lists supported Antigravity appDataDir names under ~/.gemini/.
var knownAppDataDirs = []string{
	"antigravity",
	"antigravity-ide",
	"antigravity-cli",
}

// RuntimePaths returns candidate runtime.json locations in priority order.
func RuntimePaths() []string {
	var paths []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		for _, ex := range paths {
			if ex == p {
				return
			}
		}
		paths = append(paths, p)
	}
	add(os.Getenv("NECTERE_RUNTIME_FILE"))
	if pd := strings.TrimSpace(os.Getenv("PLUGIN_DATA")); pd != "" {
		add(filepath.Join(pd, "runtime.json"))
	}
	if dd := strings.TrimSpace(os.Getenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR")); dd != "" {
		add(filepath.Join(dd, "runtime.json"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		for _, appDir := range knownAppDataDirs {
			add(filepath.Join(home, ".gemini", appDir, "plugin_data", "nectere", "runtime.json"))
			add(filepath.Join(home, ".gemini", appDir, "sidecar_data", "nectere", "dag_runner", "data", "runtime.json"))
		}
	}
	return paths
}

// ActiveConvsPaths returns candidate active_convs.json locations for fast-path hook checks.
func ActiveConvsPaths() []string {
	var paths []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		for _, ex := range paths {
			if ex == p {
				return
			}
		}
		paths = append(paths, p)
	}
	if pd := strings.TrimSpace(os.Getenv("PLUGIN_DATA")); pd != "" {
		add(filepath.Join(pd, "active_convs.json"))
	}
	if dd := strings.TrimSpace(os.Getenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR")); dd != "" {
		add(filepath.Join(dd, "active_convs.json"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		for _, appDir := range knownAppDataDirs {
			add(filepath.Join(home, ".gemini", appDir, "plugin_data", "nectere", "active_convs.json"))
			add(filepath.Join(home, ".gemini", appDir, "sidecar_data", "nectere", "dag_runner", "data", "active_convs.json"))
		}
	}
	return paths
}

// ActiveConvsBaseDirs returns candidate base directories containing active_convs/
// shards (or legacy active_convs.json) in priority order.
func ActiveConvsBaseDirs() []string {
	acPaths := ActiveConvsPaths()
	dirs := make([]string, 0, len(acPaths))
	for _, p := range acPaths {
		dirs = append(dirs, filepath.Dir(p))
	}
	return dirs
}

// IsSyntheticConvID reports whether convID is empty or a synthetic transport
// identifier (such as "comlink:<swarmID>:<member>" or "exec:<swarmID>:<member>")
// that has no local Antigravity session and must never be written as an active_convs shard.
func IsSyntheticConvID(convID string) bool {
	trimmed := strings.TrimSpace(convID)
	return trimmed == "" || strings.HasPrefix(trimmed, "comlink:") || strings.HasPrefix(trimmed, ExecConvIDPrefix)
}

// IsExecConvID reports whether convID is a Style #3 executable agent synthetic
// conversation identifier ("exec:<swarm_id>:<member_name>").
func IsExecConvID(convID string) bool {
	return strings.HasPrefix(strings.TrimSpace(convID), ExecConvIDPrefix)
}

// ExecConvID constructs the canonical synthetic conversation ID for a Style #3
// executable member ("exec:<swarm_id>:<member_name>").
func ExecConvID(swarmID, memberName string) string {
	s := strings.TrimSpace(swarmID)
	m := strings.TrimSpace(memberName)
	if s == "" || m == "" {
		return ""
	}
	return ExecConvIDPrefix + s + ":" + m
}

// ShardsDir returns the per-conversation active_convs shard directory under baseDir.
func ShardsDir(baseDir string) string {
	baseDir = strings.TrimSpace(baseDir)
	if baseDir == "" {
		return ""
	}
	return filepath.Join(baseDir, ActiveConvsDirName)
}

// ShardPath returns the deterministic SHA-256 shard file path
// (<baseDir>/active_convs/<hex(sha256(convID))>.json), or "" if baseDir is
// empty or convID is empty/synthetic.
func ShardPath(baseDir, convID string) string {
	dir := ShardsDir(baseDir)
	if dir == "" || IsSyntheticConvID(convID) {
		return ""
	}
	sum := sha256.Sum256([]byte(convID))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".json")
}

// NormalizeMeta populates ConversationID, AnyUnread, AnyPendingAction, and
// legacy top-level fields (from the deepest active membership when Swarms is
// non-empty).
func NormalizeMeta(convID string, meta Meta) Meta {
	meta.ConversationID = convID
	if len(meta.Swarms) == 0 {
		meta.AnyUnread = meta.BoardSeq > meta.LastSeenSeq
		meta.AnyPendingAction = meta.HasPendingAction
		return meta
	}

	swarms := make([]SwarmMetaEntry, len(meta.Swarms))
	copy(swarms, meta.Swarms)
	meta.Swarms = swarms

	best := swarms[0]
	bestActive := isActiveMemberStatus(best.Status)
	var anyUnread, anyPending bool
	for _, entry := range swarms {
		if entry.RelevantBoardSeq > entry.LastSeenSeq {
			anyUnread = true
		}
		if entry.HasPendingAction {
			anyPending = true
		}
		entryActive := isActiveMemberStatus(entry.Status)
		if (entryActive && !bestActive) || (entryActive == bestActive && (entry.Depth > best.Depth || (entry.Depth == best.Depth && entry.SwarmID > best.SwarmID))) {
			best = entry
			bestActive = entryActive
		}
	}

	meta.SwarmID = best.SwarmID
	meta.MemberName = best.MemberName
	meta.Role = best.Role
	meta.Status = best.Status
	meta.BoardSeq = best.BoardSeq
	meta.LastSeenSeq = best.LastSeenSeq
	meta.HasPendingAction = best.HasPendingAction
	meta.AnyUnread = anyUnread
	meta.AnyPendingAction = anyPending
	return meta
}

func isActiveMemberStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "killed", "completed", "cancelled", "pruned", "failed":
		return false
	default:
		return true
	}
}

func ensureShardsDir(baseDir string) (string, error) {
	shardsDir := ShardsDir(baseDir)
	if shardsDir == "" {
		return "", errors.New("active_convs base dir is required")
	}
	info, err := os.Lstat(shardsDir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(shardsDir, 0o700); mkErr != nil {
			return "", fmt.Errorf("create active_convs dir: %w", mkErr)
		}
		_ = os.Chmod(shardsDir, 0o700)
		info, err = os.Lstat(shardsDir)
	}
	if err != nil {
		return "", fmt.Errorf("stat active_convs dir: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("active_convs dir %q is a symlink", shardsDir)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("active_convs path %q is not a directory", shardsDir)
	}
	return shardsDir, nil
}

func checkRegularNonSymlink(path string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return true, fmt.Errorf("active_convs path %q is a symlink", path)
	}
	if !info.Mode().IsRegular() {
		return true, fmt.Errorf("active_convs path %q is not a regular file", path)
	}
	return true, nil
}

// WriteConvMeta atomically writes a per-conversation shard under
// <baseDir>/active_convs/<sha256(convID)>.json with mode 0600, skipping empty
// or synthetic "comlink:" conversation IDs.
func WriteConvMeta(baseDir, convID string, meta Meta) error {
	if IsSyntheticConvID(convID) {
		return nil
	}
	if _, err := ensureShardsDir(baseDir); err != nil {
		return err
	}
	target := ShardPath(baseDir, convID)
	if _, err := checkRegularNonSymlink(target); err != nil {
		return err
	}

	normalized := NormalizeMeta(convID, meta)
	raw, err := json.Marshal(normalized)
	if err != nil {
		return fmt.Errorf("marshal active_convs shard: %w", err)
	}

	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), shardTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create active_convs shard temp: %w", err)
	}
	if _, werr := f.Write(raw); werr != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write active_convs shard temp: %w", werr)
	}
	if cerr := f.Close(); cerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close active_convs shard temp: %w", cerr)
	}
	if rerr := os.Rename(tmp, target); rerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename active_convs shard: %w", rerr)
	}
	_ = os.Chmod(target, 0o600)
	return nil
}

// RemoveConvMeta deletes a conversation's shard file after verifying via
// os.Lstat that neither active_convs/ nor the shard target is a symlink.
func RemoveConvMeta(baseDir, convID string) error {
	if IsSyntheticConvID(convID) {
		return nil
	}
	shardsDir := ShardsDir(baseDir)
	if shardsDir == "" {
		return nil
	}
	dirInfo, err := os.Lstat(shardsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat active_convs dir: %w", err)
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return fmt.Errorf("active_convs path %q is not a regular directory", shardsDir)
	}

	target := ShardPath(baseDir, convID)
	exists, err := checkRegularNonSymlink(target)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// ReadConvMeta reads a single conversation's metadata in O(1) from
// <baseDir>/active_convs/<sha256(convID)>.json and verifies exact
// ConversationID equality. It falls back to legacy active_convs.json ONLY when
// the active_convs/ directory itself returns os.ErrNotExist.
func ReadConvMeta(baseDir, convID string) (Meta, bool, error) {
	if strings.TrimSpace(baseDir) == "" || IsSyntheticConvID(convID) {
		return Meta{}, false, nil
	}
	shardsDir := ShardsDir(baseDir)
	dirInfo, err := os.Lstat(shardsDir)
	if errors.Is(err, os.ErrNotExist) {
		return readLegacyConvMeta(baseDir, convID)
	}
	if err != nil {
		return Meta{}, false, fmt.Errorf("stat active_convs dir: %w", err)
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 {
		return Meta{}, false, fmt.Errorf("active_convs dir %q is a symlink", shardsDir)
	}
	if !dirInfo.IsDir() {
		return Meta{}, false, fmt.Errorf("active_convs path %q is not a directory", shardsDir)
	}

	target := ShardPath(baseDir, convID)
	exists, err := checkRegularNonSymlink(target)
	if err != nil {
		return Meta{}, false, err
	}
	if !exists {
		return Meta{}, false, nil
	}
	raw, err := os.ReadFile(target)
	if errors.Is(err, os.ErrNotExist) {
		return Meta{}, false, nil
	}
	if err != nil {
		return Meta{}, false, fmt.Errorf("read active_convs shard %q: %w", target, err)
	}
	var meta Meta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return Meta{}, false, fmt.Errorf("parse active_convs shard %q: %w", target, err)
	}
	if meta.ConversationID != convID {
		return Meta{}, false, fmt.Errorf("active_convs shard %q conversation_id mismatch: got %q, want %q", target, meta.ConversationID, convID)
	}
	return meta, true, nil
}

func readLegacyConvMeta(baseDir, convID string) (Meta, bool, error) {
	legacyPath := filepath.Join(strings.TrimSpace(baseDir), "active_convs.json")
	exists, err := checkRegularNonSymlink(legacyPath)
	if err != nil {
		return Meta{}, false, err
	}
	if !exists {
		return Meta{}, false, nil
	}
	raw, err := os.ReadFile(legacyPath)
	if errors.Is(err, os.ErrNotExist) {
		return Meta{}, false, nil
	}
	if err != nil {
		return Meta{}, false, fmt.Errorf("read legacy active_convs.json %q: %w", legacyPath, err)
	}
	var idx map[string]Meta
	if err := json.Unmarshal(raw, &idx); err != nil {
		return Meta{}, false, fmt.Errorf("parse legacy active_convs.json %q: %w", legacyPath, err)
	}
	meta, ok := idx[convID]
	if !ok {
		return Meta{}, false, nil
	}
	if meta.ConversationID != "" && meta.ConversationID != convID {
		return Meta{}, false, fmt.Errorf("legacy active_convs.json %q conversation_id mismatch for %q: got %q", legacyPath, convID, meta.ConversationID)
	}
	return meta, true, nil
}

// ReconcileShards ensures <baseDir>/active_convs/ exists (0700), prunes stale
// orphan *.json shards not in activeConvIDs (with os.Lstat non-symlink guard),
// and removes any legacy <baseDir>/active_convs.json.
func ReconcileShards(baseDir string, activeConvIDs map[string]struct{}) error {
	shardsDir, err := ensureShardsDir(baseDir)
	if err != nil {
		return err
	}

	keepNames := make(map[string]struct{}, len(activeConvIDs))
	for convID := range activeConvIDs {
		if IsSyntheticConvID(convID) {
			continue
		}
		sum := sha256.Sum256([]byte(convID))
		keepNames[hex.EncodeToString(sum[:])+".json"] = struct{}{}
	}

	entries, err := os.ReadDir(shardsDir)
	if err != nil {
		return fmt.Errorf("read active_convs dir: %w", err)
	}

	var firstErr error
	recordErr := func(e error) {
		if e != nil && firstErr == nil {
			firstErr = e
		}
	}

	for _, ent := range entries {
		name := ent.Name()
		if !strings.HasSuffix(name, ".json") {
			if strings.Contains(name, ".json.tmp.") {
				p := filepath.Join(shardsDir, name)
				if exists, lerr := checkRegularNonSymlink(p); lerr == nil && exists {
					_ = os.Remove(p)
				}
			}
			continue
		}
		if _, keep := keepNames[name]; keep {
			continue
		}
		p := filepath.Join(shardsDir, name)
		exists, lerr := checkRegularNonSymlink(p)
		if lerr != nil {
			recordErr(lerr)
			continue
		}
		if exists {
			if rerr := os.Remove(p); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				recordErr(rerr)
			}
		}
	}

	legacyPath := filepath.Join(strings.TrimSpace(baseDir), "active_convs.json")
	exists, lerr := checkRegularNonSymlink(legacyPath)
	if lerr != nil {
		recordErr(lerr)
	} else if exists {
		if rerr := os.Remove(legacyPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			recordErr(rerr)
		}
	}

	return firstErr
}

// DefaultSidecarDataDir returns the fallback sidecar data directory when
// ANTIGRAVITY_EXECUTABLE_DATA_DIR is unset, preferring an existing ~/.gemini/<surface>
// directory across Antigravity surfaces.
func DefaultSidecarDataDir(home string) string {
	home = strings.TrimSpace(home)
	if home == "" {
		return ""
	}
	chosen := knownAppDataDirs[0]
	for _, appDir := range knownAppDataDirs {
		if info, err := os.Stat(filepath.Join(home, ".gemini", appDir)); err == nil && info.IsDir() {
			chosen = appDir
			break
		}
	}
	return filepath.Join(home, ".gemini", chosen, "sidecar_data", "nectere", "dag_runner", "data")
}

// ResolveBrainDir resolves the active surface's conversation brain directory
// (<appDataDir>/brain) from PLUGIN_DATA / ANTIGRAVITY_EXECUTABLE_DATA_DIR first,
// falling back to an existing ~/.gemini/antigravity*/brain directory.
func ResolveBrainDir(pluginDataDir, dataDir, home string) string {
	for _, candidate := range []string{pluginDataDir, dataDir} {
		if appDir := inferAppDataDir(candidate); appDir != "" {
			return filepath.Join(appDir, "brain")
		}
	}
	home = strings.TrimSpace(home)
	if home == "" {
		return ""
	}
	for _, appDir := range knownAppDataDirs {
		p := filepath.Join(home, ".gemini", appDir, "brain")
		if info, err := os.Stat(p); err == nil && info.IsDir() {
			return p
		}
	}
	return filepath.Join(home, ".gemini", knownAppDataDirs[0], "brain")
}

func inferAppDataDir(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	cur := filepath.Clean(p)
	for {
		base := filepath.Base(cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			return ""
		}
		if base == "plugin_data" || base == "sidecar_data" {
			return parent
		}
		cur = parent
	}
}

// DiscoverRuntime loads the active runtime.json.
//   - Explicit override env var (NECTERE_RUNTIME_FILE)
//     wins immediately if valid.
//   - Otherwise, candidates with a live same-user PID are preferred over stale ones,
//     choosing the newest StartedAt among live candidates so a stale file whose PID
//     was reused never shadows a newer sidecar. When only one candidate path exists,
//     only that single file is read.
//   - If no candidate reports a live PID, the valid candidate with the newest
//     StartedAt timestamp is returned.
func DiscoverRuntime() (*RuntimeInfo, string, error) {
	for _, envKey := range []string{"NECTERE_RUNTIME_FILE"} {
		if p := strings.TrimSpace(os.Getenv(envKey)); p != "" {
			raw, err := os.ReadFile(p)
			if err == nil {
				var rt RuntimeInfo
				if json.Unmarshal(raw, &rt) == nil && rt.Port > 0 {
					return &rt, p, nil
				}
			}
		}
	}

	paths := RuntimePaths()
	var (
		bestLive     *RuntimeInfo
		bestLivePath string
		bestAny      *RuntimeInfo
		bestAnyPath  string
		lastErr      error
	)
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			lastErr = err
			continue
		}
		var rt RuntimeInfo
		if err := json.Unmarshal(raw, &rt); err != nil || rt.Port <= 0 {
			lastErr = fmt.Errorf("invalid runtime.json at %q", p)
			continue
		}
		// Under Linux sidecar-sandbox (CLONE_NEWPID), dag-runner observes PID 1/2
		// inside its isolated namespace, which cannot match a same-user host PID.
		// Treat explicitly namespaced entries alongside live host PIDs so a newer
		// sandboxed sidecar is never shadowed by an older unsandboxed runtime.json.
		if isLivePID(rt.PID) || rt.PIDNamespaced || (rt.PID > 0 && rt.PID <= 2) {
			if len(paths) == 1 {
				cp := rt
				return &cp, p, nil
			}
			if bestLive == nil || rt.StartedAt.After(bestLive.StartedAt) {
				cp := rt
				bestLive = &cp
				bestLivePath = p
			}
			continue
		}
		if bestAny == nil || rt.StartedAt.After(bestAny.StartedAt) {
			cp := rt
			bestAny = &cp
			bestAnyPath = p
		}
	}
	if bestLive != nil {
		return bestLive, bestLivePath, nil
	}
	if bestAny != nil {
		return bestAny, bestAnyPath, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no runtime.json candidate paths available")
	}
	return nil, "", fmt.Errorf("discover dag-runner runtime: %w", lastErr)
}

func isLivePID(pid int) bool {
	if pid <= 0 {
		return false
	}
	// Require err == nil (same UID) so EPERM from another user's reused PID
	// is never mistaken for our sidecar.
	return syscall.Kill(pid, 0) == nil
}

// LoadOrCreateHMACKey loads a persisted 0600 HMAC signing secret from
// filepath.Join(dir, "hmac.key"), or atomically creates a new 32-byte random
// hex secret if none exists yet. Persisting this key across sidecar restarts
// prevents in-flight MCP calls from failing with ErrInvalidCallerSig.
func LoadOrCreateHMACKey(dir string) (string, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return "", errors.New("hmac key dir is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create hmac key dir: %w", err)
	}
	keyPath := filepath.Join(dir, "hmac.key")
	if raw, err := os.ReadFile(keyPath); err == nil {
		if k := strings.TrimSpace(string(raw)); len(k) >= 32 {
			return k, nil
		}
	}

	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate hmac key: %w", err)
	}
	key := hex.EncodeToString(buf[:])

	tmp := fmt.Sprintf("%s.tmp.%d.%d", keyPath, os.Getpid(), time.Now().UnixNano())
	if err := os.WriteFile(tmp, []byte(key+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("write hmac key temp: %w", err)
	}
	if err := os.Rename(tmp, keyPath); err != nil {
		_ = os.Remove(tmp)
		// Another process may have raced and written the key first.
		if raw, rerr := os.ReadFile(keyPath); rerr == nil {
			if k := strings.TrimSpace(string(raw)); len(k) >= 32 {
				return k, nil
			}
		}
		return "", fmt.Errorf("persist hmac key: %w", err)
	}
	_ = os.Chmod(keyPath, 0o600)
	return key, nil
}

// RotateRuntimeTokens computes the PreviousToken and 60s grace expiration for
// a newly started sidecar given any previous RuntimeInfo on disk.
func RotateRuntimeTokens(prev *RuntimeInfo, newToken string, now time.Time) (prevToken string, prevExpiresAt time.Time) {
	if prev == nil {
		return "", time.Time{}
	}
	oldTok := strings.TrimSpace(prev.Token)
	if oldTok == "" || oldTok == strings.TrimSpace(newToken) {
		return "", time.Time{}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return oldTok, now.UTC().Add(PreviousTokenGrace)
}

// SignCaller computes a domain-separated HMAC-SHA256 binding Antigravity's trusted
// PreToolUse conversationId + stepIdx + toolName using the signing key/token.
func SignCaller(token, convID string, stepIdx int, toolName string) string {
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write([]byte("nectere-caller/v1|"))
	mac.Write([]byte(convID))
	mac.Write([]byte("|"))
	mac.Write([]byte(strconv.Itoa(stepIdx)))
	mac.Write([]byte("|"))
	mac.Write([]byte(NormalizeToolName(toolName)))
	return hex.EncodeToString(mac.Sum(nil))
}

// NormalizeToolName strips optional Antigravity MCP prefixes (e.g. "mcp_nectere_" or
// plugin-namespaced "mcp_nectere_nectere_").
func NormalizeToolName(name string) string {
	n := strings.TrimSpace(name)
	if strings.HasPrefix(n, "mcp_") {
		if idx := strings.Index(n, "_nex_"); idx >= 0 {
			return n[idx+1:]
		}
	}
	n = strings.TrimPrefix(n, "mcp_nectere_")
	return n
}

// VerifyAndStripCaller validates any _caller_* stamp in args, strips those
// internal fields from args, and returns the authenticated conversationId.
// If _caller_sig is present and invalid, VerifyAndStripCaller ALWAYS fails closed.
func VerifyAndStripCaller(token, toolName string, args map[string]any) (convID string, verified bool, err error) {
	return VerifyCallerWithFallback(token, "", time.Time{}, toolName, args)
}

// VerifyCallerWithFallback validates and strips _caller_* fields from args using
// primary token first, falling back to prevToken only if prevToken is non-empty,
// prevExpiresAt is non-zero, and the current time is before prevExpiresAt.
// Always fails closed on forged, missing-expiry, or expired signatures.
func VerifyCallerWithFallback(token, prevToken string, prevExpiresAt time.Time, toolName string, args map[string]any) (convID string, verified bool, err error) {
	if args == nil {
		return "", false, nil
	}
	rawConv, hasConv := args[CallerConvField]
	rawStep, _ := args[CallerStepField]
	rawSig, hasSig := args[CallerSigField]

	delete(args, CallerConvField)
	delete(args, CallerStepField)
	delete(args, CallerSigField)

	if !hasSig && !hasConv {
		return "", false, nil
	}
	convStr, _ := rawConv.(string)
	sigStr, _ := rawSig.(string)
	stepIdx := intFromAny(rawStep)

	if hasConv && !hasSig {
		// Never accept an unsigned _caller_conv_id injected by an LLM!
		return "", false, ErrInvalidCallerSig
	}
	if strings.TrimSpace(convStr) == "" || strings.TrimSpace(sigStr) == "" {
		return "", false, ErrInvalidCallerSig
	}
	lowerSig := []byte(strings.ToLower(strings.TrimSpace(sigStr)))

	if tok := strings.TrimSpace(token); tok != "" {
		expected := SignCaller(tok, convStr, stepIdx, toolName)
		if subtle.ConstantTimeCompare(lowerSig, []byte(expected)) == 1 {
			return convStr, true, nil
		}
	}
	if prev := strings.TrimSpace(prevToken); prev != "" && !prevExpiresAt.IsZero() && time.Now().Before(prevExpiresAt) {
		expectedPrev := SignCaller(prev, convStr, stepIdx, toolName)
		if subtle.ConstantTimeCompare(lowerSig, []byte(expectedPrev)) == 1 {
			return convStr, true, nil
		}
	}
	return "", false, ErrInvalidCallerSig
}

func intFromAny(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int32:
		return int(x)
	case int64:
		return int(x)
	case float64:
		return int(x)
	case json.Number:
		n, _ := x.Int64()
		return int(n)
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(x))
		return n
	default:
		return 0
	}
}

// ExecAuthEnvelope carries Style #3 executable agent bootstrap and member-scoped
// authentication metadata passed via stdin init payloads or subprocess
// environment variables without exposing the host sidecar master bearer token.
type ExecAuthEnvelope struct {
	Version        int       `json:"version"`
	SidecarURL     string    `json:"sidecar_url"`
	ExecToken      string    `json:"exec_token"`
	SwarmID        string    `json:"swarm_id"`
	MemberName     string    `json:"member_name"`
	Role           string    `json:"role"`
	PublicID       string    `json:"public_id"`
	ConversationID string    `json:"conversation_id,omitempty"`
	WorkspaceRoot  string    `json:"workspace_root,omitempty"`
	ExpiresAt      time.Time `json:"expires_at,omitempty"`
}

// Normalize trims string fields, fills default Version=1, and derives the
// canonical exec:<swarm_id>:<member_name> ConversationID when omitted.
func (e ExecAuthEnvelope) Normalize() ExecAuthEnvelope {
	e.SidecarURL = strings.TrimRight(strings.TrimSpace(e.SidecarURL), "/")
	e.ExecToken = strings.TrimSpace(e.ExecToken)
	e.SwarmID = strings.TrimSpace(e.SwarmID)
	e.MemberName = strings.TrimSpace(e.MemberName)
	e.Role = strings.TrimSpace(e.Role)
	e.PublicID = strings.TrimSpace(e.PublicID)
	e.ConversationID = strings.TrimSpace(e.ConversationID)
	e.WorkspaceRoot = strings.TrimSpace(e.WorkspaceRoot)
	if e.Version == 0 {
		e.Version = ExecAuthEnvelopeVersion
	}
	if e.ConversationID == "" && e.SwarmID != "" && e.MemberName != "" {
		e.ConversationID = ExecConvID(e.SwarmID, e.MemberName)
	}
	return e
}

// ValidateExecAuthEnvelope checks that a Style #3 executable auth envelope is
// well-formed, bound to a single member, and strictly scoped to a loopback
// sidecar URL so bearer tokens cannot exfiltrate off-host.
func ValidateExecAuthEnvelope(env ExecAuthEnvelope) error {
	if env.Version != 0 && env.Version != ExecAuthEnvelopeVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidExecAuthEnvelope, env.Version)
	}
	for _, s := range []string{env.SidecarURL, env.ExecToken, env.SwarmID, env.MemberName, env.Role, env.PublicID, env.ConversationID} {
		for _, r := range s {
			if r < 0x20 || r == 0x7f {
				return fmt.Errorf("%w: control character in auth envelope", ErrInvalidExecAuthEnvelope)
			}
		}
	}
	n := env.Normalize()
	if n.SidecarURL == "" || !IsLoopbackURL(n.SidecarURL) {
		return fmt.Errorf("%w: sidecar_url %q must be a valid loopback URL", ErrInvalidExecAuthEnvelope, n.SidecarURL)
	}
	if n.ExecToken == "" || n.SwarmID == "" || n.MemberName == "" || n.Role == "" || n.PublicID == "" {
		return fmt.Errorf("%w: exec_token, swarm_id, member_name, role, and public_id are required", ErrInvalidExecAuthEnvelope)
	}
	return nil
}

// MarshalExecAuthEnvelope normalizes, validates, and serializes env as compact JSON.
func MarshalExecAuthEnvelope(env ExecAuthEnvelope) (string, error) {
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return "", err
	}
	b, err := json.Marshal(env.Normalize())
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidExecAuthEnvelope, err)
	}
	return string(b), nil
}

// ParseExecAuthEnvelope parses a Style #3 executable auth envelope from JSON.
// It accepts either a direct ExecAuthEnvelope JSON object or a wrapper object
// carrying an "exec_auth" field (such as a Style #3 stdin init message).
func ParseExecAuthEnvelope(raw []byte) (ExecAuthEnvelope, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return ExecAuthEnvelope{}, fmt.Errorf("%w: empty payload", ErrInvalidExecAuthEnvelope)
	}
	var wrapper struct {
		ExecAuth *ExecAuthEnvelope `json:"exec_auth"`
	}
	if err := json.Unmarshal([]byte(trimmed), &wrapper); err == nil && wrapper.ExecAuth != nil {
		env := *wrapper.ExecAuth
		if err := ValidateExecAuthEnvelope(env); err != nil {
			return ExecAuthEnvelope{}, err
		}
		return env.Normalize(), nil
	}
	var env ExecAuthEnvelope
	if err := json.Unmarshal([]byte(trimmed), &env); err != nil {
		return ExecAuthEnvelope{}, fmt.Errorf("%w: %v", ErrInvalidExecAuthEnvelope, err)
	}
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return ExecAuthEnvelope{}, err
	}
	return env.Normalize(), nil
}

// ExecAuthEnvelopeToEnv serializes env into KEY=VALUE environment entries
// suitable for passing as extra args to SanitizedSubprocessEnv.
func ExecAuthEnvelopeToEnv(env ExecAuthEnvelope) ([]string, error) {
	raw, err := MarshalExecAuthEnvelope(env)
	if err != nil {
		return nil, err
	}
	n := env.Normalize()
	out := []string{
		EnvExecAuthEnvelope + "=" + raw,
		EnvExecSidecarURL + "=" + n.SidecarURL,
		EnvExecToken + "=" + n.ExecToken,
		EnvExecSwarmID + "=" + n.SwarmID,
		EnvExecMemberName + "=" + n.MemberName,
		EnvExecRole + "=" + n.Role,
		EnvExecPublicID + "=" + n.PublicID,
		EnvExecConvID + "=" + n.ConversationID,
	}
	if n.WorkspaceRoot != "" {
		out = append(out, EnvExecWorkspaceRoot+"="+n.WorkspaceRoot)
	}
	return out, nil
}

// ParseExecAuthEnvelopeFromEnv loads a Style #3 executable auth envelope from
// environment variables (using os.Getenv when getenv is nil). Returns
// (zero, false, nil) when no NC-2 exec auth env vars are present so regular
// hook and CLI flows are unaffected.
func ParseExecAuthEnvelopeFromEnv(getenv func(string) string) (ExecAuthEnvelope, bool, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	rawEnv := strings.TrimSpace(getenv(EnvExecAuthEnvelope))
	sidecarURL := strings.TrimSpace(getenv(EnvExecSidecarURL))
	execToken := strings.TrimSpace(getenv(EnvExecToken))
	swarmID := strings.TrimSpace(getenv(EnvExecSwarmID))
	memberName := strings.TrimSpace(getenv(EnvExecMemberName))
	role := strings.TrimSpace(getenv(EnvExecRole))
	publicID := strings.TrimSpace(getenv(EnvExecPublicID))
	convID := strings.TrimSpace(getenv(EnvExecConvID))
	wsRoot := strings.TrimSpace(getenv(EnvExecWorkspaceRoot))

	// Key presence on actual NC-2 exec auth envelope/token/sidecar URL so stray
	// metadata variables (e.g. NECTERE_SWARM_ID alone in non-exec or offline runs)
	// do not trigger spurious exec-auth parse errors.
	if rawEnv == "" && sidecarURL == "" && execToken == "" {
		return ExecAuthEnvelope{}, false, nil
	}

	var env ExecAuthEnvelope
	if rawEnv != "" {
		if err := json.Unmarshal([]byte(rawEnv), &env); err != nil {
			return ExecAuthEnvelope{}, true, fmt.Errorf("%w: parse %s: %v", ErrInvalidExecAuthEnvelope, EnvExecAuthEnvelope, err)
		}
	}
	if sidecarURL != "" {
		env.SidecarURL = sidecarURL
	}
	if execToken != "" {
		env.ExecToken = execToken
	}
	if swarmID != "" {
		env.SwarmID = swarmID
	}
	if memberName != "" {
		env.MemberName = memberName
	}
	if role != "" {
		env.Role = role
	}
	if publicID != "" {
		env.PublicID = publicID
	}
	if convID != "" {
		env.ConversationID = convID
	}
	if wsRoot != "" {
		env.WorkspaceRoot = wsRoot
	}
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return ExecAuthEnvelope{}, true, err
	}
	return env.Normalize(), true, nil
}

// ExtractAndStripExecToken removes CallerExecTokenField ("_caller_exec_token")
// from an MCP tool arguments map and returns its trimmed string value without
// modifying or disturbing standard hook _caller_* HMAC fields.
func ExtractAndStripExecToken(args map[string]any) (string, bool) {
	if args == nil {
		return "", false
	}
	raw, ok := args[CallerExecTokenField]
	if !ok {
		return "", false
	}
	delete(args, CallerExecTokenField)
	s, _ := raw.(string)
	s = strings.TrimSpace(s)
	return s, s != ""
}
