// Package activeconv provides zero-dependency active-conversation metadata,
// fast sidecar runtime discovery, and restart-safe HMAC caller authentication
// shared by cmd/nectere-hook and internal/mcp without pulling internal/swarm
// or Nexum cryptographic dependencies.
package activeconv

import (
	"cmp"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	CallerConvField      = "_caller_conv_id"
	CallerStepField      = "_caller_step_idx"
	CallerSigField       = "_caller_sig"
	CallerExecTokenField = "_caller_exec_token"

	ExecConvIDPrefix        = "exec:"
	RelayConvIDPrefix       = "relay:"
	ExecAuthEnvelopeVersion = 1

	EnvExecAuthEnvelope  = "NECTERE_EXEC_AUTH_ENVELOPE"
	EnvExecSidecarURL    = "NECTERE_SIDECAR_URL"
	EnvExecToken         = "NECTERE_EXEC_TOKEN"
	EnvExecSwarmID       = "NECTERE_SWARM_ID"
	EnvExecMemberName    = "NECTERE_MEMBER_NAME"
	EnvExecRole          = "NECTERE_MEMBER_ROLE"
	EnvExecPublicID      = "NECTERE_PUBLIC_ID"
	EnvExecConvID        = "NECTERE_CONV_ID"
	EnvExecWorkspaceRoot = "NECTERE_WORKSPACE_ROOT"

	// AntigravityHostID is the persisted host ID and the historical data directory name.
	AntigravityHostID = "jetski"

	ActiveConvsDirName = "active_convs"
	PreviousTokenGrace = 60 * time.Second
)

var (
	shardTmpSeq                atomic.Uint64
	ErrInvalidCallerSig        = errors.New("nectere mcp: invalid caller identity signature")
	ErrInvalidExecAuthEnvelope = errors.New("nectere execauth: invalid Style #3 executable auth envelope")
	knownAppDataDirs           = []string{"antigravity", AntigravityHostID, "antigravity-ide", "antigravity-cli"}
)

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
	TurnLoopActive   bool             `json:"turn_loop_active,omitempty"`
}

type RuntimeInfo struct {
	Port                   int       `json:"port"`
	Token                  string    `json:"token"`
	PreviousToken          string    `json:"previous_token,omitempty"`
	PreviousTokenExpiresAt time.Time `json:"previous_token_expires_at,omitempty"`
	// HMACKey is the daemon caller-signing secret.
	//
	// SECURITY: this field is NEVER written to runtime.json. runtime.json is a
	// worker-readable file: every spawned worker can read the plugin data
	// directory, and the sidecar token in the same file is handed to every
	// worker as a bearer credential. Publishing the HMAC key there made
	// "sign a request as any member of the swarm" available to every worker.
	//
	// The key is read from the separate 0600 file at <data_dir>/hmac.key (see
	// LoadOrCreateHMACKey). This field is retained only so that a daemon
	// process can pass the key in memory, and so that an old runtime.json
	// written before this change is still understood when read from a trusted
	// (non-worker) location.
	HMACKey       string    `json:"hmac_key,omitempty"`
	Host          string    `json:"host,omitempty"`
	PID           int       `json:"pid"`
	PIDNamespaced bool      `json:"pid_namespaced,omitempty"`
	StartedAt     time.Time `json:"started_at"`
}

// EffectiveHMACKey returns the caller-signing secret to use.
//
// SECURITY: the sidecar token is NOT a valid substitute for the HMAC key. The
// sidecar token is a bearer credential distributed to EVERY worker, so falling
// back to it would let any worker forge a caller stamp (or a member header)
// for any other member of the swarm.
//
// The token fallback is retained ONLY for the single-daemon bootstrap case
// where no persisted HMAC key file exists yet (LoadOrCreateHMACKey failure
// fallback in cmd/dag-runner). Callers that need a strict guarantee must check
// HMACKey directly.
func (r *RuntimeInfo) EffectiveHMACKey() string {
	if r == nil {
		return ""
	}
	return cmp.Or(strings.TrimSpace(r.HMACKey), strings.TrimSpace(r.Token))
}

func addCleanUniquePath(paths []string, p string) []string {
	if p = strings.TrimSpace(p); p == "" {
		return paths
	}
	p = filepath.Clean(p)
	if slices.Contains(paths, p) {
		return paths
	}
	return append(paths, p)
}

func envDataFilePaths(filename string) []string {
	var paths []string
	for _, key := range []string{"NECTERE_DATA_DIR", "PLUGIN_DATA", "ANTIGRAVITY_EXECUTABLE_DATA_DIR"} {
		if d := strings.TrimSpace(os.Getenv(key)); d != "" {
			paths = addCleanUniquePath(paths, filepath.Join(d, filename))
		}
	}
	if codexHome := strings.TrimSpace(os.Getenv("CODEX_HOME")); codexHome != "" {
		paths = addCleanUniquePath(paths, filepath.Join(codexHome, "plugin_data", "codex-nectere", filename))
	}
	if cursorConfigDir := strings.TrimSpace(os.Getenv("CURSOR_CONFIG_DIR")); cursorConfigDir != "" {
		paths = addCleanUniquePath(paths, filepath.Join(cursorConfigDir, "plugin_data", "cursor-nectere", filename))
	}
	if claudePluginData := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); claudePluginData != "" {
		paths = addCleanUniquePath(paths, filepath.Join(claudePluginData, filename))
	}
	if claudeConfigDir := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); claudeConfigDir != "" {
		paths = addCleanUniquePath(paths, filepath.Join(claudeConfigDir, "plugin_data", "claude-nectere", filename))
	}
	if openCodeConfigDir := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); openCodeConfigDir != "" {
		paths = addCleanUniquePath(paths, filepath.Join(openCodeConfigDir, "plugin_data", "opencode-nectere", filename))
	}
	return paths
}

func appendFallbackDataFilePaths(paths []string, filename string) []string {
	home, err := os.UserHomeDir()
	if err == nil && home != "" {
		for _, appDir := range knownAppDataDirs {
			for _, pluginName := range []string{"nectere", AntigravityHostID + "-nectere"} {
				paths = addCleanUniquePath(paths, filepath.Join(home, ".gemini", appDir, "plugin_data", pluginName, filename))
				paths = addCleanUniquePath(paths, filepath.Join(home, ".gemini", appDir, "sidecar_data", pluginName, "dag_runner", "data", filename))
			}
		}
		if codexDir := DefaultCodexDataDir(home); codexDir != "" {
			paths = addCleanUniquePath(paths, filepath.Join(codexDir, filename))
		}
		if cursorDir := DefaultCursorDataDir(home); cursorDir != "" {
			paths = addCleanUniquePath(paths, filepath.Join(cursorDir, filename))
		}
		if claudeDir := DefaultClaudeDataDir(home); claudeDir != "" {
			paths = addCleanUniquePath(paths, filepath.Join(claudeDir, filename))
		}
	}
	if openCodeDir := DefaultOpenCodeDataDir(home); openCodeDir != "" {
		paths = addCleanUniquePath(paths, filepath.Join(openCodeDir, filename))
	}
	return paths
}

// RuntimePaths returns candidate runtime.json locations in priority order.
func RuntimePaths() []string {
	var paths []string
	for _, key := range []string{"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE"} {
		paths = addCleanUniquePath(paths, os.Getenv(key))
	}
	for _, p := range envDataFilePaths("runtime.json") {
		paths = addCleanUniquePath(paths, p)
	}
	return appendFallbackDataFilePaths(paths, "runtime.json")
}

func siblingSidecarDataDir(dir string) string {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." {
		return ""
	}
	pluginName := filepath.Base(clean)
	parent := filepath.Dir(clean)
	if filepath.Base(parent) != "plugin_data" || pluginName == "" || pluginName == "." || pluginName == string(filepath.Separator) {
		return ""
	}
	return filepath.Join(filepath.Dir(parent), "sidecar_data", pluginName, "dag_runner", "data")
}

func addHMACKeyDir(dirs []string, dir string) []string {
	d := strings.TrimSpace(dir)
	if d == "" {
		return dirs
	}
	// Prefer the private sibling sidecar data dir (<root>/sidecar_data/<plugin>/dag_runner/data)
	// over the worker-readable plugin_data directory when both share a host layout.
	if sib := siblingSidecarDataDir(d); sib != "" {
		dirs = addCleanUniquePath(dirs, sib)
	}
	return addCleanUniquePath(dirs, d)
}

// HMACKeyDataDirs returns candidate directories that may hold the persisted
// caller-signing key, in the same priority order as RuntimePaths.
//
// The key lives in a 0600 file inside the daemon's own data directory
// (<data_dir>/hmac.key), NOT in runtime.json, because runtime.json is
// readable by every spawned worker.
func HMACKeyDataDirs() []string {
	var dirs []string
	if d := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")); d != "" {
		dirs = addCleanUniquePath(dirs, d)
	}
	for _, key := range []string{"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE"} {
		if p := strings.TrimSpace(os.Getenv(key)); p != "" {
			dirs = addHMACKeyDir(dirs, filepath.Dir(p))
		}
	}
	for _, p := range envDataFilePaths("runtime.json") {
		dirs = addHMACKeyDir(dirs, filepath.Dir(p))
	}
	if len(dirs) == 0 {
		for _, p := range appendFallbackDataFilePaths(nil, "runtime.json") {
			dirs = addHMACKeyDir(dirs, filepath.Dir(p))
		}
	}
	return dirs
}

// LoadPersistedHMACKeyForRuntime loads the persisted 0600 HMAC key matching the
// daemon that wrote runtimePath. An explicit NECTERE_DATA_DIR override wins;
// otherwise the sibling sidecar data directory is checked before runtimePath's
// own directory.
func LoadPersistedHMACKeyForRuntime(runtimePath string) string {
	if d := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR")); d != "" {
		if key := LoadPersistedHMACKey(d); key != "" {
			return key
		}
	}
	p := strings.TrimSpace(runtimePath)
	if p == "" {
		return ""
	}
	rtDir := filepath.Dir(filepath.Clean(p))
	if sib := siblingSidecarDataDir(rtDir); sib != "" {
		if key := LoadPersistedHMACKey(sib); key != "" {
			return key
		}
	}
	return LoadPersistedHMACKey(rtDir)
}

// LoadHMACKeyFromSearchPaths searches the standard data directories for the
// persisted caller-signing key and returns the first one found.
//
// Returns "" when no key file exists (for example before the daemon has
// created one, or when running against a daemon that uses the legacy
// token-as-key bootstrap).
func LoadHMACKeyFromSearchPaths() string {
	for _, dir := range HMACKeyDataDirs() {
		if key := LoadPersistedHMACKey(dir); key != "" {
			return key
		}
	}
	return ""
}

// ActiveConvsPaths returns candidate active_convs.json locations for fast-path hook checks.
func ActiveConvsPaths() []string {
	return appendFallbackDataFilePaths(envDataFilePaths("active_convs.json"), "active_convs.json")
}

// ActiveConvsBaseDirs returns deduplicated candidate base directories containing
// active_convs/ shards (or legacy active_convs.json) in priority order.
func ActiveConvsBaseDirs() []string {
	acPaths := ActiveConvsPaths()
	dirs := make([]string, 0, len(acPaths))
	var seenInfo []os.FileInfo
	for _, p := range acPaths {
		dir := filepath.Clean(filepath.Dir(p))
		if dir == "" || dir == "." || slices.Contains(dirs, dir) {
			continue
		}
		if info, err := os.Stat(dir); err == nil {
			if slices.ContainsFunc(seenInfo, func(ex os.FileInfo) bool { return os.SameFile(ex, info) }) {
				continue
			}
			seenInfo = append(seenInfo, info)
		}
		dirs = append(dirs, dir)
	}
	return dirs
}

func IsSyntheticConvID(convID string) bool {
	trimmed := strings.TrimSpace(convID)
	return trimmed == "" || strings.HasPrefix(trimmed, "comlink:") || strings.HasPrefix(trimmed, ExecConvIDPrefix) || strings.HasPrefix(trimmed, RelayConvIDPrefix)
}

func IsExecConvID(convID string) bool {
	return strings.HasPrefix(strings.TrimSpace(convID), ExecConvIDPrefix)
}

func ExecConvID(swarmID, memberName string) string {
	s, m := strings.TrimSpace(swarmID), strings.TrimSpace(memberName)
	if s == "" || m == "" {
		return ""
	}
	return ExecConvIDPrefix + s + ":" + m
}

func sha256JSONName(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:]) + ".json"
}

func ShardsDir(baseDir string) string {
	if baseDir = strings.TrimSpace(baseDir); baseDir == "" {
		return ""
	}
	return filepath.Join(baseDir, ActiveConvsDirName)
}

func ShardPath(baseDir, convID string) string {
	dir := ShardsDir(baseDir)
	if dir == "" || IsSyntheticConvID(convID) {
		return ""
	}
	return filepath.Join(dir, sha256JSONName(convID))
}

// NormalizeMeta populates ConversationID, AnyUnread, AnyPendingAction, and
// legacy top-level fields from the deepest active membership when Swarms is non-empty.
func NormalizeMeta(convID string, meta Meta) Meta {
	meta.ConversationID = convID
	if len(meta.Swarms) == 0 {
		meta.AnyUnread = meta.BoardSeq > meta.LastSeenSeq
		meta.AnyPendingAction = meta.HasPendingAction
		return meta
	}
	meta.Swarms = slices.Clone(meta.Swarms)
	best, bestActive := meta.Swarms[0], isActiveMemberStatus(meta.Swarms[0].Status)
	var anyUnread, anyPending bool
	for _, e := range meta.Swarms {
		anyUnread = anyUnread || e.RelevantBoardSeq > e.LastSeenSeq
		anyPending = anyPending || e.HasPendingAction
		if active := isActiveMemberStatus(e.Status); (active && !bestActive) || (active == bestActive && (e.Depth > best.Depth || (e.Depth == best.Depth && e.SwarmID > best.SwarmID))) {
			best, bestActive = e, active
		}
	}
	meta.SwarmID, meta.MemberName, meta.Role, meta.Status = best.SwarmID, best.MemberName, best.Role, best.Status
	meta.BoardSeq, meta.LastSeenSeq, meta.HasPendingAction = best.BoardSeq, best.LastSeenSeq, best.HasPendingAction
	meta.AnyUnread, meta.AnyPendingAction = anyUnread, anyPending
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

func checkNonSymlinkDir(dir, label string, create bool) (bool, error) {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if !create {
			return false, nil
		}
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return false, fmt.Errorf("create %s dir: %w", label, mkErr)
		}
		_ = os.Chmod(dir, 0o700)
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return false, fmt.Errorf("stat %s dir: %w", label, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("%s dir %q is a symlink", label, dir)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("%s path %q is not a directory", label, dir)
	}
	return true, nil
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

// readRegularNonSymlinkFile opens and reads path with O_NOFOLLOW in a single
// open+fstat+read sequence, avoiding extra Lstat/Stat syscalls on hot hook reads.
func readRegularNonSymlinkFile(path, label string) ([]byte, bool, error) {
	f, err := openFileNoFollow(path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		if isSymlinkOpenErr(err) {
			return nil, false, fmt.Errorf("%s path %q is a symlink", label, path)
		}
		return nil, false, fmt.Errorf("open %s %q: %w", label, path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("stat %s %q: %w", label, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%s path %q is not a regular file", label, path)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, false, fmt.Errorf("read %s %q: %w", label, path, err)
	}
	return raw, true, nil
}

func readJSONShard[T any](path, label string) (T, bool, error) {
	var zero T
	raw, exists, err := readRegularNonSymlinkFile(path, label)
	if err != nil || !exists {
		return zero, false, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return zero, false, fmt.Errorf("parse %s %q: %w", label, path, err)
	}
	return out, true, nil
}

func writeJSONAtomic(target string, payload any, label string) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", label, err)
	}
	return writeBytesAtomic(target, raw, label)
}

func writeBytesAtomic(target string, raw []byte, label string) error {
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), shardTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create %s temp: %w", label, err)
	}
	_, werr := f.Write(raw)
	if cerr := f.Close(); werr != nil || cerr != nil {
		_ = os.Remove(tmp)
		if werr != nil {
			return fmt.Errorf("write %s temp: %w", label, werr)
		}
		return fmt.Errorf("close %s temp: %w", label, cerr)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename %s: %w", label, err)
	}
	_ = os.Chmod(target, 0o600)
	return nil
}

func removeJSONShard(dir, target, label string) error {
	if exists, err := checkNonSymlinkDir(dir, label, false); err != nil || !exists {
		return err
	}
	if exists, err := checkRegularNonSymlink(target); err != nil || !exists {
		return err
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// pruneJSONShards walks dir (skipping skipName), removing .json or .json.tmp.* entries
// when shouldRemove returns true, while rejecting symlinks via os.Lstat.
func pruneJSONShards(dir, label, skipName string, shouldRemove func(name, path string, isTmp bool) (bool, error)) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read %s dir: %w", label, err)
	}
	var firstErr error
	recErr := func(e error) {
		if e != nil && firstErr == nil {
			firstErr = e
		}
	}
	for _, ent := range entries {
		name := ent.Name()
		if skipName != "" && name == skipName {
			continue
		}
		isJSON, isTmp := strings.HasSuffix(name, ".json"), strings.Contains(name, ".json.tmp.")
		if !isJSON && !isTmp {
			continue
		}
		p := filepath.Join(dir, name)
		exists, lerr := checkRegularNonSymlink(p)
		if lerr != nil {
			if isJSON {
				recErr(lerr)
			}
			continue
		}
		if !exists {
			continue
		}
		rm, serr := shouldRemove(name, p, isTmp)
		if serr != nil {
			if isJSON {
				recErr(serr)
			}
			continue
		}
		if rm {
			if rerr := os.Remove(p); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && isJSON {
				recErr(rerr)
			}
		}
	}
	return firstErr
}

func reconcileJSONShards(dir, label string, keepNames map[string]struct{}, skipName string) error {
	return pruneJSONShards(dir, label, skipName, func(name, _ string, isTmp bool) (bool, error) {
		if isTmp {
			return true, nil
		}
		_, keep := keepNames[name]
		return !keep, nil
	})
}

func writeCheckedJSONShard(dir, target, dirLabel, fileLabel string, payload any) error {
	if _, err := checkNonSymlinkDir(dir, dirLabel, true); err != nil {
		return err
	}
	if _, err := checkRegularNonSymlink(target); err != nil {
		return err
	}
	return writeJSONAtomic(target, payload, fileLabel)
}

// WriteConvMeta atomically writes a per-conversation shard under
// <baseDir>/active_convs/<sha256(convID)>.json with mode 0600.
func WriteConvMeta(baseDir, convID string, meta Meta) error {
	if IsSyntheticConvID(convID) {
		return nil
	}
	dir := ShardsDir(baseDir)
	if dir == "" {
		return errors.New("active_convs base dir is required")
	}
	return writeCheckedJSONShard(dir, ShardPath(baseDir, convID), "active_convs", "active_convs shard", NormalizeMeta(convID, meta))
}

// RemoveConvMeta deletes a conversation's shard file after non-symlink verification.
func RemoveConvMeta(baseDir, convID string) error {
	if IsSyntheticConvID(convID) || ShardsDir(baseDir) == "" {
		return nil
	}
	return removeJSONShard(ShardsDir(baseDir), ShardPath(baseDir, convID), "active_convs")
}

// ReadConvMeta reads a conversation's metadata in O(1), falling back to legacy
// active_convs.json ONLY when active_convs/ itself does not exist.
func ReadConvMeta(baseDir, convID string) (Meta, bool, error) {
	if strings.TrimSpace(baseDir) == "" || IsSyntheticConvID(convID) {
		return Meta{}, false, nil
	}
	dirExists, err := checkNonSymlinkDir(ShardsDir(baseDir), "active_convs", false)
	if err != nil {
		return Meta{}, false, err
	}
	if !dirExists {
		legacyPath := filepath.Join(strings.TrimSpace(baseDir), "active_convs.json")
		idx, ok, err := readJSONShard[map[string]Meta](legacyPath, "legacy active_convs.json")
		if err != nil || !ok {
			return Meta{}, false, err
		}
		meta, found := idx[convID]
		if !found {
			return Meta{}, false, nil
		}
		if meta.ConversationID != "" && meta.ConversationID != convID {
			return Meta{}, false, fmt.Errorf("legacy active_convs.json %q conversation_id mismatch for %q: got %q", legacyPath, convID, meta.ConversationID)
		}
		return meta, true, nil
	}
	target := ShardPath(baseDir, convID)
	meta, exists, err := readJSONShard[Meta](target, "active_convs shard")
	if err != nil || !exists {
		return Meta{}, false, err
	}
	if meta.ConversationID != convID {
		return Meta{}, false, fmt.Errorf("active_convs shard %q conversation_id mismatch: got %q, want %q", target, meta.ConversationID, convID)
	}
	return meta, true, nil
}

// ReconcileShards ensures active_convs/ exists (0700), prunes orphan *.json shards,
// and removes any legacy active_convs.json.
func ReconcileShards(baseDir string, activeConvIDs map[string]struct{}) error {
	dir := ShardsDir(baseDir)
	if dir == "" {
		return errors.New("active_convs base dir is required")
	}
	if _, err := checkNonSymlinkDir(dir, "active_convs", true); err != nil {
		return err
	}
	keepNames := make(map[string]struct{}, len(activeConvIDs))
	for convID := range activeConvIDs {
		if !IsSyntheticConvID(convID) {
			keepNames[sha256JSONName(convID)] = struct{}{}
		}
	}
	firstErr := reconcileJSONShards(dir, "active_convs", keepNames, "")
	legacyPath := filepath.Join(strings.TrimSpace(baseDir), "active_convs.json")
	if exists, lerr := checkRegularNonSymlink(legacyPath); lerr != nil {
		if firstErr == nil {
			firstErr = lerr
		}
	} else if exists {
		if rerr := os.Remove(legacyPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && firstErr == nil {
			firstErr = rerr
		}
	}
	return firstErr
}

// DefaultSidecarDataDir returns the fallback sidecar data directory under ~/.gemini/<surface>.
func DefaultSidecarDataDir(home string) string {
	if home = strings.TrimSpace(home); home == "" {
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

// DefaultCodexDataDir returns the default Codex plugin data directory under ~/.codex.
func DefaultCodexDataDir(home string) string {
	if home = strings.TrimSpace(home); home == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(home), ".codex", "plugin_data", "codex-nectere")
}

// DefaultCursorDataDir returns the default Cursor plugin data directory under ~/.cursor.
func DefaultCursorDataDir(home string) string {
	if home = strings.TrimSpace(home); home == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(home), ".cursor", "plugin_data", "cursor-nectere")
}

// DefaultClaudeDataDir returns the default Claude plugin data directory under ~/.claude.
func DefaultClaudeDataDir(home string) string {
	if home = strings.TrimSpace(home); home == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(home), ".claude", "plugin_data", "claude-nectere")
}

// DefaultOpenCodeDataDir returns the default OpenCode plugin data directory under
// $XDG_DATA_HOME/opencode or ~/.local/share/opencode.
func DefaultOpenCodeDataDir(home string) string {
	if xdgData := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); xdgData != "" {
		return filepath.Join(filepath.Clean(xdgData), "opencode", "plugin_data", "opencode-nectere")
	}
	if home = strings.TrimSpace(home); home == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(home), ".local", "share", "opencode", "plugin_data", "opencode-nectere")
}

// CodexDataDir resolves the default daemon directory for the current Codex home.
func CodexDataDir() string {
	if home := strings.TrimSpace(os.Getenv("CODEX_HOME")); home != "" {
		return filepath.Join(home, "plugin_data", "codex-nectere")
	}
	home, _ := os.UserHomeDir()
	if dir := DefaultCodexDataDir(home); dir != "" {
		return dir
	}
	return filepath.Join(os.TempDir(), "codex-nectere")
}

// EnvAllowCrossHostRuntime opts Codex runtime discovery into attaching to a
// non-Codex runtime on the same host when explicitly enabled (e.g. "=1"). By
// default Codex remains isolated to its own daemon.
const EnvAllowCrossHostRuntime = "NECTERE_ALLOW_CROSS_HOST_RUNTIME"

// AllowCrossHostRuntime reports whether NECTERE_ALLOW_CROSS_HOST_RUNTIME is
// explicitly enabled.
func AllowCrossHostRuntime() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvAllowCrossHostRuntime))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// DiscoverCodexRuntime keeps the Codex plugin on its own daemon even when the
// Antigravity plugin has also published a runtime on this machine, unless
// NECTERE_ALLOW_CROSS_HOST_RUNTIME=1 explicitly opts into cross-host runtime
// discovery.
func DiscoverCodexRuntime() (*RuntimeInfo, string, error) {
	crossHost := AllowCrossHostRuntime()
	path := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_FILE"))
	if path == "" {
		dir := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
		if dir == "" {
			dir = CodexDataDir()
		}
		path = filepath.Join(dir, "runtime.json")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if crossHost && errors.Is(err, os.ErrNotExist) {
			if rt, fbPath, fbErr := DiscoverRuntime(); fbErr == nil {
				return rt, fbPath, nil
			}
		}
		return nil, path, err
	}
	var rt RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, path, err
	}
	if rt.Port <= 0 || (!crossHost && rt.Host != "" && rt.Host != "codex") {
		return nil, path, errors.New("invalid Codex daemon runtime")
	}
	return &rt, path, nil
}

// ClaudeDataDir resolves the default daemon directory for the Claude plugin,
// matching daemon.defaultHostDataDir(HostClaude): CLAUDE_PLUGIN_DATA, then
// $CLAUDE_CONFIG_DIR/plugin_data/claude-nectere, then
// ~/.claude/plugin_data/claude-nectere.
func ClaudeDataDir() string {
	if d := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_DATA")); d != "" {
		return filepath.Clean(d)
	}
	if cfg := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); cfg != "" {
		return filepath.Join(filepath.Clean(cfg), "plugin_data", "claude-nectere")
	}
	home, _ := os.UserHomeDir()
	if dir := DefaultClaudeDataDir(home); dir != "" {
		return dir
	}
	return filepath.Join(os.TempDir(), "claude-nectere")
}

// DiscoverClaudeRuntime keeps the Claude plugin on its own daemon. Without it,
// the generic DiscoverRuntime fallback scan visits ~/.gemini/* before
// ~/.claude/plugin_data and returns the first live runtime, so a concurrently
// running Antigravity daemon would hijack every Claude nex_* call (Gemini model
// catalog, wrong host profile, wrong signing token). Cross-host attachment
// still requires NECTERE_ALLOW_CROSS_HOST_RUNTIME=1.
func DiscoverClaudeRuntime() (*RuntimeInfo, string, error) {
	crossHost := AllowCrossHostRuntime()
	path := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_FILE"))
	if path == "" {
		dir := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
		if dir == "" {
			dir = ClaudeDataDir()
		}
		path = filepath.Join(dir, "runtime.json")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if crossHost && errors.Is(err, os.ErrNotExist) {
			if rt, fbPath, fbErr := DiscoverRuntime(); fbErr == nil {
				return rt, fbPath, nil
			}
		}
		return nil, path, err
	}
	var rt RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, path, err
	}
	if rt.Port <= 0 || (!crossHost && rt.Host != "" && rt.Host != "claude") {
		return nil, path, errors.New("invalid Claude daemon runtime")
	}
	return &rt, path, nil
}

// DiscoverOpenCodeRuntime keeps the bridge and hook on the same daemon.
// A missing runtime must reach OpenCode auto-start instead of selecting an
// unrelated host that happens to be running.
func DiscoverOpenCodeRuntime() (*RuntimeInfo, string, error) {
	path := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_FILE"))
	if path == "" {
		dir := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
		if dir == "" {
			if cfg := strings.TrimSpace(os.Getenv("OPENCODE_CONFIG_DIR")); cfg != "" {
				dir = filepath.Join(cfg, "plugin_data", "opencode-nectere")
			} else {
				home, _ := os.UserHomeDir()
				dir = DefaultOpenCodeDataDir(home)
			}
		}
		if dir == "" {
			dir = filepath.Join(os.TempDir(), "opencode-nectere")
		}
		path = filepath.Join(dir, "runtime.json")
	}
	crossHost := AllowCrossHostRuntime()
	raw, err := os.ReadFile(path)
	if err != nil {
		if crossHost && errors.Is(err, os.ErrNotExist) {
			return DiscoverRuntime()
		}
		return nil, path, err
	}
	var rt RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil, path, err
	}
	// Legacy files in the selected directory can omit the host.
	if rt.Port <= 0 || (!crossHost && rt.Host != "" && rt.Host != "opencode" && rt.Host != "opencode-cli") {
		return nil, path, errors.New("invalid OpenCode daemon runtime")
	}
	return &rt, path, nil
}

func isAntigravityRuntimeHost(host string) bool {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "", "antigravity", "agy", AntigravityHostID:
		return true
	default:
		return false
	}
}

// DiscoverAntigravityRuntime keeps Antigravity's nectere-mcp on its own daemon
// even when Codex, Claude, Cursor, or OpenCode daemons are concurrently live on
// the same laptop (unless NECTERE_ALLOW_CROSS_HOST_RUNTIME=1 is explicitly set).
func DiscoverAntigravityRuntime() (*RuntimeInfo, string, error) {
	crossHost := AllowCrossHostRuntime()
	for _, envKey := range []string{"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE"} {
		if p := strings.TrimSpace(os.Getenv(envKey)); p != "" {
			raw, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			var rt RuntimeInfo
			if err := json.Unmarshal(raw, &rt); err != nil || rt.Port <= 0 {
				continue
			}
			if !crossHost && !isAntigravityRuntimeHost(rt.Host) {
				return nil, p, errors.New("invalid Antigravity daemon runtime")
			}
			return &rt, p, nil
		}
	}

	var paths []string
	for _, key := range []string{"NECTERE_DATA_DIR", "PLUGIN_DATA", "ANTIGRAVITY_EXECUTABLE_DATA_DIR"} {
		if d := strings.TrimSpace(os.Getenv(key)); d != "" {
			paths = addCleanUniquePath(paths, filepath.Join(d, "runtime.json"))
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		for _, appDir := range knownAppDataDirs {
			paths = addCleanUniquePath(paths, filepath.Join(home, ".gemini", appDir, "plugin_data", "nectere", "runtime.json"))
			paths = addCleanUniquePath(paths, filepath.Join(home, ".gemini", appDir, "sidecar_data", "nectere", "dag_runner", "data", "runtime.json"))
		}
	}

	var bestLive, bestAny *RuntimeInfo
	var bestLivePath, bestAnyPath string
	var lastErr error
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
		if !crossHost && !isAntigravityRuntimeHost(rt.Host) {
			lastErr = errors.New("invalid Antigravity daemon runtime")
			continue
		}
		if isPIDAlive(rt.PID) || rt.PIDNamespaced || (rt.PID > 0 && rt.PID <= 2) {
			if bestLive == nil || rt.StartedAt.After(bestLive.StartedAt) {
				cp := rt
				bestLive, bestLivePath = &cp, p
			}
			continue
		}
		if bestAny == nil || rt.StartedAt.After(bestAny.StartedAt) {
			cp := rt
			bestAny, bestAnyPath = &cp, p
		}
	}
	if bestLive != nil {
		return bestLive, bestLivePath, nil
	}
	if crossHost {
		if rt, fbPath, fbErr := DiscoverRuntime(); fbErr == nil {
			return rt, fbPath, nil
		}
	}
	if bestAny != nil {
		return bestAny, bestAnyPath, nil
	}
	if lastErr == nil {
		lastErr = os.ErrNotExist
	}
	return nil, "", fmt.Errorf("discover Antigravity dag-runner runtime: %w", lastErr)
}

// ResolveBrainDir resolves <appDataDir>/brain from plugin/data dirs or ~/.gemini/* fallback.
func ResolveBrainDir(pluginDataDir, dataDir, home string) string {
	for _, cand := range []string{pluginDataDir, dataDir} {
		if p := strings.TrimSpace(cand); p != "" {
			for cur := filepath.Clean(p); ; {
				base, parent := filepath.Base(cur), filepath.Dir(cur)
				if parent == cur {
					break
				}
				if base == "plugin_data" || base == "sidecar_data" {
					return filepath.Join(parent, "brain")
				}
				cur = parent
			}
		}
	}
	if home = strings.TrimSpace(home); home == "" {
		return ""
	}
	for _, appDir := range knownAppDataDirs {
		if p := filepath.Join(home, ".gemini", appDir, "brain"); func() bool { info, err := os.Stat(p); return err == nil && info.IsDir() }() {
			return p
		}
	}
	return filepath.Join(home, ".gemini", knownAppDataDirs[0], "brain")
}

// DiscoverRuntime loads the active runtime.json, preferring explicit env overrides,
// then live env dirs, then live ~/.gemini/* fallbacks, then newest StartedAt.
func DiscoverRuntime() (*RuntimeInfo, string, error) {
	for _, envKey := range []string{"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE"} {
		if p := strings.TrimSpace(os.Getenv(envKey)); p != "" {
			if raw, err := os.ReadFile(p); err == nil {
				var rt RuntimeInfo
				if json.Unmarshal(raw, &rt) == nil && rt.Port > 0 {
					return &rt, p, nil
				}
			}
		}
	}

	envPaths := envDataFilePaths("runtime.json")
	var bestLive, bestAny *RuntimeInfo
	var bestLivePath, bestAnyPath string
	var lastErr error
	inspectPath := func(p string) bool {
		raw, err := os.ReadFile(p)
		if err != nil {
			lastErr = err
			return false
		}
		var rt RuntimeInfo
		if err := json.Unmarshal(raw, &rt); err != nil || rt.Port <= 0 {
			lastErr = fmt.Errorf("invalid runtime.json at %q", p)
			return false
		}
		if isPIDAlive(rt.PID) || rt.PIDNamespaced || (rt.PID > 0 && rt.PID <= 2) {
			if bestLive == nil || rt.StartedAt.After(bestLive.StartedAt) {
				cp := rt
				bestLive, bestLivePath = &cp, p
			}
			return true
		}
		if bestAny == nil || rt.StartedAt.After(bestAny.StartedAt) {
			cp := rt
			bestAny, bestAnyPath = &cp, p
		}
		return false
	}

	for _, p := range envPaths {
		inspectPath(p)
	}
	if bestLive != nil {
		return bestLive, bestLivePath, nil
	}
	for _, p := range appendFallbackDataFilePaths(nil, "runtime.json") {
		if !slices.Contains(envPaths, p) && inspectPath(p) {
			return bestLive, bestLivePath, nil
		}
	}
	if bestAny != nil {
		return bestAny, bestAnyPath, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no runtime.json candidate paths available")
	}
	return nil, "", fmt.Errorf("discover dag-runner runtime: %w", lastErr)
}

// LoadOrCreateHMACKey loads or atomically creates a 0600 32-byte hex secret at dir/hmac.key.
func LoadOrCreateHMACKey(dir string) (string, error) {
	if dir = strings.TrimSpace(dir); dir == "" {
		return "", errors.New("hmac key dir is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create hmac key dir: %w", err)
	}
	keyPath := filepath.Join(dir, "hmac.key")
	// Check the directory entry so a dangling symlink is handled as a read error.
	if _, err := os.Lstat(keyPath); err == nil {
		return readHMACKey(keyPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("stat hmac key: %w", err)
	}

	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate hmac key: %w", err)
	}
	key := hex.EncodeToString(buf[:])
	tmp, err := os.CreateTemp(dir, ".hmac-key-*")
	if err != nil {
		return "", fmt.Errorf("stage hmac key: %w", err)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := tmp.Chmod(0o600); err != nil {
		return "", fmt.Errorf("set hmac key permissions: %w", err)
	}
	if _, err := tmp.WriteString(key + "\n"); err != nil {
		return "", fmt.Errorf("write hmac key: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return "", fmt.Errorf("sync hmac key: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("close hmac key: %w", err)
	}
	// A hard link publishes the complete file only if the destination is absent.
	if err := os.Link(tmp.Name(), keyPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return readHMACKey(keyPath)
		}
		return "", fmt.Errorf("publish hmac key: %w", err)
	}
	return key, nil
}

func readHMACKey(path string) (string, error) {
	// A FIFO must not block startup while we check its file type.
	f, err := openReadOnlyNonBlocking(path)
	if err != nil {
		return "", fmt.Errorf("open hmac key: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat open hmac key: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("hmac key %q is not a regular file", path)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return "", fmt.Errorf("read hmac key: %w", err)
	}
	key := strings.TrimSpace(string(raw))
	if len(key) < 32 {
		return "", fmt.Errorf("invalid hmac key %q: expected at least 32 bytes after trimming whitespace", path)
	}
	return key, nil
}

// HMACKeyFileNames lists the accepted file names for the persisted caller-signing key.
var HMACKeyFileNames = []string{"hmac.key", "hmac_key"}

// LoadPersistedHMACKey reads the daemon caller-signing key from the 0600 key
// file inside dir.
//
// SECURITY: this replaces reading the key out of runtime.json. runtime.json
// lives in the plugin data directory that every spawned worker can read, so
// publishing the HMAC key there handed every worker the ability to sign a
// request as any member of the swarm. The key file is written 0600 inside the
// daemon's own data directory.
//
// Returns "" when no key file exists.
func LoadPersistedHMACKey(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	for _, name := range HMACKeyFileNames {
		key, err := readHMACKey(filepath.Join(dir, name))
		if err == nil {
			return key
		}
	}
	return ""
}

// ResolveHMACKey returns the caller-signing key for a runtime, preferring the
// persisted 0600 key file over any value embedded in the RuntimeInfo.
//
// Callers that must sign caller stamps or member headers use this instead of
// RuntimeInfo.EffectiveHMACKey so that they never silently fall back to the
// worker-distributed sidecar token.
func ResolveHMACKey(rt *RuntimeInfo, dataDir string) string {
	if key := LoadPersistedHMACKey(dataDir); key != "" {
		return key
	}
	if rt == nil {
		return ""
	}
	return strings.TrimSpace(rt.HMACKey)
}

// RotateRuntimeTokens computes PreviousToken and 60s grace expiry from prior RuntimeInfo.
func RotateRuntimeTokens(prev *RuntimeInfo, newToken string, now time.Time) (string, time.Time) {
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

// SignCaller computes a domain-separated HMAC-SHA256 binding convID + stepIdx + toolName.
func SignCaller(token, convID string, stepIdx int, toolName string) string {
	mac := hmac.New(sha256.New, []byte(token))
	fmt.Fprintf(mac, "nectere-caller/v1|%s|%d|%s", convID, stepIdx, NormalizeToolName(toolName))
	return hex.EncodeToString(mac.Sum(nil))
}

func NormalizeToolName(name string) string {
	n := strings.TrimSpace(name)
	if strings.HasPrefix(n, "mcp_") {
		if idx := strings.Index(n, "_nex_"); idx >= 0 {
			return n[idx+1:]
		}
		return strings.TrimPrefix(n, "mcp_nectere_")
	}
	if strings.HasPrefix(n, "nectere_nex_") {
		return n[len("nectere_"):]
	}
	for _, sep := range []string{"_nectere_nex_", "-nectere_nex_"} {
		if idx := strings.Index(n, sep); idx >= 0 {
			return n[idx+len("_nectere_"):]
		}
	}
	return n
}

func VerifyAndStripCaller(token, toolName string, args map[string]any) (string, bool, error) {
	return VerifyCallerWithFallback(token, "", time.Time{}, toolName, args)
}

// VerifyCallerWithFallback validates and strips _caller_* fields, failing closed on forged/expired sigs.
func VerifyCallerWithFallback(token, prevToken string, prevExpiresAt time.Time, toolName string, args map[string]any) (string, bool, error) {
	if args == nil {
		return "", false, nil
	}
	rawConv, hasConv := args[CallerConvField]
	rawStep := args[CallerStepField]
	rawSig, hasSig := args[CallerSigField]
	delete(args, CallerConvField)
	delete(args, CallerStepField)
	delete(args, CallerSigField)

	if !hasSig && !hasConv {
		return "", false, nil
	}
	convStr, _ := rawConv.(string)
	sigStr, _ := rawSig.(string)
	if (hasConv && !hasSig) || strings.TrimSpace(convStr) == "" || strings.TrimSpace(sigStr) == "" {
		return "", false, ErrInvalidCallerSig
	}
	stepIdx := intFromAny(rawStep)
	lowerSig := []byte(strings.ToLower(strings.TrimSpace(sigStr)))
	check := func(secret string) bool {
		return secret != "" && subtle.ConstantTimeCompare(lowerSig, []byte(SignCaller(secret, convStr, stepIdx, toolName))) == 1
	}
	if check(strings.TrimSpace(token)) || (!prevExpiresAt.IsZero() && time.Now().Before(prevExpiresAt) && check(strings.TrimSpace(prevToken))) {
		return convStr, true, nil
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

func (e ExecAuthEnvelope) Normalize() ExecAuthEnvelope {
	for _, p := range []*string{&e.SidecarURL, &e.ExecToken, &e.SwarmID, &e.MemberName, &e.Role, &e.PublicID, &e.ConversationID, &e.WorkspaceRoot} {
		*p = strings.TrimSpace(*p)
	}
	e.SidecarURL = strings.TrimRight(e.SidecarURL, "/")
	if e.Version == 0 {
		e.Version = ExecAuthEnvelopeVersion
	}
	if e.ConversationID == "" && e.SwarmID != "" && e.MemberName != "" {
		e.ConversationID = ExecConvID(e.SwarmID, e.MemberName)
	}
	return e
}

func ValidateExecAuthEnvelope(env ExecAuthEnvelope) error {
	if env.Version != 0 && env.Version != ExecAuthEnvelopeVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidExecAuthEnvelope, env.Version)
	}
	for _, s := range []string{env.SidecarURL, env.ExecToken, env.SwarmID, env.MemberName, env.Role, env.PublicID, env.ConversationID} {
		if strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return fmt.Errorf("%w: control character in auth envelope", ErrInvalidExecAuthEnvelope)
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

func ParseExecAuthEnvelope(raw []byte) (ExecAuthEnvelope, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return ExecAuthEnvelope{}, fmt.Errorf("%w: empty payload", ErrInvalidExecAuthEnvelope)
	}
	var env ExecAuthEnvelope
	var wrapper struct {
		ExecAuth *ExecAuthEnvelope `json:"exec_auth"`
	}
	if err := json.Unmarshal([]byte(trimmed), &wrapper); err == nil && wrapper.ExecAuth != nil {
		env = *wrapper.ExecAuth
	} else if err := json.Unmarshal([]byte(trimmed), &env); err != nil {
		return ExecAuthEnvelope{}, fmt.Errorf("%w: %v", ErrInvalidExecAuthEnvelope, err)
	}
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return ExecAuthEnvelope{}, err
	}
	return env.Normalize(), nil
}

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

func ParseExecAuthEnvelopeFromEnv(getenv func(string) string) (ExecAuthEnvelope, bool, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	rawEnv := strings.TrimSpace(getenv(EnvExecAuthEnvelope))
	if rawEnv == "" && strings.TrimSpace(getenv(EnvExecSidecarURL)) == "" && strings.TrimSpace(getenv(EnvExecToken)) == "" {
		return ExecAuthEnvelope{}, false, nil
	}
	var env ExecAuthEnvelope
	if rawEnv != "" {
		if err := json.Unmarshal([]byte(rawEnv), &env); err != nil {
			return ExecAuthEnvelope{}, true, fmt.Errorf("%w: parse %s: %v", ErrInvalidExecAuthEnvelope, EnvExecAuthEnvelope, err)
		}
	}
	for _, kv := range []struct {
		key string
		dst *string
	}{
		{EnvExecSidecarURL, &env.SidecarURL}, {EnvExecToken, &env.ExecToken},
		{EnvExecSwarmID, &env.SwarmID}, {EnvExecMemberName, &env.MemberName},
		{EnvExecRole, &env.Role}, {EnvExecPublicID, &env.PublicID},
		{EnvExecConvID, &env.ConversationID}, {EnvExecWorkspaceRoot, &env.WorkspaceRoot},
	} {
		if v := strings.TrimSpace(getenv(kv.key)); v != "" {
			*kv.dst = v
		}
	}
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return ExecAuthEnvelope{}, true, err
	}
	return env.Normalize(), true, nil
}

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
