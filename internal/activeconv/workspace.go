package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// ActiveWorkspacesDirName is the per-workspace marker directory under baseDir.
	ActiveWorkspacesDirName = "active_workspaces"

	// WorkspaceSeenDirName is the per-conversation seen-cursor directory under
	// <baseDir>/active_workspaces/.
	WorkspaceSeenDirName = "seen"

	// CallerRootConvField is the optional non-privileged root conversation ID
	// field injected by PreToolUse for self-overlap suppression.
	CallerRootConvField = "_caller_root_conv_id"
)

// WorkspaceMarker is the lightweight O(1) per-workspace presence and version
// shard stored at <baseDir>/active_workspaces/<sha256(wsKey)>.json.
type WorkspaceMarker struct {
	WSKey         string    `json:"ws_key"`
	GitCommonDir  string    `json:"git_common_dir,omitempty"`
	RepoFP        string    `json:"repo_fingerprint,omitempty"`
	Version       uint64    `json:"version"`
	BusSeq        uint64    `json:"bus_seq"`
	ActiveSwarms  int       `json:"active_swarms"`
	ActiveSolos   int       `json:"active_solos"`
	ActiveRemotes int       `json:"active_remotes"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// WorkspaceSeen records the last-injected workspace Version and BusSeq cursors
// for a single conversation at
// <baseDir>/active_workspaces/seen/<sha256(convID)>.json.
type WorkspaceSeen struct {
	ConversationID string            `json:"conversation_id"`
	Versions       map[string]uint64 `json:"versions,omitempty"`
	BusSeqs        map[string]uint64 `json:"bus_seqs,omitempty"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

// NormalizeWorkspaceKey canonicalizes a workspace path or file:// URI so
// activeconv, swarm.pathLeaseIndex, and nectere-hook compute identical keys and
// SHA-256 shard filenames.
func NormalizeWorkspaceKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			s = u.Path
		} else {
			s = s[len("file://"):]
		}
		if strings.TrimSpace(s) == "" {
			return ""
		}
	}
	s = filepath.ToSlash(filepath.Clean(s))
	if s != "/" {
		s = strings.TrimRight(s, "/")
	}
	return s
}

// WorkspaceMarkersDir returns the active_workspaces directory under baseDir.
func WorkspaceMarkersDir(baseDir string) string {
	baseDir = strings.TrimSpace(baseDir)
	if baseDir == "" {
		return ""
	}
	return filepath.Join(baseDir, ActiveWorkspacesDirName)
}

// WorkspaceMarkerPath returns the deterministic SHA-256 marker path
// (<baseDir>/active_workspaces/<hex(sha256(normalizedWSKey))>.json), or "" if
// baseDir or wsKey normalizes to empty.
func WorkspaceMarkerPath(baseDir, wsKey string) string {
	dir := WorkspaceMarkersDir(baseDir)
	normKey := NormalizeWorkspaceKey(wsKey)
	if dir == "" || normKey == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(normKey))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".json")
}

// WorkspaceSeenDir returns the per-conversation seen-cursor directory under
// <baseDir>/active_workspaces/seen.
func WorkspaceSeenDir(baseDir string) string {
	dir := WorkspaceMarkersDir(baseDir)
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, WorkspaceSeenDirName)
}

// WorkspaceSeenPath returns the deterministic SHA-256 seen-cursor path
// (<baseDir>/active_workspaces/seen/<hex(sha256(convID))>.json), or "" if
// baseDir is empty or convID is empty/synthetic.
func WorkspaceSeenPath(baseDir, convID string) string {
	dir := WorkspaceSeenDir(baseDir)
	if dir == "" || IsSyntheticConvID(convID) {
		return ""
	}
	sum := sha256.Sum256([]byte(convID))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".json")
}

func ensureNonSymlinkDir(dir, label string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return fmt.Errorf("create %s dir: %w", label, mkErr)
		}
		_ = os.Chmod(dir, 0o700)
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return fmt.Errorf("stat %s dir: %w", label, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s dir %q is a symlink", label, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s path %q is not a directory", label, dir)
	}
	return nil
}

func checkExistingNonSymlinkDir(dir, label string) (bool, error) {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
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

func ensureWorkspaceMarkersDir(baseDir string) (string, error) {
	dir := WorkspaceMarkersDir(baseDir)
	if dir == "" {
		return "", errors.New("active_workspaces base dir is required")
	}
	if err := ensureNonSymlinkDir(dir, "active_workspaces"); err != nil {
		return "", err
	}
	return dir, nil
}

func ensureWorkspaceSeenDir(baseDir string) (string, error) {
	if _, err := ensureWorkspaceMarkersDir(baseDir); err != nil {
		return "", err
	}
	seenDir := WorkspaceSeenDir(baseDir)
	if err := ensureNonSymlinkDir(seenDir, "active_workspaces/seen"); err != nil {
		return "", err
	}
	return seenDir, nil
}

func writeJSONAtomic(target string, payload any, label string) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", label, err)
	}

	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), shardTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create %s temp: %w", label, err)
	}
	if _, werr := f.Write(raw); werr != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write %s temp: %w", label, werr)
	}
	if cerr := f.Close(); cerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close %s temp: %w", label, cerr)
	}
	if rerr := os.Rename(tmp, target); rerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename %s: %w", label, rerr)
	}
	_ = os.Chmod(target, 0o600)
	return nil
}

// WriteWorkspaceMarker atomically writes a workspace marker shard under
// <baseDir>/active_workspaces/<sha256(wsKey)>.json with mode 0600, rejecting
// symlinks via os.Lstat.
func WriteWorkspaceMarker(baseDir, wsKey string, m WorkspaceMarker) error {
	normKey := NormalizeWorkspaceKey(wsKey)
	if normKey == "" {
		return errors.New("workspace key is required")
	}
	if _, err := ensureWorkspaceMarkersDir(baseDir); err != nil {
		return err
	}
	target := WorkspaceMarkerPath(baseDir, normKey)
	if _, err := checkRegularNonSymlink(target); err != nil {
		return err
	}
	m.WSKey = normKey
	return writeJSONAtomic(target, m, "workspace marker")
}

// ReadWorkspaceMarker reads a workspace marker in O(1) from
// <baseDir>/active_workspaces/<sha256(wsKey)>.json, verifying non-symlink paths
// and normalized ws_key equality.
func ReadWorkspaceMarker(baseDir, wsKey string) (WorkspaceMarker, bool, error) {
	normKey := NormalizeWorkspaceKey(wsKey)
	if strings.TrimSpace(baseDir) == "" || normKey == "" {
		return WorkspaceMarker{}, false, nil
	}
	markersDir := WorkspaceMarkersDir(baseDir)
	dirExists, err := checkExistingNonSymlinkDir(markersDir, "active_workspaces")
	if err != nil || !dirExists {
		return WorkspaceMarker{}, false, err
	}

	target := WorkspaceMarkerPath(baseDir, normKey)
	exists, err := checkRegularNonSymlink(target)
	if err != nil || !exists {
		return WorkspaceMarker{}, false, err
	}
	raw, err := os.ReadFile(target)
	if errors.Is(err, os.ErrNotExist) {
		return WorkspaceMarker{}, false, nil
	}
	if err != nil {
		return WorkspaceMarker{}, false, fmt.Errorf("read workspace marker %q: %w", target, err)
	}
	var m WorkspaceMarker
	if err := json.Unmarshal(raw, &m); err != nil {
		return WorkspaceMarker{}, false, fmt.Errorf("parse workspace marker %q: %w", target, err)
	}
	if NormalizeWorkspaceKey(m.WSKey) != normKey {
		return WorkspaceMarker{}, false, fmt.Errorf("workspace marker %q ws_key mismatch: got %q, want %q", target, m.WSKey, normKey)
	}
	return m, true, nil
}

// RemoveWorkspaceMarker deletes a workspace marker shard after verifying via
// os.Lstat that neither active_workspaces/ nor the marker target is a symlink.
func RemoveWorkspaceMarker(baseDir, wsKey string) error {
	normKey := NormalizeWorkspaceKey(wsKey)
	if strings.TrimSpace(baseDir) == "" || normKey == "" {
		return nil
	}
	markersDir := WorkspaceMarkersDir(baseDir)
	dirExists, err := checkExistingNonSymlinkDir(markersDir, "active_workspaces")
	if err != nil || !dirExists {
		return err
	}
	target := WorkspaceMarkerPath(baseDir, normKey)
	exists, err := checkRegularNonSymlink(target)
	if err != nil || !exists {
		return err
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// ReconcileWorkspaceMarkers ensures <baseDir>/active_workspaces/ exists (0700)
// and prunes orphan *.json marker shards whose normalized keys are not in
// activeKeys, preserving the seen/ subdirectory and rejecting symlinks.
func ReconcileWorkspaceMarkers(baseDir string, activeKeys map[string]struct{}) error {
	markersDir, err := ensureWorkspaceMarkersDir(baseDir)
	if err != nil {
		return err
	}

	keepNames := make(map[string]struct{}, len(activeKeys))
	for k := range activeKeys {
		normKey := NormalizeWorkspaceKey(k)
		if normKey == "" {
			continue
		}
		sum := sha256.Sum256([]byte(normKey))
		keepNames[hex.EncodeToString(sum[:])+".json"] = struct{}{}
	}

	entries, err := os.ReadDir(markersDir)
	if err != nil {
		return fmt.Errorf("read active_workspaces dir: %w", err)
	}

	var firstErr error
	recordErr := func(e error) {
		if e != nil && firstErr == nil {
			firstErr = e
		}
	}

	for _, ent := range entries {
		name := ent.Name()
		if name == WorkspaceSeenDirName {
			continue
		}
		if !strings.HasSuffix(name, ".json") {
			if strings.Contains(name, ".json.tmp.") {
				p := filepath.Join(markersDir, name)
				if exists, lerr := checkRegularNonSymlink(p); lerr == nil && exists {
					_ = os.Remove(p)
				}
			}
			continue
		}
		if _, keep := keepNames[name]; keep {
			continue
		}
		p := filepath.Join(markersDir, name)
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

	return firstErr
}

func normalizeCursorMap(in map[string]uint64) map[string]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]uint64, len(in))
	for k, v := range in {
		nk := NormalizeWorkspaceKey(k)
		if nk == "" {
			continue
		}
		if cur, ok := out[nk]; !ok || v > cur {
			out[nk] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// WriteWorkspaceSeen atomically writes a conversation's seen-cursor shard under
// <baseDir>/active_workspaces/seen/<sha256(convID)>.json with mode 0600,
// skipping empty or synthetic "comlink:" conversation IDs.
func WriteWorkspaceSeen(baseDir, convID string, s WorkspaceSeen) error {
	if IsSyntheticConvID(convID) {
		return nil
	}
	if _, err := ensureWorkspaceSeenDir(baseDir); err != nil {
		return err
	}
	target := WorkspaceSeenPath(baseDir, convID)
	if _, err := checkRegularNonSymlink(target); err != nil {
		return err
	}

	normalized := WorkspaceSeen{
		ConversationID: convID,
		Versions:       normalizeCursorMap(s.Versions),
		BusSeqs:        normalizeCursorMap(s.BusSeqs),
		UpdatedAt:      s.UpdatedAt,
	}
	return writeJSONAtomic(target, normalized, "workspace seen shard")
}

// ReadWorkspaceSeen reads a conversation's seen-cursor shard in O(1) from
// <baseDir>/active_workspaces/seen/<sha256(convID)>.json, verifying non-symlink
// paths and ConversationID equality.
func ReadWorkspaceSeen(baseDir, convID string) (WorkspaceSeen, bool, error) {
	if strings.TrimSpace(baseDir) == "" || IsSyntheticConvID(convID) {
		return WorkspaceSeen{}, false, nil
	}
	markersDir := WorkspaceMarkersDir(baseDir)
	dirExists, err := checkExistingNonSymlinkDir(markersDir, "active_workspaces")
	if err != nil || !dirExists {
		return WorkspaceSeen{}, false, err
	}
	seenDir := WorkspaceSeenDir(baseDir)
	seenExists, err := checkExistingNonSymlinkDir(seenDir, "active_workspaces/seen")
	if err != nil || !seenExists {
		return WorkspaceSeen{}, false, err
	}

	target := WorkspaceSeenPath(baseDir, convID)
	exists, err := checkRegularNonSymlink(target)
	if err != nil || !exists {
		return WorkspaceSeen{}, false, err
	}
	raw, err := os.ReadFile(target)
	if errors.Is(err, os.ErrNotExist) {
		return WorkspaceSeen{}, false, nil
	}
	if err != nil {
		return WorkspaceSeen{}, false, fmt.Errorf("read workspace seen shard %q: %w", target, err)
	}
	var s WorkspaceSeen
	if err := json.Unmarshal(raw, &s); err != nil {
		return WorkspaceSeen{}, false, fmt.Errorf("parse workspace seen shard %q: %w", target, err)
	}
	if s.ConversationID != convID {
		return WorkspaceSeen{}, false, fmt.Errorf("workspace seen shard %q conversation_id mismatch: got %q, want %q", target, s.ConversationID, convID)
	}
	return s, true, nil
}

// PruneWorkspaceSeen removes seen-cursor shards older than maxAge from
// <baseDir>/active_workspaces/seen/ while rejecting symlinks via os.Lstat.
func PruneWorkspaceSeen(baseDir string, maxAge time.Duration) error {
	if strings.TrimSpace(baseDir) == "" || maxAge < 0 {
		return nil
	}
	markersDir := WorkspaceMarkersDir(baseDir)
	dirExists, err := checkExistingNonSymlinkDir(markersDir, "active_workspaces")
	if err != nil || !dirExists {
		return err
	}
	seenDir := WorkspaceSeenDir(baseDir)
	seenExists, err := checkExistingNonSymlinkDir(seenDir, "active_workspaces/seen")
	if err != nil || !seenExists {
		return err
	}

	entries, err := os.ReadDir(seenDir)
	if err != nil {
		return fmt.Errorf("read active_workspaces/seen dir: %w", err)
	}

	cutoff := time.Now().UTC().Add(-maxAge)
	var firstErr error
	recordErr := func(e error) {
		if e != nil && firstErr == nil {
			firstErr = e
		}
	}

	for _, ent := range entries {
		name := ent.Name()
		p := filepath.Join(seenDir, name)
		if !strings.HasSuffix(name, ".json") {
			if strings.Contains(name, ".json.tmp.") {
				if exists, lerr := checkRegularNonSymlink(p); lerr == nil && exists {
					if info, serr := os.Lstat(p); serr == nil && info.ModTime().Before(cutoff) {
						_ = os.Remove(p)
					}
				}
			}
			continue
		}

		exists, lerr := checkRegularNonSymlink(p)
		if lerr != nil {
			recordErr(lerr)
			continue
		}
		if !exists {
			continue
		}

		info, serr := os.Lstat(p)
		if errors.Is(serr, os.ErrNotExist) {
			continue
		}
		if serr != nil {
			recordErr(serr)
			continue
		}

		oldest := info.ModTime()
		if raw, rerr := os.ReadFile(p); rerr == nil {
			var s WorkspaceSeen
			if json.Unmarshal(raw, &s) == nil && !s.UpdatedAt.IsZero() && s.UpdatedAt.Before(oldest) {
				oldest = s.UpdatedAt
			}
		}

		if oldest.Before(cutoff) {
			if rerr := os.Remove(p); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				recordErr(rerr)
			}
		}
	}

	return firstErr
}
