package activeconv

import (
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
	ActiveWorkspacesDirName = "active_workspaces"
	WorkspaceSeenDirName    = "seen"
	CallerRootConvField     = "_caller_root_conv_id"
)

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

type WorkspaceSeen struct {
	ConversationID string            `json:"conversation_id"`
	Versions       map[string]uint64 `json:"versions,omitempty"`
	BusSeqs        map[string]uint64 `json:"bus_seqs,omitempty"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

// NormalizeWorkspaceKey canonicalizes a workspace path or file:// URI.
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

func WorkspaceMarkersDir(baseDir string) string {
	if baseDir = strings.TrimSpace(baseDir); baseDir == "" {
		return ""
	}
	return filepath.Join(baseDir, ActiveWorkspacesDirName)
}

func WorkspaceMarkerPath(baseDir, wsKey string) string {
	dir, normKey := WorkspaceMarkersDir(baseDir), NormalizeWorkspaceKey(wsKey)
	if dir == "" || normKey == "" {
		return ""
	}
	return filepath.Join(dir, sha256JSONName(normKey))
}

func WorkspaceSeenDir(baseDir string) string {
	if dir := WorkspaceMarkersDir(baseDir); dir != "" {
		return filepath.Join(dir, WorkspaceSeenDirName)
	}
	return ""
}

func WorkspaceSeenPath(baseDir, convID string) string {
	dir := WorkspaceSeenDir(baseDir)
	if dir == "" || IsSyntheticConvID(convID) {
		return ""
	}
	return filepath.Join(dir, sha256JSONName(convID))
}

func ensureWorkspaceDir(baseDir string, withSeen bool) (string, error) {
	dir := WorkspaceMarkersDir(baseDir)
	if dir == "" {
		return "", errors.New("active_workspaces base dir is required")
	}
	if _, err := checkNonSymlinkDir(dir, "active_workspaces", true); err != nil {
		return "", err
	}
	if !withSeen {
		return dir, nil
	}
	seenDir := WorkspaceSeenDir(baseDir)
	if _, err := checkNonSymlinkDir(seenDir, "active_workspaces/seen", true); err != nil {
		return "", err
	}
	return seenDir, nil
}

// WriteWorkspaceMarker atomically writes a workspace marker shard with mode 0600.
func WriteWorkspaceMarker(baseDir, wsKey string, m WorkspaceMarker) error {
	normKey := NormalizeWorkspaceKey(wsKey)
	if normKey == "" {
		return errors.New("workspace key is required")
	}
	dir, err := ensureWorkspaceDir(baseDir, false)
	if err != nil {
		return err
	}
	m.WSKey = normKey
	return writeCheckedJSONShard(dir, WorkspaceMarkerPath(baseDir, normKey), "active_workspaces", "workspace marker", m)
}

func readWorkspaceMarkerChecked(baseDir, normKey string) (WorkspaceMarker, bool, error) {
	target := WorkspaceMarkerPath(baseDir, normKey)
	m, exists, err := readJSONShard[WorkspaceMarker](target, "workspace marker")
	if err != nil || !exists {
		return WorkspaceMarker{}, false, err
	}
	if NormalizeWorkspaceKey(m.WSKey) != normKey {
		return WorkspaceMarker{}, false, fmt.Errorf("workspace marker %q ws_key mismatch: got %q, want %q", target, m.WSKey, normKey)
	}
	return m, true, nil
}

// ReadWorkspaceMarker reads a workspace marker in O(1), rejecting symlinks and ws_key mismatches.
func ReadWorkspaceMarker(baseDir, wsKey string) (WorkspaceMarker, bool, error) {
	normKey := NormalizeWorkspaceKey(wsKey)
	if strings.TrimSpace(baseDir) == "" || normKey == "" {
		return WorkspaceMarker{}, false, nil
	}
	if dirExists, err := checkNonSymlinkDir(WorkspaceMarkersDir(baseDir), "active_workspaces", false); err != nil || !dirExists {
		return WorkspaceMarker{}, false, err
	}
	return readWorkspaceMarkerChecked(baseDir, normKey)
}

// CheckBaseDirWorkspaceMarkers checks normalized workspace keys once against baseDir,
// reading seen state lazily at most once if checkUnread is true and a marker exists.
func CheckBaseDirWorkspaceMarkers(baseDir, convID string, normWSKeys []string, checkUnread bool) (anyMarker, hasUnread bool, err error) {
	if strings.TrimSpace(baseDir) == "" || len(normWSKeys) == 0 {
		return false, false, nil
	}
	if dirExists, err := checkNonSymlinkDir(WorkspaceMarkersDir(baseDir), "active_workspaces", false); err != nil || !dirExists {
		return false, false, err
	}
	var seenLoaded bool
	var seen WorkspaceSeen
	for _, normKey := range normWSKeys {
		if normKey == "" {
			continue
		}
		m, ok, mErr := readWorkspaceMarkerChecked(baseDir, normKey)
		if mErr != nil || !ok {
			continue
		}
		anyMarker = true
		if !checkUnread {
			return true, false, nil
		}
		if !seenLoaded {
			if !IsSyntheticConvID(convID) {
				seen, _, _ = readWorkspaceSeenChecked(baseDir, convID)
			}
			seenLoaded = true
		}
		if m.Version > seen.Versions[normKey] || m.BusSeq > seen.BusSeqs[normKey] {
			return true, true, nil
		}
	}
	return anyMarker, false, nil
}

// RemoveWorkspaceMarker deletes a workspace marker shard after non-symlink verification.
func RemoveWorkspaceMarker(baseDir, wsKey string) error {
	normKey := NormalizeWorkspaceKey(wsKey)
	if strings.TrimSpace(baseDir) == "" || normKey == "" {
		return nil
	}
	return removeJSONShard(WorkspaceMarkersDir(baseDir), WorkspaceMarkerPath(baseDir, normKey), "active_workspaces")
}

// ReconcileWorkspaceMarkers ensures active_workspaces/ exists (0700) and prunes orphan shards.
func ReconcileWorkspaceMarkers(baseDir string, activeKeys map[string]struct{}) error {
	markersDir, err := ensureWorkspaceDir(baseDir, false)
	if err != nil {
		return err
	}
	keepNames := make(map[string]struct{}, len(activeKeys))
	for k := range activeKeys {
		if nk := NormalizeWorkspaceKey(k); nk != "" {
			keepNames[sha256JSONName(nk)] = struct{}{}
		}
	}
	return reconcileJSONShards(markersDir, "active_workspaces", keepNames, WorkspaceSeenDirName)
}

func normalizeCursorMap(in map[string]uint64) map[string]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]uint64, len(in))
	for k, v := range in {
		if nk := NormalizeWorkspaceKey(k); nk != "" {
			if cur, ok := out[nk]; !ok || v > cur {
				out[nk] = v
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// WriteWorkspaceSeen atomically writes a conversation's seen-cursor shard (mode 0600).
func WriteWorkspaceSeen(baseDir, convID string, s WorkspaceSeen) error {
	if IsSyntheticConvID(convID) {
		return nil
	}
	dir, err := ensureWorkspaceDir(baseDir, true)
	if err != nil {
		return err
	}
	return writeCheckedJSONShard(dir, WorkspaceSeenPath(baseDir, convID), "active_workspaces/seen", "workspace seen shard", WorkspaceSeen{
		ConversationID: convID, Versions: normalizeCursorMap(s.Versions), BusSeqs: normalizeCursorMap(s.BusSeqs), UpdatedAt: s.UpdatedAt,
	})
}

func readWorkspaceSeenChecked(baseDir, convID string) (WorkspaceSeen, bool, error) {
	if seenExists, err := checkNonSymlinkDir(WorkspaceSeenDir(baseDir), "active_workspaces/seen", false); err != nil || !seenExists {
		return WorkspaceSeen{}, false, err
	}
	target := WorkspaceSeenPath(baseDir, convID)
	s, exists, err := readJSONShard[WorkspaceSeen](target, "workspace seen shard")
	if err != nil || !exists {
		return WorkspaceSeen{}, false, err
	}
	if s.ConversationID != convID {
		return WorkspaceSeen{}, false, fmt.Errorf("workspace seen shard %q conversation_id mismatch: got %q, want %q", target, s.ConversationID, convID)
	}
	return s, true, nil
}

// ReadWorkspaceSeen reads a conversation's seen-cursor shard in O(1), rejecting symlinks.
func ReadWorkspaceSeen(baseDir, convID string) (WorkspaceSeen, bool, error) {
	if strings.TrimSpace(baseDir) == "" || IsSyntheticConvID(convID) {
		return WorkspaceSeen{}, false, nil
	}
	if dirExists, err := checkNonSymlinkDir(WorkspaceMarkersDir(baseDir), "active_workspaces", false); err != nil || !dirExists {
		return WorkspaceSeen{}, false, err
	}
	return readWorkspaceSeenChecked(baseDir, convID)
}

// PruneWorkspaceSeen removes seen-cursor shards older than maxAge while rejecting symlinks.
func PruneWorkspaceSeen(baseDir string, maxAge time.Duration) error {
	if strings.TrimSpace(baseDir) == "" || maxAge < 0 {
		return nil
	}
	if ok, err := checkNonSymlinkDir(WorkspaceMarkersDir(baseDir), "active_workspaces", false); err != nil || !ok {
		return err
	}
	seenDir := WorkspaceSeenDir(baseDir)
	if ok, err := checkNonSymlinkDir(seenDir, "active_workspaces/seen", false); err != nil || !ok {
		return err
	}
	cutoff := time.Now().UTC().Add(-maxAge)
	return pruneJSONShards(seenDir, "active_workspaces/seen", "", func(_ string, p string, isTmp bool) (bool, error) {
		info, serr := os.Lstat(p)
		if errors.Is(serr, os.ErrNotExist) {
			return false, nil
		}
		if serr != nil {
			return false, serr
		}
		oldest := info.ModTime()
		if !isTmp {
			if raw, rerr := os.ReadFile(p); rerr == nil {
				var s WorkspaceSeen
				if json.Unmarshal(raw, &s) == nil && !s.UpdatedAt.IsZero() && s.UpdatedAt.Before(oldest) {
					oldest = s.UpdatedAt
				}
			}
		}
		return oldest.Before(cutoff), nil
	})
}
