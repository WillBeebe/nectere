package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestNormalizeWorkspaceKey(t *testing.T) {
	for raw, want := range map[string]string{
		"": "", "   ": "", "file://": "", "/": "/", "file:///": "/", "/a/b": "/a/b", "/a/b/": "/a/b",
		"/a/b///": "/a/b", "/a/c/../b": "/a/b", "file:///a/b/": "/a/b", "FILE:///a/b/": "/a/b",
		"file:///a/c/../b/": "/a/b", "file://localhost/a/b/": "/a/b", "file:///a/my%20repo/": "/a/my repo",
	} {
		acReq(t, NormalizeWorkspaceKey(raw) == want, "NormalizeWorkspaceKey(%q) != %q", raw, want)
	}
	base := t.TempDir()
	p1, p2, p3 := WorkspaceMarkerPath(base, "file:///a/b/"), WorkspaceMarkerPath(base, "/a/b"), WorkspaceMarkerPath(base, "/a/c/../b")
	wantSum := sha256.Sum256([]byte("/a/b"))
	acReq(t, p1 != "" && p1 == p2 && p2 == p3 && filepath.Base(p1) == hex.EncodeToString(wantSum[:])+".json", "shard path mismatch: %q %q %q", p1, p2, p3)
}

func TestWorkspaceMarker_RoundTripRemoveAndPermissions(t *testing.T) {
	base := t.TempDir()
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, ok, err := ReadWorkspaceMarker(base, "/repo/one")
	acReq(t, err == nil && !ok, "expected missing marker, ok=%v err=%v", ok, err)

	want := WorkspaceMarker{WSKey: "/repo/one", GitCommonDir: "/repo/one/.git", RepoFP: "nectere-repo-fp/v1:abc123", Version: 4, BusSeq: 9, ActiveSwarms: 2, ActiveSolos: 1, ActiveRemotes: 3, UpdatedAt: now}
	acReq(t, WriteWorkspaceMarker(base, "file:///repo/one/", want) == nil, "WriteWorkspaceMarker")

	dirInfo, err := os.Lstat(WorkspaceMarkersDir(base))
	acReq(t, err == nil && dirInfo.Mode().Perm() == 0o700, "dir perm=%v err=%v", dirInfo.Mode().Perm(), err)
	shardInfo, err := os.Lstat(WorkspaceMarkerPath(base, "/repo/one"))
	acReq(t, err == nil && shardInfo.Mode().Perm() == 0o600, "shard perm=%v err=%v", shardInfo.Mode().Perm(), err)

	got, ok, err := ReadWorkspaceMarker(base, "/repo/c/../one")
	acReq(t, err == nil && ok && reflect.DeepEqual(got, want), "ReadWorkspaceMarker=%+v ok=%v err=%v", got, ok, err)
	acReq(t, RemoveWorkspaceMarker(base, "file:///repo/one/") == nil, "RemoveWorkspaceMarker")
	_, ok, err = ReadWorkspaceMarker(base, "/repo/one")
	acReq(t, err == nil && !ok, "expected removed marker absent")
	acReq(t, RemoveWorkspaceMarker(base, "/repo/one") == nil, "RemoveWorkspaceMarker idempotent")
}

func TestWorkspaceMarker_RejectsSymlinksAndMismatch(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.json")
	writeJSONFile(t, outside, WorkspaceMarker{WSKey: "/repo/sym", Version: 1})
	acReq(t, os.MkdirAll(WorkspaceMarkersDir(base), 0o700) == nil, "mkdir")
	acReq(t, os.Symlink(outside, WorkspaceMarkerPath(base, "/repo/sym")) == nil, "symlink")

	_, ok, err := ReadWorkspaceMarker(base, "/repo/sym")
	acReq(t, err != nil && !ok, "expected ReadWorkspaceMarker symlink rejection")
	acReq(t, WriteWorkspaceMarker(base, "/repo/sym", WorkspaceMarker{Version: 2}) != nil, "expected WriteWorkspaceMarker symlink rejection")
	acReq(t, RemoveWorkspaceMarker(base, "/repo/sym") != nil, "expected RemoveWorkspaceMarker symlink rejection")
	_, err = os.Stat(outside)
	acReq(t, err == nil, "outside tampered: %v", err)

	writeJSONFile(t, WorkspaceMarkerPath(base, "/repo/mismatch"), WorkspaceMarker{WSKey: "/repo/other", Version: 1})
	_, ok, err = ReadWorkspaceMarker(base, "/repo/mismatch")
	acReq(t, err != nil && !ok, "expected ws_key mismatch error")

	symBase := t.TempDir()
	acReq(t, os.Symlink(t.TempDir(), WorkspaceMarkersDir(symBase)) == nil, "symlink dir")
	_, ok, err = ReadWorkspaceMarker(symBase, "/repo/x")
	acReq(t, err != nil && !ok, "expected symlink dir read rejection")
	acReq(t, WriteWorkspaceMarker(symBase, "/repo/x", WorkspaceMarker{Version: 1}) != nil, "expected symlink dir write rejection")
	acReq(t, RemoveWorkspaceMarker(symBase, "/repo/x") != nil, "expected symlink dir remove rejection")
	acReq(t, ReconcileWorkspaceMarkers(symBase, nil) != nil, "expected symlink dir reconcile rejection")
}

func TestReconcileWorkspaceMarkers(t *testing.T) {
	base := t.TempDir()
	now := time.Now().UTC().Truncate(time.Millisecond)
	acReq(t, WriteWorkspaceMarker(base, "/repo/keep", WorkspaceMarker{Version: 3, UpdatedAt: now}) == nil, "write keep")
	acReq(t, WriteWorkspaceMarker(base, "/repo/orphan", WorkspaceMarker{Version: 1, UpdatedAt: now}) == nil, "write orphan")
	acReq(t, WriteWorkspaceSeen(base, "conv-1", WorkspaceSeen{Versions: map[string]uint64{"/repo/keep": 3}, UpdatedAt: now}) == nil, "write seen")
	staleTmp := WorkspaceMarkerPath(base, "/repo/orphan") + ".tmp.123.1"
	acReq(t, os.WriteFile(staleTmp, []byte("{}"), 0o600) == nil, "write staleTmp")

	acReq(t, ReconcileWorkspaceMarkers(base, map[string]struct{}{"file:///repo/keep/": {}}) == nil, "ReconcileWorkspaceMarkers")
	_, ok, err := ReadWorkspaceMarker(base, "/repo/keep")
	acReq(t, err == nil && ok, "/repo/keep missing")
	for _, removed := range []string{WorkspaceMarkerPath(base, "/repo/orphan"), staleTmp} {
		_, err := os.Lstat(removed)
		acReq(t, os.IsNotExist(err), "expected %s removed, err=%v", removed, err)
	}
	_, ok, err = ReadWorkspaceSeen(base, "conv-1")
	acReq(t, err == nil && ok, "seen/ shard lost")
}

func TestWorkspaceSeen_RoundTripSymlinksAndPrune(t *testing.T) {
	base := t.TempDir()
	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, synth := range []string{"", "   ", "comlink:swm-1:w1"} {
		acReq(t, WriteWorkspaceSeen(base, synth, WorkspaceSeen{Versions: map[string]uint64{"/a": 1}}) == nil, "WriteWorkspaceSeen(%q)", synth)
		_, ok, err := ReadWorkspaceSeen(base, synth)
		acReq(t, err == nil && !ok, "ReadWorkspaceSeen(%q) ok=%v err=%v", synth, ok, err)
	}
	_, err := os.Lstat(WorkspaceSeenDir(base))
	acReq(t, os.IsNotExist(err), "seen/ should not exist for synthetic IDs")

	want := WorkspaceSeen{ConversationID: "conv-fresh", Versions: map[string]uint64{"/repo/a": 7}, BusSeqs: map[string]uint64{"/repo/a": 12}, UpdatedAt: now}
	acReq(t, WriteWorkspaceSeen(base, "conv-fresh", WorkspaceSeen{Versions: map[string]uint64{"file:///repo/a/": 7}, BusSeqs: map[string]uint64{"/repo/x/../a": 12}, UpdatedAt: now}) == nil, "write seen")
	seenInfo, err := os.Lstat(WorkspaceSeenPath(base, "conv-fresh"))
	acReq(t, err == nil && seenInfo.Mode().Perm() == 0o600, "seen perm=%v err=%v", seenInfo.Mode().Perm(), err)
	got, ok, err := ReadWorkspaceSeen(base, "conv-fresh")
	acReq(t, err == nil && ok && reflect.DeepEqual(got, want), "ReadWorkspaceSeen mismatch: %+v vs %+v", got, want)

	acReq(t, WriteWorkspaceSeen(base, "conv-old-json", WorkspaceSeen{Versions: map[string]uint64{"/repo/a": 1}, UpdatedAt: now.Add(-48 * time.Hour)}) == nil, "write old json")
	acReq(t, WriteWorkspaceSeen(base, "conv-old-mtime", WorkspaceSeen{Versions: map[string]uint64{"/repo/a": 1}}) == nil, "write old mtime")
	oldTime := now.Add(-48 * time.Hour)
	acReq(t, os.Chtimes(WorkspaceSeenPath(base, "conv-old-mtime"), oldTime, oldTime) == nil, "chtimes")
	acReq(t, PruneWorkspaceSeen(base, 24*time.Hour) == nil, "PruneWorkspaceSeen")

	_, ok, err = ReadWorkspaceSeen(base, "conv-fresh")
	acReq(t, err == nil && ok, "conv-fresh missing")
	for _, old := range []string{"conv-old-json", "conv-old-mtime"} {
		_, ok, err := ReadWorkspaceSeen(base, old)
		acReq(t, err == nil && !ok, "expected %s pruned", old)
	}

	outside := filepath.Join(t.TempDir(), "outside-seen.json")
	writeJSONFile(t, outside, WorkspaceSeen{ConversationID: "conv-sym", UpdatedAt: now})
	acReq(t, os.Symlink(outside, WorkspaceSeenPath(base, "conv-sym")) == nil, "symlink seen")
	_, ok, err = ReadWorkspaceSeen(base, "conv-sym")
	acReq(t, err != nil && !ok, "expected ReadWorkspaceSeen symlink rejection")
	acReq(t, WriteWorkspaceSeen(base, "conv-sym", WorkspaceSeen{UpdatedAt: now}) != nil, "expected WriteWorkspaceSeen symlink rejection")
	acReq(t, PruneWorkspaceSeen(base, 24*time.Hour) != nil, "expected PruneWorkspaceSeen symlink rejection")

	symSeenBase := t.TempDir()
	acReq(t, os.MkdirAll(WorkspaceMarkersDir(symSeenBase), 0o700) == nil && os.Symlink(t.TempDir(), WorkspaceSeenDir(symSeenBase)) == nil, "symlink seen dir")
	_, ok, err = ReadWorkspaceSeen(symSeenBase, "conv-x")
	acReq(t, err != nil && !ok, "expected symlinked seen dir read rejection")
	acReq(t, WriteWorkspaceSeen(symSeenBase, "conv-x", WorkspaceSeen{UpdatedAt: now}) != nil, "expected symlinked seen dir write rejection")
	acReq(t, PruneWorkspaceSeen(symSeenBase, 24*time.Hour) != nil, "expected symlinked seen dir prune rejection")
}
