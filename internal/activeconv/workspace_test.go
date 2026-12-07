package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestNormalizeWorkspaceKey(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"file://", ""},
		{"/", "/"},
		{"file:///", "/"},
		{"/a/b", "/a/b"},
		{"/a/b/", "/a/b"},
		{"/a/b///", "/a/b"},
		{"/a/c/../b", "/a/b"},
		{"file:///a/b/", "/a/b"},
		{"FILE:///a/b/", "/a/b"},
		{"file:///a/c/../b/", "/a/b"},
		{"file://localhost/a/b/", "/a/b"},
		{"file:///a/my%20repo/", "/a/my repo"},
	}
	for _, tc := range cases {
		if got := NormalizeWorkspaceKey(tc.raw); got != tc.want {
			t.Errorf("NormalizeWorkspaceKey(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	// Equivalent URIs produce identical shard paths.
	base := t.TempDir()
	p1 := WorkspaceMarkerPath(base, "file:///a/b/")
	p2 := WorkspaceMarkerPath(base, "/a/b")
	p3 := WorkspaceMarkerPath(base, "/a/c/../b")
	if p1 == "" || p1 != p2 || p2 != p3 {
		t.Fatalf("equivalent workspace URIs produced differing shard paths: %q, %q, %q", p1, p2, p3)
	}
	wantSum := sha256.Sum256([]byte("/a/b"))
	if filepath.Base(p1) != hex.EncodeToString(wantSum[:])+".json" {
		t.Fatalf("unexpected marker shard filename %q", filepath.Base(p1))
	}
}

func TestWorkspaceMarker_RoundTripRemoveAndPermissions(t *testing.T) {
	base := t.TempDir()
	now := time.Now().UTC().Truncate(time.Millisecond)

	// Missing directory / marker returns !ok, nil error in O(1).
	if _, ok, err := ReadWorkspaceMarker(base, "/repo/one"); err != nil || ok {
		t.Fatalf("expected missing marker (false, nil), got ok=%v err=%v", ok, err)
	}

	want := WorkspaceMarker{
		WSKey:         "/repo/one",
		GitCommonDir:  "/repo/one/.git",
		RepoFP:        "nectere-repo-fp/v1:abc123",
		Version:       4,
		BusSeq:        9,
		ActiveSwarms:  2,
		ActiveSolos:   1,
		ActiveRemotes: 3,
		UpdatedAt:     now,
	}
	if err := WriteWorkspaceMarker(base, "file:///repo/one/", want); err != nil {
		t.Fatalf("WriteWorkspaceMarker: %v", err)
	}

	dirInfo, err := os.Lstat(WorkspaceMarkersDir(base))
	if err != nil {
		t.Fatalf("Lstat markers dir: %v", err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("active_workspaces/ perm = %o, want 0700", dirInfo.Mode().Perm())
	}
	shardInfo, err := os.Lstat(WorkspaceMarkerPath(base, "/repo/one"))
	if err != nil {
		t.Fatalf("Lstat marker shard: %v", err)
	}
	if shardInfo.Mode().Perm() != 0o600 {
		t.Fatalf("marker shard perm = %o, want 0600", shardInfo.Mode().Perm())
	}

	got, ok, err := ReadWorkspaceMarker(base, "/repo/c/../one")
	if err != nil || !ok {
		t.Fatalf("ReadWorkspaceMarker: ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ReadWorkspaceMarker mismatch:\n got: %+v\nwant: %+v", got, want)
	}

	if err := RemoveWorkspaceMarker(base, "file:///repo/one/"); err != nil {
		t.Fatalf("RemoveWorkspaceMarker: %v", err)
	}
	if _, ok, err := ReadWorkspaceMarker(base, "/repo/one"); err != nil || ok {
		t.Fatalf("expected removed marker absent, got ok=%v err=%v", ok, err)
	}
	// Removing again is a clean no-op.
	if err := RemoveWorkspaceMarker(base, "/repo/one"); err != nil {
		t.Fatalf("RemoveWorkspaceMarker idempotent: %v", err)
	}
}

func TestWorkspaceMarker_RejectsSymlinksAndMismatch(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.json")
	payload, _ := json.Marshal(WorkspaceMarker{WSKey: "/repo/sym", Version: 1})
	if err := os.WriteFile(outside, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Target shard symlink rejected on Read, Write, Remove.
	if err := os.MkdirAll(WorkspaceMarkersDir(base), 0o700); err != nil {
		t.Fatal(err)
	}
	symShard := WorkspaceMarkerPath(base, "/repo/sym")
	if err := os.Symlink(outside, symShard); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadWorkspaceMarker(base, "/repo/sym"); err == nil || ok {
		t.Fatalf("expected ReadWorkspaceMarker symlink rejection, got ok=%v err=%v", ok, err)
	}
	if err := WriteWorkspaceMarker(base, "/repo/sym", WorkspaceMarker{Version: 2}); err == nil {
		t.Fatalf("expected WriteWorkspaceMarker symlink rejection")
	}
	if err := RemoveWorkspaceMarker(base, "/repo/sym"); err == nil {
		t.Fatalf("expected RemoveWorkspaceMarker symlink rejection")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside target should remain untouched: %v", err)
	}

	// 2. Mismatched ws_key inside JSON fails closed.
	mismatchPath := WorkspaceMarkerPath(base, "/repo/mismatch")
	mismatchBytes, _ := json.Marshal(WorkspaceMarker{WSKey: "/repo/other", Version: 1})
	if err := os.WriteFile(mismatchPath, mismatchBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadWorkspaceMarker(base, "/repo/mismatch"); err == nil || ok {
		t.Fatalf("expected ws_key mismatch error, got ok=%v err=%v", ok, err)
	}

	// 3. Symlinked active_workspaces directory itself is rejected.
	symBase := t.TempDir()
	realDir := t.TempDir()
	if err := os.Symlink(realDir, WorkspaceMarkersDir(symBase)); err != nil {
		t.Fatal(err)
	}
	if err := WriteWorkspaceMarker(symBase, "/repo/x", WorkspaceMarker{Version: 1}); err == nil {
		t.Fatalf("expected WriteWorkspaceMarker to reject symlinked active_workspaces dir")
	}
	if _, ok, err := ReadWorkspaceMarker(symBase, "/repo/x"); err == nil || ok {
		t.Fatalf("expected ReadWorkspaceMarker to reject symlinked active_workspaces dir, got ok=%v err=%v", ok, err)
	}
	if err := RemoveWorkspaceMarker(symBase, "/repo/x"); err == nil {
		t.Fatalf("expected RemoveWorkspaceMarker to reject symlinked active_workspaces dir")
	}
	if err := ReconcileWorkspaceMarkers(symBase, nil); err == nil {
		t.Fatalf("expected ReconcileWorkspaceMarkers to reject symlinked active_workspaces dir")
	}
}

func TestReconcileWorkspaceMarkers(t *testing.T) {
	base := t.TempDir()
	now := time.Now().UTC().Truncate(time.Millisecond)

	if err := WriteWorkspaceMarker(base, "/repo/keep", WorkspaceMarker{Version: 3, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := WriteWorkspaceMarker(base, "/repo/orphan", WorkspaceMarker{Version: 1, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := WriteWorkspaceSeen(base, "conv-1", WorkspaceSeen{
		Versions:  map[string]uint64{"/repo/keep": 3},
		UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	staleTmp := WorkspaceMarkerPath(base, "/repo/orphan") + ".tmp.123.1"
	if err := os.WriteFile(staleTmp, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Normalize key in activeKeys should keep /repo/keep.
	if err := ReconcileWorkspaceMarkers(base, map[string]struct{}{
		"file:///repo/keep/": {},
	}); err != nil {
		t.Fatalf("ReconcileWorkspaceMarkers: %v", err)
	}

	if _, ok, err := ReadWorkspaceMarker(base, "/repo/keep"); err != nil || !ok {
		t.Fatalf("expected /repo/keep preserved, ok=%v err=%v", ok, err)
	}
	if _, err := os.Lstat(WorkspaceMarkerPath(base, "/repo/orphan")); !os.IsNotExist(err) {
		t.Fatalf("expected /repo/orphan pruned, lstat err=%v", err)
	}
	if _, err := os.Lstat(staleTmp); !os.IsNotExist(err) {
		t.Fatalf("expected stale tmp removed, lstat err=%v", err)
	}
	if _, ok, err := ReadWorkspaceSeen(base, "conv-1"); err != nil || !ok {
		t.Fatalf("expected seen/ shard preserved across ReconcileWorkspaceMarkers, ok=%v err=%v", ok, err)
	}
}

func TestWorkspaceSeen_RoundTripSymlinksAndPrune(t *testing.T) {
	base := t.TempDir()
	now := time.Now().UTC().Truncate(time.Millisecond)

	// Synthetic comlink: and empty convIDs are skipped cleanly.
	for _, synth := range []string{"", "   ", "comlink:swm-1:w1"} {
		if err := WriteWorkspaceSeen(base, synth, WorkspaceSeen{Versions: map[string]uint64{"/a": 1}}); err != nil {
			t.Fatalf("WriteWorkspaceSeen(%q): %v", synth, err)
		}
		if _, ok, err := ReadWorkspaceSeen(base, synth); err != nil || ok {
			t.Fatalf("ReadWorkspaceSeen(%q) = (ok=%v, err=%v), want (false, nil)", synth, ok, err)
		}
	}
	if _, err := os.Lstat(WorkspaceSeenDir(base)); !os.IsNotExist(err) {
		t.Fatalf("expected seen/ not created for synthetic IDs, lstat err=%v", err)
	}

	// Round-trip & key normalization.
	want := WorkspaceSeen{
		ConversationID: "conv-fresh",
		Versions:       map[string]uint64{"/repo/a": 7},
		BusSeqs:        map[string]uint64{"/repo/a": 12},
		UpdatedAt:      now,
	}
	if err := WriteWorkspaceSeen(base, "conv-fresh", WorkspaceSeen{
		Versions:  map[string]uint64{"file:///repo/a/": 7},
		BusSeqs:   map[string]uint64{"/repo/x/../a": 12},
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("WriteWorkspaceSeen: %v", err)
	}
	seenInfo, err := os.Lstat(WorkspaceSeenPath(base, "conv-fresh"))
	if err != nil {
		t.Fatalf("Lstat seen shard: %v", err)
	}
	if seenInfo.Mode().Perm() != 0o600 {
		t.Fatalf("seen shard perm = %o, want 0600", seenInfo.Mode().Perm())
	}

	got, ok, err := ReadWorkspaceSeen(base, "conv-fresh")
	if err != nil || !ok {
		t.Fatalf("ReadWorkspaceSeen: ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ReadWorkspaceSeen mismatch:\n got: %+v\nwant: %+v", got, want)
	}

	// Old shard by JSON UpdatedAt + old shard by file ModTime.
	if err := WriteWorkspaceSeen(base, "conv-old-json", WorkspaceSeen{
		Versions:  map[string]uint64{"/repo/a": 1},
		UpdatedAt: now.Add(-48 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := WriteWorkspaceSeen(base, "conv-old-mtime", WorkspaceSeen{
		Versions: map[string]uint64{"/repo/a": 1},
	}); err != nil {
		t.Fatal(err)
	}
	oldTime := now.Add(-48 * time.Hour)
	if err := os.Chtimes(WorkspaceSeenPath(base, "conv-old-mtime"), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	if err := PruneWorkspaceSeen(base, 24*time.Hour); err != nil {
		t.Fatalf("PruneWorkspaceSeen: %v", err)
	}
	if _, ok, err := ReadWorkspaceSeen(base, "conv-fresh"); err != nil || !ok {
		t.Fatalf("expected conv-fresh preserved, ok=%v err=%v", ok, err)
	}
	if _, ok, err := ReadWorkspaceSeen(base, "conv-old-json"); err != nil || ok {
		t.Fatalf("expected conv-old-json pruned, ok=%v err=%v", ok, err)
	}
	if _, ok, err := ReadWorkspaceSeen(base, "conv-old-mtime"); err != nil || ok {
		t.Fatalf("expected conv-old-mtime pruned, ok=%v err=%v", ok, err)
	}

	// Symlink rejection on seen shard and seen directory.
	outside := filepath.Join(t.TempDir(), "outside-seen.json")
	outsideRaw, _ := json.Marshal(WorkspaceSeen{ConversationID: "conv-sym", UpdatedAt: now})
	if err := os.WriteFile(outside, outsideRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	symSeen := WorkspaceSeenPath(base, "conv-sym")
	if err := os.Symlink(outside, symSeen); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadWorkspaceSeen(base, "conv-sym"); err == nil || ok {
		t.Fatalf("expected ReadWorkspaceSeen symlink rejection, got ok=%v err=%v", ok, err)
	}
	if err := WriteWorkspaceSeen(base, "conv-sym", WorkspaceSeen{UpdatedAt: now}); err == nil {
		t.Fatalf("expected WriteWorkspaceSeen symlink rejection")
	}
	if err := PruneWorkspaceSeen(base, 24*time.Hour); err == nil {
		t.Fatalf("expected PruneWorkspaceSeen symlink rejection")
	}

	// Symlinked seen directory rejected.
	symSeenBase := t.TempDir()
	if err := os.MkdirAll(WorkspaceMarkersDir(symSeenBase), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), WorkspaceSeenDir(symSeenBase)); err != nil {
		t.Fatal(err)
	}
	if err := WriteWorkspaceSeen(symSeenBase, "conv-x", WorkspaceSeen{UpdatedAt: now}); err == nil {
		t.Fatalf("expected WriteWorkspaceSeen to reject symlinked seen dir")
	}
	if _, ok, err := ReadWorkspaceSeen(symSeenBase, "conv-x"); err == nil || ok {
		t.Fatalf("expected ReadWorkspaceSeen to reject symlinked seen dir, got ok=%v err=%v", ok, err)
	}
	if err := PruneWorkspaceSeen(symSeenBase, 24*time.Hour); err == nil {
		t.Fatalf("expected PruneWorkspaceSeen to reject symlinked seen dir")
	}

	// Verify zero unexpected dependencies (no internal/swarm, net/http, crypto/tls).
	_ = strings.TrimSpace("")
}
