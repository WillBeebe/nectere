package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestRuntimeAndActiveConvsPathsIncludeAntigravity(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PLUGIN_DATA", "")
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", "")
	t.Setenv("NECTERE_RUNTIME_FILE", "")

	rtPaths := RuntimePaths()
	for _, appDir := range []string{"antigravity", "antigravity-ide", "antigravity-cli"} {
		wantPlugin := filepath.Join(home, ".gemini", appDir, "plugin_data", "nectere", "runtime.json")
		wantSidecar := filepath.Join(home, ".gemini", appDir, "sidecar_data", "nectere", "dag_runner", "data", "runtime.json")
		if !slices.Contains(rtPaths, wantPlugin) {
			t.Errorf("RuntimePaths missing %q; got %v", wantPlugin, rtPaths)
		}
		if !slices.Contains(rtPaths, wantSidecar) {
			t.Errorf("RuntimePaths missing %q; got %v", wantSidecar, rtPaths)
		}
	}

	acPaths := ActiveConvsPaths()
	for _, appDir := range []string{"antigravity", "antigravity-ide", "antigravity-cli"} {
		wantPlugin := filepath.Join(home, ".gemini", appDir, "plugin_data", "nectere", "active_convs.json")
		wantSidecar := filepath.Join(home, ".gemini", appDir, "sidecar_data", "nectere", "dag_runner", "data", "active_convs.json")
		if !slices.Contains(acPaths, wantPlugin) {
			t.Errorf("ActiveConvsPaths missing %q; got %v", wantPlugin, acPaths)
		}
		if !slices.Contains(acPaths, wantSidecar) {
			t.Errorf("ActiveConvsPaths missing %q; got %v", wantSidecar, acPaths)
		}
	}
}

func TestResolveBrainDirAndDefaultSidecarDataDir(t *testing.T) {
	home := t.TempDir()

	// 1. Derives <appDataDir>/brain directly from PLUGIN_DATA or ANTIGRAVITY_EXECUTABLE_DATA_DIR.
	got := ResolveBrainDir(
		filepath.Join(home, ".gemini", "antigravity", "plugin_data", "nectere"),
		"",
		home,
	)
	want := filepath.Join(home, ".gemini", "antigravity", "brain")
	if got != want {
		t.Fatalf("ResolveBrainDir(PLUGIN_DATA) = %q, want %q", got, want)
	}

	got = ResolveBrainDir(
		"",
		filepath.Join(home, ".gemini", "antigravity-ide", "sidecar_data", "nectere", "dag_runner", "data"),
		home,
	)
	want = filepath.Join(home, ".gemini", "antigravity-ide", "brain")
	if got != want {
		t.Fatalf("ResolveBrainDir(DATA_DIR) = %q, want %q", got, want)
	}

	// 2. Falls back to existing ~/.gemini/antigravity when ~/.gemini/antigravity-ide does not exist.
	agyBrain := filepath.Join(home, ".gemini", "antigravity", "brain")
	if err := os.MkdirAll(agyBrain, 0o700); err != nil {
		t.Fatal(err)
	}
	if got := ResolveBrainDir("", "", home); got != agyBrain {
		t.Fatalf("ResolveBrainDir(fallback) = %q, want %q", got, agyBrain)
	}
	wantData := filepath.Join(home, ".gemini", "antigravity", "sidecar_data", "nectere", "dag_runner", "data")
	if got := DefaultSidecarDataDir(home); got != wantData {
		t.Fatalf("DefaultSidecarDataDir = %q, want %q", got, wantData)
	}
}

func TestShardedActiveConvMeta_PathsTraversalPrefixAndComlink(t *testing.T) {
	base := t.TempDir()

	// 1. SHA-256 hex filename prevents path traversal and >60-char prefix collisions.
	traversalID := "../../etc/passwd"
	pTraversal := ShardPath(base, traversalID)
	if filepath.Dir(pTraversal) != ShardsDir(base) {
		t.Fatalf("traversal ShardPath escaped shards dir: got %q, want parent %q", pTraversal, ShardsDir(base))
	}
	baseName := filepath.Base(pTraversal)
	wantSum := sha256.Sum256([]byte(traversalID))
	wantName := hex.EncodeToString(wantSum[:]) + ".json"
	if baseName != wantName || len(strings.TrimSuffix(baseName, ".json")) != 64 {
		t.Fatalf("unexpected shard filename %q, want %q", baseName, wantName)
	}

	prefix := strings.Repeat("a", 64)
	idA := prefix + "-worker-alpha"
	idB := prefix + "-worker-beta"
	if ShardPath(base, idA) == ShardPath(base, idB) {
		t.Fatalf("prefix collision on ShardPath for long IDs")
	}

	// 2. Empty and synthetic comlink: IDs are skipped cleanly.
	for _, synth := range []string{"", "   ", "comlink:swm-1:w1", " comlink:swm-2:v1"} {
		if !IsSyntheticConvID(synth) {
			t.Fatalf("IsSyntheticConvID(%q) = false, want true", synth)
		}
		if got := ShardPath(base, synth); got != "" {
			t.Fatalf("ShardPath(%q) = %q, want empty", synth, got)
		}
		if err := WriteConvMeta(base, synth, Meta{SwarmID: "swm-1"}); err != nil {
			t.Fatalf("WriteConvMeta(%q) error = %v", synth, err)
		}
	}
	if _, err := os.Lstat(ShardsDir(base)); !os.IsNotExist(err) {
		t.Fatalf("expected active_convs/ not created when only synthetic IDs written, lstat err = %v", err)
	}
}

func TestShardedActiveConvMeta_WriteReadPermissionsAndMultiSwarm(t *testing.T) {
	base := t.TempDir()
	convID := "conv-multi-1"

	// Parent S0 has unread RelevantBoardSeq (10 > 7) and pending action;
	// child S1 (depth 1) is completely caught up; killed child S2 (depth 2) is inactive.
	err := WriteConvMeta(base, convID, Meta{
		Swarms: []SwarmMetaEntry{
			{
				SwarmID:          "swm-parent",
				MemberName:       "w1",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 10,
				BoardSeq:         15,
				LastSeenSeq:      7,
				HasPendingAction: true,
			},
			{
				SwarmID:          "swm-child",
				MemberName:       "coord",
				Role:             "coordinator",
				Status:           "waiting",
				Depth:            1,
				ParentSwarmID:    "swm-parent",
				RelevantBoardSeq: 22,
				BoardSeq:         22,
				LastSeenSeq:      22,
				HasPendingAction: false,
			},
			{
				SwarmID:          "swm-killed",
				MemberName:       "coord",
				Role:             "coordinator",
				Status:           "killed",
				Depth:            2,
				ParentSwarmID:    "swm-child",
				RelevantBoardSeq: 5,
				BoardSeq:         5,
				LastSeenSeq:      5,
			},
		},
	})
	if err != nil {
		t.Fatalf("WriteConvMeta: %v", err)
	}

	dirInfo, err := os.Lstat(ShardsDir(base))
	if err != nil {
		t.Fatalf("Lstat shards dir: %v", err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("active_convs/ perm = %o, want 0700", dirInfo.Mode().Perm())
	}
	shardInfo, err := os.Lstat(ShardPath(base, convID))
	if err != nil {
		t.Fatalf("Lstat shard: %v", err)
	}
	if shardInfo.Mode().Perm() != 0o600 {
		t.Fatalf("shard file perm = %o, want 0600", shardInfo.Mode().Perm())
	}

	got, ok, err := ReadConvMeta(base, convID)
	if err != nil || !ok {
		t.Fatalf("ReadConvMeta: ok=%v err=%v", ok, err)
	}
	if got.ConversationID != convID {
		t.Fatalf("ConversationID = %q, want %q", got.ConversationID, convID)
	}
	if !got.AnyUnread || !got.AnyPendingAction {
		t.Fatalf("expected AnyUnread=true and AnyPendingAction=true from parent S0, got %+v", got)
	}
	// Legacy top-level fields populated from deepest ACTIVE membership (swm-child, depth 1), not killed depth 2.
	if got.SwarmID != "swm-child" || got.Role != "coordinator" || got.BoardSeq != 22 {
		t.Fatalf("expected legacy top-level fields from deepest active membership swm-child, got %+v", got)
	}

	// Global BoardSeq > LastSeenSeq with RelevantBoardSeq <= LastSeenSeq must NOT mark AnyUnread=true.
	if err := WriteConvMeta(base, "conv-quiet", Meta{
		Swarms: []SwarmMetaEntry{
			{
				SwarmID:          "swm-parent",
				MemberName:       "w2",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 4,
				BoardSeq:         50,
				LastSeenSeq:      4,
			},
		},
	}); err != nil {
		t.Fatalf("WriteConvMeta quiet: %v", err)
	}
	quiet, ok, err := ReadConvMeta(base, "conv-quiet")
	if err != nil || !ok {
		t.Fatalf("ReadConvMeta quiet: ok=%v err=%v", ok, err)
	}
	if quiet.AnyUnread || quiet.AnyPendingAction {
		t.Fatalf("expected quiet worker AnyUnread=false (relevant<=lastSeen despite higher global BoardSeq), got %+v", quiet)
	}
}

func TestShardedActiveConvMeta_RejectsCorruptSiblingsMismatchAndSymlink(t *testing.T) {
	base := t.TempDir()
	convTarget := "conv-target"
	if err := WriteConvMeta(base, convTarget, Meta{
		SwarmID:     "swm-1",
		MemberName:  "w1",
		Role:        "worker",
		Status:      "working",
		BoardSeq:    9,
		LastSeenSeq: 9,
	}); err != nil {
		t.Fatalf("WriteConvMeta: %v", err)
	}

	// 1. Corrupt sibling file in active_convs/ is ignored by O(1) ReadConvMeta.
	corruptSibling := ShardPath(base, "conv-corrupt-sibling")
	if err := os.WriteFile(corruptSibling, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, ok, err := ReadConvMeta(base, convTarget)
	if err != nil || !ok || got.SwarmID != "swm-1" {
		t.Fatalf("ReadConvMeta failed despite only sibling being corrupt: ok=%v err=%v got=%+v", ok, err, got)
	}

	// 2. Mismatched conversation_id inside shard JSON is rejected.
	convMismatch := "conv-mismatch"
	mismatchPayload, _ := json.Marshal(Meta{
		ConversationID: "conv-other",
		SwarmID:        "swm-1",
	})
	if err := os.WriteFile(ShardPath(base, convMismatch), mismatchPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadConvMeta(base, convMismatch); err == nil || ok {
		t.Fatalf("expected mismatch error on ReadConvMeta, got ok=%v err=%v", ok, err)
	}

	// 3. Symlink shard is rejected on ReadConvMeta, WriteConvMeta, and RemoveConvMeta.
	outside := filepath.Join(t.TempDir(), "outside.json")
	outsidePayload, _ := json.Marshal(Meta{ConversationID: "conv-sym", SwarmID: "swm-1"})
	if err := os.WriteFile(outside, outsidePayload, 0o600); err != nil {
		t.Fatal(err)
	}
	symPath := ShardPath(base, "conv-sym")
	if err := os.Symlink(outside, symPath); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadConvMeta(base, "conv-sym"); err == nil || ok {
		t.Fatalf("expected symlink ReadConvMeta rejection, got ok=%v err=%v", ok, err)
	}
	if err := WriteConvMeta(base, "conv-sym", Meta{SwarmID: "swm-1"}); err == nil {
		t.Fatalf("expected symlink WriteConvMeta rejection")
	}
	if err := RemoveConvMeta(base, "conv-sym"); err == nil {
		t.Fatalf("expected symlink RemoveConvMeta rejection")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("symlink target should remain untouched: %v", err)
	}
}

func TestShardedActiveConvMeta_LegacyFallbackAndReconcile(t *testing.T) {
	base := t.TempDir()
	legacyPath := filepath.Join(base, "active_convs.json")
	legacyData, _ := json.Marshal(map[string]Meta{
		"conv-legacy-1": {
			SwarmID:     "swm-legacy",
			MemberName:  "w1",
			Role:        "worker",
			Status:      "working",
			BoardSeq:    4,
			LastSeenSeq: 4,
		},
	})
	if err := os.WriteFile(legacyPath, legacyData, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Before active_convs/ exists, ReadConvMeta falls back to legacy active_convs.json.
	got, ok, err := ReadConvMeta(base, "conv-legacy-1")
	if err != nil || !ok || got.SwarmID != "swm-legacy" {
		t.Fatalf("expected legacy fallback when active_convs/ missing, got ok=%v err=%v meta=%+v", ok, err, got)
	}

	// 2. Once active_convs/ exists, ReadConvMeta MUST NOT fall back or resurrect deleted shards.
	if err := WriteConvMeta(base, "conv-active", Meta{SwarmID: "swm-new", Status: "working", BoardSeq: 5, LastSeenSeq: 5}); err != nil {
		t.Fatal(err)
	}
	if err := WriteConvMeta(base, "conv-orphan", Meta{SwarmID: "swm-old", Status: "working", BoardSeq: 2, LastSeenSeq: 2}); err != nil {
		t.Fatal(err)
	}
	if err := WriteConvMeta(base, "conv-terminal", Meta{SwarmID: "swm-done", Status: "working", BoardSeq: 3, LastSeenSeq: 3}); err != nil {
		t.Fatal(err)
	}
	if err := RemoveConvMeta(base, "conv-terminal"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadConvMeta(base, "conv-legacy-1"); err != nil || ok {
		t.Fatalf("expected NO legacy fallback when active_convs/ exists, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := ReadConvMeta(base, "conv-terminal"); err != nil || ok {
		t.Fatalf("expected deleted terminal shard to remain absent, got ok=%v err=%v", ok, err)
	}

	// 3. ReconcileShards prunes orphan *.json shards, preserves active shards, and removes legacy active_convs.json.
	if err := ReconcileShards(base, map[string]struct{}{
		"conv-active": {},
	}); err != nil {
		t.Fatalf("ReconcileShards: %v", err)
	}
	if _, ok, err := ReadConvMeta(base, "conv-active"); err != nil || !ok {
		t.Fatalf("expected conv-active preserved after ReconcileShards, ok=%v err=%v", ok, err)
	}
	if _, err := os.Lstat(ShardPath(base, "conv-orphan")); !os.IsNotExist(err) {
		t.Fatalf("expected orphan shard pruned, lstat err=%v", err)
	}
	if _, err := os.Lstat(legacyPath); !os.IsNotExist(err) {
		t.Fatalf("expected legacy active_convs.json removed, lstat err=%v", err)
	}
}
