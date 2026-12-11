package worktree

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func wtReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func mkTestWTInfo(baseDir, path, branch, baseCommit, parentWT, parentBranch string) Info {
	return Info{
		RepoRoot:       filepath.Join(baseDir, "repo"),
		CommonGitDir:   filepath.Join(baseDir, "repo", ".git"),
		Path:           path,
		URI:            "file://" + path,
		Branch:         branch,
		BaseCommit:     baseCommit,
		ParentWorktree: parentWT,
		ParentBranch:   parentBranch,
	}
}

func sqliteTotalChanges(ctx context.Context, t *testing.T, reg *sqliteRegistry) int64 {
	t.Helper()
	var n int64
	wtReq(t, reg.writeDB.QueryRowContext(ctx, "SELECT total_changes()").Scan(&n) == nil, "total_changes query failed")
	return n
}

func TestWorktreeSQLiteRegistry_WALAndO1PerRecordUpdates(t *testing.T) {
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), "wt")
	mgr := NewManager(baseDir)
	defer func() { _ = mgr.Close() }()

	_, ok := mgr.GetMetadata(filepath.Join(baseDir, "missing"))
	wtReq(t, !ok, "expected GetMetadata on empty baseDir to return false")
	_, err := os.Stat(filepath.Join(baseDir, worktreeDBFileName))
	wtReq(t, os.IsNotExist(err), "expected no worktrees.db on read-only miss, stat err=%v", err)

	const total = 250
	parent := filepath.Join(baseDir, "parent")
	for i := range total {
		p := filepath.Join(baseDir, fmt.Sprintf("swm-%04d", i), "worker")
		info := mkTestWTInfo(baseDir, p, fmt.Sprintf("nectere/swm-%04d/worker", i), "0123456789abcdef0123456789abcdef01234567", parent, "main")
		wtReq(t, mgr.upsertMeta(info) == nil, "upsertMeta(%d) failed", i)
	}
	_, err = os.Stat(filepath.Join(baseDir, metaFileName))
	wtReq(t, os.IsNotExist(err), "expected legacy %s not written when SQLite active", metaFileName)

	reg, err := mgr.ensureRegistry(false)
	wtReq(t, err == nil && reg != nil, "ensureRegistry: reg=%v err=%v", reg, err)
	mode, err := reg.journalMode(ctx)
	wtReq(t, err == nil && mode == "wal", "journalMode=%q err=%v, want wal", mode, err)
	n, err := reg.count(ctx)
	wtReq(t, err == nil && n == total, "count=%d err=%v, want %d", n, err, total)

	before := sqliteTotalChanges(ctx, t, reg)
	targetPath := filepath.Join(baseDir, "swm-0123", "worker")
	const updates = 25
	start := time.Now()
	for i := range updates {
		info := mkTestWTInfo(baseDir, targetPath, "nectere/swm-0123/worker", "0123456789abcdef0123456789abcdef01234567", parent, "main")
		info.MergedIntoBranch, info.MergedCommit = "main", fmt.Sprintf("%040x", i+1)
		wtReq(t, mgr.upsertMeta(info) == nil, "update %d failed", i)
	}
	elapsed := time.Since(start)
	wtReq(t, sqliteTotalChanges(ctx, t, reg)-before == updates, "expected exactly %d single-row SQLite changes", updates)
	wtReq(t, elapsed <= 2*time.Second, "25 updates took too long (%v)", elapsed)

	got, ok := mgr.GetMetadata(targetPath)
	wtReq(t, ok && got.MergedCommit == fmt.Sprintf("%040x", updates), "unexpected metadata: ok=%v got=%+v", ok, got)
	hasKids, kids := mgr.hasChildrenInMeta(parent)
	wtReq(t, hasKids && len(kids) == total, "expected %d children, got hasKids=%v len=%d", total, hasKids, len(kids))

	wtReq(t, mgr.deleteMeta(targetPath) == nil, "deleteMeta failed")
	_, ok = mgr.GetMetadata(targetPath)
	wtReq(t, !ok, "expected deleted record absent")
	nAfter, err := reg.count(ctx)
	wtReq(t, err == nil && nAfter == total-1, "count after delete=%d err=%v, want %d", nAfter, err, total-1)
}

func TestWorktreeSQLiteRegistry_LegacyJSONOneTimeMigration(t *testing.T) {
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), "wt")
	wtReq(t, os.MkdirAll(baseDir, 0o700) == nil, "mkdir wt")
	parentPath, childPath, repoPath := filepath.Join(baseDir, "swm-parent", "coord"), filepath.Join(baseDir, "swm-child", "w1"), filepath.Join(baseDir, "repo")
	legacy := fmt.Sprintf(`{
  "version": 1,
  "worktrees": {
    %q: {"repo_root": %q, "common_git_dir": %q, "path": %q, "uri": %q, "branch": "nectere/parent/coord", "base_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "snapshot_parent": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
    %q: {"repo_root": %q, "common_git_dir": %q, "path": %q, "uri": %q, "branch": "nectere/child/w1", "base_commit": "cccccccccccccccccccccccccccccccccccccccc", "parent_worktree": %q, "parent_branch": "nectere/parent/coord", "merged_into_branch": "nectere/parent/coord", "merged_commit": "dddddddddddddddddddddddddddddddddddddddd", "merged_child_tip": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}
  }
}`,
		parentPath, repoPath, filepath.Join(repoPath, ".git"), parentPath, "file://"+parentPath,
		childPath, repoPath, filepath.Join(repoPath, ".git"), childPath, "file://"+childPath, parentPath,
	)
	jsonPath := filepath.Join(baseDir, metaFileName)
	wtReq(t, os.WriteFile(jsonPath, []byte(legacy), 0o600) == nil, "write legacy meta")

	mgr := NewManager(baseDir)
	defer func() { _ = mgr.Close() }()
	gotParent, ok := mgr.GetMetadata(parentPath)
	wtReq(t, ok && gotParent.SnapshotParent == "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "migrated parent mismatch: ok=%v got=%+v", ok, gotParent)
	gotChild, ok := mgr.GetMetadata(childPath)
	wtReq(t, ok && gotChild.ParentWorktree == cleanAbsPath(parentPath) && gotChild.MergedChildTip == "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", "migrated child mismatch: ok=%v got=%+v", ok, gotChild)
	hasKids, kids := mgr.hasChildrenInMeta(parentPath)
	wtReq(t, hasKids && len(kids) == 1 && kids[0] == cleanAbsPath(childPath), "expected 1 migrated child, got hasKids=%v kids=%v", hasKids, kids)

	_, statOrigErr := os.Stat(jsonPath)
	_, statBakErr := os.Stat(jsonPath + worktreeMigratedSuffix)
	wtReq(t, os.IsNotExist(statOrigErr) && statBakErr == nil, "legacy json migration rename failed: orig=%v bak=%v", statOrigErr, statBakErr)

	wtReq(t, mgr.deleteMeta(childPath) == nil && mgr.Close() == nil, "delete/close failed")
	restarted := NewManager(baseDir)
	defer func() { _ = restarted.Close() }()
	_, childAlive := restarted.GetMetadata(childPath)
	_, parentAlive := restarted.GetMetadata(parentPath)
	wtReq(t, !childAlive && parentAlive, "restart state wrong: childAlive=%v parentAlive=%v", childAlive, parentAlive)
	reg, err := restarted.ensureRegistry(false)
	wtReq(t, err == nil && reg != nil, "restarted ensureRegistry: %v", err)
	mode, err := reg.journalMode(ctx)
	wtReq(t, err == nil && mode == "wal", "expected wal after restart, got %q err=%v", mode, err)
}

func TestWorktreeSQLiteRegistry_ConcurrentRaceO1Updates(t *testing.T) {
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), "wt")
	mgrA, mgrB := NewManager(baseDir), NewManager(baseDir)
	defer func() { _ = mgrA.Close(); _ = mgrB.Close() }()

	parentPath := cleanAbsPath(filepath.Join(baseDir, "parent", "coord"))
	wtReq(t, mgrA.upsertMeta(mkTestWTInfo(baseDir, parentPath, "nectere/parent/coord", "1111111111111111111111111111111111111111", "", "")) == nil, "seed parent")

	const workers, opsPerWorker = 16, 15
	var wg sync.WaitGroup
	errs := make(chan error, workers*opsPerWorker)
	for id := range workers {
		wg.Go(func() {
			mgr := mgrA
			if id%2 == 1 {
				mgr = mgrB
			}
			for iter := range opsPerWorker {
				p := cleanAbsPath(filepath.Join(baseDir, fmt.Sprintf("swm-%02d", id), fmt.Sprintf("w-%02d", iter)))
				info := mkTestWTInfo(baseDir, p, fmt.Sprintf("nectere/swm-%02d/w-%02d", id, iter), "2222222222222222222222222222222222222222", parentPath, "nectere/parent/coord")
				if err := mgr.upsertMeta(info); err != nil {
					errs <- fmt.Errorf("w%d iter%d upsert: %w", id, iter, err)
					return
				}
				info.MergedIntoBranch, info.MergedCommit = "nectere/parent/coord", fmt.Sprintf("%040x", id*100+iter+1)
				if err := mgr.upsertMeta(info); err != nil {
					errs <- fmt.Errorf("w%d iter%d update: %w", id, iter, err)
					return
				}
				if got, ok := mgr.getMeta(p); !ok || got.MergedCommit != info.MergedCommit {
					errs <- fmt.Errorf("w%d iter%d getMeta mismatch: ok=%v got=%+v", id, iter, ok, got)
					return
				}
				if hasKids, _ := mgr.hasChildrenInMeta(parentPath); !hasKids {
					errs <- fmt.Errorf("w%d iter%d expected active children", id, iter)
					return
				}
				if iter%2 == 0 {
					if err := mgr.deleteMeta(p); err != nil {
						errs <- fmt.Errorf("w%d iter%d delete: %w", id, iter, err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	wantChildren := workers * (opsPerWorker / 2)
	hasKids, kids := mgrA.hasChildrenInMeta(parentPath)
	wtReq(t, hasKids && len(kids) == wantChildren, "expected %d children, got hasKids=%v len=%d", wantChildren, hasKids, len(kids))
	reg, err := mgrA.ensureRegistry(false)
	wtReq(t, err == nil && reg != nil, "ensureRegistry: %v", err)
	totalRows, err := reg.count(ctx)
	wtReq(t, err == nil && totalRows == wantChildren+1, "count=%d err=%v, want %d", totalRows, err, wantChildren+1)

	regB, err := mgrB.ensureRegistry(false)
	wtReq(t, err == nil && regB != nil, "mgrB ensureRegistry: %v", err)
	changesA, changesB := sqliteTotalChanges(ctx, t, reg), sqliteTotalChanges(ctx, t, regB)
	wantChanges := int64(1 + workers*opsPerWorker*2 + workers*((opsPerWorker+1)/2))
	wtReq(t, changesA+changesB == wantChanges, "expected O(1) changes=%d, got %d (A=%d B=%d)", wantChanges, changesA+changesB, changesA, changesB)
}
