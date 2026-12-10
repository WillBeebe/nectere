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

func TestWorktreeSQLiteRegistry_WALAndO1PerRecordUpdates(t *testing.T) {
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), "wt")
	mgr := NewManager(baseDir)
	defer func() { _ = mgr.Close() }()

	// Reading on an empty directory must not eagerly create files.
	if _, ok := mgr.GetMetadata(filepath.Join(baseDir, "missing")); ok {
		t.Fatalf("expected GetMetadata on empty baseDir to return false")
	}
	if _, err := os.Stat(filepath.Join(baseDir, worktreeDBFileName)); !os.IsNotExist(err) {
		t.Fatalf("expected no worktrees.db on read-only miss, stat err=%v", err)
	}

	// Insert W=250 records and verify WAL mode and O(1) single-row writes (no JSON rewrites).
	const total = 250
	for i := 0; i < total; i++ {
		p := filepath.Join(baseDir, fmt.Sprintf("swm-%04d", i), "worker")
		if err := mgr.upsertMeta(Info{
			RepoRoot:       filepath.Join(baseDir, "repo"),
			CommonGitDir:   filepath.Join(baseDir, "repo", ".git"),
			Path:           p,
			URI:            "file://" + p,
			Branch:         fmt.Sprintf("nectere/swm-%04d/worker", i),
			BaseCommit:     "0123456789abcdef0123456789abcdef01234567",
			ParentWorktree: filepath.Join(baseDir, "parent"),
			ParentBranch:   "main",
		}); err != nil {
			t.Fatalf("upsertMeta(%d): %v", i, err)
		}
	}

	if _, err := os.Stat(filepath.Join(baseDir, metaFileName)); !os.IsNotExist(err) {
		t.Fatalf("expected legacy %s not to be written when SQLite is active, stat err=%v", metaFileName, err)
	}

	reg, err := mgr.ensureRegistry(false)
	if err != nil || reg == nil {
		t.Fatalf("ensureRegistry: reg=%v err=%v", reg, err)
	}
	mode, err := reg.journalMode(ctx)
	if err != nil {
		t.Fatalf("journalMode: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("expected WAL journal_mode, got %q", mode)
	}
	n, err := reg.count(ctx)
	if err != nil || n != total {
		t.Fatalf("count=%d err=%v, want %d", n, err, total)
	}

	// Measure single-record update time and DB total_changes() delta to prove O(1) single-row writes.
	var changesBefore int64
	if err := reg.writeDB.QueryRowContext(ctx, "SELECT total_changes()").Scan(&changesBefore); err != nil {
		t.Fatalf("total_changes before: %v", err)
	}
	targetPath := filepath.Join(baseDir, "swm-0123", "worker")
	const updates = 25
	start := time.Now()
	for i := 0; i < updates; i++ {
		if err := mgr.upsertMeta(Info{
			RepoRoot:         filepath.Join(baseDir, "repo"),
			CommonGitDir:     filepath.Join(baseDir, "repo", ".git"),
			Path:             targetPath,
			URI:              "file://" + targetPath,
			Branch:           "nectere/swm-0123/worker",
			BaseCommit:       "0123456789abcdef0123456789abcdef01234567",
			ParentWorktree:   filepath.Join(baseDir, "parent"),
			ParentBranch:     "main",
			MergedIntoBranch: "main",
			MergedCommit:     fmt.Sprintf("%040x", i+1),
		}); err != nil {
			t.Fatalf("update %d: %v", i, err)
		}
	}
	elapsed := time.Since(start)
	var changesAfter int64
	if err := reg.writeDB.QueryRowContext(ctx, "SELECT total_changes()").Scan(&changesAfter); err != nil {
		t.Fatalf("total_changes after: %v", err)
	}
	if gotDelta := changesAfter - changesBefore; gotDelta != updates {
		t.Fatalf("expected exactly 1 SQLite row change per upsert (%d total), got %d", updates, gotDelta)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("25 single-record updates at W=%d took too long (%v)", total, elapsed)
	}

	got, ok := mgr.GetMetadata(targetPath)
	if !ok || got.MergedCommit != fmt.Sprintf("%040x", updates) {
		t.Fatalf("unexpected updated metadata: ok=%v got=%+v", ok, got)
	}

	hasKids, kids := mgr.hasChildrenInMeta(filepath.Join(baseDir, "parent"))
	if !hasKids || len(kids) != total {
		t.Fatalf("expected %d children, got hasKids=%v len=%d", total, hasKids, len(kids))
	}

	// Deleting one record touches only 1 row.
	if err := mgr.deleteMeta(targetPath); err != nil {
		t.Fatalf("deleteMeta: %v", err)
	}
	if _, ok := mgr.GetMetadata(targetPath); ok {
		t.Fatalf("expected deleted record not to exist")
	}
	nAfter, err := reg.count(ctx)
	if err != nil || nAfter != total-1 {
		t.Fatalf("count after delete=%d err=%v, want %d", nAfter, err, total-1)
	}
}

func TestWorktreeSQLiteRegistry_LegacyJSONOneTimeMigration(t *testing.T) {
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), "wt")
	if err := os.MkdirAll(baseDir, 0o700); err != nil {
		t.Fatal(err)
	}
	parentPath := filepath.Join(baseDir, "swm-parent", "coord")
	childPath := filepath.Join(baseDir, "swm-child", "w1")
	repoPath := filepath.Join(baseDir, "repo")
	legacy := fmt.Sprintf(`{
  "version": 1,
  "worktrees": {
    %q: {
      "repo_root": %q,
      "common_git_dir": %q,
      "path": %q,
      "uri": %q,
      "branch": "nectere/parent/coord",
      "base_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "snapshot_parent": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    },
    %q: {
      "repo_root": %q,
      "common_git_dir": %q,
      "path": %q,
      "uri": %q,
      "branch": "nectere/child/w1",
      "base_commit": "cccccccccccccccccccccccccccccccccccccccc",
      "parent_worktree": %q,
      "parent_branch": "nectere/parent/coord",
      "merged_into_branch": "nectere/parent/coord",
      "merged_commit": "dddddddddddddddddddddddddddddddddddddddd",
      "merged_child_tip": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
    }
  }
}`,
		parentPath, repoPath, filepath.Join(repoPath, ".git"), parentPath, "file://"+parentPath,
		childPath, repoPath, filepath.Join(repoPath, ".git"), childPath, "file://"+childPath, parentPath,
	)

	jsonPath := filepath.Join(baseDir, metaFileName)
	if err := os.WriteFile(jsonPath, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(baseDir)
	defer func() { _ = mgr.Close() }()

	gotParent, ok := mgr.GetMetadata(parentPath)
	if !ok || gotParent.SnapshotParent != "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" {
		t.Fatalf("migrated parent mismatch: ok=%v got=%+v", ok, gotParent)
	}
	gotChild, ok := mgr.GetMetadata(childPath)
	if !ok || gotChild.ParentWorktree != cleanAbsPath(parentPath) || gotChild.MergedChildTip != "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" {
		t.Fatalf("migrated child mismatch: ok=%v got=%+v", ok, gotChild)
	}
	hasKids, kids := mgr.hasChildrenInMeta(parentPath)
	if !hasKids || len(kids) != 1 || kids[0] != cleanAbsPath(childPath) {
		t.Fatalf("expected 1 migrated child, got hasKids=%v kids=%v", hasKids, kids)
	}

	// Legacy JSON file must be moved aside once migrated.
	if _, err := os.Stat(jsonPath); !os.IsNotExist(err) {
		t.Fatalf("expected legacy %s to be migrated/renamed, stat err=%v", metaFileName, err)
	}
	if _, err := os.Stat(jsonPath + worktreeMigratedSuffix); err != nil {
		t.Fatalf("expected backup %s to exist: %v", jsonPath+worktreeMigratedSuffix, err)
	}

	// Deleting child and restarting manager must persist only via SQLite without re-importing .migrated.
	if err := mgr.deleteMeta(childPath); err != nil {
		t.Fatalf("deleteMeta child: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	restarted := NewManager(baseDir)
	defer func() { _ = restarted.Close() }()
	if _, ok := restarted.GetMetadata(childPath); ok {
		t.Fatalf("expected deleted child to stay deleted across restart (must not re-import .migrated)")
	}
	if _, ok := restarted.GetMetadata(parentPath); !ok {
		t.Fatalf("expected parent to remain persisted in SQLite across restart")
	}
	reg, err := restarted.ensureRegistry(false)
	if err != nil || reg == nil {
		t.Fatalf("restarted ensureRegistry: %v", err)
	}
	if mode, err := reg.journalMode(ctx); err != nil || mode != "wal" {
		t.Fatalf("expected wal mode after restart, got mode=%q err=%v", mode, err)
	}
}

func TestWorktreeSQLiteRegistry_ConcurrentRaceO1Updates(t *testing.T) {
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), "wt")
	mgrA := NewManager(baseDir)
	mgrB := NewManager(baseDir)
	defer func() {
		_ = mgrA.Close()
		_ = mgrB.Close()
	}()

	parentPath := cleanAbsPath(filepath.Join(baseDir, "parent", "coord"))
	if err := mgrA.upsertMeta(Info{
		RepoRoot:     filepath.Join(baseDir, "repo"),
		CommonGitDir: filepath.Join(baseDir, "repo", ".git"),
		Path:         parentPath,
		URI:          "file://" + parentPath,
		Branch:       "nectere/parent/coord",
		BaseCommit:   "1111111111111111111111111111111111111111",
	}); err != nil {
		t.Fatalf("seed parent: %v", err)
	}

	const workers = 16
	const opsPerWorker = 15
	var wg sync.WaitGroup
	errs := make(chan error, workers*opsPerWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			mgr := mgrA
			if id%2 == 1 {
				mgr = mgrB
			}
			for iter := 0; iter < opsPerWorker; iter++ {
				p := cleanAbsPath(filepath.Join(baseDir, fmt.Sprintf("swm-%02d", id), fmt.Sprintf("w-%02d", iter)))
				info := Info{
					RepoRoot:       filepath.Join(baseDir, "repo"),
					CommonGitDir:   filepath.Join(baseDir, "repo", ".git"),
					Path:           p,
					URI:            "file://" + p,
					Branch:         fmt.Sprintf("nectere/swm-%02d/w-%02d", id, iter),
					BaseCommit:     "2222222222222222222222222222222222222222",
					ParentWorktree: parentPath,
					ParentBranch:   "nectere/parent/coord",
				}
				if err := mgr.upsertMeta(info); err != nil {
					errs <- fmt.Errorf("w%d iter%d upsert: %w", id, iter, err)
					return
				}
				// Update the same record (O(1) single-row update).
				info.MergedIntoBranch = "nectere/parent/coord"
				info.MergedCommit = fmt.Sprintf("%040x", id*100+iter+1)
				if err := mgr.upsertMeta(info); err != nil {
					errs <- fmt.Errorf("w%d iter%d update: %w", id, iter, err)
					return
				}
				got, ok := mgr.getMeta(p)
				if !ok || got.MergedCommit != info.MergedCommit {
					errs <- fmt.Errorf("w%d iter%d getMeta mismatch: ok=%v got=%+v", id, iter, ok, got)
					return
				}
				if hasKids, _ := mgr.hasChildrenInMeta(parentPath); !hasKids {
					errs <- fmt.Errorf("w%d iter%d expected active children under parent", id, iter)
					return
				}
				// Delete even-numbered iteration entries concurrently to test mixed CRUD under -race.
				if iter%2 == 0 {
					if err := mgr.deleteMeta(p); err != nil {
						errs <- fmt.Errorf("w%d iter%d delete: %w", id, iter, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Odd iterations (7 per worker = 112) + 1 parent = 113 remaining records.
	wantChildren := workers * (opsPerWorker / 2)
	hasKids, kids := mgrA.hasChildrenInMeta(parentPath)
	if !hasKids || len(kids) != wantChildren {
		t.Fatalf("expected %d remaining children, got hasKids=%v len=%d", wantChildren, hasKids, len(kids))
	}
	reg, err := mgrA.ensureRegistry(false)
	if err != nil || reg == nil {
		t.Fatalf("ensureRegistry: %v", err)
	}
	totalRows, err := reg.count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if totalRows != wantChildren+1 {
		t.Fatalf("expected %d total rows (parent + %d odd children), got %d", wantChildren+1, wantChildren, totalRows)
	}

	// Prove O(1) per-record updates under concurrency: total SQLite row changes across both
	// write connections must equal the exact number of single-row writes (1 seed + 2 upserts
	// per iter + 1 delete per even iter), with zero O(W) full-table rewrites.
	regB, err := mgrB.ensureRegistry(false)
	if err != nil || regB == nil {
		t.Fatalf("mgrB ensureRegistry: %v", err)
	}
	var changesA, changesB int64
	if err := reg.writeDB.QueryRowContext(ctx, "SELECT total_changes()").Scan(&changesA); err != nil {
		t.Fatalf("mgrA total_changes: %v", err)
	}
	if err := regB.writeDB.QueryRowContext(ctx, "SELECT total_changes()").Scan(&changesB); err != nil {
		t.Fatalf("mgrB total_changes: %v", err)
	}
	evenDeletesPerWorker := (opsPerWorker + 1) / 2
	wantChanges := int64(1 + workers*opsPerWorker*2 + workers*evenDeletesPerWorker)
	if gotChanges := changesA + changesB; gotChanges != wantChanges {
		t.Fatalf("expected exact O(1) single-row SQLite changes=%d across both handles, got %d (A=%d B=%d)",
			wantChanges, gotChanges, changesA, changesB)
	}
}
