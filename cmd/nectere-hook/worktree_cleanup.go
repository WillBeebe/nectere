package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	worktreeCleanupRule   = "worktree_cleanup"
	worktreeShardMaxAge   = 24 * time.Hour
	worktreeMaxSeenRepos  = 128
	worktreeMaxAdviceLine = 2
)

func readWorktreeSeenMap(path string) map[string]string {
	out := make(map[string]string)
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return out
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		return out
	}
	raw, err := io.ReadAll(io.LimitReader(f, 256<<10))
	if err != nil {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	if out == nil {
		return make(map[string]string)
	}
	return out
}

func capWorktreeSeenMap(seen map[string]string, keep map[string]struct{}) {
	if len(seen) <= worktreeMaxSeenRepos {
		return
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if len(seen) <= worktreeMaxSeenRepos {
			return
		}
		if _, protected := keep[k]; protected {
			continue
		}
		delete(seen, k)
	}
	for _, k := range keys {
		if len(seen) <= worktreeMaxSeenRepos {
			return
		}
		delete(seen, k)
	}
}

func shardNonZeroCounts(s activeconv.WorktreeHygieneShard) map[string]int {
	counts := make(map[string]int)
	for _, b := range []struct {
		k string
		v int
	}{
		{"managed_clean", s.ManagedClean},
		{"unmanaged_clean", s.UnmanagedClean},
		{"prunable_meta", s.PrunableMeta},
		{"dirty", s.Dirty},
		{"unmerged", s.Unmerged},
		{"stale_meta", s.StaleMeta},
		{"empty_dirs", s.EmptyDirs},
	} {
		if b.v > 0 {
			counts[b.k] = b.v
		}
	}
	if len(counts) == 0 {
		return nil
	}
	return counts
}

func worktreeCleanupSessionAdvisory(in hookInput, host string) string {
	if activeconv.IsSyntheticConvID(in.ConversationID) {
		return ""
	}
	mode := activeconv.ParseAdvisoryMode(activeconv.EnvAdvWorktree, activeconv.DefaultWorktreeCleanupMode)
	if mode == activeconv.AdvisoryOff {
		return ""
	}
	dirs := activeconv.ActiveConvsBaseDirs()
	if len(dirs) == 0 {
		return ""
	}

	var commonDirs []string
	for _, ws := range in.WorkspacePaths {
		cd := activeconv.ResolveCommonGitDir(ws)
		if cd != "" && !slices.Contains(commonDirs, cd) {
			commonDirs = append(commonDirs, cd)
		}
	}
	if len(commonDirs) == 0 {
		return ""
	}

	seenDir := filepath.Join(dirs[0], activeconv.WorktreeHygieneDirName)
	seenPath := filepath.Join(seenDir, "seen_"+hookKeyHash(in.ConversationID)+".json")
	seen := readWorktreeSeenMap(seenPath)
	seenChanged := false
	freshKeys := make(map[string]struct{}, len(commonDirs))
	var lines []string
	now := time.Now()

	for _, cd := range commonDirs {
		t0 := time.Now()
		repoHash := hookKeyHash(cd)
		var shard activeconv.WorktreeHygieneShard
		found := false
		for _, baseDir := range dirs {
			s, ok, err := activeconv.ReadWorktreeHygieneShard(baseDir, cd)
			if err == nil && ok {
				shard, found = s, true
				break
			}
		}
		if !found || shard.UpdatedAt.IsZero() || now.Sub(shard.UpdatedAt) > worktreeShardMaxAge || shard.ActionableTotal() == 0 {
			if _, existed := seen[repoHash]; existed {
				delete(seen, repoHash)
				seenChanged = true
			}
			continue
		}
		if prev, ok := seen[repoHash]; ok && prev == shard.Fingerprint {
			continue
		}
		seen[repoHash] = shard.Fingerprint
		freshKeys[repoHash] = struct{}{}
		seenChanged = true

		_ = activeconv.AppendShadowEvent(dirs[0], worktreeCleanupRule, in.ConversationID, activeconv.ShadowEvent{
			Rule:      worktreeCleanupRule,
			Surface:   "session_start",
			Mode:      mode,
			Emitted:   mode.EmitsAdvisory(),
			RepoHash:  repoHash,
			RepoName:  shard.RepoName,
			Host:      host,
			Counts:    shardNonZeroCounts(shard),
			ElapsedUS: time.Since(t0).Microseconds(),
		})

		if mode.EmitsAdvisory() && len(lines) < worktreeMaxAdviceLine {
			if adv := activeconv.WorktreeCleanupAdvice(shard); adv != "" {
				lines = append(lines, adv)
			}
		}
	}

	if seenChanged {
		capWorktreeSeenMap(seen, freshKeys)
		_ = writeHookStateAtomic(seenDir, seenPath, seen)
	}
	if !mode.EmitsAdvisory() || len(lines) == 0 {
		return ""
	}
	return "[Nectere] " + strings.Join(lines, " ")
}

func appendSessionStartSystemMessage(resp map[string]any, adv string) map[string]any {
	if resp == nil {
		resp = map[string]any{}
	}
	step := map[string]any{"systemMessage": map[string]any{"systemMessage": adv}}
	if existing, ok := resp["injectSteps"].([]any); ok {
		resp["injectSteps"] = append(slices.Clone(existing), step)
	} else {
		resp["injectSteps"] = []any{step}
	}
	return resp
}

func joinContextText(base, extra string) string {
	if strings.TrimSpace(base) == "" {
		return strings.TrimSpace(extra)
	}
	if strings.TrimSpace(extra) == "" {
		return base
	}
	return strings.TrimRight(base, "\r\n") + "\n\n" + strings.TrimSpace(extra)
}
