package main

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const hygieneShardMaxAge = 3 * time.Hour

// sessionAdvisories joins every SessionStart advisory (worktree cleanup and
// host hygiene) so each host adapter calls one helper instead of naming
// rules. It reads small shard files only and starts no subprocess.
func sessionAdvisories(in hookInput, host string) string {
	now := time.Now()
	for _, base := range activeconv.ActiveConvsBaseDirs() {
		pruneStaleFileLengthFiles(filepath.Join(base, "file_length"), "", now)
	}
	var parts []string
	for _, adv := range []string{worktreeCleanupSessionAdvisory(in, host), hygieneSessionAdvisory(in, host)} {
		if adv = strings.TrimSpace(adv); adv != "" {
			parts = append(parts, adv)
		}
	}
	return strings.Join(parts, " ")
}

// hygieneSessionAdvisory shows the host hygiene line at most once per
// conversation per material change of the host shard.
func hygieneSessionAdvisory(in hookInput, host string) string {
	if activeconv.IsSyntheticConvID(in.ConversationID) {
		return ""
	}
	dirs := activeconv.ActiveConvsBaseDirs()
	if len(dirs) == 0 {
		return ""
	}
	var shard activeconv.HostHygieneShard
	found := false
	for _, base := range dirs {
		if s, ok, err := activeconv.ReadHostHygieneShard(base); err == nil && ok {
			shard, found = s, true
			break
		}
	}
	if !found || shard.UpdatedAt.IsZero() || time.Since(shard.UpdatedAt) > hygieneShardMaxAge {
		return ""
	}
	adv := activeconv.HygieneAdvice(shard, workspaceHasGo(in.WorkspacePaths))
	if adv == "" {
		return ""
	}
	seenDir := activeconv.HygieneDir(dirs[0])
	seenPath := filepath.Join(seenDir, "seen_"+hookKeyHash(in.ConversationID)+".json")
	seen := readWorktreeSeenMap(seenPath)
	fp := shard.Fingerprint
	if fp == "" {
		fp = shard.ComputeFingerprint()
	}
	if seen["host"] == fp {
		return ""
	}
	seen["host"] = fp
	_ = writeHookStateAtomic(seenDir, seenPath, seen)
	_ = activeconv.AppendShadowEvent(dirs[0], "hygiene_session", in.ConversationID, activeconv.ShadowEvent{
		Rule: "hygiene_session", Surface: "session_start", Mode: activeconv.AdvisoryWarn, Emitted: true, Host: host,
	})
	return "[Nectere] " + adv
}

func workspaceHasGo(paths []string) bool {
	for _, ws := range paths {
		for _, f := range []string{"go.mod", "go.work"} {
			if fi, err := os.Stat(filepath.Join(ws, f)); err == nil && fi.Mode().IsRegular() {
				return true
			}
		}
	}
	return false
}
