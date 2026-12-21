package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	sourceLineSoftWarnLimit = 1200
	fileLengthStateMaxAge   = 7 * 24 * time.Hour
	fileLengthTmpMaxAge     = time.Hour
)

// Some hosts send reads and MCP calls with path arguments to PostToolUse.
func isSourceEdit(tool string) bool {
	switch strings.ToLower(strings.TrimSpace(tool)) {
	case "apply_patch", "patch", "edit", "write", "multiedit", "multi_edit", "strreplace", "afterfileedit",
		"edit_file", "write_file", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	}
	return false
}

func isReadOnlyRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "verifier", "planner", "healer", "broker", "accord_compiler", "read_only", "readonly":
		return true
	}
	return false
}

func isReadOnlyMember(in hookInput) bool {
	if in.ReadOnly || strings.TrimSpace(os.Getenv("NECTERE_READ_ONLY")) == "1" {
		return true
	}
	meta, ok := lookupActiveConv(in.ConversationID)
	if !ok {
		return false
	}
	hasActiveSwarm := false
	allActiveReadOnly := true
	for _, sw := range meta.Swarms {
		if !activeconv.IsActiveMemberStatus(sw.Status) {
			continue
		}
		hasActiveSwarm = true
		if !isReadOnlyRole(sw.Role) {
			allActiveReadOnly = false
		}
	}
	if hasActiveSwarm {
		return allActiveReadOnly
	}
	return isReadOnlyRole(meta.Role)
}

func pruneStaleFileLengthFiles(dir, keepName string, now time.Time) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == keepName {
			continue
		}
		var maxAge time.Duration
		switch {
		case strings.HasSuffix(name, ".json"):
			maxAge = fileLengthStateMaxAge
		case strings.Contains(name, ".tmp-"):
			maxAge = fileLengthTmpMaxAge
		default:
			continue
		}
		full := filepath.Join(dir, name)
		info, err := os.Lstat(full)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if now.Sub(info.ModTime()) > maxAge {
			_ = os.Remove(full)
		}
	}
}

func fileLengthAdvisory(in hookInput, first string) string {
	rule := activeconv.FileLengthAdvice()
	if rule == "" || !isSourceEdit(in.ToolCall.Name) || isReadOnlyMember(in) {
		return ""
	}

	// The hook runs in a fresh process for each edit. Keep only hashes of
	// recently flagged paths, and rearm when a file drops below the limit.
	var stateFile string
	var seen, findings, softFindings []string
	now := time.Now()
	if dirs := activeconv.ActiveConvsBaseDirs(); len(dirs) != 0 {
		stateDir := filepath.Join(dirs[0], "file_length")
		keepName := hookKeyHash(in.ConversationID) + ".json"
		stateFile = filepath.Join(stateDir, keepName)
		if raw, err := os.ReadFile(stateFile); err == nil {
			_ = json.Unmarshal(raw, &seen)
		}
		pruneStaleFileLengthFiles(stateDir, keepName, now)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	changed := false
	for _, path := range append([]string{first}, in.additionalEdits...) {
		ws := matchWorkspaceKey(path, in.WorkspacePaths)
		if ws == "" || ctx.Err() != nil {
			continue
		}
		absolute := activeconv.NormalizeWorkspaceKey(path)
		rel, err := filepath.Rel(ws, absolute)
		if err != nil {
			continue
		}
		lines, ok := activeconv.SourceLines(ws, rel)
		if !ok {
			continue
		}
		key := hookKeyHash(absolute)
		softKey := key + ":1200"
		hasHard := slices.Index(seen, key)
		hasSoft := slices.Index(seen, softKey)
		if lines < sourceLineSoftWarnLimit {
			if hasHard >= 0 {
				seen = slices.Delete(seen, hasHard, hasHard+1)
				changed = true
				hasSoft = slices.Index(seen, softKey)
			}
			if hasSoft >= 0 {
				seen = slices.Delete(seen, hasSoft, hasSoft+1)
				changed = true
			}
			continue
		}
		if lines < activeconv.SourceLineLimit {
			if hasHard >= 0 {
				seen = slices.Delete(seen, hasHard, hasHard+1)
				if slices.Index(seen, softKey) < 0 {
					seen = append(seen, softKey)
				}
				changed = true
				continue
			}
			if hasSoft >= 0 || !grewSinceHEAD(ctx, ws, rel, lines) {
				continue
			}
			softFindings = append(softFindings, fmt.Sprintf("%q (%d lines)", rel, lines))
			seen = append(seen, softKey)
			changed = true
			continue
		}
		if hasHard >= 0 {
			continue
		}
		if !grewSinceHEAD(ctx, ws, rel, lines) {
			continue
		}
		findings = append(findings, fmt.Sprintf("%q (%d lines)", rel, lines))
		seen = append(seen, key)
		if hasSoft < 0 {
			seen = append(seen, softKey)
		}
		changed = true
	}
	if changed && stateFile != "" {
		if len(seen) == 0 {
			_ = os.Remove(stateFile)
		} else {
			_ = writeHookStateAtomic(filepath.Dir(stateFile), stateFile, seen[max(0, len(seen)-128):])
		}
	}
	var parts []string
	if len(findings) > 0 {
		parts = append(parts, "[Nectere] "+strings.Join(findings, ", ")+". "+rule)
	}
	if len(softFindings) > 0 {
		parts = append(parts, fmt.Sprintf("[Nectere] Soft limit warning (%d+ lines): %s. Consider splitting before reaching %d lines.", sourceLineSoftWarnLimit, strings.Join(softFindings, ", "), activeconv.SourceLineLimit))
	}
	return strings.Join(parts, " ")
}

// Only consult the local blob for a large, unreported file. Missing Git,
// untracked files and unborn branches use the first observed edit instead.
func grewSinceHEAD(ctx context.Context, workspace, rel string, lines int) bool {
	if ctx.Err() != nil {
		return false
	}
	// Avoid spawning Git at all when the project has no working tree.
	for dir := workspace; ; dir = filepath.Dir(dir) {
		if _, err := os.Lstat(filepath.Join(dir, ".git")); err == nil {
			break
		}
		if filepath.Dir(dir) == dir {
			return true
		}
	}
	cmd := exec.CommandContext(ctx, "git", "cat-file", "blob", "HEAD:./"+filepath.ToSlash(rel))
	cmd.Dir = workspace
	// Keep partial clones offline even with Git versions that do not
	// recognize the no-lazy-fetch option.
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), []string{
		"GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=", "GIT_TERMINAL_PROMPT=0",
	})
	stdout, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return ctx.Err() == nil
	}
	data, err := io.ReadAll(io.LimitReader(stdout, activeconv.MaxSourceBytes+1))
	_ = stdout.Close()
	waitErr := cmd.Wait()
	if ctx.Err() != nil || err != nil || len(data) > activeconv.MaxSourceBytes {
		return false
	}
	return waitErr != nil || lines > activeconv.PhysicalLines(data)
}
