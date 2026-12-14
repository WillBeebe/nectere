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

	"github.com/WillBeebe/nectere/internal/activeconv"
)

// Some hosts send reads and MCP calls with path arguments to PostToolUse.
func isSourceEdit(tool string) bool {
	switch strings.ToLower(strings.TrimSpace(tool)) {
	case "apply_patch", "patch", "edit", "write", "multiedit", "multi_edit", "strreplace", "afterfileedit",
		"edit_file", "write_file", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	}
	return isShellToolName(tool)
}

func fileLengthAdvisory(in hookInput, first string) string {
	rule := activeconv.FileLengthAdvice()
	if rule == "" || !isSourceEdit(in.ToolCall.Name) {
		return ""
	}

	// The hook runs in a fresh process for each edit. Keep only hashes of
	// recently flagged paths, and rearm when a file drops below the limit.
	var stateFile string
	var seen, findings []string
	if dirs := activeconv.ActiveConvsBaseDirs(); len(dirs) != 0 {
		stateFile = filepath.Join(dirs[0], "file_length", hookKeyHash(in.ConversationID)+".json")
		if raw, err := os.ReadFile(stateFile); err == nil {
			_ = json.Unmarshal(raw, &seen)
		}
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
		if index := slices.Index(seen, key); index >= 0 {
			if lines < activeconv.SourceLineLimit {
				seen = slices.Delete(seen, index, index+1)
				changed = true
			}
			continue
		}
		if lines < activeconv.SourceLineLimit || !grewSinceHEAD(ctx, ws, rel, lines) {
			continue
		}
		findings = append(findings, fmt.Sprintf("%q (%d lines)", rel, lines))
		seen = append(seen, key)
		changed = true
	}
	if changed && stateFile != "" {
		_ = writeHookStateAtomic(filepath.Dir(stateFile), stateFile, seen[max(0, len(seen)-128):])
	}
	if len(findings) == 0 {
		return ""
	}
	return "[Nectere] " + strings.Join(findings, ", ") + ". " + rule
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
