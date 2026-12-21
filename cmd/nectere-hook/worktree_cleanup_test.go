package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func makeFakeGitRepo(t *testing.T, name string) (repoDir, commonDir string) {
	t.Helper()
	repoDir = filepath.Join(t.TempDir(), name)
	commonDir = filepath.Join(repoDir, ".git")
	hookReq(t, os.MkdirAll(commonDir, 0o700) == nil, "mkdir fake .git")
	return repoDir, commonDir
}

func readShadowLines(t *testing.T, baseDir string) []activeconv.ShadowEvent {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(baseDir, activeconv.AdvisoryShadowDirName, "worktree_cleanup.jsonl"))
	if os.IsNotExist(err) {
		return nil
	}
	hookReq(t, err == nil, "read shadow log: %v", err)
	var out []activeconv.ShadowEvent
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var ev activeconv.ShadowEvent
		hookReq(t, json.Unmarshal(line, &ev) == nil, "unmarshal shadow line: %s", line)
		out = append(out, ev)
	}
	return out
}

func TestWorktreeCleanupAdvisory_ModesDedupRearmAndStale(t *testing.T) {
	baseDir, _ := setupClaudeOpenCodeHookEnv(t)
	repoDir, commonDir := makeFakeGitRepo(t, "demo-app")
	now := time.Now().UTC()
	hookReq(t, activeconv.WriteWorktreeHygieneShard(baseDir, activeconv.WorktreeHygieneShard{
		CommonGitDir: commonDir,
		RepoName:     "demo-app",
		UpdatedAt:    now,
		Fingerprint:  "fp-1",
		ManagedClean: 2,
		Dirty:        1,
	}) == nil, "write shard")

	in := hookInput{ConversationID: "conv-wt-1", WorkspacePaths: []string{repoDir}}

	// 1. Off mode returns "" and writes neither shadow log nor seen file.
	t.Setenv(activeconv.EnvAdvWorktree, "off")
	hookReq(t, worktreeCleanupSessionAdvisory(in, hookFormatCodex) == "", "off must be empty")
	hookReq(t, len(readShadowLines(t, baseDir)) == 0, "off must not write shadow event")

	// 2. Explicit shadow mode returns "", records 1 shadow event (emitted=false), and deduplicates.
	t.Setenv(activeconv.EnvAdvWorktree, "shadow")
	hookReq(t, worktreeCleanupSessionAdvisory(in, hookFormatCodex) == "", "shadow must return empty")
	hookReq(t, worktreeCleanupSessionAdvisory(in, hookFormatCodex) == "", "shadow repeat must return empty")
	evs := readShadowLines(t, baseDir)
	hookReq(t, len(evs) == 1 && !evs[0].Emitted && evs[0].Mode == activeconv.AdvisoryShadow && evs[0].Host == hookFormatCodex,
		"expected 1 shadow event, got %+v", evs)

	// 2b. Default (unset) mode is auto and emits the advisory once, then deduplicates.
	t.Setenv(activeconv.EnvAdvWorktree, "")
	inDef := hookInput{ConversationID: "conv-wt-default", WorkspacePaths: []string{repoDir}}
	advDef := worktreeCleanupSessionAdvisory(inDef, hookFormatCodex)
	hookReq(t, strings.HasPrefix(advDef, "[Nectere] ") && strings.Contains(advDef, "demo-app"),
		"default auto mode should emit advisory, got %q", advDef)
	hookReq(t, worktreeCleanupSessionAdvisory(inDef, hookFormatCodex) == "", "expected dedup on default repeat")

	// 3. Advisory mode emits for a fresh conversation, then deduplicates.
	t.Setenv(activeconv.EnvAdvWorktree, "advisory")
	inAdv := hookInput{ConversationID: "conv-wt-2", WorkspacePaths: []string{repoDir}}
	adv := worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude)
	hookReq(t, strings.HasPrefix(adv, "[Nectere] ") && strings.Contains(adv, "demo-app") && strings.Contains(adv, "2 managed clean") && strings.Contains(adv, "1 dirty"),
		"unexpected advisory: %q", adv)
	hookReq(t, worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude) == "", "expected dedup on repeat")

	// 4. Fingerprint change emits again.
	hookReq(t, activeconv.WriteWorktreeHygieneShard(baseDir, activeconv.WorktreeHygieneShard{
		CommonGitDir: commonDir,
		RepoName:     "demo-app",
		UpdatedAt:    now,
		Fingerprint:  "fp-2",
		ManagedClean: 3,
	}) == nil, "update shard")
	adv2 := worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude)
	hookReq(t, strings.Contains(adv2, "3 managed clean"), "expected re-emit on fingerprint change, got %q", adv2)

	// 5. Shard removal rearms so returning to fp-2 emits again.
	hookReq(t, activeconv.RemoveWorktreeHygieneShard(baseDir, commonDir) == nil, "remove shard")
	hookReq(t, worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude) == "", "missing shard must be empty")
	hookReq(t, activeconv.WriteWorktreeHygieneShard(baseDir, activeconv.WorktreeHygieneShard{
		CommonGitDir: commonDir,
		RepoName:     "demo-app",
		UpdatedAt:    now,
		Fingerprint:  "fp-2",
		ManagedClean: 3,
	}) == nil, "restore shard")
	hookReq(t, worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude) != "", "expected re-emit after rearm")

	// 6. Stale shard (>24h) is ignored and rearms.
	hookReq(t, activeconv.WriteWorktreeHygieneShard(baseDir, activeconv.WorktreeHygieneShard{
		CommonGitDir: commonDir,
		RepoName:     "demo-app",
		UpdatedAt:    now.Add(-25 * time.Hour),
		Fingerprint:  "fp-stale",
		ManagedClean: 1,
	}) == nil, "write stale shard")
	hookReq(t, worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude) == "", "stale shard must be ignored")
	hookReq(t, activeconv.WriteWorktreeHygieneShard(baseDir, activeconv.WorktreeHygieneShard{
		CommonGitDir: commonDir,
		RepoName:     "demo-app",
		UpdatedAt:    now,
		Fingerprint:  "fp-2",
		ManagedClean: 3,
	}) == nil, "restore fresh shard after stale")
	hookReq(t, worktreeCleanupSessionAdvisory(inAdv, hookFormatClaude) != "", "expected re-emit after stale rearm")

	// 7. Synthetic conv IDs are ignored.
	hookReq(t, worktreeCleanupSessionAdvisory(hookInput{ConversationID: "exec:swm:w1", WorkspacePaths: []string{repoDir}}, hookFormatCodex) == "",
		"synthetic conv must be ignored")
}

func TestWorktreeCleanupSessionStart_AllFiveHostsShadowAndAdvisory(t *testing.T) {
	baseDir, _ := setupClaudeOpenCodeHookEnv(t)
	repoDir, commonDir := makeFakeGitRepo(t, "five-host-repo")
	hookReq(t, activeconv.WriteWorktreeHygieneShard(baseDir, activeconv.WorktreeHygieneShard{
		CommonGitDir:   commonDir,
		RepoName:       "five-host-repo",
		UpdatedAt:      time.Now().UTC(),
		Fingerprint:    "fp-hosts",
		UnmanagedClean: 1,
	}) == nil, "write shard")

	hosts := []struct {
		format, event string
		payload       func(convID string) string
		extract       func(t *testing.T, out map[string]any) string
	}{
		{
			format: hookFormatAntigravity, event: "session-start",
			payload: func(id string) string { return fmt.Sprintf(`{"conversationId":%q,"workspacePaths":[%q]}`, id, repoDir) },
			extract: func(t *testing.T, out map[string]any) string { return extractHookAdditionalContext(out) },
		},
		{
			format: hookFormatCodex, event: "session-start",
			payload: func(id string) string {
				return fmt.Sprintf(`{"session_id":%q,"cwd":%q,"hook_event_name":"SessionStart"}`, id, repoDir)
			},
			extract: func(t *testing.T, out map[string]any) string {
				hso, _ := out["hookSpecificOutput"].(map[string]any)
				hookReq(t, hso["hookEventName"] == "SessionStart", "codex hso=%v", out)
				s, _ := hso["additionalContext"].(string)
				return s
			},
		},
		{
			format: hookFormatClaude, event: "SessionStart",
			payload: func(id string) string {
				return fmt.Sprintf(`{"session_id":%q,"cwd":%q,"hook_event_name":"SessionStart"}`, id, repoDir)
			},
			extract: func(t *testing.T, out map[string]any) string {
				hso, _ := out["hookSpecificOutput"].(map[string]any)
				hookReq(t, hso["hookEventName"] == "SessionStart", "claude hso=%v", out)
				s, _ := hso["additionalContext"].(string)
				return s
			},
		},
		{
			format: hookFormatCursor, event: "sessionStart",
			payload: func(id string) string {
				return fmt.Sprintf(`{"conversation_id":%q,"workspace_roots":[%q]}`, id, repoDir)
			},
			extract: func(t *testing.T, out map[string]any) string {
				s, _ := out["additional_context"].(string)
				return s
			},
		},
		{
			format: hookFormatOpenCode, event: "session-start",
			payload: func(id string) string {
				return fmt.Sprintf(`{"session_id":%q,"cwd":%q}`, id, repoDir)
			},
			extract: func(t *testing.T, out map[string]any) string {
				s, _ := out["additionalContext"].(string)
				return s
			},
		},
	}

	for _, h := range hosts {
		t.Run(h.format, func(t *testing.T) {
			t.Setenv(activeconv.EnvAdvWorktree, "shadow")
			outShadow, codeShadow := handleHookWithFormatAndExit(h.format, h.event, []byte(h.payload("shadow-"+h.format)))
			hookReq(t, codeShadow == 0 && len(outShadow) == 0, "shadow expected {}, got %v (code %d)", outShadow, codeShadow)

			t.Setenv(activeconv.EnvAdvWorktree, "")
			outAdv, codeAdv := handleHookWithFormatAndExit(h.format, h.event, []byte(h.payload("adv-"+h.format)))
			hookReq(t, codeAdv == 0, "default auto exit code=%d", codeAdv)
			text := h.extract(t, outAdv)
			hookReq(t, strings.HasPrefix(text, "[Nectere] ") && strings.Contains(text, "five-host-repo") && strings.Contains(text, "1 unmanaged clean"),
				"unexpected advisory text: %q (out=%v)", text, outAdv)
		})
	}
}
