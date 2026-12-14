package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileLengthAdvisoryAcrossHosts(t *testing.T) {
	setupClaudeOpenCodeHookEnv(t)
	ws := t.TempDir() // No repository, workspace marker or sidecar.
	large := filepath.Join(ws, "large.go")
	hookReq(t, os.WriteFile(large, []byte("package p\n"+strings.Repeat("// line\n", 1499)), 0o600) == nil, "write large.go")
	hookReq(t, os.WriteFile(filepath.Join(ws, "small.go"), []byte("package p\n"), 0o600) == nil, "write small.go")

	for _, tc := range []struct {
		format, event, payload string
	}{
		{hookFormatCodex, "post-tool-use", fmt.Sprintf(`{"session_id":"solo-codex","cwd":%q,"tool_name":"apply_patch","tool_input":"*** Begin Patch\n*** Update File: small.go\n@@\n+x\n*** Update File: large.go\n@@\n+y\n*** End Patch","tool_response":"patched"}`, ws)},
		{hookFormatClaude, "PostToolUse", fmt.Sprintf(`{"session_id":"solo-claude","cwd":%q,"tool_name":"Edit","tool_input":{"file_path":"large.go"},"tool_response":"patched"}`, ws)},
		{hookFormatOpenCode, "post-tool-use", fmt.Sprintf(`{"session_id":"solo-opencode","cwd":%q,"tool_name":"edit","tool_input":{"filePath":"large.go"},"tool_output":"patched"}`, ws)},
		{hookFormatAntigravity, "post-tool-use", fmt.Sprintf(`{"conversationId":"solo-agy","workspacePaths":[%q],"toolCall":{"name":"edit_file","args":{"Path":%q}},"result":"patched"}`, ws, large)},
		{hookFormatCursor, "afterFileEdit", fmt.Sprintf(`{"conversation_id":"solo-cursor","workspace_roots":[%q],"file_path":%q,"tool_use_id":"edit-1"}`, ws, large)},
	} {
		t.Run(tc.format, func(t *testing.T) {
			out, code := handleHookWithFormatAndExit(tc.format, tc.event, []byte(tc.payload))
			hookReq(t, code == 0 && out["decision"] == nil, "unexpected decision: %v, exit %d", out, code)
			var text string
			switch tc.format {
			case hookFormatCodex, hookFormatClaude:
				hso, _ := out["hookSpecificOutput"].(map[string]any)
				hookReq(t, len(out) == 1 && len(hso) == 2 && hso["hookEventName"] == "PostToolUse", "expected only context: %v", out)
				text, _ = hso["additionalContext"].(string)
			case hookFormatOpenCode:
				hookReq(t, len(out) == 1, "expected only context: %v", out)
				text, _ = out["additionalContext"].(string)
			case hookFormatAntigravity:
				text, _ = out["overwriteResult"].(string)
				hookReq(t, strings.HasPrefix(text, "patched\n\n"), "lost original result: %v", out)
			case hookFormatCursor:
				hookReq(t, len(out) == 0, "afterFileEdit should only queue the advisory: %v", out)
				next := []byte(fmt.Sprintf(`{"conversation_id":"solo-cursor","workspace_roots":[%q],"tool_name":"Read"}`, ws))
				out, code = handleHookWithFormatAndExit(tc.format, "preToolUse", next)
				hookReq(t, code == 0 && out["permission"] == "allow", "unexpected preToolUse: %v, exit %d", out, code)
				text, _ = out["additional_context"].(string)
				hookReq(t, len(drainCursorAdvisories("solo-cursor")) == 0, "advisory not drained")
			}
			hookReq(t, strings.Contains(text, "1500") && strings.Contains(text, "large.go"), "missing file length advisory: %q", text)
		})
	}
}
