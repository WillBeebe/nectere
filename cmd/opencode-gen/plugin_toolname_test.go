package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func readGeneratedPluginSource(t *testing.T) string {
	t.Helper()
	return string(mustReadFile(t, filepath.Join(testRepoRoot(t), "opencode", "plugins", "nectere.ts")))
}

// TestIsNectereToolName_CodeModeDottedNames is a regression test for the
// bug that stranded swarm swm-20261214-031656-85cdbb24.
//
// OpenCode Code Mode exposes MCP tools under a dotted namespace. The plugin's
// PreToolUse matcher (isNectereToolName) did not recognise the dotted form,
// so the hook never stamped caller identity, and every mutating nex_* call
// failed closed with "unverified caller identity". Workers could read the
// board but could never report work.
//
// The matcher lives in generated TypeScript (plugin.go), so this test
// asserts on the generated source text.
func TestIsNectereToolName_CodeModeDottedNames(t *testing.T) {
	src := readGeneratedPluginSource(t)

	start := strings.Index(src, "function isNectereToolName(")
	if start < 0 {
		t.Fatal("isNectereToolName not found in generated plugin source")
	}
	end := strings.Index(src[start:], "\n}\n")
	if end < 0 {
		t.Fatal("isNectereToolName body not found in generated plugin source")
	}
	body := src[start : start+end]

	for _, want := range []string{
		`n.startsWith("nectere.nex_")`,
		`n.includes(".nectere.nex_")`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("isNectereToolName body missing %q; Code Mode tool names will not be stamped:\n%s", want, body)
		}
	}
}
