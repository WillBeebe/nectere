package main

import (
	"fmt"
	"path/filepath"
)

// generateAgentPlugins renders the portable package. Binaries are added by
// the distribution build for the selected platform.
func generateAgentPlugins(repoRoot, version string, meta rootPluginMeta) (map[string][]byte, error) {
	files := make(map[string][]byte)
	manifest := map[string]any{
		"$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
		"name":    "nectere", "displayName": "Nectere", "version": version,
		"description": "Coordinate and review multi-agent swarms.",
		"author":      map[string]string{"name": meta.Author},
		"homepage":    meta.Homepage, "repository": meta.Repository,
	}
	mcp := map[string]any{
		"$schema": "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
		"mcpServers": map[string]any{"nectere": map[string]any{
			"type": "stdio", "command": "./bin/nectere-mcp", "args": []string{},
			"env": map[string]string{"NECTERE_AUTO_DAEMON": "1", "NECTERE_HOST": "agent-plugins",
				"NECTERE_DATA_DIR": "${PLUGIN_DATA}"},
		}},
	}
	hooks := make(map[string][]map[string]any)
	for _, event := range []struct{ name, arg string }{
		{"SessionStart", "session-start"}, {"UserPromptSubmit", "user-prompt-submit"},
		{"PreToolUse", "pre-tool-use"}, {"PostToolUse", "post-tool-use"}, {"Stop", "stop"},
	} {
		hooks[event.name] = []map[string]any{{"command": "./bin/nectere-hook",
			"args": []string{"--format=agent-plugins", event.arg}}}
	}
	config := map[string]any{"$schema": "https://agent-plugins.org/schemas/1.1.0/hooks.schema.json", "hooks": hooks}
	for name, value := range map[string]any{"plugin.json": manifest, "mcp.json": mcp, "hooks.json": config} {
		raw, err := marshalCanonicalJSON(value)
		if err != nil {
			return nil, fmt.Errorf("render %s: %w", name, err)
		}
		files[name] = raw
	}
	if err := addTreeFiles(files, filepath.Join(repoRoot, "skills"), "skills"); err != nil {
		return nil, fmt.Errorf("collect skills: %w", err)
	}
	return files, nil
}
