package main

import (
	"fmt"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
)

// generateAgentPlugins renders the portable package. Binaries are added by
// the distribution build for the selected platform.
func generateAgentPlugins(repoRoot, version string, meta rootPluginMeta, agents []canonicalAgent) (map[string][]byte, error) {
	files := make(map[string][]byte)
	author := plugingen.ParseAuthor(meta.Author)
	manifest := map[string]any{
		"$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
		"name":    "nectere", "displayName": "Nectere", "version": version,
		"description": "Coordinate and review multi-agent swarms.",
		"author":      map[string]string{"name": author.Name},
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
	for _, a := range agents {
		if a.IsExecutable {
			files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.json"))] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.md"))] = normalizeTrailingNewline(a.RawAgentMD)
	}
	return files, nil
}
