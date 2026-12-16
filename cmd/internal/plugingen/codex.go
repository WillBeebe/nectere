package plugingen

// CodexManifests keeps the native Codex loader and the Agent Plugins bundle
// on the same hook paths, MCP command and version for both generators.
func CodexManifests(meta RootPluginMeta) (map[string][]byte, error) {
	plugin, err := MarshalCanonicalJSON(buildCodexPluginManifest(meta))
	if err != nil {
		return nil, err
	}
	mcp, err := MarshalCanonicalJSON(buildCodexMCPConfig())
	if err != nil {
		return nil, err
	}
	hooks, err := MarshalCanonicalJSON(buildCodexHooksConfig())
	if err != nil {
		return nil, err
	}
	return map[string][]byte{
		"plugin.json":               plugin,
		".codex-plugin/plugin.json": plugin,
		".mcp.json":                 mcp,
		"hooks.json":                hooks,
	}, nil
}

type CodexPluginManifest struct {
	Name         string                        `json:"name"`
	DisplayName  string                        `json:"displayName"`
	Version      string                        `json:"version"`
	Category     string                        `json:"category"`
	Author       string                        `json:"author"`
	Homepage     string                        `json:"homepage"`
	Repository   string                        `json:"repository"`
	Description  string                        `json:"description"`
	Keywords     []string                      `json:"keywords"`
	Skills       string                        `json:"skills"`
	MCPServers   string                        `json:"mcpServers"`
	Hooks        string                        `json:"hooks"`
	Agents       string                        `json:"agents"`
	Instructions string                        `json:"instructions"`
	Extensions   map[string]openAIPluginExtend `json:"extensions"`
}

type openAIPluginExtend struct {
	Schema        string   `json:"schema"`
	Category      string   `json:"category"`
	Skills        string   `json:"skills"`
	MCPServers    string   `json:"mcpServers"`
	Hooks         string   `json:"hooks"`
	Agents        string   `json:"agents"`
	Instructions  string   `json:"instructions"`
	DefaultPrompt []string `json:"defaultPrompt"`
}

type CodexMCPConfig struct {
	MCPServers map[string]codexMCPServer `json:"mcpServers"`
}

type codexMCPServer struct {
	Cwd     string            `json:"cwd"`
	Type    string            `json:"type"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
}

type CodexHooksConfig struct {
	Hooks map[string][]codexHookMatcherGroup `json:"hooks"`
}

type codexHookMatcherGroup struct {
	Matcher string             `json:"matcher"`
	Hooks   []codexHookCommand `json:"hooks"`
}

type codexHookCommand struct {
	Type    string `json:"type"`
	Command string `json:"command"`
	Timeout int    `json:"timeout"`
}

func buildCodexPluginManifest(meta RootPluginMeta) CodexPluginManifest {
	desc := "Run coordinated multi-agent swarms and dynamic workflows in OpenAI Codex. Fan out parallel specialist agents on one shared codebase, share single-flight builds and tests, gate merges on independent reviewers, connect locally to sibling hosts, and inspect live graphs in your browser."
	prompts := []string{
		"/nectere — spin up a coordinated multi-agent swarm with parallel workers and independent review",
		"Inspect live Nectere swarm graphs, board updates, and verified handoffs",
	}
	return CodexPluginManifest{
		Name:         "codex-nectere",
		DisplayName:  "Nectere",
		Version:      meta.Version,
		Category:     "agents",
		Author:       meta.Author,
		Homepage:     meta.Homepage,
		Repository:   meta.Repository,
		Description:  desc,
		Keywords:     []string{"codex", "swarm", "multi-agent", "nexum", "dag", "accords", "verification", "orchestration", "mcp"},
		Skills:       "./skills/",
		MCPServers:   "./.mcp.json",
		Hooks:        "./hooks.json",
		Agents:       "./agents/",
		Instructions: "./AGENTS.md",
		Extensions: map[string]openAIPluginExtend{
			"com.openai": {
				Schema:        "agent-plugins/1.0.0",
				Category:      "Developer Tools",
				Skills:        "./skills/",
				MCPServers:    "./.mcp.json",
				Hooks:         "./hooks.json",
				Agents:        "./agents/",
				Instructions:  "./AGENTS.md",
				DefaultPrompt: prompts,
			},
		},
	}
}

func buildCodexMCPConfig() CodexMCPConfig {
	return CodexMCPConfig{
		MCPServers: map[string]codexMCPServer{
			"nectere": {
				Type: "stdio",
				// Codex resolves a relative MCP cwd against the installed bundle.
				// The command itself is literal, unlike a hook command.
				Cwd:     ".",
				Command: "./bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "codex",
				},
			},
		},
	}
}

func buildCodexHooksConfig() CodexHooksConfig {
	const command = `"${PLUGIN_ROOT}/bin/nectere-hook" --format=codex `
	return CodexHooksConfig{
		Hooks: map[string][]codexHookMatcherGroup{
			"SessionStart": {{
				Matcher: "",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "session-start",
					Timeout: 5,
				}},
			}},
			"UserPromptSubmit": {{
				Matcher: "",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "user-prompt-submit",
					Timeout: 5,
				}},
			}},
			"PreToolUse": {{
				Matcher: ".*nectere.*|nex_.*|call_mcp_tool",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "pre-tool-use",
					Timeout: 15,
				}},
			}},
			"PostToolUse": {{
				Matcher: "apply_patch|edit_file|write_file|write_to_file|replace_file_content|multi_replace_file_content|Edit|Write",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "post-tool-use",
					Timeout: 3,
				}},
			}},
			"Stop": {{
				Matcher: "",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "stop",
					Timeout: 5,
				}},
			}},
		},
	}
}
