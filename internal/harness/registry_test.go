package harness

import "testing"

func TestResolveHost_ActiveLaunchMarkersBeatAmbientConfig(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "codex_home_plus_claudecode",
			env: map[string]string{
				"CODEX_HOME": "/tmp/codex",
				"CLAUDECODE": "1",
			},
			want: HostClaude,
		},
		{
			name: "cursor_api_key_plus_claudecode",
			env: map[string]string{
				"CURSOR_API_KEY": "sk-cursor-ambient",
				"CLAUDECODE":     "1",
			},
			want: HostClaude,
		},
		{
			name: "cursor_config_dir_plus_claude_entrypoint",
			env: map[string]string{
				"CURSOR_CONFIG_DIR":      "/tmp/cursor-cfg",
				"CLAUDE_CODE_ENTRYPOINT": "cli",
			},
			want: HostClaude,
		},
		{
			name: "term_program_cursor_plus_claude_session",
			env: map[string]string{
				"TERM_PROGRAM":           "cursor",
				"CLAUDE_CODE_SESSION_ID": "sess-1",
			},
			want: HostClaude,
		},
		{
			name: "nectere_runtime_file_plus_claude_plugin_root",
			env: map[string]string{
				"NECTERE_RUNTIME_FILE": "/tmp/runtime.json",
				"CLAUDE_PLUGIN_ROOT":   "/tmp/claude-plugin",
			},
			want: HostClaude,
		},
		{
			name: "codex_home_plus_cursor_agent",
			env: map[string]string{
				"CODEX_HOME":   "/tmp/codex",
				"CURSOR_AGENT": "1",
			},
			want: HostCursor,
		},
		{
			name: "claude_config_dir_plus_codex_thread",
			env: map[string]string{
				"CLAUDE_CONFIG_DIR": "/tmp/claude-cfg",
				"CODEX_THREAD_ID":   "thr-1",
			},
			want: HostCodex,
		},
		{
			name: "codex_home_plus_opencode_client",
			env: map[string]string{
				"CODEX_HOME":      "/tmp/codex",
				"OPENCODE_CLIENT": "cli",
			},
			want: HostOpenCode,
		},
		{
			name: "ambient_codex_home_beats_ambient_cursor_and_claude",
			env: map[string]string{
				"CODEX_HOME":        "/tmp/codex",
				"CURSOR_API_KEY":    "sk-cursor",
				"CLAUDE_CONFIG_DIR": "/tmp/claude-cfg",
			},
			want: HostCodex,
		},
		{
			name: "ambient_vertex_maas_still_resolves_when_no_other_marker",
			env: map[string]string{
				"VERTEX_MAAS_ENDPOINT": "https://vertex.example.invalid",
			},
			want: HostVertexMaaS,
		},
		{
			name: "active_claude_beats_vertex_maas_endpoint",
			env: map[string]string{
				"VERTEX_MAAS_ENDPOINT": "https://vertex.example.invalid",
				"CLAUDECODE":           "1",
			},
			want: HostClaude,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lookup := func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			}
			if got := resolveHostWithLookup(HostAuto, lookup); got != tc.want {
				t.Fatalf("resolveHostWithLookup(auto, %v) = %q, want %q", tc.env, got, tc.want)
			}
		})
	}
}
