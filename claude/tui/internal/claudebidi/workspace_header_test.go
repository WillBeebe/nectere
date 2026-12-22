package claudebidi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestPrepareTUIConfigDirWorkspaceHeader(t *testing.T) {
	cases := []struct {
		name string
		dir  string
		want string
	}{
		{"absolute", "/mnt/c/Users/me/my project/", "/mnt/c/Users/me/my project"},
		{"printable_ascii_bounds", "/tmp/ !~", "/tmp/ !~"},
		{"empty", "", ""},
		{"relative", "proj", ""},
		{"placeholder", "/tmp/${HOME}", ""},
		{"non_ascii_cjk", "/tmp/ws-日本", ""},
		{"non_ascii_latin", "/tmp/ws-zoë", ""},
		{"control_tab", "/tmp/a\tb", ""},
		{"control_newline", "/tmp/a\nb", ""},
		{"control_cr", "/tmp/a\rb", ""},
		{"control_nul", "/tmp/a\x00b", ""},
		{"control_del", "/tmp/a\x7fb", ""},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			staged, err := PrepareTUIConfigDir(ConfigDirOptions{
				DataDir:      filepath.Join(t.TempDir(), "data"),
				ConvID:       "conv-ws-" + string(rune('a'+i)),
				MCPURL:       "http://127.0.0.1:41234/mcp",
				WorkspaceDir: tc.dir,
			})
			if err != nil {
				t.Fatalf("PrepareTUIConfigDir: %v", err)
			}
			defer func() { _ = CleanupStagedConfigDir(staged.Dir) }()
			raw, err := os.ReadFile(staged.MCPConfig)
			if err != nil {
				t.Fatalf("read mcp.json: %v", err)
			}
			var doc struct {
				MCPServers map[string]struct {
					Headers map[string]string `json:"headers"`
				} `json:"mcpServers"`
			}
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("unmarshal mcp.json: %v", err)
			}
			got, ok := doc.MCPServers["nectere"].Headers["X-Nectere-Workspace"]
			if tc.want == "" {
				if ok {
					t.Fatalf("unexpected X-Nectere-Workspace %q", got)
				}
				return
			}
			if got != tc.want {
				t.Fatalf("X-Nectere-Workspace = %q, want %q", got, tc.want)
			}
		})
	}
}
