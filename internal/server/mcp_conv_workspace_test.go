package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestConvWorkspaceHeader(t *testing.T) {
	cases := []struct {
		name string
		vals []string
		want string
	}{
		{"absent", nil, ""},
		{"absolute", []string{"/mnt/c/Users/me/my project/"}, "/mnt/c/Users/me/my project"},
		{"relative", []string{"proj"}, ""},
		{"repeated", []string{"/a", "/b"}, ""},
		{"empty", []string{"  "}, ""},
		{"windows backslash", []string{`C:\work\my repo\`}, "C:/work/my repo"},
		{"windows forward slash", []string{"C:/repo/"}, "C:/repo"},
		{"windows drive root", []string{`C:\`}, "C:/"},
		{"windows drive relative rejected", []string{"C:relative"}, ""},
		{"file URI non-ASCII percent-encoded", []string{"file:///tmp/ws-%E6%97%A5%E6%9C%AC"}, "/tmp/ws-日本"},
		{"file URI windows drive", []string{"file:///C:/work/my%20repo/"}, "C:/work/my repo"},
		{"file URI localhost", []string{"file://localhost/repo/sub/"}, "/repo/sub"},
		{"file URI remote host rejected", []string{"file://evil.example/repo"}, ""},
		{"file URI query rejected", []string{"file:///repo?x=1"}, ""},
		{"file URI fragment rejected", []string{"file:///repo#frag"}, ""},
		{"file URI encoded NUL rejected", []string{"file:///tmp/a%00b"}, ""},
		{"file URI encoded LF rejected", []string{"file:///tmp/a%0Ab"}, ""},
		{"file URI empty path rejected", []string{"file://"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/mcp", nil)
			for _, v := range tc.vals {
				r.Header.Add(HeaderConvWorkspace, v)
			}
			if got := convWorkspaceHeader(r); got != tc.want {
				t.Fatalf("convWorkspaceHeader = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestBindConvHeaderAttachesWorkspaceURIs(t *testing.T) {
	s := &Server{cfg: Config{HMACKey: "k"}}
	withConv := func(ws string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/mcp", nil)
		return r.WithContext(context.WithValue(r.Context(), mcpConvCtxKey{}, verifiedMCPConv{ConvID: "conv-1", Workspace: ws}))
	}

	// Missing, nil, empty, and all-blank workspace_uris are treated as absent for
	// both nex_swarm_init and nex_workspace (including JSON-unmarshaled shapes).
	absentCases := []struct {
		name string
		raw  map[string]any
	}{
		{"missing", map[string]any{"goal": "g"}},
		{"nil", map[string]any{"goal": "g", "workspace_uris": nil}},
		{"empty []any", map[string]any{"goal": "g", "workspace_uris": []any{}}},
		{"empty []string", map[string]any{"goal": "g", "workspace_uris": []string{}}},
		{"blank []any", map[string]any{"goal": "g", "workspace_uris": []any{""}}},
		{"whitespace and nil []any", map[string]any{"goal": "g", "workspace_uris": []any{"  ", nil}}},
		{"blank []string", map[string]any{"goal": "g", "workspace_uris": []string{"", "   "}}},
	}
	for _, tool := range []string{"nex_swarm_init", "nex_workspace"} {
		for _, tc := range absentCases {
			t.Run(tool+"_"+tc.name, func(t *testing.T) {
				args, errMsg := s.bindConvHeaderToMCPArgs(withConv("/repo"), tool, tc.raw)
				if errMsg != "" {
					t.Fatalf("bind: %s", errMsg)
				}
				if got, _ := args["workspace_uris"].([]string); !slices.Equal(got, []string{"file:///repo"}) {
					t.Fatalf("%s (%s) workspace_uris = %#v, want [file:///repo]", tool, tc.name, args["workspace_uris"])
				}
			})
		}
	}

	for _, wireJSON := range []string{
		`{"goal":"g","workspace_uris":[]}`,
		`{"goal":"g","workspace_uris":null}`,
		`{"goal":"g","workspace_uris":[""]}`,
	} {
		t.Run("wire_"+wireJSON, func(t *testing.T) {
			var decoded map[string]any
			if err := json.Unmarshal([]byte(wireJSON), &decoded); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			args, errMsg := s.bindConvHeaderToMCPArgs(withConv("/repo"), "nex_swarm_init", decoded)
			if errMsg != "" {
				t.Fatalf("bind: %s", errMsg)
			}
			if got, _ := args["workspace_uris"].([]string); !slices.Equal(got, []string{"file:///repo"}) {
				t.Fatalf("wire %s workspace_uris = %#v, want [file:///repo]", wireJSON, args["workspace_uris"])
			}
		})
	}

	explicit := []any{"file:///other"}
	args, _ := s.bindConvHeaderToMCPArgs(withConv("/repo"), "nex_swarm_init", map[string]any{"workspace_uris": explicit})
	if got, _ := args["workspace_uris"].([]any); len(got) != 1 || got[0] != "file:///other" {
		t.Fatalf("explicit workspace_uris overwritten: %#v", args["workspace_uris"])
	}

	args, _ = s.bindConvHeaderToMCPArgs(withConv("/repo"), "nex_board_post", map[string]any{})
	if _, ok := args["workspace_uris"]; ok {
		t.Fatalf("workspace_uris attached to unrelated tool")
	}

	args, _ = s.bindConvHeaderToMCPArgs(withConv(""), "nex_swarm_init", map[string]any{})
	if _, ok := args["workspace_uris"]; ok {
		t.Fatalf("workspace_uris attached without header")
	}

	// Table tests for Windows drive paths, POSIX space paths, and #/% escaping.
	uriCases := []struct {
		name           string
		ws             string
		wantURI        string
		wantURLPath    string
		wantNormKey    string
		wantTrimPrefix string
	}{
		{
			name:        "windows drive backslash",
			ws:          `C:\repo`,
			wantURI:     "file:///C:/repo",
			wantURLPath: "/C:/repo",
		},
		{
			name:        "windows drive forward slash with space and hash",
			ws:          "C:/work/my repo/a#1%2",
			wantURI:     "file:///C:/work/my repo/a%231%252",
			wantURLPath: "/C:/work/my repo/a#1%2",
		},
		{
			name:           "posix spaces preserved",
			ws:             "/mnt/c/Users/me/my project",
			wantURI:        "file:///mnt/c/Users/me/my project",
			wantURLPath:    "/mnt/c/Users/me/my project",
			wantNormKey:    "/mnt/c/Users/me/my project",
			wantTrimPrefix: "/mnt/c/Users/me/my project",
		},
		{
			name:        "posix hash and percent escaped",
			ws:          "/tmp/my repo #1 50%",
			wantURI:     "file:///tmp/my repo %231 50%25",
			wantURLPath: "/tmp/my repo #1 50%",
			wantNormKey: "/tmp/my repo #1 50%",
		},
	}
	for _, tc := range uriCases {
		t.Run("uri_"+tc.name, func(t *testing.T) {
			gotArgs, errMsg := s.bindConvHeaderToMCPArgs(withConv(tc.ws), "nex_swarm_init", map[string]any{"workspace_uris": []any{}})
			if errMsg != "" {
				t.Fatalf("bind: %s", errMsg)
			}
			gotURIs, _ := gotArgs["workspace_uris"].([]string)
			if !slices.Equal(gotURIs, []string{tc.wantURI}) {
				t.Fatalf("workspace_uris = %#v, want [%q]", gotURIs, tc.wantURI)
			}
			u, err := url.Parse(gotURIs[0])
			if err != nil {
				t.Fatalf("url.Parse(%q): %v", gotURIs[0], err)
			}
			if u.Scheme != "file" || u.Host != "" || u.Path != tc.wantURLPath || u.RawQuery != "" || u.Fragment != "" {
				t.Fatalf("url.Parse(%q) = (scheme=%q host=%q path=%q query=%q frag=%q)", gotURIs[0], u.Scheme, u.Host, u.Path, u.RawQuery, u.Fragment)
			}
			if tc.wantNormKey != "" {
				if norm := activeconv.NormalizeWorkspaceKey(gotURIs[0]); norm != tc.wantNormKey {
					t.Fatalf("NormalizeWorkspaceKey(%q) = %q, want %q", gotURIs[0], norm, tc.wantNormKey)
				}
			}
			if tc.wantTrimPrefix != "" {
				if stripped := strings.TrimPrefix(gotURIs[0], "file://"); stripped != tc.wantTrimPrefix {
					t.Fatalf("TrimPrefix(%q, file://) = %q, want %q", gotURIs[0], stripped, tc.wantTrimPrefix)
				}
			}
		})
	}
}
