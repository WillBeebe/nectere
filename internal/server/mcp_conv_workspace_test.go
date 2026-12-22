package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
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

	args, errMsg := s.bindConvHeaderToMCPArgs(withConv("/repo"), "nex_swarm_init", map[string]any{"goal": "g"})
	if errMsg != "" {
		t.Fatalf("bind: %s", errMsg)
	}
	if got, _ := args["workspace_uris"].([]string); !slices.Equal(got, []string{"file:///repo"}) {
		t.Fatalf("swarm_init workspace_uris = %#v, want [file:///repo]", args["workspace_uris"])
	}

	explicit := []any{"file:///other"}
	args, _ = s.bindConvHeaderToMCPArgs(withConv("/repo"), "nex_swarm_init", map[string]any{"workspace_uris": explicit})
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
}
