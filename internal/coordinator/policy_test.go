package coordinator

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

type policyCase struct {
	name string
	spec map[string]any
}

func appendCmds(dst []policyCase, cmds ...string) []policyCase {
	for _, cmd := range cmds {
		dst = append(dst, policyCase{cmd, map[string]any{"command": cmd}})
	}
	return dst
}

func TestPolicy_TestEvaluatePermission(t *testing.T) {
	allow := appendCmds([]policyCase{
		{"read_file_tool", map[string]any{"tool": "read_file", "path": "/repo/main.go"}},
		{"grep_search_tool", map[string]any{"tool_name": "grep_search", "query": "RoleBroker"}},
		{"nex_artifact_read", map[string]any{"mcp_tool": "nex_artifact_read", "task_name": "t1"}},
		{"nex_board_read", map[string]any{"toolName": "nex_board_read"}},
		{"action_read_only", map[string]any{"action": "read_only", "path": "/repo/foo.go"}},
		{"nested_read_file_key", map[string]any{"readFile": map[string]any{"path": "/repo/foo.go"}}},
		{"git_diff_cmd", map[string]any{"commandLine": "git -C /repo diff HEAD"}},
		{"nested_runcommand_readonly", map[string]any{"runCommand": map[string]any{"commandLine": "git rev-parse --show-toplevel"}}},
		{"tool_get_swarm", map[string]any{"tool": "get_swarm"}},
	},
		"git status", "git log -n 5 --oneline", "git branch --show-current", "git grep -n RoleBroker internal/",
		"ls -la internal/swarm", "cat go.mod", "/bin/cat go.mod", "/usr/bin/git status", "cs --tool_tag=ANTIGRAVITY foo -- --output=bar",
		"/usr/local/bin/rg RoleBroker internal/", "rg --pretty RoleBroker internal/", "file go.mod", "find internal -name '*.go'",
	)

	deny := appendCmds([]policyCase{
		{"write_file_tool", map[string]any{"tool": "write_file", "path": "readme.md"}},
		{"edit_file_tool", map[string]any{"tool": "edit_file", "path": "read.go"}},
		{"run_command_tool", map[string]any{"tool": "run_command"}},
		{"nested_write_key", map[string]any{"writeFile": map[string]any{"path": "read.txt"}}},
		{"tool_custom_unknown", map[string]any{"tool": "custom_unknown"}},
		{"unknown_empty_spec", map[string]any{}},
	},
		"rm -rf /tmp/read_me", "git status && rm -rf /tmp/foo", "ls & touch /tmp/pwn", "cat foo > bar",
		"cat foo | sh", "ls $(rm -rf /tmp/x)", "cat $HOME/.netrc", `git diff \--output=/tmp/pwn`, `cat 'unclosed`,
		"git diff --output=/tmp/pwn", "git diff --output /tmp/pwn", "git diff --outp=/tmp/x", "git diff --ou=/tmp/x",
		`git diff "--output=/tmp/pwn"`, `git diff '--output=/tmp/pwn'`, "git log --output=/tmp/pwn", "git show --output=/tmp/pwn HEAD",
		"git grep -Osh foo", "git grep -O sh foo", "git grep -nOsh foo", "git grep --open-files-in-pager=sh foo",
		"git grep --open-files-in-pager sh foo", "git grep --open=rm foo", "git grep --open-f=sh x", "git grep --open-files=sh x",
		"git grep --op=sh x", "git diff --ext-diff HEAD", "git diff --ext HEAD", "git diff --textconv HEAD",
		"git diff --textc HEAD", "git diff --pag HEAD", "git -c core.pager=sh status", "git -ccore.pager=sh status",
		"git --config-env=core.pager=PAGER status", "git --exec-path=/tmp/evil status", "git --git-dir=/tmp/evil/.git status",
		"git status -c core.pager=sh", "git status --exec-path=/tmp/evil", "git log --config-env=core.pager=X",
		"git branch --list -D main", "git branch pwn-branch", "rg --pre /tmp/evil.sh PATTERN", "rg --pre=/tmp/evil.sh PATTERN",
		`rg --"pre"=/tmp/evil.sh PATTERN`, "rg --pre-glob=*.go PATTERN", "rg --pre-glob *.go PATTERN", "rg --hostname-bin=/tmp/evil PATTERN",
		"./cat go.mod", "/tmp/x/cat go.mod", "./ls", "../evil/git status", "/usr/bin/../../tmp/evil/cat go.mod", "/sbin/ls", "evil/ls",
		"LD_PRELOAD=/tmp/x.so ls", "file -C -m /tmp/magic", "file --compile -m /tmp/magic", "file --com -m /tmp/magic", "file -zC /tmp/magic",
		"find /tmp/x -delete", "find . -exec rm {} +", "find . -fprint /tmp/out", "git commit -m 'read'", "git push origin main",
		"git branch -D feat", "go test ./...", "cs --out=/tmp/x foo", "cs -o /tmp/x foo", "git -C",
	)

	run := func(cases []policyCase, wantAllow bool) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dec := EvaluatePermission(schema.PermissionPolicyStrict, lsclient.WaitingStep{Kind: "permission", PermissionSpec: tc.spec})
				if dec.Allow != wantAllow || (wantAllow && dec.Scope != "PERMISSION_SCOPE_ONCE") {
					t.Fatalf("strict policy %s: got %+v, wantAllow=%v", tc.name, dec, wantAllow)
				}
			})
		}
	}
	run(allow, true)
	run(deny, false)

	for _, tc := range []struct {
		policy    string
		spec      map[string]any
		wantAllow bool
	}{
		{schema.PermissionPolicyYOLO, map[string]any{"command": "rm -rf /"}, true},
		{"unknown_policy", map[string]any{"command": "echo hi"}, true},
		{schema.PermissionPolicyBoundedResearch, map[string]any{"command": "go test ./..."}, true},
		{schema.PermissionPolicyBoundedResearch, map[string]any{"command": "git push --force"}, false},
	} {
		if dec := EvaluatePermission(tc.policy, lsclient.WaitingStep{PermissionSpec: tc.spec}); dec.Allow != tc.wantAllow {
			t.Errorf("policy=%q spec=%+v: got %v, want %v", tc.policy, tc.spec, dec.Allow, tc.wantAllow)
		}
	}
}
