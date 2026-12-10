package coordinator

import (
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
)

func TestEvaluatePermission_StrictReadOnlyReconciliation(t *testing.T) {
	allowCases := []struct {
		name string
		spec map[string]any
	}{
		{"read_file_tool", map[string]any{"tool": "read_file", "path": "/repo/main.go"}},
		{"grep_search_tool", map[string]any{"tool_name": "grep_search", "query": "RoleBroker"}},
		{"nex_artifact_read", map[string]any{"mcp_tool": "nex_artifact_read", "task_name": "t1"}},
		{"nex_board_read", map[string]any{"toolName": "nex_board_read"}},
		{"action_read_only", map[string]any{"action": "read_only", "path": "/repo/foo.go"}},
		{"nested_read_file_key", map[string]any{"readFile": map[string]any{"path": "/repo/foo.go"}}},
		{"git_status_cmd", map[string]any{"command": "git status"}},
		{"git_diff_cmd", map[string]any{"commandLine": "git -C /repo diff HEAD"}},
		{"git_log_cmd", map[string]any{"command": "git log -n 5 --oneline"}},
		{"git_branch_show_current", map[string]any{"command": "git branch --show-current"}},
		{"git_grep_readonly", map[string]any{"command": "git grep -n RoleBroker internal/"}},
		{"ls_cmd", map[string]any{"command": "ls -la internal/swarm"}},
		{"cat_cmd", map[string]any{"command": "cat go.mod"}},
		{"trusted_bin_cat", map[string]any{"command": "/bin/cat go.mod"}},
		{"trusted_usr_bin_git", map[string]any{"command": "/usr/bin/git status"}},
		{"trusted_usr_local_bin_rg", map[string]any{"command": "/usr/local/bin/rg RoleBroker internal/"}},
		{"rg_pretty_allowed", map[string]any{"command": "rg --pretty RoleBroker internal/"}},
		{"file_readonly", map[string]any{"command": "file go.mod"}},
		{"find_readonly_cmd", map[string]any{"command": "find internal -name '*.go'"}},
		{"nested_runcommand_readonly", map[string]any{"runCommand": map[string]any{"commandLine": "git rev-parse --show-toplevel"}}},
	}
	for _, tc := range allowCases {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			dec := EvaluatePermission(schema.PermissionPolicyStrict, lsclient.WaitingStep{
				Kind:           "permission",
				PermissionSpec: tc.spec,
			})
			if !dec.Allow {
				t.Fatalf("strict policy should allow read-only %s, got %+v", tc.name, dec)
			}
			if dec.Scope != "PERMISSION_SCOPE_ONCE" {
				t.Fatalf("strict policy should use PERMISSION_SCOPE_ONCE, got %q", dec.Scope)
			}
		})
	}

	denyCases := []struct {
		name string
		spec map[string]any
	}{
		// Substring, metacharacter, backgrounding, escape, and quote-splitting bypasses
		{"rm_read_me_substring_bypass", map[string]any{"command": "rm -rf /tmp/read_me"}},
		{"shell_chain_after_git_status", map[string]any{"command": "git status && rm -rf /tmp/foo"}},
		{"shell_background_amp", map[string]any{"command": "ls & touch /tmp/pwn"}},
		{"shell_redirect", map[string]any{"command": "cat foo > bar"}},
		{"shell_pipe", map[string]any{"command": "cat foo | sh"}},
		{"shell_subshell", map[string]any{"command": "ls $(rm -rf /tmp/x)"}},
		{"shell_var_expansion", map[string]any{"command": "cat $HOME/.netrc"}},
		{"shell_backslash_escape", map[string]any{"command": `git diff \--output=/tmp/pwn`}},
		{"shell_unclosed_quote", map[string]any{"command": `cat 'unclosed`}},

		// (1) Arbitrary file write through allowed git subcommands (--output and abbreviations)
		{"git_diff_output_eq", map[string]any{"command": "git diff --output=/tmp/pwn"}},
		{"git_diff_output_space", map[string]any{"command": "git diff --output /tmp/pwn"}},
		{"git_diff_output_abbrev_outp", map[string]any{"command": "git diff --outp=/tmp/x"}},
		{"git_diff_output_abbrev_ou", map[string]any{"command": "git diff --ou=/tmp/x"}},
		{"git_diff_output_quoted", map[string]any{"command": `git diff "--output=/tmp/pwn"`}},
		{"git_diff_output_single_quoted", map[string]any{"command": `git diff '--output=/tmp/pwn'`}},
		{"git_log_output", map[string]any{"command": "git log --output=/tmp/pwn"}},
		{"git_show_output", map[string]any{"command": "git show --output=/tmp/pwn HEAD"}},

		// (2) Arbitrary command execution through git grep / ext-diff / textconv / config / exec-path (incl. abbreviations)
		{"git_grep_O_attached", map[string]any{"command": "git grep -Osh foo"}},
		{"git_grep_O_space", map[string]any{"command": "git grep -O sh foo"}},
		{"git_grep_O_bundled", map[string]any{"command": "git grep -nOsh foo"}},
		{"git_grep_open_files_in_pager_eq", map[string]any{"command": "git grep --open-files-in-pager=sh foo"}},
		{"git_grep_open_files_in_pager_space", map[string]any{"command": "git grep --open-files-in-pager sh foo"}},
		{"git_grep_open_abbrev_open", map[string]any{"command": "git grep --open=rm foo"}},
		{"git_grep_open_abbrev_open_f", map[string]any{"command": "git grep --open-f=sh x"}},
		{"git_grep_open_abbrev_open_files", map[string]any{"command": "git grep --open-files=sh x"}},
		{"git_grep_open_abbrev_op", map[string]any{"command": "git grep --op=sh x"}},
		{"git_diff_ext_diff", map[string]any{"command": "git diff --ext-diff HEAD"}},
		{"git_diff_ext_diff_abbrev", map[string]any{"command": "git diff --ext HEAD"}},
		{"git_diff_textconv", map[string]any{"command": "git diff --textconv HEAD"}},
		{"git_diff_textconv_abbrev", map[string]any{"command": "git diff --textc HEAD"}},
		{"git_diff_paginate_abbrev", map[string]any{"command": "git diff --pag HEAD"}},
		{"git_global_c_pager", map[string]any{"command": "git -c core.pager=sh status"}},
		{"git_global_c_attached", map[string]any{"command": "git -ccore.pager=sh status"}},
		{"git_global_config_env", map[string]any{"command": "git --config-env=core.pager=PAGER status"}},
		{"git_global_exec_path", map[string]any{"command": "git --exec-path=/tmp/evil status"}},
		{"git_global_git_dir", map[string]any{"command": "git --git-dir=/tmp/evil/.git status"}},
		{"git_subcmd_c_flag", map[string]any{"command": "git status -c core.pager=sh"}},
		{"git_subcmd_exec_path", map[string]any{"command": "git status --exec-path=/tmp/evil"}},
		{"git_subcmd_config_env", map[string]any{"command": "git log --config-env=core.pager=X"}},
		{"git_branch_list_then_delete", map[string]any{"command": "git branch --list -D main"}},
		{"git_branch_create", map[string]any{"command": "git branch pwn-branch"}},

		// (3) Arbitrary command execution through rg --pre / --pre-glob
		{"rg_pre_space", map[string]any{"command": "rg --pre /tmp/evil.sh PATTERN"}},
		{"rg_pre_eq", map[string]any{"command": "rg --pre=/tmp/evil.sh PATTERN"}},
		{"rg_pre_quoted_split", map[string]any{"command": `rg --"pre"=/tmp/evil.sh PATTERN`}},
		{"rg_pre_glob_eq", map[string]any{"command": "rg --pre-glob=*.go PATTERN"}},
		{"rg_pre_glob_space", map[string]any{"command": "rg --pre-glob *.go PATTERN"}},
		{"rg_hostname_bin", map[string]any{"command": "rg --hostname-bin=/tmp/evil PATTERN"}},

		// (4) Path-qualified binary spoofing
		{"dot_slash_cat", map[string]any{"command": "./cat go.mod"}},
		{"tmp_dir_cat", map[string]any{"command": "/tmp/x/cat go.mod"}},
		{"dot_slash_ls", map[string]any{"command": "./ls"}},
		{"parent_traversal_git", map[string]any{"command": "../evil/git status"}},
		{"usr_bin_traversal_cat", map[string]any{"command": "/usr/bin/../../tmp/evil/cat go.mod"}},
		{"untrusted_sbin_ls", map[string]any{"command": "/sbin/ls"}},
		{"relative_subdir_ls", map[string]any{"command": "evil/ls"}},
		{"env_prefix_ls", map[string]any{"command": "LD_PRELOAD=/tmp/x.so ls"}},

		// (5) file -C / --compile (incl. getopt_long abbreviations) writing magic.mgc
		{"file_compile_short", map[string]any{"command": "file -C -m /tmp/magic"}},
		{"file_compile_long", map[string]any{"command": "file --compile -m /tmp/magic"}},
		{"file_compile_abbrev", map[string]any{"command": "file --com -m /tmp/magic"}},
		{"file_compile_bundled", map[string]any{"command": "file -zC /tmp/magic"}},

		// find & mutating git/tools
		{"find_delete", map[string]any{"command": "find /tmp/x -delete"}},
		{"find_exec", map[string]any{"command": "find . -exec rm {} +"}},
		{"find_fprint", map[string]any{"command": "find . -fprint /tmp/out"}},
		{"git_commit", map[string]any{"command": "git commit -m 'read'"}},
		{"git_push", map[string]any{"command": "git push origin main"}},
		{"git_branch_delete", map[string]any{"command": "git branch -D feat"}},
		{"write_file_tool", map[string]any{"tool": "write_file", "path": "readme.md"}},
		{"edit_file_tool", map[string]any{"tool": "edit_file", "path": "read.go"}},
		{"run_command_tool", map[string]any{"tool": "run_command"}},
		{"nested_write_key", map[string]any{"writeFile": map[string]any{"path": "read.txt"}}},
		{"unknown_empty_spec", map[string]any{}},
		{"go_test_cmd", map[string]any{"command": "go test ./..."}},
	}
	for _, tc := range denyCases {
		t.Run("deny_"+tc.name, func(t *testing.T) {
			dec := EvaluatePermission(schema.PermissionPolicyStrict, lsclient.WaitingStep{
				Kind:           "permission",
				PermissionSpec: tc.spec,
			})
			if dec.Allow {
				t.Fatalf("strict policy MUST deny non-read-only %s, got %+v", tc.name, dec)
			}
		})
	}
}
