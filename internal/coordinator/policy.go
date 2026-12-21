// Package coordinator implements the Zero-HITL autonomous supervisor that sits
// above running DAG nodes and /swarm teams to resolve tool permissions and goal gates.
package coordinator

import (
	"encoding/json"
	"path"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

type PermissionDecision struct {
	Allow           bool
	Scope           string
	DenyInstruction string
	Reason          string
}

func wordSet(words string) map[string]bool {
	set := make(map[string]bool)
	for _, w := range strings.Fields(words) {
		set[w] = true
	}
	return set
}

var (
	destructiveShellTokens     = []string{"rm -rf /", "rm -rf ~", "git push --force", "git push -f", "mkfs.", "dd if=", "sudo ", ":(){", "drop table", "drop database"}
	strictMutatingToolTokens   = strings.Fields("write edit delete remove create update patch put post run_command exec shell bash kill prune merge commit push reset apply install chmod chown deploy")
	strictReadOnlyTools        = wordSet("read_file view_file view_file_outline view_code_item list_dir find_by_name grep_search search_web moma_search skill_search read_resource list_resources nex_swarm_status nex_board_read nex_artifact_read nex_blackboard_query nex_proof_export nex_federation_peers")
	strictReadOnlyShellBins    = wordSet("ls cat head tail wc pwd which stat file readlink realpath diff rg grep cs")
	strictAllowedBinDirs       = wordSet("/bin /usr/bin /usr/local/bin")
	strictReadOnlyGitSubcmds   = wordSet("status diff log show rev-parse ls-files grep describe shortlog blame merge-base")
	strictReadOnlyBranchFlags  = wordSet("--show-current --list -l -a --all -r --remotes -v -vv --verbose --no-color --color")
	strictReadOnlyExactActions = wordSet("read read_only readonly file_read fileread readfile search grep list get view inspect status describe query")
	strictReadOnlyPrefixes     = strings.Fields("read_ get_ list_ search_ view_ inspect_ describe_ find_ grep_ query_")
	strictShellMetaTokens      = []string{"&&", "||", "&", ";", "|", ">", "<", "`", "$", "\\", "\n", "\r", "\x00"}
	strictDeniedGitLongFlags   = strings.Fields("--open-files-in-pager --output --ext-diff --textconv --exec-path --config-env --paginate")
)

func hasDestructiveSpec(spec map[string]any) (string, bool) {
	raw, _ := json.Marshal(spec)
	return containsAny(strings.ToLower(string(raw)), destructiveShellTokens)
}

func containsAny(s string, tokens []string) (string, bool) {
	for _, tok := range tokens {
		if strings.Contains(s, tok) {
			return tok, true
		}
	}
	return "", false
}

func EvaluatePermission(policy string, ws lsclient.WaitingStep) PermissionDecision {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case schema.PermissionPolicyBoundedResearch:
		if bad, ok := hasDestructiveSpec(ws.PermissionSpec); ok {
			return PermissionDecision{Scope: "PERMISSION_SCOPE_ONCE", DenyInstruction: "Blocked by bounded_research policy: destructive operation is not permitted.", Reason: "blocked destructive pattern: " + bad}
		}
		return PermissionDecision{Allow: true, Scope: "PERMISSION_SCOPE_CONVERSATION", Reason: "bounded_research policy: non-destructive operation auto-approved"}
	case schema.PermissionPolicyStrict:
		ok, reason := evaluateStrictReadOnly(ws)
		if ok {
			return PermissionDecision{Allow: true, Scope: "PERMISSION_SCOPE_ONCE", Reason: reason}
		}
		return PermissionDecision{Scope: "PERMISSION_SCOPE_ONCE", DenyInstruction: "Blocked by strict read-only policy.", Reason: reason}
	default:
		return PermissionDecision{Allow: true, Scope: "PERMISSION_SCOPE_CONVERSATION", Reason: "yolo policy: auto-approved for autonomous execution"}
	}
}

func evaluateStrictReadOnly(ws lsclient.WaitingStep) (bool, string) {
	if bad, ok := hasDestructiveSpec(ws.PermissionSpec); ok {
		return false, "strict policy: blocked destructive pattern: " + bad
	}
	if cmd := extractSpecString(ws.PermissionSpec, 0, "command", "commandLine", "command_line", "cmd"); cmd != "" {
		if isStrictReadOnlyShellCommand(cmd) {
			return true, "strict policy: read-only shell command approved"
		}
		return false, "strict policy: non-read-only shell command denied"
	}
	if tool := strings.ToLower(extractSpecString(ws.PermissionSpec, 0, "tool", "tool_name", "toolName", "mcp_tool", "mcpTool", "action", "operation", "permission_type", "permissionType", "kind", "type")); tool != "" {
		_, mut := containsAny(tool, strictMutatingToolTokens)
		if strictReadOnlyTools[tool] || (!mut && isReadOnlyActionToken(tool)) {
			return true, "strict policy: read-only tool/action approved (" + tool + ")"
		}
		return false, "strict policy: action denied (" + tool + ")"
	}
	sawReadOnly := false
	for k := range ws.PermissionSpec {
		kl := strings.ToLower(strings.TrimSpace(k))
		if _, mut := containsAny(kl, strictMutatingToolTokens); mut {
			return false, "strict policy: mutating permission spec denied (" + k + ")"
		}
		sawReadOnly = sawReadOnly || isReadOnlyActionToken(kl) || strictReadOnlyTools[kl]
	}
	if sawReadOnly {
		return true, "strict policy: read-only permission spec approved"
	}
	return false, "strict policy: non-read action denied"
}

func extractSpecString(spec map[string]any, depth int, keys ...string) string {
	if len(spec) == 0 || depth > 6 {
		return ""
	}
	for _, k := range keys {
		if s, ok := spec[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	for _, v := range spec {
		if sub, ok := v.(map[string]any); ok {
			if found := extractSpecString(sub, depth+1, keys...); found != "" {
				return found
			}
		}
	}
	return ""
}

func isReadOnlyActionToken(tok string) bool {
	t := strings.ToLower(strings.TrimSpace(tok))
	return strictReadOnlyExactActions[t] || slices.ContainsFunc(strictReadOnlyPrefixes, func(p string) bool { return strings.HasPrefix(t, p) })
}

func splitStrictShellTokens(cmd string) ([]string, bool) {
	var tokens []string
	var cur strings.Builder
	inToken, quote := false, byte(0)
	for i := 0; i < len(cmd); i++ {
		ch := cmd[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
			} else {
				cur.WriteByte(ch)
			}
			continue
		}
		switch ch {
		case '\'', '"':
			quote, inToken = ch, true
		case ' ', '\t':
			if inToken {
				tokens = append(tokens, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteByte(ch)
			inToken = true
		}
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	return tokens, quote == 0 && len(tokens) > 0
}

func resolveStrictAllowedBin(rawBin string) (string, bool) {
	if rawBin == "" || strings.Contains(rawBin, "=") {
		return "", false
	}
	if strings.Contains(rawBin, "/") {
		if strings.Contains(rawBin, "..") || path.Clean(rawBin) != rawBin || !strictAllowedBinDirs[path.Dir(rawBin)] {
			return "", false
		}
		return strings.ToLower(path.Base(rawBin)), true
	}
	return strings.ToLower(rawBin), true
}

func isStrictReadOnlyShellCommand(cmd string) bool {
	trimmed := strings.TrimSpace(cmd)
	if _, meta := containsAny(trimmed, strictShellMetaTokens); trimmed == "" || meta {
		return false
	}
	fields, ok := splitStrictShellTokens(trimmed)
	if !ok {
		return false
	}
	bin, ok := resolveStrictAllowedBin(fields[0])
	if !ok {
		return false
	}
	args := fields[1:]
	switch bin {
	case "rg":
		return checkFlagsBeforeDashDash(args, []string{"--pre-glob", "--hostname-bin"}, nil)
	case "file":
		return checkFlagsBeforeDashDash(args, []string{"--compile"}, func(a string) bool { return hasShortFlag(a, 'C') })
	case "cs":
		return checkFlagsBeforeDashDash(args, []string{"--output"}, func(a string) bool { al := strings.ToLower(a); return al == "-o" || strings.HasPrefix(al, "-o=") })
	case "find":
		return !slices.ContainsFunc(args, func(a string) bool {
			al := strings.ToLower(a)
			return al == "-delete" || slices.ContainsFunc([]string{"-exec", "-ok", "-fprint", "-fls"}, func(p string) bool { return strings.HasPrefix(al, p) })
		})
	case "git":
		return isStrictReadOnlyGit(args)
	default:
		return strictReadOnlyShellBins[bin]
	}
}

func hasShortFlag(arg string, flag rune) bool {
	return strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && strings.ContainsRune(arg[1:], flag)
}

func matchesAbbreviatedLongFlag(arg string, denied []string) bool {
	if !strings.HasPrefix(arg, "--") {
		return false
	}
	name, _, _ := strings.Cut(arg, "=")
	name = strings.ToLower(name)
	return len(name) >= 3 && slices.ContainsFunc(denied, func(d string) bool { return strings.HasPrefix(d, name) || strings.HasPrefix(name, d) })
}

func checkFlagsBeforeDashDash(args, deniedLong []string, extraDeny func(string) bool) bool {
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if matchesAbbreviatedLongFlag(arg, deniedLong) || (extraDeny != nil && extraDeny(arg)) {
			return false
		}
	}
	return true
}

func isStrictReadOnlyGit(args []string) bool {
	idx := 0
	for idx < len(args) && strings.HasPrefix(args[idx], "-") {
		switch args[idx] {
		case "-C":
			if idx+1 >= len(args) || strings.HasPrefix(args[idx+1], "-") {
				return false
			}
			idx += 2
		case "--no-pager", "-P", "--no-optional-locks":
			idx++
		default:
			return false
		}
	}
	if idx >= len(args) {
		return false
	}
	sub, subArgs := strings.ToLower(args[idx]), args[idx+1:]
	if sub == "branch" {
		return !slices.ContainsFunc(subArgs, func(a string) bool { return !strictReadOnlyBranchFlags[a] })
	}
	return strictReadOnlyGitSubcmds[sub] && checkFlagsBeforeDashDash(subArgs, strictDeniedGitLongFlags, func(arg string) bool {
		return strings.HasPrefix(arg, "-c") || strings.HasPrefix(arg, "-O") || (sub == "grep" && hasShortFlag(arg, 'O'))
	})
}
