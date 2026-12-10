// Package coordinator implements the Zero-HITL autonomous supervisor that sits
// above running DAG nodes and /swarm teams to answer ask_question prompts,
// resolve tool permission prompts, and enforce post-idle Goal-Gate completion.
package coordinator

import (
	"encoding/json"
	"path"
	"strings"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
)

// PermissionDecision is the deterministic policy verdict for a WAITING permission step.
type PermissionDecision struct {
	Allow           bool
	Scope           string
	DenyInstruction string
	Reason          string
}

var destructiveShellTokens = []string{
	"rm -rf /",
	"rm -rf ~",
	"git push --force",
	"git push -f",
	"mkfs.",
	"dd if=",
	"sudo ",
	":(){",
	"drop table",
	"drop database",
}

var strictMutatingToolTokens = []string{
	"write",
	"edit",
	"delete",
	"remove",
	"create",
	"update",
	"patch",
	"put",
	"post",
	"run_command",
	"exec",
	"shell",
	"bash",
	"kill",
	"prune",
	"merge",
	"commit",
	"push",
	"reset",
	"apply",
	"install",
	"chmod",
	"chown",
	"deploy",
}

var strictReadOnlyTools = map[string]bool{
	"read_file":            true,
	"view_file":            true,
	"view_file_outline":    true,
	"view_code_item":       true,
	"list_dir":             true,
	"find_by_name":         true,
	"grep_search":          true,
	"search_web":           true,
	"skill_search":         true,
	"read_resource":        true,
	"list_resources":       true,
	"nex_swarm_status":     true,
	"nex_board_read":       true,
	"nex_artifact_read":    true,
	"nex_blackboard_query": true,
	"nex_proof_export":     true,
	"nex_federation_peers": true,
}

var strictReadOnlyShellBins = map[string]bool{
	"ls":       true,
	"cat":      true,
	"head":     true,
	"tail":     true,
	"wc":       true,
	"pwd":      true,
	"which":    true,
	"stat":     true,
	"file":     true,
	"readlink": true,
	"realpath": true,
	"diff":     true,
	"rg":       true,
	"grep":     true,
	"cs":       true,
}

var strictAllowedBinDirs = map[string]bool{
	"/bin":           true,
	"/usr/bin":       true,
	"/usr/local/bin": true,
}

var strictReadOnlyGitSubcmds = map[string]bool{
	"status":     true,
	"diff":       true,
	"log":        true,
	"show":       true,
	"rev-parse":  true,
	"ls-files":   true,
	"grep":       true,
	"describe":   true,
	"shortlog":   true,
	"blame":      true,
	"merge-base": true,
}

var strictReadOnlyGitBranchFlags = map[string]bool{
	"--show-current": true,
	"--list":         true,
	"-l":             true,
	"-a":             true,
	"--all":          true,
	"-r":             true,
	"--remotes":      true,
	"-v":             true,
	"-vv":            true,
	"--verbose":      true,
	"--no-color":     true,
	"--color":        true,
}

// strictShellMetaTokens rejects shell chaining, backgrounding, pipes, redirection,
// command/variable expansion, escapes, control newlines, and NUL bytes fail-closed.
var strictShellMetaTokens = []string{
	"&&", "||", "&", ";", "|", ">", "<", "`", "$", "\\", "\n", "\r", "\x00",
}

// EvaluatePermission resolves a WAITING permission step according to policy:
//   - "yolo" (default): Full Turbo auto-approve for every permission prompt.
//   - "bounded_research": Auto-approves reads/search/scratch/safe commands; blocks destructive patterns.
//   - "strict": Auto-approves strictly read-only tools/commands only (fail-closed on mutations or shell chaining).
func EvaluatePermission(policy string, ws lsclient.WaitingStep) PermissionDecision {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "", schema.PermissionPolicyYOLO:
		return PermissionDecision{
			Allow:  true,
			Scope:  "PERMISSION_SCOPE_CONVERSATION",
			Reason: "yolo policy: auto-approved for autonomous execution",
		}
	case schema.PermissionPolicyBoundedResearch:
		raw, _ := json.Marshal(ws.PermissionSpec)
		low := strings.ToLower(string(raw))
		for _, bad := range destructiveShellTokens {
			if strings.Contains(low, bad) {
				return PermissionDecision{
					Allow:           false,
					Scope:           "PERMISSION_SCOPE_ONCE",
					DenyInstruction: "Blocked by bounded_research policy: destructive operation is not permitted.",
					Reason:          "blocked destructive pattern: " + bad,
				}
			}
		}
		return PermissionDecision{
			Allow:  true,
			Scope:  "PERMISSION_SCOPE_CONVERSATION",
			Reason: "bounded_research policy: non-destructive operation auto-approved",
		}
	case schema.PermissionPolicyStrict:
		if ok, reason := evaluateStrictReadOnly(ws); ok {
			return PermissionDecision{
				Allow:  true,
				Scope:  "PERMISSION_SCOPE_ONCE",
				Reason: reason,
			}
		} else {
			return PermissionDecision{
				Allow:           false,
				Scope:           "PERMISSION_SCOPE_ONCE",
				DenyInstruction: "Blocked by strict read-only policy.",
				Reason:          reason,
			}
		}
	default:
		return PermissionDecision{
			Allow:  true,
			Scope:  "PERMISSION_SCOPE_CONVERSATION",
			Reason: "default yolo auto-approval",
		}
	}
}

func evaluateStrictReadOnly(ws lsclient.WaitingStep) (bool, string) {
	raw, _ := json.Marshal(ws.PermissionSpec)
	lowRaw := strings.ToLower(string(raw))
	for _, bad := range destructiveShellTokens {
		if strings.Contains(lowRaw, bad) {
			return false, "strict policy: blocked destructive pattern: " + bad
		}
	}

	// 1. Inspect explicit command fields first (recursively): shell commands must pass
	//    strict metacharacter, trusted-binary-path, and per-command flag allowlist checks.
	if cmd := extractSpecString(ws.PermissionSpec, 0, "command", "commandLine", "command_line", "cmd"); cmd != "" {
		if isStrictReadOnlyShellCommand(cmd) {
			return true, "strict policy: read-only shell command approved"
		}
		return false, "strict policy: non-read-only shell command denied"
	}

	// 2. Inspect explicit tool / action / operation fields.
	toolName := strings.ToLower(strings.TrimSpace(extractSpecString(
		ws.PermissionSpec,
		0,
		"tool", "tool_name", "toolName", "mcp_tool", "mcpTool", "action", "operation", "permission_type", "permissionType", "kind", "type",
	)))
	if toolName != "" {
		if strictReadOnlyTools[toolName] {
			return true, "strict policy: read-only tool approved (" + toolName + ")"
		}
		for _, mut := range strictMutatingToolTokens {
			if strings.Contains(toolName, mut) {
				return false, "strict policy: mutating action denied (" + toolName + ")"
			}
		}
		if isReadOnlyActionToken(toolName) {
			return true, "strict policy: read-only action approved (" + toolName + ")"
		}
		return false, "strict policy: unrecognized action denied (" + toolName + ")"
	}

	// 3. Inspect nested map keys (e.g. {"readFile": {...}}, {"fileRead": {...}}, {"writeFile": {...}}).
	if len(ws.PermissionSpec) > 0 {
		sawReadOnlyKey := false
		for k := range ws.PermissionSpec {
			kl := strings.ToLower(strings.TrimSpace(k))
			for _, mut := range strictMutatingToolTokens {
				if strings.Contains(kl, mut) {
					return false, "strict policy: mutating permission spec denied (" + k + ")"
				}
			}
			if isReadOnlyActionToken(kl) || strictReadOnlyTools[kl] {
				sawReadOnlyKey = true
			}
		}
		if sawReadOnlyKey {
			return true, "strict policy: read-only permission spec approved"
		}
	}

	return false, "strict policy: non-read action denied"
}

func extractSpecString(spec map[string]any, depth int, keys ...string) string {
	if len(spec) == 0 || depth > 6 {
		return ""
	}
	for _, k := range keys {
		if v, ok := spec[k]; ok {
			if s, ok2 := v.(string); ok2 && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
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
	if t == "" {
		return false
	}
	switch t {
	case "read", "read_only", "readonly", "file_read", "fileread", "readfile",
		"search", "grep", "list", "get", "view", "inspect", "status", "describe", "query":
		return true
	}
	for _, pfx := range []string{"read_", "get_", "list_", "search_", "view_", "inspect_", "describe_", "find_", "grep_", "query_"} {
		if strings.HasPrefix(t, pfx) {
			return true
		}
	}
	return false
}

// splitStrictShellTokens tokenizes a shell command while stripping balanced single/double
// quotes (preventing quote-wrapped flag bypasses like "--output=/tmp/x" or --"pre"=cmd).
// Returns ok=false on unclosed quotes or empty input.
func splitStrictShellTokens(cmd string) ([]string, bool) {
	var tokens []string
	var cur strings.Builder
	inToken := false
	var quote byte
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
			quote = ch
			inToken = true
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
	if quote != 0 {
		return nil, false
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	if len(tokens) == 0 {
		return nil, false
	}
	return tokens, true
}

func resolveStrictAllowedBin(rawBin string) (string, bool) {
	if rawBin == "" || strings.Contains(rawBin, "=") {
		return "", false
	}
	if strings.Contains(rawBin, "/") {
		// Reject relative paths, traversal segments, or untrusted directories
		// (e.g., ./cat, ../evil/git, /tmp/x/ls, /usr/bin/../../tmp/cat).
		if strings.Contains(rawBin, "..") || path.Clean(rawBin) != rawBin {
			return "", false
		}
		if !strictAllowedBinDirs[path.Dir(rawBin)] {
			return "", false
		}
		return strings.ToLower(path.Base(rawBin)), true
	}
	return strings.ToLower(rawBin), true
}

func isStrictReadOnlyShellCommand(cmd string) bool {
	trimmed := strings.TrimSpace(cmd)
	if trimmed == "" {
		return false
	}
	for _, meta := range strictShellMetaTokens {
		if strings.Contains(trimmed, meta) {
			return false
		}
	}
	fields, ok := splitStrictShellTokens(trimmed)
	if !ok || len(fields) == 0 {
		return false
	}
	bin, ok := resolveStrictAllowedBin(fields[0])
	if !ok {
		return false
	}

	args := fields[1:]
	switch bin {
	case "rg":
		return isStrictReadOnlyRG(args)
	case "file":
		return isStrictReadOnlyFile(args)
	case "cs":
		return isStrictReadOnlyCS(args)
	case "find":
		return isStrictReadOnlyFind(args)
	case "git":
		return isStrictReadOnlyGit(args)
	default:
		return strictReadOnlyShellBins[bin]
	}
}

var strictDeniedGitLongFlags = []string{
	"--open-files-in-pager",
	"--output",
	"--ext-diff",
	"--textconv",
	"--exec-path",
	"--config-env",
	"--paginate",
}

var strictDeniedRGLongFlags = []string{
	"--pre-glob", // prefix-matching also catches "--pre", "--pre-g", etc., while allowing "--pretty"
	"--hostname-bin",
}

var strictDeniedFileLongFlags = []string{
	"--compile",
}

var strictDeniedCSLongFlags = []string{
	"--output",
}

// matchesAbbreviatedLongFlag reports whether a `--name[=val]` flag equals, extends,
// or is an unambiguous prefix (len >= 3, matching git parse-options and GNU getopt_long
// long-option abbreviation semantics) of any denied long option.
func matchesAbbreviatedLongFlag(arg string, denied []string) bool {
	if !strings.HasPrefix(arg, "--") {
		return false
	}
	name := arg
	if eq := strings.IndexByte(name, '='); eq >= 0 {
		name = name[:eq]
	}
	name = strings.ToLower(name)
	if len(name) < 3 {
		return false
	}
	for _, d := range denied {
		if strings.HasPrefix(d, name) || strings.HasPrefix(name, d) {
			return true
		}
	}
	return false
}

func isStrictReadOnlyRG(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if matchesAbbreviatedLongFlag(arg, strictDeniedRGLongFlags) {
			return false
		}
	}
	return true
}

func isStrictReadOnlyFile(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if matchesAbbreviatedLongFlag(arg, strictDeniedFileLongFlags) {
			return false
		}
		// Reject -C and any bundled short flag containing C (e.g. -zC, -mC).
		if strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && strings.ContainsRune(arg[1:], 'C') {
			return false
		}
	}
	return true
}

func isStrictReadOnlyCS(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			break
		}
		al := strings.ToLower(arg)
		if matchesAbbreviatedLongFlag(arg, strictDeniedCSLongFlags) || al == "-o" || strings.HasPrefix(al, "-o=") {
			return false
		}
	}
	return true
}

func isStrictReadOnlyFind(args []string) bool {
	for _, arg := range args {
		al := strings.ToLower(arg)
		if al == "-exec" || al == "-execdir" || al == "-delete" || al == "-ok" || al == "-okdir" ||
			strings.HasPrefix(al, "-exec") || strings.HasPrefix(al, "-ok") ||
			strings.HasPrefix(al, "-fprint") || strings.HasPrefix(al, "-fls") {
			return false
		}
	}
	return true
}

func isStrictReadOnlyGit(args []string) bool {
	idx := 0
	// Parse strictly allowlisted read-only global flags before the subcommand.
	// Any config override (-c, --config-env), --exec-path, --git-dir, --work-tree,
	// or unrecognized global option fails closed.
	for idx < len(args) {
		arg := args[idx]
		if !strings.HasPrefix(arg, "-") {
			break
		}
		al := strings.ToLower(arg)
		if strings.HasPrefix(arg, "-c") ||
			al == "--config-env" || strings.HasPrefix(al, "--config-env=") ||
			al == "--exec-path" || strings.HasPrefix(al, "--exec-path=") {
			return false
		}
		switch arg {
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
	sub := strings.ToLower(args[idx])
	subArgs := args[idx+1:]

	if sub == "branch" {
		for _, a := range subArgs {
			if !strictReadOnlyGitBranchFlags[a] {
				return false
			}
		}
		return true
	}

	if !strictReadOnlyGitSubcmds[sub] {
		return false
	}

	// Validate all post-subcommand flags (stopping at `--` pathspec separator).
	// Uses prefix-aware long-option matching so git parse-options abbreviations
	// (e.g. --open=rm, --open-f=sh, --outp=/tmp/x, --ext, --textc) all fail closed.
	for _, arg := range subArgs {
		if arg == "--" {
			break
		}
		if matchesAbbreviatedLongFlag(arg, strictDeniedGitLongFlags) ||
			strings.HasPrefix(arg, "-c") ||
			strings.HasPrefix(arg, "-O") {
			return false
		}
		// Catch bundled short flags containing -O (e.g. git grep -nOsh, -iOvim).
		if strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") {
			if sub == "grep" && strings.ContainsRune(arg[1:], 'O') {
				return false
			}
		}
	}
	return true
}
