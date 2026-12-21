package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func resolveWorkspaceArg(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "file://") {
		return activeconv.NormalizeWorkspaceKey(s)
	}
	if abs, err := filepath.Abs(s); err == nil {
		s = abs
	}
	return activeconv.NormalizeWorkspaceKey(s)
}

func cmdWorkspace(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl workspace <status|log|send> ...")
		os.Exit(1)
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "status":
		fs := flag.NewFlagSet("workspace status", flag.ExitOnError)
		ws := fs.String("ws", "", "workspace path (lists all active workspaces if omitted)")
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest)
		wsArg := strings.TrimSpace(*ws)
		if wsArg == "" && fs.NArg() > 0 {
			wsArg = fs.Arg(0)
		}
		endpoint := "/api/workspaces"
		if wsArg != "" {
			endpoint += "?ws=" + url.QueryEscape(resolveWorkspaceArg(wsArg))
		}
		raw, err := apiRequest("GET", endpoint, nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		printWorkspacesPretty(raw)
	case "log":
		fs := flag.NewFlagSet("workspace log", flag.ExitOnError)
		ws := fs.String("ws", "", "workspace path (defaults to current directory)")
		since := fs.Uint64("since", 0, "show events after sequence N")
		limit := fs.Int("limit", 50, "maximum number of events to return")
		kind := fs.String("kind", "", "filter by event kind or intent")
		pathFilter := fs.String("path", "", "filter by path prefix")
		from := fs.String("from", "", "filter by sender session or label")
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest)
		wsArg := strings.TrimSpace(*ws)
		if wsArg == "" && fs.NArg() > 0 {
			wsArg = fs.Arg(0)
		}
		if wsArg == "" {
			if wd, err := os.Getwd(); err == nil {
				wsArg = wd
			}
		}
		wsKey := resolveWorkspaceArg(wsArg)
		if wsKey == "" {
			fatalf("usage: dag-ctl workspace log [--ws <path>] [--since <seq>] [--limit <n>] [--json]")
		}
		params := url.Values{}
		params.Set("ws", wsKey)
		params.Set("since_seq", strconv.FormatUint(*since, 10))
		if *limit > 0 {
			params.Set("limit", strconv.Itoa(*limit))
		}
		if k := strings.TrimSpace(*kind); k != "" {
			params.Set("kind", k)
		}
		if p := strings.TrimSpace(*pathFilter); p != "" {
			params.Set("path", p)
		}
		if f := strings.TrimSpace(*from); f != "" {
			params.Set("from", f)
		}
		raw, err := apiRequest("GET", "/api/workspaces/events?"+params.Encode(), nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		printWorkspaceLogPretty(raw)
	case "send":
		fs := flag.NewFlagSet("workspace send", flag.ExitOnError)
		ws := fs.String("ws", "", "workspace path (defaults to current directory)")
		to := fs.String("to", "all", "target peer (swarm_id | conv:... | peer:<id>:<session> | all)")
		toMember := fs.String("to-member", "", "target member name inside a target swarm")
		intent := fs.String("intent", "fyi", "message intent (fyi|request_reply|lease_request|lease_yielded|handoff)")
		pathsRaw := fs.String("paths", "", "optional comma-separated relative paths")
		text := fs.String("text", "", "message text (required)")
		threadID := fs.String("thread-id", "", "optional thread ID")
		silent := fs.Bool("silent", false, "deliver passively without waking target")
		fromLabel := fs.String("from-label", "cli", "sender label")
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest)
		wsArg := strings.TrimSpace(*ws)
		if wsArg == "" {
			if wd, err := os.Getwd(); err == nil {
				wsArg = wd
			}
		}
		wsKey := resolveWorkspaceArg(wsArg)
		msgText := strings.TrimSpace(*text)
		if wsKey == "" || msgText == "" {
			fatalf("usage: dag-ctl workspace send --ws <path> --to <peer> [--intent <intent>] --text \"...\"")
		}
		var paths []string
		for _, p := range strings.Split(*pathsRaw, ",") {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				paths = append(paths, trimmed)
			}
		}
		raw, err := apiRequest("POST", "/api/workspaces/message", map[string]any{
			"ws_key":     wsKey,
			"to":         strings.TrimSpace(*to),
			"to_member":  strings.TrimSpace(*toMember),
			"intent":     strings.TrimSpace(*intent),
			"paths":      paths,
			"text":       msgText,
			"thread_id":  strings.TrimSpace(*threadID),
			"silent":     *silent,
			"from_label": strings.TrimSpace(*fromLabel),
		})
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		var ev struct {
			Seq         uint64 `json:"seq"`
			Intent      string `json:"intent"`
			FromSession string `json:"from_session"`
			ToSession   string `json:"to_session"`
			Body        string `json:"body"`
		}
		if json.Unmarshal(raw, &ev) != nil || ev.Seq == 0 {
			mustPrintJSON(raw, nil)
			return
		}
		fmt.Printf("Sent workspace message #%d (%s -> %s, intent=%s): %s\n",
			ev.Seq, ev.FromSession, ev.ToSession, ev.Intent, ev.Body)
	default:
		fatalf("unknown workspace subcommand %q (want status|log|send)", sub)
	}
}

func printWorkspacesPretty(raw []byte) {
	var resp struct {
		Workspaces []struct {
			WSKey           string `json:"ws_key"`
			RepoFingerprint string `json:"repo_fingerprint"`
			Branch          string `json:"branch"`
			Version         uint64 `json:"version"`
			BusSeq          uint64 `json:"bus_seq"`
			UnreadCount     int    `json:"unread_count"`
			DirtyUnmerged   bool   `json:"dirty_unmerged"`
			Swarms          []struct {
				SwarmID          string `json:"swarm_id"`
				Title            string `json:"title"`
				Branch           string `json:"branch"`
				IsolatedWorktree bool   `json:"isolated_worktree"`
				ActiveTasks      int    `json:"active_tasks"`
				ActiveMembers    int    `json:"active_members"`
				Leases           []struct {
					TaskName string `json:"task_name"`
					Assignee string `json:"assignee"`
					Path     string `json:"path"`
					Mode     string `json:"mode"`
				} `json:"leases"`
			} `json:"swarms"`
			Solos []struct {
				SessionID  string         `json:"session_id"`
				Label      string         `json:"label"`
				Goal       string         `json:"goal"`
				SoftClaims map[string]any `json:"soft_claims"`
			} `json:"solos"`
			Remotes []struct {
				FullSessionID string   `json:"full_session_id"`
				HostLabel     string   `json:"host_label"`
				Branch        string   `json:"branch"`
				WritePaths    []string `json:"write_paths"`
				SoftPaths     []string `json:"soft_paths"`
			} `json:"remotes"`
			DirtyFiles []struct {
				Path   string   `json:"path"`
				Owners []string `json:"owners"`
				Scope  string   `json:"scope"`
			} `json:"dirty_files"`
			Notes []struct {
				Seq         uint64 `json:"seq"`
				Intent      string `json:"intent"`
				Title       string `json:"title"`
				Body        string `json:"body"`
				FromSession string `json:"from_session"`
			} `json:"notes"`
		} `json:"workspaces"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		fmt.Println(string(raw))
		return
	}
	if len(resp.Workspaces) == 0 {
		fmt.Println("No active workspaces recorded.")
		return
	}
	for i, w := range resp.Workspaces {
		if i > 0 {
			fmt.Println()
		}
		meta := fmt.Sprintf("v=%d bus=#%d unread=%d", w.Version, w.BusSeq, w.UnreadCount)
		if w.Branch != "" {
			meta = "branch=" + w.Branch + " " + meta
		}
		if w.RepoFingerprint != "" {
			meta += " fp=" + shortStr(w.RepoFingerprint, 24)
		}
		fmt.Printf("Workspace: %s (%s)\n", w.WSKey, meta)
		for _, sw := range w.Swarms {
			wt := ""
			if sw.IsolatedWorktree {
				wt = " [worktree]"
			}
			br := ""
			if sw.Branch != "" {
				br = " branch=" + sw.Branch
			}
			fmt.Printf("  Swarm %-24s %q%s%s tasks=%d members=%d\n",
				sw.SwarmID, sw.Title, wt, br, sw.ActiveTasks, sw.ActiveMembers)
			for _, l := range sw.Leases {
				fmt.Printf("    - [%-5s] %s (task=%s @%s)\n", l.Mode, l.Path, l.TaskName, l.Assignee)
			}
		}
		for _, s := range w.Solos {
			lbl := s.SessionID
			if s.Label != "" {
				lbl += " (" + s.Label + ")"
			}
			fmt.Printf("  Solo  %-24s claims=%d %s\n", lbl, len(s.SoftClaims), s.Goal)
			claimPaths := make([]string, 0, len(s.SoftClaims))
			for p := range s.SoftClaims {
				claimPaths = append(claimPaths, p)
			}
			sort.Strings(claimPaths)
			for _, p := range claimPaths {
				fmt.Printf("    - [soft ] %s\n", p)
			}
		}
		for _, r := range w.Remotes {
			br := ""
			if r.Branch != "" {
				br = " branch=" + r.Branch
			}
			fmt.Printf("  Remote %-24s host=%s%s\n", r.FullSessionID, r.HostLabel, br)
			for _, p := range r.WritePaths {
				fmt.Printf("    - [write] %s\n", p)
			}
			for _, p := range r.SoftPaths {
				fmt.Printf("    - [soft ] %s\n", p)
			}
		}
		if len(w.DirtyFiles) > 0 {
			fmt.Printf("  DirtyFiles (%d, unmerged=%v):\n", len(w.DirtyFiles), w.DirtyUnmerged)
			for _, df := range w.DirtyFiles {
				if df.Scope == "unattributed" && (len(df.Owners) == 0 || (len(df.Owners) == 1 && df.Owners[0] == "unattributed")) {
					fmt.Printf("    - %-36s [unattributed]\n", df.Path)
				} else {
					fmt.Printf("    - %-36s [%-17s] owners=%s\n", df.Path, df.Scope, strings.Join(df.Owners, ", "))
				}
			}
		}
		if len(w.Notes) > 0 {
			fmt.Printf("  Notes (%d):\n", len(w.Notes))
			for _, n := range w.Notes {
				txt := n.Title
				if txt == "" {
					txt = n.Body
				}
				fmt.Printf("    - #%-3d [%-21s] %s: %s\n", n.Seq, n.Intent, n.FromSession, txt)
			}
		}
	}
}

func printWorkspaceLogPretty(raw []byte) {
	var res struct {
		WSKey   string `json:"ws_key"`
		HeadSeq uint64 `json:"head_seq"`
		Events  []struct {
			Seq         uint64   `json:"seq"`
			Kind        string   `json:"kind"`
			Intent      string   `json:"intent"`
			Title       string   `json:"title"`
			FromSession string   `json:"from_session"`
			FromHost    string   `json:"from_host"`
			ToSession   string   `json:"to_session"`
			Paths       []string `json:"paths"`
			Body        string   `json:"body"`
			Silent      bool     `json:"silent"`
		} `json:"events"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		fmt.Println(string(raw))
		return
	}
	fmt.Printf("Workspace log: %s (head=#%d, %d events)\n", res.WSKey, res.HeadSeq, len(res.Events))
	for _, ev := range res.Events {
		tag := ev.Kind
		if ev.Intent != "" {
			tag += "/" + ev.Intent
		}
		host := ev.FromHost
		if host == "" {
			host = "local"
		}
		route := ev.FromSession + "(" + host + ")"
		if ev.ToSession != "" {
			route += " -> " + ev.ToSession
		}
		extra := ""
		if len(ev.Paths) > 0 {
			extra = " [" + strings.Join(ev.Paths, ", ") + "]"
		}
		if ev.Silent {
			extra += " (silent)"
		}
		txt := ev.Body
		if ev.Title != "" && ev.Body != "" {
			txt = ev.Title + ": " + ev.Body
		} else if ev.Title != "" {
			txt = ev.Title
		}
		fmt.Printf("#%-3d [%-24s] %s%s — %s\n", ev.Seq, tag, route, extra, txt)
	}
}

func cmdExecTest(args []string) {
	exitCode, err := runExecTest(args, os.Stdout)
	if err != nil {
		fatalf("%v", err)
	}
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func cmdWorktree(args []string) {
	if err := runWorktree(args, os.Stdout); err != nil {
		fatalf("%v", err)
	}
}

func resolveExecAuthConfig(explicitToken string) (baseURL, execTok, defaultSwarmID string, err error) {
	envAuth, hasEnvAuth, envErr := activeconv.ParseExecAuthEnvelopeFromEnv(os.Getenv)
	if hasEnvAuth && envErr == nil {
		baseURL = strings.TrimSpace(envAuth.SidecarURL)
		execTok = strings.TrimSpace(envAuth.ExecToken)
		defaultSwarmID = strings.TrimSpace(envAuth.SwarmID)
	}
	if rawURL := strings.TrimSpace(os.Getenv(activeconv.EnvExecSidecarURL)); rawURL != "" {
		baseURL = rawURL
	}
	if rawTok := strings.TrimSpace(os.Getenv(execauth.EnvExecToken)); rawTok != "" {
		execTok = rawTok
	}
	if rawSwarm := strings.TrimSpace(os.Getenv(activeconv.EnvExecSwarmID)); rawSwarm != "" {
		defaultSwarmID = rawSwarm
	}
	if t := strings.TrimSpace(explicitToken); t != "" {
		execTok = t
	}
	if execTok == "" {
		return "", "", defaultSwarmID, fmt.Errorf("%s environment variable (or --exec-token) is required for signed CLI fallback", execauth.EnvExecToken)
	}
	if baseURL != "" {
		if !activeconv.IsLoopbackURL(baseURL) {
			return "", "", defaultSwarmID, fmt.Errorf("refusing non-loopback %s %q", activeconv.EnvExecSidecarURL, baseURL)
		}
		baseURL = strings.TrimRight(baseURL, "/")
		return baseURL, execTok, defaultSwarmID, nil
	}
	rt, rtErr := loadRuntime()
	if rtErr != nil {
		return "", "", defaultSwarmID, rtErr
	}
	return fmt.Sprintf("http://127.0.0.1:%d", rt.Port), execTok, defaultSwarmID, nil
}

func doAuthenticatedJSONRequest(client *http.Client, baseURL, sidecarToken, execToken, method, path string, body any) ([]byte, error) {
	if client == nil {
		client = dagHTTPClient
	}
	if !activeconv.IsLoopbackURL(baseURL) {
		return nil, fmt.Errorf("refusing non-loopback sidecar URL %q", baseURL)
	}
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, strings.TrimRight(baseURL, "/")+path, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(execToken) != "" {
		req.Header.Set(execauth.HeaderExecToken, execToken)
		req.Header.Set("Authorization", "Bearer "+execToken)
	} else if strings.TrimSpace(sidecarToken) != "" {
		req.Header.Set("X-Sidecar-Token", sidecarToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
	}
	return out, nil
}

type repeatedStringFlag []string

func (f *repeatedStringFlag) String() string { return strings.Join(*f, ",") }

func (f *repeatedStringFlag) Set(v string) error {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return errors.New("value must not be empty")
	}
	*f = append(*f, trimmed)
	return nil
}

func runExecTest(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("exec-test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	workspace := fs.String("workspace", "", "target workspace directory (defaults to current working directory)")
	timeoutSec := fs.Int("timeout", 0, "optional execution timeout in seconds")
	bypassCache := fs.Bool("bypass-cache", false, "force fresh execution instead of cached ExecutionReceipt")
	runClass := fs.String("run-class", "", "P2C run class (pure_pinned|fresh_independent|mutable_bounded|external_effect; omitted=fail-closed no reuse)")
	repetitionID := fs.String("repetition-id", "", "explicit repetition ID (forces isolated non-coalesced run)")
	scope := fs.String("scope", "", "isolation/authorization scope")
	principal := fs.String("principal", "", "caller principal override (must match verified identity)")
	policyDigest := fs.String("policy-digest", "", "optional policy digest for Authorizer")
	allowBoundedReuse := fs.Bool("allow-bounded-reuse", false, "allow TTL-bounded reuse for mutable_bounded")
	boundedValidity := fs.String("bounded-validity", "", "bounded reuse validity duration (e.g. 30s, 5m)")
	mutableInputs := fs.Bool("mutable-inputs", false, "declare inputs mutable (withholds reusable cache)")
	outputRelPath := fs.String("output-rel-path", "", "workspace-relative output artifact path to bind")
	execTokenFlag := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
	asJSON := fs.Bool("json", false, "output raw JSON")
	envFlags := make(kvFlags)
	fs.Var(envFlags, "env", "allowlisted environment variable KEY=VALUE (repeatable)")
	var generatedInputs, embeddedInputs, siblingModuleRoots, trustedRunners repeatedStringFlag
	fs.Var(&generatedInputs, "generated-input", "workspace-relative generated input path/glob (repeatable)")
	fs.Var(&embeddedInputs, "embedded-input", "workspace-relative embedded input path/glob (repeatable)")
	fs.Var(&siblingModuleRoots, "sibling-module-root", "local sibling module root directory (repeatable)")
	fs.Var(&trustedRunners, "trusted-runner", "allowed runner ID for receipt trust (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 1, fmt.Errorf("usage: dag-ctl exec-test [--workspace <dir>] [--timeout <sec>] [--run-class <class>] [--repetition-id <id>] [--scope <scope>] [--bypass-cache] [--env K=V] [--json] -- <cmd...>: %w", err)
	}
	argv := fs.Args()
	if len(argv) == 0 {
		return 1, errors.New("usage: dag-ctl exec-test [--workspace <dir>] [--timeout <sec>] [--run-class <class>] [--repetition-id <id>] [--scope <scope>] [--bypass-cache] [--env K=V] [--json] -- <cmd...>")
	}
	if bv := strings.TrimSpace(*boundedValidity); bv != "" {
		d, pErr := time.ParseDuration(bv)
		if pErr != nil || d < 0 {
			return 1, fmt.Errorf("invalid --bounded-validity duration %q", bv)
		}
	}

	wsDir := strings.TrimSpace(*workspace)
	if wsDir == "" {
		if wd, err := os.Getwd(); err == nil {
			wsDir = wd
		}
	}
	if strings.HasPrefix(wsDir, "file://") {
		if u, err := url.Parse(wsDir); err == nil && u.Path != "" {
			wsDir = u.Path
		} else {
			wsDir = strings.TrimPrefix(wsDir, "file://")
		}
	} else if wsDir != "" {
		if abs, err := filepath.Abs(wsDir); err == nil {
			wsDir = abs
		}
	}

	payload := map[string]any{
		"workspace_dir": wsDir,
		"argv":          argv,
		"bypass_cache":  *bypassCache,
	}
	if len(envFlags) > 0 {
		payload["env"] = map[string]string(envFlags)
	}
	if *timeoutSec > 0 {
		payload["timeout_ms"] = int64(*timeoutSec) * 1000
		payload["timeout_seconds"] = *timeoutSec
	}
	if rc := strings.TrimSpace(*runClass); rc != "" {
		payload["run_class"] = rc
	}
	if rep := strings.TrimSpace(*repetitionID); rep != "" {
		payload["repetition_id"] = rep
	}
	if sc := strings.TrimSpace(*scope); sc != "" {
		payload["scope"] = sc
	}
	if pr := strings.TrimSpace(*principal); pr != "" {
		payload["principal"] = pr
	}
	if pd := strings.TrimSpace(*policyDigest); pd != "" {
		payload["policy_digest"] = pd
	}
	if len(generatedInputs) > 0 {
		payload["generated_inputs"] = []string(generatedInputs)
	}
	if len(embeddedInputs) > 0 {
		payload["embedded_inputs"] = []string(embeddedInputs)
	}
	if len(siblingModuleRoots) > 0 {
		payload["sibling_module_roots"] = []string(siblingModuleRoots)
	}
	if len(trustedRunners) > 0 {
		payload["trusted_runners"] = []string(trustedRunners)
	}
	if *allowBoundedReuse {
		payload["allow_bounded_reuse"] = true
	}
	if bv := strings.TrimSpace(*boundedValidity); bv != "" {
		payload["bounded_validity"] = bv
	}
	if *mutableInputs {
		payload["mutable_inputs"] = true
	}
	if outRel := strings.TrimSpace(*outputRelPath); outRel != "" {
		payload["output_rel_path"] = outRel
	}

	var raw []byte
	var err error
	hasExec := strings.TrimSpace(*execTokenFlag) != "" ||
		strings.TrimSpace(os.Getenv(execauth.EnvExecToken)) != "" ||
		strings.TrimSpace(os.Getenv(activeconv.EnvExecAuthEnvelope)) != ""
	if hasExec {
		baseURL, execTok, _, cfgErr := resolveExecAuthConfig(*execTokenFlag)
		if cfgErr != nil {
			return 1, cfgErr
		}
		raw, err = doAuthenticatedJSONRequest(dagVerifyHTTPClient, baseURL, "", execTok, http.MethodPost, "/api/verify/run", payload)
	} else {
		rt, rtErr := loadRuntime()
		if rtErr != nil {
			return 1, rtErr
		}
		baseURL := fmt.Sprintf("http://127.0.0.1:%d", rt.Port)
		raw, err = doAuthenticatedJSONRequest(dagVerifyHTTPClient, baseURL, rt.Token, "", http.MethodPost, "/api/verify/run", payload)
	}
	if err != nil {
		return 1, err
	}

	var res buildbroker.RunResult
	if uErr := json.Unmarshal(raw, &res); uErr != nil {
		return 1, fmt.Errorf("decode /api/verify/run response: %w", uErr)
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return res.Receipt.ExitCode, nil
	}
	status := "PASS"
	if res.Receipt.ExitCode != 0 {
		status = fmt.Sprintf("EXIT_%d", res.Receipt.ExitCode)
	}
	fmt.Fprintf(stdout, "BuildBroker [%s]: %s (exit=%d, duration=%dms, cache_hit=%t, coalesced=%t, cap=%d)\n",
		status, strings.Join(res.Receipt.CommandArgv, " "), res.Receipt.ExitCode, res.Receipt.DurationMs,
		res.CacheHit, res.Coalesced, res.EffectiveCap)
	fmt.Fprintf(stdout, "Receipt: runner=%s tree=%s stdout=%s sig=%s\n",
		res.Receipt.RunnerID, shortStr(res.Receipt.TreeSHA256, 12), shortStr(res.Receipt.StdoutSHA256, 12),
		shortStr(hex.EncodeToString(res.Receipt.Signature), 16))
	if res.Receipt.StdoutTail != "" {
		fmt.Fprint(stdout, res.Receipt.StdoutTail)
		if !strings.HasSuffix(res.Receipt.StdoutTail, "\n") {
			fmt.Fprintln(stdout)
		}
	}
	return res.Receipt.ExitCode, nil
}

func runWorktree(args []string, stdout io.Writer) error {
	if len(args) < 1 {
		return errors.New("usage: dag-ctl worktree <list|prune> [flags]")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list":
		fs := flag.NewFlagSet("worktree list", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(rest); err != nil {
			return fmt.Errorf("usage: dag-ctl worktree list [--json]: %w", err)
		}
		raw, err := apiRequest(http.MethodGet, "/api/worktrees", nil)
		if err != nil {
			return err
		}
		if *asJSON {
			writePrettyJSON(stdout, raw)
			return nil
		}
		printWorktreesPretty(stdout, raw)
		return nil

	case "prune":
		fs := flag.NewFlagSet("worktree prune", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		dryRun := fs.Bool("dry-run", false, "report prunable worktrees without deleting")
		force := fs.Bool("force", false, "force-prune dirty or unmerged orphan worktrees")
		maxAge := fs.String("max-age", "", "optional minimum age duration (e.g. 24h, 30m)")
		maxAgeSec := fs.Int("max-age-seconds", 0, "optional minimum age in seconds")
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(rest); err != nil {
			return fmt.Errorf("usage: dag-ctl worktree prune [--dry-run] [--force] [--max-age <dur>] [--json]: %w", err)
		}
		body := map[string]any{
			"dry_run": *dryRun,
			"force":   *force,
		}
		if s := strings.TrimSpace(*maxAge); s != "" {
			d, pErr := time.ParseDuration(s)
			if pErr != nil || d < 0 {
				return fmt.Errorf("invalid --max-age %q", s)
			}
			body["max_age"] = s
			body["max_age_seconds"] = int(d / time.Second)
		} else if *maxAgeSec > 0 {
			body["max_age_seconds"] = *maxAgeSec
		}
		raw, err := apiRequest(http.MethodPost, "/api/worktrees/prune", body)
		if err != nil {
			return err
		}
		if *asJSON {
			writePrettyJSON(stdout, raw)
			return nil
		}
		printWorktreePrunePretty(stdout, raw, *dryRun)
		return nil

	default:
		return fmt.Errorf("unknown worktree subcommand %q (want list|prune)", sub)
	}
}

func printWorktreesPretty(w io.Writer, raw []byte) {
	var resp struct {
		Worktrees      []worktree.WorktreeEntry `json:"worktrees"`
		Count          int                      `json:"count"`
		ActiveSwarmIDs []string                 `json:"active_swarm_ids"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		fmt.Fprintln(w, string(raw))
		return
	}
	if len(resp.Worktrees) == 0 {
		fmt.Fprintln(w, "No managed worktrees found.")
		return
	}
	activeSet := make(map[string]bool, len(resp.ActiveSwarmIDs))
	for _, id := range resp.ActiveSwarmIDs {
		activeSet[id] = true
	}
	fmt.Fprintf(w, "Worktrees (%d):\n", len(resp.Worktrees))
	for _, wt := range resp.Worktrees {
		var flags []string
		if activeSet[wt.SwarmID] {
			flags = append(flags, "active")
		} else if wt.Orphan {
			flags = append(flags, "orphan")
		}
		if !wt.Exists {
			flags = append(flags, "missing")
		} else {
			if wt.Dirty {
				flags = append(flags, "dirty")
			} else {
				flags = append(flags, "clean")
			}
			if wt.Merged {
				flags = append(flags, "merged")
			} else {
				flags = append(flags, "unmerged")
			}
		}
		if wt.InspectErr != "" {
			flags = append(flags, "err="+wt.InspectErr)
		}
		fmt.Fprintf(w, "- %-28s member=%-14s branch=%-28s [%s] %s\n",
			nonEmptyStr(wt.SwarmID, "-"), nonEmptyStr(wt.MemberName, "-"), nonEmptyStr(wt.Info.Branch, "-"),
			strings.Join(flags, ","), wt.Info.Path)
	}
}

func printWorktreePrunePretty(w io.Writer, raw []byte, dryRun bool) {
	var res worktree.PruneResult
	if err := json.Unmarshal(raw, &res); err != nil {
		fmt.Fprintln(w, string(raw))
		return
	}
	mode := "Prune"
	if dryRun {
		mode = "Prune (dry-run)"
	}
	fmt.Fprintf(w, "%s: pruned=%d stale_meta=%d empty_dirs=%d skipped_active=%d skipped_recent=%d skipped_dirty=%d skipped_unmerged=%d skipped_children=%d skipped_errors=%d\n",
		mode, len(res.Pruned), len(res.StaleMetaRemoved), len(res.EmptyDirsRemoved),
		len(res.SkippedActive), len(res.SkippedRecent), len(res.SkippedDirty),
		len(res.SkippedUnmerged), len(res.SkippedHasChildren), len(res.SkippedErrors))
	for _, p := range res.Pruned {
		fmt.Fprintf(w, "  - pruned: %s\n", p)
	}
	for _, p := range res.StaleMetaRemoved {
		fmt.Fprintf(w, "  - stale_meta: %s\n", p)
	}
	for _, p := range res.EmptyDirsRemoved {
		fmt.Fprintf(w, "  - empty_dir: %s\n", p)
	}
}
