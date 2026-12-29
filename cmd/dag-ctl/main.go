package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/fidescli"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

type kvFlags map[string]string

func (k kvFlags) String() string { return fmt.Sprintf("%v", map[string]string(k)) }
func (k kvFlags) Set(v string) error {
	parts := strings.SplitN(v, "=", 2)
	if len(parts) != 2 {
		return fmt.Errorf("expected key=value, got %q", v)
	}
	k[strings.TrimSpace(parts[0])] = parts[1]
	return nil
}

type strSlice []string

func (s *strSlice) String() string { return strings.Join(*s, ",") }
func (s *strSlice) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func registerProfileHostAliases() {
	p := modelprofile.Active()
	if len(p.HostAliases) == 0 {
		return
	}
	keys := make([]string, 0, len(p.HostAliases))
	for k := range p.HostAliases {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, alias := range keys {
		trimmedAlias := strings.TrimSpace(alias)
		canonical := strings.TrimSpace(p.HostAliases[alias])
		if trimmedAlias == "" || canonical == "" {
			continue
		}
		dataDir := strings.TrimSpace(p.HostDataDirs[alias])
		if dataDir == "" {
			dataDir = strings.TrimSpace(p.HostDataDirs[strings.ToLower(trimmedAlias)])
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Fprintf(os.Stderr, "[dag-ctl] warning: skip invalid modelprofile daemon host alias %q -> %q: %v\n", trimmedAlias, canonical, r)
				}
			}()
			daemon.RegisterHostAlias(trimmedAlias, canonical, dataDir)
		}()
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Fprintf(os.Stderr, "[dag-ctl] warning: skip invalid modelprofile harness host alias %q -> %q: %v\n", trimmedAlias, canonical, r)
				}
			}()
			harness.RegisterAlias(trimmedAlias, canonical)
		}()
	}
}

func main() {
	registerProfileHostAliases()
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}
	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "--version", "-version", "version":
		fmt.Printf("dag-ctl %s\n", activeconv.BinaryVersion)
	case "validate":
		cmdValidate(args)
	case "health":
		mustPrintJSON(apiRequest("GET", "/api/health", nil))
	case "models":
		mustPrintJSON(apiRequest("GET", "/api/models", nil))
	case "agents":
		if err := cmdAgents(args, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "recording":
		if err := cmdRecording(args, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "list":
		cmdList(args)
	case "standing":
		if err := fidescli.RunWithSigner(args, os.Stdout, acceptSwarmBinding); err != nil {
			fatalf("%v", err)
		}
	case "discover", "aggregate", "reproduce":
		if err := runCooperation(cmd, args, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "recheck":
		cmdRecheck(args)
	case "runs":
		mustPrintJSON(apiRequest("GET", "/api/runs", nil))
	case "run":
		cmdRun(args)
	case "status":
		cmdStatus(args)
	case "cancel":
		cmdSimpleRunAction("cancel", args)
	case "resume":
		cmdResume(args)
	case "swarm":
		cmdSwarm(args)
	case "jev":
		cmdJev(args)
	case "exp":
		cmdExp(args)
	case "workspace":
		cmdWorkspace(args)
	case "exec-test":
		cmdExecTest(args)
	case "worktree":
		cmdWorktree(args)
	case "hygiene":
		cmdHygiene(args)
	case "daemon":
		cmdDaemon(args)
	case "memoria":
		if err := cmdMemoria(args, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "inbox":
		if err := cmdInbox(args, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "posta":
		if err := cmdPosta(args, os.Stdin, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "context-serve":
		cmdContextServe(args)
	case "export":
		cmdExport(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: dag-ctl <command> [flags]

Commands:
  health                                 Check dag-runner sidecar & LS health
  models                                 List models available from the active host
  agents [--all] [--json] [--search term]  Show defaults or search installed profiles
  recording --swarm ID --key-out PATH [--instructions] [--private]
                                         Allow selected Fari traffic and create a new recording key
  recording --ada-agents --private --key-out PATH
                                         Allow private turns on local agents receivers using -listen
  recording --ada-agents --off           Disable Ada agent recording and retain history
  recording --swarm ID --off             Disable recording without deleting the key or history
  list [--json]                          List available DAG pipelines
  validate <file.yaml>                   Validate DAG topology, sub-DAGs & models
  run <pipeline_id_or_path> [flags]      Start a DAG run
      --input key=val                    Pipeline input (repeatable)
      --workspace file:///path           Workspace URI (repeatable)
      --wait                             Block until run completes
      --json                             Print raw JSON
  discover --input FILE                  Rank signed Forum listings under local policy
  standing keygen|propose|accept|attest  Create Fides credentials and checkpoints
      accept --swarm ID --member NAME    Countersign with a local worker vault
  standing compute|verify --pins FILE --proofs FILE
                                         Summarize or verify disclosed Fides outcomes offline
      --standing FILE | --publication FILE
                                         Verify an unsigned standing or signed publication
      --appeal FILE --plan FILE          Optional appeal proof and signed goal plan
      --binding FILE --attestation FILE  Link worker identities or check an inventory
  aggregate --input FILE                 Verify and combine signed Concordia summaries
  reproduce --policy FILE [--dir DIR]    Stage a signed Testis request or check both builds
      --evidence FILE --owner FILE --witness FILE
  recheck --graph FILE --bindings FILE   Run stale Vestigium claims in dependency order
      --plan                             Preview affected claims offline
      --watch [--interval 5s]            Watch for revisions and expiry until interrupted
      --timeout DURATION                 Optional deadline per pipeline
  runs                                   List past and active DAG runs
  status <run_id> [--json]               Inspect a run's live node statuses & outputs
  cancel <run_id>                        Cancel a running DAG
  resume <run_id> [--wait]               Resume a failed/cancelled run from checkpoint
  swarm list [--json]                    List interactive Nexum Swarms
  swarm status <swarm_id> [--json]       Inspect members, Nexum tasks, Accords, and store stats
  swarm quota <swarm_id> [--json]        Inspect shared model quotas and resets (--since earlier.json)
  swarm routing <swarm_id> [--json] [--decline <decision_id>]
                                         Inspect routing candidates, requirements, blockers & observations
  swarm stats <swarm_id> [--json]        Inspect Nexum Store.Stats(), ShardedGoalStore, Consensus & DiscoverGoal telemetry
  swarm board <swarm_id> [--since N]     Read the unified Two-Plane Swarm Board
  swarm tree <swarm_id> [--json]         Inspect nested swarm hierarchy & budget
  swarm verify [--recursive] <id> [--raw] [--pretty] Verify Nexum v3 proofs, CausalSoD, EpochChain & tallies
  swarm prune <child_id> [--reason R]    Prune a child swarm branch (--keep-partial=true)
  swarm finish <swarm_id> [--status S]   Mark a Nexum Swarm completed or cancelled (--kill-members, --force)
  swarm work-report --task T (--file F|--content C) [flags]
                                         Signed NECTERE_EXEC_TOKEN fallback for nex_work_report
  swarm wait [--swarm ID] [--wake-mode M]
                                         Signed NECTERE_EXEC_TOKEN fallback for nex_wait
  swarm blackboard-put --kind K --domain D --title T (--body B|--file F)
                                         Signed NECTERE_EXEC_TOKEN fallback for nex_blackboard_put
  swarm board-post (--text T|--file F) [flags]
                                         Signed NECTERE_EXEC_TOKEN fallback for nex_board_post
  swarm witness-review --task T (--assessment A|--file F) [--dissent]
                                         Signed NECTERE_EXEC_TOKEN fallback for nex_witness_review
  swarm graphs [--top N] [--mutations] [--json]
                                         Inspect swarm DAG topology & mid-flight mutation leaderboard
  jev report [--experiment ID] [--disagreements N] [--source all|live|replay] [--json]
                                         Print Jev Beyond Decisions Keep/Tune/Toss scorecard
  jev replay [--swarms-dir DIR] [--experiments CSV] [--limit N] [--model M] [--ab-model M] [--dry-run] [--json]
                                         Replay historical swarms through Jev shadow decision hooks
  jev policy [show|set|reset] [flags] [--json]
                                         Inspect or hot-reload live dag-runner taper & compact policies
  exp <list|create|status|set|pause|resume|kill|graduate|evaluate|epoch> [flags]
                                         Manage layered experiments, sequential evaluation, and runtime epochs
  exec-test [--workspace DIR] [--timeout S] [--bypass-cache] [--env K=V] [--json] -- <cmd...>
                                         Run a fail-closed BuildBroker verification command (POST /api/verify/run)
  worktree list [--json]                 List managed git worktrees (GET /api/worktrees)
  worktree prune [--dry-run] [--force] [--max-age DUR] [--json]
                                         Prune orphan git worktrees (POST /api/worktrees/prune)
  hygiene status [--json]                Print the host hygiene census (Go cache, Go temp dirs, scratch roots)
  hygiene scan [--class C,..] [--json]   Run the census as you and write the shard
  hygiene reclaim [--class C,..] [--dry-run]
                                         Trim/reap under one lock with an audit line per action
  hygiene report [--since 7d] [--json]   Scorecard of what each rule removed or would remove
  hygiene doctor                         Check host settings and print fixes (changes nothing)
  hygiene doctor --history [--peer NUMBER] [--origin NUMBER] [--json]
                                         Preview shared history access from the local environment
  workspace status [--ws <path>] [--json]              Inspect active Peer Workspace Bus sessions & leases
  workspace log [--ws <path>] [--since N] [--limit N]  Read Peer Workspace Bus events
  workspace send --ws <path> --to <peer> [--intent I] --text "..."   Send a Peer Workspace Bus message
  daemon <start|status|stop|url> [--host auto|antigravity|codex|cursor] [--json]
                                         Manage self-hosted Nectere daemon (dag-runner) lifecycle
  memoria metrics [--since 24h] [--json] Query durable Memoria daemon & root metrics via running daemon
  memoria impact [--json]                Query process-local Memoria impact counters via running daemon
  inbox list [--swarm ID] [--status S] [--include-answered] [--json]
                                         List unified cross-swarm inbox questions
  inbox show <id> [--swarm ID] [--json]  Show a single unified inbox question and revision
  inbox answer <id> --swarm ID --revision R --answer "..." [--json]
                                         Answer a question with an optimistic revision guard
  inbox invitations list|show|open|decide|continue
                                         Review sealed Posta invitations; list and show never open them
  posta contacts|invite|outbox|sync|status|receive
                                         Manage opt-in Posta contacts and mail; invite queues, sync sends
  context-serve                          Serve @nectere ContextProviderService over stdio JSON-RPC 2.0
  export <--html|--validate|--repro|--demo> [flags] [files...]
                                         Validate agent-report/v1 audits (-no-duplicates, -strict-events, -at) or render offline strict-CSP HTML`)
}

func cmdValidate(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl validate <file.yaml>")
		os.Exit(1)
	}
	abs, err := filepath.Abs(args[0])
	if err != nil {
		fatalf("%v", err)
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		fatalf("%v", err)
	}
	// Try sidecar validation first (checks live model resolution too), fall back to offline schema validation.
	if _, rtErr := loadRuntime(); rtErr == nil {
		out, err := apiRequest("POST", "/api/pipelines/validate", map[string]any{
			"yaml":        string(raw),
			"source_path": abs,
		})
		if err == nil {
			mustPrintJSON(out, nil)
			var check struct {
				Valid bool `json:"valid"`
			}
			_ = json.Unmarshal(out, &check)
			if !check.Valid {
				os.Exit(1)
			}
			return
		}
	}
	plan, err := schema.LoadFile(abs)
	if err != nil {
		fatalf("INVALID: %v", err)
	}
	fmt.Printf("VALID (offline): pipeline=%q nodes=%d layers=%d topo=%s\n",
		plan.Pipeline.Name, len(plan.Pipeline.Nodes), len(plan.Layers), strings.Join(plan.TopoOrder, " -> "))
	for _, w := range plan.Warnings {
		fmt.Printf("WARNING: %s\n", w)
	}
}

func cmdList(args []string) {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "output JSON")
	_ = fs.Parse(args)
	raw, err := apiRequest("GET", "/api/pipelines", nil)
	if err != nil {
		fatalf("%v", err)
	}
	if *asJSON {
		mustPrintJSON(raw, nil)
		return
	}
	var resp struct {
		Pipelines []struct {
			ID          string `json:"id"`
			Name        string `json:"name"`
			Description string `json:"description"`
			Source      string `json:"source"`
			ParseError  string `json:"parse_error"`
		} `json:"pipelines"`
	}
	_ = json.Unmarshal(raw, &resp)
	for _, p := range resp.Pipelines {
		status := p.Source
		if p.ParseError != "" {
			status += " [ERROR: " + p.ParseError + "]"
		}
		fmt.Printf("- %-28s (%s) — %s\n", p.ID, status, p.Description)
	}
}

func cmdRun(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl run <pipeline_id_or_path> [--input k=v] [--workspace uri] [--wait] [--json]")
		os.Exit(1)
	}
	target := args[0]
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	inputs := make(kvFlags)
	var workspaces strSlice
	wait := fs.Bool("wait", false, "wait until completion")
	asJSON := fs.Bool("json", false, "output JSON")
	fs.Var(inputs, "input", "input key=value (repeatable)")
	fs.Var(&workspaces, "workspace", "workspace path or file:// URI")
	_ = fs.Parse(args[1:])

	wsURIs := make([]string, 0, len(workspaces))
	for _, w := range workspaces {
		if !strings.HasPrefix(w, "file://") {
			if abs, err := filepath.Abs(w); err == nil {
				w = (&url.URL{Scheme: "file", Path: abs}).String()
			}
		}
		wsURIs = append(wsURIs, w)
	}

	reqBody := map[string]any{
		"inputs":         map[string]string(inputs),
		"workspace_uris": wsURIs,
	}
	if info, err := os.Stat(target); err == nil && !info.IsDir() {
		abs, _ := filepath.Abs(target)
		reqBody["pipeline_path"] = abs
	} else {
		reqBody["pipeline_id"] = target
	}

	raw, err := apiRequest("POST", "/api/runs", reqBody)
	if err != nil {
		fatalf("%v", err)
	}
	var startResp struct {
		Run struct {
			RunID  string `json:"run_id"`
			Status string `json:"status"`
		} `json:"run"`
	}
	_ = json.Unmarshal(raw, &startResp)
	if !*wait {
		if *asJSON {
			mustPrintJSON(raw, nil)
		} else {
			fmt.Printf("Started DAG run %s (status=%s)\n", startResp.Run.RunID, startResp.Run.Status)
		}
		return
	}
	waitForRun(startResp.Run.RunID, *asJSON)
}

func cmdStatus(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl status <run_id> [--json]")
		os.Exit(1)
	}
	runID := args[0]
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "output JSON")
	_ = fs.Parse(args[1:])

	raw, err := apiRequest("GET", "/api/runs/"+runID, nil)
	if err != nil {
		fatalf("%v", err)
	}
	if *asJSON {
		mustPrintJSON(raw, nil)
		return
	}
	printRunPretty(raw)
}

func cmdSimpleRunAction(action string, args []string) {
	if len(args) < 1 {
		fmt.Fprintf(os.Stderr, "usage: dag-ctl %s <run_id>\n", action)
		os.Exit(1)
	}
	raw, err := apiRequest("POST", "/api/runs/"+args[0]+"/"+action, map[string]any{})
	if err != nil {
		fatalf("%v", err)
	}
	mustPrintJSON(raw, nil)
}

func cmdResume(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl resume <run_id> [--wait] [--json]")
		os.Exit(1)
	}
	runID := args[0]
	fs := flag.NewFlagSet("resume", flag.ExitOnError)
	wait := fs.Bool("wait", false, "wait until completion")
	asJSON := fs.Bool("json", false, "output JSON")
	_ = fs.Parse(args[1:])

	raw, err := apiRequest("POST", "/api/runs/"+runID+"/resume", map[string]any{})
	if err != nil {
		fatalf("%v", err)
	}
	if !*wait {
		mustPrintJSON(raw, nil)
		return
	}
	waitForRun(runID, *asJSON)
}

func waitForRun(runID string, asJSON bool) {
	handleRunPayload := func(raw []byte) bool {
		var resp struct {
			Run struct {
				Status string `json:"status"`
			} `json:"run"`
		}
		_ = json.Unmarshal(raw, &resp)
		st := resp.Run.Status
		if st == "completed" || st == "failed" || st == "cancelled" {
			if asJSON {
				mustPrintJSON(raw, nil)
			} else {
				printRunPretty(raw)
			}
			if st != "completed" {
				os.Exit(1)
			}
			return true
		}
		return false
	}

	rt, err := loadRuntime()
	if err != nil {
		fatalf("%v", err)
	}
	raw, err := apiRequestWithRuntime(rt, "GET", "/api/runs/"+runID, nil)
	if err != nil {
		fatalf("%v", err)
	}
	if handleRunPayload(raw) {
		return
	}

	backoff := 250 * time.Millisecond
	for {
		terminal, sseErr := waitForRunSSE(rt, runID, func() bool {
			rawNow, err := apiRequestWithRuntime(rt, "GET", "/api/runs/"+runID, nil)
			if err != nil {
				return false
			}
			return handleRunPayload(rawNow)
		})
		if terminal {
			return
		}
		if rtNow, dErr := loadRuntime(); dErr == nil && rtNow != nil {
			rt = rtNow
		}
		raw, err := apiRequestWithRuntime(rt, "GET", "/api/runs/"+runID, nil)
		if err != nil {
			fatalf("%v", err)
		}
		if handleRunPayload(raw) {
			return
		}
		if sseErr != nil {
			time.Sleep(backoff)
			if backoff < 2*time.Second {
				backoff *= 2
				if backoff > 2*time.Second {
					backoff = 2 * time.Second
				}
			}
		} else {
			backoff = 250 * time.Millisecond
		}
	}
}

func waitForRunSSE(rt *mcp.RuntimeInfo, runID string, onOpenCheck func() bool) (bool, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sseURL := fmt.Sprintf("http://127.0.0.1:%d/api/events?run_id=%s", rt.Port, url.QueryEscape(runID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sseURL, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("X-Sidecar-Token", rt.Token)

	resp, err := dagSSEClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("SSE HTTP %d", resp.StatusCode)
	}

	// Re-check immediately after SSE stream opens so completions between the
	// initial GET and SSE subscribe never stall the wait.
	if onOpenCheck != nil && onOpenCheck() {
		return true, nil
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	var curEvent string
	var dataBuf strings.Builder
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if dataBuf.Len() > 0 {
				var ev struct {
					RunID  string `json:"run_id"`
					Status string `json:"status"`
				}
				if json.Unmarshal([]byte(dataBuf.String()), &ev) == nil &&
					(ev.RunID == "" || ev.RunID == runID) &&
					(curEvent == "" || curEvent == "run") &&
					(ev.Status == "completed" || ev.Status == "failed" || ev.Status == "cancelled") {
					return false, nil
				}
			}
			curEvent = ""
			dataBuf.Reset()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		}
		if strings.HasPrefix(line, "data:") {
			chunk := strings.TrimPrefix(line, "data:")
			chunk = strings.TrimPrefix(chunk, " ")
			if dataBuf.Len() > 0 {
				dataBuf.WriteByte('\n')
			}
			dataBuf.WriteString(chunk)
		}
	}
	if err := scanner.Err(); err != nil {
		return false, err
	}
	return false, nil
}

func printRunPretty(raw []byte) {
	var resp struct {
		Run struct {
			RunID             string `json:"run_id"`
			PipelineName      string `json:"pipeline_name"`
			Status            string `json:"status"`
			Error             string `json:"error"`
			NexumGoalID       string `json:"nexum_goal_id"`
			CoordinatorConvID string `json:"coordinator_conversation_id"`
			Nodes             map[string]struct {
				ID             string `json:"id"`
				Status         string `json:"status"`
				Outcome        string `json:"outcome"`
				ModelLabel     string `json:"model_label"`
				ConversationID string `json:"conversation_id"`
				HandoffDigest  string `json:"handoff_digest"`
				Turns          int    `json:"turns"`
				Error          string `json:"error"`
			} `json:"nodes"`
			Layers [][]string `json:"layers"`
		} `json:"run"`
	}
	_ = json.Unmarshal(raw, &resp)
	r := resp.Run
	fmt.Printf("Run: %s | Pipeline: %s | Status: %s\n", r.RunID, r.PipelineName, r.Status)
	if r.NexumGoalID != "" {
		fmt.Printf("Nexum GoalID: %s\n", r.NexumGoalID)
	}
	if r.CoordinatorConvID != "" {
		fmt.Printf("Coordinator Conv: %s\n", r.CoordinatorConvID)
	}
	if r.Error != "" {
		fmt.Printf("Error: %s\n", r.Error)
	}
	for _, layer := range r.Layers {
		for _, id := range layer {
			n := r.Nodes[id]
			digest := n.HandoffDigest
			if len(digest) > 12 {
				digest = digest[:12]
			}
			fmt.Printf("  %-24s status=%-9s outcome=%-10s model=%-26s conv=%-12s turns=%d digest=%s",
				id, n.Status, n.Outcome, n.ModelLabel, shortStr(n.ConversationID, 12), n.Turns, digest)
			if n.Error != "" {
				fmt.Printf(" err=%s", n.Error)
			}
			fmt.Println()
		}
	}
}

func nonEmptyStr(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

var (
	dagHTTPTransport = &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
	}
	dagHTTPClient = &http.Client{
		Transport: dagHTTPTransport,
		Timeout:   180 * time.Second,
	}
	dagVerifyHTTPClient = &http.Client{
		Transport: dagHTTPTransport,
		Timeout:   16 * time.Minute,
	}
	dagSSEClient = &http.Client{
		Transport: dagHTTPTransport,
	}
)

func loadRuntime() (*mcp.RuntimeInfo, error) {
	rt, _, err := mcp.DiscoverRuntime()
	if err != nil {
		return nil, fmt.Errorf("discover dag-runner runtime (is the nectere / Nectere plugin enabled?): %w", err)
	}
	return rt, nil
}

func apiRequest(method, path string, body any) ([]byte, error) {
	rt, err := loadRuntime()
	if err != nil {
		return nil, err
	}
	return apiRequestWithRuntime(rt, method, path, body)
}

func apiRequestWithRuntime(rt *mcp.RuntimeInfo, method, path string, body any) ([]byte, error) {
	return sidecarRequest(context.Background(), dagHTTPClient, rt, method, path, body)
}

func sidecarRequest(ctx context.Context, client *http.Client, rt *mcp.RuntimeInfo, method, path string, body any) ([]byte, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, path), rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Sidecar-Token", rt.Token)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, (16<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(out) > 16<<20 {
		return nil, errors.New("sidecar response exceeds 16 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
	}
	return out, nil
}

func mustPrintJSON(raw []byte, err error) {
	if err != nil {
		fatalf("%v", err)
	}
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") == nil {
		fmt.Println(pretty.String())
		return
	}
	fmt.Println(string(raw))
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(1)
}

func writePrettyJSON(w io.Writer, raw []byte) {
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") == nil {
		fmt.Fprintln(w, pretty.String())
		return
	}
	fmt.Fprintln(w, string(raw))
}
