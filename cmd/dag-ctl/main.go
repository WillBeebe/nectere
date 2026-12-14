package main

import (
	"bufio"
	"bytes"
	"context"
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
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/daemon"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/fidescli"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/internal/worktree"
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
	case "workspace":
		cmdWorkspace(args)
	case "exec-test":
		cmdExecTest(args)
	case "worktree":
		cmdWorktree(args)
	case "daemon":
		cmdDaemon(args)
	case "context-serve":
		cmdContextServe(args)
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
  swarm stats <swarm_id> [--json]        Inspect Nexum Store.Stats(), ShardedGoalStore, Consensus & DiscoverGoal telemetry
  swarm board <swarm_id> [--since N]     Read the unified Two-Plane Swarm Board
  swarm tree <swarm_id> [--json]         Inspect nested swarm hierarchy & budget
  swarm verify [--recursive] <id> [--raw] [--pretty] Verify Nexum v2+v3 proofs, CausalSoD, EpochChain & tallies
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
  exec-test [--workspace DIR] [--timeout S] [--bypass-cache] [--env K=V] [--json] -- <cmd...>
                                         Run a fail-closed BuildBroker verification command (POST /api/verify/run)
  worktree list [--json]                 List managed git worktrees (GET /api/worktrees)
  worktree prune [--dry-run] [--force] [--max-age DUR] [--json]
                                         Prune orphan git worktrees (POST /api/worktrees/prune)
  workspace status [--ws <path>] [--json]              Inspect active Peer Workspace Bus sessions & leases
  workspace log [--ws <path>] [--since N] [--limit N]  Read Peer Workspace Bus events
  workspace send --ws <path> --to <peer> [--intent I] --text "..."   Send a Peer Workspace Bus message
  daemon <start|status|stop|url> [--host auto|antigravity|codex|cursor] [--json]
                                         Manage self-hosted Nectere daemon (dag-runner) lifecycle
  context-serve                          Serve @nectere ContextProviderService over stdio JSON-RPC 2.0`)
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

func cmdSwarm(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl swarm <list|status|quota|stats|board|tree|verify|prune|finish|graphs|work-report|wait|blackboard-put|board-post|witness-review> ...")
		os.Exit(1)
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list":
		fs := flag.NewFlagSet("swarm list", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest)
		raw, err := apiRequest("GET", "/api/swarms", nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		var resp struct {
			Swarms []struct {
				SwarmID      string         `json:"swarm_id"`
				Title        string         `json:"title"`
				Status       string         `json:"status"`
				BoardSeq     uint64         `json:"board_seq"`
				MemberCount  int            `json:"member_count"`
				TaskCount    int            `json:"task_count"`
				TotalAccords int            `json:"total_accords"`
				Members      map[string]any `json:"members"`
				Tasks        map[string]any `json:"tasks"`
				Accords      map[string]any `json:"accords"`
				NexumGoalID  string         `json:"nexum_goal_id"`
			} `json:"swarms"`
		}
		_ = json.Unmarshal(raw, &resp)
		if len(resp.Swarms) == 0 {
			fmt.Println("No Nexum Swarms recorded yet.")
			return
		}
		for _, sw := range resp.Swarms {
			mCount := sw.MemberCount
			if mCount == 0 && len(sw.Members) > 0 {
				mCount = len(sw.Members)
			}
			tCount := sw.TaskCount
			if tCount == 0 && len(sw.Tasks) > 0 {
				tCount = len(sw.Tasks)
			}
			aCount := sw.TotalAccords
			if aCount == 0 && len(sw.Accords) > 0 {
				aCount = len(sw.Accords)
			}
			fmt.Printf("- %-24s [%-9s] %-32s members=%d tasks=%d accords=%d board=#%d goal=%s\n",
				sw.SwarmID, sw.Status, sw.Title, mCount, tCount, aCount, sw.BoardSeq, shortStr(sw.NexumGoalID, 12))
		}
	case "status":
		if len(rest) < 1 {
			fatalf("usage: dag-ctl swarm status <swarm_id> [--json]")
		}
		id := rest[0]
		fs := flag.NewFlagSet("swarm status", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest[1:])
		raw, err := apiRequest("GET", "/api/swarms/"+id, nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		printSwarmPretty(raw)
		if statsRaw, err := apiRequest("GET", "/api/swarms/"+id+"/stats", nil); err == nil {
			printSwarmStatsPretty(statsRaw)
		}
	case "quota":
		if err := cmdSwarmQuota(rest, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "stats":
		if len(rest) < 1 {
			fatalf("usage: dag-ctl swarm stats <swarm_id> [--json]")
		}
		id := rest[0]
		fs := flag.NewFlagSet("swarm stats", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest[1:])
		raw, err := apiRequest("GET", "/api/swarms/"+id+"/stats", nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		printSwarmStatsPretty(raw)
	case "board":
		if len(rest) < 1 {
			fatalf("usage: dag-ctl swarm board <swarm_id> [--since N] [--json]")
		}
		id := rest[0]
		fs := flag.NewFlagSet("swarm board", flag.ExitOnError)
		since := fs.Uint64("since", 0, "show entries after seq N")
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(rest[1:])
		path := fmt.Sprintf("/api/swarms/%s/board?since=%d", id, *since)
		raw, err := apiRequest("GET", path, nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		var resp struct {
			HeadSeq uint64 `json:"head_seq"`
			Entries []struct {
				Seq          uint64 `json:"seq"`
				Kind         string `json:"kind"`
				Action       string `json:"action"`
				Author       string `json:"author"`
				Text         string `json:"text"`
				TaskName     string `json:"task_name"`
				AccordGateID string `json:"accord_gate_id"`
				ReceiptHash  string `json:"receipt_hash"`
				Digest       string `json:"digest"`
			} `json:"entries"`
		}
		_ = json.Unmarshal(raw, &resp)
		fmt.Printf("Board head: #%d (%d entries)\n", resp.HeadSeq, len(resp.Entries))
		for _, e := range resp.Entries {
			tag := e.Kind
			if e.Action != "" {
				tag += "/" + e.Action
			}
			extra := ""
			if e.TaskName != "" {
				extra += " task=" + e.TaskName
			}
			if e.AccordGateID != "" {
				extra += " accord=" + e.AccordGateID
			}
			if e.ReceiptHash != "" {
				extra += " hash=" + shortStr(e.ReceiptHash, 12)
			} else if e.Digest != "" {
				extra += " sha256=" + shortStr(e.Digest, 12)
			}
			fmt.Printf("#%-3d [%-26s] @%-16s%s — %s\n", e.Seq, tag, e.Author, extra, e.Text)
		}
	case "tree":
		id, flagArgs := splitSwarmArgs(rest, nil)
		if id == "" {
			fatalf("usage: dag-ctl swarm tree <swarm_id> [--json]")
		}
		fs := flag.NewFlagSet("swarm tree", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "output JSON")
		_ = fs.Parse(flagArgs)
		raw, err := apiRequest("GET", "/api/swarms/"+id+"/tree", nil)
		if err != nil {
			fatalf("%v", err)
		}
		if *asJSON {
			mustPrintJSON(raw, nil)
			return
		}
		printSwarmTreePretty(raw)
	case "verify":
		id, flagArgs := splitSwarmArgs(rest, nil)
		if id == "" {
			fatalf("usage: dag-ctl swarm verify [--recursive] <swarm_id> [--raw] [--pretty]")
		}
		fs := flag.NewFlagSet("swarm verify", flag.ExitOnError)
		rawProofs := fs.Bool("raw", false, "include raw Nexum handoff/accord JSON")
		recursive := fs.Bool("recursive", false, "recursively verify nested child swarm tree")
		pretty := fs.Bool("pretty", false, "human-readable summary of Nexum v2/v3 cryptographic checks")
		_ = fs.Parse(flagArgs)
		raw, err := apiRequest("POST", "/api/swarms/"+id+"/verify", map[string]any{
			"raw":       *rawProofs,
			"recursive": *recursive,
		})
		if err != nil {
			fatalf("%v", err)
		}
		if *pretty {
			printSwarmVerifyPretty(raw)
			return
		}
		mustPrintJSON(raw, nil)
	case "prune":
		id, flagArgs := splitSwarmArgs(rest, map[string]bool{"reason": true})
		if id == "" {
			fatalf("usage: dag-ctl swarm prune <child_id> [--reason ...] [--keep-partial=true]")
		}
		fs := flag.NewFlagSet("swarm prune", flag.ExitOnError)
		reason := fs.String("reason", "", "prune reason")
		keepPartial := fs.Bool("keep-partial", true, "record incomplete return for open tasks")
		_ = fs.Parse(flagArgs)
		mustPrintJSON(apiRequest("POST", "/api/swarms/"+id+"/prune", map[string]any{
			"reason":       *reason,
			"keep_partial": *keepPartial,
		}))
	case "finish":
		if len(rest) < 1 {
			fatalf("usage: dag-ctl swarm finish <swarm_id> [--status completed|cancelled] [--kill-members] [--force]")
		}
		id := rest[0]
		fs := flag.NewFlagSet("swarm finish", flag.ExitOnError)
		status := fs.String("status", "completed", "terminal status (completed|cancelled)")
		killMembers := fs.Bool("kill-members", false, "kill all non-coordinator members before finishing")
		force := fs.Bool("force", false, "allow status=completed even when non-terminal tasks or open accords remain")
		_ = fs.Parse(rest[1:])
		mustPrintJSON(apiRequest("POST", "/api/swarms/"+id+"/finish", map[string]any{
			"status":       *status,
			"kill_members": *killMembers,
			"force":        *force,
		}))
	case "graphs":
		if err := runSwarmGraphs(rest, os.Stdout); err != nil {
			fatalf("%v", err)
		}
	case "work-report", "wait", "blackboard-put", "board-post", "witness-review":
		if err := runSwarmExecFallback(sub, rest, os.Stdout, os.Stdin); err != nil {
			fatalf("%v", err)
		}
	default:
		fatalf("unknown swarm subcommand %q (want list|status|stats|board|tree|verify|prune|finish|graphs|work-report|wait|blackboard-put|board-post|witness-review)", sub)
	}
}

func printSwarmStatsPretty(raw []byte) {
	var resp struct {
		SwarmID    string `json:"swarm_id"`
		StoreStats *struct {
			GoalStoreMode string `json:"goal_store_mode"`
			ShardCount    int    `json:"shard_count"`
			ShardedTasks  int    `json:"sharded_tasks"`
			ShardedBytes  int64  `json:"sharded_bytes"`
			ConsensusMode string `json:"consensus_mode"`
			EpochHeight   uint64 `json:"epoch_height"`
			EpochHead     string `json:"epoch_head"`
			StateRoot     string `json:"state_root"`
			Sharded       *struct {
				Enabled         bool   `json:"enabled"`
				Backend         string `json:"backend"`
				ShardCount      int    `json:"shard_count"`
				MaxShardBytes   int64  `json:"max_shard_bytes"`
				TotalShardBytes int64  `json:"total_shard_bytes"`
				AvgShardBytes   int64  `json:"avg_shard_bytes"`
				TotalTasks      int    `json:"total_tasks"`
				PendingTasks    int    `json:"pending_tasks"`
				ReadyTasks      int    `json:"ready_tasks"`
				CompletedTasks  int    `json:"completed_tasks"`
				LogAppends      int64  `json:"log_appends"`
				Compactions     int64  `json:"compactions"`
				HeapAllocBytes  uint64 `json:"heap_alloc_bytes"`
				CacheBytes      int64  `json:"cache_bytes"`
				SQLitePageBytes int64  `json:"sqlite_page_bytes"`
			} `json:"sharded"`
			Total struct {
				LockAcquisitions uint64 `json:"lock_acquisitions"`
				CheckpointReads  uint64 `json:"checkpoint_reads"`
				CheckpointWrites uint64 `json:"checkpoint_writes"`
				CacheHits        uint64 `json:"cache_hits"`
				CacheMisses      uint64 `json:"cache_misses"`
				DirSyncOps       uint64 `json:"dir_sync_ops"`
			} `json:"total"`
		} `json:"store_stats"`
		Discovery *struct {
			Height               uint64   `json:"height"`
			CacheMissValidations int      `json:"cache_miss_validations"`
			Tasks                []any    `json:"tasks"`
			Reclaimable          []string `json:"reclaimable"`
			DependenciesMismatch []string `json:"dependencies_mismatch"`
			GatesMismatch        []string `json:"gates_mismatch"`
		} `json:"discovery"`
		DiscoveryError string `json:"discovery_error"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	if resp.StoreStats != nil {
		ss := resp.StoreStats
		t := ss.Total
		fmt.Printf("StoreStats: reads=%d writes=%d cache_hits=%d cache_misses=%d locks=%d dir_syncs=%d\n",
			t.CheckpointReads, t.CheckpointWrites, t.CacheHits, t.CacheMisses, t.LockAcquisitions, t.DirSyncOps)
		if ss.GoalStoreMode == "sharded" || (ss.Sharded != nil && ss.Sharded.Enabled) {
			sh := ss.Sharded
			if sh != nil {
				fmt.Printf("ShardedGoalStore: mode=%s backend=%s shards=%d tasks=%d (pending=%d ready=%d completed=%d) bytes=%d (max_shard=%d avg=%d) appends=%d compact=%d heap=%d cache=%d\n",
					nonEmptyStr(ss.GoalStoreMode, "sharded"), sh.Backend, sh.ShardCount, sh.TotalTasks, sh.PendingTasks, sh.ReadyTasks, sh.CompletedTasks,
					sh.TotalShardBytes, sh.MaxShardBytes, sh.AvgShardBytes, sh.LogAppends, sh.Compactions, sh.HeapAllocBytes, sh.CacheBytes)
			} else {
				fmt.Printf("ShardedGoalStore: mode=%s shards=%d tasks=%d bytes=%d\n",
					ss.GoalStoreMode, ss.ShardCount, ss.ShardedTasks, ss.ShardedBytes)
			}
		}
		if (ss.ConsensusMode != "" && ss.ConsensusMode != "single") || ss.EpochHeight > 0 {
			fmt.Printf("Consensus: mode=%s epoch=#%d head=%s state_root=%s\n",
				ss.ConsensusMode, ss.EpochHeight, shortStr(ss.EpochHead, 12), shortStr(ss.StateRoot, 12))
		}
	}
	if resp.Discovery != nil {
		d := resp.Discovery
		fmt.Printf("Discovery: height=%d tasks=%d cache_miss_validations=%d reclaimable=%d dep_mismatch=%d gate_mismatch=%d\n",
			d.Height, len(d.Tasks), d.CacheMissValidations, len(d.Reclaimable), len(d.DependenciesMismatch), len(d.GatesMismatch))
		if len(d.Reclaimable) > 0 {
			fmt.Printf("  Reclaimable: %s\n", strings.Join(d.Reclaimable, ", "))
		}
		if len(d.DependenciesMismatch) > 0 {
			fmt.Printf("  DependenciesMismatch: %s\n", strings.Join(d.DependenciesMismatch, ", "))
		}
		if len(d.GatesMismatch) > 0 {
			fmt.Printf("  GatesMismatch: %s\n", strings.Join(d.GatesMismatch, ", "))
		}
	} else if resp.DiscoveryError != "" {
		fmt.Printf("Discovery: unavailable (%s)\n", resp.DiscoveryError)
	}
}

func nonEmptyStr(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func printSwarmVerifyPretty(raw []byte) {
	var rep struct {
		SwarmID            string `json:"swarm_id"`
		ProtocolVersion    int    `json:"protocol_version"`
		GoalStoreMode      string `json:"goal_store_mode"`
		ConsensusMode      string `json:"consensus_mode"`
		GoalPlanVerified   bool   `json:"goal_plan_verified"`
		CausalSoDVerified  bool   `json:"causal_sod_verified"`
		EpochChainVerified bool   `json:"epoch_chain_verified"`
		EpochHeight        uint64 `json:"epoch_height"`
		StateRoot          string `json:"state_root"`
		ShardCount         int    `json:"shard_count"`
		AllVerified        bool   `json:"all_verified"`
		TotalChecked       int    `json:"total_checked"`
		Items              []struct {
			Kind     string `json:"kind"`
			Name     string `json:"name"`
			Outcome  string `json:"outcome"`
			Head     string `json:"head"`
			Verified bool   `json:"verified"`
			Error    string `json:"error"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &rep); err != nil {
		fmt.Println(string(raw))
		return
	}
	verdict := "PASS"
	if !rep.AllVerified {
		verdict = "FAIL"
	}
	fmt.Printf("Verify [%s]: swarm=%s checked=%d goal_plan=%t", verdict, rep.SwarmID, rep.TotalChecked, rep.GoalPlanVerified)
	if rep.ProtocolVersion >= 3 || rep.GoalStoreMode == "sharded" || (rep.ConsensusMode != "" && rep.ConsensusMode != "single") {
		fmt.Printf(" protocol=v%d goal_store=%s shards=%d consensus=%s causal_sod=%t epoch_chain=%t epoch=#%d root=%s",
			rep.ProtocolVersion, nonEmptyStr(rep.GoalStoreMode, "default"), rep.ShardCount,
			nonEmptyStr(rep.ConsensusMode, "single"), rep.CausalSoDVerified, rep.EpochChainVerified,
			rep.EpochHeight, shortStr(rep.StateRoot, 12))
	}
	fmt.Println()
	for _, it := range rep.Items {
		st := "OK"
		if !it.Verified {
			st = "ERR"
		}
		fmt.Printf("  [%-3s] %-26s %-26s outcome=%-16s head=%s", st, it.Kind, it.Name, it.Outcome, shortStr(it.Head, 12))
		if it.Error != "" {
			fmt.Printf(" err=%s", it.Error)
		}
		fmt.Println()
	}
}

func printSwarmPretty(raw []byte) {
	var resp struct {
		ReadyTasks []string `json:"ready_tasks"`
		Swarm      struct {
			SwarmID          string `json:"swarm_id"`
			Title            string `json:"title"`
			GoalPurpose      string `json:"goal_purpose"`
			Status           string `json:"status"`
			PermissionPolicy string `json:"permission_policy"`
			NexumGoalID      string `json:"nexum_goal_id"`
			NexumPlanHead    string `json:"nexum_plan_head"`
			BoardSeq         uint64 `json:"board_seq"`
			ProtocolVersion  int    `json:"protocol_version"`
			GoalStoreMode    string `json:"goal_store_mode"`
			ConsensusMode    string `json:"consensus_mode"`
			EpochHeight      uint64 `json:"epoch_height"`
			StateRoot        string `json:"state_root"`
			Members          map[string]struct {
				Name          string `json:"name"`
				Role          string `json:"role"`
				State         string `json:"state"`
				ModelLabel    string `json:"model_label"`
				WorkspaceMode string `json:"workspace_mode"`
			} `json:"members"`
			TaskOrder []string `json:"task_order"`
			Tasks     map[string]struct {
				Name              string   `json:"name"`
				Status            string   `json:"status"`
				Generation        uint64   `json:"generation"`
				Assignee          string   `json:"assignee"`
				RequiredWitnesses []string `json:"required_witnesses"`
				ResultHash        string   `json:"result_hash"`
			} `json:"tasks"`
			AccordOrder []string `json:"accord_order"`
			Accords     map[string]struct {
				GateID  string `json:"gate_id"`
				Privacy string `json:"privacy"`
				Phase   string `json:"phase"`
				Head    string `json:"head"`
				Outcome *struct {
					WinningOptionID string `json:"winning_option_id"`
				} `json:"outcome"`
				GateResolution *struct {
					WinningOptionID string `json:"winning_option_id"`
					OutcomeHash     string `json:"outcome_hash"`
				} `json:"gate_resolution"`
			} `json:"accords"`
		} `json:"swarm"`
	}
	_ = json.Unmarshal(raw, &resp)
	sw := resp.Swarm
	fmt.Printf("Swarm: %s | %s [%s] policy=%s\n", sw.SwarmID, sw.Title, sw.Status, sw.PermissionPolicy)
	fmt.Printf("Nexum GoalID=%s PlanHead=%s Board=#%d\n", shortStr(sw.NexumGoalID, 16), shortStr(sw.NexumPlanHead, 16), sw.BoardSeq)
	if sw.ProtocolVersion >= 3 || sw.GoalStoreMode == "sharded" || (sw.ConsensusMode != "" && sw.ConsensusMode != "single") || sw.EpochHeight > 0 {
		fmt.Printf("Nexum v3: protocol=v%d goal_store=%s consensus=%s epoch=#%d state_root=%s\n",
			sw.ProtocolVersion, nonEmptyStr(sw.GoalStoreMode, "default"), nonEmptyStr(sw.ConsensusMode, "single"),
			sw.EpochHeight, shortStr(sw.StateRoot, 12))
	}
	if len(sw.Members) > 0 {
		fmt.Println("Members:")
		for _, mem := range sw.Members {
			fmt.Printf("  @%-18s role=%-11s state=%-8s ws=%-8s model=%s\n", mem.Name, mem.Role, mem.State, mem.WorkspaceMode, mem.ModelLabel)
		}
	}
	if len(sw.TaskOrder) > 0 {
		fmt.Println("Tasks:")
		for _, tn := range sw.TaskOrder {
			t := sw.Tasks[tn]
			fmt.Printf("  %-26s status=%-10s gen=%d assignee=@%-16s witnesses=[%s] result=%s\n",
				t.Name, t.Status, t.Generation, t.Assignee, strings.Join(t.RequiredWitnesses, ","), shortStr(t.ResultHash, 12))
		}
	}
	if len(sw.AccordOrder) > 0 {
		fmt.Println("Accords:")
		for _, gid := range sw.AccordOrder {
			ac := sw.Accords[gid]
			winner := ""
			hash := ac.Head
			if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				winner = ac.Outcome.WinningOptionID
			}
			if ac.GateResolution != nil {
				if winner == "" {
					winner = ac.GateResolution.WinningOptionID
				}
				if ac.GateResolution.OutcomeHash != "" {
					hash = ac.GateResolution.OutcomeHash
				}
			}
			fmt.Printf("  %-26s privacy=%-15s phase=%-10s winner=%-24s hash=%s\n",
				ac.GateID, ac.Privacy, ac.Phase, winner, shortStr(hash, 12))
		}
	}
	if len(resp.ReadyTasks) > 0 {
		fmt.Printf("ReadyTasks: %s\n", strings.Join(resp.ReadyTasks, ", "))
	}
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

func splitSwarmArgs(args []string, valueFlags map[string]bool) (string, []string) {
	var pos string
	var flags []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") && a != "-" {
			flags = append(flags, a)
			name := strings.TrimLeft(a, "-")
			if !strings.Contains(name, "=") && valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		if pos == "" {
			pos = a
		} else {
			flags = append(flags, a)
		}
	}
	return pos, flags
}

type swarmTreeCLI struct {
	Summary struct {
		SwarmID        string `json:"swarm_id"`
		Title          string `json:"title"`
		Status         string `json:"status"`
		Depth          int    `json:"depth"`
		TaskCount      int    `json:"task_count"`
		AcceptedTasks  int    `json:"accepted_tasks"`
		MemberCount    int    `json:"member_count"`
		ActiveMembers  int    `json:"active_members"`
		ParentTaskName string `json:"parent_task_name"`
		PruneReason    string `json:"prune_reason"`
	} `json:"summary"`
	BudgetPct float64        `json:"budget_pct"`
	Children  []swarmTreeCLI `json:"children"`
}

func printSwarmTreePretty(raw []byte) {
	var root swarmTreeCLI
	if err := json.Unmarshal(raw, &root); err != nil {
		fmt.Println(string(raw))
		return
	}
	var walk func(n swarmTreeCLI, indent int)
	walk = func(n swarmTreeCLI, indent int) {
		s := n.Summary
		pad := strings.Repeat("  ", indent)
		extra := ""
		if s.ParentTaskName != "" {
			extra += " via=" + s.ParentTaskName
		}
		if n.BudgetPct > 0 {
			extra += fmt.Sprintf(" budget=%.0f%%", n.BudgetPct)
		}
		if s.PruneReason != "" {
			extra += " reason=" + s.PruneReason
		}
		fmt.Printf("%s- %s [d=%d %s] %q tasks=%d/%d members=%d/%d%s\n",
			pad, s.SwarmID, s.Depth, s.Status, s.Title,
			s.AcceptedTasks, s.TaskCount, s.ActiveMembers, s.MemberCount, extra)
		for _, ch := range n.Children {
			walk(ch, indent+1)
		}
	}
	walk(root, 0)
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

func runExecTest(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("exec-test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	workspace := fs.String("workspace", "", "target workspace directory (defaults to current working directory)")
	timeoutSec := fs.Int("timeout", 0, "optional execution timeout in seconds")
	bypassCache := fs.Bool("bypass-cache", false, "force fresh execution instead of cached ExecutionReceipt")
	execTokenFlag := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
	asJSON := fs.Bool("json", false, "output raw JSON")
	envFlags := make(kvFlags)
	fs.Var(envFlags, "env", "allowlisted environment variable KEY=VALUE (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 1, fmt.Errorf("usage: dag-ctl exec-test [--workspace <dir>] [--timeout <sec>] [--bypass-cache] [--env K=V] [--json] -- <cmd...>: %w", err)
	}
	argv := fs.Args()
	if len(argv) == 0 {
		return 1, errors.New("usage: dag-ctl exec-test [--workspace <dir>] [--timeout <sec>] [--bypass-cache] [--env K=V] [--json] -- <cmd...>")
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

func readFallbackTextArg(inline, filePath string, stdin io.Reader) (string, error) {
	if strings.TrimSpace(filePath) != "" {
		var raw []byte
		var err error
		if strings.TrimSpace(filePath) == "-" {
			if stdin == nil {
				return "", errors.New("stdin unavailable for --file -")
			}
			raw, err = io.ReadAll(io.LimitReader(stdin, 4<<20))
		} else {
			raw, err = os.ReadFile(filePath)
		}
		if err != nil {
			return "", fmt.Errorf("read --file %q: %w", filePath, err)
		}
		return string(raw), nil
	}
	return inline, nil
}

func splitCSVFlags(vals []string) []string {
	var out []string
	for _, raw := range vals {
		for _, part := range strings.Split(raw, ",") {
			if s := strings.TrimSpace(part); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

func runSwarmExecFallback(sub string, args []string, stdout io.Writer, stdin io.Reader) error {
	var (
		toolName   string
		toolArgs   = map[string]any{}
		execTokArg string
		swarmArg   string
		asJSON     bool
	)

	switch sub {
	case "work-report":
		fs := flag.NewFlagSet("swarm work-report", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		swarmFlag := fs.String("swarm", "", "swarm ID (defaults to NECTERE_SWARM_ID / exec token swarm)")
		swarmIDFlag := fs.String("swarm-id", "", "alias for --swarm")
		task := fs.String("task", "", "leased task name (required)")
		taskName := fs.String("task-name", "", "alias for --task")
		summary := fs.String("summary", "", "short 1-2 sentence board summary")
		content := fs.String("content", "", "deliverable content (alternative to --file)")
		filePath := fs.String("file", "", "path to deliverable markdown/text file ('-' for stdin)")
		slot := fs.String("slot", "", "output slot name (default 'output')")
		outcome := fs.String("outcome", "", "WorkOutcome: completed|attempted|failed_safely|specification_defect_reported")
		mediaType := fs.String("media-type", "", "MIME type (default 'text/markdown')")
		park := fs.Bool("park", false, "park cleanly via MarkWaitMulti after submitting report")
		claimNext := fs.Bool("claim-next-ready", false, "immediately claim next ready unclaimed task")
		taskPrefix := fs.String("task-prefix", "", "optional prefix filter when --claim-next-ready")
		wakeMode := fs.String("wake-mode", "", "wake mode when --park: mentions|events|any")
		autoFinish := fs.Bool("auto-finish-children", false, "auto-finish active delegated child swarms")
		execToken := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
		jsonFlag := fs.Bool("json", false, "output raw MCP CallResult JSON")
		if err := fs.Parse(args); err != nil {
			return fmt.Errorf("usage: dag-ctl swarm work-report --task <name> (--file <path> | --content <text>) [--swarm <id>] [--summary <text>] [--park]: %w", err)
		}
		tName := nonEmptyStr(*task, *taskName)
		if strings.TrimSpace(tName) == "" {
			return errors.New("swarm work-report requires --task <task_name>")
		}
		bodyText, err := readFallbackTextArg(*content, *filePath, stdin)
		if err != nil {
			return err
		}
		if strings.TrimSpace(bodyText) == "" {
			return errors.New("swarm work-report requires --file <path> or --content <text>")
		}
		toolName = "nex_work_report"
		swarmArg = nonEmptyStr(*swarmFlag, *swarmIDFlag)
		execTokArg = *execToken
		asJSON = *jsonFlag
		toolArgs["task_name"] = tName
		toolArgs["content"] = bodyText
		if s := strings.TrimSpace(*summary); s != "" {
			toolArgs["summary"] = s
		}
		if s := strings.TrimSpace(*slot); s != "" {
			toolArgs["slot"] = s
		}
		if s := strings.TrimSpace(*outcome); s != "" {
			toolArgs["outcome"] = s
		}
		if s := strings.TrimSpace(*mediaType); s != "" {
			toolArgs["media_type"] = s
		}
		if *park {
			toolArgs["park"] = true
		}
		if *claimNext {
			toolArgs["claim_next_ready"] = true
		}
		if s := strings.TrimSpace(*taskPrefix); s != "" {
			toolArgs["task_prefix"] = s
		}
		if s := strings.TrimSpace(*wakeMode); s != "" {
			toolArgs["wake_mode"] = s
		}
		if *autoFinish {
			toolArgs["auto_finish_children"] = true
		}

	case "wait":
		fs := flag.NewFlagSet("swarm wait", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		swarmFlag := fs.String("swarm", "", "swarm ID (defaults to NECTERE_SWARM_ID / exec token swarm)")
		swarmIDFlag := fs.String("swarm-id", "", "alias for --swarm")
		wakeMode := fs.String("wake-mode", "", "wake mode: mentions|events|any")
		execToken := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
		jsonFlag := fs.Bool("json", false, "output raw MCP CallResult JSON")
		if err := fs.Parse(args); err != nil {
			return fmt.Errorf("usage: dag-ctl swarm wait [--swarm <id>] [--wake-mode mentions|events|any] [--json]: %w", err)
		}
		toolName = "nex_wait"
		swarmArg = nonEmptyStr(*swarmFlag, *swarmIDFlag)
		execTokArg = *execToken
		asJSON = *jsonFlag
		if s := strings.TrimSpace(*wakeMode); s != "" {
			toolArgs["wake_mode"] = s
		}

	case "blackboard-put":
		fs := flag.NewFlagSet("swarm blackboard-put", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		swarmFlag := fs.String("swarm", "", "swarm ID (defaults to NECTERE_SWARM_ID / exec token swarm)")
		swarmIDFlag := fs.String("swarm-id", "", "alias for --swarm")
		kind := fs.String("kind", "", "kind: finding|contract|hazard|interface_reservation (required)")
		domain := fs.String("domain", "", "domain/module label (required)")
		title := fs.String("title", "", "short descriptive title (required)")
		body := fs.String("body", "", "entry body (alternative to --file)")
		filePath := fs.String("file", "", "path to body file ('-' for stdin)")
		id := fs.String("id", "", "optional caller-chosen unique entry ID")
		var filesFlag strSlice
		fs.Var(&filesFlag, "files", "affected file paths (comma-separated or repeatable)")
		status := fs.String("status", "", "status: open|confirmed|superseded|resolved")
		supersedes := fs.String("supersedes-id", "", "optional prior entry ID superseded")
		evidenceRef := fs.String("evidence-ref", "", "optional supporting artifact digest or task reference")
		promote := fs.Bool("promote-to-parent", false, "mirror into parent swarm blackboard")
		notifyCh := fs.String("notify-channel", "", "optional scoped board channel to notify silently")
		execToken := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
		jsonFlag := fs.Bool("json", false, "output raw MCP CallResult JSON")
		if err := fs.Parse(args); err != nil {
			return fmt.Errorf("usage: dag-ctl swarm blackboard-put --kind K --domain D --title T (--body B|--file F) [flags]: %w", err)
		}
		bodyText, err := readFallbackTextArg(*body, *filePath, stdin)
		if err != nil {
			return err
		}
		if strings.TrimSpace(*kind) == "" || strings.TrimSpace(*domain) == "" || strings.TrimSpace(*title) == "" || strings.TrimSpace(bodyText) == "" {
			return errors.New("swarm blackboard-put requires --kind, --domain, --title, and --body (or --file)")
		}
		toolName = "nex_blackboard_put"
		swarmArg = nonEmptyStr(*swarmFlag, *swarmIDFlag)
		execTokArg = *execToken
		asJSON = *jsonFlag
		toolArgs["kind"] = strings.TrimSpace(*kind)
		toolArgs["domain"] = strings.TrimSpace(*domain)
		toolArgs["title"] = strings.TrimSpace(*title)
		toolArgs["body"] = bodyText
		if s := strings.TrimSpace(*id); s != "" {
			toolArgs["id"] = s
		}
		if fl := splitCSVFlags(filesFlag); len(fl) > 0 {
			toolArgs["files"] = fl
		}
		if s := strings.TrimSpace(*status); s != "" {
			toolArgs["status"] = s
		}
		if s := strings.TrimSpace(*supersedes); s != "" {
			toolArgs["supersedes_id"] = s
		}
		if s := strings.TrimSpace(*evidenceRef); s != "" {
			toolArgs["evidence_ref"] = s
		}
		if *promote {
			toolArgs["promote_to_parent"] = true
		}
		if s := strings.TrimSpace(*notifyCh); s != "" {
			toolArgs["notify_channel"] = s
		}

	case "board-post":
		fs := flag.NewFlagSet("swarm board-post", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		swarmFlag := fs.String("swarm", "", "swarm ID (defaults to NECTERE_SWARM_ID / exec token swarm)")
		swarmIDFlag := fs.String("swarm-id", "", "alias for --swarm")
		text := fs.String("text", "", "message content (alternative to --file)")
		filePath := fs.String("file", "", "path to message file ('-' for stdin)")
		task := fs.String("task", "", "optional linked task name")
		accord := fs.String("accord", "", "optional linked Accord gate_id")
		channel := fs.String("channel", "", "optional scoped channel name")
		threadID := fs.String("thread-id", "", "optional thread slug")
		intent := fs.String("intent", "", "intent: fyi|contract|request_reply|critique (or aliases status|handoff|question|blocker)")
		ttlHops := fs.Int("ttl-hops", -1, "optional hop budget 0..6")
		silent := fs.Bool("silent", false, "post passively without waking parked members")
		var notifyFlag strSlice
		fs.Var(&notifyFlag, "notify", "explicit member names to wake (comma-separated or repeatable)")
		execToken := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
		jsonFlag := fs.Bool("json", false, "output raw MCP CallResult JSON")
		if err := fs.Parse(args); err != nil {
			return fmt.Errorf("usage: dag-ctl swarm board-post (--text T|--file F) [--swarm ID] [--channel C] [--intent I] [--silent]: %w", err)
		}
		msgText, err := readFallbackTextArg(*text, *filePath, stdin)
		if err != nil {
			return err
		}
		if strings.TrimSpace(msgText) == "" {
			return errors.New("swarm board-post requires --text or --file")
		}
		toolName = "nex_board_post"
		swarmArg = nonEmptyStr(*swarmFlag, *swarmIDFlag)
		execTokArg = *execToken
		asJSON = *jsonFlag
		toolArgs["text"] = msgText
		if s := strings.TrimSpace(*task); s != "" {
			toolArgs["task_name"] = s
		}
		if s := strings.TrimSpace(*accord); s != "" {
			toolArgs["accord_gate_id"] = s
		}
		if s := strings.TrimSpace(*channel); s != "" {
			toolArgs["channel"] = s
		}
		if s := strings.TrimSpace(*threadID); s != "" {
			toolArgs["thread_id"] = s
		}
		if s := strings.TrimSpace(*intent); s != "" {
			toolArgs["intent"] = s
		}
		if *ttlHops >= 0 {
			toolArgs["ttl_hops"] = *ttlHops
		}
		if *silent {
			toolArgs["silent"] = true
		}
		if nf := splitCSVFlags(notifyFlag); len(nf) > 0 {
			toolArgs["notify"] = nf
		}

	case "witness-review":
		fs := flag.NewFlagSet("swarm witness-review", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		swarmFlag := fs.String("swarm", "", "swarm ID (defaults to NECTERE_SWARM_ID / exec token swarm)")
		swarmIDFlag := fs.String("swarm-id", "", "alias for --swarm")
		task := fs.String("task", "", "reported task name (required)")
		taskName := fs.String("task-name", "", "alias for --task")
		dissent := fs.Bool("dissent", false, "true to dissent (block accept), false to approve")
		assessment := fs.String("assessment", "", "verification assessment text (alternative to --file)")
		filePath := fs.String("file", "", "path to assessment file ('-' for stdin)")
		challenge := fs.String("challenge-assessment", "", "optional 1-turn challenge assessment")
		severity := fs.String("severity", "", "optional Nexum v3 severity: advisory|minor|major|critical|blocking")
		score := fs.Float64("score", -1, "optional Nexum v3 confidence/quality score [0.0..1.0]")
		park := fs.Bool("park", false, "park cleanly via MarkWaitMulti after review")
		wakeMode := fs.String("wake-mode", "", "wake mode when --park: mentions|events|any")
		execToken := fs.String("exec-token", "", "optional signed NECTERE_EXEC_TOKEN override")
		jsonFlag := fs.Bool("json", false, "output raw MCP CallResult JSON")
		if err := fs.Parse(args); err != nil {
			return fmt.Errorf("usage: dag-ctl swarm witness-review --task <name> (--assessment <text>|--file <path>) [--dissent] [--park]: %w", err)
		}
		tName := nonEmptyStr(*task, *taskName)
		if strings.TrimSpace(tName) == "" {
			return errors.New("swarm witness-review requires --task <task_name>")
		}
		assessText, err := readFallbackTextArg(*assessment, *filePath, stdin)
		if err != nil {
			return err
		}
		if strings.TrimSpace(assessText) == "" {
			return errors.New("swarm witness-review requires --assessment or --file")
		}
		toolName = "nex_witness_review"
		swarmArg = nonEmptyStr(*swarmFlag, *swarmIDFlag)
		execTokArg = *execToken
		asJSON = *jsonFlag
		toolArgs["task_name"] = tName
		toolArgs["dissent"] = *dissent
		toolArgs["assessment"] = assessText
		if s := strings.TrimSpace(*challenge); s != "" {
			toolArgs["challenge_assessment"] = s
		}
		if s := strings.TrimSpace(*severity); s != "" {
			toolArgs["review_severity"] = s
		}
		if *score >= 0 {
			toolArgs["review_score"] = *score
		}
		if *park {
			toolArgs["park"] = true
		}
		if s := strings.TrimSpace(*wakeMode); s != "" {
			toolArgs["wake_mode"] = s
		}

	default:
		return fmt.Errorf("unsupported fallback subcommand %q", sub)
	}

	baseURL, execTok, defaultSwarmID, err := resolveExecAuthConfig(execTokArg)
	if err != nil {
		return err
	}
	if sid := nonEmptyStr(swarmArg, defaultSwarmID); sid != "" {
		toolArgs["swarm_id"] = sid
	}
	raw, err := doAuthenticatedJSONRequest(dagHTTPClient, baseURL, "", execTok, http.MethodPost, "/api/mcp/call", map[string]any{
		"name":      toolName,
		"arguments": toolArgs,
	})
	if err != nil {
		return err
	}
	var callRes mcp.CallResult
	if uErr := json.Unmarshal(raw, &callRes); uErr != nil {
		return fmt.Errorf("decode /api/mcp/call response: %w", uErr)
	}
	if asJSON {
		writePrettyJSON(stdout, raw)
	} else {
		txt := firstMCPTextBlock(callRes)
		if txt != "" {
			fmt.Fprintln(stdout, txt)
		} else {
			writePrettyJSON(stdout, raw)
		}
	}
	if callRes.IsError {
		msg := firstMCPTextBlock(callRes)
		if msg == "" {
			msg = toolName + " failed"
		}
		return errors.New(msg)
	}
	return nil
}

func firstMCPTextBlock(res mcp.CallResult) string {
	for _, c := range res.Content {
		if t := strings.TrimSpace(c.Text); t != "" {
			return t
		}
	}
	return ""
}

func writePrettyJSON(w io.Writer, raw []byte) {
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") == nil {
		fmt.Fprintln(w, pretty.String())
		return
	}
	fmt.Fprintln(w, string(raw))
}
