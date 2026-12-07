package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/schema"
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

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}
	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "validate":
		cmdValidate(args)
	case "health":
		mustPrintJSON(apiRequest("GET", "/api/health", nil))
	case "models":
		mustPrintJSON(apiRequest("GET", "/api/models", nil))
	case "list":
		cmdList(args)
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
  models                                 List live Antigravity models from LS catalog
  list [--json]                          List available DAG pipelines
  validate <file.yaml>                   Validate DAG topology, sub-DAGs & models
  run <pipeline_id_or_path> [flags]      Start a DAG run
      --input key=val                    Pipeline input (repeatable)
      --workspace file:///path           Workspace URI (repeatable)
      --wait                             Block until run completes
      --json                             Print raw JSON
  runs                                   List past and active DAG runs
  status <run_id> [--json]               Inspect a run's live node statuses & outputs
  cancel <run_id>                        Cancel a running DAG
  resume <run_id> [--wait]               Resume a failed/cancelled run from checkpoint
  swarm list [--json]                    List interactive Nexum Swarms
  swarm status <swarm_id> [--json]       Inspect members, Nexum tasks, Accords, and store stats
  swarm stats <swarm_id> [--json]        Inspect Nexum Store.Stats() and DiscoverGoal telemetry
  swarm board <swarm_id> [--since N]     Read the unified Two-Plane Swarm Board
  swarm verify <swarm_id> [--raw]        Independently verify Nexum proofs & GMR tallies
  swarm finish <swarm_id> [--status S]   Mark a Nexum Swarm completed or cancelled (--kill-members)`)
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
				w = "file://" + abs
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
	for {
		raw, err := apiRequest("GET", "/api/runs/"+runID, nil)
		if err != nil {
			fatalf("%v", err)
		}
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
			return
		}
		time.Sleep(2 * time.Second)
	}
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
		fmt.Fprintln(os.Stderr, "usage: dag-ctl swarm <list|status|stats|board|verify|finish> ...")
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
	case "verify":
		if len(rest) < 1 {
			fatalf("usage: dag-ctl swarm verify <swarm_id> [--raw]")
		}
		id := rest[0]
		fs := flag.NewFlagSet("swarm verify", flag.ExitOnError)
		rawProofs := fs.Bool("raw", false, "include raw Nexum handoff/accord JSON")
		_ = fs.Parse(rest[1:])
		mustPrintJSON(apiRequest("POST", "/api/swarms/"+id+"/verify", map[string]any{"raw": *rawProofs}))
	case "finish":
		if len(rest) < 1 {
			fatalf("usage: dag-ctl swarm finish <swarm_id> [--status completed|cancelled] [--kill-members]")
		}
		id := rest[0]
		fs := flag.NewFlagSet("swarm finish", flag.ExitOnError)
		status := fs.String("status", "completed", "terminal status (completed|cancelled)")
		killMembers := fs.Bool("kill-members", false, "kill all non-coordinator members before finishing")
		_ = fs.Parse(rest[1:])
		mustPrintJSON(apiRequest("POST", "/api/swarms/"+id+"/finish", map[string]any{
			"status":       *status,
			"kill_members": *killMembers,
		}))
	default:
		fatalf("unknown swarm subcommand %q (want list|status|stats|board|verify|finish)", sub)
	}
}

func printSwarmStatsPretty(raw []byte) {
	var resp struct {
		SwarmID    string `json:"swarm_id"`
		StoreStats *struct {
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
		t := resp.StoreStats.Total
		fmt.Printf("StoreStats: reads=%d writes=%d cache_hits=%d cache_misses=%d locks=%d dir_syncs=%d\n",
			t.CheckpointReads, t.CheckpointWrites, t.CacheHits, t.CacheMisses, t.LockAcquisitions, t.DirSyncOps)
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

func loadRuntime() (*mcp.RuntimeInfo, error) {
	rt, _, err := mcp.DiscoverRuntime()
	if err != nil {
		return nil, fmt.Errorf("discover dag-runner runtime (is the nectere plugin enabled?): %w", err)
	}
	return rt, nil
}

func apiRequest(method, path string, body any) ([]byte, error) {
	rt, err := loadRuntime()
	if err != nil {
		return nil, err
	}
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, path), rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Sidecar-Token", rt.Token)
	resp, err := (&http.Client{Timeout: 180 * time.Second}).Do(req)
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
