package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nexum/v3/nex"
)

func cmdSwarm(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dag-ctl swarm <list|status|quota|routing|stats|board|tree|verify|prune|finish|graphs|wake-schedule|work-report|wait|blackboard-put|board-post|witness-review> ...")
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
				Outcome      string         `json:"outcome"`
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
			if sw.Outcome != "" {
				fmt.Println("  " + sw.Outcome)
			}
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
	case "routing":
		if err := cmdSwarmRouting(rest, os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			fatalf("%v", err)
		}
	case "wake-schedule":
		cmdSwarmWakeSchedule(rest)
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
		id, flagArgs := splitSwarmArgs(rest, map[string]bool{
			"bundle":            true,
			"trust-authorities": true,
			"child-pubs":        true,
		})
		fs := flag.NewFlagSet("swarm verify", flag.ExitOnError)
		rawProofs := fs.Bool("raw", false, "include raw Nexum handoff/accord JSON")
		recursive := fs.Bool("recursive", false, "recursively verify nested child swarm tree")
		pretty := fs.Bool("pretty", false, "human-readable summary of Nexum v3 cryptographic checks")
		bundlePath := fs.String("bundle", "", "offline verify an exported ProofExportBundle JSON file (or '-' for stdin)")
		trustPath := fs.String("trust-authorities", "", "optional JSON map of pubID -> nex.Public for offline lifecycle receipt verification")
		childPubsPath := fs.String("child-pubs", "", "optional JSON map of child_swarm_id -> nex.Public for offline child rollup verification")
		_ = fs.Parse(flagArgs)
		if strings.TrimSpace(*bundlePath) != "" {
			if id != "" {
				fatalf("usage: dag-ctl swarm verify --bundle <file> [--trust-authorities <file>] [--child-pubs <file>] [--pretty]")
			}
			verified, err := runSwarmVerifyBundle(context.Background(), *bundlePath, *trustPath, *childPubsPath, *pretty, os.Stdin, os.Stdout)
			if err != nil {
				fatalf("%v", err)
			}
			if !verified {
				os.Exit(1)
			}
			return
		}
		if id == "" {
			fatalf("usage: dag-ctl swarm verify [--recursive] <swarm_id> [--raw] [--pretty] | --bundle <file> [--pretty]")
		}
		raw, err := apiRequest("POST", "/api/swarms/"+id+"/verify", map[string]any{
			"raw":       *rawProofs,
			"recursive": *recursive,
		})
		if err != nil {
			fatalf("%v", err)
		}
		verified := swarmVerifyPassed(raw)
		if *pretty {
			printSwarmVerifyPretty(raw)
		} else {
			mustPrintJSON(raw, nil)
		}
		if !verified {
			// Scripts and CI gate on the exit status, not the printed verdict.
			os.Exit(1)
		}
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
		fatalf("unknown swarm subcommand %q (want list|status|quota|routing|stats|board|tree|verify|prune|finish|graphs|work-report|wait|blackboard-put|board-post|witness-review)", sub)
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

// swarmVerifyPassed reports whether a /verify response has all_verified=true.
func swarmVerifyPassed(raw []byte) bool {
	var rep struct {
		AllVerified bool `json:"all_verified"`
	}
	return json.Unmarshal(raw, &rep) == nil && rep.AllVerified
}

const maxProofBundleBytes = 64 << 20

func readBoundedInput(path string, stdin io.Reader, limit int64) ([]byte, error) {
	var r io.Reader
	if strings.TrimSpace(path) == "-" {
		r = stdin
	} else {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		r = f
	}
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("proof bundle %q exceeds %d-byte limit", path, limit)
	}
	return b, nil
}

func loadNexPublicKeyMap(path string) (map[string]nex.Public, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	b, err := readBoundedInput(path, nil, 8<<20)
	if err != nil {
		return nil, err
	}
	var out map[string]nex.Public
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("parse public key map %q: %w", path, err)
	}
	return out, nil
}

func runSwarmVerifyBundle(ctx context.Context, bundlePath, trustPath, childPubsPath string, pretty bool, stdin io.Reader, stdout io.Writer) (bool, error) {
	rawBundle, err := readBoundedInput(bundlePath, stdin, maxProofBundleBytes)
	if err != nil {
		return false, err
	}
	trusted, err := loadNexPublicKeyMap(trustPath)
	if err != nil {
		return false, err
	}
	childPubs, err := loadNexPublicKeyMap(childPubsPath)
	if err != nil {
		return false, err
	}
	rep, err := execagents.VerifyProofExportBundle(ctx, rawBundle, execagents.ProofExportVerifyOptions{
		TrustedLifecycleAuthorities: trusted,
		ChildCoordinatorPubs:        childPubs,
	})
	if err != nil {
		return false, err
	}
	encoded, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return false, err
	}
	if pretty {
		printSwarmVerifyPrettyTo(stdout, encoded)
	} else {
		_, _ = fmt.Fprintln(stdout, string(encoded))
	}
	return rep.AllVerified, nil
}

func printSwarmVerifyPretty(raw []byte) {
	printSwarmVerifyPrettyTo(os.Stdout, raw)
}

func printSwarmVerifyPrettyTo(w io.Writer, raw []byte) {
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
		Offline            bool   `json:"offline"`
		AllVerified        bool   `json:"all_verified"`
		TotalChecked       int    `json:"total_checked"`
		Items              []struct {
			Kind     string `json:"kind"`
			Name     string `json:"name"`
			Outcome  string `json:"outcome"`
			Head     string `json:"head"`
			Detail   string `json:"detail"`
			Verified bool   `json:"verified"`
			Error    string `json:"error"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &rep); err != nil {
		fmt.Fprintln(w, string(raw))
		return
	}
	verdict := "PASS"
	if !rep.AllVerified {
		verdict = "FAIL"
	}
	if rep.Offline {
		fmt.Fprintf(w, "Verify [%s] (offline bundle): swarm=%s checked=%d\n", verdict, rep.SwarmID, rep.TotalChecked)
	} else {
		fmt.Fprintf(w, "Verify [%s]: swarm=%s checked=%d goal_plan=%t", verdict, rep.SwarmID, rep.TotalChecked, rep.GoalPlanVerified)
		if rep.ProtocolVersion >= 3 || rep.GoalStoreMode == "sharded" || (rep.ConsensusMode != "" && rep.ConsensusMode != "single") {
			fmt.Fprintf(w, " protocol=v%d goal_store=%s shards=%d consensus=%s causal_sod=%t epoch_chain=%t epoch=#%d root=%s",
				rep.ProtocolVersion, nonEmptyStr(rep.GoalStoreMode, "default"), rep.ShardCount,
				nonEmptyStr(rep.ConsensusMode, "single"), rep.CausalSoDVerified, rep.EpochChainVerified,
				rep.EpochHeight, shortStr(rep.StateRoot, 12))
		}
		fmt.Fprintln(w)
	}
	for _, it := range rep.Items {
		st := "OK"
		if !it.Verified {
			st = "ERR"
		}
		if it.Outcome != "" || it.Head != "" {
			fmt.Fprintf(w, "  [%-3s] %-26s %-26s outcome=%-16s head=%s", st, it.Kind, it.Name, it.Outcome, shortStr(it.Head, 12))
		} else {
			fmt.Fprintf(w, "  [%-3s] %-26s %-26s %s", st, it.Kind, it.Name, it.Detail)
		}
		if it.Error != "" {
			fmt.Fprintf(w, " err=%s", it.Error)
		}
		fmt.Fprintln(w)
	}
}

func printSwarmPretty(raw []byte) {
	var resp struct {
		Outcome *struct {
			Version      int    `json:"version"`
			ViewRevision uint64 `json:"view_revision"`
			Text         string `json:"text"`
		} `json:"outcome"`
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
	if o := resp.Outcome; o != nil && o.Version == 1 && o.ViewRevision == sw.BoardSeq && o.Text != "" {
		fmt.Println(o.Text)
	} else {
		fmt.Println("No current outcome available. Verification and delivery are unknown.")
	}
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
