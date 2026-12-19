// Run isolated pairs of patch proposals through the installed Nectere MCP bridge.
// The separate judge is the only process that compiles submissions.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type M = map[string]any
type problem struct {
	ID, Origin, Brief, Broken string
	Imports                   []string
}
type client struct {
	n, seq  int
	dir, id string
	cmd     *exec.Cmd
	in      io.WriteCloser
	out     *json.Decoder
}

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func write(p string, v any) {
	b, e := json.Marshal(v)
	check(e)
	check(os.WriteFile(p+".tmp", b, 0600))
	check(os.Rename(p+".tmp", p))
}
func load(p string, v any) bool {
	b, e := os.ReadFile(p)
	if os.IsNotExist(e) {
		return false
	}
	check(e)
	check(json.Unmarshal(b, v))
	return true
}
func str(m M, k string) string  { s, _ := m[k].(string); return s }
func as(m M, k string) M        { v, _ := m[k].(M); return v }
func integer(m M, k string) int { v, _ := m[k].(float64); return int(v) }
func (c *client) log(f string, args ...any) {
	fmt.Printf("%s %03d %s\n", time.Now().UTC().Format("15:04:05"), c.n, fmt.Sprintf(f, args...))
}
func (c *client) rpc(method string, p M) M {
	c.seq++
	req := M{"jsonrpc": "2.0", "method": method, "params": p}
	if method != "notifications/initialized" {
		req["id"] = c.seq
	}
	check(json.NewEncoder(c.in).Encode(req))
	if req["id"] == nil {
		return nil
	}
	for {
		var x M
		check(c.out.Decode(&x))
		if integer(x, "id") != c.seq {
			continue
		}
		if y := as(x, "error"); y != nil {
			panic(str(y, "message"))
		}
		return as(x, "result")
	}
}
func (c *client) call(tool string, p M) M {
	if c.id != "" {
		p["swarm_id"] = c.id
	}
	r := c.rpc("tools/call", M{"name": tool, "arguments": p})
	if r["isError"] == true {
		msg := "MCP error"
		if a, _ := r["content"].([]any); len(a) > 0 {
			if y, ok := a[0].(M); ok {
				msg = str(y, "text")
			}
		}
		panic(fmt.Sprintf("%s: %.380s", tool, msg))
	}
	return as(r, "structuredContent")
}
func (c *client) close() {
	if c.in != nil {
		c.in.Close()
	}
	if c.cmd != nil && c.cmd.Process != nil {
		c.cmd.Wait()
	}
}
func (c *client) start(t problem) {
	path, e := filepath.Abs(fmt.Sprintf("lanes/%03d", c.n))
	check(e)
	check(os.MkdirAll(path, 0700))
	c.dir = fmt.Sprintf("trials/%03d/", c.n)
	check(os.MkdirAll(c.dir, 0700))
	var prior struct{ Session, Task, ID string }
	if !load(c.dir+"root.json", &prior) {
		prior.Session = fmt.Sprintf("repair-%d-%03d", time.Now().UnixNano(), c.n)
		prior.Task = t.ID
		write(c.dir+"root.json", prior)
	}
	if prior.Task != t.ID {
		panic("different case on resume")
	}
	c.cmd = exec.Command(filepath.Join(os.Getenv("PLUGIN_ROOT"), "bin", "nectere-mcp"))
	c.cmd.Dir = path
	c.cmd.Env = append(os.Environ(), "NECTERE_MCP_SESSION_IDENTITY="+prior.Session)
	c.in, e = c.cmd.StdinPipe()
	check(e)
	out, e := c.cmd.StdoutPipe()
	check(e)
	c.out = json.NewDecoder(out)
	check(c.cmd.Start())
	c.rpc("initialize", M{"protocolVersion": "2025-03-26", "capabilities": M{}, "clientInfo": M{"name": "local-go-repair", "version": "1.0"}})
	c.rpc("notifications/initialized", M{})
	c.id = prior.ID
	if c.id == "" {
		title := fmt.Sprintf("Go patch %03d %s", c.n, t.ID)
		root := c.call("nex_swarm_init", M{"title": title, "goal_purpose": "Produce a corrected Go implementation in an artifact. " + t.Brief,
			"workspace_uris": []string{"file://" + path}, "permission_policy": "bounded_research", "placement_policy": "local_only",
			"guided_review": true, "auto_settle": false, "auto_dispatch": false, "read_only": true, "max_auto_rework": 2, "infra_retry_budget": 1,
			"dynamic_model_policy": M{"mode": "active", "start_routing_enabled": true, "treatment_pct": 100}})
		c.id = str(root, "swarm_id")
		if c.id == "" {
			root = as(c.call("nex_swarm_status", M{}), "swarm")
			c.id = str(root, "swarm_id")
		}
		if c.id == "" || str(root, "title") != title {
			panic("missing root ID or title mismatch")
		}
		prior.ID = c.id
		write(c.dir+"root.json", prior)
		c.log("enrolled %s", t.ID)
	}
}
func (c *client) run(t problem) {
	start := time.Now()
	spec := "Repair this Go snippet. " + t.Brief + "\nImports already supplied in the implementation file: " + strings.Join(t.Imports, ", ") + ". Preserve all declarations, signatures and import use. Keep unrelated behavior.\n" + t.Broken
	worker := "Task repair. Read-only workspace, code deliverable via Nectere only. No edits, tools outside Nectere, or external actions. All input follows. The coordinator assigns you. Submit nex_work_report for repair, outcome completed, slot output, content ONLY the complete corrected raw Go declarations without package, imports, markdown or comments about the fix. Put explanation in summary only. Include additional_slots.metrics_json as a JSON string. If sent back, correct and resubmit a complete replacement.\n" + spec
	verifier := "Independently check the repair artifact via nex_artifact_read (task_name repair, slot output). Compare closely to the complete input below. Think through boundary cases, Go syntax and supplied imports. Sign nex_witness_review for repair. Dissent with a specific reason if incorrect. The coordinator runs regression tests separately, you need no device, shell or edits. Do not require execution logs. Review each subsequent generation independently.\n" + spec
	seq := 0
	digest := "start"
	for time.Since(start) < 300*time.Second {
		p := M{"status_digest": digest}
		if seq > 0 {
			p["after_seq"] = seq
			p["wait_seconds"] = 12
		}
		stat := c.call("nex_swarm_status", p)
		snap := as(stat, "swarm")
		if str(snap, "swarm_id") != c.id {
			panic("swarm ID mismatch")
		}
		if str(snap, "status") != "active" {
			c.log("terminal %s", str(snap, "status"))
			return
		}
		seq = integer(snap, "board_seq")
		digest = str(stat, "status_digest")
		if stat["unchanged"] == true {
			continue
		}
		members := as(snap, "members")
		task := as(as(snap, "tasks"), "repair")
		var create []M
		for _, m := range []M{
			{"name": "witness", "role": "verifier", "brief": verifier, "start_parked": true, "workspace": "inherit", "transport": "local"},
			{"name": "coder", "role": "worker", "agent": "micro-shard-scout", "model": "auto", "allow_spillover": true, "brief": worker, "start_parked": true, "workspace": "inherit", "transport": "local"}} {
			if members[str(m, "name")] == nil {
				create = append(create, m)
			}
		}
		if len(create) > 0 {
			c.call("nex_worker_spawn", M{"members": create})
			c.log("spawned")
			seq = 0
			continue
		}
		if task == nil {
			c.call("nex_task_create", M{"name": "repair", "read_only": true, "purpose": spec, "outputs": []string{"output", "metrics_json"}, "cost_tier": "trivial", "witnesses": []string{"witness"}, "acceptance_criteria": "Submit complete corrected declarations in output. No package, import block or markdown. Independent approval and passing local regression tests required."})
			seq = 0
			continue
		}
		phase := str(task, "status")
		gen := integer(task, "generation")
		reviews, _ := task["reviews"].([]any)
		c.log("%s gen=%d reviews=%d", phase, gen, len(reviews))
		write(c.dir+"phase.json", M{"status": phase, "gen": gen, "reviews": len(reviews), "claimed": task["claimed_at"], "reported": task["reported_at"]})
		switch phase {
		case "pending", "ready", "declared", "unclaimed":
			c.call("nex_task_claim", M{"task_name": "repair", "assignee": "coder"})
			seq = 0
		case "accepted":
			c.finish("completed")
			return
		case "reported", "reviewed":
			base := c.dir + strconv.Itoa(gen)
			if _, err := os.Stat(base + ".go.txt"); os.IsNotExist(err) {
				r := c.call("nex_artifact_read", M{"task_name": "repair", "slot": "output"})
				if r["truncated"] == true || len(str(r, "content")) > 16384 {
					panic("oversize output")
				}
				check(os.WriteFile(base+".tmp", []byte(str(r, "content")), 0600))
				check(os.Rename(base+".tmp", base+".go.txt"))
			}
			if len(reviews) == 0 {
				continue
			}
			var verdict struct {
				Pass bool
				Why  string
			}
			for !load(base+".score", &verdict) {
				if time.Since(start) > 300*time.Second {
					panic("waiting for judge")
				}
				time.Sleep(150 * time.Millisecond)
			}
			decision := "accept"
			reason := "Independent approval and Go regression tests passed."
			if !verdict.Pass {
				decision = "reject"
				reason = verdict.Why
			}
			witnessed := false
			for _, it := range reviews {
				r := it.(M)
				if str(r, "witness") == "witness" {
					witnessed = true
				}
				if r["dissent"] == true {
					decision = "reject"
					reason = fmt.Sprintf("Witness: %.500s. %s", str(r, "assessment"), verdict.Why)
				}
			}
			if !witnessed {
				panic("missing named witness")
			}
			if decision == "reject" && gen >= 3 {
				c.finish("cancelled")
				return
			}
			c.log("resolve=%s test=%t", decision, verdict.Pass)
			c.call("nex_task_resolve", M{"task_name": "repair", "outcome": decision, "reason": reason, "auto_reclaim": decision == "reject"})
			seq = 0
		case "failed", "rejected", "cancelled":
			c.finish("cancelled")
			return
		}
	}
	c.log("elapsed limit")
	c.finish("cancelled")
}
func (c *client) finish(status string) {
	c.call("nex_worker_manage", M{"action": "finish", "status": status, "kill_members": true})
	c.log("finished %s", status)
}
func main() {
	if len(os.Args) != 3 {
		panic("runner FIRST_PAIR LAST_PAIR")
	}
	first, e := strconv.Atoi(os.Args[1])
	check(e)
	last, e := strconv.Atoi(os.Args[2])
	check(e)
	if first < 1 || last < first || last > 50 || last-first >= 10 || (first-1)/10 != (last-1)/10 {
		panic("choose pairs within a single block of ten")
	}
	here, e := os.Getwd()
	check(e)
	if os.Getenv("NECTERE_DATA_DIR") != here+"/data" || os.Getenv("NECTERE_RUNTIME_FILE") != here+"/data/runtime.json" || os.Getenv("NECTERE_AUTO_DAEMON") != "0" || os.Getenv("PLUGIN_ROOT") == "" {
		panic("requires a dedicated local data directory and installed bridge")
	}
	var all []problem
	if !load("cases.json", &all) || len(all) < last {
		panic("missing cases")
	}
	var wg sync.WaitGroup
	bad := make(chan bool, 20)
	for pair := first; pair <= last; pair++ {
		t := all[pair-1]
		var cs []*client
		for n := pair*2 - 1; n <= pair*2; n++ {
			c := &client{n: n}
			c.start(t)
			cs = append(cs, c)
		}
		for _, c := range cs {
			wg.Go(func() {
				defer c.close()
				defer func() {
					if x := recover(); x != nil {
						c.log("attention %v", x)
						bad <- true
					}
				}()
				c.run(t)
			})
		}
	}
	wg.Wait()
	if len(bad) > 0 {
		os.Exit(1)
	}
}
