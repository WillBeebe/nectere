// Private MCP transport follows the original coding trial. Keep one bridge
// session per root for the full pair, including any recovery.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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
	c.cmd.Stderr = os.Stderr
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
		title := fmt.Sprintf("Reader trial %03d %s", c.n, t.ID)
		root := c.call("nex_swarm_init", M{"title": title, "planner": "manual", "goal_purpose": "Produce a corrected Go implementation in an artifact. " + t.Brief,
			"workspace_uris": []string{"file://" + path}, "permission_policy": "bounded_research", "placement_policy": "local_only",
			"guided_review": true, "auto_settle": false, "auto_dispatch": false, "read_only": true, "max_auto_rework": 2, "infra_retry_budget": 1,
			"dynamic_model_policy": M{"mode": "off", "start_routing_enabled": false}})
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
