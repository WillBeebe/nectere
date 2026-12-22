package swarm

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestCogitamusMemoryPin(t *testing.T) {
	const room = "refinements-v1-test"
	root := t.TempDir()
	noErr(t, os.Mkdir(filepath.Join(root, room), 0700))
	counts := [27]int{}
	counts[0], counts[1], counts[2] = 2, 5, 1
	counts[24], counts[25] = 2, 2
	raw := fmt.Sprintf(`{"schema":"%s","group":"%s","previous":null,"writers":1,"counts":%s,"registry":"%s"}`, memoria.Schema, room, mustCountsJSON(t, counts), strings.Repeat("a", 64))
	pin := fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
	path := filepath.Join(root, room, pin+".json")
	noErr(t, os.WriteFile(path, []byte(raw), 0600))
	t.Setenv("NECTERE_REFINEMENT_MEMORY_DIR", root)
	t.Setenv("NECTERE_REFINEMENT_MEMORY_ROOM", room)
	t.Setenv("NECTERE_REFINEMENT_MEMORY_VERSION", pin)
	bank := openRefinementMemory()
	meta := map[string]string{"outcome": "applied"}
	bank.annotate(meta, 1, 1)
	wantEq(t, meta["memoria_version"], pin)
	wantEq(t, meta["memoria_forecast"], "false")
	wantEq(t, meta["outcome"], "applied")
	bank.annotate(meta, 5, 8)
	wantEq(t, meta["memoria_forecast"], "abstain")
	noErr(t, os.WriteFile(path, []byte("changed"), 0600))
	meta = map[string]string{}
	openRefinementMemory().annotate(meta, 1, 1)
	wantEq(t, meta["memoria_forecast"], "unavailable")
	wantEq(t, meta["memoria_version"], "")
	bank.annotate(meta, 1, 1)
	wantEq(t, meta["memoria_forecast"], "false")
}

func mustCountsJSON(t *testing.T, counts [27]int) []byte {
	t.Helper()
	raw, err := json.Marshal(counts)
	noErr(t, err)
	return raw
}

// Opt-in cross-language test. A real signed swarm supplies the candidate
// references. Measurements below are synthetic and confined to a test room.
func exerciseRefinementBridge(t *testing.T, f *swarmFixture, snap *SwarmSnapshot, expected int) {
	t.Helper()
	if os.Getenv("NECTERE_TEST_REFINEMENT_MEMORY") != "1" {
		return
	}
	board, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: f.id, CallerConvID: f.coordConv, SinceSeqExplicit: true,
		Author: PlannerCogitamus, Format: "full", Actions: []string{"plan_refinement"},
	})
	noErr(t, err)
	root := t.TempDir()
	save := func(name string, data any) string {
		raw, e := json.Marshal(data)
		noErr(t, e)
		p := filepath.Join(root, name)
		noErr(t, os.WriteFile(p, raw, 0600))
		return p
	}
	tools := filepath.Join("..", "..", "experiments", "latent-coordination", "cogito", "memory", "refinements")
	run := func(name string, in []byte, args ...string) []byte {
		cmd := exec.CommandContext(t.Context(), "node", append([]string{filepath.Join(tools, name)}, args...)...)
		cmd.Stdin = bytes.NewReader(in)
		out, e := cmd.CombinedOutput()
		if e != nil {
			t.Fatalf("%s: %v %s", name, e, out)
		}
		return out
	}
	raw := run("candidates.cjs", nil, save("status.json", map[string]any{"swarm": snap}), save("board.json", board))
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	wantEq(t, len(lines), expected)
	if bytes.Contains(raw, []byte(f.id)) || bytes.Contains(raw, []byte("field recorder")) {
		t.Fatal("private text in export")
	}
	if expected != 5 {
		return
	}
	var rows bytes.Buffer
	sum := func(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }
	for i := 0; i < 12; i++ {
		var c map[string]any
		noErr(t, json.Unmarshal(lines[i%len(lines)], &c))
		if i >= len(lines) {
			for _, k := range []string{"goal_id", "base_head", "plan_head", "task_id"} {
				c[k] = sum(fmt.Sprint(i, k))
			}
		}
		noErr(t, json.NewEncoder(&rows).Encode(map[string]any{"candidate": c, "kind": "measured_refinement_v1", "result_hash": sum(fmt.Sprint(i, "result")), "evidence_hash": sum(fmt.Sprint(i, "proof")), "independent": true, "outcome": "false"}))
	}
	const room = "refinements-v1-fixture"
	out := run("bridge.cjs", rows.Bytes(), "publish", root, room)
	var receipt struct{ Version string }
	noErr(t, json.Unmarshal(out, &receipt))
	t.Setenv("NECTERE_REFINEMENT_MEMORY_DIR", root)
	t.Setenv("NECTERE_REFINEMENT_MEMORY_ROOM", room)
	t.Setenv("NECTERE_REFINEMENT_MEMORY_VERSION", receipt.Version)
	m := openRefinementMemory()
	for i := 1; i <= 5; i++ {
		meta := map[string]string{}
		m.annotate(meta, i, 1)
		wantEq(t, meta["memoria_forecast"], "false")
		wantEq(t, meta["memoria_version"], receipt.Version)
	}
}
