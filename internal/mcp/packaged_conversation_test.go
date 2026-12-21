package mcp_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

// Verify the actual release executables, using only an isolated operator
// account and a freshly seeded graph. No capture device or model is used.
func TestPackagedFari5Conversation(t *testing.T) {
	root := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	if root == "" {
		t.Skip("requires an extracted release bundle")
	}
	dir := t.TempDir()
	daemon, _ := launchPackagedDaemon(t, root, dir, true)
	const actor = "timing-smoke"
	raw := daemon.call(t, actor, "nex_swarm_init", map[string]any{
		"title": "Packaged Fari 5", "planner": "manual", "goal_purpose": "Check the installed four-track adapter",
		"auto_dispatch": false, "auto_settle": false, "workspace_uris": []string{"file://" + dir},
	})
	var seed swarm.SwarmSnapshot
	if err := json.Unmarshal(raw, &seed); err != nil || seed.SwarmID == "" {
		t.Fatal("missing smoke swarm", err)
	}
	id := seed.SwarmID
	// The live scheduler may immediately claim a ready task. Hold a
	// dependent task so this test never needs to interrupt an active worker.
	daemon.call(t, actor, "nex_task_create", map[string]any{
		"swarm_id": id, "name": "input", "purpose": "Await observations", "cost_tier": "trivial",
	})
	daemon.call(t, actor, "nex_task_create", map[string]any{
		"swarm_id": id, "name": "spec", "purpose": "Verify the release adapter", "cost_tier": "trivial",
		"depends_on": []string{"input"},
	})

	var input bytes.Buffer
	zero, one := 0, 1
	white := bytes.Repeat([]byte{255}, 64*36)
	steps := []timingapi.Step{
		{Kind: "still", Data: white},
		{Kind: "video", Slot: &zero, Data: make([]byte, 64*36)},
		{Kind: "video", Slot: &one, Data: white},
		{Kind: "audio", Slot: &zero, Data: make([]byte, 640)},
		{Kind: "audio", Slot: &one, Data: bytes.Repeat([]byte{0, 1, 0, 255}, 160)},
		{Kind: "caption", Revision: 1, Partial: true, Text: "apart"},
		{Kind: "caption", Revision: 2, Text: "together"},
		{Kind: "finish"},
	}
	for _, s := range steps {
		if err := json.NewEncoder(&input).Encode(s); err != nil {
			t.Fatal(err)
		}
	}
	base := fmt.Sprintf("http://127.0.0.1:%d", daemon.rt.Port)
	cmd := exec.CommandContext(t.Context(), filepath.Join(root, "bin", "nectere-voice"),
		"-nectere", base, "-swarm", id, "-timing", "-", "-hold-if-yes", "spec")
	cmd.Env = []string{"HOME=" + dir, "NECTERE_TOKEN=" + daemon.rt.Token}
	cmd.Stdin = &input
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("packaged timing call: %v %s", err, stderr.String())
	}
	lines := bytes.Split(bytes.TrimSpace(output), []byte("\n"))
	if len(lines) != len(steps) {
		t.Fatalf("got %d replies for %d steps", len(lines), len(steps))
	}
	for i, line := range lines {
		var r timingapi.Reply
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		final := i == len(lines)-1
		if r.Continuation != "" || r.Applied != final || r.Checkpoint != final || r.Error != "" || r.Gaps != 0 || r.Dropped != 0 {
			t.Fatalf("unexpected authority or data loss at step %d", i)
		}
		if i >= 5 {
			expected := []struct {
				status, verdict string
				receipt         uint64
			}{{"preview", "no", 6}, {"preview", "yes", 7}, {"final", "yes", 11}}[i-5]
			if r.Status != expected.status || r.Verdict != expected.verdict || r.Receipt != expected.receipt {
				t.Fatalf("step %d got %s/%s receipt %d", i, r.Status, r.Verdict, r.Receipt)
			}
			t.Logf("%s %s receipt=%d applied=%t checkpoint=%t", r.Status, r.Verdict, r.Receipt, r.Applied, r.Checkpoint)
		}
	}
	var result struct{ Swarm swarm.SwarmSnapshot }
	daemon.request(t, http.MethodGet, "/api/swarms/"+id, nil, &result)
	if task := result.Swarm.Tasks["spec"]; task == nil || task.Status != swarm.TaskStatusWaitingHold {
		t.Fatal("manager did not persist the verified hold")
	}
}
