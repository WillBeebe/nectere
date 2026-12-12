package mcp_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type packagedDaemon struct{ rt mcp.RuntimeInfo }

func startPackagedDaemon(t *testing.T, root, dir string) (*packagedDaemon, func()) {
	t.Helper()
	cmd := exec.Command(filepath.Join(root, "sidecars", "dag_runner", "dag-runner"))
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "PLUGIN_DATA=" + dir, "PLUGIN_ROOT=" + root, "ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + dir, "ANTIGRAVITY_SIDECAR_WEB_PORT=0"}
	for _, key := range []string{"NECTERE_OPERATION_JOURNAL", "NECTERE_ROLLBACK_GUARD_BINARY", "NECTERE_ROLLBACK_GUARD_SHA256"} {
		if val := os.Getenv(key); val != "" {
			cmd.Env = append(cmd.Env, key+"="+val)
		}
	}
	logFile, err := os.CreateTemp(dir, "daemon-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); logFile.Close(); close(done) }()
	stop := sync.OnceFunc(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if waitErr != nil {
				t.Errorf("dag-runner exit: %v", waitErr)
			}
		case <-time.After(10 * time.Second):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-done
			t.Error("dag-runner failed to shut down")
		}
	})
	t.Cleanup(stop)
	deadline := time.After(20 * time.Second)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			t.Fatalf("dag-runner startup failed: %v; %s", waitErr, mustReadExt(t, logFile.Name()))
		case <-deadline:
			t.Fatal("dag-runner failed to publish its loopback runtime")
		case <-ticker.C:
			data, err := os.ReadFile(filepath.Join(dir, "runtime.json"))
			var rt mcp.RuntimeInfo
			if err == nil && json.Unmarshal(data, &rt) == nil && rt.PID == cmd.Process.Pid && rt.Port > 0 {
				return &packagedDaemon{rt}, stop
			}
		}
	}
}

func (d *packagedDaemon) request(t *testing.T, method, path string, body, out any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", d.rt.Port, path), bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+d.rt.Token)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 40 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: HTTP %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatal(err)
	}
}

func (d *packagedDaemon) call(t *testing.T, actor, tool string, args map[string]any) json.RawMessage {
	t.Helper()
	args[mcp.CallerConvField], args[mcp.CallerStepField], args[mcp.CallerSigField] = actor, 1, mcp.SignCaller(d.rt.HMACKey, actor, 1, tool)
	var res struct {
		IsError bool `json:"isError"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Structured json.RawMessage `json:"structuredContent"`
	}
	d.request(t, http.MethodPost, "/api/mcp/call", map[string]any{"name": tool, "arguments": args}, &res)
	if res.IsError {
		t.Fatalf("%s: %v", tool, res.Content)
	}
	return res.Structured
}

// Exercise the binary and authenticated HTTP/MCP path for both verdicts.
func TestPackagedWitnessReview(t *testing.T) {
	root := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	if root == "" {
		root = t.TempDir()
		dest := filepath.Join(root, "agents", "zero-token-gate-witness")
		if err := os.MkdirAll(dest, 0755); err != nil {
			t.Fatal(err)
		}
		manifest, err := os.ReadFile("../../agents/zero-token-gate-witness/agent.json")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dest, "agent.json"), manifest, 0644); err != nil {
			t.Fatal(err)
		}
		for name, dest := range map[string]string{"dag-runner": "sidecars/dag_runner/dag-runner", "nectere-gate-witness": "bin/nectere-gate-witness"} {
			cmd := exec.Command("go", "build", "-o", filepath.Join(root, dest), "../../cmd/"+name)
			if data, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("build %s: %v %s", name, err, data)
			}
		}
	}
	dir := t.TempDir()
	if os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT") != "" {
		ctl := exec.Command(filepath.Join(root, "bin", "dag-ctl"), "validate", filepath.Join(root, "pipelines", "research_audit_synthesize.yaml"))
		ctl.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "PLUGIN_DATA=" + dir, "ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + dir}
		if output, err := ctl.CombinedOutput(); err != nil {
			t.Fatalf("packaged DAG validation: %v %s", err, output)
		}
	}
	open := func() (*packagedDaemon, func()) { return startPackagedDaemon(t, root, dir) }
	repo := t.TempDir()
	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=Nectere fixture", "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false"}, args...)...)
		cmd.Dir = dir
		raw, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v %s", args[0], err, raw)
		}
		return strings.TrimSpace(string(raw))
	}
	runGit(repo, "init", "-q")
	write := func(dir, name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write(repo, "release.txt", "draft\n")
	write(repo, "check.sh", "printf 'release candidate\\n' | cmp - release.txt\n")
	runGit(repo, "add", "release.txt", "check.sh")
	runGit(repo, "commit", "-qm", "Add release fixture")
	h, close := open()
	const coord = "first-swarm-coordinator"
	init := h.call(t, coord, "nex_swarm_init", map[string]any{"title": "First swarm", "goal_purpose": "Verify the reported artifact", "auto_dispatch": false, "auto_settle": false, "workspace_uris": []string{"file://" + repo}})
	var created swarm.SwarmSnapshot
	if err := json.Unmarshal(init, &created); err != nil || created.SwarmID == "" {
		t.Fatal("missing swarm identity", err)
	}
	sid := created.SwarmID
	h.call(t, coord, "nex_worker_spawn", map[string]any{"swarm_id": sid, "members": []map[string]any{
		{"name": "worker", "role": "worker", "brief": "Prepare artifact", "start_parked": true, "workspace": "worktree"},
		{"name": "witness", "role": "verifier", "agent": "zero-token-gate-witness", "brief": "Check release digest", "start_parked": true},
	}})
	snapshot := func() *swarm.SwarmSnapshot {
		t.Helper()
		var res struct {
			Swarm *swarm.SwarmSnapshot `json:"swarm"`
		}
		h.request(t, http.MethodGet, "/api/swarms/"+sid, nil, &res)
		if res.Swarm == nil {
			t.Fatal("swarm missing")
		}
		return res.Swarm
	}
	worker := snapshot().Members["worker"]
	if worker.Worktree == nil {
		t.Fatal("missing isolated worker worktree")
	}
	wd := worker.Worktree.Path
	check := func() error { cmd := exec.Command("sh", "check.sh"); cmd.Dir = wd; return cmd.Run() }
	if check() == nil {
		t.Fatal("expected the uncorrected release fixture to fail")
	}
	content := "release candidate\n"
	criteria := fmt.Sprintf(`{"artifact_sha256":"%x"}`, sha256.Sum256([]byte(content)))
	call := func(actor, tool string, args map[string]any) {
		t.Helper()
		args["swarm_id"] = sid
		h.call(t, actor, tool, args)
	}
	report := func(task, content, summary string) {
		t.Helper()
		call(worker.ConversationID, "nex_work_report", map[string]any{"task_name": task, "content": content, "summary": summary})
	}
	requireReview := func(name string, gen uint64, dissent bool) {
		t.Helper()
		task := snapshot().Tasks[name]
		if task.Generation != gen || len(task.Reviews) != 1 || task.Reviews[0].Witness != "witness" || task.Reviews[0].Dissent != dissent {
			t.Fatalf("generation %d, expected dissent=%v for %s: got gen=%d reviews=%+v", gen, dissent, name, task.Generation, task.Reviews)
		}
	}
	call(coord, "nex_task_create", map[string]any{"name": "candidate", "purpose": "Correct release text", "acceptance_criteria": criteria, "witnesses": []string{"witness"}})
	call(coord, "nex_task_create", map[string]any{"name": "summary", "purpose": "Confirm the approved release", "acceptance_criteria": criteria, "depends_on": []string{"candidate"}, "witnesses": []string{"witness"}})
	call(coord, "nex_task_claim", map[string]any{"task_name": "candidate", "assignee": "worker"})
	report("candidate", string(mustReadExt(t, filepath.Join(wd, "release.txt"))), "Release check failed")
	requireReview("candidate", 1, true)
	if snapshot().Tasks["summary"].Status != swarm.TaskStatusWaitingDeps {
		t.Fatal("dissenting work unlocked downstream task")
	}
	call(coord, "nex_task_resolve", map[string]any{"task_name": "candidate", "outcome": "reject", "auto_reclaim": true, "reason": "Release digest mismatch"})
	write(wd, "release.txt", content)
	if err := check(); err != nil {
		t.Fatal(err)
	}
	runGit(wd, "add", "release.txt")
	runGit(wd, "commit", "-qm", "Correct release text")
	report("candidate", string(mustReadExt(t, filepath.Join(wd, "release.txt"))), "Release check passed at "+runGit(wd, "rev-parse", "HEAD"))
	requireReview("candidate", 2, false)
	call(coord, "nex_task_resolve", map[string]any{"task_name": "candidate", "outcome": "accept", "reason": "Independent digest check passed"})
	before := snapshot()
	if before.Tasks["candidate"].Status != swarm.TaskStatusAccepted || before.Tasks["summary"].Status != swarm.TaskStatusUnclaimed {
		t.Fatal("accepted artifact did not unlock summary")
	}
	call(coord, "nex_task_claim", map[string]any{"task_name": "summary", "assignee": "worker"})
	before = snapshot()
	if len(before.Tasks["summary"].PinnedDeps) != 1 {
		t.Fatal("missing accepted dependency pin")
	}
	close()
	h, close = open()
	after := snapshot()
	if after.BoardSeq != before.BoardSeq || !reflect.DeepEqual(before.Tasks["summary"].PinnedDeps, after.Tasks["summary"].PinnedDeps) ||
		before.Tasks["candidate"].ReportHash != after.Tasks["candidate"].ReportHash {
		t.Fatal("checkpoint changed across restart")
	}
	requireReview("candidate", 2, false)
	report("summary", content, "Confirmed approved release")
	requireReview("summary", 1, false)
	call(coord, "nex_task_resolve", map[string]any{"task_name": "summary", "outcome": "accept", "reason": "Verified receipt"})
	var proof swarm.SwarmProofReport
	h.request(t, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]bool{"raw": false}, &proof)
	if !proof.AllVerified {
		t.Fatalf("proof verification failed: %+v", proof)
	}
	call(coord, "nex_worker_manage", map[string]any{"action": "finish", "status": "completed"})
	close()
	if os.Getenv("NECTERE_OPERATION_JOURNAL") == "1" {
		checkPackagedRollback(t, root, dir, sid)
	}
}

func checkPackagedRollback(t *testing.T, root, dir, swarmID string) {
	t.Helper()
	inspect := func() []byte {
		t.Helper()
		cmd := exec.Command(filepath.Join(root, "sidecars", "dag_runner", "dag-runner"), "--inspect-operations", dir)
		raw, err := cmd.Output()
		if err != nil {
			t.Fatalf("inspect operation journal: %v", err)
		}
		return raw
	}
	before := inspect()
	var records []struct {
		SwarmID string `json:"swarm_id"`
		Kind    string `json:"kind"`
		Phase   string `json:"phase"`
	}
	if err := json.Unmarshal(before, &records); err != nil {
		t.Fatal(err)
	}
	confirmed := map[string]int{}
	for _, r := range records {
		if r.SwarmID == swarmID && r.Phase == "confirmed" {
			confirmed[r.Kind]++
		}
	}
	for _, kind := range []string{"task_claim_v1", "task_report_v1", "task_review_v1"} {
		if confirmed[kind] < 3 {
			t.Fatalf("missing confirmed %s operations: %v", kind, confirmed)
		}
	}
	guard := os.Getenv("NECTERE_ROLLBACK_GUARD_BINARY")
	binary, err := os.ReadFile(guard)
	if err != nil || !strings.EqualFold(fmt.Sprintf("%x", sha256.Sum256(binary)), os.Getenv("NECTERE_ROLLBACK_GUARD_SHA256")) {
		t.Fatal("rollback probe requires pinned reader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, guard)
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + dir, "PLUGIN_ROOT=" + root, "PLUGIN_DATA=" + dir, "ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + dir}
	if output, err := cmd.CombinedOutput(); err == nil || !bytes.Contains(output, []byte("incompatible durable swarm state")) {
		t.Fatalf("rollback reader must reject writable startup: %v %s", err, output)
	}
	if !bytes.Equal(before, inspect()) {
		t.Fatal("rollback probe changed operation records")
	}
}

// The plugin copy is disposable: testing a missing executable must never alter
// an installed plugin or the rollback binary supplied by an operator.
func isolatedWitnessPlugin(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	source := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	for relative, command := range map[string]string{
		"agents/zero-token-gate-witness/agent.json": "",
		"sidecars/dag_runner/dag-runner":            "dag-runner",
		"bin/nectere-gate-witness":                  "nectere-gate-witness",
	} {
		dest := filepath.Join(root, relative)
		if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
			t.Fatal(err)
		}
		if source == "" && command != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			cmd := exec.CommandContext(ctx, "go", "build", "-o", dest, "../../cmd/"+command)
			output, err := cmd.CombinedOutput()
			cancel()
			if err != nil {
				t.Fatalf("build %s: %v %s", command, err, output)
			}
			continue
		}
		from := filepath.Join(source, relative)
		if source == "" {
			from = filepath.Join("../..", relative)
		}
		data, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		mode := os.FileMode(0644)
		if command != "" {
			mode = 0755
		}
		if err := os.WriteFile(dest, data, mode); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestPackagedWitnessPendingReviewResumesAfterRestart(t *testing.T) {
	root, dir := isolatedWitnessPlugin(t), t.TempDir()
	t.Setenv("NECTERE_OPERATION_JOURNAL", "1")
	if os.Getenv("NECTERE_ROLLBACK_GUARD_BINARY") == "" && os.Getenv("NECTERE_ROLLBACK_GUARD_SHA256") == "" {
		// Local integration runs use an actual compatible native binary. The
		// release smoke can supply its separately pinned reader-only artifact.
		guard := filepath.Join(root, "sidecars", "dag_runner", "dag-runner")
		t.Setenv("NECTERE_ROLLBACK_GUARD_BINARY", guard)
		t.Setenv("NECTERE_ROLLBACK_GUARD_SHA256", fmt.Sprintf("%x", sha256.Sum256(mustReadExt(t, guard))))
	}
	h, stop := startPackagedDaemon(t, root, dir)
	const coord, content = "pending-review-coordinator", "verified release\n"
	var created swarm.SwarmSnapshot
	raw := h.call(t, coord, "nex_swarm_init", map[string]any{
		"title": "Pending executable review", "goal_purpose": "Resume an undelivered signed review", "auto_dispatch": false, "auto_settle": false,
	})
	if err := json.Unmarshal(raw, &created); err != nil || created.SwarmID == "" {
		t.Fatal("missing swarm identity", err)
	}
	sid := created.SwarmID
	call := func(actor, tool string, args map[string]any) {
		t.Helper()
		args["swarm_id"] = sid
		h.call(t, actor, tool, args)
	}
	snapshot := func() *swarm.SwarmSnapshot {
		t.Helper()
		var result struct {
			Swarm *swarm.SwarmSnapshot `json:"swarm"`
		}
		h.request(t, http.MethodGet, "/api/swarms/"+sid, nil, &result)
		if result.Swarm == nil {
			t.Fatal("swarm missing")
		}
		return result.Swarm
	}
	call(coord, "nex_worker_spawn", map[string]any{"members": []map[string]any{
		{"name": "worker", "role": "worker", "brief": "Prepare release", "start_parked": true},
		{"name": "witness", "role": "verifier", "agent": "zero-token-gate-witness", "brief": "Verify release", "start_parked": true},
	}})
	worker := snapshot().Members["worker"]
	call(coord, "nex_task_create", map[string]any{"name": "release", "purpose": "Verify release digest", "read_only": true,
		"acceptance_criteria": fmt.Sprintf(`{"artifact_sha256":"%x"}`, sha256.Sum256([]byte(content))), "witnesses": []string{"witness"}})
	call(coord, "nex_task_claim", map[string]any{"task_name": "release", "assignee": "worker"})
	// Stop the enrolled witness process before removing its disposable binary.
	// The next daemon can commit the report, but cannot deliver its review turn.
	stop()
	witness := filepath.Join(root, "bin", "nectere-gate-witness")
	if err := os.Rename(witness, witness+".disabled"); err != nil {
		t.Fatal(err)
	}
	h, stop = startPackagedDaemon(t, root, dir)
	call(worker.ConversationID, "nex_work_report", map[string]any{"task_name": "release", "content": content, "summary": "Release ready"})
	pending := snapshot().Tasks["release"]
	if pending.Status != swarm.TaskStatusReported || pending.ReportHash == "" || len(pending.Reviews) != 0 {
		t.Fatalf("missing executable did not leave a committed pending review: %+v", pending)
	}
	stop()
	if err := os.Rename(witness+".disabled", witness); err != nil {
		t.Fatal(err)
	}
	h, stop = startPackagedDaemon(t, root, dir)
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var resumed *swarm.SwarmSnapshot
waitReview:
	for {
		resumed = snapshot()
		if len(resumed.Tasks["release"].Reviews) > 0 {
			break waitReview
		}
		select {
		case <-deadline.C:
			t.Fatalf("restored witness did not resume pending review: %+v", resumed.Tasks["release"])
		case <-ticker.C:
		}
	}
	assertReview := func(s *swarm.SwarmSnapshot) string {
		t.Helper()
		task := s.Tasks["release"]
		if task.Generation != pending.Generation || task.ReportHash != pending.ReportHash || len(task.Reviews) != 1 ||
			task.Reviews[0].Witness != "witness" || task.Reviews[0].Dissent || task.Reviews[0].ReceiptHash == "" || s.Members["witness"].ReviewsCompleted != 1 {
			t.Fatalf("review was lost, repeated or bound to another report: task=%+v witness=%+v", task, s.Members["witness"])
		}
		return task.Reviews[0].ReceiptHash
	}
	receipt := assertReview(resumed)
	stop()
	h, stop = startPackagedDaemon(t, root, dir)
	if got := assertReview(snapshot()); got != receipt {
		t.Fatal("signed receipt changed on a second recovery")
	}
	call(coord, "nex_task_resolve", map[string]any{"task_name": "release", "outcome": "accept", "reason": "Restored witness verified release"})
	final := snapshot().Tasks["release"]
	var proof swarm.SwarmProofReport
	h.request(t, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]bool{"raw": true}, &proof)
	if !proof.AllVerified || final.Result == nil {
		t.Fatalf("recovered completion did not verify: %+v", proof)
	}
	verified := false
	for _, item := range proof.Items {
		if item.Kind != "task_handoff" || item.Name != "release" {
			continue
		}
		var handoff nex.TaskHandoff
		if err := json.Unmarshal([]byte(item.ExportJSON), &handoff); err != nil {
			t.Fatal(err)
		}
		if _, err := nex.VerifyTaskHandoff(handoff, final.TaskID, nex.Hash(*final.Result)); err != nil {
			t.Fatalf("independent recovered proof verification: %v", err)
		}
		reviews := 0
		for _, event := range handoff.Protocol.Events {
			if event.Command.Action == "review" {
				reviews++
			}
		}
		if reviews != 1 {
			t.Fatalf("expected one signed review after repeated restart, got %d", reviews)
		}
		verified = true
	}
	if !verified {
		t.Fatal("missing recovered task handoff")
	}
	stop()
}
