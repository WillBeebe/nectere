package mcp_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/extension"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type packagedDaemon struct{ rt mcp.RuntimeInfo }

func startPackagedDaemon(t *testing.T, root, dir string) (*packagedDaemon, func()) {
	t.Helper()
	return launchPackagedDaemon(t, root, dir, false)
}

func launchPackagedDaemon(t *testing.T, root, dir string, liveTurnLoop bool) (*packagedDaemon, func()) {
	t.Helper()
	cmd := exec.Command(filepath.Join(root, "sidecars", "dag_runner", "dag-runner"))
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "TMPDIR=" + os.TempDir(), "PLUGIN_DATA=" + dir, "PLUGIN_ROOT=" + root, "ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + dir, "ANTIGRAVITY_SIDECAR_WEB_PORT=0"}
	if !liveTurnLoop {
		cmd.Env = append(cmd.Env, "NECTERE_TURNLOOP_ENABLE=0")
	}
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
				if rt.HMACKey != "" {
					t.Fatal("runtime.json must not publish the caller-signing key")
				}
				// Sign as trusted clients do: with the key from the 0600 key file.
				if rt.HMACKey = activeconv.LoadPersistedHMACKey(dir); rt.HMACKey == "" {
					t.Fatal("dag-runner did not persist its caller-signing key")
				}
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

func (d *packagedDaemon) callRaw(t *testing.T, actor, tool string, args map[string]any) (json.RawMessage, string, bool) {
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
	var texts []string
	for _, c := range res.Content {
		if s := strings.TrimSpace(c.Text); s != "" {
			texts = append(texts, s)
		}
	}
	return res.Structured, strings.Join(texts, "; "), res.IsError
}

func (d *packagedDaemon) call(t *testing.T, actor, tool string, args map[string]any) json.RawMessage {
	t.Helper()
	structured, text, isErr := d.callRaw(t, actor, tool, args)
	if isErr {
		t.Fatalf("%s: %s", tool, text)
	}
	return structured
}

// Exercise the binary and authenticated HTTP/MCP path for both verdicts.
func TestPackagedWitnessReview(t *testing.T) {
	root := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	if root == "" {
		root = isolatedWitnessPlugin(t)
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
	init := h.call(t, coord, "nex_swarm_init", map[string]any{"title": "First swarm", "planner": "manual", "goal_purpose": "Verify the reported artifact", "auto_dispatch": false, "auto_settle": false, "workspace_uris": []string{"file://" + repo}})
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
	// A still-active worker can receive one recovery notice when the daemon
	// reopens. No new claim, review, or change to the signed work is valid.
	if after.BoardSeq != before.BoardSeq {
		var tail struct {
			Entries []swarm.BoardEntry `json:"entries"`
		}
		h.request(t, http.MethodGet, "/api/swarms/"+sid+"/board?tail=true&limit=1", nil, &tail)
		if after.BoardSeq != before.BoardSeq+1 || len(tail.Entries) != 1 {
			t.Fatalf("unexpected board movement across restart: %d to %d", before.BoardSeq, after.BoardSeq)
		}
		last := tail.Entries[0]
		if last.Seq != after.BoardSeq || last.Kind != swarm.BoardKindSystem || last.Action != "restart_recovery" || last.Author != "system" ||
			!reflect.DeepEqual(last.Mentions, []string{"worker"}) || !strings.Contains(last.Text, "summary") {
			t.Fatalf("unexpected restart entry: #%d %s from %s to %v", last.Seq, last.Action, last.Author, last.Mentions)
		}
	}
	old, resumed := before.Tasks["summary"], after.Tasks["summary"]
	if resumed == nil || resumed.Status != swarm.TaskStatusActive || old.Generation != resumed.Generation ||
		!reflect.DeepEqual(old.Lease, resumed.Lease) || !reflect.DeepEqual(old.RequiredWitnesses, resumed.RequiredWitnesses) ||
		!reflect.DeepEqual(old.PinnedDeps, resumed.PinnedDeps) || after.Tasks["candidate"] == nil ||
		before.Tasks["candidate"].ReportHash != after.Tasks["candidate"].ReportHash {
		t.Fatal("task checkpoint changed across restart")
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
	if os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT") != "" {
		checkPackagedEventum(t, dir, sid)
	}
	call(coord, "nex_worker_manage", map[string]any{"action": "finish", "status": "completed"})
	close()
	if os.Getenv("NECTERE_OPERATION_JOURNAL") == "1" {
		checkPackagedRollback(t, root, dir, sid)
	}
}

// Eventum is an asynchronous observer. Check its durable projection separately
// from the signed swarm proof. A read-only connection cannot initialize a
// missing database or repair the state that the installed daemon produced.
func checkPackagedEventum(t *testing.T, dir, sid string) {
	t.Helper()
	u := url.URL{Scheme: "file", Path: filepath.Join(dir, "eventum", "reviewwatch.db"), RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	want := map[string]bool{"candidate/1": false, "candidate/2": true, "summary/1": true}
	for {
		rows, err := db.QueryContext(ctx, "SELECT payload_json FROM review_obligations WHERE swarm_id = ?", sid)
		if err != nil {
			t.Fatal(err)
		}
		got := make(map[string]bool)
		for rows.Next() {
			var payload []byte
			var ob reviewwatch.ReviewObligation
			if err := rows.Scan(&payload); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(payload, &ob); err != nil {
				t.Fatal(err)
			}
			if !ob.Subject.Settled || len(ob.Verdicts) == 0 {
				continue
			}
			key := fmt.Sprintf("%s/%d", ob.Subject.TaskName, ob.Subject.Generation)
			if _, exists := got[key]; exists || len(ob.Verdicts) != 1 || ob.Subject.SwarmID != sid {
				t.Fatalf("unexpected Eventum review for %s", key)
			}
			got[key] = ob.Verdicts[0].Approve
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(got, want) {
			t.Logf("Eventum persisted approvals across restart: %v", got)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Eventum persisted %v, want %v", got, want)
		case <-time.After(50 * time.Millisecond):
		}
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
	source := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	if source == "" {
		return buildIsolatedWitnessPlugin(t)
	}
	root := t.TempDir()
	for _, tree := range []string{"extensions", "sidecars/dag_runner/executable-agents"} {
		if err := os.CopyFS(filepath.Join(root, tree), os.DirFS(filepath.Join(source, tree))); err != nil {
			t.Fatal(err)
		}
	}
	for _, relative := range []string{
		"extensions.lock.json",
		"sidecars/dag_runner/dag-runner",
		"bin/nectere-gate-witness",
	} {
		dest, from := filepath.Join(root, relative), filepath.Join(source, relative)
		if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(from)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dest, mustReadExt(t, from), info.Mode().Perm()); err != nil {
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
		var handoff nex.TaskHandoffV3
		if err := json.Unmarshal([]byte(item.ExportJSON), &handoff); err != nil {
			t.Fatal(err)
		}
		if _, _, err := nex.VerifyTaskHandoffV3(handoff, nex.TaskHandoffV3Pins{
			ExpectedTaskID:     final.TaskID,
			ExpectedResultHash: nex.Hash(*final.Result),
		}); err != nil {
			t.Fatalf("independent recovered proof verification: %v", err)
		}
		reviews := 0
		for _, stage := range handoff.Transcript.Stages {
			reviews += len(stage.Reviews)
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

func isolatedMulticallPlugin(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	copyFile := func(src, rel string, mode os.FileMode) {
		t.Helper()
		dest := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dest, mustReadExt(t, src), mode); err != nil {
			t.Fatal(err)
		}
	}
	if source := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT"); source != "" {
		for _, rel := range []string{
			"sidecars/dag_runner/dag-runner",
			"bin/nectere-exec",
			"sidecars/dag_runner/executable-agents/brokered-verify-worker/agent.json",
		} {
			from := filepath.Join(source, rel)
			info, err := os.Stat(from)
			if err != nil {
				t.Fatal(err)
			}
			copyFile(from, rel, info.Mode().Perm())
		}
		return root
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	build := func(rel, pkg string) {
		t.Helper()
		dest := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "go", "build", "-o", dest, pkg)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", pkg, err, out)
		}
	}
	build("sidecars/dag_runner/dag-runner", "./cmd/dag-runner")
	build("bin/nectere-exec", "./cmd/nectere-exec")
	copyFile(
		filepath.Join(repo, "agents", "brokered-verify-worker", "agent.json"),
		"sidecars/dag_runner/executable-agents/brokered-verify-worker/agent.json",
		0644,
	)
	return root
}

// Exercise real packaged dag-runner + bin/nectere-exec launch, handshake,
// restart, missing executable handling, and strict spec rejection for the
// shipped brokered-verify-worker manifest without mutating repository files.
func TestPackagedBrokeredVerifyWorkerLaunchAndRestart(t *testing.T) {
	root, dir := isolatedMulticallPlugin(t), t.TempDir()
	h, stop := startPackagedDaemon(t, root, dir)

	const coord = "verify-worker-coordinator"
	raw := h.call(t, coord, "nex_swarm_init", map[string]any{
		"title":         "Managed brokered verify worker",
		"goal_purpose":  "Verify real nectere-exec managed launch and restart",
		"auto_dispatch": false,
		"auto_settle":   false,
	})
	var created swarm.SwarmSnapshot
	if err := json.Unmarshal(raw, &created); err != nil || created.SwarmID == "" {
		t.Fatalf("missing swarm identity: %v", err)
	}
	sid := created.SwarmID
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

	h.call(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "verify-1",
		"role":         "worker",
		"agent":        "brokered-verify-worker",
		"brief":        "Execute allowlisted verification commands",
		"start_parked": true,
	})
	first := snapshot().Members["verify-1"]
	if first == nil || first.Agent != "brokered-verify-worker" || first.Role != swarm.RoleWorker ||
		first.Transport != swarm.TransportExec || first.ExecTokenID == "" || first.ExecTokenExpiresAt == nil ||
		first.ExecTokenGeneration != 0 {
		t.Fatalf("unexpected verify-1 enrollment: %+v", first)
	}

	// Restart dag-runner and verify enrollment persists and fresh launches succeed.
	stop()
	h, stop = startPackagedDaemon(t, root, dir)
	afterRestart := snapshot().Members["verify-1"]
	if afterRestart == nil || afterRestart.PublicID != first.PublicID || !afterRestart.CreatedAt.Equal(first.CreatedAt) ||
		afterRestart.Agent != first.Agent || afterRestart.Transport != swarm.TransportExec {
		t.Fatalf("verify-1 enrollment changed across restart: before=%+v after=%+v", first, afterRestart)
	}
	h.call(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "verify-2",
		"role":         "worker",
		"agent":        "brokered-verify-worker",
		"brief":        "Post-restart brokered verification worker",
		"start_parked": true,
	})
	if second := snapshot().Members["verify-2"]; second == nil || second.Transport != swarm.TransportExec {
		t.Fatalf("unexpected post-restart verify-2 enrollment: %+v", second)
	}

	// Missing bin/nectere-exec must fail launch cleanly without enrolling.
	stop()
	execBin := filepath.Join(root, "bin", "nectere-exec")
	if err := os.Rename(execBin, execBin+".disabled"); err != nil {
		t.Fatal(err)
	}
	h, stop = startPackagedDaemon(t, root, dir)
	_, errText, isErr := h.callRaw(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "verify-missing",
		"role":         "worker",
		"agent":        "brokered-verify-worker",
		"brief":        "Should fail when nectere-exec is missing",
		"start_parked": true,
	})
	if !isErr {
		t.Fatal("expected spawn with missing bin/nectere-exec to fail")
	}
	if snapshot().Members["verify-missing"] != nil {
		t.Fatalf("failed spawn enrolled verify-missing (err=%q)", errText)
	}
	if err := os.Rename(execBin+".disabled", execBin); err != nil {
		t.Fatal(err)
	}
	h.call(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "verify-restored",
		"role":         "worker",
		"agent":        "brokered-verify-worker",
		"brief":        "Launch after restoring bin/nectere-exec",
		"start_parked": true,
	})
	if restored := snapshot().Members["verify-restored"]; restored == nil || restored.Transport != swarm.TransportExec {
		t.Fatalf("unexpected restored enrollment: %+v", restored)
	}

	// Tampered manifests in the disposable plugin copy must be rejected.
	manifestPath := filepath.Join(root, "sidecars", "dag_runner", "executable-agents", "brokered-verify-worker", "agent.json")
	var baseManifest map[string]any
	if err := json.Unmarshal(mustReadExt(t, manifestPath), &baseManifest); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		args     []string
		protocol string
		wantSub  string
	}{
		{"mismatched-role", []string{"--role", "bft-authority"}, "ndjson", "mismatched executable role"},
		{"extra-argv", []string{"--role", "verify-worker", "--oneshot"}, "ndjson", "arguments"},
		{"bad-protocol", []string{"--role", "verify-worker"}, "stdio", "protocol"},
	} {
		stop()
		baseManifest["command_spec"] = map[string]any{
			"command":  "bin/nectere-exec",
			"args":     tc.args,
			"protocol": tc.protocol,
		}
		rawTampered, err := json.Marshal(baseManifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, rawTampered, 0644); err != nil {
			t.Fatal(err)
		}
		h, stop = startPackagedDaemon(t, root, dir)
		memberName := "verify-" + tc.name
		_, msg, isErr := h.callRaw(t, coord, "nex_worker_spawn", map[string]any{
			"swarm_id":     sid,
			"name":         memberName,
			"role":         "worker",
			"agent":        "brokered-verify-worker",
			"brief":        "Must be rejected by strict launch validation",
			"start_parked": true,
		})
		if !isErr || !strings.Contains(msg, tc.wantSub) {
			t.Fatalf("%s: expected error containing %q, got isErr=%v msg=%q", tc.name, tc.wantSub, isErr, msg)
		}
		if snapshot().Members[memberName] != nil {
			t.Fatalf("%s: rejected spawn enrolled %s", tc.name, memberName)
		}
	}
	stop()
}

func buildIsolatedWitnessPlugin(t *testing.T) string {
	t.Helper()
	root, scratch := t.TempDir(), t.TempDir()
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	write := func(path string, b []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0644); err != nil {
			t.Fatal(err)
		}
	}
	original, replacement := filepath.Join(repo, "internal/extension/key.go"), filepath.Join(scratch, "key.go")
	write(replacement, fmt.Appendf(nil, "package extension\nconst PublicKey = \"%x\"\n", pub))
	overlay := filepath.Join(scratch, "overlay.json")
	write(overlay, extension.Format(map[string]any{"Replace": map[string]string{original: replacement}}))

	buildCmd := func(dest, pkg string, useOverlay bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		args := []string{"build"}
		if useOverlay {
			args = append(args, "-overlay", overlay)
		}
		args = append(args, "-o", dest, pkg)
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", pkg, err, out)
		}
		if err := os.Chmod(dest, 0755); err != nil {
			t.Fatalf("chmod %s: %v", dest, err)
		}
	}
	buildCmd(filepath.Join(root, "sidecars/dag_runner/dag-runner"), "./cmd/dag-runner", true)

	const helperName, helperCmd = "zero-token-gate-witness", "nectere-gate-witness"
	dir := filepath.Join(scratch, helperName)
	entry := "agents/" + helperName + "/agent.json"
	desc := mustReadExt(t, filepath.Join(repo, entry))
	write(filepath.Join(dir, entry), desc)
	write(filepath.Join(root, "sidecars/dag_runner/executable-agents", helperName, "agent.json"), desc)

	fakeSrc := filepath.Join(scratch, "fake-gate-witness")
	fakeMain := strings.ReplaceAll(strings.Join([]string{
		"package main",
		"",
		"import (",
		"\t\"context\"",
		"\t\"crypto/sha256\"",
		"\t\"encoding/hex\"",
		"\t\"encoding/json\"",
		"\t\"os\"",
		"",
		"\t\"github.com/WillBeebe/nectere/v2/exthelper\"",
		")",
		"",
		"type checkSpec struct {",
		"\tKind           string ~json:\"kind\"~",
		"\tSlot           string ~json:\"slot\"~",
		"\tExpectedSHA256 string ~json:\"expected_sha256\"~",
		"}",
		"",
		"type payload struct {",
		"\tExpectedReportHash string      ~json:\"expected_report_hash\"~",
		"\tSwarmID            string      ~json:\"swarm_id\"~",
		"\tTaskName           string      ~json:\"task_name\"~",
		"\tChecks             []checkSpec ~json:\"checks\"~",
		"}",
		"",
		"type fakeGateEngine struct{}",
		"",
		"func (fakeGateEngine) Name() string           { return \"zero-token-gate-witness\" }",
		"func (fakeGateEngine) Capabilities() []string { return []string{\"witness/gate\"} }",
		"func (fakeGateEngine) HandleTurn(ctx context.Context, cli exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {",
		"\tvar in payload",
		"\tif err := req.DecodePayload(&in); err != nil {",
		"\t\treturn exthelper.TurnResponse{}, err",
		"\t}",
		"\tslot, wantSHA := \"output\", \"\"",
		"\tif len(in.Checks) > 0 {",
		"\t\tif in.Checks[0].Slot != \"\" {",
		"\t\t\tslot = in.Checks[0].Slot",
		"\t\t}",
		"\t\twantSHA = in.Checks[0].ExpectedSHA256",
		"\t}",
		"\tres, err := cli.CallMCP(ctx, \"nex_artifact_read\", map[string]any{",
		"\t\t\"swarm_id\":  auth.SwarmID,",
		"\t\t\"task_name\": in.TaskName,",
		"\t\t\"slot\":      slot,",
		"\t})",
		"\tif err != nil {",
		"\t\treturn exthelper.TurnResponse{}, err",
		"\t}",
		"\tvar content string",
		"\tif sc, ok := res.StructuredContent.(map[string]any); ok {",
		"\t\tif c, ok := sc[\"content\"].(string); ok {",
		"\t\t\tcontent = c",
		"\t\t}",
		"\t}",
		"\tif content == \"\" {",
		"\t\traw, _ := json.Marshal(res.StructuredContent)",
		"\t\tvar parsed struct {",
		"\t\t\tContent string ~json:\"content\"~",
		"\t\t}",
		"\t\tif json.Unmarshal(raw, &parsed) == nil && parsed.Content != \"\" {",
		"\t\t\tcontent = parsed.Content",
		"\t\t} else {",
		"\t\t\tcontent = res.FirstText()",
		"\t\t}",
		"\t}",
		"\tsum := sha256.Sum256([]byte(content))",
		"\tgotSHA := hex.EncodeToString(sum[:])",
		"\tdissent := wantSHA != \"\" && gotSHA != wantSHA",
		"\t_, err = cli.CallMCP(ctx, \"nex_witness_review\", map[string]any{",
		"\t\t\"swarm_id\":             auth.SwarmID,",
		"\t\t\"task_name\":            in.TaskName,",
		"\t\t\"dissent\":              dissent,",
		"\t\t\"assessment\":           \"fake gate witness digest check\",",
		"\t\t\"expected_report_hash\": in.ExpectedReportHash,",
		"\t})",
		"\tif err != nil {",
		"\t\treturn exthelper.TurnResponse{}, err",
		"\t}",
		"\taction := \"approve\"",
		"\tif dissent {",
		"\t\taction = \"reject\"",
		"\t}",
		"\treturn exthelper.TurnResponse{Action: action, Summary: \"fake gate review submitted\", MCPCalls: 2}, nil",
		"}",
		"",
		"func main() {",
		"\tos.Exit(exthelper.RunCLI(\"nectere-gate-witness\", fakeGateEngine{}, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))",
		"}",
	}, "\n"), "~", "`")
	write(filepath.Join(fakeSrc, "main.go"), []byte(fakeMain))
	bin := extension.File{Path: "bin/" + helperCmd, Target: extension.Target()}
	buildCmd(filepath.Join(dir, bin.Source()), filepath.Join(fakeSrc, "main.go"), false)
	compat := extension.Range{Min: "0.0.0", Max: "999.0.0"}
	m := extension.Manifest{
		Schema: 1, Name: helperName, Version: "1.0.0", Revision: strings.Repeat("1", 40),
		Nectere: compat, Nexum: compat, Capabilities: []string{extension.Helper, extension.Witness},
		Entry: entry, Protocol: 1, Files: []extension.File{{Path: entry}, bin},
	}
	write(filepath.Join(dir, extension.ManifestName), extension.Format(m))

	registry := filepath.Join(scratch, "registry")
	lock, err := extension.Publish(registry, []string{dir}, 1, key)
	if err != nil {
		t.Fatal(err)
	}
	pinned := filepath.Join(scratch, "pinned")
	if err := extension.Pin(registry, pinned, lock, pub); err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(registry, "v1", "objects")
	if err := extension.Stage(pinned, root, extension.Target(), cache, true, pub); err != nil {
		t.Fatal(err)
	}
	return root
}
