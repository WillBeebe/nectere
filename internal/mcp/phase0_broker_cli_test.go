package mcp_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	_ "modernc.org/sqlite"
)

func initTempGitRepoExt(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "phase0@example.com")
	runGit("config", "user.name", "Phase0 Test")
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "main.go")
	runGit("commit", "-m", "initial commit")
	return dir
}

func newTestBroker(t *testing.T, dataDir string, runner buildbroker.CommandRunner) *buildbroker.Broker {
	t.Helper()
	priv, _, err := buildbroker.LoadOrCreateSigningKey(filepath.Join(dataDir, "broker_ed25519.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey: %v", err)
	}
	b, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID:    "test-broker-host",
		SigningKey:  priv,
		CacheDBPath: filepath.Join(dataDir, "broker_receipts.db"),
		HostCapacityProvider: func(context.Context) (buildbroker.HostCapacity, error) {
			return buildbroker.HostCapacity{
				CPUCores:      8,
				LoadAvg1m:     0.5,
				FreeRAMBytes:  16 << 30,
				TotalRAMBytes: 32 << 30,
			}, nil
		},
		Runner: runner,
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func makeStubExecOutput(spec buildbroker.ExecSpec, exitCode int, out string, durMs int64) buildbroker.ExecOutput {
	if spec.Stdout != nil {
		_, _ = spec.Stdout.Write([]byte(out))
	}
	sum := sha256.Sum256([]byte(out))
	return buildbroker.ExecOutput{
		ExitCode:     exitCode,
		StdoutSHA256: hex.EncodeToString(sum[:]),
		StdoutTail:   out,
		StdoutBytes:  int64(len(out)),
		DurationMs:   durMs,
	}
}

func mintMemberExecToken(t *testing.T, h *mcpExtHarness, sid, memberName string) string {
	t.Helper()
	if env, ok := h.Mgr.ExecAuthEnvelope(sid, memberName); ok && env.ExecToken != "" {
		return env.ExecToken
	}
	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok || snap == nil || snap.Members[memberName] == nil {
		t.Fatalf("member %q not found in swarm %q", memberName, sid)
	}
	mem := snap.Members[memberName]
	tok, _, err := h.Iss.Mint(execauth.MintRequest{
		SwarmID:        sid,
		MemberName:     mem.Name,
		Role:           mem.Role,
		PublicID:       mem.PublicID,
		ConversationID: mem.ConversationID,
	})
	if err != nil {
		t.Fatalf("Iss.Mint(%s): %v", memberName, err)
	}
	return tok
}

func TestPhase0B_NexVerifyRun_WorkerVerifierCoalesceAndReceiptVerify(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	repoDir := initTempGitRepoExt(t)

	var execCount atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{}, 2)
	broker := newTestBroker(t, h.Dir, func(ctx context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		execCount.Add(1)
		if slices.Contains(spec.Argv, "fail-test") {
			return makeStubExecOutput(spec, 1, "--- FAIL: TestBroken (0.01s)\nFAIL\n", 7), nil
		}
		if slices.Contains(spec.Argv, "coalesce-test") {
			select {
			case started <- struct{}{}:
			default:
			}
			<-gate
		}
		return makeStubExecOutput(spec, 0, "ok github.com/example/pkg 0.012s\n", 12), nil
	})
	h.Exec.BuildBroker = broker

	coordConv := "conv-p0b-coord"
	sid := h.initSwarm(t, coordConv, "Phase 0B Verify Swarm", "Test nex_verify_run for workers and read-only verifiers", map[string]any{
		"workspace_uris": []string{"file://" + repoDir},
	})
	convs := h.spawnMap(t, coordConv, sid,
		map[string]any{"name": "dev1", "role": "worker", "brief": "Implements code"},
		map[string]any{"name": "ver1", "role": "verifier", "brief": "Read-only verifier"},
	)

	// 1. Unverified caller fails closed (never allows unauthenticated command exec).
	assertExecErr(t, h.Exec, "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "test", "./..."},
	}, "unverified caller identity")

	// 2. Concurrent worker + read-only verifier pure_pinned calls coalesce into a single execution,
	// inferring workspace_dir and scope from the swarm when omitted.
	var wg sync.WaitGroup
	results := make([]mcp.CallResult, 2)
	callers := []string{convs["dev1"], convs["ver1"]}
	for i, c := range callers {
		wg.Add(1)
		go func(idx int, convID string) {
			defer wg.Done()
			results[idx] = h.call(convID, "nex_verify_run", map[string]any{
				"swarm_id":  sid,
				"argv":      []string{"go", "test", "coalesce-test"},
				"run_class": "pure_pinned",
			})
		}(i, c)
	}
	<-started
	deadline := time.Now().Add(5 * time.Second)
	for broker.Stats().CoalescedHits < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()

	if got := execCount.Load(); got != 1 {
		t.Fatalf("expected single-flight coalesced execution count=1, got %d", got)
	}
	coalescedSeen := false
	for i, res := range results {
		if res.IsError {
			t.Fatalf("caller[%d] nex_verify_run failed: %s", i, firstText(res))
		}
		sc, ok := res.StructuredContent.(map[string]any)
		if !ok {
			t.Fatalf("caller[%d] unexpected StructuredContent type %T", i, res.StructuredContent)
		}
		receipt, ok := sc["receipt"].(buildbroker.ExecutionReceipt)
		if !ok {
			t.Fatalf("caller[%d] missing ExecutionReceipt: %#v", i, sc["receipt"])
		}
		if err := buildbroker.VerifyExecutionReceipt(receipt, broker.PublicKey()); err != nil {
			t.Fatalf("caller[%d] offline VerifyExecutionReceipt failed: %v", i, err)
		}
		if pubHex, _ := sc["broker_public_key"].(string); pubHex != hex.EncodeToString(broker.PublicKey()) {
			t.Fatalf("caller[%d] broker_public_key = %q, want %q", i, pubHex, hex.EncodeToString(broker.PublicKey()))
		}
		if c, _ := sc["coalesced"].(bool); c {
			coalescedSeen = true
		}
	}
	if !coalescedSeen {
		t.Fatalf("expected at least one concurrent caller to observe coalesced=true: %+v", results)
	}

	// 3. Read-only verifier calling via signed NECTERE_EXEC_TOKEN gets cached receipt for pure_pinned.
	verTok := mintMemberExecToken(t, h, sid, "ver1")
	cacheRes := h.execTok(verTok, "nex_verify_run", map[string]any{
		"argv":      []string{"go", "test", "coalesce-test"},
		"run_class": "pure_pinned",
	})
	if cacheRes.IsError {
		t.Fatalf("verifier exec-token nex_verify_run failed: %s", firstText(cacheRes))
	}
	cacheSC := cacheRes.StructuredContent.(map[string]any)
	if hit, _ := cacheSC["cache_hit"].(bool); !hit {
		t.Fatalf("expected cache_hit=true on repeat verifier call, got %+v", cacheSC)
	}
	if execCount.Load() != 1 {
		t.Fatalf("expected zero re-execution on cache hit, execCount=%d", execCount.Load())
	}

	// 3b. Spoofed tree_sha256 / pkg_closure_hash fields are rejected at the MCP schema gate,
	// and unclassified (omitted run_class) + fresh_independent fail closed to no cache reuse.
	h.assertErr(t, convs["ver1"], "nex_verify_run", map[string]any{
		"swarm_id":         sid,
		"argv":             []string{"go", "test", "coalesce-test"},
		"tree_sha256":      strings.Repeat("f", 64),
		"pkg_closure_hash": strings.Repeat("e", 64),
	}, "unknown key")
	unclassRes := h.mustCall(t, convs["ver1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "test", "coalesce-test"},
	})
	unclassSC := unclassRes.StructuredContent.(map[string]any)
	if hit, _ := unclassSC["cache_hit"].(bool); hit {
		t.Fatalf("unclassified nex_verify_run must not hit cache: %+v", unclassSC)
	}
	unclassRcpt := unclassSC["receipt"].(buildbroker.ExecutionReceipt)
	if len(unclassRcpt.TreeSHA256) != 64 || unclassRcpt.PkgClosureHash == "" {
		t.Fatalf("nex_verify_run missing server-computed tree/closure hash: %+v", unclassRcpt)
	}
	freshRes := h.mustCall(t, convs["ver1"], "nex_verify_run", map[string]any{
		"swarm_id":      sid,
		"argv":          []string{"go", "test", "coalesce-test"},
		"run_class":     "fresh_independent",
		"repetition_id": "mcp-rep-1",
	})
	freshSC := freshRes.StructuredContent.(map[string]any)
	if hit, _ := freshSC["cache_hit"].(bool); hit {
		t.Fatalf("fresh_independent nex_verify_run must not hit cache: %+v", freshSC)
	}
	if repID, _ := freshSC["repetition_id"].(string); repID != "mcp-rep-1" {
		t.Fatalf("expected repetition_id=mcp-rep-1, got %q", repID)
	}
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id":  sid,
		"argv":      []string{"go", "test", "./..."},
		"run_class": "invalid_class",
	}, "invalid run class")
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id":  sid,
		"argv":      []string{"go", "test", "./..."},
		"run_class": "pure_pinned",
		"scope":     "swm-other-swarm",
	}, "unauthorized")

	// 3b. Fail-closed cross-swarm and unenrolled-solo auth checks (zero IsOperator escape).
	sidB := h.initSwarm(t, "conv-p0b-coord-b", "Phase 0B Swarm B", "Verify cross-swarm isolation", nil)
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id":      sidB,
		"workspace_dir": repoDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         sidB,
	}, "unauthorized")
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"workspace_dir": repoDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         sidB,
	}, "unauthorized")
	h.assertErr(t, "conv-unenrolled-solo", "nex_verify_run", map[string]any{
		"workspace_dir": repoDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         sid,
	}, "unauthorized")

	// 4. Non-zero test exit returns a signed ExecutionReceipt (IsError=false) as verifier evidence.
	failRes := h.mustCall(t, convs["ver1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "test", "fail-test"},
	})
	failReceipt := failRes.StructuredContent.(map[string]any)["receipt"].(buildbroker.ExecutionReceipt)
	if failReceipt.ExitCode != 1 || !strings.Contains(failReceipt.StdoutTail, "FAIL: TestBroken") {
		t.Fatalf("unexpected non-zero receipt: %+v", failReceipt)
	}
	if err := buildbroker.VerifyExecutionReceipt(failReceipt, broker.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(non-zero): %v", err)
	}

	// 5. Fail-closed rejections: disallowed command, forbidden flag, forbidden env.
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"sh", "-c", "echo pwn"},
	}, "disallowed")
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "test", "-toolexec=/bin/sh", "./..."},
	}, "forbidden")
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "test", "./..."},
		"env":      map[string]any{"LD_PRELOAD": "/tmp/evil.so"},
	}, "forbidden")

	// 6. Killed-member revocation cannot be bypassed via nonexistent or omitted swarm_id.
	h.mustCall(t, coordConv, "nex_worker_manage", map[string]any{
		"swarm_id": sid,
		"action":   "kill",
		"name":     "dev1",
	})
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"swarm_id":      "swm-nonexistent",
		"workspace_dir": repoDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         sid,
	}, "unauthorized")
	h.assertErr(t, convs["dev1"], "nex_verify_run", map[string]any{
		"workspace_dir": repoDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         sid,
	}, "unauthorized")
}

func TestPhase0C_ArgCoerce_EmptyAdditionalSlotsBoardIntentsAndErgonomics(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, false, nil)
	coordConv := "conv-p0c-erg-coord"
	sid := h.initSwarm(t, coordConv, "Phase 0C Ergonomics Swarm", "Verify arg_coerce and collab ergonomics", nil)
	convs := h.spawnMap(t, coordConv, sid,
		map[string]any{"name": "w1", "role": "worker", "brief": "Worker"},
		map[string]any{"name": "v1", "role": "verifier", "brief": "Verifier"},
	)

	h.callAll(t, sid,
		mcpStep{coordConv, "nex_task_create", map[string]any{"name": "t_erg", "purpose": "Test ergonomics", "witnesses": []string{"v1"}}},
		mcpStep{convs["w1"], "nex_task_claim", map[string]any{"task_name": "t_erg"}},
	)

	// 1. nex_artifact_read miss before report includes enriched status/gen/available_slots diagnostics.
	missRes := h.call(coordConv, "nex_artifact_read", map[string]any{"swarm_id": sid, "task_name": "t_erg"})
	if !missRes.IsError {
		t.Fatalf("expected error reading unreported task artifact, got %+v", missRes)
	}
	assertExtText(t, "artifact miss diagnostic", firstText(missRes), "no reported artifact", "status=active", "gen=1")

	// 2. Empty additional_slots: [] coerces to omitted without schema error, while non-empty array still fails closed.
	h.assertErr(t, convs["w1"], "nex_work_report", map[string]any{
		"swarm_id":         sid,
		"task_name":        "t_erg",
		"content":          "bad additional_slots array",
		"additional_slots": []any{"unexpected_item"},
	}, ".additional_slots")

	h.mustText(t, convs["w1"], "nex_work_report", map[string]any{
		"swarm_id":         sid,
		"task_name":        "t_erg",
		"content":          "clean deliverable with empty additional_slots array",
		"summary":          "completed",
		"additional_slots": []any{},
	}, ".additional_slots:empty_array->omitted")

	// 3. nex_artifact_read slot miss lists available_slots=[output].
	slotMiss := h.call(coordConv, "nex_artifact_read", map[string]any{"swarm_id": sid, "task_name": "t_erg", "slot": "missing_slot"})
	if !slotMiss.IsError {
		t.Fatalf("expected error reading missing slot, got %+v", slotMiss)
	}
	assertExtText(t, "artifact slot miss diagnostic", firstText(slotMiss), "no reported artifact", "available_slots=", "output")

	// 4. Board intent aliases in nex_board_post (status->fyi, handoff->contract, question->request_reply, blocker->critique).
	for alias, canonical := range map[string]string{
		"status":   "fyi",
		"handoff":  "contract",
		"question": "request_reply",
		"blocker":  "critique",
	} {
		res := h.mustCall(t, coordConv, "nex_board_post", map[string]any{
			"swarm_id": sid,
			"text":     "Alias check " + alias,
			"intent":   alias,
			"silent":   true,
		})
		entry, ok := res.StructuredContent.(*swarm.BoardEntry)
		if !ok || entry == nil {
			t.Fatalf("nex_board_post(%s) unexpected StructuredContent %T", alias, res.StructuredContent)
		}
		if entry.Intent != canonical {
			t.Fatalf("nex_board_post intent %q -> %q, want %q", alias, entry.Intent, canonical)
		}
		assertExtText(t, "board alias note", firstText(res), alias+"->"+canonical)
	}

	// 5. nex_workspace intent="handoff" is NOT aliased to "contract" (zero collision with board intent aliases).
	repoDir := initTempGitRepoExt(t)
	wsRes := h.mustCall(t, coordConv, "nex_workspace", map[string]any{
		"action":         "message",
		"workspace_uris": []string{"file://" + repoDir},
		"to":             "all",
		"intent":         "handoff",
		"text":           "Workspace handoff preserves canonical handoff intent",
		"silent":         true,
	})
	if strings.Contains(firstText(wsRes), "handoff->contract") {
		t.Fatalf("nex_workspace must not alias handoff->contract: %s", firstText(wsRes))
	}

	// 6. nex_blackboard_put with promote_to_parent=true at depth=0 succeeds non-fatally with warning.
	bbRes := h.mustCall(t, coordConv, "nex_blackboard_put", map[string]any{
		"swarm_id":          sid,
		"kind":              "finding",
		"domain":            "ergonomics",
		"title":             "Depth-0 promote warning",
		"body":              "Should store locally and emit soft warning.",
		"promote_to_parent": true,
	})
	assertExtText(t, "blackboard depth=0 warning", firstText(bbRes), "Warning:", "depth=0")
	sc, ok := bbRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent with warnings, got %T", bbRes.StructuredContent)
	}
	warnings, _ := sc["warnings"].([]string)
	if len(warnings) == 0 {
		t.Fatalf("expected non-empty warnings slice, got %+v", sc)
	}
}

func TestPhase0BC_DagCtl_ExecTest_Worktree_AndSignedFallbackE2E(t *testing.T) {
	h := newMCPExtHarness(t, true, nil)
	repoDir := initTempGitRepoExt(t)
	wtBase := filepath.Join(h.Dir, "worktrees")
	wtMgr := worktree.NewManager(wtBase)
	t.Cleanup(func() { _ = wtMgr.Close() })

	var execCount atomic.Int32
	broker := newTestBroker(t, h.Dir, func(ctx context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		execCount.Add(1)
		if slices.Contains(spec.Argv, "fail-cli") {
			return makeStubExecOutput(spec, 2, "FAIL cli check\n", 5), nil
		}
		return makeStubExecOutput(spec, 0, "PASS cli broker check\n", 9), nil
	})
	h.Exec.BuildBroker = broker

	srv := server.New(server.Config{
		DataDir: h.Dir,
		Token:   h.Token,
		HMACKey: h.HMACKey,
		Swarms:  h.Mgr,
		MCP:     h.Exec,
	})
	srv.SetBuildBroker(broker)
	srv.SetWorktreeManager(wtMgr)
	t.Cleanup(func() { srv.Close() })

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	// Build dag-ctl once for real subprocess E2E verification.
	binPath := filepath.Join(t.TempDir(), "dag-ctl")
	buildCmd := exec.Command("go", "build", "-o", binPath, "../../cmd/dag-ctl")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build cmd/dag-ctl failed: %v\n%s", err, out)
	}

	// Write isolated runtime.json under a temp PLUGIN_DATA dir so dag-ctl discovers our test server.
	pluginData := t.TempDir()
	portStr := strings.TrimPrefix(ts.URL, "http://127.0.0.1:")
	var port int
	if err := json.Unmarshal([]byte(portStr), &port); err != nil {
		t.Fatalf("parse httptest port from %q: %v", ts.URL, err)
	}
	rtBytes, _ := json.Marshal(mcp.RuntimeInfo{
		Port:      port,
		Token:     h.Token,
		HMACKey:   h.HMACKey,
		PID:       os.Getpid(),
		StartedAt: time.Now().UTC(),
	})
	if err := os.WriteFile(filepath.Join(pluginData, "runtime.json"), rtBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	runCLI := func(extraEnv []string, args ...string) (string, error) {
		cmd := exec.Command(binPath, args...)
		env := []string{
			"PATH=" + os.Getenv("PATH"),
			"HOME=" + os.Getenv("HOME"),
			"PLUGIN_DATA=" + pluginData,
			"ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + pluginData,
		}
		cmd.Env = append(env, extraEnv...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	// 1. Setup swarm + active member + exec tokens.
	coordConv := "conv-cli-coord"
	sid := h.initSwarm(t, coordConv, "CLI Fallback Swarm", "Verify dag-ctl exec-test, worktree, and signed swarm fallback", map[string]any{
		"workspace_uris": []string{"file://" + repoDir},
	})
	h.spawnMap(t, coordConv, sid,
		map[string]any{"name": "dev1", "role": "worker", "brief": "Worker"},
		map[string]any{"name": "ver1", "role": "verifier", "brief": "Verifier"},
	)
	h.callAll(t, sid,
		mcpStep{coordConv, "nex_task_create", map[string]any{"name": "t_cli", "purpose": "Deliver via CLI fallback", "witnesses": []string{"ver1"}}},
		mcpStep{coordConv, "nex_task_claim", map[string]any{"task_name": "t_cli", "assignee": "dev1"}},
	)
	devTok := mintMemberExecToken(t, h, sid, "dev1")
	verTok := mintMemberExecToken(t, h, sid, "ver1")

	// 2. dag-ctl exec-test via sidecar token (pure_pinned + swarm scope) + cache hit via NECTERE_EXEC_TOKEN + non-zero exit propagation.
	out1, err := runCLI(nil, "exec-test", "--workspace", repoDir, "--run-class", "pure_pinned", "--scope", sid, "--json", "--", "go", "test", "./...")
	if err != nil {
		t.Fatalf("dag-ctl exec-test failed: %v\n%s", err, out1)
	}
	var res1 buildbroker.RunResult
	if err := json.Unmarshal([]byte(out1), &res1); err != nil {
		t.Fatalf("decode exec-test JSON: %v\n%s", err, out1)
	}
	if err := buildbroker.VerifyExecutionReceipt(res1.Receipt, broker.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(cli): %v", err)
	}

	out2, err := runCLI([]string{
		execauth.EnvExecToken + "=" + verTok,
		activeconv.EnvExecSidecarURL + "=" + ts.URL,
	}, "exec-test", "--workspace", repoDir, "--run-class", "pure_pinned", "--json", "--", "go", "test", "./...")
	if err != nil {
		t.Fatalf("dag-ctl exec-test with NECTERE_EXEC_TOKEN failed: %v\n%s", err, out2)
	}
	var res2 buildbroker.RunResult
	if err := json.Unmarshal([]byte(out2), &res2); err != nil {
		t.Fatalf("decode exec-test cached JSON: %v\n%s", err, out2)
	}
	if !res2.CacheHit || execCount.Load() != 1 {
		t.Fatalf("expected cache hit on verifier exec-test, cache_hit=%v execCount=%d", res2.CacheHit, execCount.Load())
	}

	// fresh_independent with explicit repetition-id bypasses cache cleanly.
	out3, err := runCLI([]string{
		execauth.EnvExecToken + "=" + verTok,
		activeconv.EnvExecSidecarURL + "=" + ts.URL,
	}, "exec-test", "--workspace", repoDir, "--run-class", "fresh_independent", "--repetition-id", "cli-rep-1", "--json", "--", "go", "test", "./...")
	if err != nil {
		t.Fatalf("dag-ctl exec-test fresh_independent failed: %v\n%s", err, out3)
	}
	var res3 buildbroker.RunResult
	if err := json.Unmarshal([]byte(out3), &res3); err != nil {
		t.Fatalf("decode exec-test fresh JSON: %v\n%s", err, out3)
	}
	if res3.CacheHit || res3.RepetitionID != "cli-rep-1" || execCount.Load() != 2 {
		t.Fatalf("expected fresh execution for --run-class fresh_independent: hit=%v rep=%q execCount=%d", res3.CacheHit, res3.RepetitionID, execCount.Load())
	}

	_, failErr := runCLI(nil, "exec-test", "--workspace", repoDir, "--", "go", "test", "fail-cli")
	var exitErr *exec.ExitError
	if !errors.As(failErr, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("expected exit status 2 from failing exec-test, got %v", failErr)
	}

	// 3. dag-ctl worktree list|prune against real orphan + active worktrees.
	if _, err := wtMgr.Create(context.Background(), repoDir, sid, "dev1"); err != nil {
		t.Fatalf("create active worktree: %v", err)
	}
	orphanInfo, err := wtMgr.Create(context.Background(), repoDir, "swm-orphan-old", "ghost")
	if err != nil {
		t.Fatalf("create orphan worktree: %v", err)
	}

	wtListOut, err := runCLI(nil, "worktree", "list", "--json")
	if err != nil {
		t.Fatalf("dag-ctl worktree list failed: %v\n%s", err, wtListOut)
	}
	if !strings.Contains(wtListOut, orphanInfo.Path) || !strings.Contains(wtListOut, sid) {
		t.Fatalf("worktree list missing expected entries:\n%s", wtListOut)
	}

	dryOut, err := runCLI(nil, "worktree", "prune", "--dry-run", "--json")
	if err != nil {
		t.Fatalf("dag-ctl worktree prune --dry-run failed: %v\n%s", err, dryOut)
	}
	var dryRes worktree.PruneResult
	if err := json.Unmarshal([]byte(dryOut), &dryRes); err != nil {
		t.Fatalf("decode dry-run prune JSON: %v\n%s", err, dryOut)
	}
	if len(dryRes.Pruned) != 1 || len(dryRes.SkippedActive) != 1 {
		t.Fatalf("unexpected dry-run prune result: %+v", dryRes)
	}
	if _, statErr := os.Stat(orphanInfo.Path); statErr != nil {
		t.Fatalf("dry-run must not delete orphan worktree: %v", statErr)
	}

	pruneOut, err := runCLI(nil, "worktree", "prune", "--json")
	if err != nil {
		t.Fatalf("dag-ctl worktree prune failed: %v\n%s", err, pruneOut)
	}
	var pruneRes worktree.PruneResult
	if err := json.Unmarshal([]byte(pruneOut), &pruneRes); err != nil {
		t.Fatalf("decode prune JSON: %v\n%s", err, pruneOut)
	}
	if len(pruneRes.Pruned) != 1 || len(pruneRes.SkippedActive) != 1 {
		t.Fatalf("unexpected prune result: %+v", pruneRes)
	}
	if _, statErr := os.Stat(orphanInfo.Path); !os.IsNotExist(statErr) {
		t.Fatalf("expected orphan worktree deleted, stat err=%v", statErr)
	}

	// 4. Signed NECTERE_EXEC_TOKEN swarm fallback commands (exact Strike-2 CLI path, zero master token!).
	devCLIEnv := []string{
		execauth.EnvExecToken + "=" + devTok,
		activeconv.EnvExecSidecarURL + "=" + ts.URL,
	}
	verCLIEnv := []string{
		execauth.EnvExecToken + "=" + verTok,
		activeconv.EnvExecSidecarURL + "=" + ts.URL,
	}

	// Missing token fails closed.
	if out, err := runCLI([]string{activeconv.EnvExecSidecarURL + "=" + ts.URL}, "swarm", "wait", "--swarm", sid); err == nil {
		t.Fatalf("expected missing NECTERE_EXEC_TOKEN to fail closed, got:\n%s", out)
	}
	// Non-loopback sidecar URL fails closed.
	if out, err := runCLI([]string{
		execauth.EnvExecToken + "=" + devTok,
		activeconv.EnvExecSidecarURL + "=http://198.51.100.10:9999",
	}, "swarm", "wait", "--swarm", sid); err == nil {
		t.Fatalf("expected non-loopback NECTERE_SIDECAR_URL to fail closed, got:\n%s", out)
	}

	if out, err := runCLI(devCLIEnv, "swarm", "board-post", "--swarm", sid, "--channel", "contracts", "--intent", "handoff", "--silent", "--text", "CLI signed check-in"); err != nil {
		t.Fatalf("dag-ctl swarm board-post failed: %v\n%s", err, out)
	}
	if out, err := runCLI(devCLIEnv, "swarm", "blackboard-put", "--swarm", sid, "--kind", "finding", "--domain", "cli", "--title", "Fallback note", "--body", "Recorded via NECTERE_EXEC_TOKEN"); err != nil {
		t.Fatalf("dag-ctl swarm blackboard-put failed: %v\n%s", err, out)
	}

	reportFile := filepath.Join(t.TempDir(), "report.md")
	if err := os.WriteFile(reportFile, []byte("# Signed CLI Report\nDelivered cleanly after MCP disconnect.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := runCLI(devCLIEnv, "swarm", "work-report", "--swarm", sid, "--task", "t_cli", "--summary", "Delivered via signed CLI", "--file", reportFile); err != nil {
		t.Fatalf("dag-ctl swarm work-report failed: %v\n%s", err, out)
	}
	if out, err := runCLI(verCLIEnv, "swarm", "witness-review", "--swarm", sid, "--task", "t_cli", "--assessment", "Approved via signed CLI fallback", "--park"); err != nil {
		t.Fatalf("dag-ctl swarm witness-review failed: %v\n%s", err, out)
	}
	if out, err := runCLI(devCLIEnv, "swarm", "wait", "--swarm", sid); err != nil {
		t.Fatalf("dag-ctl swarm wait failed: %v\n%s", err, out)
	}

	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok {
		t.Fatal("swarm disappeared")
	}
	task := snap.Tasks["t_cli"]
	if task == nil || task.Status != swarm.TaskStatusReviewed || len(task.Reviews) != 1 || task.Reviews[0].Dissent {
		t.Fatalf("expected t_cli reviewed with 1 approval via signed CLI fallback, got %+v", task)
	}
	if !snap.Members["dev1"].WaitingExplicit || !snap.Members["ver1"].WaitingExplicit {
		t.Fatalf("expected both dev1 and ver1 parked via CLI fallback, dev1=%v ver1=%v",
			snap.Members["dev1"].WaitingExplicit, snap.Members["ver1"].WaitingExplicit)
	}

	// 5. SweepStaleChunkDirs hygiene check on temp data dir.
	staleChunkDir := filepath.Join(h.Dir, "nectere-comlink-chunks-stale001")
	if err := os.MkdirAll(staleChunkDir, 0o700); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(staleChunkDir, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	swept, err := comlinkbridge.SweepStaleChunkDirs(h.Dir, comlinkbridge.DefaultStaleChunkDirMaxAge)
	if err != nil || swept != 1 {
		t.Fatalf("SweepStaleChunkDirs = (%d, %v), want (1, nil)", swept, err)
	}
}
