package swarm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestStarterMemoriaEnvToggleAndStrictLocalEvidence24Gate(t *testing.T) {
	t.Run("enabled_cold_start_and_strict_local_evidence_24_gate", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
		t.Setenv(EnvStarterMemoria, "1")

		h := newTestHarness(t)
		if h.mgr.memory == nil || !h.mgr.memory.starterOn || h.mgr.memory.starterBundle == nil {
			t.Fatalf("expected starter memoria enabled with verified embedded bundle, got %+v", h.mgr.memory)
		}

		// Cold start: 0 real local observations. Starter weight (default w=12) MUST NEVER
		// unlock Evidence >= 24 routing actuation or fabricate a local duration_memoria_pin.
		cold := h.initSwarm("coord-starter-cold", "Starter cold cohort", "Validate starter memoria cold start", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(cold, "worker", RoleWorker, "pro-next")
		spawnParked(cold, "reviewer", RoleVerifier, "opus-high")
		cold.task("inspect_cold", "Inspect schema and verify race tests pass", func(r *CreateTaskRequest) {
			r.ReadOnly = true
			r.CostTier = "standard"
		})
		cold.claim("inspect_cold", "worker")

		entries, _, err := h.mgr.ReadBoard(cold.id, cold.coordConv, 0, "", "inspect_cold", "", 50)
		noErr(t, err)
		var claimMeta map[string]string
		for _, e := range entries {
			if e.Action == "task_claimed" {
				claimMeta = e.Meta
				break
			}
		}
		if claimMeta == nil {
			t.Fatal("missing task_claimed board entry")
		}
		if claimMeta["duration_memoria_pin"] != "" {
			t.Fatalf("cold start must not fabricate local duration_memoria_pin, got %q", claimMeta["duration_memoria_pin"])
		}
		if claimMeta["starter_memoria_used"] != "true" {
			t.Fatalf("expected starter_memoria_used=true, got %v", claimMeta)
		}
		if claimMeta["starter_memoria_local_n"] != "0" {
			t.Fatalf("expected strictly real local_n=0, got %q", claimMeta["starter_memoria_local_n"])
		}
		if claimMeta["starter_memoria_digest"] != startermemoria.EmbeddedBundleSHA256 {
			t.Fatalf("expected pinned embedded digest %s, got %q", startermemoria.EmbeddedBundleSHA256, claimMeta["starter_memoria_digest"])
		}

		// Seed 12 real local long-duration observations (Outcome=2). Experience store
		// publishes in 12-sample batches. Even with Starter Memoria w=12 (12 + 12 = 24),
		// real local Evidence is 12 < 24 -> MUST NOT actuate!
		makeLongRows := func(n int) []memoria.Event {
			rows := make([]memoria.Event, n)
			for i := range rows {
				rows[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
			}
			return rows
		}
		noErr(t, h.mgr.memory.store.Learn("root-12", makeLongRows(12)))

		under := h.initSwarm("coord-starter-12", "Starter 12 local", "Verify 12 real obs plus starter w=12 do not actuate")
		live12 := under.live()
		live12.mu.RLock()
		sf12 := h.mgr.taskStarterForecastLocked(live12, &TaskRecord{ReadOnly: true})
		if sf12.Evidence != 12 || sf12.MeetsMinEvidence(24) {
			live12.mu.RUnlock()
			t.Fatalf("expected real local Evidence=12 (<24), got %+v", sf12)
		}
		if got := h.mgr.durationPriorLocked(live12, &TaskRecord{ReadOnly: true}, 0); got != 0 {
			live12.mu.RUnlock()
			t.Fatalf("starter weight leaked into Evidence>=24 gate: got prior=%d with only 12 real obs + starter w=12, want 0", got)
		}
		live12.mu.RUnlock()

		// Add 12 more real local observations (total = 24 real local obs) -> now actuates cleanly.
		noErr(t, h.mgr.memory.store.Learn("root-24", makeLongRows(12)))
		at24 := h.initSwarm("coord-starter-24", "Starter 24 local", "Verify 24 real obs actuate")
		live24 := at24.live()
		live24.mu.RLock()
		sf24 := h.mgr.taskStarterForecastLocked(live24, &TaskRecord{ReadOnly: true})
		if sf24.Evidence != 24 || !sf24.MeetsMinEvidence(24) {
			live24.mu.RUnlock()
			t.Fatalf("expected real local Evidence=24, got %+v", sf24)
		}
		if got := h.mgr.durationPriorLocked(live24, &TaskRecord{ReadOnly: true}, 0); got != 1 {
			live24.mu.RUnlock()
			t.Fatalf("expected prior=1 at 24 real local long-duration obs (shift-guarded), got %d (probs=%v)", got, sf24.Probabilities)
		}
		live24.mu.RUnlock()
	})

	t.Run("disabled_via_env_0", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
		t.Setenv(EnvStarterMemoria, "0")

		h := newTestHarness(t)
		if h.mgr.memory == nil || h.mgr.memory.starterOn || h.mgr.memory.starterBundle != nil {
			t.Fatalf("expected starter memoria disabled when NECTERE_STARTER_MEMORIA=0, got %+v", h.mgr.memory)
		}
		f := h.initSwarm("coord-starter-off", "Starter off cohort", "Verify NECTERE_STARTER_MEMORIA=0", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		live := f.live()
		live.mu.RLock()
		if live.taskMemory == nil || live.taskMemory.HasStarter() {
			live.mu.RUnlock()
			t.Fatalf("expected pinned model without starter when disabled, got %+v", live.taskMemory)
		}
		dp := live.taskMemory.DualPin()
		live.mu.RUnlock()
		if dp.StarterPinnedAbstainReason != "disabled" {
			t.Fatalf("expected disabled dual-pin marker, got %+v", dp)
		}

		st := buildStarterMemoriaStatusForEvidence(false, nil, live.taskMemory, dp, h.mgr.nowForLineage())
		if !st.Abstained || st.UsedStarter || st.AdvisoryMode != "abstain" {
			t.Fatalf("expected fail-closed abstained status when disabled, got %+v", st)
		}
		if err := evidence.AuditPublicPayload(st); err != nil {
			t.Fatalf("starter status failed public audit: %v", err)
		}
	})
}

func TestReworkV2AdvisoryGeneralizedAnyTask(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	t.Setenv(EnvStarterMemoria, "1")

	h := newTestHarness(t)
	f := h.initSwarm("coord-rework-v2", "Generalized rework v2", "Verify pre-claim rework v2 across general tasks", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f, "worker", RoleWorker, "pro-next")
	spawnParked(f, "reviewer", RoleVerifier, "opus-high")

	// General complex multi-file write task (NO v1 "Repair this Go snippet. " prefix!).
	f.task("complex_wiring", "Implement atomic SQLite outbox recovery, concurrency locks, and race-safe protocol state transitions across runtime and swarm.", func(r *CreateTaskRequest) {
		r.CostTier = "complex"
		r.OwnedPaths = []string{"internal/a.go", "internal/b.go", "internal/c.go"}
		r.ReadOnly = false
		r.AcceptanceCriteria = "1) Atomic WAL commit. 2) go test -race -count=1 PASS. 3) TestNoInternalLeaks PASS."
	})
	// Narrow read-only trivial docs inspection task.
	f.task("trivial_docs", "Summarize README section headings.", func(r *CreateTaskRequest) {
		r.CostTier = "trivial"
		r.ReadOnly = true
		r.AcceptanceCriteria = "List section headings."
	})

	highRes, err := h.mgr.EvaluateTaskReworkV2(f.id, "complex_wiring", true)
	noErr(t, err)
	lowRes, err := h.mgr.EvaluateTaskReworkV2(f.id, "trivial_docs", true)
	noErr(t, err)

	if highRes.ModelVersion != rework.VersionV2() || highRes.PolicySHA256 != rework.PolicySHA256V2() {
		t.Fatalf("unexpected rework v2 digests: %+v", highRes)
	}
	if !highRes.PriorApplied || highRes.LocalEvidenceCount != 0 {
		t.Fatalf("expected starter prior applied with LocalEvidenceCount=0, got %+v", highRes)
	}
	if highRes.RiskBPS <= lowRes.RiskBPS {
		t.Fatalf("expected complex mutating task risk (%d bps) > trivial read-only docs risk (%d bps)", highRes.RiskBPS, lowRes.RiskBPS)
	}
	if highRes.Action != rework.ActionNormal && highRes.Action != rework.ActionChecklist && highRes.Action != rework.ActionChecklistAndEffort {
		t.Fatalf("unexpected rework v2 action %q", highRes.Action)
	}

	// Claim complex_wiring and confirm board metadata carries generalized rework_v2_* telemetry.
	f.claim("complex_wiring", "worker")
	entries, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "complex_wiring", "", 50)
	noErr(t, err)
	var claimMeta map[string]string
	for _, e := range entries {
		if e.Action == "task_claimed" {
			claimMeta = e.Meta
			break
		}
	}
	if claimMeta["rework_v2_model"] != rework.VersionV2() || claimMeta["rework_v2_action"] == "" || claimMeta["rework_v2_risk_bps"] == "" {
		t.Fatalf("missing generalized rework_v2 metadata on claim: %v", claimMeta)
	}
}

func TestEvidenceCriticAdvisoryHookNeverAcceptsOrReplacesWitness(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	h := newTestHarness(t)
	f := h.initSwarm("coord-critic", "Evidence critic cohort", "Verify read-only advisory evidence critic", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f, "worker", RoleWorker, "pro-next")
	spawnParked(f, "reviewer", RoleVerifier, "opus-high")

	f.task("t_verify", "Wire runtime service", func(r *CreateTaskRequest) {
		r.CostTier = "complex"
		r.OwnedPaths = []string{"internal/turnloop/runtime/service.go"}
		r.AcceptanceCriteria = "1) Run go test -race -count=1 ./internal/turnloop/runtime and attach signed passing receipt. 2) TestNoInternalLeaks in ./internal/schema passes."
	})
	f.claim("t_verify", "worker")

	// 1. Missing receipts/evidence -> VerdictRequestCheck with permitted read-only checks.
	weakRes, err := h.mgr.EvaluateEvidenceCriticAdvisory(context.Background(), PreSubmissionAdvisoryRequest{
		SwarmID:      f.id,
		TaskName:     "t_verify",
		Summary:      "Implemented changes.",
		ArtifactBody: "Done.",
		Stage:        critic.StagePreSubmission,
	})
	noErr(t, err)
	if weakRes.Verdict != critic.VerdictRequestCheck {
		t.Fatalf("expected request_check for unverified submission, got %+v", weakRes)
	}
	if weakRes.CanAcceptTask || weakRes.CanReplaceWitness || weakRes.UsedLLM {
		t.Fatalf("authority invariant violated: %+v", weakRes)
	}
	if len(weakRes.RecommendedChecks) == 0 {
		t.Fatalf("expected permitted check recommendations, got none")
	}
	for _, rec := range weakRes.RecommendedChecks {
		if !rec.Permitted || !critic.IsCheckPermitted(rec.Kind) {
			t.Fatalf("recommended non-permitted check: %+v", rec)
		}
	}

	// 2. Complete receipt-backed submission -> VerdictPassAdvisory, STILL never accepts task!
	strongRes, err := h.mgr.EvaluateEvidenceCriticAdvisory(context.Background(), PreSubmissionAdvisoryRequest{
		SwarmID:      f.id,
		TaskName:     "t_verify",
		Summary:      "Verified runtime wiring with race tests and leak gate.",
		ArtifactBody: "## Summary\nWired runtime service.\n## Verification\nAll race and hygiene tests passed.",
		Stage:        critic.StagePreSubmission,
		EvidenceRefs: []critic.EvidenceRef{
			{Kind: "work_report", RefID: "t_verify", Digest: strings.Repeat("a", 64)},
		},
		Receipts: []critic.ReceiptSummary{
			{
				ReceiptID:         "rcpt-race-1",
				CommandArgv:       []string{"go", "test", "-race", "-count=1", "./internal/turnloop/runtime"},
				ExitCode:          0,
				SignatureVerified: true,
			},
			{
				ReceiptID:         "rcpt-hygiene-1",
				CommandArgv:       []string{"go", "test", "-count=1", "./internal/schema", "-run", "TestNoInternalLeaks"},
				ExitCode:          0,
				SignatureVerified: true,
			},
		},
	})
	noErr(t, err)
	if strongRes.Verdict != critic.VerdictPassAdvisory {
		t.Fatalf("expected pass_advisory for fully verified submission, got %+v", strongRes)
	}
	if strongRes.CanAcceptTask || strongRes.CanReplaceWitness || strongRes.UsedLLM {
		t.Fatalf("authority invariant violated on pass_advisory: %+v", strongRes)
	}

	// Confirm the task is STILL active (not accepted by the critic!).
	live := f.live()
	live.mu.RLock()
	tk := live.aggregate.Task("t_verify")
	status := tk.Status
	live.mu.RUnlock()
	if status != TaskStatusActive {
		t.Fatalf("advisory critic mutated task status to %q; must remain active", status)
	}

	// 3. Held-out reference input -> fail-closed abstention with 0 reader calls.
	heldOutRes, err := h.mgr.EvaluateEvidenceCriticAdvisory(context.Background(), PreSubmissionAdvisoryRequest{
		SwarmID:             f.id,
		TaskName:            "t_verify",
		ArtifactBody:        "Checking report.",
		HasHeldOutReference: true,
	})
	noErr(t, err)
	if heldOutRes.Verdict != critic.VerdictAbstain || !heldOutRes.HeldOutRejected || heldOutRes.ReaderCalls != 0 {
		t.Fatalf("expected fail-closed held-out abstention with 0 reader calls, got %+v", heldOutRes)
	}
}

func TestReportWorkPreSubmissionEvidenceCriticLiveHook(t *testing.T) {
	t.Run("weak_submission_runs_pre_submission_before_commit_and_keeps_witness_gate", func(t *testing.T) {
		t.Setenv(AutoVerifyOnReportEnv, "0")
		h := newFastHarness(t, withStoppedPromptSupervisor())
		const coordConv = "conv-coord-critic-weak"
		f := h.initSwarm(coordConv, "Live Critic Weak", "Verify pre-submission critic on real ReportWork", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})
		f.spawn("w1", RoleWorker, "", parked)
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_weak", "Implement feature", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"docs/spec.md"}
			r.Witnesses = []string{"v1"}
			r.AcceptanceCriteria = "1) go test ./internal/alpha PASS 2) include Benchmark Summary section"
		})
		f.claim("t_weak", "w1")

		var (
			mu           sync.Mutex
			hookCalls    int
			hookStage    critic.ReviewStage
			hookVerdict  critic.Verdict
			statusAtHook string
			liveSwarm    = f.live()
		)
		h.mgr.setEvidenceCriticRecordedObserverForTest(func(sid, taskName string, gen uint64, res critic.Result) {
			if sid != f.id || taskName != "t_weak" || gen != 1 {
				return
			}
			liveSwarm.mu.RLock()
			tk := liveSwarm.aggregate.Task(taskName)
			st := tk.Status
			liveSwarm.mu.RUnlock()

			mu.Lock()
			hookCalls++
			hookStage = res.Stage
			hookVerdict = res.Verdict
			statusAtHook = st
			mu.Unlock()
		})
		defer h.mgr.setEvidenceCriticRecordedObserverForTest(nil)

		rec, err := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID:      f.id,
			CallerConvID: f.conv("w1"),
			TaskName:     "t_weak",
			Content:      "Initial draft note without test runs or headings.",
			Summary:      "Draft note",
		})
		noErr(t, err)

		mu.Lock()
		gotCalls, gotStage, gotVerdict, gotStatusAtHook := hookCalls, hookStage, hookVerdict, statusAtHook
		mu.Unlock()
		wantEq(t, gotCalls, 1, "StagePreSubmission critic observer must run once during ReportWork")
		wantEq(t, gotStage, critic.StagePreSubmission, "expected StagePreSubmission")
		wantEq(t, gotVerdict, critic.VerdictRequestCheck, "weak submission should trigger request_check")
		wantEq(t, gotStatusAtHook, TaskStatusActive, "StagePreSubmission must run strictly BEFORE CommitReport mutates task to reported")
		wantEq(t, rec.Status, TaskStatusReported, "ReportWork must still commit to reported without blocking or accepting")

		cached, ok := h.mgr.LastEvidenceCriticAdvisory(f.id, "t_weak", 1)
		wantTrue(t, ok, "expected LastEvidenceCriticAdvisory populated from ReportWork")
		wantEq(t, cached.Stage, critic.StagePreSubmission, "cached stage")
		wantEq(t, cached.Verdict, critic.VerdictRequestCheck, "cached verdict")
		wantTrue(t, cached.MissingCount > 0 && len(cached.RecommendedChecks) > 0, "expected missing clauses and checks, got %+v", cached)
		wantTrue(t, !cached.CanAcceptTask && !cached.CanReplaceWitness && !cached.UsedLLM, "authority invariant violated: %+v", cached)

		// Turnloop work-reported critic hook reuses StagePreSubmission without overwriting it.
		tlRes, tlOK := h.mgr.evaluateWorkReportCriticAdvisory(context.Background(), f.id, rec, nex.WorkCompleted)
		wantTrue(t, tlOK, "expected TurnLoop critic advisory")
		wantEq(t, tlRes.Stage, critic.StagePreSubmission, "TurnLoop hook should reuse pre_submission critic result")

		win, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID:      f.id,
			CallerConvID: coordConv,
			TaskName:     "t_weak",
			Actions:      []string{"work_reported"},
			Format:       "full",
		})
		noErr(t, err)
		wantEq(t, len(win.Entries), 1, "expected 1 work_reported board entry")
		meta := win.Entries[0].Meta
		wantEq(t, meta["evidence_critic_stage"], string(critic.StagePreSubmission), "board meta stage")
		wantEq(t, meta["evidence_critic_verdict"], string(critic.VerdictRequestCheck), "board meta verdict")
		wantEq(t, meta["evidence_critic_can_accept"], "false", "board meta can_accept")
		wantEq(t, meta["evidence_critic_can_replace_witness"], "false", "board meta can_replace_witness")

		// Witness remains completely independent: can still review & approve despite request_check.
		f.review("v1", "t_weak", false, "independent witness verified tests separately")
		f.resolve("t_weak", "accept", "accepted after independent witness approval")
	})

	t.Run("strong_submission_with_receipt_streaming_and_slots_passes_advisory_without_accepting", func(t *testing.T) {
		t.Setenv(AutoVerifyOnReportEnv, "")
		wsDir := t.TempDir()
		noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "alpha"), 0o755))
		writeTestFile(t, filepath.Join(wsDir, "internal", "alpha", "alpha.go"), "package alpha\nfunc Value() int { return 7 }\n")

		broker := newTestBuildBroker(t, func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			out := "ok  \tgithub.com/example/repo/internal/alpha\t0.009s\n"
			return buildbroker.ExecOutput{
				ExitCode:     0,
				StdoutSHA256: sha256HexString(out),
				StdoutTail:   out,
				StdoutBytes:  int64(len(out)),
				DurationMs:   9,
			}, nil
		})

		h := newFastHarness(t, withStoppedPromptSupervisor())
		h.mgr.SetBuildBroker(broker)
		defer h.mgr.SetBuildBroker(nil)

		const coordConv = "conv-coord-critic-strong"
		f := h.initSwarm(coordConv, "Live Critic Strong", "Verify StagePreSubmission with verify_receipt + streaming + extra slots", func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{"file://" + wsDir}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})
		f.spawn("w1", RoleWorker, "", parked)
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_strong", "Implement alpha", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/alpha/alpha.go"}
			r.Outputs = []string{"output", "evidence_notes"}
			r.Witnesses = []string{"v1"}
			r.AcceptanceCriteria = "1) go test ./internal/alpha PASS 2) include Verification Summary section"
		})
		f.claim("t_strong", "w1")

		var (
			mu           sync.Mutex
			hookCalls    int
			statusAtHook string
			liveSwarm    = f.live()
		)
		h.mgr.setEvidenceCriticRecordedObserverForTest(func(sid, taskName string, gen uint64, res critic.Result) {
			if sid != f.id || taskName != "t_strong" || gen != 1 {
				return
			}
			liveSwarm.mu.RLock()
			tk := liveSwarm.aggregate.Task(taskName)
			st := tk.Status
			liveSwarm.mu.RUnlock()

			mu.Lock()
			hookCalls++
			statusAtHook = st
			mu.Unlock()
		})
		defer h.mgr.setEvidenceCriticRecordedObserverForTest(nil)

		rec, err := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID:      f.id,
			CallerConvID: f.conv("w1"),
			TaskName:     "t_strong",
			Content:      "# Delivery\n\n## Verification Summary\nVerified ./internal/alpha package and attached signed test receipt.\n",
			Summary:      "Implemented alpha with signed verify receipt and Verification Summary",
			AdditionalSlots: map[string]string{
				"evidence_notes": "Detailed test log summary for ./internal/alpha.",
			},
			StreamingCheckpoints: []ReportStreamingChunkInput{
				{Content: "Checkpoint 1: ./internal/alpha verified.", Summary: "alpha verified"},
			},
			StreamingSealSigned:   true,
			StreamingFinalSummary: "Sealed streaming delivery with verification evidence",
		})
		noErr(t, err)

		mu.Lock()
		gotCalls, gotStatusAtHook := hookCalls, statusAtHook
		mu.Unlock()
		wantEq(t, gotCalls, 1, "StagePreSubmission critic observer must run once during strong ReportWork")
		wantEq(t, gotStatusAtHook, TaskStatusActive, "StagePreSubmission must run strictly BEFORE CommitReport even on strong reports")
		wantEq(t, rec.Status, TaskStatusReported, "pass_advisory critic must NEVER auto-accept task")

		_, hasVerify := rec.Artifacts[VerifyReceiptSlotName]
		_, hasStream := rec.Artifacts["streaming_report"]
		_, hasNotes := rec.Artifacts["evidence_notes"]
		wantTrue(t, hasVerify && hasStream && hasNotes, "expected verify_receipt, streaming_report, and evidence_notes artifacts, got %+v", rec.Artifacts)

		cached, ok := h.mgr.LastEvidenceCriticAdvisory(f.id, "t_strong", 1)
		wantTrue(t, ok, "expected LastEvidenceCriticAdvisory for t_strong")
		wantEq(t, cached.Stage, critic.StagePreSubmission, "cached stage")
		wantTrue(t, cached.Verdict == critic.VerdictPassAdvisory, "strong receipt+streaming+heading submission should get pass_advisory, got %+v", cached)
		wantEq(t, cached.MissingCount, 0, "expected 0 missing clauses on strong submission")
		wantTrue(t, !cached.CanAcceptTask && !cached.CanReplaceWitness && !cached.UsedLLM, "authority invariant violated: %+v", cached)

		win, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID:      f.id,
			CallerConvID: coordConv,
			TaskName:     "t_strong",
			Actions:      []string{"work_reported"},
			Format:       "full",
		})
		noErr(t, err)
		wantEq(t, len(win.Entries), 1, "expected 1 work_reported board entry for t_strong")
		meta := win.Entries[0].Meta
		wantEq(t, meta["evidence_critic_stage"], string(critic.StagePreSubmission), "board meta stage")
		wantEq(t, meta["evidence_critic_verdict"], string(critic.VerdictPassAdvisory), "board meta verdict")
		wantEq(t, meta["evidence_critic_missing"], "0", "board meta missing count")
		wantEq(t, meta["evidence_critic_can_accept"], "false", "board meta can_accept")
		wantEq(t, meta["evidence_critic_can_replace_witness"], "false", "board meta can_replace_witness")
		wantEq(t, meta["verify_receipt_status"], "pass", "verify receipt status")

		// Witness independence preserved: witness can still dissent even after pass_advisory!
		revRec := f.review("v1", "t_strong", true, "independent witness found missed edge case")
		wantTrue(t, revRec.Status != TaskStatusAccepted, "pass_advisory must not override witness dissent")
		wantTrue(t, len(revRec.Reviews) == 1 && revRec.Reviews[0].Dissent, "expected witness dissent recorded despite pass_advisory, got %+v", revRec.Reviews)
	})
}
