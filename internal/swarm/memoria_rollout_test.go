package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	swarmmodel "github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func buildFull100RolloutConfig(t *testing.T, ctx decisions.MemoriaRolloutContext, stage decisions.MemoriaRolloutStage, salt string, enabled bool) decisions.MemoriaRolloutConfig {
	t.Helper()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	protoID := "memoria-duration-up-d3sw"
	protoDigest := strings.Repeat("a", 64)
	cfg := decisions.MemoriaRolloutConfig{
		SchemaVersion:       decisions.MemoriaRolloutSchemaVersion,
		RolloutID:           "rollout-d3-swarm",
		PolicyKind:          decisions.MemoriaRolloutPolicyDurationUp,
		ProtocolID:          protoID,
		ProtocolDigest:      protoDigest,
		PolicyDigest:        ctx.PolicyDigest,
		D2ReportSHA256:      strings.Repeat("b", 64),
		D2Verdict:           experience.TrialVerdictEligibleForReview,
		D2EligibleForReview: true,
		HostCohort:          ctx.HostCohort,
		BinaryCohort:        ctx.BinaryCohort,
		ModelCatalogDigest:  ctx.ModelCatalogDigest,
		StarterMode:         ctx.StarterMode,
		StarterBundleSHA256: ctx.StarterBundleSHA256,
		BucketSalt:          salt,
		Stage:               decisions.MemoriaRolloutStageOff,
		IndependentReview: &decisions.MemoriaRolloutReview{
			Reviewer:       "secret-swarm-reviewer",
			ReviewRef:      "secret-ref",
			CostSource:     "meter-swarm-v1",
			ApprovedAtUnix: t0.Unix(),
			Independent:    true,
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("base cfg invalid (ctx=%+v): %v", ctx, err)
	}
	ev := decisions.MemoriaRolloutStageEvidence{
		ElapsedSeconds:         decisions.MemoriaRolloutMinStageDurationSeconds,
		NewTreatedRoots:        decisions.MemoriaRolloutMinNewTreatedRoots,
		HoldbackRootsMonitored: decisions.MemoriaRolloutMinHoldbackRoots,
		HoldbackMonitored:      true,
		MetricsComplete:        true,
	}
	var err error
	if stage == decisions.MemoriaRolloutStageCanary5 || stage == decisions.MemoriaRolloutStageCanary25 || stage == decisions.MemoriaRolloutStageFull100 {
		cfg, err = cfg.Advance(decisions.MemoriaRolloutAck{
			RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-swarm-op",
			FromStage: decisions.MemoriaRolloutStageOff, ToStage: decisions.MemoriaRolloutStageCanary5,
			AckAtUnix: t0.Unix(), Acknowledged: true,
		}, decisions.MemoriaRolloutStageEvidence{}, t0)
		noErr(t, err)
	}
	if stage == decisions.MemoriaRolloutStageCanary25 || stage == decisions.MemoriaRolloutStageFull100 {
		t24 := t0.Add(24 * time.Hour)
		cfg, err = cfg.Advance(decisions.MemoriaRolloutAck{
			RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-swarm-op",
			FromStage: decisions.MemoriaRolloutStageCanary5, ToStage: decisions.MemoriaRolloutStageCanary25,
			AckAtUnix: t24.Unix(), Acknowledged: true,
		}, ev, t24)
		noErr(t, err)
	}
	if stage == decisions.MemoriaRolloutStageFull100 {
		t48 := t0.Add(48 * time.Hour)
		cfg, err = cfg.Advance(decisions.MemoriaRolloutAck{
			RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-swarm-op",
			FromStage: decisions.MemoriaRolloutStageCanary25, ToStage: decisions.MemoriaRolloutStageFull100,
			AckAtUnix: t48.Unix(), Acknowledged: true, FinalApproval: true,
		}, ev, t48)
		noErr(t, err)
	}
	cfg.Enabled = enabled
	noErr(t, cfg.Validate())
	return cfg
}

func writeRolloutConfigFile(t *testing.T, path string, cfg decisions.MemoriaRolloutConfig) {
	t.Helper()
	raw, err := json.MarshalIndent(cfg, "", "  ")
	noErr(t, err)
	noErr(t, os.WriteFile(path, raw, 0600))
}

func TestMemoriaRolloutDefaultForecastAndExplicitOverride(t *testing.T) {
	t.Setenv(decisions.EnvMemoriaMode, "")
	t.Setenv(decisions.EnvMemoriaRolloutConfig, "")
	t.Setenv(EnvStarterMemoria, "off")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	h := newFastHarness(t)
	h.mgr.SetImpactRecorder(impact.New(time.Now().UTC()))
	pol := testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true; p.TreatmentPct = 100 })
	h.mgr.SetDynamicModelPolicy(pol)
	noErr(t, h.mgr.memory.store.Learn("prior-slow", slowEventsFor(0, 0, 2, 24)))

	f := h.initSwarm("coord-default", "Default forecast", "Verify no rollout by default", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	live, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err)
	live.mu.RLock()
	got := h.mgr.durationPriorLocked(live, &TaskRecord{ReadOnly: true}, 0)
	live.mu.RUnlock()
	if got != 0 || h.mgr.memory.rollout != nil {
		t.Fatalf("default must remain forecast (got=%d rollout=%v)", got, h.mgr.memory.rollout)
	}
	if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, rolloutAssignmentsFile)); !os.IsNotExist(err) {
		t.Fatalf("default mode must not create %s", rolloutAssignmentsFile)
	}

	// Write a valid full_100 config, then verify explicit NECTERE_COGITAMUS_MEMORIA=forecast overrides it.
	ctx := h.mgr.CurrentMemoriaRolloutContext(*pol)
	cfgPath := filepath.Join(t.TempDir(), "rollout.json")
	writeRolloutConfigFile(t, cfgPath, buildFull100RolloutConfig(t, ctx, decisions.MemoriaRolloutStageFull100, "salt-ov", true))
	t.Setenv(decisions.EnvMemoriaRolloutConfig, cfgPath)
	t.Setenv(decisions.EnvMemoriaMode, "forecast")
	m2 := h.reopen()
	if m2.memory == nil || m2.memory.rollout != nil {
		t.Fatalf("explicit forecast must override rollout config (rollout=%v)", m2.memory.rollout)
	}

	// Invalid config fails closed to forecast.
	badPath := filepath.Join(t.TempDir(), "bad.json")
	noErr(t, os.WriteFile(badPath, []byte(`{"bad":true}`), 0600))
	t.Setenv(decisions.EnvMemoriaMode, "")
	t.Setenv(decisions.EnvMemoriaRolloutConfig, badPath)
	m3 := h.reopen()
	if m3.memory == nil || m3.memory.rollout != nil {
		t.Fatalf("invalid rollout config must fail closed to forecast")
	}
}

func TestMemoriaRolloutRollbackAcrossRestartAndStarterOff(t *testing.T) {
	t.Setenv(decisions.EnvMemoriaMode, "")
	t.Setenv(decisions.EnvMemoriaRolloutConfig, "")
	t.Setenv(EnvStarterMemoria, "")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	h := newFastHarness(t)
	pol := testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true; p.TreatmentPct = 100 })
	h.mgr.SetDynamicModelPolicy(pol)
	noErr(t, h.mgr.memory.store.Learn("seed-slow", slowEventsFor(0, 0, 2, 24)))
	// Also seed 24 fast events for (ReadOnly=true, 1 pending dep -> (0,1)) to verify one-sided upward-only guard.
	noErr(t, h.mgr.memory.store.Learn("seed-fast", slowEventsFor(0, 1, 0, 24)))

	ctx := h.mgr.CurrentMemoriaRolloutContext(*pol)
	if ctx.StarterMode != string(taperpolicy.ModelModeActive) || ctx.BinaryCohort == "" || ctx.ModelCatalogDigest == "" {
		t.Fatalf("unexpected live rollout context: %+v", ctx)
	}
	cfgPath := filepath.Join(t.TempDir(), "rollout.json")
	writeRolloutConfigFile(t, cfgPath, buildFull100RolloutConfig(t, ctx, decisions.MemoriaRolloutStageFull100, "salt-rb", true))
	t.Setenv(decisions.EnvMemoriaRolloutConfig, cfgPath)
	m1 := h.reopen()
	m1.SetImpactRecorder(impact.New(time.Now().UTC()))
	m1.SetDynamicModelPolicy(pol)
	h.mgr = m1

	// Create root R1, claim running lease T1, and verify upward-only treatment.
	r1 := h.initSwarm("coord-r1", "Rollout root 1", "Verify active treatment", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	w1 := spawnParked(r1, "worker-r1", RoleWorker, "pro-next")
	r1.task("running-t1", "Keep lease intact across rollback", roTask)
	r1.claim("running-t1", w1.Name)

	live1, err := m1.getLiveShallow(r1.id)
	noErr(t, err)
	live1.mu.RLock()
	if live1.memoryArm != "" {
		live1.mu.RUnlock()
		t.Fatalf("rollout must not set ls.memoryArm (got %q)", live1.memoryArm)
	}
	pinBefore := live1.taskMemory.Forecast(0, 0).Version
	if got := m1.durationPriorLocked(live1, &TaskRecord{ReadOnly: true}, 0); got != 1 {
		live1.mu.RUnlock()
		t.Fatalf("expected active rollout prior +1, got %d", got)
	}
	// One-sided invariant: 24 fast outcomes must NOT lower prior.
	if got := m1.durationPriorLocked(live1, &TaskRecord{ReadOnly: true, PendingDeps: make([]swarmmodel.PendingTaskDep, 1)}, 0); got != 0 {
		live1.mu.RUnlock()
		t.Fatalf("one-sided rollout must never lower prior, got %d", got)
	}
	snapBefore := live1.snapshotLocked()
	leaseBefore := snapBefore.Tasks["running-t1"]
	live1.mu.RUnlock()

	// Verify persisted assignment uses hashed root ID only (no raw swarmID on disk).
	assignPath := filepath.Join(m1.memory.dir, rolloutAssignmentsFile)
	assignBefore, err := os.ReadFile(assignPath)
	noErr(t, err)
	if strings.Contains(string(assignBefore), r1.id) {
		t.Fatal("rollout-assignments.json leaked raw root ID")
	}
	ledgerBefore, err := os.ReadFile(filepath.Join(m1.memory.dir, "ledger.json"))
	noErr(t, err)

	// Child swarm inherits R1's treatment while active.
	child := h.initSwarm(w1.ConversationID, "Child of R1", "Inherit rollout", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	liveChild, err := m1.getLiveShallow(child.id)
	noErr(t, err)
	liveChild.mu.RLock()
	if got := m1.durationPriorLocked(liveChild, &TaskRecord{ReadOnly: true}, 0); got != 1 {
		liveChild.mu.RUnlock()
		t.Fatalf("expected child of treated root to get +1, got %d", got)
	}
	liveChild.mu.RUnlock()

	// Roll back in-process; persists rolled_back to cfgPath.
	rbAt := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	noErr(t, m1.RollbackMemoriaRollout("secret-actor", "operator_stop", rbAt, false, false))
	st := m1.MemoriaRolloutStatus()
	if st.Enabled || st.Stage != decisions.MemoriaRolloutStageRolledBack || !st.DefaultRemainsSafe {
		t.Fatalf("unexpected status after rollback: %+v", st)
	}

	// Immediately stops new treatments on R1 and child without touching running lease T1.
	live1.mu.RLock()
	if got := m1.durationPriorLocked(live1, &TaskRecord{ReadOnly: true}, 0); got != 0 {
		live1.mu.RUnlock()
		t.Fatalf("expected R1 new treatment stopped immediately, got %d", got)
	}
	snapAfterRB := live1.snapshotLocked()
	live1.mu.RUnlock()
	if got := snapAfterRB.Tasks["running-t1"]; got.Status != leaseBefore.Status || got.Assignee != leaseBefore.Assignee || got.Generation != leaseBefore.Generation {
		t.Fatalf("rollback mutated running lease: before=%+v after=%+v", leaseBefore, got)
	}
	liveChild.mu.RLock()
	if got := m1.durationPriorLocked(liveChild, &TaskRecord{ReadOnly: true}, 0); got != 0 {
		liveChild.mu.RUnlock()
		t.Fatalf("expected child new treatment stopped after rollback, got %d", got)
	}
	liveChild.mu.RUnlock()

	// Restart daemon with the same NECTERE_COGITAMUS_MEMORIA_ROLLOUT_CONFIG env var.
	m2 := h.reopen()
	m2.SetDynamicModelPolicy(pol)
	h.mgr = m2

	// Observations, assignments, pin, and running lease all survived restart intact.
	ledgerAfter, err := os.ReadFile(filepath.Join(m2.memory.dir, "ledger.json"))
	noErr(t, err)
	assignAfter, err := os.ReadFile(filepath.Join(m2.memory.dir, rolloutAssignmentsFile))
	noErr(t, err)
	if !bytes.Equal(ledgerBefore, ledgerAfter) {
		t.Fatal("rollback/restart mutated observations ledger")
	}
	if !bytes.Equal(assignBefore, assignAfter) {
		t.Fatal("rollback/restart mutated rollout assignments ledger")
	}
	rec, ok, err := m2.LookupMemoriaRolloutAssignment(r1.id)
	if err != nil || !ok || rec.Role != decisions.MemoriaRolloutRoleTreatment {
		t.Fatalf("lost historical assignment for R1: rec=%+v ok=%v err=%v", rec, ok, err)
	}
	live1After, err := m2.getLiveShallow(r1.id)
	noErr(t, err)
	live1After.mu.RLock()
	pinAfter := live1After.taskMemory.Forecast(0, 0).Version
	gotR1After := m2.durationPriorLocked(live1After, &TaskRecord{ReadOnly: true}, 0)
	leaseAfter := live1After.snapshotLocked().Tasks["running-t1"]
	live1After.mu.RUnlock()
	if pinAfter != pinBefore || gotR1After != 0 {
		t.Fatalf("after restart: pinBefore=%s pinAfter=%s gotPrior=%d", pinBefore, pinAfter, gotR1After)
	}
	if leaseAfter.Status != leaseBefore.Status || leaseAfter.Assignee != leaseBefore.Assignee || leaseAfter.Generation != leaseBefore.Generation {
		t.Fatalf("restart mutated running lease: before=%+v after=%+v", leaseBefore, leaseAfter)
	}

	// Brand-new root R3 after restart receives forecast (0) and does not get treated.
	r3 := h.initSwarm("coord-r3", "Post-rollback root", "Must not be treated", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	live3, err := m2.getLiveShallow(r3.id)
	noErr(t, err)
	live3.mu.RLock()
	if got := m2.durationPriorLocked(live3, &TaskRecord{ReadOnly: true}, 0); got != 0 {
		live3.mu.RUnlock()
		t.Fatalf("post-rollback new root received prior %d", got)
	}
	live3.mu.RUnlock()

	// Unsetting rollout env var still preserves LookupMemoriaRolloutAssignment.
	t.Setenv(decisions.EnvMemoriaRolloutConfig, "")
	m3 := h.reopen()
	if rec3, ok3, err3 := m3.LookupMemoriaRolloutAssignment(r1.id); err3 != nil || !ok3 || rec3.Role != decisions.MemoriaRolloutRoleTreatment {
		t.Fatalf("assignment missing after unsetting rollout env: rec=%+v ok=%v err=%v", rec3, ok3, err3)
	}

	// NECTERE_STARTER_MEMORIA=off disables starter prior ONLY; local routing memory remains active,
	// while a rollout qualified with starter_mode=active fails closed to forecast.
	freshCfgPath := filepath.Join(t.TempDir(), "rollout-active.json")
	writeRolloutConfigFile(t, freshCfgPath, buildFull100RolloutConfig(t, ctx, decisions.MemoriaRolloutStageFull100, "salt-st", true))
	t.Setenv(decisions.EnvMemoriaRolloutConfig, freshCfgPath)
	t.Setenv(EnvStarterMemoria, "off")
	m4 := h.reopen()
	m4.SetDynamicModelPolicy(pol)
	h.mgr = m4
	if m4.memory == nil {
		t.Fatal("NECTERE_STARTER_MEMORIA=off must not disable local routing memory")
	}
	r4 := h.initSwarm("coord-r4", "Starter off root", "Keep local memory", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	live4, err := m4.getLiveShallow(r4.id)
	noErr(t, err)
	live4.mu.RLock()
	hasStarter := live4.taskMemory.HasStarter()
	localSamples := live4.taskMemory.Forecast(0, 0).Samples
	gotR4 := m4.durationPriorLocked(live4, &TaskRecord{ReadOnly: true}, 0)
	live4.mu.RUnlock()
	if hasStarter || localSamples != 48 || gotR4 != 0 {
		t.Fatalf("starter=off mismatch: hasStarter=%v localSamples=%d gotPrior=%d", hasStarter, localSamples, gotR4)
	}
	// Learning new local observations continues working with starter=off.
	noErr(t, m4.memory.store.Learn("after-starter-off", []memoria.Event{{A: 1, B: 0, Outcome: 1}}))
}

func TestMemoriaRolloutCanary5HoldbackAndSymlinkRollback(t *testing.T) {
	t.Setenv(decisions.EnvMemoriaMode, "")
	t.Setenv(decisions.EnvMemoriaRolloutConfig, "")
	t.Setenv(EnvStarterMemoria, "off")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	h := newFastHarness(t)
	pol := testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true; p.TreatmentPct = 100 })
	h.mgr.SetDynamicModelPolicy(pol)
	noErr(t, h.mgr.memory.store.Learn("seed-slow", slowEventsFor(0, 0, 2, 24)))

	// Pre-create two roots, then choose a deterministic salt placing a in [0,5) and b in [95,100).
	fa := h.initSwarm("coord-treat", "Treat candidate", "Check canary 5", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	fb := h.initSwarm("coord-hold", "Holdback candidate", "Check holdback 5", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	var salt string
	for i := range 10000 {
		cand := fmt.Sprintf("salt-c5-%d", i)
		if decisions.HashExperimentBucket(cand, fa.id) < 5 && decisions.HashExperimentBucket(cand, fb.id) >= 95 {
			salt = cand
			break
		}
	}
	if salt == "" {
		t.Fatal("failed to find deterministic canary_5 salt")
	}

	ctx := h.mgr.CurrentMemoriaRolloutContext(*pol)
	cfgDir := t.TempDir()
	cfgPath := filepath.Join(cfgDir, "rollout.json")
	writeRolloutConfigFile(t, cfgPath, buildFull100RolloutConfig(t, ctx, decisions.MemoriaRolloutStageCanary5, salt, true))
	t.Setenv(decisions.EnvMemoriaRolloutConfig, cfgPath)
	m := h.reopen()
	m.SetDynamicModelPolicy(pol)

	la, err := m.getLiveShallow(fa.id)
	noErr(t, err)
	lb, err := m.getLiveShallow(fb.id)
	noErr(t, err)
	la.mu.RLock()
	gotA := m.durationPriorLocked(la, &TaskRecord{ReadOnly: true}, 0)
	la.mu.RUnlock()
	lb.mu.RLock()
	gotB := m.durationPriorLocked(lb, &TaskRecord{ReadOnly: true}, 0)
	lb.mu.RUnlock()
	if gotA != 1 || gotB != 0 {
		t.Fatalf("canary_5 treatment/holdback mismatch: gotA=%d gotB=%d", gotA, gotB)
	}
	recB, okB, err := m.LookupMemoriaRolloutAssignment(fb.id)
	if err != nil || !okB || recB.Role != decisions.MemoriaRolloutRoleHoldback {
		t.Fatalf("expected holdback assignment for fb, got rec=%+v ok=%v err=%v", recB, okB, err)
	}

	// Replacing configPath with a symlink returns an error on rollback yet still stops treatment in memory.
	other := filepath.Join(cfgDir, "other.json")
	noErr(t, os.WriteFile(other, []byte("untouched"), 0600))
	noErr(t, os.Remove(cfgPath))
	noErr(t, os.Symlink(other, cfgPath))
	if err := m.RollbackMemoriaRollout("op", "symlink_test", time.Now().UTC(), true, false); err == nil {
		t.Fatal("expected rollback error when configPath became a symlink")
	}
	if data, _ := os.ReadFile(other); string(data) != "untouched" {
		t.Fatal("rollback overwrote symlink target")
	}
	la.mu.RLock()
	gotAAfter := m.durationPriorLocked(la, &TaskRecord{ReadOnly: true}, 0)
	la.mu.RUnlock()
	if gotAAfter != 0 {
		t.Fatalf("in-memory rollback must stop treatment even when disk write fails, got %d", gotAAfter)
	}
	// Stage counts helper returns exact treated/holdback counts from persisted ledger.
	counts, err := m.MemoriaRolloutStageCounts(decisions.MemoriaRolloutStageCanary5)
	if err != nil || counts.TreatedRoots != 1 || counts.HoldbackRoots != 1 || counts.TotalRoots != 2 {
		t.Fatalf("unexpected stage counts: %+v err=%v", counts, err)
	}
	if ev := counts.StageEvidence(86400, true, false, false); ev.HoldbackMonitored || ev.NewTreatedRoots != 1 || ev.HoldbackRootsMonitored != 1 {
		t.Fatalf("expected HoldbackMonitored=false when <30: %+v", ev)
	}
	// Write size cap enforces <= maxRolloutAssignmentsBytes.
	huge := map[string]MemoriaRolloutAssignment{}
	for i := range 25000 {
		huge[fmt.Sprintf("%064x", i)] = MemoriaRolloutAssignment{
			RolloutID: "rollout-d3-swarm", ProtocolID: "memoria-duration-up-d3sw",
			ProtocolDigest: strings.Repeat("a", 64), Stage: decisions.MemoriaRolloutStageCanary5,
			Role: decisions.MemoriaRolloutRoleTreatment, Bucket: 1, AssignedAtUnix: 1700000000,
		}
	}
	if err := writeRolloutAssignmentsAtomic(filepath.Join(cfgDir, "huge.json"), huge); err == nil {
		t.Fatal("expected write size cap error for oversized assignment ledger")
	}
}

func TestMemoriaRolloutStarterPinFreshnessAndCohortIsolation(t *testing.T) {
	t.Setenv(decisions.EnvMemoriaMode, "")
	t.Setenv(decisions.EnvMemoriaRolloutConfig, "")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	polMatch := testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true; p.TreatmentPct = 100 })
	polMismatch := testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false; p.TreatmentPct = 100 })

	// 1. Off-pin root must NOT be treated by a rollout qualified on active starter.
	t.Setenv(EnvStarterMemoria, "off")
	h := newFastHarness(t)
	h.mgr.SetDynamicModelPolicy(polMatch)
	noErr(t, h.mgr.memory.store.Learn("seed-slow", slowEventsFor(0, 0, 2, 24)))
	rOff := h.initSwarm("coord-offpin", "Off pin", "Pinned with starter off", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = polMatch
	})

	// 2. Old-pin root (bundle A) must NOT be treated by a rollout qualified on bundle B.
	created := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	expires := time.Date(2027, 3, 20, 0, 0, 0, 0, time.UTC)
	t.Setenv(EnvStarterMemoria, "active")
	_ = installD1SignedOverlay(t, created, expires, [3]float64{0.1, 0.1, 0.8}, taperpolicy.ModelModeActive, 12)
	mA := h.reopen()
	mA.SetDynamicModelPolicy(polMatch)
	h.mgr = mA
	shaA := mA.CurrentMemoriaRolloutContext(*polMatch).StarterBundleSHA256
	rOld := h.initSwarm("coord-oldpin", "Old pin", "Pinned with bundle A", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = polMatch
	})

	// Switch to bundle B and activate rollout qualified on bundle B.
	_ = installD1SignedOverlay(t, created, expires, [3]float64{0.2, 0.2, 0.6}, taperpolicy.ModelModeActive, 12)
	ctxB := mA.CurrentMemoriaRolloutContext(*polMatch)
	shaB := ctxB.StarterBundleSHA256
	if shaA == "" || shaB == "" || shaA == shaB {
		t.Fatalf("expected distinct non-empty starter bundle digests: A=%q B=%q", shaA, shaB)
	}
	cfgPath := filepath.Join(t.TempDir(), "rollout-b.json")
	writeRolloutConfigFile(t, cfgPath, buildFull100RolloutConfig(t, ctxB, decisions.MemoriaRolloutStageFull100, "salt-b", true))
	t.Setenv(decisions.EnvMemoriaRolloutConfig, cfgPath)
	mB := h.reopen()
	mB.SetDynamicModelPolicy(polMatch)
	h.mgr = mB

	for _, id := range []string{rOff.id, rOld.id} {
		ls, err := mB.getLiveShallow(id)
		noErr(t, err)
		ls.mu.RLock()
		got := mB.durationPriorLocked(ls, &TaskRecord{ReadOnly: true}, 0)
		ls.mu.RUnlock()
		if got != 0 {
			t.Fatalf("root %s with mismatched/off starter pin must not be treated, got %d", id, got)
		}
	}
	// Fresh root pinned with bundle B IS treated.
	rNew := h.initSwarm("coord-newb", "New bundle B", "Pinned with bundle B", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = polMatch
	})
	liveNew, err := mB.getLiveShallow(rNew.id)
	noErr(t, err)
	liveNew.mu.RLock()
	if got := mB.durationPriorLocked(liveNew, &TaskRecord{ReadOnly: true}, 0); got != 1 {
		liveNew.mu.RUnlock()
		t.Fatalf("expected fresh bundle-B root treated, got %d", got)
	}
	liveNew.mu.RUnlock()

	// 3. Expired bundle refuses new assignment and treatment.
	mB.SetDurationUpProtocolForTests(nil, func() time.Time { return expires.Add(time.Hour) })
	rExp := h.initSwarm("coord-exp", "Expired starter", "Must refuse new assignment", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = polMatch
	})
	if _, ok, err := mB.LookupMemoriaRolloutAssignment(rExp.id); err != nil || ok {
		t.Fatalf("expected no assignment on expired starter, ok=%v err=%v", ok, err)
	}
	liveExp, err := mB.getLiveShallow(rExp.id)
	noErr(t, err)
	liveExp.mu.RLock()
	if got := mB.durationPriorLocked(liveExp, &TaskRecord{ReadOnly: true}, 0); got != 0 {
		liveExp.mu.RUnlock()
		t.Fatalf("expected expired starter root untreated, got %d", got)
	}
	liveExp.mu.RUnlock()
	mB.SetDurationUpProtocolForTests(nil, nil)

	// 4. Per-swarm cohort match isolation (both directions).
	// Direction A: root is out-of-cohort, child matches -> NEITHER is treated.
	rOut := h.initSwarm("coord-rout", "Root out after restart", "Test isolation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	wOut := spawnParked(rOut, "w-out", RoleWorker, "pro-next")
	rOut.task("p-out", "parent task", roTask)
	rOut.claim("p-out", wOut.Name)
	cIn := h.initSwarm(wOut.ConversationID, "Child in", "Matches policy", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = polMatch
	})
	mB.SetDynamicModelPolicy(polMismatch)
	liveROut, err := mB.getLiveShallow(rOut.id)
	noErr(t, err)
	liveCIn, err := mB.getLiveShallow(cIn.id)
	noErr(t, err)
	cfgOv, catOv, _ := activeCogitoOverlay()
	sMode, sBun, sOpts := starterOptionsForOverlay(cfgOv, catOv)
	// Re-register root first (fails cohort), then child (passes cohort); root must stay unmatched.
	mB.assignMemoriaRolloutRoot(liveROut, sMode, sBun, sOpts)
	mB.assignMemoriaRolloutRoot(liveCIn, sMode, sBun, sOpts)
	liveROut.mu.RLock()
	gotROut := mB.durationPriorLocked(liveROut, &TaskRecord{ReadOnly: true}, 0)
	liveROut.mu.RUnlock()
	liveCIn.mu.RLock()
	gotCIn := mB.durationPriorLocked(liveCIn, &TaskRecord{ReadOnly: true}, 0)
	liveCIn.mu.RUnlock()
	if gotROut != 0 || gotCIn != 0 {
		t.Fatalf("matching child must not enable out-of-cohort root: root=%d child=%d", gotROut, gotCIn)
	}

	// Direction B: root matches, child is out-of-cohort -> root stays treated, child is NOT treated.
	mB.SetDynamicModelPolicy(polMatch)
	wIn := spawnParked(rNew, "w-in", RoleWorker, "pro-next")
	rNew.task("p-in", "parent task", roTask)
	rNew.claim("p-in", wIn.Name)
	cOut := h.initSwarm(wIn.ConversationID, "Child out", "Mismatches policy", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = polMismatch
	})
	liveCOut, err := mB.getLiveShallow(cOut.id)
	noErr(t, err)
	liveNew.mu.RLock()
	gotRIn := mB.durationPriorLocked(liveNew, &TaskRecord{ReadOnly: true}, 0)
	liveNew.mu.RUnlock()
	liveCOut.mu.RLock()
	gotCOut := mB.durationPriorLocked(liveCOut, &TaskRecord{ReadOnly: true}, 0)
	liveCOut.mu.RUnlock()
	if gotRIn != 1 || gotCOut != 0 {
		t.Fatalf("out-of-cohort child isolation failed: root=%d child=%d", gotRIn, gotCOut)
	}
}
