package swarm

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordsTelemetryGateTaskTransitions(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tUnlock := t0.Add(250 * time.Millisecond)

	t1 := &TaskRecord{Name: "t_gate_ok", PlanRegistered: true, GateDeps: []TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}}}
	initTaskPhaseLocked(t1, accordTaskStatusWaitingGate, t0)

	t2 := &TaskRecord{Name: "t_gate_blocked", PlanRegistered: true, GateDeps: []TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}}
	initTaskPhaseLocked(t2, accordTaskStatusWaitingGate, t0)

	ls := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{
		SwarmID:   "swm-gate-tel",
		TaskOrder: []string{"t_gate_ok", "t_gate_blocked"},
		Tasks: map[string]*TaskRecord{
			"t_gate_ok":      t1,
			"t_gate_blocked": t2,
		},
		Accords: map[string]*AccordRecord{
			"g1": {
				GateID: "g1",
				Phase:  nex.AccordPhaseDecided,
				Outcome: &nex.AccordOutcome{
					WinningOptionID: "opt_a",
				},
			},
		},
	})

	unlocked, blocked := (*Manager)(nil).reconcileGateDependentTasksLocked(ls, "g1", tUnlock)
	if len(unlocked) != 1 || unlocked[0] != "t_gate_ok" {
		t.Fatalf("expected [t_gate_ok] unlocked, got %v", unlocked)
	}
	if len(blocked) != 1 || blocked[0] != "t_gate_blocked" {
		t.Fatalf("expected [t_gate_blocked] blocked, got %v", blocked)
	}
	t1, t2 = ls.aggregate.Task(t1.Name), ls.aggregate.Task(t2.Name)
	if t1.FirstReadyAt == nil || !t1.FirstReadyAt.Equal(tUnlock) {
		t.Fatalf("expected t1.FirstReadyAt=%v, got %v", tUnlock, t1.FirstReadyAt)
	}
	if t1.PhaseDurationsMs[accordTaskStatusWaitingGate] != 250 {
		t.Fatalf("expected t1 waiting_gate duration 250ms, got %d", t1.PhaseDurationsMs[accordTaskStatusWaitingGate])
	}
	if t2.PhaseDurationsMs[accordTaskStatusWaitingGate] != 250 {
		t.Fatalf("expected t2 waiting_gate duration 250ms, got %d", t2.PhaseDurationsMs[accordTaskStatusWaitingGate])
	}
}

func TestAccordsTelemetrySealedPaillierAndVerifyProofs(t *testing.T) {
	before := telemetry.Default().Nexum.Snapshot()

	// Exercise genuine 3072-bit sealed Paillier encrypt/tally/verify telemetry in
	// both lanes: 1 voter x 1 option in -short, full multi-voter/multi-option in
	// the required non-short live-crypto CI lane.
	voters := []string{"v1", "v2"}
	options := []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}
	if testing.Short() {
		voters = voters[:1]
		options = options[:1]
	}

	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, voters...)
	autoResTrue := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_tel_sealed",
		Purpose:      "Telemetry test sealed accord",
		Privacy:      nex.BallotPrivacySealedPaillier,
		AutoResolve:  &autoResTrue,
		Voters:       voters,
		Options:      options,
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	for _, voter := range voters {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: convs[voter],
			GateID:       "g_tel_sealed",
			OptionID:     "opt_a",
			Rationale:    "prefer opt_a (" + voter + ")",
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", voter, err)
		}
	}

	rep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil {
		t.Fatalf("VerifySwarmProofs: %v", err)
	}
	if !rep.AllVerified {
		t.Fatalf("expected AllVerified=true, got %+v", rep)
	}

	after := telemetry.Default().Nexum.Snapshot()
	wantEncryptDelta := uint64(len(voters))
	if after.PaillierEncrypt.Count < before.PaillierEncrypt.Count+wantEncryptDelta {
		t.Fatalf("expected PaillierEncrypt.Count >= %d, got %d", before.PaillierEncrypt.Count+wantEncryptDelta, after.PaillierEncrypt.Count)
	}
	if after.PaillierProve.Count != before.PaillierProve.Count {
		t.Fatalf("expected PaillierProve.Count unchanged (%d) since EncryptSealedBallotWithOpenings is a single SDK call, got %d", before.PaillierProve.Count, after.PaillierProve.Count)
	}
	if after.PaillierTally.Count < before.PaillierTally.Count+1 {
		t.Fatalf("expected PaillierTally.Count >= %d, got %d", before.PaillierTally.Count+1, after.PaillierTally.Count)
	}
	if after.VerifySwarmProofs.Count < before.VerifySwarmProofs.Count+1 {
		t.Fatalf("expected VerifySwarmProofs.Count >= %d, got %d", before.VerifySwarmProofs.Count+1, after.VerifySwarmProofs.Count)
	}
}

func TestLiveCryptoLaneWorkflowContract(t *testing.T) {
	t.Parallel()

	cryptoPath := filepath.Join("..", "..", ".github", "workflows", "crypto.yml")
	releasePath := filepath.Join("..", "..", ".github", "workflows", "release.yml")

	cryptoBytes, err := os.ReadFile(cryptoPath)
	if err != nil {
		t.Fatalf("read %s: %v", cryptoPath, err)
	}
	releaseBytes, err := os.ReadFile(releasePath)
	if err != nil {
		t.Fatalf("read %s: %v", releasePath, err)
	}
	cryptoYAML := string(cryptoBytes)
	releaseYAML := string(releaseBytes)

	// 1. crypto.yml must be reusable via workflow_call, keep nightly/manual soak,
	//    and omit duplicate top-level push/pull_request triggers.
	header, jobsBody, ok := strings.Cut(cryptoYAML, "\njobs:")
	if !ok {
		t.Fatal("crypto.yml missing jobs: section")
	}
	for _, want := range []string{"workflow_call:", "schedule:", "workflow_dispatch:"} {
		if !strings.Contains(header, want) {
			t.Errorf("crypto.yml on: block missing %q", want)
		}
	}
	for _, forbidden := range []string{"\n  push:", "\n  pull_request:"} {
		if strings.Contains(header, forbidden) {
			t.Errorf("crypto.yml on: block must not define duplicate trigger %q (called via release.yml)", strings.TrimSpace(forbidden))
		}
	}

	// 2. live-crypto job must run non-short (never -short) and match all moved & core live crypto tests.
	liveSection, soakSection, ok := strings.Cut(jobsBody, "\n  soak:")
	if !ok {
		t.Fatal("crypto.yml missing soak: job")
	}
	if regexp.MustCompile(`(?m)\s-short\b`).MatchString(liveSection) {
		t.Fatal("crypto.yml live-crypto job must run without -short")
	}
	if !strings.Contains(liveSection, "./internal/swarm/commitment/identity ./fides") {
		t.Error("crypto.yml live-crypto job missing KeyVault + Fides non-short test command")
	}
	runRe := regexp.MustCompile(`-run\s+'(\^Test[^']+)'`)
	m := runRe.FindStringSubmatch(liveSection)
	if len(m) != 2 {
		t.Fatalf("crypto.yml live-crypto job missing anchored -run '^Test...' pattern")
	}
	livePattern, err := regexp.Compile(m[1])
	if err != nil {
		t.Fatalf("compile live-crypto -run regex %q: %v", m[1], err)
	}
	requiredLiveTests := []string{
		"TestAccordsTelemetrySealedPaillierAndVerifyProofs",
		"TestSwarm_PaillierSealedAccordAcrossRestartAndVeto",
		"TestPerf_ExportSwarmProofsWithV3_AccordGateIDsSubsetStillVerifiesAllV3Accords",
		"TestScale50Members100Tasks",
		"TestV3ThresholdAccord_DKGZeroSingleHostCustodyAndSubsets",
		"TestV3ThresholdAccord_LiveDKG3072FloorAndCustody",
		"TestV3Accord_SealedPaillierRestartRecoveryAndProofs",
		"TestV3Accord_ManagerSwarmIntegrationTwoPhaseAndThreshold",
		"TestAccord_LockFreePaillierKeygenAndPreGenerator",
		"TestPaillierPool_PreWarmFourKeys_ConcurrentAcquireRelease",
		"TestPaillierPool_FreshCopiesAndFloorEnforcement",
		"TestCryptoFixtures_3072BitIntegrityAndParallelWipeIsolation",
		"TestAccord_SpecCacheAndZeroRedundantDecryptsOnSealedVote",
		"TestSealedAccordRationaleSaltedShuffledAndPostCommit",
		"TestExportSwarmProofs_AndVerifySwarmProofs_LifecycleReceipts",
		"TestProofExport_HandoffsAccordsProtocolBundlesAndChildren",
	}
	for _, name := range requiredLiveTests {
		if !livePattern.MatchString(name) {
			t.Errorf("crypto.yml live-crypto -run regex does not match required live test %q", name)
		}
	}

	// 3. soak job must stay nightly/manual and run the Wave 2 soak gate.
	if !strings.Contains(soakSection, "github.event_name == 'schedule'") || !strings.Contains(soakSection, "inputs.run_soak") {
		t.Error("crypto.yml soak job must be gated on schedule / inputs.run_soak")
	}
	if !strings.Contains(soakSection, "TestWave2SoakGate_250Members_Depth8_All6SLOs") {
		t.Error("crypto.yml soak job missing TestWave2SoakGate_250Members_Depth8_All6SLOs")
	}

	// 4. release.yml must invoke crypto.yml via workflow_call, gate release on live-crypto,
	//    and preserve the extension pilot smoke check.
	if !strings.Contains(releaseYAML, "uses: ./.github/workflows/crypto.yml") {
		t.Error("release.yml must call ./.github/workflows/crypto.yml")
	}
	releaseJobRe := regexp.MustCompile(`(?ms)^\s{2}release:\n(.*)`)
	rm := releaseJobRe.FindStringSubmatch(releaseYAML)
	if len(rm) != 2 {
		t.Fatal("release.yml missing release: job")
	}
	if !regexp.MustCompile(`needs:\s*\[[^\]]*\blive-crypto\b[^\]]*\]`).MatchString(rm[1]) {
		t.Error("release.yml release job must depend on live-crypto in needs:")
	}
	if !strings.Contains(releaseYAML, "nectere-ext") {
		t.Error("release.yml must preserve the nectere-ext extension pilot smoke check")
	}
}
