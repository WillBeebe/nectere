package swarm

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/speculum"
)

type testUnknownDestination struct{}

func (d *testUnknownDestination) Namespace() string       { return EffectNamespaceRelease }
func (d *testUnknownDestination) DurableIdempotent() bool { return true }
func (d *testUnknownDestination) Execute(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	return adapter.OutcomeUnknown, nil
}
func (d *testUnknownDestination) Query(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	return adapter.OutcomeUnknown, nil
}

type testReleaseDestination struct {
	calls atomic.Int32
}

func (d *testReleaseDestination) Namespace() string       { return EffectNamespaceRelease }
func (d *testReleaseDestination) DurableIdempotent() bool { return true }
func (d *testReleaseDestination) Execute(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	d.calls.Add(1)
	return adapter.OutcomeConfirmed, nil
}
func (d *testReleaseDestination) Query(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	return adapter.OutcomeNotDispatched, nil
}

func newIndependentBrokerHost(t *testing.T, wsDir, opID, hostID string, pkgs []string) QualifiedSpeculumHost {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	noErr(t, err, "GenerateKey")
	out := "ok  \texample.com/alpha\t0.01s\n"
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID:   "broker-" + hostID,
		SigningKey: priv,
		HomeDir:    t.TempDir(),
		HostCapacityProvider: func(context.Context) (buildbroker.HostCapacity, error) {
			return buildbroker.HostCapacity{CPUCores: 8, LoadAvg1m: 0.1, FreeRAMBytes: 8 << 30, TotalRAMBytes: 16 << 30}, nil
		},
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return strings.Repeat("a", 40), strings.Repeat("b", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("c", 64), nil
		},
		Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			return buildbroker.ExecOutput{
				ExitCode:     0,
				StdoutSHA256: sha256HexString(out),
				StdoutTail:   out,
				StdoutBytes:  int64(len(out)),
				DurationMs:   5,
			}, nil
		},
	})
	noErr(t, err, "NewBroker")
	t.Cleanup(func() { _ = broker.Close() })

	argv := append([]string{"go", "test", "-count=1"}, pkgs...)
	prov, err := reproduction.NewBrokerExecutionProvider(reproduction.BrokerExecutionProviderConfig{
		ProviderID:      "provider-" + hostID,
		OperatorID:      opID,
		HostID:          hostID,
		IsolationDomain: "domain-" + hostID,
		WorkspaceDir:    wsDir,
		Argv:            argv,
		Broker:          broker,
		SigningKey:      priv,
	})
	noErr(t, err, "NewBrokerExecutionProvider")
	return QualifiedSpeculumHost{
		BuilderID:       "builder-" + hostID,
		OperatorID:      opID,
		HostID:          hostID,
		IsolationDomain: "domain-" + hostID,
		PublicKey:       prov.Public(),
		Provider:        prov,
	}
}

func TestSpeculumTier2_TriggerPredicateAndSlotGuard(t *testing.T) {
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "alpha"), 0o755), "mkdir alpha")
	writeTestFile(t, filepath.Join(wsDir, "internal", "alpha", "alpha.go"), "package alpha\nfunc X() int { return 1 }\n")
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "beta"), 0o755), "mkdir beta")
	writeTestFile(t, filepath.Join(wsDir, "internal", "beta", "beta.go"), "package beta\nfunc Y() int { return 2 }\n")

	// Buildable critical task triggers.
	pkgs, ok := shouldAutoRunSpeculumQuorum(&TaskRecord{CostTier: "critical"}, "", false, wsDir, []string{"internal/alpha/alpha.go"})
	wantTrue(t, ok && len(pkgs) == 1, "critical buildable Go task should trigger")

	// Release target triggers.
	_, ok = shouldAutoRunSpeculumQuorum(&TaskRecord{CostTier: "standard"}, "", true, wsDir, []string{"internal/alpha/alpha.go"})
	wantTrue(t, ok, "release target buildable Go task should trigger")

	// Comlink transport triggers.
	_, ok = shouldAutoRunSpeculumQuorum(&TaskRecord{CostTier: "standard"}, TransportComlink, false, wsDir, []string{"internal/alpha/alpha.go"})
	wantTrue(t, ok, "comlink buildable Go task should trigger")

	// Read-only or prose tasks do NOT trigger (fall back cleanly to witness quorum).
	_, ok = shouldAutoRunSpeculumQuorum(&TaskRecord{CostTier: "critical", ReadOnly: true}, "", true, wsDir, []string{"internal/alpha/alpha.go"})
	wantTrue(t, !ok, "read_only task must not trigger")
	_, ok = shouldAutoRunSpeculumQuorum(&TaskRecord{CostTier: "critical"}, "", true, wsDir, []string{"docs/readme.md"})
	wantTrue(t, !ok, "prose-only task must not trigger")

	// Explicit ReproductionSHA256 skips auto quorum.
	_, ok = shouldAutoRunSpeculumQuorum(&TaskRecord{CostTier: "critical", ReproductionSHA256: strings.Repeat("a", 64)}, "", true, wsDir, []string{"internal/alpha/alpha.go"})
	wantTrue(t, !ok, "pinned ReproductionSHA256 task must not trigger auto quorum")
}

func TestSpeculumTier2_SingleHostUnavailableAndTwoHostReproduced(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "0")
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "alpha"), 0o755), "mkdir alpha")
	writeTestFile(t, filepath.Join(wsDir, "internal", "alpha", "alpha.go"), "package alpha\nfunc X() int { return 1 }\n")
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "beta"), 0o755), "mkdir beta")
	writeTestFile(t, filepath.Join(wsDir, "internal", "beta", "beta.go"), "package beta\nfunc Y() int { return 2 }\n")

	h := newFastHarness(t, withStoppedPromptSupervisor())
	f := h.initSwarm("conv-sp-t2", "Speculum Tier 2", "Verify Tier-2 auto quorum and release gate", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + wsDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)

	// 1. Worker cannot spoof speculum_quorum slot.
	f.task("t_single", "Critical single-host task", func(r *CreateTaskRequest) {
		r.CostTier = "critical"
		r.OwnedPaths = []string{"internal/alpha/alpha.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_single", "w1")
	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: f.conv("w1"), TaskName: "t_single",
		Slot: SpeculumQuorumSlotName, Content: "forged",
	})
	wantErr(t, err, "server-generated")

	// 2. Single-host deployment (<2 qualified hosts) emits VerdictUnavailable cleanly.
	recSingle := f.report("w1", "t_single", "Done on single host")
	qRef, ok := recSingle.Artifacts[SpeculumQuorumSlotName]
	wantTrue(t, ok && isHex64(qRef.Digest), "expected speculum_quorum slot on single-host critical task")
	rawSingle, err := f.live().artifacts.GetVerified(qRef)
	noErr(t, err, "GetVerified single")
	qrSingle, err := ParseSpeculumQuorumReceipt(rawSingle)
	noErr(t, err, "ParseSpeculumQuorumReceipt single")
	wantEq(t, qrSingle.Verdict, speculum.VerdictUnavailable, "single-host must emit VerdictUnavailable")

	// 3. Release gate blocks ApplyExternalEffect AND quarantines during reconcilePendingEffectsInternal.
	dest := &testReleaseDestination{}
	h.mgr.RegisterEffectDestination(dest)

	effBlocked, err := h.mgr.EnqueueExternalEffect(context.Background(), EnqueueExternalEffectRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		EffectID:     "rel-blocked",
		Namespace:    EffectNamespaceRelease,
		Target:       "v1.0.0",
		SourceTasks:  []string{"t_single"},
	})
	noErr(t, err, "EnqueueExternalEffect blocked")
	wantEq(t, len(effBlocked.SourceTasks), 1, "SourceTasks must persist on ExternalEffectRecord")

	_, err = h.mgr.ApplyExternalEffect(context.Background(), ApplyExternalEffectRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		EffectID:     "rel-blocked",
		Namespace:    EffectNamespaceRelease,
	})
	wantErr(t, err, "release quorum gate")
	wantEq(t, dest.calls.Load(), int32(0), "blocked release must not execute destination")

	// Simulate crash mid-dispatch in adapter (OutcomeUnknown) so recovery must re-enforce verifyReleaseQuorumGate.
	eo, err := h.mgr.SwarmEffectOutbox(f.id)
	noErr(t, err, "SwarmEffectOutbox")
	fence, err := eo.coord.Current()
	noErr(t, err, "coord.Current")
	_ = eo.effects.Apply(f.id, "rel-blocked", &testUnknownDestination{}, fence)
	_, err = eo.mutateRecord("rel-blocked", true, func(r *ExternalEffectRecord) {
		r.Phase = adapter.EffectPhaseUnknown
		r.Reconcile = true
	})
	noErr(t, err, "mutateRecord crash-state")

	reconcileRep, err := h.mgr.reconcilePendingEffectsInternal(context.Background(), f.id, nil, "", false)
	noErr(t, err, "reconcilePendingEffectsInternal")
	wantEq(t, reconcileRep.Quarantined, 1, "unverified release effect must quarantine on recovery")
	wantEq(t, dest.calls.Load(), int32(0), "reconcile must not execute unverified release")

	// 4. Two independent hosts produce VerdictReproduced and pass the release gate.
	h.mgr.SetSpeculumQuorumHostResolver(func(_ context.Context, _, _ string, pkgs []string) []QualifiedSpeculumHost {
		return []QualifiedSpeculumHost{
			newIndependentBrokerHost(t, wsDir, "op-a", "host-a", pkgs),
			newIndependentBrokerHost(t, wsDir, "op-b", "host-b", pkgs),
		}
	})
	defer h.mgr.SetSpeculumQuorumHostResolver(nil)

	f.task("t_quorum", "Critical 2-host task", func(r *CreateTaskRequest) {
		r.CostTier = "critical"
		r.OwnedPaths = []string{"internal/beta/beta.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_quorum", "w1", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	recQuorum := f.report("w1", "t_quorum", "Done with 2-host quorum")
	qRef2, ok := recQuorum.Artifacts[SpeculumQuorumSlotName]
	wantTrue(t, ok && isHex64(qRef2.Digest), "expected speculum_quorum slot")
	raw2, err := f.live().artifacts.GetVerified(qRef2)
	noErr(t, err, "GetVerified 2-host")
	qr2, err := ParseSpeculumQuorumReceipt(raw2)
	noErr(t, err, "ParseSpeculumQuorumReceipt 2-host")
	wantEq(t, qr2.Verdict, speculum.VerdictReproduced, "2-host independent quorum must reproduce")
	wantTrue(t, qr2.QuorumReport != nil && qr2.QuorumReport.DistinctOperators >= 2 && qr2.QuorumReport.DistinctHosts >= 2,
		"expected >=2 distinct operators and hosts in QuorumReport")

	_, err = h.mgr.EnqueueExternalEffect(context.Background(), EnqueueExternalEffectRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		EffectID:     "rel-ok",
		Namespace:    EffectNamespaceRelease,
		Target:       "v1.0.1",
		SourceTasks:  []string{"t_quorum"},
	})
	noErr(t, err, "EnqueueExternalEffect ok")

	applied, err := h.mgr.ApplyExternalEffect(context.Background(), ApplyExternalEffectRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		EffectID:     "rel-ok",
		Namespace:    EffectNamespaceRelease,
	})
	noErr(t, err, "ApplyExternalEffect with verified quorum")
	wantTrue(t, applied.Confirmed, "verified release effect must confirm")
	wantEq(t, dest.calls.Load(), int32(1), "verified release must execute destination once")
}
