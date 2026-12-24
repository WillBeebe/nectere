package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker/speculumattest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func newTestBuildBroker(t *testing.T, runner buildbroker.CommandRunner) *buildbroker.Broker {
	t.Helper()
	b, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID: "test-broker-1",
		HomeDir:  t.TempDir(),
		HostCapacityProvider: func(context.Context) (buildbroker.HostCapacity, error) {
			return buildbroker.HostCapacity{CPUCores: 8, LoadAvg1m: 0.1, FreeRAMBytes: 8 << 30, TotalRAMBytes: 16 << 30}, nil
		},
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return strings.Repeat("1", 40), strings.Repeat("a", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("b", 64), nil
		},
		Runner: runner,
	})
	noErr(t, err, "buildbroker.NewBroker")
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func sha256HexString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestReportVerifyReceipt_AttachesSignedReceiptToWorkReportManifest(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "alpha"), 0o755), "mkdir alpha")
	writeTestFile(t, filepath.Join(wsDir, "internal", "alpha", "alpha.go"), "package alpha\nfunc Value() int { return 1 }\n")

	var mu sync.Mutex
	var recordedArgv []string
	var calls atomic.Int32
	broker := newTestBuildBroker(t, func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		calls.Add(1)
		mu.Lock()
		recordedArgv = slices.Clone(spec.Argv)
		mu.Unlock()
		out := "ok  \tgithub.com/example/repo/internal/alpha\t0.012s\n"
		return buildbroker.ExecOutput{
			ExitCode:     0,
			StdoutSHA256: sha256HexString(out),
			StdoutTail:   out,
			StdoutBytes:  int64(len(out)),
			DurationMs:   12,
		}, nil
	})

	h := newFastHarness(t, withStoppedPromptSupervisor())
	h.mgr.SetBuildBroker(broker)
	defer h.mgr.SetBuildBroker(nil)

	f := h.initSwarm("conv-coord-avr-1", "Auto Verify Receipt", "Verify signed receipt attaches to WorkReport manifest", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + wsDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t_go", "Update alpha package", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/alpha/alpha.go", "docs/notes.md"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_go", "w1")

	rec := f.report("w1", "t_go", "Updated alpha.go and verified unit tests.")
	wantEq(t, calls.Load(), int32(1), "BuildBroker should run exactly once on ReportWork")

	mu.Lock()
	argv := slices.Clone(recordedArgv)
	mu.Unlock()
	wantTrue(t, slices.Contains(argv, "go") && slices.Contains(argv, "test") && slices.Contains(argv, "-short") && slices.Contains(argv, "./internal/alpha"),
		"unexpected broker argv: %v", argv)

	// 1. Artifact stored under VerifyReceiptSlotName and cryptographically verified offline.
	ref, ok := rec.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, ok && isHex64(ref.Digest), "expected verify_receipt artifact slot on TaskRecord, got %+v", rec.Artifacts)

	res, err := h.mgr.ReadArtifact(ReadArtifactRequest{
		SwarmID:  f.id,
		TaskName: "t_go",
		Slot:     VerifyReceiptSlotName,
	})
	noErr(t, err, "ReadArtifact verify_receipt")
	wantEq(t, res.Digest, ref.Digest, "verify_receipt digest mismatch")

	att, err := ParseReportVerifyReceipt([]byte(res.Content))
	noErr(t, err, "ParseReportVerifyReceipt")
	noErr(t, VerifyReportReceipt(att), "VerifyReportReceipt Ed25519 signature check")
	wantEq(t, att.Status, "pass", "receipt status")
	wantEq(t, att.ExitCode, 0, "receipt exit code")
	wantEq(t, att.TaskName, "t_go", "receipt task name")
	wantTrue(t, slices.Equal(att.Packages, []string{"./internal/alpha"}), "receipt packages: %v", att.Packages)
	wantTrue(t, isHex64(att.ReceiptDigest), "expected 64-hex receipt digest, got %q", att.ReceiptDigest)

	// 2. Witness wake prompt includes concise shared Auto-Verify summary.
	waitFor(t, 2*time.Second, "witness v1 wake prompt", func() bool {
		return len(f.ls.sentPrompts(f.conv("v1"))) > 0
	})
	v1Prompt := strings.Join(f.ls.sentPrompts(f.conv("v1")), "\n")
	wantTrue(t, strings.Contains(v1Prompt, "Auto-Verify:") && strings.Contains(v1Prompt, "PASS exit=0") && strings.Contains(v1Prompt, VerifyReceiptSlotName),
		"witness wake prompt missing Auto-Verify hint: %s", v1Prompt)

	// 3. Pre-settlement StageReport commits the transcript, and post-settlement
	// Terminal.Manifest commits the signed receipt output & claims in ProtocolV3Store.
	ls := f.live()
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "acquire stores")
	rawSpec, rawTranscript, _, _, err := stores.Protocols.ExportSignedBytes(rec.ProtocolID)
	release()
	noErr(t, err, "export pre-settlement v3 signed bytes")
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	noErr(t, err, "decode v3 spec")
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	noErr(t, err, "decode v3 transcript")
	noErr(t, nex.VerifyProtocolV3Transcript(spec, exec), "verify pre-settlement v3 transcript")
	wantTrue(t, len(exec.Stages) == 1 && exec.Stages[0].Report != nil && isHex64(exec.Stages[0].Report.Digest),
		"expected signed StageReport in V3 transcript: %+v", exec.Stages)

	f.review("v1", "t_go", false, "verified auto-verify receipt")
	f.resolve("t_go", "accept", "accepted with signed verify_receipt")

	stores, _, release, err = ls.residency.Acquire()
	noErr(t, err, "acquire stores after settle")
	bundle, err := stores.Protocols.ExportBundle(rec.ProtocolID)
	release()
	noErr(t, err, "export protocol v3 bundle")

	var foundManifest bool
	if bundle.Terminal.Manifest != nil {
		man := bundle.Terminal.Manifest
		hasOut := slices.ContainsFunc(man.Outputs, func(o nex.NamedArtifact) bool {
			return o.Name == VerifyReceiptSlotName && o.Ref.Digest == ref.Digest
		})
		wantTrue(t, hasOut, "Terminal.Manifest.Outputs missing verify_receipt slot: %+v", man.Outputs)
		hasArt := slices.ContainsFunc(bundle.Terminal.Artifacts, func(a nex.TaskArtifact) bool {
			return a.Digest == ref.Digest
		})
		wantTrue(t, hasArt, "Terminal.Artifacts missing verify_receipt digest")
		wantTrue(t, slices.Contains(man.Claims, ref.Digest), "Terminal.Manifest.Claims missing verify_receipt artifact digest")
		wantTrue(t, slices.Contains(man.Claims, att.ReceiptDigest), "Terminal.Manifest.Claims missing execution receipt digest")
		foundManifest = true
	}
	wantTrue(t, foundManifest, "expected committed V3 terminal binding with EvidenceManifest")

	// 4. Offline swarm proof verification remains green.
	proofRep := f.verifyProofs(false)
	wantTrue(t, proofRep.AllVerified, "VerifySwarmProofs failed after auto-verify attachment: %+v", proofRep.Items)
}

func TestReportVerifyReceipt_NonZeroExitStillAttachesSignedFailingReceipt(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "pkg", "failer"), 0o755), "mkdir failer")
	writeTestFile(t, filepath.Join(wsDir, "pkg", "failer", "failer.go"), "package failer\n")

	broker := newTestBuildBroker(t, func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		out := "--- FAIL: TestBroken (0.01s)\nFAIL\tpkg/failer\n"
		return buildbroker.ExecOutput{
			ExitCode:     1,
			StdoutSHA256: sha256HexString(out),
			StdoutTail:   out,
			StdoutBytes:  int64(len(out)),
			DurationMs:   19,
		}, nil
	})

	h := newFastHarness(t, withStoppedPromptSupervisor())
	h.mgr.SetBuildBroker(broker)
	defer h.mgr.SetBuildBroker(nil)

	f := h.initSwarm("conv-coord-avr-fail", "Auto Verify Fail Receipt", "Verify non-zero exit attaches signed failing receipt", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + wsDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t_fail", "Edit failer package", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/failer/failer.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_fail", "w1")

	rec := f.report("w1", "t_fail", "Reported patch with failing test.")
	ref, ok := rec.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, ok && isHex64(ref.Digest), "failing run must still attach signed verify_receipt")

	res, err := h.mgr.ReadArtifact(ReadArtifactRequest{SwarmID: f.id, TaskName: "t_fail", Slot: VerifyReceiptSlotName})
	noErr(t, err, "ReadArtifact failing receipt")
	att, err := ParseReportVerifyReceipt([]byte(res.Content))
	noErr(t, err, "ParseReportVerifyReceipt")
	noErr(t, VerifyReportReceipt(att), "failing receipt Ed25519 signature must still verify")
	wantEq(t, att.Status, "fail", "status")
	wantEq(t, att.ExitCode, 1, "exit code")

	waitFor(t, 2*time.Second, "witness v1 failing wake prompt", func() bool {
		return len(f.ls.sentPrompts(f.conv("v1"))) > 0
	})
	v1Prompt := strings.Join(f.ls.sentPrompts(f.conv("v1")), "\n")
	wantTrue(t, strings.Contains(v1Prompt, "FAIL exit=1"), "expected FAIL exit=1 in witness wake prompt: %s", v1Prompt)
}

func TestReportVerifyReceipt_RespectsEnvDisableNonGoAndBrokerError(t *testing.T) {
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "beta"), 0o755), "mkdir beta")
	writeTestFile(t, filepath.Join(wsDir, "internal", "beta", "dis.go"), "package beta\n")
	writeTestFile(t, filepath.Join(wsDir, "internal", "beta", "forge.go"), "package beta\n")
	writeTestFile(t, filepath.Join(wsDir, "internal", "beta", "broker_err.go"), "package beta\n")
	writeTestFile(t, filepath.Join(wsDir, "internal", "beta", "vet.go"), "package beta\n")

	var calls atomic.Int32
	var lastArgv []string
	var mu sync.Mutex
	var runnerErr atomic.Pointer[error]
	broker := newTestBuildBroker(t, func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		calls.Add(1)
		mu.Lock()
		lastArgv = slices.Clone(spec.Argv)
		mu.Unlock()
		if ep := runnerErr.Load(); ep != nil {
			return buildbroker.ExecOutput{}, *ep
		}
		out := "ok\n"
		return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: sha256HexString(out), StdoutTail: out, StdoutBytes: int64(len(out)), DurationMs: 5}, nil
	})

	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor())
	h.mgr.SetBuildBroker(broker)
	defer h.mgr.SetBuildBroker(nil)

	f := h.initSwarm("conv-coord-avr-guards", "Auto Verify Guards", "Verify env, non-Go, forgery, and broker-error guards", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + wsDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)

	// 1. NECTERE_AUTO_VERIFY_ON_REPORT=0 disables broker execution completely.
	t.Setenv(AutoVerifyOnReportEnv, "0")
	f.task("t_disabled", "Edit beta dis.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/beta/dis.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_disabled", "w1")
	recDis := f.report("w1", "t_disabled", "Done with auto-verify disabled.")
	wantEq(t, calls.Load(), int32(0), "NECTERE_AUTO_VERIFY_ON_REPORT=0 must skip broker")
	_, hasDisabled := recDis.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, !hasDisabled, "disabled run must not attach verify_receipt")

	// 2. Non-Go owned_paths skips broker even when enabled.
	t.Setenv(AutoVerifyOnReportEnv, "1")
	f.task("t_docs", "Edit markdown only", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"agents/nexum-verifier/agent.md", "README.md"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_docs", "w1")
	recDocs := f.report("w1", "t_docs", "Docs updated.")
	wantEq(t, calls.Load(), int32(0), "non-Go owned_paths must skip broker")
	_, hasDocs := recDocs.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, !hasDocs, "non-Go report must not attach verify_receipt")

	// 3. Worker cannot forge server-generated verify_receipt slot.
	f.task("t_forge", "Try spoofing verify_receipt", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/beta/forge.go"}
		r.Outputs = []string{"output", VerifyReceiptSlotName}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_forge", "w1")
	_, forgeErr := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: f.conv("w1"), TaskName: "t_forge",
		Slot: VerifyReceiptSlotName, Content: `{"status":"pass"}`,
	})
	wantTrue(t, forgeErr != nil && strings.Contains(forgeErr.Error(), "server-generated"), "expected forgery rejection, got %v", forgeErr)
	_, forgeAddErr := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: f.conv("w1"), TaskName: "t_forge",
		Content: "legit", AdditionalSlots: map[string]string{VerifyReceiptSlotName: `{"status":"pass"}`},
	})
	wantTrue(t, forgeAddErr != nil && strings.Contains(forgeAddErr.Error(), "server-generated"), "expected additional_slots forgery rejection, got %v", forgeAddErr)

	// 4. Broker execution error fails open cleanly (ReportWork still commits without fake receipt).
	f.task("t_broker_err", "Edit broker_err.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/beta/broker_err.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_broker_err", "w1", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	boom := errors.New("broker runner unavailable")
	runnerErr.Store(&boom)
	recErr := f.report("w1", "t_broker_err", "Legit report while broker errors.")
	wantEq(t, calls.Load(), int32(1), "broker was invoked once")
	_, hasErrRec := recErr.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, !hasErrRec, "broker error must fail open without attaching fake receipt")
	runnerErr.Store(nil)

	// 5. NECTERE_AUTO_VERIFY_ON_REPORT=vet uses go vet instead of go test.
	t.Setenv(AutoVerifyOnReportEnv, "vet")
	f.task("t_vet", "Vet beta", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/beta/vet.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_vet", "w1", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	recVet := f.report("w1", "t_vet", "Vet check.")
	wantEq(t, calls.Load(), int32(2), "vet mode should run broker")
	mu.Lock()
	vetArgv := slices.Clone(lastArgv)
	mu.Unlock()
	wantTrue(t, slices.Equal(vetArgv, []string{"go", "vet", "./internal/beta"}), "expected go vet ./internal/beta, got %v", vetArgv)
	_, hasVet := recVet.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, hasVet, "vet mode must attach signed verify_receipt")
}

func TestWorkReport_AutoVerifyAndScopedDiffIntegration(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	repoDir := initTestGitRepo(t, "internal/svc/owned.go", "internal/svc/peer.go")
	writeTestFile(t, filepath.Join(repoDir, "internal/svc/owned.go"), "package svc\n// edited by worker\nfunc Owned() int { return 42 }\n")
	writeTestFile(t, filepath.Join(repoDir, "internal/svc/peer.go"), "package svc\n// dirty peer edit must stay excluded\nfunc Peer() int { return 99 }\n")

	broker := newTestBuildBroker(t, func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		out := "ok  \tinternal/svc\t0.008s\n"
		return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: sha256HexString(out), StdoutTail: out, StdoutBytes: int64(len(out)), DurationMs: 8}, nil
	})

	h := newFastHarness(t, withStoppedPromptSupervisor())
	h.mgr.SetBuildBroker(broker)
	defer h.mgr.SetBuildBroker(nil)

	f := h.initSwarm("conv-coord-wr-int", "WorkReport Full Integration", "Verify auto-verify receipt + scoped diff summary in witness wake", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + repoDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t_svc", "Update owned.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/svc/owned.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_svc", "w1")

	rec := f.report("w1", "t_svc", "Implemented Owned() returning 42.")
	_, hasReceipt := rec.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, hasReceipt, "expected verify_receipt slot attached")

	waitFor(t, 2*time.Second, "witness wake prompt with auto-verify and scoped diff", func() bool {
		return len(f.ls.sentPrompts(f.conv("v1"))) > 0
	})
	prompt := strings.Join(f.ls.sentPrompts(f.conv("v1")), "\n")
	wantTrue(t, strings.Contains(prompt, "Auto-Verify:") && strings.Contains(prompt, "PASS exit=0"), "missing Auto-Verify in wake brief: %s", prompt)
	wantTrue(t, strings.Contains(prompt, "Scoped Diff:") && strings.Contains(prompt, "internal/svc/owned.go"), "missing owned file in Scoped Diff wake brief: %s", prompt)
	wantTrue(t, !strings.Contains(prompt, "internal/svc/peer.go"), "peer dirty file must NOT leak into Scoped Diff wake brief: %s", prompt)
}

func TestReportVerifyReceipt_SpeculumTier1AttestationAndMutableUnverifiable(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "alpha"), 0o755), "mkdir alpha")
	writeTestFile(t, filepath.Join(wsDir, "internal", "alpha", "alpha.go"), "package alpha\nfunc V() int { return 1 }\n")

	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID: "speculum-tier1-broker",
		HomeDir:  t.TempDir(),
		Identity: buildbroker.ProvenanceIdentity{
			OperatorID:      "op-local",
			HostID:          "host-local",
			IsolationDomain: "local-sandbox",
		},
		AttestOnRun: speculumattest.AttestReceipt,
		HostCapacityProvider: func(context.Context) (buildbroker.HostCapacity, error) {
			return buildbroker.HostCapacity{CPUCores: 8, LoadAvg1m: 0.1, FreeRAMBytes: 8 << 30, TotalRAMBytes: 16 << 30}, nil
		},
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return strings.Repeat("1", 40), strings.Repeat("a", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("b", 64), nil
		},
		Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			out := "ok  \tinternal/alpha\t0.005s\n"
			return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: sha256HexString(out), StdoutTail: out, StdoutBytes: int64(len(out)), DurationMs: 5}, nil
		},
	})
	noErr(t, err, "NewBroker")
	t.Cleanup(func() { _ = broker.Close() })

	h := newFastHarness(t, withStoppedPromptSupervisor())
	h.mgr.SetBuildBroker(broker)
	defer h.mgr.SetBuildBroker(nil)

	f := h.initSwarm("conv-coord-sp-t1", "Speculum Tier 1", "Verify Tier-1 Speculum attestation on ReportWork", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + wsDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t_sp", "Update alpha", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/alpha/alpha.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_sp", "w1")

	rec := f.report("w1", "t_sp", "Done")
	ref, ok := rec.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, ok && isHex64(ref.Digest), "expected verify_receipt artifact")

	raw, err := f.live().artifacts.GetVerified(ref)
	noErr(t, err, "GetVerified")
	att, err := ParseReportVerifyReceipt(raw)
	noErr(t, err, "ParseReportVerifyReceipt")
	wantEq(t, att.SpeculumVerdict, speculumattest.VerdictAttested, "expected attested verdict")
	wantTrue(t, att.SpeculumEnvelope != nil && att.SpeculumPublicKey != nil && isHex64(att.SpeculumDigest), "expected Speculum envelope/key/digest")
	noErr(t, VerifyReportReceipt(att), "VerifyReportReceipt offline")

	// Tampered Speculum envelope must fail offline verification.
	tampered := att
	envCopy := *att.SpeculumEnvelope
	envCopy.Payload.HostID = "tampered-host"
	tampered.SpeculumEnvelope = &envCopy
	wantErr(t, VerifyReportReceipt(tampered), "VerifyExtendedAttestation")

	// Mutable receipt without envelope must still validate as unverifiable.
	unverifiable := att
	unverifiable.SpeculumEnvelope = nil
	unverifiable.SpeculumPublicKey = nil
	unverifiable.SpeculumDigest = ""
	unverifiable.SpeculumVerdict = speculumattest.VerdictUnverifiable
	unverifiable.SpeculumReason = "mutable execution inputs"
	noErr(t, VerifyReportReceipt(unverifiable), "unverifiable receipt must remain parseable and valid")
}
