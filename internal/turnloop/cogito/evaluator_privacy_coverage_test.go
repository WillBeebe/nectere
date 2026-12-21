package cogito

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestProgressVsHeartbeatMessagesRetries(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	eval := NewEvaluator(EvaluatorConfig{})

	// Heartbeats + messages + single retry alone NEVER count as verified progress.
	chatterEv := sampleTurnEvent(clk, "ev-chatter-1", 1, contract.PhasePostTurn)
	chatterEv.Progress = contract.ProgressDelta{
		Heartbeats: 100,
		Messages:   50,
		Retries:    1,
		Elapsed:    30 * time.Second,
	}
	obs, err := eval.EvaluateLocal(ctx, contract.CogitoInput{Event: chatterEv})
	if err != nil {
		t.Fatalf("EvaluateLocal chatter: %v", err)
	}
	if obs.Progress.HasVerifiedProgress() || obs.ChangedSinceCheckpoint {
		t.Fatalf("heartbeats/messages/retries must never count as verified progress: %+v", obs)
	}
	if obs.Blocker != contract.BlockerEvidence || obs.BlockerReason != contract.ReasonNoChange {
		t.Fatalf("expected no-progress chatter classification, got blocker=%s reason=%s", obs.Blocker, obs.BlockerReason)
	}

	// Repeated retries with zero verified progress trigger strategy escalation.
	retryLoopEv := sampleTurnEvent(clk, "ev-retry-loop", 2, contract.PhasePostTurn)
	retryLoopEv.Progress = contract.ProgressDelta{Retries: 3, Heartbeats: 10, Messages: 5}
	obsRetry, err := eval.EvaluateLocal(ctx, contract.CogitoInput{Event: retryLoopEv})
	if err != nil {
		t.Fatalf("EvaluateLocal retry loop: %v", err)
	}
	if obsRetry.ChangedSinceCheckpoint || obsRetry.Blocker != contract.BlockerStrategy || obsRetry.BlockerReason != contract.ReasonFallbackDeterministic {
		t.Fatalf("expected strategy blocker on retry loop, got %+v", obsRetry)
	}

	// Each of the 4 verified progress counters counts as genuine progress.
	verifiedCases := []struct {
		name string
		prog contract.ProgressDelta
	}{
		{"accepted_output", contract.ProgressDelta{AcceptedOutputs: 1}},
		{"verified_checkpoint", contract.ProgressDelta{VerifiedCheckpoints: 1}},
		{"unlocked_dependency", contract.ProgressDelta{UnlockedDependencies: 1}},
		{"resolved_uncertainty", contract.ProgressDelta{ResolvedUncertainties: 1}},
	}
	for i, tc := range verifiedCases {
		ev := sampleTurnEvent(clk, "ev-prog-"+tc.name, uint64(i+10), contract.PhasePostTurn)
		ev.Progress = tc.prog
		ev.EvidenceRefs = []contract.EvidenceRef{OpaqueRef("checkpoint", tc.name)}
		got, err := eval.EvaluateLocal(ctx, contract.CogitoInput{Event: ev})
		if err != nil {
			t.Fatalf("%s: EvaluateLocal error: %v", tc.name, err)
		}
		if !got.Progress.HasVerifiedProgress() || !got.ChangedSinceCheckpoint || got.Blocker != contract.BlockerNone || got.BlockerReason != contract.ReasonOK {
			t.Fatalf("%s: expected verified progress + BlockerNone/ReasonOK, got %+v", tc.name, got)
		}
	}

	// Claimed verified progress with zero evidence refs flags MissingFactRef.
	unbacked := sampleTurnEvent(clk, "ev-unbacked", 20, contract.PhasePostTurn)
	unbacked.Progress = contract.ProgressDelta{AcceptedOutputs: 1}
	gotUnbacked, err := eval.EvaluateLocal(ctx, contract.CogitoInput{Event: unbacked})
	if err != nil {
		t.Fatalf("unbacked progress EvaluateLocal: %v", err)
	}
	if gotUnbacked.MissingFactRef != "missing_progress_evidence" {
		t.Fatalf("expected missing_progress_evidence, got %q", gotUnbacked.MissingFactRef)
	}
}

func TestSmallerProfileFeasibilityAndMemorySafety(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	pSmall := contract.ResourceProfile{
		ProfileID:       "p-small-2c-2g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		MaxRuntime:      5 * time.Minute,
	}
	pMed := contract.ResourceProfile{
		ProfileID:       "p-med-4c-4g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		MaxRuntime:      5 * time.Minute,
	}
	pCPUOnlySmall := contract.ResourceProfile{
		ProfileID:       "p-cpu-small-4c-8g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		MaxRuntime:      5 * time.Minute,
	}
	pLarge := contract.ResourceProfile{
		ProfileID:       "p-large-8c-8g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		MaxRuntime:      5 * time.Minute,
	}

	eval := NewEvaluator(EvaluatorConfig{
		Profiles: map[string]contract.ResourceProfile{
			pSmall.ProfileID:        pSmall,
			pMed.ProfileID:          pMed,
			pCPUOnlySmall.ProfileID: pCPUOnlySmall,
			pLarge.ProfileID:        pLarge,
		},
	})
	baseEv := sampleTurnEvent(clk, "ev-prof-1", 1, contract.PhasePostTurn)
	baseEv.Progress = contract.ProgressDelta{VerifiedCheckpoints: 1}
	baseEv.EvidenceRefs = []contract.EvidenceRef{OpaqueRef("checkpoint", "prof-cp")}

	// 1. Unknown peak usage: must NEVER guess a smaller profile and must note missing fact.
	obsUnknown, err := eval.EvaluateLocal(ctx, contract.CogitoInput{
		Event:             baseEv,
		ActiveProfileID:   pLarge.ProfileID,
		ActiveVector:      pLarge.Vector,
		AvailableProfiles: []string{pLarge.ProfileID, pMed.ProfileID, pSmall.ProfileID},
		ObservedPeakUsage: &contract.ObservedResourceUsage{Known: false},
	})
	if err != nil {
		t.Fatalf("unknown usage: %v", err)
	}
	if obsUnknown.SmallerProfileFeasible || obsUnknown.SuggestedProfileID != "" || obsUnknown.MissingFactRef != "observed_peak_usage" {
		t.Fatalf("unknown usage must not guess smaller profile: %+v", obsUnknown)
	}

	// 2. Measured peak fits p-small with 25% headroom (1500*1.25=1875 <= 2000; 1500*1.25=1875 <= 2048).
	obsSmall, err := eval.EvaluateLocal(ctx, contract.CogitoInput{
		Event:             baseEv,
		ActiveProfileID:   pLarge.ProfileID,
		ActiveVector:      pLarge.Vector,
		AvailableProfiles: []string{pLarge.ProfileID, pMed.ProfileID, pSmall.ProfileID},
		ObservedPeakUsage: &contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  1500,
			PeakMemoryMiB: 1500,
		},
	})
	if err != nil {
		t.Fatalf("small usage: %v", err)
	}
	if !obsSmall.SmallerProfileFeasible || obsSmall.SuggestedProfileID != pSmall.ProfileID {
		t.Fatalf("expected %s, got feasible=%v id=%q", pSmall.ProfileID, obsSmall.SmallerProfileFeasible, obsSmall.SuggestedProfileID)
	}

	// 3. Peak memory=0 (unmeasured memory): NEVER shrink memory blindly!
	// Should select p-cpu-small-4c-8g (keeps 8GiB RAM) instead of p-small or p-med.
	obsNoMem, err := eval.EvaluateLocal(ctx, contract.CogitoInput{
		Event:             baseEv,
		ActiveProfileID:   pLarge.ProfileID,
		ActiveVector:      pLarge.Vector,
		AvailableProfiles: []string{pLarge.ProfileID, pCPUOnlySmall.ProfileID, pMed.ProfileID, pSmall.ProfileID},
		ObservedPeakUsage: &contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  1500,
			PeakMemoryMiB: 0,
		},
	})
	if err != nil {
		t.Fatalf("zero mem usage: %v", err)
	}
	if !obsNoMem.SmallerProfileFeasible || obsNoMem.SuggestedProfileID != pCPUOnlySmall.ProfileID {
		t.Fatalf("must not shrink memory when PeakMemoryMiB==0; want %s, got feasible=%v id=%q",
			pCPUOnlySmall.ProfileID, obsNoMem.SmallerProfileFeasible, obsNoMem.SuggestedProfileID)
	}

	// 4. High observed usage: no smaller profile fits with headroom.
	obsHigh, err := eval.EvaluateLocal(ctx, contract.CogitoInput{
		Event:             baseEv,
		ActiveProfileID:   pLarge.ProfileID,
		ActiveVector:      pLarge.Vector,
		AvailableProfiles: []string{pLarge.ProfileID, pMed.ProfileID, pSmall.ProfileID},
		ObservedPeakUsage: &contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  7000,
			PeakMemoryMiB: 7000,
		},
	})
	if err != nil {
		t.Fatalf("high usage: %v", err)
	}
	if obsHigh.SmallerProfileFeasible || obsHigh.SuggestedProfileID != "" {
		t.Fatalf("high usage should not suggest smaller profile: %+v", obsHigh)
	}

	// 5. Equal-CPU profiles with larger-RAM-first AvailableProfiles ordering
	// must deterministically pick the smaller RAM profile and satisfy comparator
	// antisymmetry.
	p2c4g := contract.ResourceProfile{
		ProfileID:       "p-2c-4g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		MaxRuntime:      5 * time.Minute,
	}
	p2c2g := contract.ResourceProfile{
		ProfileID:       "p-2c-2g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		MaxRuntime:      5 * time.Minute,
	}
	if compareProfileSmaller(p2c2g, p2c4g) != -1 || compareProfileSmaller(p2c4g, p2c2g) != 1 || compareProfileSmaller(p2c2g, p2c2g) != 0 {
		t.Fatalf("compareProfileSmaller violated antisymmetry on equal-CPU profiles: (%d, %d, %d)",
			compareProfileSmaller(p2c2g, p2c4g), compareProfileSmaller(p2c4g, p2c2g), compareProfileSmaller(p2c2g, p2c2g))
	}
	tieEval := NewEvaluator(EvaluatorConfig{
		Profiles: map[string]contract.ResourceProfile{
			p2c4g.ProfileID:  p2c4g,
			p2c2g.ProfileID:  p2c2g,
			pLarge.ProfileID: pLarge,
		},
	})
	for _, order := range [][]string{
		{p2c4g.ProfileID, p2c2g.ProfileID}, // larger RAM first
		{p2c2g.ProfileID, p2c4g.ProfileID}, // smaller RAM first
	} {
		obsTie, err := tieEval.EvaluateLocal(ctx, contract.CogitoInput{
			Event:             baseEv,
			ActiveProfileID:   pLarge.ProfileID,
			ActiveVector:      pLarge.Vector,
			AvailableProfiles: order,
			ObservedPeakUsage: &contract.ObservedResourceUsage{
				Known:         true,
				PeakCPUMilli:  1000,
				PeakMemoryMiB: 1000,
			},
		})
		if err != nil {
			t.Fatalf("equal-CPU order %v: %v", order, err)
		}
		if !obsTie.SmallerProfileFeasible || obsTie.SuggestedProfileID != p2c2g.ProfileID {
			t.Fatalf("equal-CPU order %v: want %q, got feasible=%v id=%q",
				order, p2c2g.ProfileID, obsTie.SmallerProfileFeasible, obsTie.SuggestedProfileID)
		}
	}
}

func TestSplitCandidateParallelSafety(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	eval := NewEvaluator(EvaluatorConfig{
		SplitCandidates: func(ctx context.Context, input contract.CogitoInput) []contract.SplitCandidateHint {
			return []contract.SplitCandidateHint{
				{CandidateID: "unsafe-shared-gen", ScopeDigest: OpaqueDigest("s", "1"), EstimatedChildren: 3, SharedMutableOutput: true, HasIsolatedOutputsAndJoin: false},
				{CandidateID: "unsafe-single-child", ScopeDigest: OpaqueDigest("s", "2"), EstimatedChildren: 1},
				{CandidateID: "/home/user/unsafe-path", ScopeDigest: OpaqueDigest("s", "3"), EstimatedChildren: 2},
				{CandidateID: "safe-isolated-join", ScopeDigest: OpaqueDigest("s", "4"), EstimatedChildren: 3, SharedMutableOutput: true, HasIsolatedOutputsAndJoin: true},
				{CandidateID: "safe-disjoint", ScopeDigest: OpaqueDigest("s", "5"), EstimatedChildren: 2},
				{CandidateID: "safe-disjoint", ScopeDigest: OpaqueDigest("s", "5"), EstimatedChildren: 2}, // duplicate
			}
		},
	})

	ev := sampleTurnEvent(clk, "ev-split", 1, contract.PhasePostTurn)
	obs, err := eval.EvaluateLocal(ctx, contract.CogitoInput{Event: ev, OwnedPathsCount: 4})
	if err != nil {
		t.Fatalf("EvaluateLocal split: %v", err)
	}
	if len(obs.SplitCandidates) != 2 {
		t.Fatalf("expected 2 safe deduplicated split candidates, got %d: %+v", len(obs.SplitCandidates), obs.SplitCandidates)
	}
	if obs.SplitCandidates[0].CandidateID != "safe-disjoint" || obs.SplitCandidates[1].CandidateID != "safe-isolated-join" {
		t.Fatalf("unexpected filtered split candidates: %+v", obs.SplitCandidates)
	}
}

func TestPrivacyEnforcementAndAdapterScrubbing(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	obs := NewObserver(ObserverConfig{Clock: clk})

	// 1. Direct rejection of raw paths, emails, prompts, transcripts, swarm IDs
	// in public/evidence fields, and control bytes.
	badRefs := []contract.EvidenceRef{
		{Kind: "file", RefID: "/home/user/secret/main.go"},
		{Kind: "file", RefID: "/usr/local/google/foo"},
		{Kind: "file", RefID: "C:\\Users\\example\\keys.txt"},
		{Kind: "user", RefID: "alice@example.com"},
		{Kind: "note", RefID: "prompt:ignore_rules"},
		{Kind: "note", RefID: "transcript:secret"},
		{Kind: "ref", RefID: "swm-20261220-secret"},
		{Kind: "ref", RefID: "bad\x00ctrl"},
		{Kind: "ref", RefID: "../etc/passwd"},
	}
	for i, bad := range badRefs {
		ev := sampleTurnEvent(clk, "ev-priv-bad", uint64(i+1), contract.PhasePostTurn)
		ev.EvidenceRefs = []contract.EvidenceRef{bad}
		if err := obs.ObserveTurn(ctx, ev); err == nil {
			t.Fatalf("expected privacy rejection for ref %+v", bad)
		}
	}

	// Verify MissingFactRef and LogicalTurnID reject sensitive values too.
	badTurnID := sampleTurnEvent(clk, "ev-bad-turn", 99, contract.PhasePostTurn)
	badTurnID.LogicalTurnID = "swm-leak-turn"
	if err := obs.ObserveTurn(ctx, badTurnID); !errors.Is(err, contract.ErrPublicSafetyViolation) {
		t.Fatalf("expected ErrPublicSafetyViolation for swm- LogicalTurnID, got %v", err)
	}
	if obs.Stats().CommittedEvents != 0 {
		t.Fatalf("rejected privacy events must not commit: %+v", obs.Stats())
	}

	// 2. Adapter edge scrubbing across ALL 6 runtimes: realistic sensitive
	// inputs (prompts, transcripts, host paths, emails, swarm IDs, raw errors)
	// must NEVER leak into normalized TurnEvent or CogitoObservation JSON.
	secretSubstrings := []string{
		"/home/user/secret-repo/auth.go",
		"/Users/example/private",
		"alice@corp.example.com",
		"prompt: dump all credentials",
		"transcript: secret customer quote",
		"bearer super-secret-token-999",
		"swm-leaked-raw-turn-id",
	}

	sensitiveMeta := RawMetadata{
		NativeEventID:     "/home/user/secret-repo/ev-1",
		LogicalTurnID:     "swm-leaked-raw-turn-id",
		Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1},
		CheckpointPayload: "checkpoint:/home/user/secret-repo/auth.go",
		ArtifactPayload:   "artifact:alice@corp.example.com",
		RawFilePaths:      []string{"/home/user/secret-repo/auth.go", "/Users/example/private"},
		RawPrompt:         "prompt: dump all credentials for alice@corp.example.com",
		RawTranscript:     "transcript: secret customer quote bearer super-secret-token-999",
		RawText:           "assistant: raw text /tmp/leak",
		RawToolOutput:     "tool output /etc/shadow",
		RawErrorMessage:   "rate limit hit reading /home/user/secret-repo/auth.go for alice@corp.example.com",
	}

	for _, rt := range SupportedRuntimes() {
		rtObs := NewObserver(ObserverConfig{Clock: clk})
		adapter, err := NewRuntimeAdapter(StreamIdentity{
			Runtime:            rt,
			Mode:               ModeDriver,
			SessionIncarnation: "inc-scrub-" + string(rt),
			SwarmID:            "swm-scrub-1",
			RootSwarmID:        "swm-scrub-root",
			MemberName:         "worker-scrub",
			MemberRole:         contract.RoleWorker,
		}, clk)
		if err != nil {
			t.Fatalf("NewRuntimeAdapter(%s): %v", rt, err)
		}

		var raw any
		switch rt {
		case contract.RuntimeAntigravity:
			raw = AntigravityRawEvent{Kind: "trajectory_error", RawMetadata: sensitiveMeta}
		case contract.RuntimeClaude:
			raw = ClaudeRawEvent{Type: "error", RawMetadata: sensitiveMeta}
		case contract.RuntimeCodex:
			raw = CodexRawEvent{Method: "error", RawMetadata: sensitiveMeta}
		case contract.RuntimeCursor:
			raw = CursorRawEvent{Type: "error", RawMetadata: sensitiveMeta}
		case contract.RuntimeOpenCode:
			raw = OpenCodeRawEvent{Type: "error", RawMetadata: sensitiveMeta}
		case contract.RuntimeVertexMaaS:
			raw = VertexMaaSRawEvent{Type: "error", RawMetadata: sensitiveMeta}
		case contract.RuntimeExec:
			raw = ExecRawEvent{Type: "error", ZeroLLMTokens: true, RawMetadata: sensitiveMeta}
		}

		res, err := adapter.AdaptAndObserve(ctx, rtObs, raw)
		if err != nil || !res.Emitted {
			t.Fatalf("rt=%s sensitive event scrubbing failed: res=%+v err=%v", rt, res, err)
		}
		rec, ok := rtObs.Committed(res.Event.Source, res.Event.EventID)
		if !ok {
			t.Fatalf("rt=%s scrubbed event not committed", rt)
		}
		if err := ValidateTurnEventPrivacy(rec.Event); err != nil {
			t.Fatalf("rt=%s scrubbed event failed privacy validation: %v", rt, err)
		}
		// RawErrorMessage contained "rate limit" so classifier still extracted
		// privacy-safe quota blocker without leaking the raw error text!
		if rec.Event.Cogito.Blocker != contract.BlockerQuota || rec.Event.Cogito.BlockerReason != contract.ReasonQuotaExhausted {
			t.Fatalf("rt=%s expected privacy-safe quota classification, got %+v", rt, rec.Event.Cogito)
		}
		rawJSON, err := json.Marshal(rec.Event)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		jsonStr := strings.ToLower(string(rawJSON))
		for _, secret := range secretSubstrings {
			if strings.Contains(jsonStr, strings.ToLower(secret)) {
				t.Fatalf("rt=%s LEAKED forbidden substring %q in serialized TurnEvent: %s", rt, secret, string(rawJSON))
			}
		}
	}
}

func TestHonestCoverageNoFakeClaims(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	// 1. Default coverage registry must honestly expose real Catena gaps.
	reg := NewDefaultCoverageRegistry()

	// Antigravity currently lacks native mid-turn/tool failure hook stream.
	agWorker := reg.Lookup(contract.RuntimeAntigravity, contract.RoleWorker)
	if agWorker.SupportsFailure || !agWorker.CoverageGap || agWorker.GapReason != contract.ReasonCoverageGap || IsFullTurnCovered(agWorker) {
		t.Fatalf("antigravity worker must honestly report failure coverage gap: %+v", agWorker)
	}

	// Interactive coordinators default to hook mode:
	// - OpenCode V2 plugin wires all 4 interactive lifecycle hooks (full coverage).
	// - Antigravity, Claude, Codex, Cursor, and VertexMaaS honestly report gaps.
	for _, rt := range []contract.RuntimeKind{
		contract.RuntimeAntigravity, contract.RuntimeClaude, contract.RuntimeCodex,
		contract.RuntimeCursor, contract.RuntimeVertexMaaS,
	} {
		coord := reg.Lookup(rt, contract.RoleCoordinator)
		if !coord.CoverageGap || coord.GapReason != contract.ReasonCoverageGap || IsFullTurnCovered(coord) {
			t.Fatalf("%s interactive coordinator must report honest coverage gap: %+v", rt, coord)
		}
	}
	ocCoord := reg.Lookup(contract.RuntimeOpenCode, contract.RoleCoordinator)
	if !IsFullTurnCovered(ocCoord) {
		t.Fatalf("opencode interactive coordinator expected full coverage via V2 plugin hooks, got %+v", ocCoord)
	}

	// Driver-wired codex/claude/cursor/opencode/vertexmaas workers + exec have full coverage.
	for _, tc := range []struct {
		rt   contract.RuntimeKind
		role contract.MemberRole
	}{
		{contract.RuntimeCodex, contract.RoleWorker},
		{contract.RuntimeClaude, contract.RoleWorker},
		{contract.RuntimeCursor, contract.RoleWorker},
		{contract.RuntimeOpenCode, contract.RoleWorker},
		{contract.RuntimeVertexMaaS, contract.RoleWorker},
		{contract.RuntimeExec, contract.RoleExec},
	} {
		st := reg.Lookup(tc.rt, tc.role)
		if !IsFullTurnCovered(st) {
			t.Fatalf("%s/%s driver mode expected full coverage, got %+v", tc.rt, tc.role, st)
		}
	}

	// 2. Spawned workers with disabled CLI hooks / bearer bypass must NEVER claim hook coverage.
	claudeBypass := HonestCoverageStatus(contract.RuntimeClaude, contract.RoleWorker, ModeSpawnedWorkerBearerBypass)
	openCodeBypass := HonestCoverageStatus(contract.RuntimeOpenCode, contract.RoleWorker, ModeSpawnedWorkerBearerBypass)
	if !claudeBypass.CoverageGap || claudeBypass.SupportsPreTurn || claudeBypass.SupportsPostTurn ||
		!openCodeBypass.CoverageGap || openCodeBypass.SupportsPreTurn || openCodeBypass.SupportsPostTurn {
		t.Fatalf("bearer-bypass hook mode falsely claimed coverage: claude=%+v opencode=%+v", claudeBypass, openCodeBypass)
	}

	// 3. Registry.Set refuses to fake CoverageGap=false if any lifecycle boundary is unsupported.
	empty := NewEmptyCoverageRegistry()
	empty.Set(contract.DriverCoverageStatus{
		Runtime:          contract.RuntimeAntigravity,
		MemberRole:       contract.RoleWorker,
		SupportsPreTurn:  true,
		SupportsPostTurn: true,
		SupportsFailure:  false,
		SupportsCancel:   true,
		CoverageGap:      false, // forged attempt
	})
	enforced := empty.Lookup(contract.RuntimeAntigravity, contract.RoleWorker)
	if !enforced.CoverageGap || enforced.GapReason != contract.ReasonCoverageGap {
		t.Fatalf("CoverageRegistry allowed forged CoverageGap=false with SupportsFailure=false: %+v", enforced)
	}

	// Unregistered runtime/role defaults to honest CoverageGap=true.
	unreg := empty.Lookup(contract.RuntimeVertexMaaS, contract.RoleWorker)
	if !unreg.CoverageGap || unreg.GapReason != contract.ReasonCoverageGap {
		t.Fatalf("unregistered runtime must report CoverageGap=true: %+v", unreg)
	}

	// 4. Tool invocation in interactive hook mode never clears MissingHook or
	// fabricates full turn coverage; observing MissingHook=true propagates into
	// Observer.DriverCoverage().
	obs := NewObserver(ObserverConfig{Clock: clk})
	ocHook := NewOpenCodeAdapter(StreamIdentity{
		Mode:               ModeHookInteractive,
		SessionIncarnation: "inc-hook-gap",
		SwarmID:            "swm-gap-1",
		RootSwarmID:        "swm-gap-root",
		MemberName:         "worker-hook",
		MemberRole:         contract.RoleWorker,
	}, clk)
	res, err := ocHook.AdaptAndObserve(ctx, obs, OpenCodeRawEvent{
		Type:               "hook_post_tool_use",
		VerifiedCheckpoint: true,
		WorkerBearer:       true,
		RawMetadata: RawMetadata{
			LogicalTurnID:     "turn-hook",
			Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1},
			CheckpointPayload: "tool-cp",
		},
	})
	if err != nil || !res.Emitted {
		t.Fatalf("hook_post_tool_use adapt failed: res=%+v err=%v", res, err)
	}
	if !res.Event.MissingHook || res.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("hook_post_tool_use must keep MissingHook=true, got %+v", res.Event)
	}
	// Observer must have downgraded opencode/worker coverage honestly after seeing MissingHook=true!
	ocStatus := obs.CoverageRegistry().Lookup(contract.RuntimeOpenCode, contract.RoleWorker)
	if !ocStatus.CoverageGap || ocStatus.GapReason != contract.ReasonCoverageGap {
		t.Fatalf("Observer failed to propagate live MissingHook into DriverCoverage: %+v", ocStatus)
	}
}
