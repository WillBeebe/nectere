package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func gunzipBytes(t testing.TB, data []byte) []byte {
	t.Helper()
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer gr.Close()
	out, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("gzip read: %v", err)
	}
	return out
}

func makeRichSyntheticSnapshot() *swarm.SwarmSnapshot {
	now := time.Date(2026, 12, 15, 17, 0, 0, 123456789, time.UTC)
	longASCII := strings.Repeat("a", 220)
	longSummary := "summary-" + strings.Repeat("s", 300)
	longAC := "criteria-" + strings.Repeat("c", 260)
	exact160 := strings.Repeat("x", 160)

	subs8 := []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"}
	subs9 := []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9"}

	attn := make([]swarm.AttentionEvent, 45)
	for i := range attn {
		attn[i] = swarm.AttentionEvent{
			ID:             fmt.Sprintf("att-%03d", i),
			Timestamp:      now.Add(time.Duration(i) * time.Second),
			MemberName:     "w1",
			ConversationID: "conv-w1",
			Kind:           "info",
			Summary:        fmt.Sprintf("event %d", i),
		}
	}

	return &swarm.SwarmSnapshot{
		SwarmID:           "swm-synth-1",
		Title:             "Synthetic",
		GoalPurpose:       "Verify compact UI projection",
		Status:            swarm.SwarmStatusActive,
		PermissionPolicy:  "yolo",
		CoordinatorConvID: "conv-coord",
		NexumGoalID:       "goal-1",
		NexumPlanHead:     "head-1",
		BoardSeq:          42,
		Height:            7,
		CreatedAt:         now,
		UpdatedAt:         now,
		Members: map[string]*swarm.MemberRecord{
			"w-heavy": {
				Name:           "w-heavy",
				Role:           swarm.RoleWorker,
				Agent:          "nexum-worker",
				ConversationID: "conv-w1",
				PublicID:       "pub-w1",
				ModelLabel:     "Gemini Pro Next",
				State:          swarm.MemberStateWorking,
				WakeMode:       "mentions",
				WorkspaceMode:  "inherit",
				Brief:          strings.Repeat("brief text ", 200),
				Subscriptions:  subs9,
				CreatedAt:      now,
				LastActiveAt:   now,
			},
			"w-light": {
				Name:           "w-light",
				Role:           swarm.RoleWorker,
				ConversationID: "conv-w2",
				PublicID:       "pub-w2",
				State:          swarm.MemberStateWaiting,
				WakeMode:       "mentions",
				WorkspaceMode:  "inherit",
				Brief:          "",
				Subscriptions:  subs8,
				CreatedAt:      now,
				LastActiveAt:   now,
			},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"t-heavy": {
				Name:               "t-heavy",
				Purpose:            longASCII,
				AcceptanceCriteria: longAC,
				Scope:                 "swarm/t-heavy",
				Status:                swarm.TaskStatusAccepted,
				Assignee:              "w-heavy",
				TaskID:                "tid-1",
				Outputs:               []string{"output"},
				FailureOutputs:        []string{"partial"},
				RequiredWitnesses:     []string{"v1", "v2"},
				DissentPolicy:         "block_fast",
				PendingDeps:           []swarm.PendingTaskDep{{Input: "in", TaskName: "t-clean", Slot: "output"}},
				OwnedPaths:            []string{"a.go", "b.go", "c.go", "d.go", "e.go"},
				ReadPaths:             []string{"r1.go", "r2.go"},
				ContextRefs:           []swarm.ContextRef{{TaskName: "t-clean", Slot: "output"}},
				ResolutionReason:      "all checks passed",
				HoldReason:            "waiting for review",
				PriorSplitCalibration: "prior split note",
				SuccessorSpecs:        []string{"spec-1"},
				MissingObligations:    []string{"ob-1"},
				LifecycleReceipt:      &swarm.TaskLifecycleReceipt{Version: 1, SwarmID: "swm-synth-1", TaskName: "t-heavy", FromStatus: "active", ToStatus: "accepted", Actor: "coordinator"},
				Lease:                 &nex.TaskLease{GoalID: "goal-1", TaskID: "tid-1", Generation: 1},
				Result:             &nex.TaskResult{Outcome: nex.TaskAccepted},
				ReportAttestation:  &nex.ExecutionAttestation{ProviderFamily: "test"},
				ReportHash:         "rhash-1",
				ReportSummary:      longSummary,
				Artifacts:          map[string]nex.ArtifactRef{"output": {Digest: "sha256:abc", Size: 12}},
				PhaseDurationsMs:   map[string]int64{"claimed": 500, "reported": 250},
				Reviews: []swarm.ReviewRecord{
					{
						Witness:             "v1",
						WitnessID:           "wid-1",
						Assessment:          strings.Repeat("detailed review ", 100),
						AssessmentHash:      "ahash-1",
						ChallengeAssessment: "challenge notes",
						Attestation:         &nex.ExecutionAttestation{ProviderFamily: "rev"},
						ReviewSeverity:      nex.ReviewSeverity("info"),
						ModelFamily:         "gemini",
						ChallengeDigest:     "cdig-1",
						ReceiptHash:         "rech-1",
						Timestamp:           now,
						ReviewScore:         0.95,
						ProtocolVersion:     3,
						Dissent:             false,
					},
					{
						Witness:        "v2",
						WitnessID:      "wid-2",
						Assessment:     "",
						AssessmentHash: "ahash-2",
						Attestation:    &nex.ExecutionAttestation{ProviderFamily: "rev2"},
						ReceiptHash:    "rech-2",
						Timestamp:      now,
					},
				},
				Generation: 1,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
			"t-clean": {
				Name:               "t-clean",
				Purpose:            exact160,
				AcceptanceCriteria: exact160,
				Status:             swarm.TaskStatusUnclaimed,
				Outputs:            []string{"output"},
				FailureOutputs:     []string{},
				DissentPolicy:      "block",
				ReportSummary:      exact160,
				OwnedPaths:         []string{"p1.go", "p2.go"},
				Generation:         1,
				CreatedAt:          now,
				UpdatedAt:          now,
			},
			"t-attest-only": {
				Name:               "t-attest-only",
				Purpose:            "short",
				AcceptanceCriteria: "short",
				Scope:              "swarm/t-attest-only",
				Status:             swarm.TaskStatusReported,
				Outputs:            []string{"output"},
				FailureOutputs:     []string{},
				DissentPolicy:      "block",
				Reviews: []swarm.ReviewRecord{
					{
						Witness:        "v1",
						WitnessID:      "wid-1",
						Assessment:     "",
						AssessmentHash: "ahash-3",
						Attestation:    &nex.ExecutionAttestation{ProviderFamily: "rev3"},
						ReceiptHash:    "rech-3",
						Timestamp:      now,
					},
				},
				Generation: 1,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
		},
		Accords: map[string]*swarm.AccordRecord{
			"gate-1": {
				GateID:   "gate-1",
				AccordID: "acc-1",
				Purpose:  "Choose architecture",
				Privacy:  nex.BallotPrivacyPublic,
				Phase:    nex.AccordPhaseDecided,
				Voters:   []string{"w-heavy", "w-light"},
				Ballots: []swarm.AccordBallotRecord{
					{Voter: "w-heavy", OptionID: "opt-a", Rationale: "detailed rationale", ReceiptHash: "br1", Timestamp: now},
				},
				Vetoes: []swarm.AccordVetoRecord{
					{Voter: "w-light", OptionID: "opt-b", Reason: "veto reason", ReceiptHash: "vr1", Timestamp: now},
				},
				ReleasedRationales: []swarm.ReleasedRationale{
					{Author: "w-heavy", Text: "released text", Verified: true},
				},
				Outcome:        &swarm.AccordOutcome{WinningOptionID: "opt-a"},
				GateResolution: &nex.GateResolution{WinningOptionID: "opt-a", OutcomeHash: "ohash-1"},
				SuccessorSpecs: []nex.ProtocolSpecV3{{}},
				GuardStatuses:  []nex.OptionGuardStatus{{}},
				ActuatedResults: []swarm.AccordActuationResult{
					{GateID: "gate-1", WinningOptionID: "opt-a", Actuated: true},
				},
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
		AccordOrder:      []string{"gate-1"},
		SeededBlackboard: []swarm.BlackboardEntry{{ID: "bb-seed-1", SwarmID: "swm-parent", Kind: swarm.BlackboardKindContract, Title: "Seeded"}},
		ConstitutionalL0: "L0 policy text",
		SteeringDirectives: []swarm.PersistedSteerDirective{
			{Content: "steer directive", Author: "operator", CreatedAt: now},
		},
		Attention: attn,
	}
}

func TestSwarmSnapshotCache_UIProjectionAndNonMutation(t *testing.T) {
	t.Parallel()
	snap := makeRichSyntheticSnapshot()
	beforeJSON, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal before: %v", err)
	}

	proj := projectSwarmForUI(snap)
	projJSON, err := json.Marshal(proj)
	if err != nil {
		t.Fatalf("marshal projected: %v", err)
	}
	afterJSON, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal after: %v", err)
	}
	if !bytes.Equal(beforeJSON, afterJSON) {
		t.Fatal("projectSwarmForUI mutated the input SwarmSnapshot")
	}
	if projectSwarmForUI(nil) != nil {
		t.Fatal("expected nil projection for nil snapshot")
	}

	var got map[string]any
	if err := json.Unmarshal(projJSON, &got); err != nil {
		t.Fatalf("unmarshal projected: %v", err)
	}

	// Members.
	members := got["members"].(map[string]any)
	wHeavy := members["w-heavy"].(map[string]any)
	if _, has := wHeavy["brief"]; has {
		t.Fatal("w-heavy brief must be omitted")
	}
	if wHeavy["brief_omitted"] != true {
		t.Fatalf("w-heavy brief_omitted = %v, want true", wHeavy["brief_omitted"])
	}
	if _, has := wHeavy["subscriptions"]; has {
		t.Fatal("w-heavy subscriptions (>8) must be omitted")
	}
	if wHeavy["subscriptions_omitted"] != true {
		t.Fatalf("w-heavy subscriptions_omitted = %v, want true", wHeavy["subscriptions_omitted"])
	}
	if wHeavy["model_label"] != "Gemini Pro Next" || wHeavy["public_id"] != "pub-w1" {
		t.Fatalf("w-heavy display fields dropped: %v", wHeavy)
	}

	wLight := members["w-light"].(map[string]any)
	if _, has := wLight["brief"]; has {
		t.Fatal("w-light empty brief should be omitted")
	}
	if _, has := wLight["brief_omitted"]; has {
		t.Fatalf("w-light brief_omitted should not be set when brief is empty: %v", wLight["brief_omitted"])
	}
	if subs, ok := wLight["subscriptions"].([]any); !ok || len(subs) != 8 {
		t.Fatalf("w-light subscriptions (==8) must be preserved, got %v", wLight["subscriptions"])
	}
	if _, has := wLight["subscriptions_omitted"]; has {
		t.Fatalf("w-light subscriptions_omitted should not be set for 8 subs")
	}

	// Top-level omissions.
	for _, forbidden := range []string{"seeded_blackboard", "constitutional_l0", "steering_directives"} {
		if _, has := got[forbidden]; has {
			t.Fatalf("uiSwarmSnapshot must omit %q", forbidden)
		}
	}
	for _, flag := range []string{"seeded_blackboard_omitted", "constitutional_l0_omitted", "steering_directives_omitted"} {
		if got[flag] != true {
			t.Fatalf("uiSwarmSnapshot %s = %v, want true", flag, got[flag])
		}
	}

	// Tasks.
	tasks := got["tasks"].(map[string]any)
	tHeavy := tasks["t-heavy"].(map[string]any)
	for _, forbidden := range []string{
		"lease", "result", "report_attestation", "artifacts", "phase_durations_ms",
		"lifecycle_receipt", "scope", "context_refs", "read_paths", "resolution_reason",
		"hold_reason", "prior_split_calibration", "successor_specs", "missing_obligations", "owned_paths",
	} {
		if _, has := tHeavy[forbidden]; has {
			t.Fatalf("t-heavy must omit %q", forbidden)
		}
	}
	if tHeavy["owned_paths_count"] != float64(5) {
		t.Fatalf("t-heavy owned_paths_count = %v, want 5", tHeavy["owned_paths_count"])
	}
	for _, field := range []string{"report_summary", "purpose", "acceptance_criteria"} {
		val, _ := tHeavy[field].(string)
		if rc := utf8.RuneCountInString(val); rc != maxUITaskTextRunes {
			t.Fatalf("t-heavy.%s rune count = %d, want %d", field, rc, maxUITaskTextRunes)
		}
	}
	if tHeavy["detail_omitted"] != true {
		t.Fatalf("t-heavy detail_omitted = %v, want true", tHeavy["detail_omitted"])
	}
	if deps, ok := tHeavy["pending_deps"].([]any); !ok || len(deps) != 1 {
		t.Fatalf("t-heavy pending_deps must be preserved for graph edges, got %v", tHeavy["pending_deps"])
	}

	revs := tHeavy["reviews"].([]any)
	if len(revs) != 2 {
		t.Fatalf("t-heavy reviews len = %d, want 2", len(revs))
	}
	r0 := revs[0].(map[string]any)
	for _, forbidden := range []string{"assessment", "challenge_assessment", "attestation"} {
		if _, has := r0[forbidden]; has {
			t.Fatalf("review[0] must omit %q", forbidden)
		}
	}
	if r0["assessment_omitted"] != true {
		t.Fatalf("review[0] assessment_omitted = %v, want true", r0["assessment_omitted"])
	}
	if r0["witness"] != "v1" || r0["witness_id"] != "wid-1" || r0["assessment_hash"] != "ahash-1" ||
		r0["receipt_hash"] != "rech-1" || r0["model_family"] != "gemini" || r0["challenge_digest"] != "cdig-1" ||
		r0["review_severity"] != "info" || r0["review_score"] != 0.95 || r0["protocol_version"] != float64(3) ||
		r0["dissent"] != false {
		t.Fatalf("review[0] summary fields mismatch: %v", r0)
	}
	r1 := revs[1].(map[string]any)
	if _, has := r1["assessment"]; has {
		t.Fatal("review[1] assessment key must be omitted even when empty")
	}
	if _, has := r1["assessment_omitted"]; has {
		t.Fatal("review[1] assessment_omitted should not be set when assessment and challenge_assessment are empty")
	}

	tClean := tasks["t-clean"].(map[string]any)
	if _, has := tClean["detail_omitted"]; has {
		t.Fatalf("t-clean must not set detail_omitted: %v", tClean)
	}
	if op, ok := tClean["owned_paths"].([]any); !ok || len(op) != 2 {
		t.Fatalf("t-clean owned_paths (<=4) must be preserved, got %v", tClean["owned_paths"])
	}

	// Accords.
	accords := got["accords"].(map[string]any)
	g1 := accords["gate-1"].(map[string]any)
	for _, forbidden := range []string{"outcome", "gate_resolution", "released_rationales", "successor_specs", "guard_statuses", "actuated_results"} {
		if _, has := g1[forbidden]; has {
			t.Fatalf("gate-1 must omit %q", forbidden)
		}
	}
	if g1["detail_omitted"] != true || g1["winning_option_id"] != "opt-a" || g1["outcome_hash"] != "ohash-1" ||
		g1["ballot_count"] != float64(1) || g1["veto_count"] != float64(1) || g1["released_rationale_count"] != float64(1) {
		t.Fatalf("gate-1 summary metadata mismatch: %v", g1)
	}
	if b0 := g1["ballots"].([]any)[0].(map[string]any); b0["voter"] != "w-heavy" || b0["rationale"] != nil {
		t.Fatalf("gate-1 ballot[0] must omit rationale and keep voter: %v", b0)
	}
	if v0 := g1["vetoes"].([]any)[0].(map[string]any); v0["voter"] != "w-light" || v0["reason"] != nil {
		t.Fatalf("gate-1 veto[0] must omit reason and keep voter: %v", v0)
	}
	tAttOnly := tasks["t-attest-only"].(map[string]any)
	if tAttOnly["detail_omitted"] != true {
		t.Fatal("t-attest-only must set detail_omitted when review attestation is stripped")
	}

	// Attention cap: latest 30 of 45 (att-015..att-044).
	attn := got["attention"].([]any)
	if len(attn) != 30 {
		t.Fatalf("attention len = %d, want 30", len(attn))
	}
	if got["attention_total"] != float64(45) {
		t.Fatalf("attention_total = %v, want 45", got["attention_total"])
	}
	if attn[0].(map[string]any)["id"] != "att-015" || attn[29].(map[string]any)["id"] != "att-044" {
		t.Fatalf("attention must keep latest 30 entries, got first=%v last=%v", attn[0], attn[29])
	}

	// Attention <= 30 omits attention_total.
	snapSmallAttn := *snap
	snapSmallAttn.Attention = snap.Attention[:30]
	smallRaw, _ := json.Marshal(projectSwarmForUI(&snapSmallAttn))
	var smallGot map[string]any
	_ = json.Unmarshal(smallRaw, &smallGot)
	if _, has := smallGot["attention_total"]; has {
		t.Fatalf("attention_total must be omitted when len <= 30, got %v", smallGot["attention_total"])
	}
	if len(smallGot["attention"].([]any)) != 30 {
		t.Fatalf("attention len = %d, want 30", len(smallGot["attention"].([]any)))
	}
}

func TestSwarmSnapshotCache_UTF8SafeTruncation(t *testing.T) {
	t.Parallel()
	// 160 4-byte runes (640 bytes) must NOT be truncated.
	emoji160 := strings.Repeat("🚀", 160)
	if got, trunc := truncateUTF8Runes(emoji160, 160); trunc || got != emoji160 {
		t.Fatalf("emoji160 truncated=%v len=%d", trunc, len(got))
	}
	// 161 4-byte runes must truncate to exact 160 valid runes.
	emoji161 := emoji160 + "🎯"
	got, trunc := truncateUTF8Runes(emoji161, 160)
	if !trunc || !utf8.ValidString(got) || utf8.RuneCountInString(got) != 160 || got != emoji160 {
		t.Fatalf("emoji161 trunc=%v valid=%v runes=%d", trunc, utf8.ValidString(got), utf8.RuneCountInString(got))
	}
	// Mixed ASCII + 2-byte + 3-byte CJK + 4-byte emoji.
	mixed := strings.Repeat("aé中🚀", 50) // 200 runes
	gotMix, truncMix := truncateUTF8Runes(mixed, 160)
	if !truncMix || !utf8.ValidString(gotMix) || utf8.RuneCountInString(gotMix) != 160 {
		t.Fatalf("mixed trunc=%v valid=%v runes=%d", truncMix, utf8.ValidString(gotMix), utf8.RuneCountInString(gotMix))
	}
	if !strings.HasPrefix(mixed, gotMix) {
		t.Fatal("truncated string must be a prefix of original")
	}
	// Verify through projectSwarmForUI across report_summary, purpose, acceptance_criteria.
	snap := &swarm.SwarmSnapshot{
		SwarmID: "swm-utf8",
		Tasks: map[string]*swarm.TaskRecord{
			"t1": {Name: "t1", Purpose: emoji161, AcceptanceCriteria: mixed, ReportSummary: strings.Repeat("漢", 180)},
		},
	}
	proj := projectSwarmForUI(snap)
	pt := proj.Tasks["t1"]
	if !pt.DetailOmitted {
		t.Fatal("expected detail_omitted=true after UTF-8 truncation")
	}
	for name, val := range map[string]string{"purpose": pt.Purpose, "ac": pt.AcceptanceCriteria, "summary": pt.ReportSummary} {
		if !utf8.ValidString(val) || utf8.RuneCountInString(val) != 160 {
			t.Fatalf("%s invalid UTF-8 or rune count=%d", name, utf8.RuneCountInString(val))
		}
	}
}

func setupBackendPerfTestSwarm(t *testing.T) (*serverTestHarness, *execauth.Issuer, *swarm.SwarmSnapshot, string) {
	t.Helper()
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "tok-perf" })
	iss, err := execauth.NewIssuer("test-hmac-key-snapshot-cache-32b!")
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}
	h.Swarms.SetExecAuthIssuer(iss)

	const coordConv = "conv-perf-coord"
	initSnap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Perf Swarm",
		GoalPurpose:       "Test backend API perf endpoints",
		CoordinatorConvID: coordConv,
	})
	worker := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      initSnap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        strings.Repeat("long-worker-brief-", 120),
		StartParked:  true,
	})
	witness := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      initSnap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Brief:        "verifier brief",
		StartParked:  true,
	})
	if _, err := h.Swarms.SubscribeChannels(initSnap.SwarmID, worker.ConversationID, []string{
		"ch1", "ch2", "ch3", "ch4", "ch5", "ch6", "ch7", "ch8", "ch9", "ch10",
	}); err != nil {
		t.Fatalf("SubscribeChannels: %v", err)
	}
	if _, err := h.Swarms.CreateTasksBatch(initSnap.SwarmID, coordConv, []swarm.CreateTaskRequest{
		{
			Name:               "t1",
			Purpose:            "purpose-" + strings.Repeat("p", 200),
			AcceptanceCriteria: "ac-" + strings.Repeat("a", 200),
			Witnesses:          []string{"v1"},
			Outputs:            []string{"output"},
		},
		{
			Name:               "t2",
			Purpose:            "short purpose",
			AcceptanceCriteria: "short ac",
			Outputs:            []string{"output"},
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: initSnap.SwarmID, CallerConvID: coordConv, TaskName: "t1", Assignee: "w1",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID: initSnap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t1",
		Content: "deliverable payload", Summary: "report-" + strings.Repeat("r", 240), Slot: "output",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: initSnap.SwarmID, CallerConvID: witness.ConversationID, TaskName: "t1",
		Assessment: "assessment-" + strings.Repeat("z", 240),
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	if _, err := h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: initSnap.SwarmID, CallerConvID: coordConv, TaskName: "t1", Outcome: "accept",
	}); err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}
	cur, ok := h.Swarms.GetSwarm(initSnap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	return h, iss, cur, coordConv
}

func TestSwarmSnapshotCache_BackwardCompatDetailEndpointsAndAuth(t *testing.T) {
	t.Parallel()
	h, iss, snap, _ := setupBackendPerfTestSwarm(t)
	roBefore, ok := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarmReadOnly failed")
	}
	roBeforeBrief := roBefore.Members["w1"].Brief
	roBeforeSubs := len(roBefore.Members["w1"].Subscriptions)
	roBeforeSummary := roBefore.Tasks["t1"].ReportSummary
	roBeforeAssessment := roBefore.Tasks["t1"].Reviews[0].Assessment

	// 1. Compact ?view=ui request first.
	recUI := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"?view=ui", nil)
	if recUI.Code != http.StatusOK {
		t.Fatalf("GET ?view=ui status=%d body=%s", recUI.Code, recUI.Body.String())
	}
	var uiEnv map[string]any
	if err := json.Unmarshal(recUI.Body.Bytes(), &uiEnv); err != nil {
		t.Fatalf("unmarshal ui: %v", err)
	}
	if uiEnv["view"] != "ui" {
		t.Fatalf("view = %v, want ui", uiEnv["view"])
	}
	for _, key := range []string{"swarm", "effective_stats", "outcome", "ready_tasks", "orphan_hints", "blackboard_count"} {
		if _, has := uiEnv[key]; !has {
			t.Fatalf("?view=ui missing envelope key %q", key)
		}
	}
	uiSwarm := uiEnv["swarm"].(map[string]any)
	uiW1 := uiSwarm["members"].(map[string]any)["w1"].(map[string]any)
	if _, has := uiW1["brief"]; has || uiW1["brief_omitted"] != true {
		t.Fatalf("?view=ui w1 brief not omitted cleanly: %v", uiW1)
	}
	if _, has := uiW1["subscriptions"]; has || uiW1["subscriptions_omitted"] != true {
		t.Fatalf("?view=ui w1 subscriptions not omitted cleanly: %v", uiW1)
	}
	if _, has := uiW1["pin_decision"]; has || uiW1["pin_decision_omitted"] != true {
		t.Fatalf("?view=ui w1 pin decision not omitted cleanly: %v", uiW1)
	}
	uiT1 := uiSwarm["tasks"].(map[string]any)["t1"].(map[string]any)
	if uiT1["detail_omitted"] != true {
		t.Fatalf("?view=ui t1 missing detail_omitted")
	}
	for _, forbidden := range []string{"lease", "result", "report_attestation", "artifacts", "phase_durations_ms"} {
		if _, has := uiT1[forbidden]; has {
			t.Fatalf("?view=ui t1 must omit %q", forbidden)
		}
	}
	if uiT1["reviews"].([]any)[0].(map[string]any)["assessment_omitted"] != true {
		t.Fatal("?view=ui t1 review[0] missing assessment_omitted")
	}
	if _, has := uiT1["reviews"].([]any)[0].(map[string]any)["assessment"]; has {
		t.Fatal("?view=ui t1 review[0] must omit assessment")
	}

	// Verify cached *swarm.SwarmSnapshot was NOT mutated in place.
	roAfter, _ := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	if roAfter.Members["w1"].Brief != roBeforeBrief ||
		len(roAfter.Members["w1"].Subscriptions) != roBeforeSubs ||
		roAfter.Tasks["t1"].ReportSummary != roBeforeSummary ||
		roAfter.Tasks["t1"].Reviews[0].Assessment != roBeforeAssessment ||
		roAfter.Tasks["t1"].Lease == nil ||
		roAfter.Tasks["t1"].Result == nil ||
		len(roAfter.Tasks["t1"].Artifacts) == 0 {
		t.Fatal("cached SwarmSnapshot was mutated by ?view=ui")
	}

	// 2. Full GET /api/swarms/{id} without ?view=ui stays 100% backward compatible.
	recFull := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID, nil)
	if recFull.Code != http.StatusOK {
		t.Fatalf("GET full status=%d", recFull.Code)
	}
	if recFull.Header().Get("ETag") == recUI.Header().Get("ETag") {
		t.Fatal("full and ?view=ui ETags must differ")
	}
	var fullEnv map[string]any
	if err := json.Unmarshal(recFull.Body.Bytes(), &fullEnv); err != nil {
		t.Fatalf("unmarshal full: %v", err)
	}
	if _, has := fullEnv["view"]; has {
		t.Fatalf("full response must not include view key: %v", fullEnv["view"])
	}
	if !reflect.DeepEqual(fullEnv["effective_stats"], uiEnv["effective_stats"]) {
		t.Fatal("effective_stats mismatch between full and ?view=ui")
	}
	if !reflect.DeepEqual(fullEnv["outcome"], uiEnv["outcome"]) {
		t.Fatal("outcome mismatch between full and ?view=ui")
	}
	fullSwarm := fullEnv["swarm"].(map[string]any)
	fullW1 := fullSwarm["members"].(map[string]any)["w1"].(map[string]any)
	if fullW1["brief"] != roBeforeBrief {
		t.Fatal("full response lost member.brief")
	}
	if len(fullW1["subscriptions"].([]any)) != roBeforeSubs {
		t.Fatal("full response lost member.subscriptions")
	}
	fullT1 := fullSwarm["tasks"].(map[string]any)["t1"].(map[string]any)
	if fullT1["report_summary"] != roBeforeSummary || fullT1["lease"] == nil || fullT1["result"] == nil || fullT1["artifacts"] == nil {
		t.Fatal("full response lost task detail fields")
	}
	if fullT1["reviews"].([]any)[0].(map[string]any)["assessment"] != roBeforeAssessment {
		t.Fatal("full response lost review assessment")
	}

	// 3. Detail endpoints: 200 and 404.
	recTask := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/tasks/t1", nil)
	if recTask.Code != http.StatusOK {
		t.Fatalf("GET task detail status=%d body=%s", recTask.Code, recTask.Body.String())
	}
	var taskResp struct {
		Task *swarm.TaskRecord `json:"task"`
	}
	if err := json.Unmarshal(recTask.Body.Bytes(), &taskResp); err != nil || taskResp.Task == nil {
		t.Fatalf("decode task detail: %v body=%s", err, recTask.Body.String())
	}
	if taskResp.Task.ReportSummary != roBeforeSummary || taskResp.Task.Lease == nil || taskResp.Task.Result == nil ||
		len(taskResp.Task.Artifacts) == 0 || taskResp.Task.Reviews[0].Assessment != roBeforeAssessment {
		t.Fatalf("task detail was unexpectedly stripped: %+v", taskResp.Task)
	}

	recMem := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/members/w1", nil)
	if recMem.Code != http.StatusOK {
		t.Fatalf("GET member detail status=%d body=%s", recMem.Code, recMem.Body.String())
	}
	var memResp struct {
		Member *swarm.MemberRecord `json:"member"`
	}
	if err := json.Unmarshal(recMem.Body.Bytes(), &memResp); err != nil || memResp.Member == nil {
		t.Fatalf("decode member detail: %v", err)
	}
	if memResp.Member.Brief != roBeforeBrief || len(memResp.Member.Subscriptions) != roBeforeSubs {
		t.Fatalf("member detail was unexpectedly stripped: %+v", memResp.Member)
	}
	if d := memResp.Member.PinDecision; d.SourceSHA256 == "" || d.Reason == "" || d != snap.Members["w1"].PinDecision {
		t.Fatalf("missing or changed pin decision in member detail: %+v", d)
	}
	for name, want := range map[string]string{"w1": "match", "coordinator": "unavailable"} {
		rec := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/members/"+name+"/pin-replay", nil)
		if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("GET %s pin replay status=%d headers=%v", name, rec.Code, rec.Header())
		}
		var result map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || len(result) != 2 ||
			result["public_id"] != snap.Members[name].PublicID || result["status"] != want {
			t.Fatalf("GET %s pin replay = %s, want %s (err=%v)", name, rec.Body, want, err)
		}
	}

	for _, missing := range []string{
		"/api/swarms/" + snap.SwarmID + "/tasks/nope",
		"/api/swarms/" + snap.SwarmID + "/members/nope",
		"/api/swarms/" + snap.SwarmID + "/members/nope/pin-replay",
		"/api/swarms/swm-missing/tasks/t1",
		"/api/swarms/swm-missing/members/w1",
		"/api/swarms/swm-missing/members/w1/pin-replay",
	} {
		if rec := h.doRec(http.MethodGet, missing, nil); rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s = %d, want 404", missing, rec.Code)
		}
	}

	// 4. Auth & exec_auth gating.
	other := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Other", GoalPurpose: "Isolation", CoordinatorConvID: "conv-other"})
	otherW := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: other.SwarmID, CallerConvID: "conv-other", Name: "ow1", Role: swarm.RoleWorker, Brief: "other worker", StartParked: true})
	_ = otherW
	otherSnap, _ := h.Swarms.GetSwarm(other.SwarmID)

	tokBound := map[string]string{execauth.HeaderExecToken: mintExecTokenForTestMember(t, iss, snap, "w1")}
	tokOther := map[string]string{execauth.HeaderExecToken: mintExecTokenForTestMember(t, iss, otherSnap, "ow1")}

	for _, p := range []string{
		"/api/swarms/" + snap.SwarmID + "/tasks/t1",
		"/api/swarms/" + snap.SwarmID + "/members/w1",
		"/api/swarms/" + snap.SwarmID + "/members/w1/pin-replay",
	} {
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodGet, p, nil, nil); code != http.StatusUnauthorized {
			t.Fatalf("unauth GET %s = %d, want 401", p, code)
		}
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodGet, p, nil, tokBound); code != http.StatusOK {
			t.Fatalf("bound exec GET %s = %d, want 200", p, code)
		}
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodGet, p, nil, tokOther); code != http.StatusForbidden {
			t.Fatalf("other-swarm exec GET %s = %d, want 403", p, code)
		}
	}
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodGet, "/api/swarms/"+snap.SwarmID+"/tasks/missing", nil, tokBound); code != http.StatusNotFound {
		t.Fatalf("bound exec missing task = %d, want 404", code)
	}
	// Invalid/mutating subpaths rejected by isExecAllowedHTTPRequest.
	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/tasks/t1", true},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/w1", true},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/w1/pin-replay", true},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members//pin-replay", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/../pin-replay", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/w1/kill/pin-replay", false},
		{http.MethodPost, "/api/swarms/" + snap.SwarmID + "/members/w1/pin-replay", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/tasks/", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/tasks/..", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/.", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/tasks/t1/skip", false},
		{http.MethodGet, "/api/swarms/" + snap.SwarmID + "/members/w1/kill", false},
		{http.MethodPost, "/api/swarms/" + snap.SwarmID + "/tasks/t1", false},
		{http.MethodPost, "/api/swarms/" + snap.SwarmID + "/members/w1", false},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if got := isExecAllowedHTTPRequest(req, snap.SwarmID); got != tc.want {
			t.Errorf("isExecAllowedHTTPRequest(%s %s) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}

	// Operator vs scoped exec token must not share cached ETag/payload.
	reqScoped := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"?view=ui", nil)
	reqScoped.Header.Set(execauth.HeaderExecToken, tokBound[execauth.HeaderExecToken])
	recScoped := httptest.NewRecorder()
	h.Handler.ServeHTTP(recScoped, reqScoped)
	if recScoped.Code != http.StatusOK {
		t.Fatalf("scoped GET ?view=ui = %d", recScoped.Code)
	}
	if recScoped.Header().Get("ETag") == recUI.Header().Get("ETag") {
		t.Fatal("operator and scoped exec token must have distinct ETags")
	}
}

func TestSwarmSnapshotCache_OperatorRoutingIsolation(t *testing.T) {
	h, s, iss := routingHTTPFixture(t, "suggest", "")
	base := "/api/swarms/" + s.SwarmID

	// Warm cache as operator (contains routing).
	opRec := h.doRec(http.MethodGet, base, nil)
	if opRec.Code != http.StatusOK || !strings.Contains(opRec.Body.String(), `"routing":`) {
		t.Fatalf("operator response missing routing: code=%d", opRec.Code)
	}
	// Scoped exec token must NOT hit operator cache entry.
	tok := mintExecTokenForTestMember(t, iss, s, "reader")
	code, raw := doReqWithHeaders(t, h.Handler, http.MethodGet, base, nil, map[string]string{execauth.HeaderExecToken: tok})
	if code != http.StatusOK || strings.Contains(string(raw), `"routing":`) {
		t.Fatalf("scoped member leaked cached operator routing: code=%d", code)
	}
	// Scoped exec token sending operator's ETag must NOT get 304.
	req304 := httptest.NewRequest(http.MethodGet, base, nil)
	req304.Header.Set(execauth.HeaderExecToken, tok)
	req304.Header.Set("If-None-Match", opRec.Header().Get("ETag"))
	rec304 := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusOK {
		t.Fatalf("scoped request with operator ETag got %d, want 200", rec304.Code)
	}
}

func TestSwarmSnapshotCache_ETag304AndGzip(t *testing.T) {
	t.Parallel()
	h, _, snap, coordConv := setupBackendPerfTestSwarm(t)
	doGet := func(target string, hdrs map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("X-Sidecar-Token", h.Token)
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		return rec
	}

	urlUI := "/api/swarms/" + snap.SwarmID + "?view=ui"
	plain := doGet(urlUI, nil)
	if plain.Code != http.StatusOK {
		t.Fatalf("plain status=%d", plain.Code)
	}
	etag := plain.Header().Get("ETag")
	if etag == "" || plain.Header().Get("Vary") != "Accept-Encoding" {
		t.Fatalf("missing ETag=%q or Vary=%q", etag, plain.Header().Get("Vary"))
	}
	if plain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("unexpected Content-Encoding on plain request: %q", plain.Header().Get("Content-Encoding"))
	}

	// Gzipped hit (payload >= 1024 bytes).
	gz := doGet(urlUI, map[string]string{"Accept-Encoding": "gzip, deflate"})
	if gz.Code != http.StatusOK || gz.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("gzip status=%d encoding=%q len=%d", gz.Code, gz.Header().Get("Content-Encoding"), plain.Body.Len())
	}
	if gz.Header().Get("ETag") != etag || gz.Header().Get("Vary") != "Accept-Encoding" {
		t.Fatalf("gzip headers mismatch: etag=%q vary=%q", gz.Header().Get("ETag"), gz.Header().Get("Vary"))
	}
	if got := gunzipBytes(t, gz.Body.Bytes()); !bytes.Equal(got, plain.Body.Bytes()) {
		t.Fatal("gunzipped ?view=ui body does not match plain body")
	}

	// 304 Not Modified on strong ETag, weak ETag, and wildcard (no Content-Encoding, empty body).
	for _, inm := range []string{etag, "W/" + etag, `"other", ` + etag, "*"} {
		r304 := doGet(urlUI, map[string]string{"If-None-Match": inm, "Accept-Encoding": "gzip"})
		if r304.Code != http.StatusNotModified {
			t.Fatalf("If-None-Match=%s got %d, want 304", inm, r304.Code)
		}
		if r304.Body.Len() != 0 {
			t.Fatalf("304 body not empty: %d bytes", r304.Body.Len())
		}
		if r304.Header().Get("Content-Encoding") != "" {
			t.Fatalf("304 must not set Content-Encoding, got %q", r304.Header().Get("Content-Encoding"))
		}
		if r304.Header().Get("ETag") != etag || r304.Header().Get("Vary") != "Accept-Encoding" {
			t.Fatalf("304 headers mismatch: etag=%q vary=%q", r304.Header().Get("ETag"), r304.Header().Get("Vary"))
		}
	}

	// Mutate blackboard (without changing board_seq) -> ETag must change and return 200.
	if _, err := h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Kind: "finding", Domain: "perf", Title: "Note", Body: "body",
	}); err != nil {
		t.Fatalf("PutBlackboardEntry: %v", err)
	}
	afterBB := doGet(urlUI, map[string]string{"If-None-Match": etag})
	if afterBB.Code != http.StatusOK || afterBB.Header().Get("ETag") == etag {
		t.Fatalf("after blackboard put: status=%d etag=%q (old=%q)", afterBB.Code, afterBB.Header().Get("ETag"), etag)
	}
	if !bytes.Contains(afterBB.Body.Bytes(), []byte(`"blackboard_count":1`)) {
		t.Fatalf("expected blackboard_count:1 in updated body")
	}

	// GET /api/swarms (list): create a few swarms so payload >= 1024 bytes, verify ETag + 304 + gzip.
	for i := 0; i < 4; i++ {
		mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
			Title: fmt.Sprintf("List Swarm %d", i), GoalPurpose: strings.Repeat("goal ", 40),
			CoordinatorConvID: fmt.Sprintf("conv-list-%d", i),
		})
	}
	listPlain := doGet("/api/swarms", nil)
	if listPlain.Code != http.StatusOK || listPlain.Body.Len() < gzipMinJSONBytes {
		t.Fatalf("list status=%d len=%d", listPlain.Code, listPlain.Body.Len())
	}
	listETag := listPlain.Header().Get("ETag")
	if listETag == "" || listPlain.Header().Get("Vary") != "Accept-Encoding" {
		t.Fatalf("list missing ETag=%q or Vary=%q", listETag, listPlain.Header().Get("Vary"))
	}
	listGz := doGet("/api/swarms", map[string]string{"Accept-Encoding": "gzip"})
	if listGz.Code != http.StatusOK || listGz.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("list gzip status=%d enc=%q", listGz.Code, listGz.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(gunzipBytes(t, listGz.Body.Bytes()), listPlain.Body.Bytes()) {
		t.Fatal("list gunzipped body mismatch")
	}
	list304 := doGet("/api/swarms", map[string]string{"If-None-Match": listETag, "Accept-Encoding": "gzip"})
	if list304.Code != http.StatusNotModified || list304.Body.Len() != 0 || list304.Header().Get("Content-Encoding") != "" {
		t.Fatalf("list 304 failed: code=%d len=%d enc=%q", list304.Code, list304.Body.Len(), list304.Header().Get("Content-Encoding"))
	}

	// GET /api/swarms/{id}/board: < 1024 stays plain, >= 1024 compresses with gzip.
	boardSmall := doGet("/api/swarms/"+snap.SwarmID+"/board?since=999999", map[string]string{"Accept-Encoding": "gzip"})
	if boardSmall.Code != http.StatusOK || boardSmall.Header().Get("Content-Encoding") != "" {
		t.Fatalf("small board should not be gzipped: code=%d enc=%q len=%d", boardSmall.Code, boardSmall.Header().Get("Content-Encoding"), boardSmall.Body.Len())
	}
	for i := 0; i < 6; i++ {
		if _, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Text: strings.Repeat("board-entry-payload-", 20), Silent: true,
		}); err != nil {
			t.Fatalf("PostBoard: %v", err)
		}
	}
	boardPlain := doGet("/api/swarms/"+snap.SwarmID+"/board?limit=100", nil)
	boardGz := doGet("/api/swarms/"+snap.SwarmID+"/board?limit=100", map[string]string{"Accept-Encoding": "gzip"})
	if boardGz.Code != http.StatusOK || boardGz.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("large board gzip failed: code=%d enc=%q plainLen=%d", boardGz.Code, boardGz.Header().Get("Content-Encoding"), boardPlain.Body.Len())
	}
	if !bytes.Equal(gunzipBytes(t, boardGz.Body.Bytes()), boardPlain.Body.Bytes()) {
		t.Fatal("board gunzipped body mismatch")
	}
}

func TestSwarmSnapshotCache_LRUEvictionAndConcurrency(t *testing.T) {
	t.Parallel()
	c := newSwarmSnapshotCache(0) // defaults to 64
	if c.maxEntries != 64 {
		t.Fatalf("default maxEntries = %d, want 64", c.maxEntries)
	}
	keyFor := func(i int) swarmSnapshotCacheKey {
		return swarmSnapshotCacheKey{swarmID: "swm-" + strconv.Itoa(i), view: swarmViewUI, boardSeq: 1}
	}
	raw := bytes.Repeat([]byte(`{"ok":true},`), 150) // > 1024 bytes
	for i := 0; i < 64; i++ {
		k := keyFor(i)
		c.put(k, &cachedSwarmPayload{raw: raw, etag: k.etag()})
	}
	if c.len() != 64 {
		t.Fatalf("len = %d, want 64", c.len())
	}
	// Promote swm-0 to MRU so swm-1 becomes LRU.
	if c.get(keyFor(0)) == nil {
		t.Fatal("expected hit for swm-0")
	}
	k64 := keyFor(64)
	c.put(k64, &cachedSwarmPayload{raw: raw, etag: k64.etag()})
	if c.len() != 64 {
		t.Fatalf("len after eviction = %d, want 64", c.len())
	}
	if c.get(keyFor(1)) != nil {
		t.Fatal("expected swm-1 (LRU) to be evicted")
	}
	if c.get(keyFor(0)) == nil || c.get(k64) == nil {
		t.Fatal("expected swm-0 and swm-64 to remain cached")
	}

	// evictSwarmBefore removes only older board_seq for that swarm.
	kOld := swarmSnapshotCacheKey{swarmID: "swm-ev", boardSeq: 3}
	kCur := swarmSnapshotCacheKey{swarmID: "swm-ev", boardSeq: 5}
	c.put(kOld, &cachedSwarmPayload{raw: raw, etag: kOld.etag()})
	c.put(kCur, &cachedSwarmPayload{raw: raw, etag: kCur.etag()})
	c.evictSwarmBefore("swm-ev", 5)
	if c.get(kOld) != nil || c.get(kCur) == nil {
		t.Fatal("evictSwarmBefore did not evict strictly older board_seq")
	}

	// invalidate + clear epochs remain strictly monotonic.
	c.invalidate("swm-0")
	c.invalidate("swm-0")
	epBeforeClear := c.epochFor("swm-0")
	c.clear()
	if epAfterClear := c.epochFor("swm-0"); epAfterClear <= epBeforeClear {
		t.Fatalf("epoch dropped after clear: before=%d after=%d", epBeforeClear, epAfterClear)
	}
	if c.len() != 0 {
		t.Fatalf("len after clear = %d, want 0", c.len())
	}

	// Concurrent get/put/gzipBytes/invalidate under -race.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 80; i++ {
				sid := fmt.Sprintf("swm-c-%d", (id+i)%80)
				ep := c.epochFor(sid)
				k := swarmSnapshotCacheKey{swarmID: sid, view: swarmViewUI, boardSeq: uint64(i / 4), invalidationEpoch: ep}
				ent := c.get(k)
				if ent == nil {
					ent = c.put(k, &cachedSwarmPayload{raw: raw, etag: k.etag()})
				}
				_ = ent.gzipBytes()
				if i%17 == 0 {
					c.invalidate(sid)
				}
			}
		}(g)
	}
	wg.Wait()
	if c.len() > 64 {
		t.Fatalf("cache exceeded bound: %d", c.len())
	}
}

func TestSwarmSnapshotCache_ByteCapVariantDedupSingleflightAndStats(t *testing.T) {
	t.Parallel()
	// 1. Default 16 MiB cap.
	defCache := newSwarmSnapshotCache(0)
	if st := defCache.Stats(); st.MaxBytes != defaultSwarmSnapshotCacheMaxBytes || st.Entries != 0 || st.Bytes != 0 || st.DeltaEntries != 0 {
		t.Fatalf("unexpected default stats: %+v", st)
	}

	// 2. Byte cap enforcement including lazy gzip accounting.
	raw := bytes.Repeat([]byte(`{"k":"value-payload-1234567890"},`), 80) // ~2.5 KB raw
	c := newSwarmSnapshotCacheWithMaxBytes(16, int64(len(raw)*2))
	k1 := swarmSnapshotCacheKey{swarmID: "s1", view: swarmViewUI, boardSeq: 1}
	k2 := swarmSnapshotCacheKey{swarmID: "s2", view: swarmViewUI, boardSeq: 1}
	k3 := swarmSnapshotCacheKey{swarmID: "s3", view: swarmViewUI, boardSeq: 1}
	p1 := c.put(k1, &cachedSwarmPayload{raw: raw, etag: k1.etag()})
	p2 := c.put(k2, &cachedSwarmPayload{raw: raw, etag: k2.etag()})
	if st := c.Stats(); st.Entries != 2 || st.Bytes != int64(len(raw)*2) {
		t.Fatalf("after 2 puts stats=%+v", st)
	}
	// Trigger lazy gzip on p2 -> totalBytes grows and evicts LRU (s1) to stay <= maxBytes.
	gz := p2.gzipBytes()
	if len(gz) == 0 {
		t.Fatal("expected non-empty gzip bytes")
	}
	if st := c.Stats(); st.Bytes > st.MaxBytes || st.Entries != 1 {
		t.Fatalf("lazy gzip should enforce byte cap and evict LRU: stats=%+v", st)
	}
	if c.get(k1) != nil || c.get(k2) == nil {
		t.Fatal("expected k1 evicted and k2 retained after lazy gzip")
	}
	_ = p1
	c.put(k3, &cachedSwarmPayload{raw: raw, etag: k3.etag()})
	if st := c.Stats(); st.Bytes > st.MaxBytes {
		t.Fatalf("cache exceeded maxBytes: %+v", st)
	}

	// 3. Variant deduplication: same (swarmID, view, operator) at same boardSeq evicts older variant.
	vc := newSwarmSnapshotCache(16)
	v1 := swarmSnapshotCacheKey{swarmID: "sv", view: swarmViewUI, operator: true, boardSeq: 5, blackboardCount: 1}
	v2 := swarmSnapshotCacheKey{swarmID: "sv", view: swarmViewUI, operator: true, boardSeq: 5, blackboardCount: 2}
	vFull := swarmSnapshotCacheKey{swarmID: "sv", view: swarmViewFull, operator: true, boardSeq: 5, blackboardCount: 2}
	vScoped := swarmSnapshotCacheKey{swarmID: "sv", view: swarmViewUI, operator: false, boardSeq: 5, blackboardCount: 2}
	vc.put(v1, &cachedSwarmPayload{raw: raw, etag: v1.etag()})
	vc.put(v2, &cachedSwarmPayload{raw: raw, etag: v2.etag()})
	if vc.get(v1) != nil || vc.get(v2) == nil {
		t.Fatal("expected same-board_seq variant v1 to be evicted by v2")
	}
	vc.put(vFull, &cachedSwarmPayload{raw: raw, etag: vFull.etag()})
	vc.put(vScoped, &cachedSwarmPayload{raw: raw, etag: vScoped.etag()})
	if vc.Stats().Entries != 3 {
		t.Fatalf("distinct (view, operator) variants must coexist, got entries=%d", vc.Stats().Entries)
	}

	// 4. Singleflight cold-key build deduplication.
	sf := newSwarmSnapshotCache(16)
	sfKey := swarmSnapshotCacheKey{swarmID: "sf-1", view: swarmViewUI, boardSeq: 1}
	var builds int
	var buildMu sync.Mutex
	gate := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]*cachedSwarmPayload, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p, err := sf.getOrBuild(sfKey, func() (*cachedSwarmPayload, error) {
				<-gate
				buildMu.Lock()
				builds++
				buildMu.Unlock()
				return &cachedSwarmPayload{raw: raw, etag: sfKey.etag()}, nil
			})
			if err != nil {
				t.Errorf("getOrBuild[%d]: %v", idx, err)
			}
			results[idx] = p
		}(i)
	}
	time.Sleep(15 * time.Millisecond)
	close(gate)
	wg.Wait()
	if builds != 1 {
		t.Fatalf("singleflight builds = %d, want 1", builds)
	}
	for i := 1; i < len(results); i++ {
		if results[i] != results[0] {
			t.Fatalf("singleflight returned distinct payloads for goroutine %d", i)
		}
	}
}

func TestSwarmSnapshotCache_BaselineRingAndUIDelta(t *testing.T) {
	t.Parallel()
	c := newSwarmSnapshotCache(16)
	totalSeq := uint64(defaultSwarmDeltaRingSize + 2)
	for seq := uint64(1); seq <= totalSeq; seq++ {
		s := makeRichSyntheticSnapshot()
		s.BoardSeq = seq
		c.putUIBaseline(projectSwarmForUI(s), 0, 1024)
	}
	st := c.Stats()
	if st.DeltaEntries != defaultSwarmDeltaRingSize {
		t.Fatalf("DeltaEntries = %d, want %d", st.DeltaEntries, defaultSwarmDeltaRingSize)
	}
	if st.Entries != defaultSwarmDeltaRingSize || st.Bytes != int64(defaultSwarmDeltaRingSize)*1024 || st.DeltaBytes != st.Bytes || st.PayloadEntries != 0 {
		t.Fatalf("Stats accounting mismatch: %+v", st)
	}
	if c.getUIBaseline("swm-synth-1", 1, 0) != nil || c.getUIBaseline("swm-synth-1", 2, 0) != nil {
		t.Fatalf("oldest 2 baselines should have been evicted from %d-entry ring", defaultSwarmDeltaRingSize)
	}
	prevSeq := totalSeq - 1
	prev := c.getUIBaseline("swm-synth-1", prevSeq, 0)
	if prev == nil {
		t.Fatalf("expected baseline for seq %d", prevSeq)
	}

	// Build a modified snapshot at totalSeq.
	curSnap := makeRichSyntheticSnapshot()
	curSnap.BoardSeq = totalSeq
	curSnap.Status = swarm.SwarmStatusCompleted
	curSnap.Tasks["t-clean"].Status = swarm.TaskStatusAccepted
	delete(curSnap.Tasks, "t-attest-only")
	delete(curSnap.Members, "w-light")
	curSnap.Accords["gate-1"].Phase = nex.AccordPhaseOpen
	cur := projectSwarmForUI(curSnap)

	delta, ok := buildSwarmUIDelta(prev, cur)
	if !ok || delta == nil || !delta.Delta || delta.FromSeq != int64(prevSeq) || delta.BoardSeq != int64(totalSeq) {
		t.Fatalf("unexpected delta: ok=%v delta=%+v", ok, delta)
	}
	if delta.Patch["status"] != swarm.SwarmStatusCompleted {
		t.Fatalf("delta.Patch missing status change: %+v", delta.Patch)
	}
	if _, has := delta.TasksUpsert["t-clean"]; !has {
		t.Fatalf("delta.TasksUpsert missing t-clean: %+v", delta.TasksUpsert)
	}
	if len(delta.TasksDelete) != 1 || delta.TasksDelete[0] != "t-attest-only" {
		t.Fatalf("delta.TasksDelete = %v, want [t-attest-only]", delta.TasksDelete)
	}
	if len(delta.MembersDelete) != 1 || delta.MembersDelete[0] != "w-light" {
		t.Fatalf("delta.MembersDelete = %v, want [w-light]", delta.MembersDelete)
	}
	if _, has := delta.AccordsUpsert["gate-1"]; !has {
		t.Fatalf("delta.AccordsUpsert missing gate-1: %+v", delta.AccordsUpsert)
	}

	// Invalid inputs fall back cleanly to false.
	if _, ok := buildSwarmUIDelta(nil, cur); ok {
		t.Fatal("expected false for nil prev")
	}
	if _, ok := buildSwarmUIDelta(cur, prev); ok {
		t.Fatal("expected false when cur.BoardSeq < prev.BoardSeq")
	}
	other := *cur
	other.SwarmID = "swm-other"
	if _, ok := buildSwarmUIDelta(prev, &other); ok {
		t.Fatal("expected false for mismatched SwarmID")
	}
}

func TestSwarmSnapshotCache_HeadersUncompressedBytesAndCacheControl(t *testing.T) {
	t.Parallel()
	payload := map[string]any{"data": strings.Repeat("header-test-", 120)}
	raw, _ := json.Marshal(payload)

	// With ETag + gzip -> X-Uncompressed-Bytes == len(raw) and Cache-Control private revalidate.
	reqGz := httptest.NewRequest(http.MethodGet, "/test", nil)
	reqGz.Header.Set("Accept-Encoding", "gzip")
	recGz := httptest.NewRecorder()
	writeJSONCompressed(recGz, reqGz, http.StatusOK, payload, true)
	if recGz.Header().Get("X-Uncompressed-Bytes") != strconv.Itoa(len(raw)) {
		t.Fatalf("X-Uncompressed-Bytes = %q, want %d", recGz.Header().Get("X-Uncompressed-Bytes"), len(raw))
	}
	if recGz.Header().Get("Cache-Control") != "private, max-age=0, must-revalidate" {
		t.Fatalf("Cache-Control = %q, want private, max-age=0, must-revalidate", recGz.Header().Get("Cache-Control"))
	}
	if recGz.Header().Get("Content-Encoding") != "gzip" || recGz.Header().Get("ETag") == "" {
		t.Fatalf("expected gzip + ETag, got enc=%q etag=%q", recGz.Header().Get("Content-Encoding"), recGz.Header().Get("ETag"))
	}

	// Without ETag -> Cache-Control stays no-store, X-Uncompressed-Bytes still set.
	reqPlain := httptest.NewRequest(http.MethodGet, "/test", nil)
	recPlain := httptest.NewRecorder()
	writeJSONCompressed(recPlain, reqPlain, http.StatusOK, payload, false)
	if recPlain.Header().Get("X-Uncompressed-Bytes") != strconv.Itoa(len(raw)) {
		t.Fatalf("plain X-Uncompressed-Bytes = %q, want %d", recPlain.Header().Get("X-Uncompressed-Bytes"), len(raw))
	}
	if recPlain.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("non-ETag Cache-Control = %q, want no-store", recPlain.Header().Get("Cache-Control"))
	}
}

func BenchmarkGetSwarm_1000Members(b *testing.B) {
	dir := b.TempDir()
	mgr, err := swarm.NewManager(&tkStubLS{}, dir, dir, nil)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()
	const coordConv = "conv-bench-coord"
	initSnap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "1k Perf Benchmark",
		GoalPurpose:       "Measure GET /api/swarms/{id} latency, allocs, and payload size at 1,000 members / 800 tasks",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		b.Fatalf("InitSwarm: %v", err)
	}

	const (
		totalSpawned  = 999 // +1 coordinator = 1,000 total members (fits default max_tree_members=1000)
		workerCount   = 800
		verifierCnt   = totalSpawned - workerCount
		reviewedTasks = 24
	)
	brief := strings.Repeat("Worker mission context and instructions for 1k benchmark. ", 30) // ~1.7 KB
	longPurpose := "Benchmark task purpose " + strings.Repeat("p", 260)
	longAC := "Benchmark acceptance criteria " + strings.Repeat("a", 260)
	longSummary := "Completed shard work " + strings.Repeat("r", 400)
	longAssess := "Verified shard output " + strings.Repeat("z", 600)

	// Populate reported/reviewed tasks before bulk-spawning remaining members/tasks
	// so benchmark setup stays fast while producing realistic leases, results, and reviews.
	seedMembers := make([]swarm.SpawnMemberRequest, 0, reviewedTasks*2)
	for i := 0; i < reviewedTasks; i++ {
		seedMembers = append(seedMembers,
			swarm.SpawnMemberRequest{Name: fmt.Sprintf("w-%04d", i), Role: swarm.RoleWorker, Brief: brief, StartParked: true},
			swarm.SpawnMemberRequest{Name: fmt.Sprintf("v-%04d", workerCount+i), Role: swarm.RoleVerifier, Brief: brief, StartParked: true},
		)
	}
	if _, err := mgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
		SwarmID: initSnap.SwarmID, CallerConvID: coordConv, Members: seedMembers,
	}); err != nil {
		b.Fatalf("SpawnMembersMixed(seed): %v", err)
	}
	seedTasks := make([]swarm.CreateTaskRequest, 0, reviewedTasks)
	for i := 0; i < reviewedTasks; i++ {
		seedTasks = append(seedTasks, swarm.CreateTaskRequest{
			Name:               fmt.Sprintf("t-%04d", i),
			Purpose:            longPurpose,
			AcceptanceCriteria: longAC,
			Witnesses:          []string{fmt.Sprintf("v-%04d", workerCount+i)},
			Outputs:            []string{"output"},
		})
	}
	if _, err := mgr.CreateTasksBatch(initSnap.SwarmID, coordConv, seedTasks); err != nil {
		b.Fatalf("CreateTasksBatch(seed): %v", err)
	}
	curSnap, _ := mgr.GetSwarmReadOnly(initSnap.SwarmID)
	for i := 0; i < reviewedTasks; i++ {
		tn := fmt.Sprintf("t-%04d", i)
		wn := fmt.Sprintf("w-%04d", i)
		vn := fmt.Sprintf("v-%04d", workerCount+i)
		if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: initSnap.SwarmID, CallerConvID: coordConv, TaskName: tn, Assignee: wn}); err != nil {
			b.Fatalf("ClaimTask(%s): %v", tn, err)
		}
		if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
			SwarmID: initSnap.SwarmID, CallerConvID: curSnap.Members[wn].ConversationID, TaskName: tn,
			Content: "payload", Summary: longSummary, Slot: "output",
		}); err != nil {
			b.Fatalf("ReportWork(%s): %v", tn, err)
		}
		if _, err := mgr.WitnessReview(swarm.WitnessReviewRequest{
			SwarmID: initSnap.SwarmID, CallerConvID: curSnap.Members[vn].ConversationID, TaskName: tn,
			Assessment: longAssess,
		}); err != nil {
			b.Fatalf("WitnessReview(%s): %v", tn, err)
		}
	}

	// Bulk-spawn the remaining members up to 1,000 total (800 workers + 199 verifiers + coordinator).
	remMembers := make([]swarm.SpawnMemberRequest, 0, totalSpawned-reviewedTasks*2)
	for i := reviewedTasks; i < workerCount; i++ {
		remMembers = append(remMembers, swarm.SpawnMemberRequest{
			Name: fmt.Sprintf("w-%04d", i), Role: swarm.RoleWorker, Brief: brief, StartParked: true,
		})
	}
	for i := reviewedTasks; i < verifierCnt; i++ {
		remMembers = append(remMembers, swarm.SpawnMemberRequest{
			Name: fmt.Sprintf("v-%04d", workerCount+i), Role: swarm.RoleVerifier, Brief: brief, StartParked: true,
		})
	}
	for start := 0; start < len(remMembers); start += 500 {
		end := min(start+500, len(remMembers))
		if _, err := mgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
			SwarmID: initSnap.SwarmID, CallerConvID: coordConv, Members: remMembers[start:end],
		}); err != nil {
			b.Fatalf("SpawnMembersMixed(%d): %v", start, err)
		}
	}

	// Bulk-create remaining tasks up to 800 total.
	for batchStart := reviewedTasks; batchStart < 800; batchStart += 400 {
		batchEnd := min(batchStart+400, 800)
		reqs := make([]swarm.CreateTaskRequest, 0, batchEnd-batchStart)
		for i := batchStart; i < batchEnd; i++ {
			reqs = append(reqs, swarm.CreateTaskRequest{
				Name:               fmt.Sprintf("t-%04d", i),
				Purpose:            longPurpose,
				AcceptanceCriteria: longAC,
				Witnesses:          []string{fmt.Sprintf("v-%04d", workerCount+(i%verifierCnt))},
				Outputs:            []string{"output"},
			})
		}
		if _, err := mgr.CreateTasksBatch(initSnap.SwarmID, coordConv, reqs); err != nil {
			b.Fatalf("CreateTasksBatch(%d): %v", batchStart, err)
		}
	}

	srv := New(Config{PluginRoot: b.TempDir(), DataDir: dir, Token: "tok-bench", Swarms: mgr})
	defer srv.Close()
	handler := srv.Handler()
	fullPath := "/api/swarms/" + initSnap.SwarmID
	uiPath := fullPath + "?view=ui"

	// Prime warm caches and grab ETag + byte sizes.
	prime := func(path string, hdrs map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Sidecar-Token", "tok-bench")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("prime %s status=%d", path, rec.Code)
		}
		return rec
	}
	recFull := prime(fullPath, nil)
	recUI := prime(uiPath, nil)
	recUIGz := prime(uiPath, map[string]string{"Accept-Encoding": "gzip"})
	uiETag := recUI.Header().Get("ETag")

	b.Run("LegacyFullUncached", func(b *testing.B) {
		legacy := srv.auth(swarmGetHandler(srv, true, "", http.StatusNotFound, func(m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request) (any, error) {
			ready, _ := m.ReadyTasks(snap.SwarmID)
			resp := swarmOutcomeResponse(m, snap, r)
			resp["ready_tasks"] = ready
			resp["orphan_hints"] = nonNilSlice(swarm.DetectOrphanTaskHints(snap))
			resp["blackboard_count"] = srv.swarmBlackboardCount(m, snap.SwarmID)
			return resp, nil
		}))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, fullPath, nil)
			req.SetPathValue("id", initSnap.SwarmID)
			req.Header.Set("X-Sidecar-Token", "tok-bench")
			rec := httptest.NewRecorder()
			legacy.ServeHTTP(rec, req)
		}
		b.ReportMetric(float64(recFull.Body.Len()), "resp-bytes")
	})

	runCached := func(name, path string, hdrs map[string]string, wantCode, respBytes int) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				req := httptest.NewRequest(http.MethodGet, path, nil)
				req.Header.Set("X-Sidecar-Token", "tok-bench")
				for k, v := range hdrs {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != wantCode {
					b.Fatalf("%s status=%d", name, rec.Code)
				}
			}
			b.ReportMetric(float64(respBytes), "resp-bytes")
		})
	}

	runCached("FullCachedPlain", fullPath, nil, http.StatusOK, recFull.Body.Len())
	runCached("UICachedPlain", uiPath, nil, http.StatusOK, recUI.Body.Len())
	runCached("UICachedGzip", uiPath, map[string]string{"Accept-Encoding": "gzip"}, http.StatusOK, recUIGz.Body.Len())
	runCached("UIETag304", uiPath, map[string]string{"If-None-Match": uiETag, "Accept-Encoding": "gzip"}, http.StatusNotModified, 0)

	b.Run("UIColdMiss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			srv.snapshotCache.clear()
			b.StartTimer()
			req := httptest.NewRequest(http.MethodGet, uiPath, nil)
			req.Header.Set("X-Sidecar-Token", "tok-bench")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("UIColdMiss status=%d", rec.Code)
			}
		}
		b.ReportMetric(float64(recUI.Body.Len()), "resp-bytes")
	})
}

func TestSwarmSnapshotCache_DeltaCachingOmitUnchangedAndClearEmpty(t *testing.T) {
	if defaultSwarmDeltaRingSize != 64 {
		t.Fatalf("defaultSwarmDeltaRingSize = %d, want 64", defaultSwarmDeltaRingSize)
	}
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Delta Opt", GoalPurpose: "verify delta", CoordinatorConvID: "coord-1",
	})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-1", Name: "t1", Purpose: "p1", AcceptanceCriteria: "ok",
	})
	srvMust(t, err)

	doGet := func(path string, hdrs map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Sidecar-Token", h.Token)
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		return rec
	}

	// Prime full UI snapshot + baseline meta (ready_tasks=["t1"]).
	fullRec := doGet("/api/swarms/"+snap.SwarmID+"?view=ui", nil)
	if fullRec.Code != http.StatusOK {
		t.Fatalf("full UI status=%d body=%s", fullRec.Code, fullRec.Body.String())
	}
	curSnap, _ := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	seq1 := curSnap.BoardSeq

	// Post chat (board_seq advances; outcome/routing/ready_tasks/effective_stats/orphan_hints unchanged).
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-1", Text: "hello",
	})
	srvMust(t, err)

	deltaPath := fmt.Sprintf("/api/swarms/%s?view=ui&since_seq=%d", snap.SwarmID, seq1)
	d1 := doGet(deltaPath, map[string]string{"Accept-Encoding": "gzip"})
	if d1.Code != http.StatusOK {
		t.Fatalf("delta status=%d body=%s", d1.Code, d1.Body.String())
	}
	deltaETag := d1.Header().Get("ETag")
	if deltaETag == "" {
		t.Fatal("missing delta ETag")
	}
	body := d1.Body.Bytes()
	if d1.Header().Get("Content-Encoding") == "gzip" {
		body = gunzipBytes(t, body)
	}
	var env map[string]json.RawMessage
	srvMust(t, json.Unmarshal(body, &env))
	for _, omitted := range []string{"outcome", "routing", "ready_tasks", "effective_stats", "orphan_hints"} {
		if _, present := env[omitted]; present {
			t.Fatalf("expected unchanged %q to be omitted from delta, got %s", omitted, string(body))
		}
	}

	// Evict all payload entries -> Stats().Entries must still include delta baselines when Bytes > 0.
	if st := h.Srv.snapshotCache.Stats(); st.PayloadEntries == 0 {
		t.Fatalf("expected delta payload cached, got %+v", st)
	}

	// Matching If-None-Match returns 304 without gzipping (and even if baseline ring were cleared).
	d304 := doGet(deltaPath, map[string]string{"If-None-Match": deltaETag, "Accept-Encoding": "gzip"})
	if d304.Code != http.StatusNotModified || d304.Body.Len() != 0 {
		t.Fatalf("expected 304 for matching delta ETag, got %d len=%d", d304.Code, d304.Body.Len())
	}

	// Verify singleflight deduplicates concurrent delta builds on the same key.
	curSnap2, _ := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	seq2 := curSnap2.BoardSeq
	sfCache := newSwarmSnapshotCache(16)
	sfKey := makeSwarmSnapshotCacheKey(curSnap2, swarmViewUI, true, 0, 0)
	sfKey.sinceSeq = seq1
	var builds atomic.Int32
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = sfCache.getOrBuild(sfKey, func() (*cachedSwarmPayload, error) {
				builds.Add(1)
				<-gate
				return &cachedSwarmPayload{raw: []byte(`{"delta":true}`), etag: sfKey.etag()}, nil
			})
		}()
	}
	time.Sleep(15 * time.Millisecond)
	close(gate)
	wg.Wait()
	if builds.Load() != 1 {
		t.Fatalf("expected 1 singleflight build for delta key, got %d", builds.Load())
	}

	// Hold task t1 so ready_tasks transitions from ["t1"] -> [] (must emit explicit []).
	_, err = h.Swarms.HoldTask(swarm.HoldTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-1", TaskName: "t1", Reason: "pause",
	})
	srvMust(t, err)
	d2 := doGet(fmt.Sprintf("/api/swarms/%s?view=ui&since_seq=%d", snap.SwarmID, seq2), nil)
	if d2.Code != http.StatusOK {
		t.Fatalf("delta2 status=%d body=%s", d2.Code, d2.Body.String())
	}
	var env2 map[string]json.RawMessage
	srvMust(t, json.Unmarshal(d2.Body.Bytes(), &env2))
	rtRaw, hasRT := env2["ready_tasks"]
	if !hasRT || string(rtRaw) != "[]" {
		t.Fatalf("expected explicit ready_tasks=[] on transition to empty, got has=%v raw=%s full=%s", hasRT, rtRaw, d2.Body.String())
	}
	if _, hasES := env2["effective_stats"]; !hasES {
		t.Fatalf("expected effective_stats on hold transition, got %s", d2.Body.String())
	}

	// evictSwarmBefore leaves only delta baselines -> Entries matches DeltaEntries (> 0).
	curSnap3, _ := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	h.Srv.snapshotCache.evictSwarmBefore(snap.SwarmID, curSnap3.BoardSeq+10)
	if st := h.Srv.snapshotCache.Stats(); st.PayloadEntries != 0 || st.DeltaEntries == 0 || st.Entries != st.DeltaEntries || st.Bytes != st.DeltaBytes {
		t.Fatalf("expected consistent baseline-only stats after evictSwarmBefore, got %+v", st)
	}
}

func TestServer_DecodeMaxBytes413AndHealthStatsCache(t *testing.T) {
	h := newServerTestHarness(t, true)
	oversize := bytes.Repeat([]byte("a"), maxJSONBodyBytes+16)
	req := httptest.NewRequest(http.MethodPost, "/api/swarms/nonexistent/archive", bytes.NewReader(oversize))
	rec := httptest.NewRecorder()
	var dst map[string]any
	if h.Srv.decodeBody(rec, req, &dst, "") {
		t.Fatal("expected decodeBody to reject oversize payload")
	}
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d, want 413 (body=%s)", rec.Code, rec.Body.String())
	}

	// Health store_stats cache populates and serves within 5s TTL.
	if pipelineSigCacheTTL != 5*time.Second || healthStoreStatsTTL != 5*time.Second {
		t.Fatalf("unexpected TTLs: pipeline=%v health=%v", pipelineSigCacheTTL, healthStoreStatsTTL)
	}
	_ = h.Srv.cachedAggregateStoreStats(h.Swarms)
	h.Srv.healthStatsMu.Lock()
	h.Srv.healthStoreStats.CombinedCacheBytes = 999
	h.Srv.healthStatsAt = time.Now()
	h.Srv.healthStatsMu.Unlock()
	if got := h.Srv.cachedAggregateStoreStats(h.Swarms); got.CombinedCacheBytes != 999 {
		t.Fatalf("expected cached AggregateStoreStats within TTL, got %+v", got)
	}
	h.Srv.healthStatsMu.Lock()
	h.Srv.healthStatsAt = time.Now().Add(-healthStoreStatsTTL - time.Second)
	h.Srv.healthStatsMu.Unlock()
	if got := h.Srv.cachedAggregateStoreStats(h.Swarms); got.CombinedCacheBytes != 0 {
		t.Fatalf("expected refreshed AggregateStoreStats after TTL, got %+v", got)
	}
}

func TestSwarmSnapshotCache_ListCoalesceAndBBVersion(t *testing.T) {
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Coalesce", GoalPurpose: "verify list cache", CoordinatorConvID: "coord-c",
	})
	_, p1, err := h.Srv.getCachedSwarmList(h.Swarms)
	srvMust(t, err)

	// Pure board_seq tick within coalesce window keeps cached payload pointer (no rebuild, no deadlock).
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-c", Text: "tick", Silent: true,
	})
	srvMust(t, err)
	_, p2, err := h.Srv.getCachedSwarmList(h.Swarms)
	srvMust(t, err)
	if p1 != p2 {
		t.Fatal("expected board_seq-only tick within 200ms to reuse cached swarm list payload")
	}

	// Advancing builtAt past swarmListCoalesceWindow triggers rebuild on next read.
	h.Srv.swarmListCache.mu.Lock()
	h.Srv.swarmListCache.builtAt = time.Now().Add(-swarmListCoalesceWindow - time.Millisecond)
	h.Srv.swarmListCache.mu.Unlock()
	_, p3, err := h.Srv.getCachedSwarmList(h.Swarms)
	srvMust(t, err)
	if p3 == p2 {
		t.Fatal("expected cached swarm list rebuild after coalesce window elapsed")
	}

	// Bumping bbVersion forces immediate rebuild on next read without waiting for 500ms TTL.
	h.Srv.bbVersion.Add(1)
	_, p4, err := h.Srv.getCachedSwarmList(h.Swarms)
	srvMust(t, err)
	if p4 == p3 {
		t.Fatal("expected bbVersion bump to force swarm list rebuild")
	}

	// Structural change (new task) triggers immediate rebuild even inside coalesce window.
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-c", Name: "t-new", Purpose: "p", AcceptanceCriteria: "ok",
	})
	srvMust(t, err)
	items, p5, err := h.Srv.getCachedSwarmList(h.Swarms)
	srvMust(t, err)
	if p5 == p4 || len(items) != 1 || items[0].TaskCount != 1 {
		t.Fatalf("expected immediate rebuild on task count change, got same=%v items=%+v", p5 == p4, items)
	}
}

func TestSwarmSnapshotCache_ListCoalesceConcurrentNoLostInvalidation(t *testing.T) {
	// 1. Deterministic TOCTOU repro: mutate while getCachedSwarmList is unlocked
	// between ListSwarmSummaries() and committing the rebuilt cache entry.
	t.Run("deterministic_mid_rebuild_mutations", func(t *testing.T) {
		h := newServerTestHarness(t, true)
		snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
			Title: "TOCTOU", GoalPurpose: "no lost invalidation", CoordinatorConvID: "coord-race",
		})
		// Ensure boardSeq > 1 so subsequent SetChangeListener calls hit the coalesced path.
		_, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
			SwarmID: snap.SwarmID, CallerConvID: "coord-race", Text: "seed", Silent: true,
		})
		srvMust(t, err)
		items, p0, err := h.Srv.getCachedSwarmList(h.Swarms)
		srvMust(t, err)
		if len(items) != 1 || items[0].TaskCount != 0 || items[0].Status != swarm.SwarmStatusActive {
			t.Fatalf("unexpected initial list: %+v", items)
		}

		// Backdate builtAt after a chat tick so rebuild starts while valid==true.
		triggerRebuildWithMidMutation := func(mutate func()) {
			_, pErr := h.Swarms.PostBoard(swarm.PostBoardRequest{
				SwarmID: snap.SwarmID, CallerConvID: "coord-race", Text: "tick", Silent: true,
			})
			srvMust(t, pErr)
			var once sync.Once
			h.Srv.swarmListCache.mu.Lock()
			h.Srv.swarmListCache.builtAt = time.Now().Add(-swarmListCoalesceWindow - time.Millisecond)
			h.Srv.swarmListCache.beforeCommit = func() {
				once.Do(mutate)
			}
			h.Srv.swarmListCache.mu.Unlock()

			_, _, gErr := h.Srv.getCachedSwarmList(h.Swarms)
			srvMust(t, gErr)

			h.Srv.swarmListCache.mu.Lock()
			h.Srv.swarmListCache.beforeCommit = nil
			stillDirty := h.Srv.swarmListCache.dirty
			h.Srv.swarmListCache.mu.Unlock()
			if !stillDirty {
				t.Fatal("stale rebuild wiped dirty flag after concurrent coalesced invalidation")
			}
		}

		// CreateTask firing mid-rebuild must not be masked by the stale commit.
		triggerRebuildWithMidMutation(func() {
			_, cErr := h.Swarms.CreateTask(swarm.CreateTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: "coord-race", Name: "t-mid", Purpose: "p", AcceptanceCriteria: "ok",
			})
			srvMust(t, cErr)
		})
		afterTask, p1, err := h.Srv.getCachedSwarmList(h.Swarms)
		srvMust(t, err)
		if len(afterTask) != 1 || afterTask[0].TaskCount != 1 || p1.etag == p0.etag {
			t.Fatalf("lost CreateTask invalidation: items=%+v sameETag=%v", afterTask, p1.etag == p0.etag)
		}

		// FinishSwarmWithForce (as invoked via MCP, firing only SetChangeListener) mid-rebuild
		// must not be masked by the stale commit.
		triggerRebuildWithMidMutation(func() {
			_, fErr := h.Swarms.FinishSwarmWithForce(context.Background(), snap.SwarmID, "coord-race", swarm.SwarmStatusCompleted, false, true, true)
			srvMust(t, fErr)
		})
		afterFinish, p2, err := h.Srv.getCachedSwarmList(h.Swarms)
		srvMust(t, err)
		if len(afterFinish) != 1 || afterFinish[0].Status != swarm.SwarmStatusCompleted || p2.etag == p1.etag {
			t.Fatalf("lost FinishSwarm invalidation: items=%+v sameETag=%v", afterFinish, p2.etag == p1.etag)
		}
	})

	// 2. Multi-goroutine stress under -race mixing concurrent rebuilds, expiry,
	// CreateTask, PostBoard, and FinishSwarmWithForce.
	t.Run("concurrent_stress", func(t *testing.T) {
		h := newServerTestHarness(t, true)
		snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
			Title: "Stress", GoalPurpose: "concurrent list rebuilds", CoordinatorConvID: "coord-s",
		})
		_, _, err := h.Srv.getCachedSwarmList(h.Swarms)
		srvMust(t, err)

		var stop atomic.Bool
		var wg sync.WaitGroup
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; !stop.Load(); i++ {
					if i%3 == 0 {
						h.Srv.swarmListCache.mu.Lock()
						h.Srv.swarmListCache.builtAt = time.Now().Add(-swarmListCoalesceWindow - time.Millisecond)
						h.Srv.swarmListCache.bbCheckedAt = time.Now().Add(-swarmListBBCheckTTL - time.Millisecond)
						h.Srv.swarmListCache.mu.Unlock()
					}
					if _, _, gErr := h.Srv.getCachedSwarmList(h.Swarms); gErr != nil {
						t.Errorf("reader %d getCachedSwarmList: %v", id, gErr)
						return
					}
				}
			}(r)
		}

		const numTasks = 16
		for i := 1; i <= numTasks; i++ {
			_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: "coord-s",
				Name: fmt.Sprintf("t-%d", i), Purpose: "p", AcceptanceCriteria: "ok",
			})
			srvMust(t, err)
			items, _, gErr := h.Srv.getCachedSwarmList(h.Swarms)
			srvMust(t, gErr)
			if len(items) != 1 || items[0].TaskCount != i {
				t.Fatalf("after CreateTask #%d, got TaskCount=%+v", i, items)
			}
			_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
				SwarmID: snap.SwarmID, CallerConvID: "coord-s", Text: "msg", Silent: true,
			})
			srvMust(t, err)
		}

		_, err = h.Swarms.FinishSwarmWithForce(context.Background(), snap.SwarmID, "coord-s", swarm.SwarmStatusCompleted, false, true, true)
		srvMust(t, err)
		stop.Store(true)
		wg.Wait()

		finalItems, _, err := h.Srv.getCachedSwarmList(h.Swarms)
		srvMust(t, err)
		if len(finalItems) != 1 || finalItems[0].TaskCount != numTasks || finalItems[0].Status != swarm.SwarmStatusCompleted {
			t.Fatalf("post-finish state masked: %+v", finalItems)
		}
	})
}
