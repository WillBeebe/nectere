package swarm

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

// Verbatim original implementations from fari-decisions c96416e7 (second oracle).

func origMapDisposition(opt string) string {
	low := strings.ToLower(opt)
	switch {
	case strings.Contains(low, "revis"), strings.Contains(low, "remediat"), strings.Contains(low, "fix"):
		return "remediate"
	case strings.Contains(low, "retry"):
		return "retry"
	case strings.Contains(low, "hold"), strings.Contains(low, "pause"):
		return "hold"
	case strings.Contains(low, "refus"), strings.Contains(low, "reject"), strings.Contains(low, "block"), strings.Contains(low, "abort"):
		return "refuse"
	case strings.Contains(low, "renegotiat"):
		return "renegotiate"
	default:
		return "continue"
	}
}

func origIsFallbackReanchorCandidateStatus(status string) bool {
	switch status {
	case TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusUnclaimed, TaskStatusWaitingHold:
		return true
	default:
		return false
	}
}

func origInferDefaultRoleForAgent(agentName string, _ []string) string {
	ag := normalizeAgentArchetype(agentName)
	if ag == "" {
		return RoleWorker
	}
	containsAny := func(subs ...string) bool {
		return slices.ContainsFunc(subs, func(sub string) bool { return strings.Contains(ag, sub) })
	}
	switch {
	case ag == "dag-coordinator" || containsAny("coordinator"):
		return RoleCoordinator
	case ag == "nexum-verifier" || ag == "red-team-auditor" || containsAny("verifier", "witness", "auditor", "mediator", "councilor", "guardian"):
		return RoleVerifier
	case containsAny("planner"):
		return RolePlanner
	case ag == "brokered-verify-worker" || containsAny("verify-worker"):
		return RoleWorker
	case containsAny("broker", "arbiter", "renegotiator", "auction", "dispatcher"):
		return RoleBroker
	case containsAny("healer", "salvager", "liveness"):
		return RoleHealer
	case ag == "accord-stage-architect" || containsAny("accord-compiler", "accord_compiler"):
		return RoleAccordCompiler
	case containsAny("actuator", "actuation", "sandbox-hw"):
		return RoleActuator
	case containsAny("operator", "pacer", "treasurer", "merge-train", "conductor", "refactorer", "sentinel", "steering", "authority", "custodian"):
		return RoleOperator
	default:
		return RoleWorker
	}
}

func origIsCoordinatorOnlyAttentionKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case EscalationKindReworkExhausted,
		EscalationKindAccordDeadlocked,
		EscalationKindSpecDefect,
		EscalationKindSpecDefectReported,
		EscalationKindSpecDefectRenegotiate,
		EscalationKindAccordRefused,
		EscalationKindAccordHold,
		EscalationKindAccordRenegotiate:
		return true
	default:
		return false
	}
}

func origIsEscalatableAttentionKind(kind string) bool {
	if origIsCoordinatorOnlyAttentionKind(kind) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "", "wake", "system", "info", "permission_resolved", "question_answered", "model_escalated", "model_cascaded":
		return false
	default:
		return true
	}
}

func origCanLearn(st *compactTrialState) bool {
	return st.Claimed && st.Generation == 1 && st.Role == RoleWorker &&
		st.ModelRank >= 1 && st.ModelRank <= 4 && st.ReworkCount == 0 &&
		st.CompactionsInGen == 0 && (st.MeteringClass == decisions.MeteringClassWTU || st.MeteringClass == decisions.MeteringClassCall)
}

func origMinCtxForMetering(p ContextCompactPolicy, meteringClass string) int64 {
	if decisions.NormalizeMeteringClass(meteringClass) == decisions.MeteringClassCall {
		return p.MinCallCtxTokens
	}
	return p.MinWTUCtxTokens
}

func origIsDegradedStatus(bucket, rerollMode string) bool {
	return strings.EqualFold(strings.TrimSpace(bucket), "degraded") || strings.EqualFold(strings.TrimSpace(rerollMode), "switch")
}

func origInferUnitFromBucketID(bid string) string {
	if strings.Contains(strings.ToLower(strings.TrimSpace(bid)), "wtu") {
		return "WTU"
	}
	return "calls"
}

func origIsSingleBucketReserveFamily(family string) bool {
	return slices.Contains([]string{"anthropic", "openai"}, strings.ToLower(strings.TrimSpace(family)))
}

func origIsLiteralLiteToken(label, enum, requested string) bool {
	for _, s := range []string{requested, label, enum} {
		if strings.EqualFold(strings.TrimSpace(s), "lite") {
			return true
		}
	}
	return false
}

func mustLoadWaveAOracle[T any](t *testing.T, name string) []T {
	t.Helper()
	path := filepath.Join("testdata", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("missing required golden oracle %s: %v", path, err)
	}
	var out []T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode golden oracle %s: %v", path, err)
	}
	if len(out) == 0 {
		t.Fatalf("golden oracle %s is empty", path)
	}
	return out
}

func mustB64(t *testing.T, s string) string {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatalf("decode base64 %q: %v", s, err)
	}
	return string(b)
}

func randWaveAString(rng *rand.Rand, seeds []string, allowOverlong bool) string {
	switch rng.IntN(8) {
	case 0:
		return ""
	case 1:
		return seeds[rng.IntN(len(seeds))]
	case 2:
		return " \t\n\u00a0" + strings.ToUpper(seeds[rng.IntN(len(seeds))]) + " \r"
	case 3:
		// Mutate case and inject tricky Unicode / invalid UTF-8 bytes.
		s := seeds[rng.IntN(len(seeds))]
		extras := []string{"\x00", "\x1f", "\x7f", "\x80", "\xfe\xff", "\u017f", "\u0130", "\u0131", "\u212a", "\ufffd", "!", "|"}
		if len(s) == 0 {
			return extras[rng.IntN(len(extras))]
		}
		pos := rng.IntN(len(s) + 1)
		return s[:pos] + extras[rng.IntN(len(extras))] + s[pos:]
	case 4:
		// Random byte slice (includes invalid UTF-8 and control chars).
		n := rng.IntN(32)
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.IntN(256))
		}
		return string(b)
	case 5:
		// Join 2-3 seeds with separator.
		seps := []string{"", "-", "_", " ", "|", "/", "\x00"}
		return seeds[rng.IntN(len(seeds))] + seps[rng.IntN(len(seps))] + seeds[rng.IntN(len(seeds))]
	case 6:
		if allowOverlong {
			prefixLen := 2030 + rng.IntN(40)
			if rng.IntN(3) == 0 {
				prefixLen = 4080 + rng.IntN(40)
			}
			a := seeds[rng.IntN(len(seeds))]
			b := seeds[rng.IntN(len(seeds))]
			return a + strings.Repeat("x", prefixLen) + b + strings.Repeat("y", rng.IntN(20))
		}
		return seeds[rng.IntN(len(seeds))] + "z"
	default:
		// Slice/truncate a seed and fold s/k/i to Unicode partners.
		s := seeds[rng.IntN(len(seeds))]
		if len(s) > 1 && rng.IntN(2) == 0 {
			s = s[:1+rng.IntN(len(s)-1)]
		}
		var sb strings.Builder
		for i := 0; i < len(s); i++ {
			ch := s[i]
			switch {
			case ch == 's' && rng.IntN(4) == 0:
				sb.WriteRune('\u017f')
			case ch == 'k' && rng.IntN(4) == 0:
				sb.WriteRune('\u212a')
			case ch == 'i' && rng.IntN(4) == 0:
				sb.WriteRune('\u0130')
			case ch >= 'a' && ch <= 'z' && rng.IntN(2) == 0:
				sb.WriteByte(ch - ('a' - 'A'))
			default:
				sb.WriteByte(ch)
			}
		}
		return sb.String()
	}
}

type waveAStrStr struct {
	B64  string `json:"b64"`
	Want string `json:"want"`
}
type waveAStrBool struct {
	B64  string `json:"b64"`
	Want bool   `json:"want"`
}
type waveATwoStrBool struct {
	AB64 string `json:"a_b64"`
	BB64 string `json:"b_b64"`
	Want bool   `json:"want"`
}
type waveAThreeStrBool struct {
	AB64 string `json:"a_b64"`
	BB64 string `json:"b_b64"`
	CB64 string `json:"c_b64"`
	Want bool   `json:"want"`
}
type waveACanLearnCase struct {
	Claimed          bool   `json:"claimed"`
	Generation       uint64 `json:"generation"`
	RoleB64          string `json:"role_b64"`
	ModelRank        int    `json:"model_rank"`
	ReworkCount      int    `json:"rework_count"`
	CompactionsInGen int    `json:"compactions_in_gen"`
	MeteringB64      string `json:"metering_b64"`
	Want             bool   `json:"want"`
}
type waveAMinCtxCase struct {
	MinCall int64  `json:"min_call"`
	MinWTU  int64  `json:"min_wtu"`
	B64     string `json:"b64"`
	Want    int64  `json:"want"`
}

func TestWaveSwarmA_SharedConstantsAgree(t *testing.T) {
	if TaskStatusWaitingDeps != "waiting_deps" || TaskStatusWaitingGate != "waiting_gate" ||
		TaskStatusUnclaimed != "unclaimed" || TaskStatusWaitingHold != "waiting_hold" {
		t.Fatalf("TaskStatus constants drifted from accords_reanchor_status.fari")
	}
	if RoleCoordinator != "coordinator" || RoleVerifier != "verifier" || RolePlanner != "planner" ||
		RoleWorker != "worker" || RoleBroker != "broker" || RoleHealer != "healer" ||
		RoleAccordCompiler != "accord_compiler" || RoleActuator != "actuator" || RoleOperator != "operator" {
		t.Fatalf("Role constants drifted from agent_default_role.fari")
	}
	if EscalationKindReworkExhausted != "rework_exhausted" || EscalationKindAccordDeadlocked != "accord_deadlocked" ||
		EscalationKindSpecDefect != "spec_defect" || EscalationKindSpecDefectReported != "spec_defect_reported" ||
		EscalationKindSpecDefectRenegotiate != "spec_defect_renegotiate" || EscalationKindAccordRefused != "accord_refused" ||
		EscalationKindAccordHold != "accord_hold" || EscalationKindAccordRenegotiate != "accord_renegotiate" {
		t.Fatalf("EscalationKind constants drifted from comlink_hooks_policy.fari")
	}
	if decisions.MeteringClassWTU != "wtu" || decisions.MeteringClassCall != "call" {
		t.Fatalf("MeteringClass constants drifted from compact_*.fari")
	}
}

func TestWaveSwarmA_MapDisposition_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrStr](t, "accords_disposition_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := mapDisposition(s); got != tc.Want {
			t.Fatalf("oracle[%d] len=%d: got %q want %q", i, len(s), got, tc.Want)
		}
		if got := origMapDisposition(s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig: %q vs %q", i, got, tc.Want)
		}
	}
	rng := rand.New(rand.NewPCG(101, 202))
	seeds := []string{"", "revis", "remediat", "fix", "retry", "hold", "pause", "refus", "reject", "block", "abort", "renegotiat", "ok", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%10 == 0)
		if got, want := mapDisposition(s), origMapDisposition(s); got != want {
			t.Fatalf("gen[%d] len=%d %q: got %q want %q", i, len(s), s, got, want)
		}
	}
	t.Logf("mapDisposition: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_IsFallbackReanchorCandidateStatus_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrBool](t, "accords_reanchor_status_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := isFallbackReanchorCandidateStatus(s); got != tc.Want {
			t.Fatalf("oracle[%d]: got %v want %v", i, got, tc.Want)
		}
		if got := origIsFallbackReanchorCandidateStatus(s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(102, 202))
	seeds := []string{"", "waiting_deps", "waiting_gate", "unclaimed", "waiting_hold", "active", "pending", "accepted", "failed", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%20 == 0)
		if got, want := isFallbackReanchorCandidateStatus(s), origIsFallbackReanchorCandidateStatus(s); got != want {
			t.Fatalf("gen[%d] %q: got %v want %v", i, s, got, want)
		}
	}
	t.Logf("isFallbackReanchorCandidateStatus: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_InferDefaultRoleForAgent_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrStr](t, "agent_default_role_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := InferDefaultRoleForAgent(s, nil); got != tc.Want {
			t.Fatalf("oracle[%d] len=%d: got %q want %q", i, len(s), got, tc.Want)
		}
		if got := origInferDefaultRoleForAgent(s, nil); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(103, 202))
	seeds := []string{
		"", "dag-coordinator", "coordinator", "nexum-verifier", "red-team-auditor",
		"verifier", "witness", "auditor", "mediator", "councilor", "guardian",
		"planner", "brokered-verify-worker", "verify-worker",
		"broker", "arbiter", "renegotiator", "auction", "dispatcher",
		"healer", "salvager", "liveness",
		"accord-stage-architect", "accord-compiler", "accord_compiler",
		"actuator", "actuation", "sandbox-hw",
		"operator", "pacer", "treasurer", "merge-train", "conductor",
		"refactorer", "sentinel", "steering", "authority", "custodian",
		"worker", "custom", "!", "|",
	}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%10 == 0)
		if got, want := InferDefaultRoleForAgent(s, []string{"read_file"}), origInferDefaultRoleForAgent(s, []string{"read_file"}); got != want {
			t.Fatalf("gen[%d] len=%d %q: got %q want %q", i, len(s), s, got, want)
		}
	}
	t.Logf("InferDefaultRoleForAgent: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_IsCoordinatorOnlyAttentionKind_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrBool](t, "comlink_coordinator_only_attention_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := IsCoordinatorOnlyAttentionKind(s); got != tc.Want {
			t.Fatalf("oracle[%d]: got %v want %v", i, got, tc.Want)
		}
		if got := origIsCoordinatorOnlyAttentionKind(s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(104, 202))
	seeds := []string{
		"", "rework_exhausted", "accord_deadlocked", "spec_defect", "spec_defect_reported",
		"spec_defect_renegotiate", "accord_refused", "accord_hold", "accord_renegotiate",
		"wake", "system", "info", "permission_resolved", "question_answered",
		"model_escalated", "model_cascaded", "custom", "pending_permission", "!", "|",
	}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%20 == 0)
		if got, want := IsCoordinatorOnlyAttentionKind(s), origIsCoordinatorOnlyAttentionKind(s); got != want {
			t.Fatalf("gen[%d] %q: got %v want %v", i, s, got, want)
		}
	}
	t.Logf("IsCoordinatorOnlyAttentionKind: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_IsEscalatableAttentionKind_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrBool](t, "comlink_escalatable_attention_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := IsEscalatableAttentionKind(s); got != tc.Want {
			t.Fatalf("oracle[%d]: got %v want %v", i, got, tc.Want)
		}
		if got := origIsEscalatableAttentionKind(s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(105, 202))
	seeds := []string{
		"", "rework_exhausted", "accord_deadlocked", "spec_defect", "spec_defect_reported",
		"spec_defect_renegotiate", "accord_refused", "accord_hold", "accord_renegotiate",
		"wake", "system", "info", "permission_resolved", "question_answered",
		"model_escalated", "model_cascaded", "custom", "pending_permission", "!", "|",
	}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%20 == 0)
		if got, want := IsEscalatableAttentionKind(s), origIsEscalatableAttentionKind(s); got != want {
			t.Fatalf("gen[%d] %q: got %v want %v", i, s, got, want)
		}
	}
	t.Logf("IsEscalatableAttentionKind: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_CompactCanLearn_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveACanLearnCase](t, "compact_can_learn_oracle.json")
	for i, tc := range oracle {
		st := &compactTrialState{
			Claimed: tc.Claimed, Generation: tc.Generation, Role: mustB64(t, tc.RoleB64),
			ModelRank: tc.ModelRank, ReworkCount: tc.ReworkCount, CompactionsInGen: tc.CompactionsInGen,
			MeteringClass: mustB64(t, tc.MeteringB64),
		}
		if got := st.canLearn(); got != tc.Want {
			t.Fatalf("oracle[%d] %+v: got %v want %v", i, st, got, tc.Want)
		}
		if got := origCanLearn(st); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(106, 202))
	gens := []uint64{0, 1, 2, math.MaxUint64}
	ranks := []int{math.MinInt, -1, 0, 1, 2, 3, 4, 5, math.MaxInt}
	counts := []int{math.MinInt, -2, -1, 0, 1, 2, math.MaxInt}
	roleSeeds := []string{"", "worker", "WORKER", "verifier", "!", "\xff"}
	mcSeeds := []string{"", "wtu", "call", "WTU", "CALL", "unknown", "!", "\xff"}
	const genN = 3000
	for i := 0; i < genN; i++ {
		st := &compactTrialState{
			Claimed:          rng.IntN(2) == 0,
			Generation:       gens[rng.IntN(len(gens))],
			Role:             randWaveAString(rng, roleSeeds, i%50 == 0),
			ModelRank:        ranks[rng.IntN(len(ranks))],
			ReworkCount:      counts[rng.IntN(len(counts))],
			CompactionsInGen: counts[rng.IntN(len(counts))],
			MeteringClass:    randWaveAString(rng, mcSeeds, i%50 == 1),
		}
		if got, want := st.canLearn(), origCanLearn(st); got != want {
			t.Fatalf("gen[%d] %+v: got %v want %v", i, st, got, want)
		}
	}
	t.Logf("compactTrialState.canLearn: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_MinCtxForMetering_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAMinCtxCase](t, "compact_metering_min_ctx_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		pol := ContextCompactPolicy{MinCallCtxTokens: tc.MinCall, MinWTUCtxTokens: tc.MinWTU}
		if got := pol.minCtxForMetering(s); got != tc.Want {
			t.Fatalf("oracle[%d]: got %d want %d", i, got, tc.Want)
		}
		if got := origMinCtxForMetering(pol, s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(107, 202))
	seeds := []string{"", "call", "wtu", "unknown", "calls", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		pol := ContextCompactPolicy{MinCallCtxTokens: int64(rng.Uint64()), MinWTUCtxTokens: int64(rng.Uint64())}
		s := randWaveAString(rng, seeds, i%20 == 0)
		if got, want := pol.minCtxForMetering(s), origMinCtxForMetering(pol, s); got != want {
			t.Fatalf("gen[%d] %q: got %d want %d", i, s, got, want)
		}
	}
	t.Logf("ContextCompactPolicy.minCtxForMetering: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_IsDegradedStatus_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveATwoStrBool](t, "congestion_degraded_oracle.json")
	for i, tc := range oracle {
		a, b := mustB64(t, tc.AB64), mustB64(t, tc.BB64)
		if got := isDegradedStatus(a, b); got != tc.Want {
			t.Fatalf("oracle[%d] %q %q: got %v want %v", i, a, b, got, tc.Want)
		}
		if got := origIsDegradedStatus(a, b); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(108, 202))
	seeds := []string{"", "degraded", "switch", "\u017fwitch", "healthy", "keep", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		a := randWaveAString(rng, seeds, i%30 == 0)
		b := randWaveAString(rng, seeds, i%30 == 1)
		if got, want := isDegradedStatus(a, b), origIsDegradedStatus(a, b); got != want {
			t.Fatalf("gen[%d] %q %q: got %v want %v", i, a, b, got, want)
		}
	}
	t.Logf("isDegradedStatus: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_InferUnitFromBucketID_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrStr](t, "cost_bucket_unit_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := inferUnitFromBucketID(s); got != tc.Want {
			t.Fatalf("oracle[%d] len=%d: got %q want %q", i, len(s), got, tc.Want)
		}
		if got := origInferUnitFromBucketID(s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(109, 202))
	seeds := []string{"", "wtu", "WTU", "bucket-wtu-1", "calls", "wt", "tu", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%10 == 0)
		if got, want := inferUnitFromBucketID(s), origInferUnitFromBucketID(s); got != want {
			t.Fatalf("gen[%d] len=%d %q: got %q want %q", i, len(s), s, got, want)
		}
	}
	t.Logf("inferUnitFromBucketID: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_IsSingleBucketReserveFamily_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAStrBool](t, "cost_reserve_family_oracle.json")
	for i, tc := range oracle {
		s := mustB64(t, tc.B64)
		if got := isSingleBucketReserveFamily(s); got != tc.Want {
			t.Fatalf("oracle[%d]: got %v want %v", i, got, tc.Want)
		}
		if got := origIsSingleBucketReserveFamily(s); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(110, 202))
	seeds := []string{"", "anthropic", "openai", "google", "gemini", "other", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		s := randWaveAString(rng, seeds, i%20 == 0)
		if got, want := isSingleBucketReserveFamily(s), origIsSingleBucketReserveFamily(s); got != want {
			t.Fatalf("gen[%d] %q: got %v want %v", i, s, got, want)
		}
	}
	t.Logf("isSingleBucketReserveFamily: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

func TestWaveSwarmA_IsLiteralLiteToken_Parity(t *testing.T) {
	oracle := mustLoadWaveAOracle[waveAThreeStrBool](t, "cost_literal_lite_oracle.json")
	for i, tc := range oracle {
		a, b, c := mustB64(t, tc.AB64), mustB64(t, tc.BB64), mustB64(t, tc.CB64)
		if got := isLiteralLiteToken(a, b, c); got != tc.Want {
			t.Fatalf("oracle[%d] %q %q %q: got %v want %v", i, a, b, c, got, tc.Want)
		}
		if got := origIsLiteralLiteToken(a, b, c); got != tc.Want {
			t.Fatalf("oracle[%d] drifted from orig", i)
		}
	}
	rng := rand.New(rand.NewPCG(111, 202))
	seeds := []string{"", "lite", "flash-lite", "pro", "l\u0130te", "!", "|"}
	const genN = 2500
	for i := 0; i < genN; i++ {
		a := randWaveAString(rng, seeds, i%40 == 0)
		b := randWaveAString(rng, seeds, i%40 == 1)
		c := randWaveAString(rng, seeds, i%40 == 2)
		if got, want := isLiteralLiteToken(a, b, c), origIsLiteralLiteToken(a, b, c); got != want {
			t.Fatalf("gen[%d] %q %q %q: got %v want %v", i, a, b, c, got, want)
		}
	}
	t.Logf("isLiteralLiteToken: golden=%d generated=%d total=%d", len(oracle), genN, len(oracle)+genN)
}

// Benchmarks (old vs new per site).

var (
	waveABenchSinkStr  string
	waveABenchSinkBool bool
	waveABenchSinkI64  int64
)

func BenchmarkWaveSwarmA_MapDisposition(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkStr = origMapDisposition("renegotiate-terms")
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkStr = mapDisposition("renegotiate-terms")
		}
	})
}

func BenchmarkWaveSwarmA_IsFallbackReanchorCandidateStatus(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origIsFallbackReanchorCandidateStatus(TaskStatusWaitingGate)
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = isFallbackReanchorCandidateStatus(TaskStatusWaitingGate)
		}
	})
}

func BenchmarkWaveSwarmA_InferDefaultRoleForAgent(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkStr = origInferDefaultRoleForAgent("nexum-worker", nil)
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkStr = InferDefaultRoleForAgent("nexum-worker", nil)
		}
	})
}

func BenchmarkWaveSwarmA_IsCoordinatorOnlyAttentionKind(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origIsCoordinatorOnlyAttentionKind(EscalationKindSpecDefect)
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = IsCoordinatorOnlyAttentionKind(EscalationKindSpecDefect)
		}
	})
}

func BenchmarkWaveSwarmA_IsEscalatableAttentionKind(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origIsEscalatableAttentionKind(EscalationKindPendingQuestion)
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = IsEscalatableAttentionKind(EscalationKindPendingQuestion)
		}
	})
}

func BenchmarkWaveSwarmA_CompactCanLearn(b *testing.B) {
	st := &compactTrialState{
		Claimed: true, Generation: 1, Role: RoleWorker, ModelRank: 2,
		ReworkCount: 0, CompactionsInGen: 0, MeteringClass: decisions.MeteringClassWTU,
	}
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origCanLearn(st)
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = st.canLearn()
		}
	})
}

func BenchmarkWaveSwarmA_MinCtxForMetering(b *testing.B) {
	pol := ContextCompactPolicy{MinCallCtxTokens: 160_000, MinWTUCtxTokens: 64_000}
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkI64 = origMinCtxForMetering(pol, "call")
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkI64 = pol.minCtxForMetering("call")
		}
	})
}

func BenchmarkWaveSwarmA_IsDegradedStatus(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origIsDegradedStatus("healthy", "switch")
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = isDegradedStatus("healthy", "switch")
		}
	})
}

func BenchmarkWaveSwarmA_InferUnitFromBucketID(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkStr = origInferUnitFromBucketID("google-wtu-pool-1")
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkStr = inferUnitFromBucketID("google-wtu-pool-1")
		}
	})
}

func BenchmarkWaveSwarmA_IsSingleBucketReserveFamily(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origIsSingleBucketReserveFamily("anthropic")
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = isSingleBucketReserveFamily("anthropic")
		}
	})
}

func BenchmarkWaveSwarmA_IsLiteralLiteToken(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = origIsLiteralLiteToken("Gemini Flash", "MODEL_FLASH", "lite")
		}
	})
	b.Run("new", func(b *testing.B) {
		for range b.N {
			waveABenchSinkBool = isLiteralLiteToken("Gemini Flash", "MODEL_FLASH", "lite")
		}
	})
}

func TestWaveSwarmA_SubstringInputWindows(t *testing.T) {
	const width = 64 << 10
	prefix := strings.Repeat("x", width-1)
	long := strings.Repeat("x", 2*width)
	for _, tc := range []struct{ name, agent, want string }{
		{"split", prefix + "accord-compiler", RoleAccordCompiler},
		{"early", "verify-worker" + long + "broker", RoleWorker},
		{"late", "broker" + long + "witness", RoleVerifier},
		{"exact", "accord-stage-architect", RoleAccordCompiler},
		// The entire final window equals a reserved label, but the full name differs.
		{"partial", strings.Repeat("x", width-len("accord-compiler")) + "accord-stage-architect", RoleWorker},
		{"separator", prefix + "accord-\x00compiler", RoleWorker},
	} {
		if got := InferDefaultRoleForAgent(tc.agent, nil); got != tc.want {
			t.Errorf("agent %s: got %q, want %q", tc.name, got, tc.want)
		}
	}
	for _, tc := range []struct{ name, bucket, want string }{
		{"split", prefix + "WTU", "WTU"},
		{"early", "wtu" + long, "WTU"},
		{"late", long + "WtU", "WTU"},
		{"separator", prefix + "w\xfftu", "calls"},
	} {
		if got := inferUnitFromBucketID(tc.bucket); got != tc.want {
			t.Errorf("bucket %s: got %q, want %q", tc.name, got, tc.want)
		}
	}
	for _, tc := range []struct{ name, option, want string }{
		{"split", prefix + "renegotiate", "renegotiate"},
		{"early", "retry" + long + "refuse", "retry"},
		{"late", "hold" + long + "Remediate", "remediate"},
		{"separator", prefix + "re\ntry", "continue"},
	} {
		if got := mapDisposition(tc.option); got != tc.want {
			t.Errorf("disposition %s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
