package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

const waveSwarmDOraclePath = "testdata/wave_swarm_d_oracle.json"

type waveSwarmDOracleFixture struct {
	Version int                    `json:"version"`
	Cases   []waveSwarmDOracleCase `json:"cases"`
}

type waveSwarmDOracleCase struct {
	Site string `json:"site"`
	In   string `json:"in"`
	Want string `json:"want"`
}

// Verbatim pre-port implementations as test-only second oracles.

func origIsActionableSystemHazardAction(action string) bool {
	switch action {
	case boardActionRemoteDispatchFailed, boardActionRemoteDispatchInterrupted, boardActionRestartRecovery:
		return true
	default:
		return false
	}
}

func origIsRestartWakeableLocalBase(mem *MemberRecord) bool {
	return mem != nil &&
		mem.Name != RoleCoordinator &&
		mem.State != MemberStateKilled &&
		mem.ConversationID != "" &&
		!isRemoteSwarmMember(mem) &&
		!memberHasPendingWake(mem)
}

func origIsRestartWakeableLocalAssignee(mem *MemberRecord) bool {
	if !origIsRestartWakeableLocalBase(mem) {
		return false
	}
	return !mem.WaitingExplicit || (mem.StartParked && !mem.KickoffDelivered)
}

func origRoutingOpen(t *TaskRecord) bool {
	return t.Status == TaskStatusUnclaimed || t.Status == TaskStatusWaitingDeps || t.Status == TaskStatusWaitingPaths || t.Status == TaskStatusReported
}

func origCanOperateBudgetTransfer(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator, RoleBroker, RoleOperator:
		return true
	}
	return false
}

func origNormalizePolicy(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case schema.PermissionPolicyBoundedResearch:
		return schema.PermissionPolicyBoundedResearch
	case schema.PermissionPolicyStrict:
		return schema.PermissionPolicyStrict
	default:
		return schema.PermissionPolicyYOLO
	}
}

func origMemberBypassesLocalPathIndex(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	return mem.WorkspaceMode == WorkspaceWorktree || mem.Transport == TransportComlink
}

func origMemberUsesLocalAIMDQuota(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	return mem.Transport != TransportComlink && IsDispatchableWorkerRole(mem.Role)
}

func origIsZeroTokenExecMember(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(mem.Transport), TransportExec) {
		return true
	}
	return origEffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassZeroToken || isStyle3ExecutableAgent(mem.Agent)
}

func origWitnessMinimum(count int, strategy string, strict bool) int {
	if count <= 0 && (strict || strings.EqualFold(strings.TrimSpace(strategy), "cross_family")) {
		return 2
	}
	return count
}

func origUpwardCostTierOverride(baseline, predicted string) string {
	if !isCanonicalCostTier(predicted) {
		return ""
	}
	floorRank := max(CostTierRank(baseline), CostTierRank(CostTierTrivial))
	if CostTierRank(predicted) <= floorRank {
		return ""
	}
	return predicted
}

func origIsTerminalTelemetryPhase(status string) bool {
	return status == TaskStatusAccepted || status == TaskStatusRejected || status == TaskStatusIncomplete
}

var (
	quotaClassAliases = map[string]string{
		"zero_token": QuotaClassZeroToken, "zero-token": QuotaClassZeroToken, "zerotoken": QuotaClassZeroToken, "executable": QuotaClassZeroToken, "deterministic": QuotaClassZeroToken,
		"trivial": QuotaClassTrivial, "lite": QuotaClassTrivial, "flash_lite": QuotaClassTrivial, "flash-lite": QuotaClassTrivial, "scout": QuotaClassTrivial,
		"standard": QuotaClassStandard, "std": QuotaClassStandard, "broker": QuotaClassStandard, "healer": QuotaClassStandard, "operator": QuotaClassStandard, "actuator": QuotaClassStandard,
		"complex": QuotaClassComplex, "accord_compiler": QuotaClassComplex, "accord-compiler": QuotaClassComplex,
		"critical": QuotaClassCritical, "orchestrator": QuotaClassCritical,
		"verifier": QuotaClassVerifier, "witness": QuotaClassVerifier, "auditor": QuotaClassVerifier,
		"worker": QuotaClassWorker, "default": QuotaClassWorker,
	}
	roleQuotaFallback = map[string]string{
		RoleVerifier: QuotaClassVerifier, RoleBroker: QuotaClassStandard, RoleHealer: QuotaClassStandard,
		RoleOperator: QuotaClassStandard, RoleActuator: QuotaClassStandard, RoleAccordCompiler: QuotaClassComplex,
	}
)

func origNormalizeQuotaClass(qc string) string {
	return quotaClassAliases[strings.ToLower(strings.TrimSpace(qc))]
}

func origEffectiveQuotaClass(quotaClass, role string) string {
	if norm := origNormalizeQuotaClass(quotaClass); norm != "" {
		return norm
	}
	if fallback, ok := roleQuotaFallback[strings.ToLower(strings.TrimSpace(role))]; ok {
		return fallback
	}
	return QuotaClassWorker
}

func origUsesVerifierReserve(quotaClass, role string) bool {
	return origEffectiveQuotaClass(quotaClass, role) == QuotaClassVerifier
}

func origIsWaitForTerminalTaskStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case TaskStatusAccepted,
		TaskStatusRejected,
		TaskStatusIncomplete,
		TaskStatusSkipped,
		TaskStatusCancelled,
		TaskStatusSuperseded,
		TaskStatusBypassed,
		TaskStatusBlocked:
		return true
	default:
		return false
	}
}

func encodeWaveSwarmDOracleJSON(f waveSwarmDOracleFixture) ([]byte, error) {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "{\n  \"version\": %d,\n  \"cases\": [\n", f.Version)
	for i, c := range f.Cases {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		buf.WriteString("    ")
		buf.Write(b)
		if i+1 < len(f.Cases) {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
	}
	buf.WriteString("  ]\n}\n")
	return buf.Bytes(), nil
}

func encodeWaveSwarmDMember(m *MemberRecord) string {
	if m == nil {
		return "nil"
	}
	return fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s|%s|%v|%v|%v|%d",
		m.Name, m.Role, m.State, m.ConversationID, m.Transport, m.WorkspaceMode,
		m.QuotaClass, m.Agent, m.WaitingExplicit, m.StartParked, m.KickoffDelivered, m.PendingWakeSeq)
}

func decodeWaveSwarmDMember(t *testing.T, s string) *MemberRecord {
	t.Helper()
	if s == "nil" {
		return nil
	}
	parts := strings.Split(s, "|")
	if len(parts) != 12 {
		t.Fatalf("malformed member oracle input %q", s)
	}
	var pending uint64
	fmt.Sscanf(parts[11], "%d", &pending)
	return &MemberRecord{
		Name:             parts[0],
		Role:             parts[1],
		State:            parts[2],
		ConversationID:   parts[3],
		Transport:        parts[4],
		WorkspaceMode:    parts[5],
		QuotaClass:       parts[6],
		Agent:            parts[7],
		WaitingExplicit:  parts[8] == "true",
		StartParked:      parts[9] == "true",
		KickoffDelivered: parts[10] == "true",
		PendingWakeSeq:   pending,
	}
}

func buildWaveSwarmDOracleCases() []waveSwarmDOracleCase {
	var cases []waveSwarmDOracleCase
	add := func(site, in, want string) {
		cases = append(cases, waveSwarmDOracleCase{Site: site, In: in, Want: want})
	}

	for _, s := range []string{"", "remote_dispatch_failed", "remote_dispatch_interrupted", "restart_recovery", "REMOTE_DISPATCH_FAILED", "other", strings.Repeat("a", 2100)} {
		add("isActionableSystemHazardAction", s, fmt.Sprintf("%v", origIsActionableSystemHazardAction(s)))
	}
	for _, s := range []string{"", "unclaimed", "waiting_deps", "waiting_paths", "reported", "claimed", "accepted", "UNCLAIMED"} {
		add("routingOpen", s, fmt.Sprintf("%v", origRoutingOpen(&TaskRecord{Status: s})))
	}
	for _, s := range []string{"", "coordinator", " broker ", "OPERATOR", "worker", "verifier", "\xff\xfe", "coord\u0130nator", "coord\u0131nator"} {
		add("canOperateBudgetTransfer", s, fmt.Sprintf("%v", origCanOperateBudgetTransfer(s)))
	}
	for _, s := range []string{"", "bounded_research", " STRICT ", "yolo", "unknown", strings.Repeat("x", 2100), "str\u0130ct", "str\u0131ct"} {
		add("normalizePolicy", s, origNormalizePolicy(s))
	}
	for _, s := range []string{"", "accepted", "rejected", "incomplete", "skipped", "ACCEPTED"} {
		add("isTerminalTelemetryPhase", s, fmt.Sprintf("%v", origIsTerminalTelemetryPhase(s)))
	}
	for _, s := range []string{"", "accepted", " REJECTED ", "incomplete", "skipped", "cancelled", "superseded", "bypassed", "blocked", "claimed", "running"} {
		add("isWaitForTerminalTaskStatus", s, fmt.Sprintf("%v", origIsWaitForTerminalTaskStatus(s)))
	}
	for _, s := range []string{"", "zero_token", "lite", " STD ", "complex", "critical", "verifier", "worker", "unknown", "\xff"} {
		add("NormalizeQuotaClass", s, origNormalizeQuotaClass(s))
	}
	for _, qc := range []string{"", "verifier", "worker", "unknown"} {
		for _, role := range []string{"", "verifier", "broker", "accord_compiler", "worker"} {
			add("EffectiveQuotaClass", qc+"|"+role, origEffectiveQuotaClass(qc, role))
			add("UsesVerifierReserve", qc+"|"+role, fmt.Sprintf("%v", origUsesVerifierReserve(qc, role)))
		}
	}
	for _, b := range []string{"", "trivial", "standard", "complex", "critical", "unknown", "low", "med", "high", "pro", "auto", "tier2", "tier3", "tier4", " HIGH "} {
		for _, p := range []string{"", "trivial", "standard", "complex", "critical", "unknown", "high"} {
			add("upwardCostTierOverride", b+"|"+p, origUpwardCostTierOverride(b, p))
		}
	}
	for _, c := range []int{-1, 0, 1, 2, 5} {
		for _, st := range []string{"", "cross_family", " CROSS_FAMILY ", "croſs_family", "\u212Aeep", "cross_fam\u0131ly", "cross_fam\u0130ly", "majority"} {
			for _, strict := range []bool{false, true} {
				add("witnessMinimum", fmt.Sprintf("%d|%s|%v", c, st, strict), fmt.Sprintf("%d", origWitnessMinimum(c, st, strict)))
			}
		}
	}
	oracleMembers := []*MemberRecord{
		nil,
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1"},
		{Name: RoleCoordinator, Role: RoleCoordinator, State: "active", ConversationID: "c1"},
		{Name: "w1", Role: RoleWorker, State: MemberStateKilled, ConversationID: "c1"},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: ""},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "comlink:peer:1", Transport: TransportComlink},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", PendingWakeSeq: 1},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", WaitingExplicit: true},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", WaitingExplicit: true, StartParked: true, KickoffDelivered: false},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", WaitingExplicit: true, StartParked: true, KickoffDelivered: true},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", WorkspaceMode: WorkspaceWorktree},
		{Name: "w1", Role: RoleVerifier, State: "active", ConversationID: "c1"},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", Transport: " EXEC "},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", QuotaClass: "executable"},
		{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1", Agent: "bash"},
	}
	for _, m := range oracleMembers {
		enc := encodeWaveSwarmDMember(m)
		add("isRestartWakeableLocalBase", enc, fmt.Sprintf("%v", origIsRestartWakeableLocalBase(m)))
		add("isRestartWakeableLocalAssignee", enc, fmt.Sprintf("%v", origIsRestartWakeableLocalAssignee(m)))
		add("memberBypassesLocalPathIndex", enc, fmt.Sprintf("%v", origMemberBypassesLocalPathIndex(m)))
		add("memberUsesLocalAIMDQuota", enc, fmt.Sprintf("%v", origMemberUsesLocalAIMDQuota(m)))
		add("isZeroTokenExecMember", enc, fmt.Sprintf("%v", origIsZeroTokenExecMember(m)))
	}
	return cases
}

func TestWaveSwarmDOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := buildWaveSwarmDOracleCases()
		raw, err := encodeWaveSwarmDOracleJSON(waveSwarmDOracleFixture{Version: 1, Cases: cases})
		if err != nil {
			t.Fatalf("encodeWaveSwarmDOracleJSON: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(waveSwarmDOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(waveSwarmDOraclePath, raw, 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
		t.Logf("generated %s: %d cases", waveSwarmDOraclePath, len(cases))
	}

	raw, err := os.ReadFile(waveSwarmDOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", waveSwarmDOraclePath, err)
	}
	var fix waveSwarmDOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", waveSwarmDOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle")
	}
	for i, tc := range fix.Cases {
		var got string
		switch tc.Site {
		case "isActionableSystemHazardAction":
			got = fmt.Sprintf("%v", isActionableSystemHazardAction(tc.In))
		case "routingOpen":
			got = fmt.Sprintf("%v", routingOpen(&TaskRecord{Status: tc.In}))
		case "canOperateBudgetTransfer":
			got = fmt.Sprintf("%v", canOperateBudgetTransfer(tc.In))
		case "normalizePolicy":
			got = normalizePolicy(tc.In)
		case "isTerminalTelemetryPhase":
			got = fmt.Sprintf("%v", isTerminalTelemetryPhase(tc.In))
		case "isWaitForTerminalTaskStatus":
			got = fmt.Sprintf("%v", isWaitForTerminalTaskStatus(tc.In))
		case "NormalizeQuotaClass":
			got = NormalizeQuotaClass(tc.In)
		case "EffectiveQuotaClass":
			parts := strings.SplitN(tc.In, "|", 2)
			got = EffectiveQuotaClass(parts[0], parts[1])
		case "UsesVerifierReserve":
			parts := strings.SplitN(tc.In, "|", 2)
			got = fmt.Sprintf("%v", UsesVerifierReserve(parts[0], parts[1]))
		case "upwardCostTierOverride":
			parts := strings.SplitN(tc.In, "|", 2)
			got = upwardCostTierOverride(parts[0], parts[1])
		case "witnessMinimum":
			var c int
			var st string
			var strict bool
			parts := strings.SplitN(tc.In, "|", 3)
			fmt.Sscanf(parts[0], "%d", &c)
			st = parts[1]
			strict = parts[2] == "true"
			got = fmt.Sprintf("%d", witnessMinimum(c, st, strict))
		case "isRestartWakeableLocalBase":
			got = fmt.Sprintf("%v", isRestartWakeableLocalBase(decodeWaveSwarmDMember(t, tc.In)))
		case "isRestartWakeableLocalAssignee":
			got = fmt.Sprintf("%v", isRestartWakeableLocalAssignee(decodeWaveSwarmDMember(t, tc.In)))
		case "memberBypassesLocalPathIndex":
			got = fmt.Sprintf("%v", memberBypassesLocalPathIndex(decodeWaveSwarmDMember(t, tc.In)))
		case "memberUsesLocalAIMDQuota":
			got = fmt.Sprintf("%v", memberUsesLocalAIMDQuota(decodeWaveSwarmDMember(t, tc.In)))
		case "isZeroTokenExecMember":
			got = fmt.Sprintf("%v", isZeroTokenExecMember(decodeWaveSwarmDMember(t, tc.In)))
		default:
			t.Fatalf("case %d: unknown site %q", i, tc.Site)
		}
		if got != tc.Want {
			t.Fatalf("case %d (%s %q): got %q, want %q", i, tc.Site, tc.In, got, tc.Want)
		}
	}
}

func TestWaveSwarmDParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57a0_d001, 0x2026_1216))
	randStr := func(pool []string) string {
		switch rng.IntN(6) {
		case 0:
			return pool[rng.IntN(len(pool))]
		case 1:
			return " " + strings.ToUpper(pool[rng.IntN(len(pool))]) + " "
		case 2:
			return ""
		case 3:
			return strings.Repeat("a", 2049+rng.IntN(100))
		case 4:
			return "bad\xffutf8\x00"
		default:
			return fmt.Sprintf("rand_%d", rng.IntN(1000))
		}
	}

	hazardPool := []string{boardActionRemoteDispatchFailed, boardActionRemoteDispatchInterrupted, boardActionRestartRecovery, "post", "claim"}
	statusPool := []string{TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingPaths, TaskStatusReported, "claimed", TaskStatusAccepted, TaskStatusRejected, TaskStatusIncomplete, TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed, TaskStatusBlocked}
	rolePool := []string{RoleCoordinator, RoleBroker, RoleOperator, RoleVerifier, RoleHealer, RoleActuator, RoleAccordCompiler, RoleWorker, "coord\u0130nator", "coord\u0131nator"}
	policyPool := []string{schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyStrict, schema.PermissionPolicyYOLO, "str\u0130ct", "str\u0131ct", "unknown"}
	qcPool := []string{"zero_token", "trivial", "standard", "complex", "critical", "verifier", "worker", "lite", "std", "witness", "default", "ver\u0130fier", "ver\u0131fier", ""}
	tierPool := []string{CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical, "low", "med", "medium", "high", "hard", "pro", "max", "auto", "t0", "t1", "t2", "t3", "tier1", "tier2", "tier3", "tier4", "unknown", ""}

	for i := range 2500 {
		s := randStr(hazardPool)
		if got, want := isActionableSystemHazardAction(s), origIsActionableSystemHazardAction(s); got != want {
			t.Fatalf("isActionableSystemHazardAction[%d](%q): got %v want %v", i, s, got, want)
		}
		st := randStr(statusPool)
		if got, want := routingOpen(&TaskRecord{Status: st}), origRoutingOpen(&TaskRecord{Status: st}); got != want {
			t.Fatalf("routingOpen[%d](%q): got %v want %v", i, st, got, want)
		}
		if got, want := isTerminalTelemetryPhase(st), origIsTerminalTelemetryPhase(st); got != want {
			t.Fatalf("isTerminalTelemetryPhase[%d](%q): got %v want %v", i, st, got, want)
		}
		if got, want := isWaitForTerminalTaskStatus(st), origIsWaitForTerminalTaskStatus(st); got != want {
			t.Fatalf("isWaitForTerminalTaskStatus[%d](%q): got %v want %v", i, st, got, want)
		}
		r := randStr(rolePool)
		if got, want := canOperateBudgetTransfer(r), origCanOperateBudgetTransfer(r); got != want {
			t.Fatalf("canOperateBudgetTransfer[%d](%q): got %v want %v", i, r, got, want)
		}
		p := randStr(policyPool)
		if got, want := normalizePolicy(p), origNormalizePolicy(p); got != want {
			t.Fatalf("normalizePolicy[%d](%q): got %v want %v", i, p, got, want)
		}
		qc := randStr(qcPool)
		if got, want := NormalizeQuotaClass(qc), origNormalizeQuotaClass(qc); got != want {
			t.Fatalf("NormalizeQuotaClass[%d](%q): got %v want %v", i, qc, got, want)
		}
		if got, want := EffectiveQuotaClass(qc, r), origEffectiveQuotaClass(qc, r); got != want {
			t.Fatalf("EffectiveQuotaClass[%d](%q,%q): got %v want %v", i, qc, r, got, want)
		}
		if got, want := UsesVerifierReserve(qc, r), origUsesVerifierReserve(qc, r); got != want {
			t.Fatalf("UsesVerifierReserve[%d](%q,%q): got %v want %v", i, qc, r, got, want)
		}
		b, pr := randStr(tierPool), randStr(tierPool)
		if got, want := upwardCostTierOverride(b, pr), origUpwardCostTierOverride(b, pr); got != want {
			t.Fatalf("upwardCostTierOverride[%d](%q,%q): got %v want %v", i, b, pr, got, want)
		}
		cnt := rng.IntN(20) - 5
		if i == 0 {
			cnt = math.MinInt
		} else if i == 1 {
			cnt = math.MaxInt
		}
		strat := randStr([]string{"cross_family", "croſs_family", "\u212Aeep", "cross_fam\u0131ly", "cross_fam\u0130ly", "majority", "none"})
		strict := rng.IntN(2) == 1
		if got, want := witnessMinimum(cnt, strat, strict), origWitnessMinimum(cnt, strat, strict); got != want {
			t.Fatalf("witnessMinimum[%d](%d,%q,%v): got %d want %d", i, cnt, strat, strict, got, want)
		}
	}

	// MemberRecord-based sites (nil + 2000 generated records).
	for _, mem := range []*MemberRecord{nil} {
		if got, want := isRestartWakeableLocalBase(mem), origIsRestartWakeableLocalBase(mem); got != want {
			t.Fatalf("isRestartWakeableLocalBase(nil): got %v want %v", got, want)
		}
		if got, want := isRestartWakeableLocalAssignee(mem), origIsRestartWakeableLocalAssignee(mem); got != want {
			t.Fatalf("isRestartWakeableLocalAssignee(nil): got %v want %v", got, want)
		}
		if got, want := memberBypassesLocalPathIndex(mem), origMemberBypassesLocalPathIndex(mem); got != want {
			t.Fatalf("memberBypassesLocalPathIndex(nil): got %v want %v", got, want)
		}
		if got, want := memberUsesLocalAIMDQuota(mem), origMemberUsesLocalAIMDQuota(mem); got != want {
			t.Fatalf("memberUsesLocalAIMDQuota(nil): got %v want %v", got, want)
		}
		if got, want := isZeroTokenExecMember(mem), origIsZeroTokenExecMember(mem); got != want {
			t.Fatalf("isZeroTokenExecMember(nil): got %v want %v", got, want)
		}
	}
	for i := range 2000 {
		mem := &MemberRecord{
			Name:             []string{RoleCoordinator, "w1"}[rng.IntN(2)],
			Role:             rolePool[rng.IntN(len(rolePool))],
			State:            []string{"active", MemberStateKilled}[rng.IntN(2)],
			ConversationID:   []string{"", "conv-1", "comlink:peer:1"}[rng.IntN(3)],
			Transport:        []string{"", TransportComlink, TransportExec}[rng.IntN(3)],
			WorkspaceMode:    []string{"", WorkspaceWorktree, WorkspaceInherit}[rng.IntN(3)],
			QuotaClass:       randStr(qcPool),
			Agent:            []string{"", "bash", "gemini"}[rng.IntN(3)],
			WaitingExplicit:  rng.IntN(2) == 1,
			StartParked:      rng.IntN(2) == 1,
			KickoffDelivered: rng.IntN(2) == 1,
			PendingWakeSeq:   uint64(rng.IntN(2)),
		}
		if got, want := isRestartWakeableLocalBase(mem), origIsRestartWakeableLocalBase(mem); got != want {
			t.Fatalf("isRestartWakeableLocalBase[%d]: got %v want %v", i, got, want)
		}
		if got, want := isRestartWakeableLocalAssignee(mem), origIsRestartWakeableLocalAssignee(mem); got != want {
			t.Fatalf("isRestartWakeableLocalAssignee[%d]: got %v want %v", i, got, want)
		}
		if got, want := memberBypassesLocalPathIndex(mem), origMemberBypassesLocalPathIndex(mem); got != want {
			t.Fatalf("memberBypassesLocalPathIndex[%d]: got %v want %v", i, got, want)
		}
		if got, want := memberUsesLocalAIMDQuota(mem), origMemberUsesLocalAIMDQuota(mem); got != want {
			t.Fatalf("memberUsesLocalAIMDQuota[%d]: got %v want %v", i, got, want)
		}
		if got, want := isZeroTokenExecMember(mem), origIsZeroTokenExecMember(mem); got != want {
			t.Fatalf("isZeroTokenExecMember[%d]: got %v want %v", i, got, want)
		}
	}

	// Exhaustive Unicode SimpleFold orbit check over all 0..unicode.MaxRune:
	// faritext.FoldASCII(string(r)) must yield ASCII byte c iff strings.EqualFold(string(r), string(c)).
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		rs := string(r)
		folded := faritext.FoldASCII(rs)
		var wantASCII byte
		for c := byte(0); c < 0x80; c++ {
			if strings.EqualFold(rs, string(c)) {
				if c >= 'A' && c <= 'Z' {
					continue
				}
				wantASCII = c
				break
			}
		}
		gotIsASCII := len(folded) == 1 && folded[0] < 0x80
		wantIsASCII := r == 0 || wantASCII != 0
		if gotIsASCII != wantIsASCII || (wantIsASCII && folded[0] != wantASCII) {
			t.Fatalf("faritext.FoldASCII(%U): got %q, wantASCII=%v (%q)", r, folded, wantIsASCII, string(wantASCII))
		}
		if r >= 0x80 && (unicode.ToLower(r) < 0x80 || unicode.ToUpper(r) < 0x80 || unicode.ToTitle(r) < 0x80 || wantIsASCII) {
			for _, s := range []string{"cro" + rs + "s_family", "cross_fam" + rs + "ly", rs + "eep"} {
				if got, want := witnessMinimum(0, s, false), origWitnessMinimum(0, s, false); got != want {
					t.Fatalf("witnessMinimum(0, %q, false) [%U]: got %d want %d", s, r, got, want)
				}
			}
		}
	}
	// Single-byte substitution (including all invalid UTF-8 0x80..0xFF and control bytes) and long-whitespace padding.
	for b := range 256 {
		s := "cro" + string([]byte{byte(b)}) + "s_family"
		if got, want := witnessMinimum(0, s, false), origWitnessMinimum(0, s, false); got != want {
			t.Fatalf("witnessMinimum(0, %q, false) [byte 0x%02x]: got %d want %d", s, b, got, want)
		}
	}
	pad := strings.Repeat(" ", 3000)
	for _, s := range []string{pad + "croſs_family", pad + "cross_fam\u0131ly", pad + "cross_fam\u0130ly", "cross_family\x00"} {
		if got, want := witnessMinimum(0, s, false), origWitnessMinimum(0, s, false); got != want {
			t.Fatalf("witnessMinimum(0, len=%d, false): got %d want %d", len(s), got, want)
		}
	}
	for _, b := range []string{pad + "pro", pad + "high", "cr\u0130tical", "cr\u0131tical"} {
		for _, p := range []string{"standard", "complex", "critical"} {
			if got, want := upwardCostTierOverride(b, p), origUpwardCostTierOverride(b, p); got != want {
				t.Fatalf("upwardCostTierOverride(%q, %q): got %q want %q", b, p, got, want)
			}
		}
	}
}

func TestWaveSwarmDSharedTablesAgree(t *testing.T) {
	for k, v := range quotaClassAliases {
		if got := NormalizeQuotaClass(k); got != v {
			t.Fatalf("quotaClassAliases[%q]=%q, NormalizeQuotaClass=%q", k, v, got)
		}
	}
	for role, v := range roleQuotaFallback {
		if got := EffectiveQuotaClass("", role); got != v {
			t.Fatalf("roleQuotaFallback[%q]=%q, EffectiveQuotaClass=%q", role, v, got)
		}
	}
}

func BenchmarkWaveSwarmD_Old(b *testing.B) {
	mem := &MemberRecord{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1"}
	task := &TaskRecord{Status: TaskStatusUnclaimed}
	b.Run("isActionableSystemHazardAction", func(b *testing.B) {
		for b.Loop() {
			_ = origIsActionableSystemHazardAction(boardActionRestartRecovery)
		}
	})
	b.Run("isRestartWakeableLocalBase", func(b *testing.B) {
		for b.Loop() {
			_ = origIsRestartWakeableLocalBase(mem)
		}
	})
	b.Run("isRestartWakeableLocalAssignee", func(b *testing.B) {
		for b.Loop() {
			_ = origIsRestartWakeableLocalAssignee(mem)
		}
	})
	b.Run("routingOpen", func(b *testing.B) {
		for b.Loop() {
			_ = origRoutingOpen(task)
		}
	})
	b.Run("canOperateBudgetTransfer", func(b *testing.B) {
		for b.Loop() {
			_ = origCanOperateBudgetTransfer(RoleCoordinator)
		}
	})
	b.Run("normalizePolicy", func(b *testing.B) {
		for b.Loop() {
			_ = origNormalizePolicy(schema.PermissionPolicyStrict)
		}
	})
	b.Run("memberBypassesLocalPathIndex", func(b *testing.B) {
		for b.Loop() {
			_ = origMemberBypassesLocalPathIndex(mem)
		}
	})
	b.Run("memberUsesLocalAIMDQuota", func(b *testing.B) {
		for b.Loop() {
			_ = origMemberUsesLocalAIMDQuota(mem)
		}
	})
	b.Run("isZeroTokenExecMember", func(b *testing.B) {
		for b.Loop() {
			_ = origIsZeroTokenExecMember(mem)
		}
	})
	b.Run("witnessMinimum", func(b *testing.B) {
		for b.Loop() {
			_ = origWitnessMinimum(0, "cross_family", false)
		}
	})
	b.Run("upwardCostTierOverride", func(b *testing.B) {
		for b.Loop() {
			_ = origUpwardCostTierOverride(CostTierTrivial, CostTierComplex)
		}
	})
	b.Run("isTerminalTelemetryPhase", func(b *testing.B) {
		for b.Loop() {
			_ = origIsTerminalTelemetryPhase(TaskStatusAccepted)
		}
	})
	b.Run("NormalizeQuotaClass", func(b *testing.B) {
		for b.Loop() {
			_ = origNormalizeQuotaClass("verifier")
		}
	})
	b.Run("EffectiveQuotaClass", func(b *testing.B) {
		for b.Loop() {
			_ = origEffectiveQuotaClass("", RoleVerifier)
		}
	})
	b.Run("UsesVerifierReserve", func(b *testing.B) {
		for b.Loop() {
			_ = origUsesVerifierReserve("", RoleVerifier)
		}
	})
	b.Run("isWaitForTerminalTaskStatus", func(b *testing.B) {
		for b.Loop() {
			_ = origIsWaitForTerminalTaskStatus(TaskStatusAccepted)
		}
	})
}

func BenchmarkWaveSwarmD_New(b *testing.B) {
	mem := &MemberRecord{Name: "w1", Role: RoleWorker, State: "active", ConversationID: "c1"}
	task := &TaskRecord{Status: TaskStatusUnclaimed}
	b.Run("isActionableSystemHazardAction", func(b *testing.B) {
		for b.Loop() {
			_ = isActionableSystemHazardAction(boardActionRestartRecovery)
		}
	})
	b.Run("isRestartWakeableLocalBase", func(b *testing.B) {
		for b.Loop() {
			_ = isRestartWakeableLocalBase(mem)
		}
	})
	b.Run("isRestartWakeableLocalAssignee", func(b *testing.B) {
		for b.Loop() {
			_ = isRestartWakeableLocalAssignee(mem)
		}
	})
	b.Run("routingOpen", func(b *testing.B) {
		for b.Loop() {
			_ = routingOpen(task)
		}
	})
	b.Run("canOperateBudgetTransfer", func(b *testing.B) {
		for b.Loop() {
			_ = canOperateBudgetTransfer(RoleCoordinator)
		}
	})
	b.Run("normalizePolicy", func(b *testing.B) {
		for b.Loop() {
			_ = normalizePolicy(schema.PermissionPolicyStrict)
		}
	})
	b.Run("memberBypassesLocalPathIndex", func(b *testing.B) {
		for b.Loop() {
			_ = memberBypassesLocalPathIndex(mem)
		}
	})
	b.Run("memberUsesLocalAIMDQuota", func(b *testing.B) {
		for b.Loop() {
			_ = memberUsesLocalAIMDQuota(mem)
		}
	})
	b.Run("isZeroTokenExecMember", func(b *testing.B) {
		for b.Loop() {
			_ = isZeroTokenExecMember(mem)
		}
	})
	b.Run("witnessMinimum", func(b *testing.B) {
		for b.Loop() {
			_ = witnessMinimum(0, "cross_family", false)
		}
	})
	b.Run("upwardCostTierOverride", func(b *testing.B) {
		for b.Loop() {
			_ = upwardCostTierOverride(CostTierTrivial, CostTierComplex)
		}
	})
	b.Run("isTerminalTelemetryPhase", func(b *testing.B) {
		for b.Loop() {
			_ = isTerminalTelemetryPhase(TaskStatusAccepted)
		}
	})
	b.Run("NormalizeQuotaClass", func(b *testing.B) {
		for b.Loop() {
			_ = NormalizeQuotaClass("verifier")
		}
	})
	b.Run("EffectiveQuotaClass", func(b *testing.B) {
		for b.Loop() {
			_ = EffectiveQuotaClass("", RoleVerifier)
		}
	})
	b.Run("UsesVerifierReserve", func(b *testing.B) {
		for b.Loop() {
			_ = UsesVerifierReserve("", RoleVerifier)
		}
	})
	b.Run("isWaitForTerminalTaskStatus", func(b *testing.B) {
		for b.Loop() {
			_ = isWaitForTerminalTaskStatus(TaskStatusAccepted)
		}
	})
}
